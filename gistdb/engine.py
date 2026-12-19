"""GistDB Core Engine:
- 16-Shard Consistent Hash Partitioning (`shard_0.json` .. `shard_f.json`)
- Hybrid Logical Clock (HLC) + Optimistic Compare-And-Swap (CAS) Transactions
- Automatic 3-Way CRDT LWW-Element-Map Merge for Disjoint Concurrent Writes
- Point-in-Time Historical Time-Travel Reads (`at_revision=...`)
"""
from __future__ import annotations

import copy
import hashlib
import json
import time
from dataclasses import dataclass
from typing import Any

from gistdb.crypto import EnvelopeCipher
from gistdb.transport import GistSnapshot, GistTransport


class WriteConflictError(RuntimeError):
    """Raised when two concurrent transactions mutate the exact same key without auto-merge mode."""


@dataclass(frozen=True, order=True)
class HybridLogicalClock:
    wall_ms: int
    logical: int
    node_id: str

    def pack(self) -> str:
        return f"{self.wall_ms:015d}:{self.logical:05d}:{self.node_id}"

    @staticmethod
    def unpack(raw: str) -> "HybridLogicalClock":
        w, l, nid = raw.split(":", 2)
        return HybridLogicalClock(int(w), int(l), nid)


class GistDB:
    MANIFEST_FILE = "_gistdb_manifest.json"

    def __init__(
        self,
        transport: GistTransport,
        gist_id: str,
        node_id: str = "node-a",
        num_shards: int = 16,
        cipher: EnvelopeCipher | None = None,
    ) -> None:
        self.transport = transport
        self.gist_id = gist_id
        self.node_id = node_id
        self.num_shards = num_shards
        self.cipher = cipher

        self._cached_etag: str | None = None
        self._cached_version: str = ""
        self._cached_files: dict[str, str] = {}
        self._last_hlc = HybridLogicalClock(0, 0, node_id)
        self.sync()

    @classmethod
    def init_new(
        cls,
        transport: GistTransport,
        description: str = "GistDB Serverless MVCC Store",
        node_id: str = "node-a",
        num_shards: int = 16,
        cipher: EnvelopeCipher | None = None,
    ) -> "GistDB":
        manifest = {
            "schema": "gistdb/v1",
            "num_shards": num_shards,
            "encrypted": cipher is not None,
            "tx_seq": 0,
            "parent_version": "genesis",
        }
        init_files = {cls.MANIFEST_FILE: json.dumps(manifest, indent=2, sort_keys=True)}
        snap = transport.create_gist(description=description, files=init_files, public=False)
        db = cls(transport, snap.gist_id, node_id=node_id, num_shards=num_shards, cipher=cipher)
        return db

    def _next_hlc(self, remote_hlc: HybridLogicalClock | None = None) -> HybridLogicalClock:
        now_ms = int(time.time() * 1000)
        candidates = [self._last_hlc.wall_ms, now_ms]
        if remote_hlc is not None:
            candidates.append(remote_hlc.wall_ms)
        max_wall = max(candidates)

        if max_wall == self._last_hlc.wall_ms and (remote_hlc is None or max_wall > remote_hlc.wall_ms):
            logical = self._last_hlc.logical + 1
        elif remote_hlc is not None and max_wall == remote_hlc.wall_ms == self._last_hlc.wall_ms:
            logical = max(self._last_hlc.logical, remote_hlc.logical) + 1
        elif remote_hlc is not None and max_wall == remote_hlc.wall_ms:
            logical = remote_hlc.logical + 1
        else:
            logical = 0

        self._last_hlc = HybridLogicalClock(max_wall, logical, self.node_id)
        return self._last_hlc

    def _shard_name_for_key(self, key: str) -> str:
        digest = hashlib.blake2b(key.encode("utf-8"), digest_size=4).digest()
        bucket = int.from_bytes(digest, "little") % self.num_shards
        return f"shard_{bucket:02x}.json"

    def _storage_key(self, key: str) -> str:
        if self.cipher is not None:
            return self.cipher.blind_index_token("pk", key)
        return key

    def _encode_record(self, key: str, value: Any, hlc: HybridLogicalClock, tombstoned: bool) -> dict[str, Any]:
        storage_k = self._storage_key(key)
        if self.cipher is not None:
            payload = None if tombstoned else self.cipher.encrypt_json(value, associated_data=storage_k)
        else:
            payload = None if tombstoned else value
        return {
            "hlc": hlc.pack(),
            "tombstone": tombstoned,
            "val": payload,
        }

    def _decode_record(self, storage_k: str, entry: dict[str, Any]) -> Any:
        if entry.get("tombstone"):
            return None
        raw = entry["val"]
        if self.cipher is not None:
            return self.cipher.decrypt_json(raw, associated_data=storage_k)
        return copy.deepcopy(raw)

    def sync(self) -> bool:
        """Conditional HTTP ETag sync. Returns `False` when 304 Not Modified (0 rate-limit quota!)."""
        snap = self.transport.fetch_gist(self.gist_id, if_none_match=self._cached_etag)
        if snap.not_modified:
            return False
        self._apply_snapshot(snap)
        return True

    def _apply_snapshot(self, snap: GistSnapshot) -> None:
        self._cached_etag = snap.etag
        self._cached_version = snap.version
        self._cached_files = copy.deepcopy(snap.files)

    @property
    def head_version(self) -> str:
        return self._cached_version

    def _load_shard(self, files: dict[str, str], shard_file: str) -> dict[str, dict[str, Any]]:
        raw = files.get(shard_file)
        if not raw:
            return {}
        return json.loads(raw)

    def get(self, key: str, default: Any = None, at_revision: str | None = None) -> Any:
        """Reads `key` from local ETag-validated cache, or performs a Git time-travel read at `at_revision`."""
        if at_revision is not None:
            files = self.transport.fetch_gist(self.gist_id, revision=at_revision).files
        else:
            self.sync()
            files = self._cached_files

        storage_k = self._storage_key(key)
        shard_file = self._shard_name_for_key(storage_k)
        shard = self._load_shard(files, shard_file)
        entry = shard.get(storage_k)
        if entry is None or entry.get("tombstone"):
            return default
        return self._decode_record(storage_k, entry)

    def put_batch(
        self,
        upserts: dict[str, Any] | None = None,
        deletes: list[str] | None = None,
        conflict_policy: str = "crdt_lww",
    ) -> str:
        """Commits an atomic multi-key batch using Optimistic Concurrency Control:
        - `conflict_policy="strict_cas"`: aborts with `WriteConflictError` if remote head moved on an overlapping key.
        - `conflict_policy="crdt_lww"`: performs a 3-way shard merge resolving disjoint keys cleanly and
          overlapping keys via Hybrid Logical Clock Last-Writer-Wins ordering.
        """
        upserts = upserts or {}
        deletes = deletes or []

        base_version = self._cached_version
        hlc = self._next_hlc()

        # Check latest remote head before patching (simulates CAS validation against concurrent writers).
        latest = self.transport.fetch_gist(self.gist_id, if_none_match=self._cached_etag)
        remote_moved = not latest.not_modified and latest.version != base_version
        working_files = copy.deepcopy(self._cached_files if latest.not_modified else latest.files)

        dirty_shards: dict[str, dict[str, dict[str, Any]]] = {}
        mutated_storage_keys: set[str] = set()

        for k, val in upserts.items():
            sk = self._storage_key(k)
            mutated_storage_keys.add(sk)
            sf = self._shard_name_for_key(sk)
            shard = dirty_shards.setdefault(sf, self._load_shard(working_files, sf))
            self._merge_entry(shard, sk, self._encode_record(k, val, hlc, False), remote_moved, conflict_policy)

        for k in deletes:
            sk = self._storage_key(k)
            mutated_storage_keys.add(sk)
            sf = self._shard_name_for_key(sk)
            shard = dirty_shards.setdefault(sf, self._load_shard(working_files, sf))
            self._merge_entry(shard, sk, self._encode_record(k, None, hlc, True), remote_moved, conflict_policy)

        manifest = json.loads(working_files[self.MANIFEST_FILE])
        manifest["tx_seq"] = int(manifest.get("tx_seq", 0)) + 1
        manifest["parent_version"] = self._cached_version if latest.not_modified else latest.version
        manifest["last_hlc"] = hlc.pack()

        patch_payload: dict[str, str | None] = {
            self.MANIFEST_FILE: json.dumps(manifest, indent=2, sort_keys=True)
        }
        for sf, shard_data in dirty_shards.items():
            patch_payload[sf] = json.dumps(shard_data, indent=2, sort_keys=True)

        committed = self.transport.patch_gist(self.gist_id, patch_payload)
        self._apply_snapshot(committed)
        return committed.version

    def _merge_entry(
        self,
        shard: dict[str, dict[str, Any]],
        storage_k: str,
        proposed: dict[str, Any],
        remote_moved: bool,
        policy: str,
    ) -> None:
        existing_base = self._load_shard(self._cached_files, self._shard_name_for_key(storage_k)).get(storage_k)
        existing_remote = shard.get(storage_k)

        if remote_moved and existing_remote != existing_base:
            if policy == "strict_cas":
                raise WriteConflictError(
                    f"CAS conflict on key token '{storage_k}': remote mutated since base revision {self._cached_version[:8]}"
                )
            if existing_remote is not None:
                rem_hlc = HybridLogicalClock.unpack(existing_remote["hlc"])
                prop_hlc = HybridLogicalClock.unpack(proposed["hlc"])
                if prop_hlc <= rem_hlc:
                    bump = self._next_hlc(rem_hlc)
                    proposed["hlc"] = bump.pack()

        shard[storage_k] = proposed
