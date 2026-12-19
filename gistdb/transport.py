"""Gist Transport Layer: Live GitHub REST API (`api.github.com/gists`) + Deterministic Multi-Writer
In-Memory Gist Emulator with HTTP ETag (`304 Not Modified`) Zero-Quota Tracking and Revision History.
"""
from __future__ import annotations

import copy
import hashlib
import json
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Protocol


@dataclass
class GistSnapshot:
    gist_id: str
    version: str
    etag: str
    files: dict[str, str]
    not_modified: bool = False


class GistTransport(Protocol):
    def create_gist(self, description: str, files: dict[str, str], public: bool = False) -> GistSnapshot: ...
    def fetch_gist(self, gist_id: str, if_none_match: str | None = None, revision: str | None = None) -> GistSnapshot: ...
    def patch_gist(self, gist_id: str, files: dict[str, str | None]) -> GistSnapshot: ...


@dataclass
class InMemoryGistServer:
    """Thread/client-agnostic GitHub Gist server emulator supporting full Git-style revision history,
    RFC 7232 `If-None-Match` -> `304 Not Modified`, and GitHub rate-limit quota accounting.
    """

    gists: dict[str, list[GistSnapshot]] = field(default_factory=dict)
    rate_limit_charged_calls: int = 0
    zero_quota_304_hits: int = 0

    def _compute_rev(self, parent_rev: str, files: dict[str, str]) -> str:
        h = hashlib.sha256(parent_rev.encode("utf-8"))
        for k in sorted(files):
            h.update(k.encode("utf-8"))
            h.update(b"\0")
            h.update(files[k].encode("utf-8"))
        return h.hexdigest()[:40]

    def create_gist(self, description: str, files: dict[str, str], public: bool = False) -> GistSnapshot:
        _ = (description, public)
        self.rate_limit_charged_calls += 1
        gist_id = hashlib.sha1(f"gist-{len(self.gists)}-{sorted(files.keys())}".encode()).hexdigest()[:20]
        clean_files = dict(files)
        rev = self._compute_rev("root", clean_files)
        snap = GistSnapshot(
            gist_id=gist_id,
            version=rev,
            etag=f'W/"{rev[:16]}"',
            files=copy.deepcopy(clean_files),
        )
        self.gists[gist_id] = [snap]
        return copy.deepcopy(snap)

    def fetch_gist(
        self,
        gist_id: str,
        if_none_match: str | None = None,
        revision: str | None = None,
    ) -> GistSnapshot:
        history = self.gists[gist_id]
        if revision is not None:
            self.rate_limit_charged_calls += 1
            for snap in history:
                if snap.version == revision:
                    return copy.deepcopy(snap)
            raise KeyError(f"Unknown Gist revision: {revision}")

        head = history[-1]
        if if_none_match is not None and if_none_match == head.etag:
            # GitHub REST API does NOT deduct rate-limit quota on HTTP 304 Not Modified.
            self.zero_quota_304_hits += 1
            return GistSnapshot(
                gist_id=gist_id,
                version=head.version,
                etag=head.etag,
                files={},
                not_modified=True,
            )

        self.rate_limit_charged_calls += 1
        return copy.deepcopy(head)

    def patch_gist(self, gist_id: str, files: dict[str, str | None]) -> GistSnapshot:
        self.rate_limit_charged_calls += 1
        history = self.gists[gist_id]
        merged = copy.deepcopy(history[-1].files)
        for fname, content in files.items():
            if content is None:
                merged.pop(fname, None)
            else:
                merged[fname] = content
        rev = self._compute_rev(history[-1].version, merged)
        snap = GistSnapshot(
            gist_id=gist_id,
            version=rev,
            etag=f'W/"{rev[:16]}"',
            files=merged,
        )
        history.append(snap)
        return copy.deepcopy(snap)


class LiveGitHubGistTransport:
    """Production transport backed by `https://api.github.com/gists` using conditional ETag headers."""

    def __init__(self, token: str, api_base: str = "https://api.github.com") -> None:
        self.token = token
        self.api_base = api_base.rstrip("/")

    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        hdrs = {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {self.token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "gistdb-mvcc/0.1.0",
        }
        if extra:
            hdrs.update(extra)
        return hdrs

    def create_gist(self, description: str, files: dict[str, str], public: bool = False) -> GistSnapshot:
        body = json.dumps(
            {
                "description": description,
                "public": public,
                "files": {k: {"content": v} for k, v in files.items()},
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            f"{self.api_base}/gists",
            data=body,
            headers=self._headers({"Content-Type": "application/json"}),
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            etag = resp.headers.get("ETag", "")
            return self._parse_payload(payload, etag)

    def fetch_gist(
        self,
        gist_id: str,
        if_none_match: str | None = None,
        revision: str | None = None,
    ) -> GistSnapshot:
        url = f"{self.api_base}/gists/{gist_id}" + (f"/{revision}" if revision else "")
        extra = {"If-None-Match": if_none_match} if (if_none_match and not revision) else None
        req = urllib.request.Request(url, headers=self._headers(extra), method="GET")
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
                etag = resp.headers.get("ETag", "")
                return self._parse_payload(payload, etag)
        except urllib.error.HTTPError as exc:
            if exc.code == 304:
                return GistSnapshot(
                    gist_id=gist_id,
                    version="",
                    etag=if_none_match or "",
                    files={},
                    not_modified=True,
                )
            raise

    def patch_gist(self, gist_id: str, files: dict[str, str | None]) -> GistSnapshot:
        patch_files = {
            k: (None if v is None else {"content": v})
            for k, v in files.items()
        }
        body = json.dumps({"files": patch_files}).encode("utf-8")
        req = urllib.request.Request(
            f"{self.api_base}/gists/{gist_id}",
            data=body,
            headers=self._headers({"Content-Type": "application/json"}),
            method="PATCH",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            etag = resp.headers.get("ETag", "")
            return self._parse_payload(payload, etag)

    @staticmethod
    def _parse_payload(payload: dict, etag: str) -> GistSnapshot:
        history = payload.get("history") or []
        version = history[0]["version"] if history else payload.get("updated_at", "")
        files = {name: meta.get("content", "") for name, meta in payload.get("files", {}).items()}
        return GistSnapshot(
            gist_id=payload["id"],
            version=version,
            etag=etag,
            files=files,
        )
