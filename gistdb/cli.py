"""CLI & Benchmark Runner for GistDB."""
from __future__ import annotations

import os
import sys
import time

from gistdb import EnvelopeCipher, GistDB, InMemoryGistServer, LiveGitHubGistTransport


def run_demo() -> None:
    print("=== GistDB: Serverless MVCC Encrypted Database over GitHub Gists & HTTP ETags ===")
    server = InMemoryGistServer()
    cipher = EnvelopeCipher(passphrase="correct-horse-battery-staple-2026")

    writer_a = GistDB.init_new(server, node_id="edge-london-1", num_shards=16, cipher=cipher)
    writer_b = GistDB(server, writer_a.gist_id, node_id="edge-edinburgh-2", num_shards=16, cipher=cipher)

    v1 = writer_a.put_batch({"user:42": {"tier": "pro", "region": "eu-west-2"}, "flag:awq": True})
    print(f"[tx1] Committed rev={v1[:12]} (encrypted shards on Gist {writer_a.gist_id})")

    # Concurrent disjoint + overlapping writes resolved via HLC LWW-Element-Map
    v2 = writer_a.put_batch({"user:42": {"tier": "enterprise", "region": "eu-west-2"}})
    v3 = writer_b.put_batch({"metrics:qps": 4970, "flag:dark_mode": True}, conflict_policy="crdt_lww")
    print(f"[tx2/tx3] Concurrent multi-writer merge succeeded -> head rev={v3[:12]}")

    # 25 repeated reads hitting HTTP 304 Not Modified (0 GitHub API rate-limit quota charged!)
    t0 = time.perf_counter()
    for _ in range(25):
        val = writer_b.get("user:42")
    dt_ms = (time.perf_counter() - t0) * 1000.0

    # Time-travel query back to v1.
    historical = writer_b.get("user:42", at_revision=v1)
    raw_gist_files = server.gists[writer_a.gist_id][-1].files
    sample_shard = next(v for k, v in raw_gist_files.items() if k.startswith("shard_"))

    print(f"Latest value      : {val}")
    print(f"Time-travel @ v1  : {historical}")
    print(f"Disjoint key      : metrics:qps = {writer_b.get('metrics:qps')}")
    print(
        f"GitHub Quota Stats: {server.zero_quota_304_hits} zero-quota HTTP 304 hits vs "
        f"{server.rate_limit_charged_calls} charged API calls ({dt_ms:.2f} ms for 25 cached reads)"
    )
    print(f"Zero-Knowledge Raw Gist Shard Preview:\n{sample_shard[:220]}...")


def main() -> None:
    cmd = sys.argv[1] if len(sys.argv) > 1 else "demo"
    if cmd == "live-check" and os.environ.get("GITHUB_TOKEN"):
        transport = LiveGitHubGistTransport(os.environ["GITHUB_TOKEN"])
        print(f"Live transport configured against {transport.api_base}")
    else:
        run_demo()


if __name__ == "__main__":
    main()
