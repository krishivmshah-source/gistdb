# gistdb

`gistdb` is a small Python library that uses a GitHub Gist as a sharded, versioned JSON key-value store with optional client-side authenticated encryption. It uses only the Python 3.11+ standard library.

## Design notes

- **Conditional ETag reads**: GitHub's REST API does not deduct rate-limit quota on `HTTP 304 Not Modified` responses. `GistDB` sends `If-None-Match` on `sync()` and serves reads from its local shard cache when nothing changed upstream.
- **16-file sharding**: Keys are hashed (`BLAKE2b-32 mod 16`) across `shard_00.json` .. `shard_0f.json`. Batch updates only include modified shards in the `PATCH /gists/{id}` body.
- **Concurrency control**: Supports strict compare-and-swap (`conflict_policy="strict_cas"`, which rejects overlapping concurrent edits while permitting disjoint key updates) and Hybrid Logical Clock LWW merge (`conflict_policy="crdt_lww"`).
- **Historical reads**: Because every Gist edit creates a Git commit, passing `at_revision=<sha>` reads key state at an earlier point in time.
- **Client-side encryption**: Passing an `EnvelopeCipher` derives encryption and MAC keys via `PBKDF2-HMAC-SHA256`, encrypts values with `SHAKE256` stream XOR + `HMAC-SHA256` (Encrypt-then-MAC), and replaces plain key names with 24-hex HMAC tokens.

## Quickstart

```bash
PYTHONPATH=. python3 -m unittest discover -s tests -v
PYTHONPATH=. python3 -m gistdb.cli demo
```

```python
import os
from gistdb import EnvelopeCipher, GistDB, LiveGitHubGistTransport

transport = LiveGitHubGistTransport(token=os.environ["GITHUB_TOKEN"])
cipher = EnvelopeCipher(passphrase="local-passphrase")

db = GistDB.init_new(transport, node_id="worker-1", cipher=cipher)
r1 = db.put_batch({"account:42": {"plan": "starter"}})
r2 = db.put_batch({"account:42": {"plan": "pro"}})

print(db.get("account:42"))                    # {'plan': 'pro'}
print(db.get("account:42", at_revision=r1))    # {'plan': 'starter'}
```

## License

MIT
