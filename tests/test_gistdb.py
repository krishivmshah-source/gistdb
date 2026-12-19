from __future__ import annotations

import unittest

from gistdb import EnvelopeCipher, GistDB, InMemoryGistServer, WriteConflictError


class TestGistDB(unittest.TestCase):
    def test_zero_quota_etag_304_caching(self) -> None:
        srv = InMemoryGistServer()
        db = GistDB.init_new(srv, num_shards=8)
        db.put_batch({"k1": {"hello": "world"}})
        charged_before = srv.rate_limit_charged_calls
        hits_before = srv.zero_quota_304_hits

        for _ in range(20):
            self.assertEqual(db.get("k1"), {"hello": "world"})

        self.assertEqual(srv.rate_limit_charged_calls, charged_before)
        self.assertEqual(srv.zero_quota_304_hits - hits_before, 20)

    def test_time_travel_and_tombstones(self) -> None:
        srv = InMemoryGistServer()
        db = GistDB.init_new(srv)
        r1 = db.put_batch({"cfg:timeout": 50})
        r2 = db.put_batch({"cfg:timeout": 250})
        r3 = db.put_batch(deletes=["cfg:timeout"])

        self.assertIsNone(db.get("cfg:timeout"))
        self.assertEqual(db.get("cfg:timeout", at_revision=r1), 50)
        self.assertEqual(db.get("cfg:timeout", at_revision=r2), 250)
        self.assertIsNone(db.get("cfg:timeout", at_revision=r3))

    def test_concurrent_strict_cas_vs_crdt_merge(self) -> None:
        srv = InMemoryGistServer()
        node_a = GistDB.init_new(srv, node_id="node-a")
        node_b = GistDB(srv, node_a.gist_id, node_id="node-b")

        node_a.put_batch({"shared": 1, "only_a": "alpha"})
        # node_b still holds genesis base revision -> strict_cas on "shared" must reject.
        with self.assertRaises(WriteConflictError):
            node_b.put_batch({"shared": 2}, conflict_policy="strict_cas")

        # Disjoint key under strict_cas succeeds cleanly via 3-way shard diff.
        node_b.put_batch({"only_b": "beta"}, conflict_policy="strict_cas")
        self.assertEqual(node_a.get("only_b"), "beta")
        self.assertEqual(node_b.get("only_a"), "alpha")

        # Overlapping key under crdt_lww resolves deterministically via HLC.
        node_a.put_batch({"shared": 10})
        node_b.put_batch({"shared": 20}, conflict_policy="crdt_lww")
        self.assertEqual(node_a.get("shared"), 20)

    def test_zero_knowledge_encryption_and_tamper_detection(self) -> None:
        srv = InMemoryGistServer()
        cipher = EnvelopeCipher("super-secret-passphrase")
        db = GistDB.init_new(srv, cipher=cipher)
        db.put_batch({"secret:api_key": "sk-live-987654321"})

        # Verify plaintext never appears anywhere in raw Gist files on server
        raw_dump = str(srv.gists[db.gist_id][-1].files)
        self.assertNotIn("secret:api_key", raw_dump)
        self.assertNotIn("sk-live-987654321", raw_dump)

        # Authorized reader decrypts seamlessly
        self.assertEqual(db.get("secret:api_key"), "sk-live-987654321")

        # Wrong key fails HMAC authentication
        wrong_reader = GistDB(srv, db.gist_id, cipher=EnvelopeCipher("wrong-passphrase"))
        self.assertIsNone(wrong_reader.get("secret:api_key"))


if __name__ == "__main__":
    unittest.main()
