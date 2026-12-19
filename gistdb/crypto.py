"""Zero-dependency Authenticated Envelope Encryption (PBKDF2-SHA256 + SHAKE256-CTR + HMAC-SHA256)
and Blind HMAC Secondary Index Tokens so GistDB can treat public/secret GitHub infrastructure as
untrusted zero-knowledge storage.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
from typing import Any


class EnvelopeCipher:
    """Encrypt-then-MAC envelope cipher built exclusively on Python's audited `hashlib`/`hmac` C-extensions."""

    VERSION = "enc-v1"

    def __init__(self, passphrase: str, salt: bytes | None = None) -> None:
        self.salt = salt or hashlib.sha256(b"gistdb-deterministic-domain").digest()[:16]
        master = hashlib.pbkdf2_hmac("sha256", passphrase.encode("utf-8"), self.salt, 60_000, dklen=64)
        self._enc_key = master[:32]
        self._mac_key = master[32:64]

    def blind_index_token(self, field: str, value: Any) -> str:
        """Deterministic HMAC token allowing equality index lookups without revealing plaintext."""
        canonical = f"{field}={json.dumps(value, sort_keys=True)}".encode("utf-8")
        return hmac.new(self._mac_key, canonical, hashlib.sha256).hexdigest()[:24]

    def encrypt_json(self, obj: Any, associated_data: str = "") -> str:
        plaintext = json.dumps(obj, separators=(",", ":"), sort_keys=True).encode("utf-8")
        nonce = os.urandom(16)
        keystream = hashlib.shake_256(self._enc_key + nonce).digest(len(plaintext))
        ciphertext = bytes(p ^ k for p, k in zip(plaintext, keystream))

        mac = hmac.new(self._mac_key, digestmod=hashlib.sha256)
        mac.update(self.VERSION.encode("ascii"))
        mac.update(nonce)
        mac.update(associated_data.encode("utf-8"))
        mac.update(ciphertext)
        tag = mac.digest()

        envelope = {
            "v": self.VERSION,
            "n": base64.urlsafe_b64encode(nonce).decode("ascii"),
            "c": base64.urlsafe_b64encode(ciphertext).decode("ascii"),
            "t": base64.urlsafe_b64encode(tag).decode("ascii"),
        }
        return json.dumps(envelope, separators=(",", ":"))

    def decrypt_json(self, payload: str, associated_data: str = "") -> Any:
        env = json.loads(payload)
        if env.get("v") != self.VERSION:
            raise ValueError(f"Unsupported cipher envelope version: {env.get('v')}")
        nonce = base64.urlsafe_b64decode(env["n"])
        ciphertext = base64.urlsafe_b64decode(env["c"])
        tag = base64.urlsafe_b64decode(env["t"])

        mac = hmac.new(self._mac_key, digestmod=hashlib.sha256)
        mac.update(self.VERSION.encode("ascii"))
        mac.update(nonce)
        mac.update(associated_data.encode("utf-8"))
        mac.update(ciphertext)
        if not hmac.compare_digest(mac.digest(), tag):
            raise ValueError("HMAC authentication failed - tampered ciphertext or wrong key")

        keystream = hashlib.shake_256(self._enc_key + nonce).digest(len(ciphertext))
        plaintext = bytes(c ^ k for c, k in zip(ciphertext, keystream))
        return json.loads(plaintext.decode("utf-8"))
