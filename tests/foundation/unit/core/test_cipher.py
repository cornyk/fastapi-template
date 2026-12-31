"""Secret cipher: authenticated, bound to AAD, rotatable, strict about formats."""

import base64
import os
import unittest
from unittest.mock import patch

from foundation.core.config.settings import ConfigurationError
from foundation.core.security import cipher as cipher_module
from foundation.core.security.cipher import (
    CipherError,
    CipherUnavailable,
    SecretCipher,
    parse_key_ring,
)

OLD = os.urandom(32)
NEW = os.urandom(32)


def text(key: bytes) -> str:
    return base64.urlsafe_b64encode(key).decode()


class SecretCipherTests(unittest.TestCase):
    def test_round_trip_is_bound_to_aad_and_randomized(self):
        cipher = SecretCipher(keys={"k1": OLD}, active_key_id="k1")
        first = cipher.encrypt(plaintext="secret", aad="owner:1:token")
        second = cipher.encrypt(plaintext="secret", aad="owner:1:token")
        self.assertNotEqual(first, second)
        self.assertTrue(first.startswith("v1.k1."))
        self.assertEqual(
            cipher.decrypt(ciphertext=first, aad="owner:1:token"), "secret"
        )
        with self.assertRaises(CipherError):
            cipher.decrypt(ciphertext=first, aad="owner:2:token")

    def test_nonce_comes_from_os_random_every_time(self):
        cipher = SecretCipher(keys={"k1": OLD}, active_key_id="k1")
        with patch.object(
            cipher_module.os, "urandom", side_effect=[b"\0" * 12, b"\1" * 12]
        ) as random:
            first = cipher.encrypt(plaintext="value", aad="a")
            second = cipher.encrypt(plaintext="value", aad="a")
        self.assertEqual(random.call_count, 2)
        self.assertNotEqual(first.split(".")[2], second.split(".")[2])

    def test_rotation_decrypts_old_values_and_flags_them(self):
        old = SecretCipher(keys={"k1": OLD}, active_key_id="k1")
        sealed = old.encrypt(plaintext="secret", aad="a")
        rotated = SecretCipher(keys={"k1": OLD, "k2": NEW}, active_key_id="k2")
        self.assertEqual(rotated.decrypt(ciphertext=sealed, aad="a"), "secret")
        self.assertTrue(rotated.needs_reencrypt(sealed))
        self.assertFalse(
            rotated.needs_reencrypt(rotated.encrypt(plaintext="x", aad="a"))
        )

    def test_tampered_unknown_or_malformed_ciphertexts_fail(self):
        cipher = SecretCipher(keys={"k1": OLD}, active_key_id="k1")
        sealed = cipher.encrypt(plaintext="secret", aad="a")
        version, key_id, nonce, body = sealed.split(".")
        flipped = body[:-2] + ("A" if body[-2] != "A" else "B") + body[-1]
        for value in (
            f"{version}.{key_id}.{nonce}.{flipped}",
            f"{version}.zz.{nonce}.{body}",
            f"v2.{key_id}.{nonce}.{body}",
            sealed + "=",
            "not-a-ciphertext",
        ):
            with self.subTest(value=value), self.assertRaises(CipherError):
                cipher.decrypt(ciphertext=value, aad="a")

    def test_unconfigured_cipher_refuses_every_operation(self):
        cipher = SecretCipher.from_key_ring(None)
        self.assertFalse(cipher.is_available)
        for call in (
            lambda: cipher.encrypt(plaintext="x", aad="a"),
            lambda: cipher.decrypt(ciphertext="v1.k1.a.b", aad="a"),
            lambda: cipher.needs_reencrypt("v1.k1.a.b"),
        ):
            with self.assertRaises(CipherUnavailable):
                call()

    def test_invalid_keys_are_rejected(self):
        for keys, active in (
            ({"k1": OLD}, "k2"),
            ({"K1": OLD}, "K1"),
            ({"k1": b"x"}, "k1"),
        ):
            with self.subTest(active=active), self.assertRaises(ValueError):
                SecretCipher(keys=keys, active_key_id=active)


class KeyRingTests(unittest.TestCase):
    def parse(self, keys, active):
        values = {"KEYS": keys, "ACTIVE": active}
        return parse_key_ring(values, keys_field="KEYS", active_field="ACTIVE")

    def test_parses_multiple_keys_and_hides_them(self):
        ring = self.parse(f"k1:{text(OLD)}, k2:{text(NEW).rstrip('=')}", "k2")
        self.assertEqual(dict(ring.keys), {"k1": OLD, "k2": NEW})
        self.assertEqual(ring.active_key_id, "k2")
        self.assertNotIn(text(OLD), repr(ring))
        self.assertIsNone(self.parse("", ""))

    def test_errors_name_fields_never_values(self):
        for keys, active in (
            (f"k1:{text(OLD)}", ""),
            ("", "k1"),
            ("k1", "k1"),
            (f"k1:{text(OLD)},k1:{text(NEW)}", "k1"),
            (f"k1:{text(b'short')}", "k1"),
            (f"k1:{text(OLD)}", "k9"),
        ):
            with self.subTest(keys=keys, active=active):
                with self.assertRaises(ConfigurationError) as caught:
                    self.parse(keys, active)
                self.assertNotIn(text(OLD), str(caught.exception))


if __name__ == "__main__":
    unittest.main()
