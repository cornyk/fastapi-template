"""Authenticated encryption of small secrets at rest, with key rotation.

Values are sealed with AES-256-GCM into the text form
``v1.<key id>.<base64url nonce>.<base64url ciphertext and tag>``. Every
encryption uses the active key and a fresh random 96-bit nonce; decryption
accepts any configured key, so keys rotate by adding a new active key and
re-encrypting stored values (needs_reencrypt tells which ones). Callers pass
associated data (AAD) that binds a value to its place, such as
"<owner>:<id>:<field>", so a ciphertext copied elsewhere fails to decrypt.

parse_key_ring() reads a key list such as ``k1:<base64url 32 bytes>,k2:...``
plus the active key ID from two configuration fields. Nothing here logs or
caches plaintext or keys.
"""

import base64
import binascii
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from foundation.core.config.settings import ConfigurationError

# Ciphertext format version prefix.
_FORMAT_VERSION = "v1"
# Key IDs are 1-16 lowercase letters or digits; they appear in ciphertexts.
KEY_ID_PATTERN = re.compile(r"[a-z0-9]{1,16}")
# AES-256 key length in bytes.
KEY_BYTES = 32
# GCM nonce (96 bits), new for every encryption and never reused.
_NONCE_BYTES = 12
# GCM authentication tag (128 bits), appended to the ciphertext.
_TAG_BYTES = 16


class CipherUnavailable(RuntimeError):
    """No key is configured, so nothing can be encrypted or decrypted."""


class CipherError(ValueError):
    """A ciphertext is malformed, uses an unknown key, was altered or has other AAD."""


@dataclass(frozen=True, slots=True)
class KeyRing:
    """Validated keys by ID and the active key; repr hides the keys."""

    keys: Mapping[str, bytes] = field(repr=False)
    active_key_id: str


def _b64encode(value: bytes) -> str:
    """base64url without padding."""
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def _b64decode(value: str) -> bytes:
    """Decode canonical unpadded base64url; anything else raises ValueError."""
    if not re.fullmatch(r"[A-Za-z0-9_-]+", value):
        raise ValueError("Invalid base64url text")
    try:
        decoded = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    except (binascii.Error, ValueError) as error:
        raise ValueError("Invalid base64url text") from error
    # Canonical only: unused trailing bits must be zero, so one text per value.
    if _b64encode(decoded) != value:
        raise ValueError("Non-canonical base64url text")
    return decoded


def parse_key_ring(
    values: Mapping[str, str | None], *, keys_field: str, active_field: str
) -> KeyRing | None:
    """Read and validate a key ring from two configuration fields.

    Both fields absent returns None (the host treats the cipher as not
    configured). Only one of them, malformed entries, duplicate IDs, keys that
    are not 32 bytes or an active ID outside the list raise ConfigurationError
    naming the fields, never their values.
    """
    raw_keys = (values.get(keys_field) or "").strip()
    active = (values.get(active_field) or "").strip()
    if not raw_keys and not active:
        return None
    if not raw_keys or not active:
        raise ConfigurationError(
            f"{keys_field}, {active_field}: both must be configured together"
        )
    keys: dict[str, bytes] = {}
    for entry in raw_keys.split(","):
        key_id, separator, encoded = entry.strip().partition(":")
        if (
            not separator
            or not KEY_ID_PATTERN.fullmatch(key_id)
            or key_id in keys
            or not re.fullmatch(r"[A-Za-z0-9_-]+={0,2}", encoded)
        ):
            raise ConfigurationError(f"{keys_field}: invalid entry")
        try:
            key = base64.urlsafe_b64decode(
                encoded.rstrip("=") + "=" * (-len(encoded.rstrip("=")) % 4)
            )
        except (binascii.Error, ValueError) as error:
            raise ConfigurationError(f"{keys_field}: invalid entry") from error
        if len(key) != KEY_BYTES:
            raise ConfigurationError(f"{keys_field}: each key must be 32 bytes")
        keys[key_id] = key
    if active not in keys:
        raise ConfigurationError(f"{active_field}: must name a configured key")
    return KeyRing(keys=MappingProxyType(keys), active_key_id=active)


class SecretCipher:
    """Encrypt with the active key, decrypt with any configured key.

    An empty key ring (no keys and no active ID) is a valid "not configured"
    state in which every operation raises CipherUnavailable.
    """

    def __init__(self, *, keys: Mapping[str, bytes], active_key_id: str | None) -> None:
        """Validate the keys; partial or malformed rings raise ValueError."""
        if not keys and active_key_id is None:
            self._ciphers: Mapping[str, AESGCM] = MappingProxyType({})
            self._active_key_id: str | None = None
            return
        if active_key_id not in keys:
            raise ValueError("Active cipher key is not configured")
        for key_id, key in keys.items():
            if not KEY_ID_PATTERN.fullmatch(key_id) or len(key) != KEY_BYTES:
                raise ValueError("Invalid cipher key")
        self._ciphers = MappingProxyType(
            {key_id: AESGCM(key) for key_id, key in keys.items()}
        )
        self._active_key_id = active_key_id

    @classmethod
    def from_key_ring(cls, ring: KeyRing | None) -> "SecretCipher":
        """A cipher for a parsed ring; None gives the not-configured cipher."""
        if ring is None:
            return cls(keys={}, active_key_id=None)
        return cls(keys=ring.keys, active_key_id=ring.active_key_id)

    @property
    def is_available(self) -> bool:
        """Whether keys are configured."""
        return self._active_key_id is not None

    @property
    def active_key_id(self) -> str | None:
        """Key ID used for new encryptions; None when not configured."""
        return self._active_key_id

    @staticmethod
    def key_id_of(ciphertext: str) -> str:
        """The key ID of a ciphertext without decrypting; bad formats raise CipherError."""
        parts = ciphertext.split(".")
        if (
            len(parts) != 4
            or parts[0] != _FORMAT_VERSION
            or not KEY_ID_PATTERN.fullmatch(parts[1])
        ):
            raise CipherError("Invalid ciphertext format")
        return parts[1]

    def encrypt(self, *, plaintext: str, aad: str) -> str:
        """Seal a non-empty value with the active key and a fresh nonce."""
        if self._active_key_id is None:
            raise CipherUnavailable("Cipher keys are not configured")
        if not plaintext:
            raise ValueError("Plaintext must not be empty")
        nonce = os.urandom(_NONCE_BYTES)
        sealed = self._ciphers[self._active_key_id].encrypt(
            nonce, plaintext.encode("utf-8"), aad.encode("utf-8")
        )
        return ".".join(
            (
                _FORMAT_VERSION,
                self._active_key_id,
                _b64encode(nonce),
                _b64encode(sealed),
            )
        )

    def decrypt(self, *, ciphertext: str, aad: str) -> str:
        """Open and authenticate a value; any mismatch raises CipherError."""
        if self._active_key_id is None:
            raise CipherUnavailable("Cipher keys are not configured")
        try:
            key_id = self.key_id_of(ciphertext)
            _, _, nonce_text, sealed_text = ciphertext.split(".")
            nonce = _b64decode(nonce_text)
            sealed = _b64decode(sealed_text)
            if len(nonce) != _NONCE_BYTES or len(sealed) <= _TAG_BYTES:
                raise ValueError("Invalid ciphertext length")
            cipher = self._ciphers.get(key_id)
            if cipher is None:
                raise ValueError("Unknown cipher key")
            return cipher.decrypt(nonce, sealed, aad.encode("utf-8")).decode("utf-8")
        except CipherError:
            raise
        except (ValueError, InvalidTag, UnicodeDecodeError) as error:
            raise CipherError("Ciphertext cannot be decrypted") from error

    def needs_reencrypt(self, ciphertext: str) -> bool:
        """Whether a ciphertext uses a key other than the active one."""
        if self._active_key_id is None:
            raise CipherUnavailable("Cipher keys are not configured")
        return self.key_id_of(ciphertext) != self._active_key_id
