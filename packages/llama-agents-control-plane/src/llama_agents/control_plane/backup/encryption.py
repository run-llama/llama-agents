"""AES-256-GCM encryption/decryption with PBKDF2 key derivation.

Wire format: [16-byte salt][12-byte nonce][ciphertext + 16-byte GCM auth tag]

Each value carries its own salt, so it can be decrypted on its own. The values of one
archive share a salt, and archives written by older versions have a salt per value.
"""

from __future__ import annotations

import os

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2HMAC

SALT_LENGTH = 16
NONCE_LENGTH = 12
KEY_LENGTH = 32  # AES-256
PBKDF2_ITERATIONS = 600_000


def _derive_key(password: str, salt: bytes) -> bytes:
    """Derive a 256-bit key from a password and salt using PBKDF2-SHA256."""
    kdf = PBKDF2HMAC(
        algorithm=hashes.SHA256(),
        length=KEY_LENGTH,
        salt=salt,
        iterations=PBKDF2_ITERATIONS,
    )
    return kdf.derive(password.encode("utf-8"))


class ArchiveCipher:
    """Encrypts or decrypts the secrets of one backup archive with a password.

    Deriving a key is slow on purpose, so the key of each salt is derived once and kept
    for the life of this object. Create one per archive operation and let it go afterwards:
    that gives each archive its own salt and keeps no key in memory between backups.

    A key encrypts many values, so each gets a fresh random nonce. AES-GCM allows that for
    up to 2**32 values per key (NIST SP 800-38D).
    """

    def __init__(self, password: str) -> None:
        self._password = password
        self._salt = os.urandom(SALT_LENGTH)
        self._keys: dict[bytes, AESGCM] = {}

    def _key(self, salt: bytes) -> AESGCM:
        if salt not in self._keys:
            self._keys[salt] = AESGCM(_derive_key(self._password, salt))
        return self._keys[salt]

    def encrypt(self, plaintext: bytes) -> bytes:
        """Encrypt plaintext with AES-256-GCM.

        Returns wire format: [16-byte salt][12-byte nonce][ciphertext + 16-byte GCM tag]
        """
        nonce = os.urandom(NONCE_LENGTH)
        ciphertext = self._key(self._salt).encrypt(nonce, plaintext, None)
        return self._salt + nonce + ciphertext

    def decrypt(self, data: bytes) -> bytes:
        """Decrypt AES-256-GCM encrypted data.

        Expects wire format: [16-byte salt][12-byte nonce][ciphertext + 16-byte GCM tag]

        Raises:
            cryptography.exceptions.InvalidTag: if password is wrong or data is tampered.
            ValueError: if data is too short to contain the header.
        """
        min_length = SALT_LENGTH + NONCE_LENGTH + 16  # at least the auth tag
        if len(data) < min_length:
            raise ValueError(
                f"Encrypted data too short: {len(data)} bytes, minimum {min_length}"
            )
        salt = data[:SALT_LENGTH]
        nonce = data[SALT_LENGTH : SALT_LENGTH + NONCE_LENGTH]
        ciphertext = data[SALT_LENGTH + NONCE_LENGTH :]
        return self._key(salt).decrypt(nonce, ciphertext, None)
