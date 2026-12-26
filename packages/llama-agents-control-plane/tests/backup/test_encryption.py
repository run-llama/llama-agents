"""Tests for encryption round-trip."""

from __future__ import annotations

import pytest
from cryptography.exceptions import InvalidTag
from llama_agents.control_plane.backup.encryption import (
    NONCE_LENGTH,
    SALT_LENGTH,
    ArchiveCipher,
)


def test_round_trip() -> None:
    plaintext = b"hello world"
    ciphertext = ArchiveCipher("test-password").encrypt(plaintext)
    assert ArchiveCipher("test-password").decrypt(ciphertext) == plaintext


def test_tampered_ciphertext_raises_invalid_tag() -> None:
    ciphertext = ArchiveCipher("pw").encrypt(b"some data")
    corrupted = bytearray(ciphertext)
    corrupted[-1] ^= 0xFF
    with pytest.raises(InvalidTag):
        ArchiveCipher("pw").decrypt(bytes(corrupted))


def test_wrong_password_raises_invalid_tag() -> None:
    ciphertext = ArchiveCipher("correct-password").encrypt(b"secret")
    with pytest.raises(InvalidTag):
        ArchiveCipher("wrong-password").decrypt(ciphertext)


def test_empty_plaintext_round_trip() -> None:
    ciphertext = ArchiveCipher("pw").encrypt(b"")
    assert ArchiveCipher("pw").decrypt(ciphertext) == b""


def test_short_data_raises_value_error() -> None:
    min_length = SALT_LENGTH + NONCE_LENGTH + 16
    too_short = b"\x00" * (min_length - 1)
    with pytest.raises(ValueError, match="too short"):
        ArchiveCipher("pw").decrypt(too_short)


def test_values_of_one_archive_share_the_salt_but_never_a_nonce() -> None:
    cipher = ArchiveCipher("pw")
    values = [cipher.encrypt(b"same secret") for _ in range(1_500)]
    nonce_end = SALT_LENGTH + NONCE_LENGTH
    assert len({value[:SALT_LENGTH] for value in values}) == 1
    assert len({value[SALT_LENGTH:nonce_end] for value in values}) == 1_500


def test_each_archive_gets_its_own_salt() -> None:
    first, second = (ArchiveCipher("pw").encrypt(b"same secret") for _ in range(2))
    assert first[:SALT_LENGTH] != second[:SALT_LENGTH]
