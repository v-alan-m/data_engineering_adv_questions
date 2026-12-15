import base64
import os
from abc import ABC, abstractmethod
from dataclasses import dataclass

from cryptography.hazmat.primitives.ciphers.aead import AESGCM


class KeyDestroyedError(Exception):
    """Raised when attempting to decrypt PII for a GDPR-erased user."""


class KeyVault(ABC):
    @abstractmethod
    def get_or_create_dek(self, user_id: str) -> bytes:
        pass

    @abstractmethod
    def get_dek(self, user_id: str) -> bytes:
        pass

    @abstractmethod
    def crypto_shred(self, user_id: str) -> bool:
        pass


class InMemoryPiiKeyVault(KeyVault):
    """Simulates a dedicated per-user Data Encryption Key (DEK) store."""

    def __init__(self) -> None:
        self._keys: dict[str, bytes] = {}
        self._shredded_users: set[str] = set()

    def get_or_create_dek(self, user_id: str) -> bytes:
        if user_id in self._shredded_users:
            raise KeyDestroyedError(f"User {user_id} has been crypto-shredded under GDPR.")
        if user_id not in self._keys:
            self._keys[user_id] = AESGCM.generate_key(bit_length=256)
        return self._keys[user_id]

    def get_dek(self, user_id: str) -> bytes:
        if user_id in self._shredded_users or user_id not in self._keys:
            raise KeyDestroyedError(f"DEK unavailable or destroyed for user {user_id}.")
        return self._keys[user_id]

    def crypto_shred(self, user_id: str) -> bool:
        existed = user_id in self._keys
        self._keys.pop(user_id, None)
        self._shredded_users.add(user_id)
        return existed


@dataclass(frozen=True)
class CryptoShredderConfig:
    pii_fields: tuple[str, ...] = ("email", "full_name", "ip_address")
    erased_placeholder: str = "[GDPR_ERASED]"


class PiiCryptoTransformer:
    """Encrypts PII columns at ingestion and safely resolves erased records at read time."""

    def __init__(self, vault: KeyVault, config: CryptoShredderConfig) -> None:
        self._vault = vault
        self._config = config

    def protect_record(self, user_id: str, record: dict) -> dict:
        dek = self._vault.get_or_create_dek(user_id)
        aesgcm = AESGCM(dek)
        protected = dict(record)
        for field_name in self._config.pii_fields:
            raw_val = protected.get(field_name)
            if raw_val is not None:
                nonce = os.urandom(12)
                ciphertext = aesgcm.encrypt(nonce, str(raw_val).encode("utf-8"), None)
                protected[field_name] = base64.b64encode(nonce + ciphertext).decode("ascii")
        return protected

    def reveal_record(self, user_id: str, protected_record: dict) -> dict:
        revealed = dict(protected_record)
        try:
            dek = self._vault.get_dek(user_id)
            aesgcm = AESGCM(dek)
        except KeyDestroyedError:
            for field_name in self._config.pii_fields:
                if field_name in revealed:
                    revealed[field_name] = self._config.erased_placeholder
            return revealed
        for field_name in self._config.pii_fields:
            encoded = revealed.get(field_name)
            if encoded is not None:
                blob = base64.b64decode(encoded.encode("ascii"))
                nonce, ciphertext = blob[:12], blob[12:]
                plaintext = aesgcm.decrypt(nonce, ciphertext, None).decode("utf-8")
                revealed[field_name] = plaintext
        return revealed
