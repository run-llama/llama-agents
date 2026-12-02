---
"llama-agents-control-plane": patch
---
Backups no longer write deployment Secrets in plaintext. Without `BACKUP_ENCRYPTION_PASSWORD`, Secret data is left out of the archive and the manifest records `secrets_omitted: true`; set the password (chart `controlPlane.objectStorage.backupEncryptionSecretRef`) to keep encrypted Secrets in backups.
