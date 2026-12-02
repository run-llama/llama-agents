---
"llama-agents-control-plane": patch
---
Backups no longer write deployment Secrets in plaintext. Without `BACKUP_ENCRYPTION_PASSWORD`, Secret data is left out of the archive (the manifest records `secrets_omitted: true` and the backup logs a warning). Set `BACKUP_ALLOW_PLAINTEXT_SECRETS=true` to restore the previous behaviour for local use.
