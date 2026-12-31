# Cloud Backup

A unified backup tool that streams OCI registry artifacts and PostgreSQL databases directly to AWS S3 or Azure Blob Storage, with inline `age` encryption. Zero disk I/O — all data flows through memory pipes.

## Commands

```
cloud-backup oci backup          # Stream OCI artifacts to cloud storage
cloud-backup oci restore         # Restore a single OCI backup from cloud storage to a registry
cloud-backup oci restore-rolling # Restore the most recent backup per repo/month in a rolling window
cloud-backup oci download        # Download and decrypt an OCI backup archive to a local file
cloud-backup pg backup           # Stream a PostgreSQL pg_dump to cloud storage
cloud-backup pg restore          # Restore a PostgreSQL backup from cloud storage
cloud-backup pg download         # Download and decrypt a PostgreSQL backup file to a local file
cloud-backup pg audit-rotate     # Rotate a write-only audit table: archive + drop old rows to reclaim disk
```

## Shared flags (all subcommands)

| Flag | Env Variable | Description | Default |
| --- | --- | --- | --- |
| `--backup-storage-type` | `BACKUP_STORAGE_TYPE` | Cloud provider: `s3` or `azure` | `s3` |
| `--encryption-password` | `ENCRYPTION_PASSWORD` | Encrypts the stream using `age`. Required for `oci backup`, `pg backup` and `pg audit-rotate` unless `--allow-unencrypted` is set | *(none)* |
| `--allow-unencrypted` | `ALLOW_UNENCRYPTED` | Allow a backup to be written UNENCRYPTED when no `--encryption-password` is set. Without it, a missing password (for example a deleted or renamed secret key) makes the backup refuse to run, logging an ERROR and exiting non-zero, instead of silently writing plaintext. When set, every unencrypted run logs a `backup_unencrypted` WARN | `false` |
| `--dump-prefix` | `DUMP_PREFIX` | Prefix for the backup filename | `backup` |
| `--timeout` | `TIMEOUT` | Per-job stream timeout, e.g. `2h`, `90m` | `2h` |

---

## OCI — `cloud-backup oci`

Streams OCI artifact tarballs from a registry to cloud storage using `oras`. Output uses **deterministic naming**: the last path segment of each repository becomes the filename. Output format: `{repo-name}.tar.gz[.age]`. Re-running a backup overwrites the previous file. With `--append-rolling-months` the suffix `-{YYYY-MM}` is appended before the extension, yielding `{repo-name}-{YYYY-MM}.tar.gz[.age]`.

A backup holds every tagged artifact of the repository together with its referrers (attached SBOMs, attestations and signatures), and a restore puts them back. Artifacts that have no tag and are not attached to a tagged one are not included.

### OCI flags

| Flag | Env Variable | Description | Default |
| --- | --- | --- | --- |
| `--registry-host` | `REGISTRY_HOST` | Target OCI registry domain | *(required)* |
| `--registry-username` | `REGISTRY_USERNAME` | Registry authentication username | *(required)* |
| `--registry-token` | `REGISTRY_TOKEN` | Registry authentication token/password | *(required)* |
| `--max-concurrent-jobs` | `MAX_CONCURRENT_JOBS` | Simultaneous streams | `3` |
| `--plain-http` | `PLAIN_HTTP` | Use plain HTTP instead of HTTPS for the registry | `false` |

### `oci backup` flags

| Flag | Env Variable | Description |
| --- | --- | --- |
| `--registry-base-paths` | `REGISTRY_BASE_PATHS` | Comma-separated repository paths to back up |
| `--append-rolling-months` | `APPEND_ROLLING_MONTHS` | Append `YYYY-MM` suffix for current and previous month |

### `oci restore` flags

| Flag | Env Variable | Description |
| --- | --- | --- |
| `--backup-file` | `BACKUP_FILE` | Remote filename of the backup file in cloud storage |
| `--restore-to` | `RESTORE_TO` | Full target repository path in the registry: `namespace/repo` — must include the repo name, not just the namespace |

### `oci restore-rolling` flags

Restores a matrix of `repo × month` backups in one shot. Two mutually exclusive modes:

- **Mode A** (default): last N months ending at an optional anchor date. Expects backup files named `{repo}-{YYYY-MM}.tar.gz[.age]` in the configured storage bucket.
- **Mode B**: explicit inclusive date range `--from` / `--to`.

| Flag | Env Variable | Description | Default |
| --- | --- | --- | --- |
| `--restore-namespace` | `RESTORE_NAMESPACE` | Registry namespace to restore into | *(required)* |
| `--repos` | `REPOS` | Comma-separated repo names (without namespace) | *(required)* |
| `--months` | — | **Mode A**: number of recent months to restore | `2` |
| `--cutoff-date` | `CUTOFF_DATE` | **Mode A**: anchor date `YYYY-MM-DD`; defaults to today | today |
| `--from` | `FROM` | **Mode B**: start of date range `YYYY-MM-DD` | — |
| `--to` | `TO` | **Mode B**: end of date range `YYYY-MM-DD` | — |

> `--from`/`--to` and `--months`/`--cutoff-date` are mutually exclusive.

### OCI examples

```bash
# Backup two repos
cloud-backup oci backup \
  --registry-host registry.example.com \
  --registry-username admin \
  --registry-token "$TOKEN" \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --registry-base-paths "namespace/repo1,namespace/repo2" \
  --encryption-password "$ENC_PASSWORD"

# Backup with rolling months (backs up current + previous month variants)
cloud-backup oci backup \
  --registry-host registry.example.com \
  --registry-username admin \
  --registry-token "$TOKEN" \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --registry-base-paths "namespace/artifacts" \
  --append-rolling-months \
  --encryption-password "$ENC_PASSWORD"
# Produces files like:
#   artifacts-2026-04.tar.gz.age
#   artifacts-2026-03.tar.gz.age

# Restore to a different namespace (same repo name)
# List backup files first:
#   aws s3 ls s3://my-backup-bucket/
cloud-backup oci restore \
  --registry-host registry.example.com \
  --registry-username "$NEW_USERNAME" \
  --registry-token "$NEW_TOKEN" \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --backup-file "repo1.tar.gz" \
  --restore-to new-namespace/repo1
```

```bash
# restore-rolling — Mode A: last 2 months (default), repos in my-namespace
cloud-backup oci restore-rolling \
  --registry-host registry.example.com \
  --registry-username admin \
  --registry-token "$TOKEN" \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --restore-namespace my-namespace \
  --repos "rebom-artifacts,downloadable-artifacts"
# Fetches: rebom-artifacts-2026-03.tar.gz, rebom-artifacts-2026-04.tar.gz
#          downloadable-artifacts-2026-03.tar.gz, downloadable-artifacts-2026-04.tar.gz

# restore-rolling — Mode A: last 3 months ending at a specific date
cloud-backup oci restore-rolling \
  --registry-host registry.example.com \
  --registry-username admin --registry-token "$TOKEN" \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --restore-namespace my-namespace \
  --repos "rebom-artifacts" \
  --months 3 --cutoff-date 2026-03-01
# Restores: rebom-artifacts-2026-01.tar.gz, rebom-artifacts-2026-02.tar.gz, rebom-artifacts-2026-03.tar.gz

# restore-rolling — Mode B: explicit range
cloud-backup oci restore-rolling \
  --registry-host registry.example.com \
  --registry-username admin --registry-token "$TOKEN" \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --restore-namespace my-namespace \
  --repos "rebom-artifacts,downloadable-artifacts" \
  --from 2025-11-01 --to 2026-01-31
# Restores Nov-2025, Dec-2025, Jan-2026 for each repo
```

### `oci download` flags

Downloads a backup archive from cloud storage to a local file. Decrypts it if it has a `.age` suffix.
No registry credentials required.

| Flag | Env Variable | Description |
| --- | --- | --- |
| `--backup-file` | `BACKUP_FILE` | Remote backup file name in cloud storage |
| `--output` | `OUTPUT` | Local output file path |

```bash
# Download and decrypt an OCI backup archive for manual inspection or push
cloud-backup oci download \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --backup-file "repo1.tar.gz.age" \
  --encryption-password "$ENC_PASSWORD" \
  --output ./repo1.tar.gz

# Then manually push to a registry:
gunzip repo1.tar.gz
oras restore --input ./repo1.tar registry.example.com/namespace/repo
```

---

## PostgreSQL — `cloud-backup pg`

Streams `pg_dump -Fc` output directly to cloud storage. The custom format is already compressed, so no additional gzip wrapping is applied. Output format: `{prefix}-{timestamp}-{random}.dump[.age]`

**Note:** `PGPASSWORD` must be set in the environment — it is not accepted as a flag for security reasons.

### PG flags

| Flag | Env Variable | Description | Default |
| --- | --- | --- | --- |
| `--pg-host` | `PG_HOST` | PostgreSQL host. Accepts `host:port` syntax. | *(required)* |
| `--pg-port` | `PG_PORT` | PostgreSQL port | `5432` |
| `--pg-database` | `PG_DATABASE` | Database name | *(required)* |
| `--pg-user` | `PG_USER` | PostgreSQL username | *(required)* |

### `pg restore` flags

| Flag | Env Variable | Description |
| --- | --- | --- |
| `--backup-file` | `BACKUP_FILE` | Remote path of the backup file in cloud storage |
| `--restore-to` | `RESTORE_TO` | Target database name for `pg_restore` (optional — defaults to `--pg-database`) |

### PG examples

```bash
# Backup
export PGPASSWORD="secret"
cloud-backup pg backup \
  --pg-host my-postgres-host --pg-database mydb --pg-user myuser \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --dump-prefix "prod-mydb" \
  --encryption-password "$ENC_PASSWORD"

# Full automated restore (--restore-to defaults to --pg-database when omitted)
export PGPASSWORD="secret"
cloud-backup pg restore \
  --pg-host my-postgres-host --pg-database mydb --pg-user myuser \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --backup-file "prod-mydb-2025-01-15-03-00-00-abc123.dump"

# Restore to a different database
export PGPASSWORD="secret"
cloud-backup pg restore \
  --pg-host my-postgres-host --pg-database mydb --pg-user myuser \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --backup-file "prod-mydb-2025-01-15-03-00-00-abc123.dump" \
  --restore-to mydb_restored

```

### `pg audit-rotate` flags

Relieves disk pressure from a large, **write-only** audit table (per-entity revision snapshots) without a partitioning migration or any application change. Each run renames the live table aside and stands up a fresh EMPTY table that immediately receives new writes, then retains the archive on disk until it ages out -- at which point one run streams it to storage and `DROP`s it (instant reclaim).

Design notes:
- The rename holds an `ACCESS EXCLUSIVE` lock only for a catalog-only operation (sub-second even on large tables). `--lock-timeout` makes it **fail-safe**: on contention the rotate rolls back untouched and retries next run.
- **The `DROP` is the sole irreversible step, and it happens in the same run as the archive's backup.** An aged-out archive is dumped, uploaded and only then dropped -- so the drop is authorized by an upload that completed seconds earlier, not by a bucket lookup days later. Uploads are checksum-verified server-side: on **real AWS S3** a *full-object* CRC32C, which verifies the assembled object and so rejects a multipart upload that committed a short part list; on **Azure** a CRC64 per block (or whole-object below the block size), which validates each block but not that the committed block list names them all -- documented Azure behavior with no whole-blob equivalent. On a self-hosted **S3-compatible** endpoint the SDK's default CRC32 is sent (per-part on a multipart upload, whole-object on a small one), but whether that endpoint validates it is up to the server, and the assembly is not verified either way -- prefer `--verify-restore` there. Separately, a truncated `pg_dump` aborts the upload outright, so no object is left behind and nothing is dropped.
- **Bucket permissions: write-only.** Because nothing is ever read back, the steady-state credential needs only `s3:PutObject` (on `arn:aws:s3:::<bucket>/<dump-prefix>-*`) plus `s3:AbortMultipartUpload` (a multi-GB dump goes multipart, and an interrupted upload aborts it; without this the abort 403s and leaves billed orphan parts). No `s3:GetObject`, no `s3:ListBucket`, no `s3:DeleteObject`. `--verify-restore` is the sole exception: it re-downloads, so it additionally needs `s3:GetObject` (plus `kms:Decrypt` on an SSE-KMS bucket). On Azure the equivalent is blob write, with read only for `--verify-restore`.
- **The retention window is a disk-relief buffer, not a durability guarantee.** An archive has no permanent-bucket copy until it ages out, so for up to `--audit-retention-days` it exists only in the live database. Decide deliberately: either keep the archive tables **inside** your whole-database backup for that window (they are covered, at the cost of larger DB dumps), or exclude them via `--exclude-table` and accept a single-copy window -- in which case start with a short `--audit-retention-days` (7 rather than 30) so the exposure is bounded.
- Re-dumping **overwrites** the previous object for that archive (deterministic key). A retry or a crash between upload and `DROP` therefore replaces a possibly-good object with a freshly rolled one, so on Azure the accepted client-assembly residual is re-exposed on each such cycle rather than once. The dump is written before its `.sha256` sidecar, so a failed re-dump can also leave a sidecar describing the previous object until the next successful run.
- `--verify-restore` upgrades the check to a **restorability** proof: it re-downloads the object, **decrypts** it, runs **`pg_restore -l`** (catching a corrupt archive or a wrong/lost age passphrase before the source is dropped), and matches the SHA-256 recorded in the `<key>.sha256` sidecar. Costs a full re-download and read access -- reserve it for the cutover and for a periodic audit run.
- Object names are deterministic per archive (`{prefix}-{archive}.dump[.age]`, where `{archive}` carries a unique UTC timestamp): distinct and never overwritten across rotations, while a retry of the *same* archive reuses the key instead of accumulating duplicates. Point this at a **separate, permanent-retention bucket**, not the expiring DB-backup bucket.
- Runs as the same DB role the application uses, so the fresh table is owned by (and writable by) the app.

| Flag | Env Variable | Description | Default |
| --- | --- | --- | --- |
| `--pg-schema` | `PG_SCHEMA` | Schema containing the audit table | `rearm` |
| `--audit-table` | `AUDIT_TABLE` | Audit table name | `audit` |
| `--audit-retention-days` | `AUDIT_RETENTION_DAYS` | Keep each sealed archive on disk until it is older than N days, then back it up and DROP it whole | `30` |
| `--rotation-interval-days` | `ROTATION_INTERVAL_DAYS` | Cut a new archive only when the newest is >= N days old, decoupling rotation from the cron cadence. `0` = rotate every run. Must be <= retention | `0` |
| `--lock-timeout` | `LOCK_TIMEOUT` | `lock_timeout` for the rename; on contention the rotate rolls back and retries next run | `5s` |
| `--verify-restore` | `VERIFY_RESTORE` | Before dropping, re-download + decrypt + `pg_restore -l` (proves restorability) + SHA-256 match. Needs read access; costs a full re-download | `false` |
| `--drain-backlog` | `DRAIN_BACKLOG` | Back up and DROP the archive created THIS run, ignoring retention. For the one-off cutover only -- never for the recurring cron | `false` |
| `--drop-instance-rows` | `DROP_INSTANCE_ROWS` | Proceed even if the audit table holds frozen `entity_name='instances'` rows still read by the app | `false` |

Shares the `pg` connection flags above and the storage/`--dump-prefix`/`--encryption-password`/`--allow-unencrypted` flags. `PGPASSWORD` must be set in the environment; the role needs write + DDL on the audit table.

```bash
export PGPASSWORD="secret"
cloud-backup pg audit-rotate \
  --pg-host my-postgres-host --pg-database mydb --pg-user myuser \
  --pg-schema rearm --audit-table audit --audit-retention-days 30 \
  --backup-storage-type s3 \
  --aws-bucket my-PERMANENT-audit-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --dump-prefix "prod-mydb-audit"
```

### `pg download` flags

Downloads a backup file from cloud storage to a local file. Decrypts it if it has a `.age` suffix.
No PG connection required.

| Flag | Env Variable | Description |
| --- | --- | --- |
| `--backup-file` | `BACKUP_FILE` | Remote backup file name in cloud storage |
| `--output` | `OUTPUT` | Local output file path |

```bash
# Download and decrypt a PG backup for manual restore
cloud-backup pg download \
  --backup-storage-type s3 \
  --aws-bucket my-backup-bucket --aws-region us-east-1 \
  --aws-access-key-id "$KEY_ID" --aws-secret-access-key "$SECRET" \
  --backup-file "prod-mydb-2025-01-15.dump.age" \
  --encryption-password "$ENC_PASSWORD" \
  --output ./backup.dump

# Then restore manually:
pg_restore -h <PG_HOST> -U <PG_USER> -d <PG_DATABASE> --clean backup.dump
```

---

## Cloud Storage Configuration

### AWS S3

| Flag | Env Variable | Description |
| --- | --- | --- |
| `--aws-bucket` | `AWS_BUCKET` | S3 bucket name |
| `--aws-region` | `AWS_REGION` | AWS region |
| `--aws-access-key-id` | `AWS_ACCESS_KEY_ID` | AWS access key ID |
| `--aws-secret-access-key` | `AWS_SECRET_ACCESS_KEY` | AWS secret access key |

### Azure Blob Storage

| Flag | Env Variable | Description |
| --- | --- | --- |
| `--azure-storage-account` | `AZURE_STORAGE_ACCOUNT` | Storage account name |
| `--azure-container` | `AZURE_CONTAINER` | Target blob container name |
| `--azure-tenant-id` | `AZURE_TENANT_ID` | Directory (tenant) ID from App Registration |
| `--azure-client-id` | `AZURE_CLIENT_ID` | Application (client) ID from App Registration |
| `--azure-client-secret` | `AZURE_CLIENT_SECRET` | Client Secret **Value** (not the Secret ID) |

**Azure requirements:** Service Principal needs **Storage Blob Data Contributor** on the Storage Account. The container must pre-exist with Private access.

### Kubernetes secret examples

```bash
# S3
kubectl create secret generic cloud-backup \
  --from-literal=aws-bucket="your-bucket" \
  --from-literal=aws-region="us-east-1" \
  --from-literal=aws-access-key-id="AKIA..." \
  --from-literal=aws-secret-access-key="..." \
  --from-literal=encryption-password="<a long random password>"   # required unless ALLOW_UNENCRYPTED=true

# Azure
kubectl create secret generic cloud-backup-azure \
  --from-literal=azure-storage-account="account" \
  --from-literal=azure-tenant-id="..." \
  --from-literal=azure-client-id="..." \
  --from-literal=azure-client-secret="..." \
  --from-literal=azure-container="backups" \
  --from-literal=encryption-password="<a long random password>"   # required unless ALLOW_UNENCRYPTED=true
```