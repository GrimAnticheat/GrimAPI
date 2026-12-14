# Moving to storage API V2

This release replaces the experimental storage interfaces. Recompile extensions against the new API. Back up the database and local blob directory before changing storage providers.

## Extension migration

| Earlier API | Replacement |
| --- | --- |
| `Categories.VIOLATION`, `Categories.SESSION` | `BuiltinStores.VIOLATIONS`, `BuiltinStores.SESSIONS` |
| `Categories.PLAYER_IDENTITY`, `Categories.SETTING` | `BuiltinStores.PLAYER_IDENTITIES`, `BuiltinStores.SETTINGS` |
| `query`, `delete` and the count helpers | Use `execute` with the category’s typed operation. For example, use `store.execute(BuiltinStores.VIOLATIONS.count("session_id", sessionId))`. |
| `BackendV2` and the legacy backend interfaces | Implement `Backend` with adapters for the supported data kinds. |
| Extension-specific storage and blob handles | Use `ExtensionStoreHandle` and the optional `blobStore()` in the `api.storage.blob` package. |

Use `registerStrings` or `registerBytes` for scoped preferences. Use `registerBinaryStream` for timestamped records. `unregister` removes the registered store **and its data**. Do not call it on routine plugin shutdown. Call `close()` on unload to revoke the handle and cached blob views. The handle no longer exposes the raw database client. Declaring a supported backend only checks compatibility. A typed store and a blob namespace can have the same name but separate data. Unregistering the typed store leaves the namespace intact. Delete obsolete blobs explicitly or use retention when appropriate.

The experimental search, transaction and administration interfaces have been removed.

## Operating the store

New installations use SQLite and local blob files. A write creates files under `data/blobs/` in the plugin directory. Set `database.routing.blob` to `none` to disable this provider. Existing explicit values are preserved. Files are local to the server even when the database is shared.

`database.max-blob-bytes` limits each individual file. Zero means unlimited. The limit applies while streaming, so a failed replacement leaves the previous file intact. This is not a total disk quota.

Deletion is off by default. To expire files, enable both `database.retention.enabled` and `database.retention.blob.enabled` and set a positive `database.retention.blob.max-age-days`. The global switch also enables any configured session and violation rules. Check all rules before turning it on. The file rule applies to **all namespaces** under the dedicated blob directory, including extensions, and measures age from last modification. Upgrades leave blob deletion off until you opt in again. Keep unrelated files elsewhere.

## History transfers

For a cross-backend copy, use an inactive destination with no violations and a compatible check catalog. A copy refuses conflicting check IDs and populated event streams before adding data. Keep writers stopped during the final transfer, verify the destination and retain a backup. This command leaves the source intact and does not transfer local blobs. The cross-backend `copy --delete` flag remains disabled.

Grim 2.0 can import the old `grim_history_*` SQL tables when violations, sessions and player identities route to SQLite. Startup imports retain the original tables. Set `database.migration.skip` to skip automatic import. Set `database.migration.source` to `sqlite`, `mysql` or `postgres` to select the old database separately from the destination. Network sources use the credentials in the corresponding backend file. A manual command can queue behind the automatic import. Run `/grim history migrate` to import manually without cleanup. Run `/grim history migrate --delete` to import, lock the source, verify the stored violations against the legacy rows and remove the seven old tables. The command keeps unrelated tables and the database file. A missing row, changed source, invalid checkpoint or revoked ownership stops cleanup. Resolve the reported mismatch before retrying.

Legacy PostgreSQL binary UUID columns are converted in place. Databases with older numeric violation IDs must first use the previous schema migration to PostgreSQL v8 or MySQL/MariaDB v9. Stop old Redis writers before the upgrade. Redis backfills history indexes on initial startup. An ambiguous legacy extension scope key must be reconciled before using that scope. MongoDB keeps v6 backups and records completion separately. An interrupted or unmarked ambiguous migration requires reconciliation before the affected store can be used.
