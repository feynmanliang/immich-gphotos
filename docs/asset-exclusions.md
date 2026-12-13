Asset ID exclusions prevent selected Immich assets from being uploaded by either
historical backfill or incremental discovery.

Set `IGP_EXCLUDED_ASSET_IDS_FILE` to a readable UTF-8 JSON file containing an array
of Immich asset UUIDs:

```json
[
  "11111111-1111-4111-8111-111111111111",
  "22222222-2222-4222-8222-222222222222"
]
```

The file is read when account services start. Restart the service after changing
it. UUID case is normalized and duplicate IDs are collapsed. An unset environment
variable leaves the existing behavior unchanged; an empty array explicitly
configures no exclusions.

A configured file that is missing, unreadable, invalid JSON, larger than 1 MiB,
or contains invalid UUIDs stops startup before the account ledger is opened.

Exclusions use exact IDs. They do not exclude other assets with the same filename,
date, archive status, or checksum. A Live Photo is skipped as a pair if its still
or linked motion component is excluded. Existing hidden-motion eligibility rules
continue to apply.

The worker checks exclusions before refreshing metadata, downloading source
bytes, or contacting Google. Skipped work has the `asset_excluded` reason.
Ordinary discovery preserves existing synced receipts. Uncertain commit markers
and existing Google IDs are retained when pending work is excluded. Explicit full
audits retain their existing receipt-reset semantics.

Removing an ID from the file permits later discovery to reconsider the asset.
Exclusion does not delete or trash anything in either service and does not modify
Google items that were previously uploaded.

Keep identity lists private when they reveal library contents. A read-only
container mount or a Kubernetes Secret can supply the file. Configure this
separately from Google credentials; changing the policy does not require a new
Google token or broader Immich permissions.
