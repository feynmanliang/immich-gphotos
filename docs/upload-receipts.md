# Upload receipts and retries

The worker checks Google by the original content hash before uploading. The SDK
also checks immediately before transferring an ordinary file. A hit in either
check is recorded as `already_present`; reaching the upload method alone does
not mean bytes were transferred or a new Google entry was created.

Immediately before an ordinary or Live Photo commit POST, the worker saves an intent in SQLite.
That write uses WAL with at least `synchronous=FULL`, then restores the
connection's previous setting. If the intent cannot be saved, the commit is
stopped. This relies on the filesystem honoring SQLite's sync requests. Token
renewal happens before this checkpoint, so an authentication failure that never
reaches the commit POST does not create an uncertain-commit receipt.

The commit transport disables redirects and HTTP retries on this SDK instance.
It permits at most one commit POST, even across multiple sessions. A redirect
response, a response with redirect history, or a response from an unexpected
URL is uncertain; it cannot clear the saved intent. Other SDK operations retain
their existing HTTP behavior, and the session factory is restored after commit.

A timeout, connection reset, malformed success response, or missing hash result
does not prove that a commit failed. The saved intent survives restart, and
another upload is blocked until the result can be verified. The known 401, 403,
and 429 direct rejections from the exact commit endpoint clear the intent so authentication,
quota, or rate-limit recovery can proceed normally.

The worker also saves an existing Google key before verifying its original.
If verification is temporarily unavailable and a later lookup misses, that
witness prevents the item from being treated as new. Earlier receipts remain
intact until successful verification can replace them.

Retrying a failed row requeues its checks while preserving its intent and
Google key. It does not force another commit. Uncertain outcomes require review;
do not clear their receipts merely because a lookup currently returns no match.

For a motion-only match, creating the missing still and attaching its motion
have separate commit phases. The still's exact original must verify before its
phase can advance. Its Google key is synced to the ledger before native pairing
starts. A lost still response followed by a lookup miss therefore waits; it
cannot start another still upload. A retained still key can recover this phase
even while the hash index temporarily misses it. The standalone video remains
untouched.

Changing a companion ID does not establish that either original changed. Such
discovery preserves the earlier key, intent and content identities. Still-only
intents also survive motion-byte changes. A previously ordinary upload can
advance to native pairing only after its exact still verifies and its key is
durably checkpointed. An unresolved native or unclassified pair whose motion
bytes change stays held without relabeling the earlier motion receipt. A
proven change to the still's bytes is new content and can proceed separately.

Opening an older ledger adds a nullable `commit_phase` column. Earlier receipts
remain intact, and unclassified legacy intents retain their conservative
verification behavior. No existing uncertain intent is cleared by the migration.
An older row without an intent is not proof that no commit was attempted: an
abrupt exit followed by old recovery code can leave no attempt evidence. The
upgrade cannot reconstruct that history; review retained destination evidence
and unresolved legacy work before resuming an interrupted older installation.

With original verification enabled, a successful receipt still requires the
downloaded original bytes to match. Receipt counts describe the sync work and
are not an exact count of newly created canonical Google Photos entries.

## Unsupported original videos

For a standalone video that Google already lists under
[Unsupported videos](https://photos.google.com/unsupportedvideos), an operator
can compare its original Takeout member directly with the current Immich
original. Use the owner's trusted, unmodified export. Check the member's title
against its supplemental JSON sidecar and confirm the item is still present
outside Trash. Takeout evidence establishes original byte recovery, not current
playback. A 404 alone cannot establish that Google retained anything.

Run the following under the service account with the correct account database,
a private extracted video and its matching sidecar. Keep these paths and the
input stream private. The first run is read-only.

```sh
set -o pipefail
{ jq -ce . "$sidecar" && cat "$video"; } |
  python -m immich_gphotos.takeout "$database" "$asset_id"
```

After checking the dry run, repeat with `--apply` appended to the command.
Reopen the database and repeat with `--check` for an independent read-only
verification. An interrupted or ambiguous operation can be checked before
repeating. Each run consumes one compact JSON line followed by the exact
original bytes. The command never uploads or modifies a Google or Immich item.

The command requires an unclaimed failed video with an unavailable original,
a live Google lookup matching the Takeout URL and any saved receipt, and a
direct 404 from Google's download preparation call. It compares the entire
export with a fresh, owner-checked source download and verifies size and
content checksum. It refuses uncertain commits and linked motion assets.
Applying stores an `already_present` receipt and separate proof in the account's
`takeout_video` table in the same transaction. The proof preserves the source
revision, media ID, checksum, size, SHA-256 and verification time. Back up
the database including this table and retain the export.

A full audit still performs the online lookup and download check first.
Only another direct 404 during download preparation can use prior proof,
and only when the source revision, Google ID and original bytes still match.
A missing lookup, explicit Trash result, changed source, 410, transport error
or download mismatch cannot use this fallback. Older workers continue to
protect a known Google ID from re-upload but may fail verification again.
