# Hash lookup safety

Deduplication compares the SHA-1 of the resolved original bytes with Google's
hash lookup. A resized, edited, or re-encoded copy can have a different hash
despite depicting the same scene. Filenames and capture times are not substitutes
for an original-byte match.

Only the SDK's explicit `None` result permits the missing-item path. A malformed
result, including an empty or non-text media key, raises an error before any
upload. A returned key must be nonempty and contain no whitespace or control
characters. This validates the SDK result; it does not establish that Google's
lookup is a complete inventory of visually equivalent copies.

The check covers the worker's initial lookup, a new Live Photo's motion lookup,
and the SDK's own second lookup immediately before a normal upload. The second
lookup is wrapped only on the calling thread's SDK instance and is restored when
that synchronous upload finishes. Lookup exceptions that the SDK catches are
re-raised so authentication, rate-limit, and transient classifications survive.

A standalone motion match does not establish that the Live Photo is complete.
The motion-only repair creates and verifies the missing still before pairing,
with a separate durable receipt for each commit phase. The existing-still repair
path remains available. Lookup failures do not clear uncertain commit markers
or existing receipts. See [upload receipts](upload-receipts.md).

Older versions could label SDK second-check hits as `uploaded` even with no
transfer or commit. The current worker records those hits as `already_present`.
An `uploaded` receipt means a commit attempt was recorded and its result was
verified, possibly after recovery; Google can still deduplicate a submitted
commit. Historical labels are preserved. Compare destination identities and
verified originals when auditing actual additions.

## Qualified SDK version

The dependency is pinned to `gpmc==0.9.0`, the version used by the qualified
container. The upload guard relies on the SDK completing its internal worker
before returning. A dependency update must pass the SDK boundary tests and
container qualification before deployment.
