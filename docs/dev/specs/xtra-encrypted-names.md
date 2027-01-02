# X-tra Encrypted Names and Hidden Folder Tree — Design Spec

Status: draft design (2027-01-02). Issue: #1007 (parent: #1018, step 7). Waits on #1008 (Cryptomator vault format 8 spike) before freezing the final wire/on-disk format.

## Goal and non-goals

Hide file names, folder names, and folder tree shape from the storage provider. Today X-tra encrypts file content only; the provider still sees cleartext names, folder depth, and sizes.

Decisions already recorded:

- **Names plus hidden tree**, Cryptomator style (owner decision 2026-11-27): deterministic **AES-SIV** (RFC 5297) bound to the parent directory ID as associated data, not a global tweak (rclone crypt style).
- **Opt-in switch and disclaimer already exist** (PR #1442): `xtra_name_encryption` (default `false`) and `xtra_name_encryption_acknowledged` in `core/app/sync/src/main/kotlin/org/krost/unidrive/sync/SyncConfigRaw.kt` and `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/XtraNameEncryption.kt`. It requires `aes-gcm-sym` and currently fails closed at start (`xtra_name_encryption_refused`, exit 78) and refuses `profile set` (`feature_unavailable`).
- **Format waits on #1008** (owner decision 2026-12-11): if #1008 picks Cryptomator format 8 (`SIV_GCM`), this spec adopts Cryptomator's exact `.c9r`/`.c9s` layout rather than inventing a second format.

Non-goals for this slice:

- File size padding (separate future design).
- Changing `xtra_name_encryption` to default on.
- Post-quantum key wrapping (covered by #1005 / `docs/dev/specs/xtra-hybrid-kem.md`).

## Architecture boundary

Keep the local engine completely on cleartext paths:

- `state.db`, the mount root, CfAPI placeholders, CLI output, and logs operate on **cleartext logical paths** only.
- Placeholders never display ciphertext names.
- A provider-side decorator (beside `XtraEncryptedProvider`) translates between cleartext paths and opaque provider bucket paths (`d/<2>/<30>/...`).

## Cryptographic scheme

Key derivation (from the `aes-gcm-sym` master key, no new user passphrase):

- Derive separate 256-bit subkeys via HKDF-SHA256 with distinct domain-separation labels:
  - `encKey`: AES-SIV encryption key
  - `macKey`: AES-SIV MAC/S2V key
  - `dirIdKey` (optional if reusing AES-SIV): directory-ID hashing key

Per-entry name encryption:

```text
encName = base64url_nopad(AES-SIV(encKey || macKey, plaintext = utf8_nfc(name), AD = parentDirId))
```

- Equal names in different folders produce different ciphertexts because `parentDirId` is authenticated as associated data.
- Lookup by cleartext name inside a known `parentDirId` is deterministic and needs no full listing.
- Normalize names to NFC before encrypting so Unicode twins do not diverge across platforms.

Note on crypto stack: `core/app/xtra` already depends on `libs.tink` (prototype) and `bouncycastle.bcprov` (`1.87`), both of which implement AES-SIV (RFC 5297). Pick one after #1008 decides between `cryptolib` and own code.

## On-provider layout (Cryptomator-compatible baseline)

Subject to finalization after #1008:

- Root directory has a fixed logical `dirId` (`""`, matching Cryptomator).
- Every other directory gets a random UUID `dirId`.
- Content of directory `dirId` lives in a flat two-level bucket:

```text
bucketHash = base32_nopad(SHA1(AES-SIV(encKey || macKey, utf8(dirId), AD = "")))
dirPath    = d/<bucketHash[0..1]>/<bucketHash[2..31]>/
```

- Inside a parent bucket:
  - Regular file: `<encName>.c9r` (encrypted content using the selected content algorithm).
  - Subdirectory node: `<encName>.c9r/dir.c9r` (holds the child's `dirId` UUID).
  - Backup inside each child bucket: `dirid.c9r` (encrypted copy of the directory's own `dirId` for recovery).
- **Long names:** when `<encName>.c9r` exceeds the provider-safe limit (default 220 characters; re-check against OneDrive's 400-character total path limit, plus Internxt, Dropbox, and S3):
  - Store under `<base64url(SHA1(encName))>.c9s/` containing `name.c9s` (full encrypted name) and `contents.c9r` or `dir.c9r`.

## Local mapping and caching (`state.db`)

Resolving a nested cleartext path without caching requires one provider round trip per path segment (`dir.c9r` read). To bound overhead:

- Cache `cleartextDirPath -> dirId` in an additive `state.db` side table (no `schema_version` bump, matching existing side tables).
- Invalidate cached entries on folder rename/move/delete or when the provider returns `not_found` / mismatch for a `dir.c9r` node.
- Directory rename or move rewrites **one** node (`<encName>.c9r/dir.c9r`) in the parent bucket; child bucket paths never change.

## Conflicts and recovery

- **Provider-side conflict copies** (e.g., `encName (1).c9r` created by another client): decode through a dedicated resolver (analogous to Cryptomator's `C9rConflictResolver`) so they surface safely as cleartext conflict copies rather than vanishing or failing listing.
- **Health/repair scan** (new CLI verb, e.g. `unidrive xtra check-names`):
  - Detect orphan buckets, missing `dir.c9r` nodes, missing `dirid.c9r` backups, and name collisions.
  - Rebuild a missing `dir.c9r` node from its bucket's `dirid.c9r` backup where unambiguous.
- **Provider side effects to document for users** (in `unidrive xtra name-disclaimer` and docs): web UI, provider search, link sharing, per-file version history, and native sync clients see only opaque bucket names.

## Measurement plan (before enabling for users)

Measure on `localfs` first and then on one cloud test account against plain and content-only X-tra modes:

- Provider request count and wall time for: directory list (shallow and nested), first pin, repeat pin, file rename, folder move (shallow and deep subtree).
- Maximum encoded path length per provider (OneDrive 400-char limit; Internxt, Dropbox, S3 limits).

## Invariants and test matrix

1. **No cleartext leakage on provider:** listing every path on `localfs` shows only bucket directories and opaque `.c9r`/`.c9s` names; no cleartext filename, folder name, or folder depth appears.
2. **Per-folder domain separation:** identical filenames in two different folders produce different ciphertext names.
3. **Directory move touches one node:** renaming/moving a directory containing N files rewrites only its `dir.c9r` node and leaves all child buckets untouched.
4. **Long-name round-trip:** names exceeding the shortening threshold round-trip cleanly across create, list, read, rename, and delete.
5. **Recovery:** deleting a directory's `dir.c9r` node is detected and repaired from `dirid.c9r` by the health scan.
6. **Fail-closed gate preserved:** `xtra_name_encryption = true` without a matching `xtra_name_encryption_acknowledged` or without `aes-gcm-sym` stays refused (`XtraNameEncryption.kt`).
7. **Failure paths:** corrupted `dir.c9r`, invalid `name.c9s`, duplicate bucket/name collision, and stale cached `dirId` all fail safely without overwriting unrelated files.

## Implementation order (after #1008)

1. Close #1008 spike and lock the format choice (Cryptomator v8 `.c9r`/`.c9s` vs X-tra native).
2. Implement AES-SIV name codec and bucket mapper in `core/app/xtra` with RFC 5297 test vectors.
3. Add `dirId` cache side table in `core/app/engine-core`.
4. Implement the provider decorator and conflict-copy resolver; wire behind `XtraNameEncryption.isOn(rp)`.
5. Add the health/repair scan verb.
6. Record `localfs` + cloud-provider overhead numbers before removing the `feature_unavailable` guard.

## References

- Issue #1007 (parent: #1018), prerequisite spike #1008, symmetric key chain #1006 (PR #1015), opt-in switch PR #1442
- Post-quantum hybrid KEM sibling: #1005 (`docs/dev/specs/xtra-hybrid-kem.md`)
- RFC 5297 (SIV Authenticated Encryption): https://datatracker.ietf.org/doc/html/rfc5297
