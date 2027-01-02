# X-tra Encrypted Names and Hidden Folder Tree — Design Spec

Status: revised draft design (2027-01-02). Issue: #1007 (parent: #1018, step 7). Informed by #1008 / #1888 (`docs/dev/findings/cryptomator-v8-spike.md`) and PR #1887 design review 6590950530.

## Goal, format choice, and non-goals

Hide file names, folder names, and folder tree shape from the storage provider. Today X-tra encrypts file content only; the provider still sees cleartext names, folder depth, and sizes.

### Format split and decision

Two distinct formats exist and must not be conflated:

1. **Native X-tra format (`xtra-names-v1`) — chosen for #1007:**
   - Format id: `xtra-names-v1` (recorded in the root vault marker).
   - Content encryption: existing X-tra `aes-gcm-sym` (retains final-chunk truncation authentication, unlike Cryptomator v8).
   - Name keys: HKDF-SHA256 subkeys derived from the `aes-gcm-sym` master key (or from an optional wrapped names key stored in the root marker for future rotation).
   - Name encoding: **unpadded** `base64url_nopad` + `.c9r` (shortened `.c9s`).
   - Root marker: `xtra-vault.marker` (own format; see below).
   - Bucket hash AD: one empty AD component (`ByteArray(0)` via Tink `AesSiv`).
   - Native directory-type shortcut: a `.c9r/` provider folder is a directory (no listing probe required; `dir.c9r` is read only on descent). A `.c9s/` provider folder containing `contents.c9r` is a file; one containing `dir.c9r` is a directory.
2. **Cryptomator v8 format (deferred optional interoperability mode, separate algorithm id):**
   - Separate algorithm/format id and vault files (`masterkey.cryptomator` with scrypt `N = 2^15, r = 8, p = 1` + RFC 3394 wrap + `versionMac`; `vault.cryptomator` HS256 JWT).
   - Encoding: **padded** `base64url` (Guava `base64Url()` / `cryptofs` `CryptoPathMapper`).
   - Bucket hash AD: **zero** AD components (`S2V(K, dirId)`).
   - Content format: 32 KiB AES-GCM chunks (accepts chunk-boundary truncation because no final-chunk flag exists in GCM AAD).
   - Special entries: `.c9u` in-use markers and `symlink.c9r`.
   - #1888 library evaluation: `org.cryptomator:cryptolib` `2.4.0` is **AGPL-3.0** (incompatible with Apache-2.0) and adds ~7.73 MiB net runtime jar delta (with `siv-mode` `1.6.1` MIT and `guava` `33.7.2-jre` Apache-2.0) plus two extra shaded BouncyCastle copies — **no-go**. A pure-JVM + `bcprov 1.87` Cryptomator v8 mode is a conditional go only if chunk-boundary truncation is accepted and bidirectional Cryptomator 1.19+ interop is verified.

Decisions already recorded:

- **Names plus hidden tree** (owner decision 2026-11-27): deterministic **AES-SIV** (RFC 5297) bound to the parent directory ID as associated data, not a global tweak (rclone crypt style).
- **Opt-in switch and disclaimer exist** (PR #1442): `xtra_name_encryption` (default `false`) and `xtra_name_encryption_acknowledged` in `SyncConfigRaw.kt` and `XtraNameEncryption.kt`. Requires `aes-gcm-sym`; currently fails closed at start (`xtra_name_encryption_refused`, exit 78) and refuses `profile set` (`feature_unavailable`).
- **Joint design with #1005 and metadata manifest:** the root marker format and key-wrapping slot are shared with #1005 (`docs/dev/specs/xtra-hybrid-kem.md`) and #1018's metadata manifest so PQ key wrapping and future key rotation do not require a second tree format.
- **External design review gate:** an independent design review must pass before removing the `feature_unavailable` guard for users.

Non-goals for this slice:

- File size padding (separate future design).
- Changing `xtra_name_encryption` to default on.
- Post-quantum key wrapping (covered by #1005 / `docs/dev/specs/xtra-hybrid-kem.md`).
- In-place migration of existing content-only accounts (existing cleartext files are never converted; see Migration and foreign entries).
- Symlinks and `.c9u` lock markers (Cryptomator v8 mode only).

## Root vault marker and gate changes

File at the remote root: `xtra-vault.marker`.

Fields (canonical JSON, UTF-8, written atomically with create-new semantics):

```json
{
  "formatId": "xtra-names-v1",
  "version": 1,
  "shortenThreshold": 220,
  "keyCheckMac": "<base64url_nopad(HMAC-SHA256(markerKey, canonicalPayload))>",
  "wrappedNamesKey": "<base64url_nopad(wrapped 64-byte names key)>"
}
```

- `markerKey`: HKDF-SHA256 subkey derived from the `aes-gcm-sym` master key with label `"xtra-names marker v1"`.
- `canonicalPayload`: `formatId + "\n" + version + "\n" + shortenThreshold + "\n" + wrappedNamesKey`.
- `wrappedNamesKey`: a random names key, generated when the marker is created and wrapped under a subkey of the `aes-gcm-sym` master key. The AES-SIV name keys derive from it. Rotating the master key then only re-wraps it, without renaming the tree. The slot is shared with #1005.

Rules for opening and initializing a remote:

- **Empty remote** (no entries at root): enabling creates `xtra-vault.marker` using create-new semantics. Create-new does not decide a race on every provider (Internxt keeps same-named siblings, and a provider with `ConditionalWrite.NONE` may overwrite), so the device then lists the root and verifies what is there before it writes any bucket. With several markers the one with the smallest item id wins; a device removes only a marker it created itself, and stops with `marker_mismatch` if the winner does not verify with its key.
- **Non-empty remote with valid marker:** allowed iff `formatId == "xtra-names-v1"`, `version == 1`, `shortenThreshold in 32..220`, and `keyCheckMac` verifies in constant time against the loaded key. This enables **second-device join**.
- **Non-empty remote with missing or invalid marker:** **hard stop** (`marker_missing` or `marker_mismatch`). Never treat a failed lookup or missing bucket as an empty listing, and never build a second root tree.
- **A device without name encryption against an encrypted-names root:** it refuses to list or write beside `d/` when `xtra-vault.marker` is at the root. The check sits in the provider factory, so it also covers a profile with no X-tra layer. It protects only builds that contain it: an older build syncs `d/...` down as ordinary files and can write cleartext beside it, and the disclaimer says so.

How the PR #1442 gate (`XtraNameEncryption.kt`) changes:

- Today `probeOnTurnOn` refuses any non-empty remote (`remote_not_empty`, no `--force`).
- With `xtra-vault.marker`:
  - Empty remote -> proceed and write `xtra-vault.marker`.
  - Non-empty remote whose `xtra-vault.marker` verifies with the local key -> allow `profile set xtra_name_encryption true --acknowledge-disclaimer <v>` (second-device join).
  - Non-empty remote with no marker, wrong `formatId`/`version`, or failing `keyCheckMac` -> refuse (`remote_not_empty` or `marker_mismatch`, exit 78 on start).
- Start-time guard continues to enforce `available`, matching `xtra_name_encryption_acknowledged`, `xtra_encryption = true`, `aes-gcm-sym`, and local marker consistency, and verifies the remote `xtra-vault.marker` before any sync, list, or write. Offline, a daemon or mount starts on the last verified marker, cached locally, and holds remote operations until it has verified the remote one again.

## Architecture boundary and `CloudProvider` contract

Keep the local engine completely on cleartext paths:

- `state.db`, the mount root, CfAPI placeholders, CLI output, and logs operate on **cleartext logical paths** only.
- Placeholders never display ciphertext names.

### Wrapper order

The name layer sits **below** today's two content wrappers, next to the provider:

```text
Sync Engine -> XtraEncryptedProvider -> XtraPlaintextListings -> XtraNameEncryptedProvider -> InnerProvider
```

In `XtraProviderWiring`: `XtraEncryptedProvider(XtraPlaintextListings(XtraNameEncryptedProvider(provider, ...), strategy), strategy)`.

- The two content layers stay as they are. They see cleartext logical paths and hand sealed bytes down.
- `XtraNameEncryptedProvider` translates paths and names and moves the stored bytes unchanged. It never seals or opens file content.
- **Sizes:** the name layer answers the **stored** (ciphertext) size, and `XtraPlaintextListings` turns it into the plaintext size in `listChildren`, `getMetadata`, `delta`, `move`, `moveById`, `listTrash`, and `listVersions`. For a shortened file, size, modified time, version, and hash are those of `.c9s/contents.c9r`, never of the `.c9s/` folder.
- Metadata objects (`xtra-vault.marker`, `dir.c9r`, `dirid.c9r`, `name.c9s`) carry their own AES-SIV or HMAC authentication. The name layer writes them straight to `InnerProvider`, so they never pass the content cipher.
- `XtraNameEncryptedProvider` **must not** use blind Kotlin delegation (`CloudProvider by inner`). Every method is explicitly implemented or refused. A conformance test enumerates all `CloudProvider` methods via reflection, fails if any method is unclassified, and records every path passed to `inner` asserting zero cleartext paths leak.
- **Optional interfaces:** the provider may implement `TypedDeleteProvider`, `RequestStatusReporting`, and `EntrySkipReporting`, which the engine detects with `is`. All three layers implement them unconditionally and fall back when the layer below does not (a plain `deleteById`, as `ReadOnlyTrashProvider` does; an empty reading for the two reports). The conformance test covers every interface the inner provider implements, not only `CloudProvider`.

### Capability allowlist and properties

| Property / Capability | Behavior in `XtraNameEncryptedProvider` |
|---|---|
| `capabilities()` | Intersection of `inner.capabilities()` minus `Capability.ImplicitFolders` and `Capability.FastBootstrap`. |
| `caseSensitivity` | Always `CaseSensitivity.SENSITIVE` (AES-SIV turns `Report.txt` and `report.txt` into distinct ciphertexts even on `INSENSITIVE_PRESERVING` providers). |
| `allowsDuplicateNames` | Inherited from `inner`. |
| `deltaIsFullListing` | Inherited from `inner`. |
| `strictNameMode` | `null` (provider rules apply to ciphertext, not cleartext). |
| `listsSettableTime` | Inherited from `inner`. |
| `reportsItemVersions` | Inherited from `inner`. |
| `reportsContentIds` | Inherited from `inner`. |
| `conditionalWrite` | Inherited from `inner`. |
| `resumesDownloads` | Inherited from `inner`. |
| `hashAlgorithm()` | Inherited from `inner`; `XtraEncryptedProvider` above answers `null`. |

### Full `CloudProvider` method classification

Every method declared in `core/app/core/src/main/kotlin/org/krost/unidrive/CloudProvider.kt`:

| Method(s) | Class | Behavior |
|---|---|---|
| `id`, `displayName`, `attachRequestMetrics`, `isAuthenticated`, `canAuthenticate`, `authenticate`, `signIn`, `currentAccountId`, `checkCredentials`, `reloadCredentials`, `forgetCredentials`, `logout`, `revokeToken`, `close`, `quota`, `maxFileSizeBytes`, `statusFields`, `multipartUploadConcurrency`, `overrideUploadConcurrency`, `transportWarning`, `onRemoteChangeHint`, `onRemoteChangePaused`, `remoteChangeChannelStatus`, `remoteChangeChannelReplacesPoll`, `verifyItemExists`, `folderStateById`, `itemStateById`, `seedStoredObject` | `pass` | No cleartext paths or names cross the boundary. |
| `listChildren(path)` | `translate` | Resolve `path` to `dirId` -> bucket; list bucket; hide internal files; resolve `.c9s/name.c9s`; decrypt names; return cleartext `CloudItem`s with stored sizes (see Wrapper order). |
| `getMetadata(path)` | `translate` | Resolve parent `dirId` and encoded node (handling `.c9s/contents.c9r` vs `dir.c9r`); return cleartext `CloudItem`. |
| `download`, `downloadWithHash`, `downloadById`, `downloadByIdWithHash` | `translate` | Resolve the stored content path (incl. `.c9s/contents.c9r`) and delegate to `inner`; the bytes stay sealed and `XtraEncryptedProvider` opens them above. |
| `upload(Path, ...)`, `upload(UploadSource, ...)` | `translate` | Resolve/validate parent `dirId`; encrypt entry name; create `.c9s/` + `name.c9s` if shortened; pass the source to `inner` as received (already sealed by `XtraEncryptedProvider`); translate returned `keptBoth` / `nameOverridden` back to cleartext. |
| `discardStagedUpload(localPath)` | `translate` | Map local path key for staged upload cleanup. |
| `abandonNewUpload(remotePath)` | `translate` | Translate target encrypted path (and `.c9s/` directory if shortened) before cleanup. |
| `delete`, `deleteById`, `deleteMany`, `deletePermanently`, `deletePermanentlyById` | `translate` | For files: translate path/id (delete the enclosing `.c9s/` folder for shortened files). For directories: mark the bucket and delete the node (see Operations). `deletePermanently*` on a directory also removes its buckets, bottom-up. |
| `createFolder(path)`, `createFolders(paths)` | `translate` | Run `mkdir` multi-object protocol (bucket + `dirid.c9r` + node + `dir.c9r` + optional `name.c9s`); return cleartext `CloudItem`. |
| `move`, `moveById` | `translate` | Re-encrypt destination name under destination `parentDirId`; handle short<->long transitions; move `<enc>.c9r` node (content of `dir.c9r` unchanged); update reverse index. |
| `delta(cursor, onPageProgress, scanContext)` | `translate` | Translate `ScanContext` (never pass cleartext `scopeRoots`, `creatableRoots`, or `trackedRow` to `inner`); apply Delta mapping and tombstone translation; hold unresolved items in the pending queue; set `complete` and `unreachableIds` as in Partial and failed metadata reads. |
| `setModifiedTime(remoteId, remotePath, modified, ifMatch)` | `translate` | Translate `remotePath` to content object path (`.c9r` or `.c9s/contents.c9r`). |
| `listTrash`, `resolveTrashPaths` | `translate` | Decrypt trashed entries using persisted reverse index; hide internal bucket/marker entries and unreadable ciphertext (never emit raw ciphertext names). |
| `restoreTrash`, `purgeTrash`, `emptyTrash` | `translate` | Supported for entries in the reverse index; `restoreTrash` answers `TrashRestoreOutcome.Unsupported` for a folder whose bucket has been collected. |
| `listVersions`, `restoreVersion`, `pruneVersions` | `translate` | Translate `remotePath` to content object path (`.c9r` or `.c9s/contents.c9r`). |
| `contentMatchesLocal(remoteId, remotePath, local)` | `translate` | Translate `remotePath` and delegate to `inner` (`XtraEncryptedProvider` above answers `null` itself). |
| `newNameIssue(path)` | `translate` | Do **not** forward cleartext to `inner`. Check engine invariants (non-empty, no `/`, valid UTF-8/NFC) and check **encoded** path length against provider limits. |
| `existingNameIssue(path)` | `translate` | Check encoded name validity and provider limits without leaking cleartext to `inner`. |
| `implicitFolder(path)` | `refuse` | Returns `CapabilityResult.Unsupported(Capability.ImplicitFolders, ...)`. |
| `deltaFromLatest(scanContext)` | `refuse` | Returns `CapabilityResult.Unsupported(Capability.FastBootstrap, ...)`. |
| `share`, `listShares`, `listAllShares`, `revokeShare` | `refuse` | Returns `CapabilityResult.Unsupported(...)` (shared links expose opaque ciphertext). |
| `listView(kind, limit)` | `refuse` | Returns `CapabilityResult.Unsupported(Capability.View(kind), ...)`. |
| `remoteObjectAuditor` | `refuse` | Returns `null` unless a name-aware auditor wraps it (prevents cleartext/ciphertext confusion). |

### `CloudItem` translation

- A folder's `id` is the id of its node (`<encName>.c9r/` or `<sha1>.c9s/`), which is stable across moves. It is never the bucket's id.
- `parentId` is the id of the parent folder's node, never that of the bucket the child lies in.
- `path` and `name` are cleartext. `nameOverridden` and `keptBoth` are translated as under Conflicts.

### `ScanContext` handling

`ScanContext` carries cleartext `scopeRoots`, `creatableRoots`, and `trackedRow` (used by Internxt). The decorator **must never** pass cleartext roots or rows to `inner`. For scoped scans, either translate each known root to its bucket and walk downward, or scan from root (`d/`) and filter to the requested cleartext scope after decryption.

## Cryptographic scheme

Key derivation (from the `aes-gcm-sym` master key, or unwrapped `wrappedNamesKey` when present; no new user passphrase):

- HKDF-SHA256 with distinct domain-separation labels:
  - `encKey`: 32-byte AES-SIV CTR encryption key (`"xtra-names aes-siv enc v1"`)
  - `macKey`: 32-byte AES-SIV MAC/S2V key (`"xtra-names aes-siv mac v1"`)
  - `markerKey`: 32-byte root-marker HMAC-SHA256 key (`"xtra-names marker v1"`)
- Unused `dirIdKey` is dropped.

**RFC 5297 key order:** the 64-byte AES-SIV key is **`macKey || encKey`** (MAC/S2V half first, CTR half second). Tink's `com.google.crypto.tink.subtle.AesSiv` follows RFC 5297 directly (`XtraNameKeys.sivKeyBytes()`).

Per-entry name encryption:

```text
encName  = base64url_nopad(AES-SIV(macKey || encKey, plaintext = utf8_nfc(name), AD = parentDirId))
nodeName = encName + ".c9r"
```

- Equal names in different folders produce different ciphertexts because `parentDirId` is authenticated as associated data.
- Lookup by cleartext name inside a known `parentDirId` is deterministic and needs no full listing.
- Normalize names to NFC before encrypting.

Crypto stack note: `bcprov-jdk15to18` `1.87` ships `GCMSIVBlockCipher` (RFC 8452 AES-GCM-SIV) and **does not** ship RFC 5297 AES-SIV (#1888 had to hand-write S2V over `CMac`). Tink provides RFC 5297 AES-SIV via `com.google.crypto.tink.subtle.AesSiv`, which is already on `:app:xtra`'s classpath. Native `xtra-names-v1` uses Tink `subtle.AesSiv`.

## On-provider layout (`xtra-names-v1`)

- Root directory has a fixed logical `dirId` (`""`).
- Every other directory gets a random UUID `dirId`.
- Content of directory `dirId` lives in a flat two-level bucket:

```text
bucketHash = base32_nopad(SHA1(AES-SIV(macKey || encKey, utf8(dirId), AD = ByteArray(0))))
dirPath    = d/<bucketHash[0..1]>/<bucketHash[2..31]>/
```

- **AD component note:** in RFC 5297 S2V, one empty associated-data component (`S2V(K, "", P)`) produces a different tag than zero AD components (`S2V(K, P)`). Tink's `AesSiv.encryptDeterministically(dirId, ByteArray(0))` always passes **one empty AD component** (`xtra-names-v1`). Cryptomator's `hashDirectoryId` passes **zero** AD components. This is an intentional format boundary between `xtra-names-v1` and Cryptomator v8.
- Inside a parent bucket:
  - Regular file: `<encName>.c9r` (encrypted content using `aes-gcm-sym`).
  - Subdirectory node: `<encName>.c9r/dir.c9r` (contains `AES-SIV(dirId, AD = "xtra-names dir-node v1")`).
  - Backup inside each child bucket: `dirid.c9r` (contains `AES-SIV(dirId, AD = "xtra-names dir-backup v1")`).
- **Long names:** when `<encName>.c9r` exceeds `shortenThreshold` (default 220 characters):
  - Store under `<base64url_nopad(SHA1(<encName>.c9r))>.c9s/` containing `name.c9s` (the full `<encName>.c9r`) and either `contents.c9r` (file) or `dir.c9r` (directory).
  - Path length note: in the flat layout, the ciphertext path is bounded at roughly 256 characters (`d/XX/<30>/<220>`), so OneDrive's 400-character total path limit is **not** the binding constraint. Names over roughly 146 UTF-8 bytes exceed the 220-character shortening threshold and cost an extra `name.c9s` read on listing unless cached.

## Delta mapping and reverse index

Another device adding, moving, or deleting a file emits a delta item under `d/XX/<30>/<enc>.c9r`. Because the bucket hash is one-way, the parent folder cannot be derived without a persisted reverse index.

### Unified persisted reverse index

One additive `state.db` side table (no `schema_version` bump; note a read-only open of an older `state.db` refuses until one writable open) serves delta mapping, tombstones, long names, and cache validation:

- Keyed by **`node_id`** (with secondary indexes on `bucket_hash` with `enc_name` and `short_dir_name`, on `parent_dir_id`, and on `dir_id`):
  - `node_id`: the id the decorator hands to the engine (the provider item id, or a synthetic path key on providers without ids).
  - `version`: provider ETag/version/hash for staleness detection.
  - `parent_dir_id`: parent logical `dirId` (`""` for root).
  - `bucket_hash`: 32-char Base32 hash of the bucket containing this node.
  - `enc_name`: full encrypted node name (`<enc>.c9r`).
  - `short_dir_name`: `<sha1>.c9s` when shortened, else `NULL`.
  - `cleartext_name`: decrypted NFC name.
  - `is_folder`: boolean.
  - `dir_id`: child `dirId` when `is_folder == true`, else `NULL`.
- **Placement:** define the port interface in `:app:core` (`app/xtra` depends only on `:app:core`, and CLI verbs can construct a provider without opening `state.db`). `:app:engine-core` provides the SQLite implementation; an in-memory implementation serves stateless CLI calls and tests. The pending queue lives in the same store; with the in-memory store `delta` ignores a stored cursor and lists in full.
- **Purely derived:** the table is strictly a cache/index derived from remote state and is rebuildable via full enumeration.
- **Cache safety and invalidation:**
  - Keyed by `node_id` (not only cleartext path), so on a provider with stable ids a remote move (`A -> Archive/A`) or delete-and-recreate does not silently write into the wrong or orphaned bucket. Where the id is the path, a move changes it, and the next rule carries this alone.
  - A row is written before its item is handed to the engine. Delta updates rewrite affected rows immediately; a row is removed only under the retire rule below, so a tombstone delivered a second time still resolves.
  - Before a write into a directory whose node has not been read, listed, or delivered in this process since the last delta pass, revalidate `dir.c9r`.
  - **`state reset`:** drop the index rows of the `sync_entries` rows it drops, and the pending queue with `sync_state` (today `state reset` does not touch side tables). Entries it keeps, and the folders above them, keep their index rows.

### Filtering internal layout

The delta/listing translator hides:

- `xtra-vault.marker`
- `d`, `d/XX`, and bucket directories `d/XX/<30>`
- `dir.c9r`, `dirid.c9r`, and `name.c9s`

A `.c9s/` directory containing `contents.c9r` is surfaced as a cleartext **file** (using the enclosing `.c9s/` node identity where appropriate). A `.c9s/` directory containing `dir.c9r` is surfaced as a cleartext **folder**.

### Tombstone translation per provider

- **ID-bearing tombstones (OneDrive, Internxt):** look up `node_id` in the reverse index to emit a tombstone carrying the last known cleartext path.
- **Path-only tombstones (Dropbox deleted entries):** parse the deleted ciphertext path and look up `(bucket_hash, enc_name)`, or `(bucket_hash, short_dir_name)` for `.../<sha1>.c9s` and `.../<sha1>.c9s/contents.c9r`, to recover `parentDirId` and `cleartextName`. If absent (never indexed locally), ignore without fabricating a cleartext delete.

### Pending queue and cursor

The engine stores the cursor of a delta page also when the page is not complete: `complete = false` only skips the absence sweep. Not losing a change is the decorator's job.

An item the decorator cannot deliver goes into a persisted **pending queue** (the raw provider item, keyed by `node_id`, indexed by `bucket_hash`):

- a child whose bucket no directory node has named yet (it can arrive in an earlier page than that node);
- a node or child whose `dir.c9r`, `name.c9s`, or bucket listing could not be read.

Rules:

1. The queue is written before the page and its cursor are returned.
2. Every later pass retries it. A child is drained as soon as its directory node has been read. A newer event or tombstone for the same `node_id` replaces the entry.
3. **Retire rule:** delivering an item does not remove it. The decorator's cursor wraps the `inner` cursor with a pass number. An entry is marked with the pass that delivered it and is removed only when a later pass starts from a cursor of that pass or newer, which proves the engine promoted it. A pass that starts from an older cursor delivers the entry again. Pagination calls (the cursor of a page with `hasMore = true`) retire nothing. Index rows of deleted items are removed by the same rule.
4. A full enumeration (`cursor == null`) empties the queue, not the index: everything is listed again.

### Partial and failed metadata reads

The absence sweep keeps a tracked row only when its own id is in `unreachableIds`, or when it is a folder above such an id (`RemoteGather.detectMissingAfterFullSync`). Naming an unreadable folder's node does **not** protect what is below it.

A directory is **unreadable** when its `dir.c9r` or `name.c9s` cannot be read or decrypted, its `name.c9s` does not match its hash, or its bucket is missing or fails to list. A missing bucket is never an empty folder.

- Put into `unreachableIds` the node's id, the id of **every descendant** in the reverse index (`dir_id` to `parent_dir_id`, all levels), and the id of every item still in the pending queue.
- This rests on one invariant: every row the engine holds has an index row (see Cache safety). If the store was rebuilt and cannot vouch for that, return `complete = false` until a full enumeration has run without a transient failure.
- **Transient failure** (429, 5xx, network timeout): also `complete = false`, and the item stays in the pending queue.
- **Permanent** orphan or corrupt node (crashed `mkdir` or `rmdir`, undecryptable `dir.c9r`): name the ids as above and leave `complete = true`, so remote deletes elsewhere are still detected. Log it and report it in `xtra check`. Items in a bucket that no node names after a full enumeration without transient failures are treated the same way.
- `listChildren` and `getMetadata` never answer a partial listing: listing inside an unreadable folder fails with a typed error, and its parent still lists it as a folder.
- **Invariant:** unreadable directory metadata never deletes a local file and never drops a remote change.

## Operations, concurrency, and crash recovery

### Multi-object operation table

| Operation | Write order | Create-only / concurrency | Crash state and repair |
|---|---|---|---|
| `mkdir` | 1. Generate random UUID `dirId`. 2. Create bucket `d/XX/<30>/`. 3. Write `dirid.c9r` inside bucket. 4. Create node `<encName>.c9r/` (or `<sha1>.c9s/` + `name.c9s`) in parent bucket. 5. Write `dir.c9r` inside node, create-only. | Step 5 decides: creating a folder does not conflict on every provider (`localfs` creates directories idempotently, Internxt keeps twins). | Crash after 2/3 -> empty orphan bucket (ignored, then cleaned under the age rule). Crash after 4 -> node without `dir.c9r` (detected by `check`; retried or removed). |
| Two-device concurrent `mkdir` | Both devices run `mkdir` for the same cleartext name with distinct random `dirId`s. | The loser of the create-only `dir.c9r` write reads the winner's and adopts its `dirId`; a node still without `dir.c9r` is retried, never treated as corrupt. Where two nodes can coexist (Internxt), the smallest `node_id` wins. Anything already in the losing bucket is re-encrypted under the winning `dirId` and moved; the losing node and bucket go only once the bucket is empty. | Worst case: an orphan bucket, reported and adopted by `xtra check`. |
| File rename (same or cross parent, short to short) | Single `move` of `<oldEnc>.c9r` -> `<newEnc>.c9r`. | Conditional `ifMatchETag` forwarded. | Before move: old name. After move: new name. |
| File rename with a long name on either side | **Short -> long** and **long -> long:** 1. Create the new `<sha1>.c9s/` with `name.c9s`. 2. Move the content into its `contents.c9r`. 3. Delete the old `.c9s/`, if any. **Long -> short:** 1. Move `<sha1>.c9s/contents.c9r` -> `<new>.c9r`. 2. Delete `<sha1>.c9s/`. | Create-new on the new `.c9s/`. Never move a `.c9s/` and rewrite its `name.c9s` afterwards: the new name cannot be recovered from its hash. | A `.c9s/` without `contents.c9r` or `dir.c9r` holds nothing and is cleaned. |
| Folder rename / move | **Short to short:** single `move` of `<encName>.c9r` to the destination parent bucket. **Long name on either side:** 1. Create the new node (with `name.c9s` if long). 2. Move `dir.c9r` into it. 3. Delete the old, empty node. **The content of `dir.c9r` never changes** and child buckets never move. | Conditional `ifMatchETag` forwarded. | A node without `dir.c9r` is cleaned. At no point do two nodes name one bucket. |
| Directory delete (`rmdir`) | 1. Write `deleted.c9r` (authenticated, with the time) into the child bucket. 2. Delete the node (to the provider's trash where it has one). The bucket and what is below it stay until collected. | One marker write and one delete, whatever the folder holds. | Crash after 1: the node still names the bucket, so the marker is ignored and removed by `check`. |

### Trash and versions semantics

- A directory delete removes only its node, so a provider-trash restore of that node brings the whole subtree back, and a concurrent upload into the folder is not lost under a recursive delete.
- The price is quota: the buckets stay until `xtra check` collects them. It collects a bucket that carries `deleted.c9r`, that no node names, once the provider's trash retention (at least 30 days) has passed, together with the buckets below it. A bucket that a node names again has its marker removed. The disclaimer says that a deleted folder frees its space later.
- `listTrash` and `resolveTrashPaths` decrypt names via the reverse index and omit internal entries (`d`, `XX`, `dir.c9r`, `dirid.c9r`, `deleted.c9r`, `name.c9s`) and unknown ciphertext. Index rows of a trashed folder are kept until its buckets are collected.
- `restoreTrash` returns `TrashRestoreOutcome.Unsupported` only for an entry whose bucket has been collected.
- `listVersions`, `restoreVersion`, and `pruneVersions` translate the target file path to `<encName>.c9r` or `<sha1>.c9s/contents.c9r`.

### Case sensitivity and Unicode twins

- `XtraNameEncryptedProvider` declares **`CaseSensitivity.SENSITIVE`**.
- **Case-only rename** (`Report.txt` -> `report.txt`): distinct AES-SIV ciphertexts; executed as a normal rename/move.
- **NFC/NFD twins:** the engine already normalizes local names to NFC (`LocalScanner`, `PathNormalizer.nfc`), so the decorator cannot tell two spellings apart and has no rule of its own. Twin handling stays in the engine.

## Conflicts, recovery, and migration

### Conflicts

- **File conflict copies:** `encName (1).c9r` (and `.c9s` variants) are parsed outside the suffix and surfaced as cleartext conflict copies rather than failing Base64 decoding.
- **Directory-node conflict copies:** `dir (1).c9r` is surfaced as a diagnostic/conflict entry without overwriting the canonical `dir.c9r`.
- **Server-chosen names on write:** when `inner.upload`, `inner.createFolder`, or `inner.move` returns `CloudItem.keptBoth` or `nameOverridden`, translate the provider-chosen name back to a cleartext conflict name in the returned `CloudItem`.
- **Listing stays read-only:** never rename or mutate provider objects during `listChildren` or `delta`.

### Health scan and lost+found adoption

Fold name-integrity checks into the `unidrive xtra scan` / `check` verbs planned by #1018 (instead of a separate unrelated verb):

- Detect orphan buckets, missing `dir.c9r` nodes, missing `dirid.c9r` backups, invalid `name.c9s` hashes, duplicate nodes, and foreign cleartext entries.
- **Lost+found adoption (replaces single-`dirid.c9r` rebuild):** `dirid.c9r` stores only the bucket's own `dirId`, not its name or parent `dirId`, so rebuilding the original `dir.c9r` in place is impossible in the general case, and an orphan bucket is never written into a node that merely lacks one. Instead, adopt orphan buckets that hold entries into a recovery folder (`/lost+found/<shortId>`) by creating a new node referencing that `dirId`, and use `dirid.c9r` / child AES-SIV decryption to recover the children's names. A bucket with `deleted.c9r` is not adopted. (A future format revision may optionally store encrypted parent `dirId` and own name inside `dirid.c9r`.)
- **Age rule:** another device's running `mkdir` looks exactly like an orphan. Adopt or clean a bucket only when its newest entry is at least 24 hours old and two scans saw it unchanged.
- A listing that fails ends the scan. Only a typed not-found counts as absent.

### Migration, foreign entries, and key rotation

- **Content-only migration:** not performed in place. Enabling name encryption requires either an empty remote or a verified matching `xtra-vault.marker`.
- **Foreign cleartext entries:** any non-layout entry appearing in an encrypted root outside `d/` and `xtra-vault.marker` is ignored/flagged by `xtra scan` / `check` and never deleted or silently decrypted.
- **Key rotation:** rotating the master key re-wraps `wrappedNamesKey` without changing any file name or bucket hash. Rotating the names key itself renames the whole tree and is out of scope.

## Security limits and residual leaks

Documented for users in `unidrive xtra name-disclaimer` and docs:

- Provider web UI, search, previews, link sharing, and native sync clients see only opaque bucket names.
- **Residual leaks:**
  - File vs directory distinction per entry.
  - Entry count per bucket (folder cardinality).
  - Approximate name length (and exact shortening above `shortenThreshold`).
  - Same name reappearing in the same folder across time (deterministic AES-SIV).
  - Activity/timing correlation linking bucket creation to parent node creation.
  - Malicious provider swapping the encrypted content of two files undetected (unless bound by an authenticated metadata manifest in #1018).
  - Malicious provider swapping or copying two `dir.c9r` files undetected, which swaps folder contents or makes a folder contain itself: `dir.c9r` is not bound to its location. **Open before the freeze:** binding it to parent `dirId` and name costs a rewrite on every folder move.

## Measurement plan and pass/fail thresholds

Measure on `localfs`, one incremental-delta cloud provider (e.g., OneDrive or Dropbox), and one full-listing cloud provider (e.g., Internxt), comparing plain, content-only `aes-gcm-sym`, and `xtra-names-v1` (cold vs warm reverse index).

Reference baseline from #1888 (`localfs`, OpenJDK 25.0.5.1, Cryptomator v8 prototype):

- Shallow list (100 files): 2 calls cold / 1 warm vs 1 plain.
- Nested list (depth 5, 500 files): **17 calls cold / 11 warm vs 6 plain** (the 11-vs-6 warm gap came from per-folder listing probes to distinguish `dir.c9r` vs `symlink.c9r`; native `xtra-names-v1` skips that probe so warm nested listing targets 6 calls).
- First/repeat pin (1 MB), rename file, move folder (50 files): 1 call warm vs 1 plain.

Pass/fail thresholds before removing `feature_unavailable`, for entries directly in the root or below a parent path that is already cached. Cold, each further level of the path adds one `dir.c9r` read:

| Operation | Cold threshold | Warm threshold |
|---|---|---|
| Initial full enumeration (depth 5, 500 files) | `<= 2.5x` plain calls | `<= 1.25x` plain calls |
| Incremental delta (10 changed files in 1000-file tree) | n/a | `<= 1.2x` plain calls (0 extra folder probes for cached buckets) |
| `mkdir` | `<= 5` provider calls | `<= 5` provider calls |
| `rmdir` (any folder) | `<= 3` provider calls | `<= 3` provider calls |
| Upload (single file, short name) | `<= 1.5x` plain calls | `1.0x` plain calls |
| Many small files (100 x 1 KiB upload) | `<= 1.5x` plain wall time | `<= 1.5x` plain wall time |
| Folder move (50-file subtree) | `<= 2` provider calls | `1` provider call |
| Maximum encoded path length | Fits within OneDrive (400), Dropbox, Internxt, S3 limits (flat layout caps at ~256 chars) | Same |

## Invariants and test matrix

1. **No cleartext leakage on provider:** listing every path on `localfs` shows only `xtra-vault.marker`, `d`, `XX`, bucket directories, `dir.c9r`, `dirid.c9r`, `name.c9s`, `contents.c9r`, and opaque `.c9r`/`.c9s` names; no cleartext filename, folder name, or folder depth appears.
2. **Per-folder domain separation:** identical filenames in two different folders produce different ciphertext names; decrypting with the wrong `parentDirId` fails.
3. **Directory move touches one node:** renaming/moving a directory containing N files moves only its `<encName>.c9r` folder node; `dir.c9r` content and all child buckets remain unchanged.
4. **Long-name round-trip:** names exceeding `shortenThreshold` round-trip across create, list, read, rename (incl. short<->long crossing), and delete.
5. **Unreadable metadata never deletes local files:** with a `dir.c9r`, `name.c9s`, or bucket listing failing, every tracked row below that folder stays. A transient failure also returns `complete = false`; a permanent orphan does not, and remote deletes elsewhere are still detected.
6. **Fail-closed gate with vault marker:** `xtra_name_encryption = true` without matching `xtra_name_encryption_acknowledged`, without `aes-gcm-sym`, or against a non-empty remote with missing/mismatching `xtra-vault.marker` is refused; a non-empty remote with a valid marker joins cleanly.
7. **Lost+found recovery:** deleting a directory's `dir.c9r` node is detected by `xtra scan`/`check`, and its bucket is adopted into `/lost+found`, never into another node.
8. **SPI boundary conformance:** reflection test fails on any unclassified `CloudProvider` method and asserts zero cleartext paths reach `inner`.
9. **No remote change is dropped:** a remote add whose metadata read fails once is delivered by a later pass; a pass that ends before the cursor is promoted delivers queued items and tombstones again.
10. **Plaintext sizes through the full stack:** `listChildren`, `getMetadata`, `delta`, `move`, `listTrash`, and `listVersions` answer plaintext sizes for short and shortened files.

Required test coverage beyond core invariants:

- Delta add, delete, and move from a second device (incl. Dropbox path-only tombstones and cross-page child-before-parent buffering with restart resume).
- Second-device join with valid `xtra-vault.marker` and wrong-key refusal (never empty listing).
- Directory delete: a provider-trash restore brings the subtree back; `check` collects only marked, unnamed buckets past the retention; `listTrash` / `resolveTrashPaths` / `listVersions` behavior.
- Two-device concurrent `mkdir` (loser of `dir.c9r` adopts the winner's `dirId`; Internxt duplicate-node tie-break; non-empty losing bucket).
- Crash mid-`mkdir` and mid-rename (incl. short<->long threshold crossing).
- Case-only rename (`CaseSensitivity.SENSITIVE`).
- Conflict copies (`name (1).c9r`, `dir (1).c9r`, `keptBoth`, `nameOverridden`).
- Stale cache after remote move / recreate and cache clearing on `state reset`.
- Mount and CLI paths running without `state.db` (in-memory port fallback).
- Cryptomator v8 interop vectors (only if/when the optional Cryptomator mode is implemented).

## Implementation order

1. Review and freeze `xtra-names-v1` spec (including external design review and #1005 marker alignment).
2. Keep AES-SIV name codec (`macKey || encKey`, Tink `subtle.AesSiv`, `AD = ByteArray(0)` for bucket hash, unpadded `base64url_nopad`, no unused `dirIdKey`) and bucket mapper in `core/app/xtra`, with frozen test vectors. The layout and cache-table code on this branch predates this spec: it still moves a folder by writing a new node and deleting the old one, deletes a folder without `deleted.c9r`, and adopts without the age rule. Steps 4 and 5 replace it.
3. Add `xtra-vault.marker` creation/verification and update `XtraNameEncryption.kt` gate for second-device join and wrong-key refusal.
4. Move cache/reverse-index port interface to `core/app/core`; upgrade `state.db` side table to the `node_id`-keyed reverse index and handle `state reset` as under Cache safety.
5. Implement `XtraNameEncryptedProvider` (no blind `by inner`, full method table, `ScanContext` translation, pending queue with the retire rule, conflict resolution), wire it below `XtraPlaintextListings` in `XtraProviderWiring`, and add the reflection conformance test.
6. Add name-integrity checks and lost+found adoption to `unidrive xtra scan` / `check`.
7. Record `localfs` + cloud-provider overhead numbers against the thresholds above before removing `feature_unavailable`.

## References

- Issue #1007 (parent: #1018), spike #1008 / PR #1888 (`docs/dev/findings/cryptomator-v8-spike.md`), symmetric key chain #1006 (PR #1015), opt-in switch PR #1442
- Post-quantum hybrid KEM sibling: #1005 (`docs/dev/specs/xtra-hybrid-kem.md`)
- RFC 5297 (SIV Authenticated Encryption): https://datatracker.ietf.org/doc/html/rfc5297
