# X-tra without a shared-TEMP staging file (GHSA-2gr6 item 2)

Status: phases 1 to 3, the uploads, are implemented; phase 4, the streaming download, is not built. There is no `DownloadSink` or
`XtraDecryptingSink`: a download writes the ciphertext to a staging file in the per-process owner-only folder and decrypts it from
there, off the sync loop and with the plaintext hashed as it is written (#1713). Uploads (2026-12-03; `UploadSource`, `XtraCiphertextSource`, `XtraStaging`; commits 20ca3dab and 934ba6cb, merged with the advisory fix a6349b98). Design of 2026-12-03. Owner decisions of 2026-11-27 (streaming, never re-seal changed bytes under a used nonce) and
2026-12-03 (scope below). Branch `fix/xtra-streaming` of the advisory's private fork.

## The problem

`XtraEncryptedProvider` encrypts the plaintext into `Files.createTempFile("xtra-", ".tmp")` and hands that path to the inner
provider; downloads land ciphertext in the same kind of file and decrypt from it. On Windows the file inherits `%TEMP%`'s
ACL, which on real machines grants Modify to other principals. Such a principal can swap the staged ciphertext between the
encrypt and the upload: the cloud gets foreign bytes, the engine records success, and the next reader refuses the file, so
the newest version is silently lost. On download a swap is refused by the AEAD (a denial of service only).

## Decisions (owner, 2026-12-03)

| Question | Decision |
| --- | --- |
| AES-GCM (alg 1 and alg 4, the default for new keys) | **Streams**: no staging file. The inner provider reads a virtual ciphertext that is re-derived on demand. |
| age-v1 (alg 2) and Tink (alg 3) | Their libraries draw fresh randomness per run, so the same bytes cannot be produced twice. They keep a staging file, but in a **per-process owner-only folder** (`createOwnerOnlyTempDirectory`), swept at start. |
| Downloads | **Stream-decrypt**: the inner provider writes into a decrypting sink; plaintext goes straight into the target's owner-only staging sibling. No ciphertext file. |
| Upload resume | **None for X-tra** (as today in effect): an interrupted X-tra upload starts over with a new file key and IV. |

## Upload: the `UploadSource` SPI

Every provider needs, before the first byte: the exact length; reads at any absolute offset, re-opened on retries and read
concurrently (OneDrive chunk and session resume, S3 and Internxt parts, Dropbox `correct_offset`); full digest passes
(S3 SHA-256 and MD5s, Internxt RIPEMD-160(SHA-256), OneDrive QuickXorHash on a collision); mtime and ctime metadata; a
resume identity. A `Path` gives all of that for free; a stream does not. So the SPI gets a source type with exactly those
properties:

```kotlin
interface UploadSource {
    val length: Long                       // exact, before the first byte
    val modifiedMillis: Long               // metadata: the PLAINTEXT's mtime (never a temp file's)
    val createdMillis: Long?
    val resumeKey: String?                 // stable identity for resume stores; null = this upload never resumes
    fun open(offset: Long = 0): InputStream    // a fresh stream at [offset]; any number of times, concurrently
    fun ensureUnchanged()                  // throws UploadSourceChangedException (retryable) if the source drifted
    val localPath: Path?                   // the real file when there is one (logging, LocalFs fast copy, Internxt tombstone key)
}
```

- `PathUploadSource(path)` wraps a file: `length` = size at construction, `open` = `Files.newInputStream` + skip (or a
  `FileChannel` at the position), `resumeKey` = the absolute path string (today's keys keep working), `ensureUnchanged` =
  size and mtime re-check. Providers converted to read only through the source behave exactly as before for plain files.
- `CloudProvider.upload(source: UploadSource, ...)` is the new entry point; `upload(localPath: Path, ...)` wraps the path by
  default. Each provider overrides one of the two: the five shipped providers override the source form; the SPI default of
  the source form forwards a source with a `localPath` to the Path form and refuses one without (a provider that only knows
  files cannot be handed X-tra's ciphertext by accident). Decorators built `CloudProvider by inner` must override the source
  form too (`ReadOnlyTrashProvider`, `XtraEncryptedProvider`).
- Helpers that took a `Path` (`progressTrackingFileRangeBody`, `progressTrackingFileBody`, QuickXorHash, S3 digest pass,
  Internxt fingerprint and encrypt pass, Dropbox chunks) take the source.
- Resume stores keyed on the path string use `resumeKey`; a null key skips the store entirely (no record written, none read).

### X-tra AES-GCM virtual ciphertext

The AES-GCM strategy is segmented: 64 KiB plaintext segments, a 16-byte tag each, nonce = IV ‖ segment index ‖ last-flag,
the serialized header bound as associated data. For a fixed file key, IV and header the ciphertext is a pure function of
the plaintext, and ciphertext segment N depends only on plaintext segment N. So `XtraCiphertextSource`:

- `length` = header length + plaintext length + 16 · segment count (computed from the plaintext length once).
- `open(offset)` reads plaintext from segment `offset / 65552` on, encrypts segment by segment and skips into the first one.
- Nonce safety (owner's constraint): a segment is re-sealed under the same nonce on every re-read, which is safe only if the
  plaintext bytes are identical. Every `open` re-checks the plaintext's size, mtime and a head-and-tail fingerprint taken at
  construction, and every segment's plaintext is hashed as it is read and compared with the hash recorded on the first pass
  over that segment. On any difference the source throws `UploadSourceChangedException`; `XtraEncryptedProvider` then aborts
  the upload and starts over from a freshly made plaintext source with a NEW file key and IV (3 attempts in all, then the
  engine's ordinary retry). Changed bytes are never sealed under a nonce that sealed other bytes.
- As built: construction reads the plaintext once (no sealing) and keeps a 64-bit SHA-256 prefix per segment (8 bytes per
  64 KiB); every later read seals exactly the bytes it read, after they matched. The same pass gives the plaintext SHA-256.
- `resumeKey` = null; `modifiedMillis`/`createdMillis` = the plaintext's (fixes the side finding that providers recorded the
  temp file's times).
- The plaintext SHA-256 for `sentSha256` is computed on the first full pass (the providers' digest pass or upload pass).

### age-v1 and Tink

Encrypt once into `<owner-only per-process dir>/xtra-<random>.tmp` and hand a `PathUploadSource` with `resumeKey = null` and
the plaintext's times. The per-process dir is made by `createOwnerOnlyTempDirectory(tempRoot, "unidrive-xtra-")`;
`xtra-*.tmp` and stale `unidrive-xtra-*` dirs older than a day are swept at daemon start.

Until phase 4 lands, downloads stage their ciphertext in the same owner-only per-process folder (`XtraStaging`), never in
the temp root.

## Download: the decrypting sink

The inner provider today writes a response body into a destination path (staged sibling + atomic move, with Range resume on
OneDrive and Internxt). The new SPI form takes a sink:

```kotlin
interface DownloadSink {
    fun open(resumeFrom: Long): OutputStream   // ciphertext bytes from [resumeFrom]; the sink decides which offsets it accepts
    fun committed(totalBytes: Long)            // the body is complete: verify and publish
    fun abandoned()
}
```

- `FileDownloadSink(destination)` is today's staging behaviour (sibling `.unidrive-tmp`, atomic move, kept partials for
  resume) so plain downloads do not change.
- `XtraDecryptingSink(destination)` parses the header, then decrypts segment by segment straight into the destination's own
  staging sibling (owner-only, next to the user's file, as `decryptStaged` does today) and publishes by atomic move; an
  `AEADBadTagException` is the existing content refusal. Resume: it accepts `resumeFrom` only at a whole ciphertext segment
  boundary it has already authenticated; otherwise it asks for 0. X-tra keeps `resumesDownloads = false` in this phase.
- The hash variants hash the plaintext as it is written (no second read of the destination).

## Phases (one branch, one PR on the fork, commits per phase)

1. `UploadSource` + `PathUploadSource`; all providers read through it; behaviour unchanged (existing tests green).
2. `XtraCiphertextSource` (AES-GCM) with the nonce-safety checks; `XtraEncryptedProvider.upload` uses it.
3. age-v1/Tink staging in the owner-only per-process dir; start-up sweep.
4. `DownloadSink` + `FileDownloadSink` in the providers' download paths; `XtraDecryptingSink`.

## Tests

- Conformance: every provider uploads from a non-file `UploadSource` (an in-memory source) and from `PathUploadSource`, with a
  retry that re-opens at an offset; no provider touches a `Path` when given a source without one.
- `XtraCiphertextSource`: `open(k)` equals the tail of a full `open(0)` for every segment boundary and off-boundary k; length
  matches; a plaintext changed between two opens throws; the provider restarts with a new key and IV (assert the two uploads'
  IVs differ) and never re-seals changed bytes under an old nonce.
- No file named `xtra-*.tmp` is created under the shared temp root for an AES-GCM upload or any download.
- age-v1/Tink: the staging file's folder is owner-only (`OwnerOnly.daclIsOwnerOnly`), and the sweep removes stale files.
- Downloads through the sink: round trip, an AEAD failure refuses, a truncated body throws, the plaintext hash matches.
- The inner providers record the plaintext's mtime, not a temp file's.
