# Cryptomator Vault Format 8 (`SIV_GCM`) Spike Findings

Date: 2027-01-02. Issue: #1008 (parent: #1018, step 2). Spike plan: `docs/dev/specs/xtra-cryptomator-v8-spike.md`.
Prototype: `core/app/xtra/src/test/kotlin/org/krost/unidrive/xtra/cryptomator/` (test-only; no production wiring, no new dependencies).

## Summary recommendation for #1007

**No-go on `org.cryptomator:cryptolib`** (AGPL-3.0 is incompatible with this repository's Apache-2.0 licence, and it adds ~7.73 MiB of jars with two extra shaded copies of BouncyCastle).

**Conditional Go on a pure-JVM + `bcprov 1.87` Cryptomator v8 (`SIV_GCM`) implementation — only if** both of the following are accepted/completed by the owner:

1. Accept the format's lack of final-chunk truncation authentication (a file truncated cleanly at a `32 KiB + 28 B` chunk boundary still passes GCM verification, unlike X-tra's `AesGcmStrategy`).
2. Run the missing bidirectional interop test with an actual **Cryptomator 1.19+** desktop/mobile client (Cryptomator is not installed in this dev environment).

If strict chunk-boundary truncation protection is a non-negotiable requirement for #1007, the recommendation is **No-go** for Cryptomator v8 as the primary format — keep X-tra's own encrypted-name format on top of `AesGcmStrategy` / Tink streaming for #1007, and treat Cryptomator v8 as an optional interoperability mode.

## 1. Library evaluation, licence, JDK 25, and jar size

| Artifact | Version | Licence | Jar size (bytes) | Notes |
|---|---|---|---|---|
| `org.cryptomator:cryptolib` | `2.4.0` (latest stable; `3.0.0-beta1` released Dec 2026) | **AGPL-3.0** (dual-licensed w/ commercial option) | 2,321,245 (~2.21 MiB) | Multi-release JAR (8/9/22; build requires JDK >= 22). Shades & relocates minimized `bcpkix-jdk18on:1.86` under `org.cryptomator.cryptolib.shaded.bouncycastle`. |
| `org.cryptomator:siv-mode` | `1.6.1` | **MIT** | 2,727,258 (~2.60 MiB) | Transitive dep of `cryptolib`. Shades & relocates minimized `bcprov-jdk18on:1.80` under `org.cryptomator.siv.org.bouncycastle`. |
| `com.google.guava:guava` | `33.7.2-jre` | Apache-2.0 | 3,057,659 (~2.92 MiB) | Not currently on `:app:xtra` runtime classpath. |
| `com.google.code.gson:gson` | `2.14.0` | Apache-2.0 | 313,604 (~306 KiB) | Already present at `2.13.2` via Tink (bump delta negligible). |
| `org.slf4j:slf4j-api` | `2.0.20` | MIT | 70,255 (~69 KiB) | Already on `:app:xtra` runtime classpath (0 delta). |

Key findings:

- **Licence blocker:** `universal-drive-core` is **Apache-2.0**; `org.cryptomator:cryptolib` is **AGPL-3.0** (`pom.xml` and `LICENSE.txt` at tag `2.4.0`). Linking `cryptolib` into Apache-2.0 distributions is incompatible without relicensing or purchasing a commercial licence.
- **No classpath collision with `bcprov 1.87`, but triple BC bloat:** Because both `cryptolib` and `siv-mode` shade and relocate their own BouncyCastle classes (`bcpkix-jdk18on:1.86` and `bcprov-jdk18on:1.80`), they do not directly collide with the pinned `org.bouncycastle:bcprov-jdk15to18:1.87` in `core/app/xtra/gradle.lockfile`. However, adding `cryptolib` adds **~7.73 MiB** net runtime jar delta (`cryptolib` + `siv-mode` + `guava`) and ships three separate BouncyCastle copies.
- **Zero-dependency alternative verified on JDK 25:** The spike prototype implements `masterkey.cryptomator` (scrypt `N = 2^15`, `r = 8`, `p = 1` + RFC 3394 wrap + `versionMac`), `vault.cryptomator` (HS256 JWT), RFC 5297 AES-SIV (verified against Appendix A.1 test vector), Base32 SHA-1 `d/<2>/<30>/` bucket routing, `.c9r`/`.c9s` naming, and 32 KiB AES-GCM chunks using only JDK 25 APIs and the already-pinned `bcprov 1.87` (**0 bytes jar delta**).
- **JDK 25 runtime:** OpenJDK `25.0.5.1` compiled and passed all 7 spike tests cleanly with zero flags or patches. (`cryptolib` itself was not executed on JDK 25 because it was disqualified by AGPL-3.0 and not added to `build.gradle.kts`.)

## 2. Measured `localfs` round-trip cost

Measured via `CryptomatorV8SpikeTest` on OpenJDK 25.0.5.1 with a `CountingCloudProvider` wrapping `LocalFsProvider`:

| Operation | Plain | `aes-gcm-sym` | Cryptomator v8 (cold cache) | Cryptomator v8 (warm `dirId` cache) |
|---|---|---|---|---|
| List shallow folder (100 files) | 1 calls (1.4 ms) | 1 calls (0.8 ms) | 2 calls (3.4 ms) | 1 calls (2.0 ms) |
| List nested tree (depth 5, 500 files) | 6 calls (15.6 ms) | 6 calls (3.0 ms) | 17 calls (17.9 ms) | 11 calls (11.1 ms) |
| First pin (1 MB file) | 1 calls (1.5 ms) | 1 calls (25.1 ms) | 1 calls (3.2 ms) | 1 calls (3.1 ms) |
| Repeat pin (1 MB file) | 1 calls (4.5 ms) | 1 calls (7.3 ms) | 1 calls (3.0 ms) | 1 calls (3.6 ms) |
| Rename file | 1 calls (4.0 ms) | 1 calls (0.6 ms) | 2 calls (2.0 ms) | 1 calls (0.6 ms) |
| Move folder (50 files) | 1 calls (1.2 ms) | 1 calls (0.4 ms) | 1 calls (1.2 ms) | 1 calls (0.5 ms) |

Notes on the measurements:

- **Warm `dirId` cache keeps flat listings, pins, renames, and folder moves at 1 SPI call.** Folder move is O(1) (moves only the parent's `.c9r` directory node; the child bucket `d/<2>/<30>/` stays untouched).
- **Hidden directory-type probe cost:** On the nested tree (depth 5, 500 files), warm Cryptomator v8 made **11 calls vs 6** plain/aes-gcm-sym because each directory node on the provider is a folder (`<enc>.c9r/`) whose contents must be listed to distinguish `dir.c9r` vs `symlink.c9r` (and cold cache adds 6 `dir.c9r` downloads → **17 calls**). Every `.c9s` shortened name (`> 220` chars) would add another `name.c9s` download call on listing unless cached.
- **`aes-gcm-sym` first pin latency (25.1 ms vs 3.2 ms)** reflects full `XtraEncryptedProvider` staging + SHA-256 + lazy `XtraSymmetricKeyStore` passphrase unlock on the first call, whereas the spike client held unwrapped `MasterKeys` in memory.
- **scrypt key derivation latency:** Opening `masterkey.cryptomator` with `N = 32768`, `r = 8`, `p = 1` took **87.6 ms** on JDK 25 (`bcprov 1.87` `SCrypt`).

## 3. Placeholder and `state.db` mapping

- **Logical cleartext path:** stays in `state.db`, mount root, and OS placeholders (unchanged from existing X-tra design).
- **Provider path:** maps through `parentDirId` → `d/<2>/<30>/<base64url(aesSiv(nfcName, parentDirId))>.c9r` (or `<sha1>.c9s/contents.c9r` + `name.c9s` when encrypted name exceeds 220 chars).
- **`remote_id` & `dirId`:** `state.db` continues tracking the provider's `remote_id` for the `.c9r` file / `.c9r` folder node, plus a persistent cache of `logicalPath -> dirId` UUID so restarts avoid cold-cache `dir.c9r` round-trips.
- **Rename within folder:** single `move` of the `.c9r` node (or `.c9s` directory if length crosses 220 chars, rewriting `name.c9s`).
- **Move folder (within or across parents):** single `move` of the folder's `.c9r` node using the destination `parentDirId` as AES-SIV AD; child buckets are untouched.
- **Conflict copies:** provider-generated `name (1).c9r` is ignored/flagged rather than silently failing Base64 decoding; a full implementation should detect the suffix outside `.c9r` and surface a conflict entry.

## 4. Behaviour-gap decisions

| Gap | Decision for Cryptomator v8 mode | Rationale |
|---|---|---|
| **Chunk-boundary truncation** (no final-chunk flag in GCM AAD) | **Accept as documented format limit** (do not add sidecar bytes inside `.c9r`) | Verified in `CryptomatorV8SpikeTest`: truncating a multi-chunk file at `68 + 32796` bytes still passes GCM authentication for chunk 0. Mid-chunk truncation fails GCM tag verification and `plaintextSizeOf` returns `null`. Any modification to chunk AAD would break Cryptomator compatibility. |
| **`.c9u` in-use markers** (Cryptomator Hub / sync markers) | **Ignore on read; refuse writes only when explicitly marked locked** | Keeps read listings clean (`CryptomatorV8VaultClient.listDirectory` skips `*.c9u`). |
| **`vault.cryptomator` JWT** | **Strictly verify signature and fail closed** | Constant-time HS256 check using `encKey ‖ macKey`; require `alg == "HS256"`, `typ == "JWT"`, `kid == "masterkeyfile:masterkey.cryptomator"`, `format == 8`, `cipherCombo == "SIV_GCM"`, `shorteningThreshold in 36..220`, and `jti` present. Refuses Hub vaults, format 7, `SIV_CTRMAC`, tampered signatures, and missing fields. |

## 5. Verification performed vs not run

Verified locally on OpenJDK 25.0.5.1 (`CryptomatorV8SpikeTest`, 7 tests passed, 0 failures):

- RFC 5297 Appendix A.1 AES-SIV test vector matches byte-for-byte.
- `masterkey.cryptomator` round-trip with scrypt `N = 32768`, `r = 8`, `p = 1` (87.6 ms open latency) and rejection of wrong passphrase / unsupported scrypt cost param.
- `vault.cryptomator` HS256 JWT verification and fail-closed rejection of tampered signature, format 7, `SIV_CTRMAC`, Hub `kid`, and missing `jti`.
- Filename encryption binds `parentDirId` AD and rejects cross-directory transplant.
- Chunk-boundary truncation passes GCM verification (documented limit); mid-chunk truncation fails and `plaintextSizeOf` returns `null`.
- `localfs` vault layout round-trips ASCII, Unicode NFD→NFC normalization, long filename (`> 220` chars creating `.c9s/name.c9s` + `contents.c9r`), empty file, nested directories, and `> 1 MB` multi-chunk file.
- `localfs` round-trip benchmark across Plain, `aes-gcm-sym`, Cryptomator v8 cold cache, and Cryptomator v8 warm cache.

Not run in this environment:

- **Bidirectional Cryptomator 1.19 desktop/mobile GUI interop:** `cryptomator` is not installed on this machine, so opening the spike-created vault in Cryptomator 1.19 and reading a Cryptomator-1.19-created vault could not be executed here.
- **Live cloud providers (OneDrive / Internxt):** deferred by spec (`localfs` first).
- **Runtime execution of `org.cryptomator:cryptolib` on JDK 25:** skipped because AGPL-3.0 precludes adoption.
