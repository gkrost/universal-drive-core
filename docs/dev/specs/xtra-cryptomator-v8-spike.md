# Cryptomator Vault Format 8 (`SIV_GCM`) Spike Plan — Design Spec

Status: draft spike plan (2027-01-02). Issue: #1008 (parent: #1018, step 2). Blocks freezing the name format in #1007 (owner decision 2026-12-11).

## Goal and non-goals

Determine with measured evidence on `localfs` whether X-tra should support **Cryptomator vault format 8 (`SIV_GCM`)** as an X-tra algorithm so that:

- a UniDrive profile's encrypted tree opens in Cryptomator desktop and mobile clients, and
- an existing Cryptomator vault on OneDrive or Internxt mounts directly in UniDrive.

Non-goals for the spike:

- Production PR or enabling the algorithm for users.
- Cloud-provider live testing during the initial spike (`localfs` first, owner decision 2026-11-27).
- Cryptomator Hub vaults (only `masterkey.cryptomator` + passphrase via scrypt `N = 2^15`).

## Questions the spike must answer

### 1. Library vs own code (and licence check)

- Evaluate `org.cryptomator:cryptolib` (verify exact licence, Maven coordinates, JDK 25 compatibility, and transitive dependency footprint against the current `bcprov 1.87` pin in `core/app/xtra/build.gradle.kts`).
- Note: Cryptomator Desktop is GPLv3 (do not copy code from it); `cryptofs` wraps `java.nio.file.FileSystem` over paths and does not map cleanly onto the engine's provider SPI.
- Preferred candidate architecture: reuse `cryptolib` for masterkey/scrypt, vault JWT verification, AES-SIV name cryptor, and GCM chunk content cryptor, while implementing the `.c9r`/`.c9s` bucket layout directly against the engine's provider SPI.
- Record the exact jar size delta if `cryptolib` enters the runtime image (compare with the existing `tink` measurement approach).

### 2. Provider SPI round-trip cost

Measure on `localfs` against plain mode and current content-only X-tra (`aes-gcm-sym`):

| Operation | Plain | `aes-gcm-sym` | Cryptomator v8 (cold cache) | Cryptomator v8 (warm `dirId` cache) |
|---|---|---|---|---|
| List shallow folder (100 files) | measure | measure | measure | measure |
| List nested tree (depth 5, 500 files) | measure | measure | measure | measure |
| First pin (1 MB file) | measure | measure | measure | measure |
| Repeat pin (1 MB file) | measure | measure | measure | measure |
| Rename file | measure | measure | measure | measure |
| Move folder (50 files) | measure | measure | measure | measure |

Record both provider request count and elapsed wall time.

### 3. Placeholder and `state.db` mapping

Define and test the exact mapping between:

- cleartext logical path (kept in `state.db`, mount root, and CfAPI placeholders)
- `.c9r` / `.c9s` node path on the provider
- provider `remote_id` and `dirId` UUID

Verify behaviour for:

- file rename (within folder and across folders)
- folder move (single `dir.c9r` node rewrite; child buckets untouched)
- conflict copies (including provider-generated `name (1).c9r` names)
- long names (`> 220` chars via `.c9s/name.c9s`)

### 4. Known behaviour gaps vs X-tra invariants

Document each gap and whether X-tra can mitigate it without breaking Cryptomator compatibility:

- **Chunk-boundary truncation:** Cryptomator computes cleartext size from ciphertext length and does not authenticate total chunk count with a final-segment flag (unlike `AesGcmStrategy.kt`'s `last` byte in the nonce). Document as an accepted format limit if compatibility is chosen; never add an incompatible sidecar flag inside `.c9r` files.
- **`.c9u` in-use markers:** decide whether to ignore on read or refuse writes when present.
- **Vault config JWT (`vault.cryptomator`):** HMAC-SHA256 signed with master keys; verify signature and `format == 8`, `cipherCombo == "SIV_GCM"`, `shorteningThreshold` on open, and fail closed on unknown format/combo.

### 5. Key loading

- Load `masterkey.cryptomator` + passphrase using scrypt (`N = 2^15`, `r = 8`, `p = 1`) only.
- Measure open latency on JDK 25 and confirm zero plaintext key material leaks to logs.
- Refuse Hub / unsupported vault versions cleanly with a clear error message.

## Acceptance criteria (done when)

1. A throwaway spike branch on `localfs`:
   - creates a format 8 (`SIV_GCM`) vault that **Cryptomator 1.19** opens and reads cleanly;
   - reads a vault created by **Cryptomator 1.19** containing ASCII/Unicode names, a nested directory tree, a long filename (`> 220` chars), and a multi-chunk file (`> 1 MB`).
2. A short report is committed to `docs/dev/findings/cryptomator-v8-spike.md` containing:
   - the `cryptolib` licence, version, JDK 25, and jar-size findings;
   - the completed round-trip table above;
   - behaviour-gap decisions (truncation, `.c9u`, JWT);
   - an explicit **go / no-go** recommendation for adopting Cryptomator v8 as #1007's format.

## Go / no-go criteria

- **Go** if: `cryptolib` licence is compatible, JDK 25 works without patching `bcprov 1.87`, warm-cache list/pin overhead is acceptable, and Cryptomator 1.19 interop passes in both directions.
- **No-go** (fall back to X-tra's own format in #1007) if: licence or dependency conflicts block inclusion, or round-trip overhead / truncation risk outweighs interop value.

## References

- Issue #1008 (parent: #1018, step 2), blocked sibling #1007 (`docs/dev/specs/xtra-encrypted-names.md` on `issue/1007`)
- Symmetric default: #1006 (PR #1015)
- Post-quantum hybrid KEM sibling: #1005 (`docs/dev/specs/xtra-hybrid-kem.md` on `issue/1005`)
- Cryptomator vault format 8 specification: https://docs.cryptomator.org/en/latest/security/vault/
