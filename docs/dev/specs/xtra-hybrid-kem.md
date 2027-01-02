# X-tra Post-Quantum Hybrid Key Wrap (`aes-gcm-pq`) — Design Spec

Status: draft design (2027-01-02). Issue: #1005 (parent: #1018, step 7). PR #1886 remains a draft pending the owner's use-case decision below (review 6590953631, inline comment 5123198149).

## Goal and non-goals

Add a post-quantum hybrid public-key wrap algorithm for X-tra that protects per-file AES-256 keys against "harvest now, decrypt later" attacks (Shor's algorithm against RSA-2048 in `aes-gcm` and X25519 in `age-v1`).

Target crypto stack: **JDK 25 native APIs only** (zero new dependencies). `core/app/xtra` already compiles and runs on `jvmToolchain(25)`, which provides:

- `javax.crypto.KEM.getInstance("ML-KEM-768")` and `KeyPairGenerator.getInstance("ML-KEM-768")` (FIPS 203, JEP 496)
- `KeyPairGenerator.getInstance("X25519")` and `KeyAgreement.getInstance("X25519")` (RFC 7748)
- `MessageDigest.getInstance("SHA3-256")`
- `Cipher.getInstance("AES/GCM/NoPadding")`

Non-goals for this slice:

- Replacing `aes-gcm-sym` as `XtraAlgorithm.NEW_KEY_DEFAULT` (#1006). Symmetric encryption remains the default for single-installation profiles.
- Migrating or re-wrapping existing `aes-gcm` (id `1`), `age-v1` (id `2`), `tink-aes-gcm` (id `3`), or `aes-gcm-sym` (id `4`) files.
- Encrypted filenames / hidden tree (#1007).
- Implementing a header-only `xtra rewrap` format (#1018 item 9); see "Rewrap compatibility" below.

## Prerequisite: use case

**Status: open owner decision blocker.** PR #1886 is kept as a draft while this prerequisite remains unconfirmed (review 6590953631, inline comment 5123198149).

Today X-tra has no write-only or multi-installation recipient flow that requires a public key. Before merging this implementation and permanently reserving algorithm ID `5` and the `XTRQ` format, confirm the primary use case (e.g., write-only/ingest devices encrypting with only the public encapsulation key, or sharing files with another installation without sharing a symmetric master key).

## Algorithm registration

Existing IDs in `core/app/xtra/src/main/kotlin/org/krost/unidrive/xtra/`:

| ID | Config name | Key file | Wrap primitive | `quantumResistant` |
|---|---|---|---|---|
| `1` | `aes-gcm` | `xtra.key` | RSA-2048-OAEP (256 B slot) | `false` |
| `2` | `age-v1` | `xtra-age.key` | X25519 (age-v1) | `false` |
| `3` | `tink-aes-gcm` | `xtra-tink.key` | Tink AES-GCM-HKDF | `true` |
| `4` | `aes-gcm-sym` | `xtra-sym.key` | AES-256-GCM master key (60 B slot) | `true` |
| `5` (proposed) | `aes-gcm-pq` | `xtra-pq.key` | X-Wing (`ML-KEM-768` + `X25519`, 1,180 B slot) | `true` |

In `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/XtraAlgorithm.kt`:

- Add `AES_GCM_PQ("aes-gcm-pq", "xtra-pq.key", "init-pq", "change-passphrase-pq", true)`.
- Keep `NEW_KEY_DEFAULT = AES_GCM_SYM` and `UNSET_DEFAULT = AES_GCM`.
- `sharedPassphraseReminders` already covers every `XtraAlgorithm` entry automatically.

## KEM construction: X-Wing (`ML-KEM-768` + `X25519`)

Use **X-Wing** (`draft-connolly-cfrg-xwing-kem`) rather than an ad-hoc combiner or HPKE:

- Simple, stateless, zero extra framing, and directly maps onto JDK 25 `KEM` + `KeyAgreement` + `SHA3-256`.
- Uses FIPS 203 `ML-KEM-768` paired with RFC 7748 `X25519`.
- Security holds as long as **either** `ML-KEM-768` **or** `X25519` remains unbroken (hybrid IND-CCA2).

### Combiner

```text
XWING_LABEL = 0x5c 0x2e 0x2f 0x2f 0x5e 0x5c   (ASCII "\.//^\")

Encapsulate(pk_M, pk_X):
  (ss_M, ct_M) = ML-KEM-768.Encapsulate(pk_M)   // ss_M: 32 B, ct_M: 1,088 B
  (ek_X, sk_X) = X25519.KeyGen()                // ek_X: 32 B (raw u-coord)
  ss_X         = X25519.Agree(sk_X, pk_X)       // ss_X: 32 B
  ss           = SHA3-256(ss_M || ss_X || ek_X || pk_X || XWING_LABEL)
  ct           = ct_M || ek_X                   // 1,120 B
  return (ss, ct)

Decapsulate(sk_M, sk_X, pk_X, ct):
  split ct into ct_M (1,088 B) and ek_X (32 B)
  ss_M = ML-KEM-768.Decapsulate(sk_M, ct_M)
  ss_X = X25519.Agree(sk_X, ek_X)
  return SHA3-256(ss_M || ss_X || ek_X || pk_X || XWING_LABEL)
```

- Check for all-zero `ss_X` (low-order `X25519` point) and reject with `XtraFileKeyRefusedException`.
- Zero `ss_M`, `ss_X`, `ss`, and ephemeral `sk_X` byte arrays in `finally` blocks where the JDK permits.
- Validate against the official X-Wing test vectors in unit tests.

### On-disk file format (`XtraHeader` + `AesGcmStrategy`)

The existing `XtraHeader` format is unchanged:

```text
XTRA(4) || version(1 = 0x01) || algorithmId(1 = 0x05)
  || wrappedKeyLen(2 = 1180) || wrappedKey(1180)
  || ivLen(2 = 12) || iv(12)
  || AES-256-GCM segmented ciphertext (64 KiB segments, 16 B tag each)
```

Inside the 1,180-byte `wrappedKey` slot (well within `XtraHeader`'s uint16 limit of 65,535 bytes):

```text
offset  size  field
     0  1088  ct_M: ML-KEM-768 ciphertext
  1088    32  ek_X: X25519 ephemeral public key (raw little-endian u-coordinate)
  1120    12  nonce: random 96-bit AES-GCM nonce
  1132    48  AES-256-GCM(ss, fileKey(32)) || tag(16), AAD = WRAP_LABEL ("XTRA-PQ-WRAP-V1")
```

Note on segment encryption: `AesGcmStrategy.kt` is reused unchanged (64 KiB segments, 128-bit tags, full serialized `XtraHeader` as segment AAD, bytes 4..10 big-endian segment index, byte 11 last-segment flag).

Add a factory method matching `AesGcmStrategy.symmetric`:

```kotlin
const val ALGORITHM_HYBRID_PQ: Byte = 5

fun hybridPq(keys: Lazy<XtraHybridKeyStore>): AesGcmStrategy =
    AesGcmStrategy(
        ALGORITHM_HYBRID_PQ,
        XtraHybridKeyStore.WRAPPED_KEY_LENGTH, // 1180
        { keys.value.wrapKey(it) },
        { keys.value.let { store -> store::unwrapKey } },
    )
```

## Key store (`XtraHybridKeyStore`)

Mirror `XtraSymmetricKeyStore`'s file locking, exclusive creation, backup on forced import, passphrase verification, and KDF bounds:

- Private key file: `xtra-pq.key` (owner-only permissions via `OwnerOnlyAtomicWrite`).
- Optional public-only export: `xtra-pq.pub` (1,216 bytes: `ek_M(1184) || pk_X(32)`) for write-only/ingest devices once that use case is confirmed.

### Private key file layout (`xtra-pq.key`)

All integers big-endian:

```text
offset  size  field
     0     4  magic "XTRQ"
     4     1  version 0x01
     5     1  kdf 0x01 = PBKDF2-HMAC-SHA256
     6     4  iterations (uint32; 600,000 written, accepted in [600,000, 10,000,000])
    10    16  salt
    26    12  GCM nonce
    38    4+  sealed payload + 16-byte GCM tag, AAD = bytes 0..37
```

Sealed payload (length-prefixed so JDK PKCS#8 encodings do not hardcode ASN.1 lengths):

```text
mlKemPkcs8Len(4) || mlKemPrivateKey.encoded (PKCS#8)
  || mlKemPubLen(4) || mlKemPublicKey.encoded (X.509)
  || x25519Pkcs8Len(4) || x25519PrivateKey.encoded (PKCS#8)
  || x25519PubRaw(32)
```

Note: storing `mlKemPublicKey` and `x25519PubRaw` inside the sealed blob guarantees `pk_X` is always available for X-Wing decapsulation and public-key export without re-deriving from private scalars.

Verify on JDK 25 that `KeyFactory.getInstance("ML-KEM-768")` round-trips PKCS#8 private and X.509 public encodings cleanly, and prefer raw 64-byte FIPS 203 seed encoding if/when JDK exposes it consistently.

## Error handling and invariants

1. **Wrong wrapped-key length** (`!= 1180`): throw `XtraFileKeyRefusedException` (via `AEADBadTagException` or `IllegalBlockSizeException` mapping in `AesGcmStrategy.unwrapFileKey`).
2. **All-zero X25519 shared secret** or **wrong unwrapped file-key length** (`!= 32`): throw `XtraFileKeyRefusedException`, never fall back to AES-128/192.
3. **Corrupted `ct_M` or tampered `wrappedKey`**: ML-KEM implicit rejection produces a pseudorandom `ss_M`, which yields a wrong `ss` and fails the AES-GCM tag on the file-key slot (`AEADBadTagException` -> `XtraFileKeyRefusedException`).
4. **Tampered `XtraHeader` bytes** (algorithm ID, `wrappedKey`, or `iv`): fails the first segment's GCM tag because `AesGcmStrategy` binds `XtraHeader.ReadResult.Valid.bytes` as segment AAD.
5. **Wrong passphrase or modified iteration count**: fails the key file's GCM tag (`bytes 0..37` as AAD).
6. **Concurrent `generate()` / `importKey()`**: protected by `withKeyFileLock(keyPath)` and `createKeyFileExclusively`, matching `XtraSymmetricKeyStore`.
7. **Passphrase change after external import**: refused if the on-disk bytes changed since `load()`.

## Rewrap compatibility (#1018 item 9)

Because `AesGcmStrategy` binds the entire serialized `XtraHeader` (including `wrappedKey`) as AAD on every 64 KiB segment, **header-only `xtra rewrap` is not possible on algorithm `5`** (the same restriction as `aes-gcm` id `1` and `aes-gcm-sym` id `4`).

If header-only rewrapping is required in XTRA v2 (#1018 item 9), the v2 envelope format must separate:

- immutable content parameters (version, algorithm/content format ID, content nonce/IV) bound as segment AAD, and
- one or more replaceable key envelopes wrapping the file key (or a profile KEK), authenticated by their own AEAD tag rather than by every content segment.

That keeps `aes-gcm-pq` (id `5`) strictly compatible with the existing v1 `AesGcmStrategy` without complicating v1 decryption.

## Implementation plan (when unblocked)

1. Confirm the public-key use case (write-only ingest vs cross-installation sharing).
2. Add `XtraHybridKeyStore.kt` in `core/app/xtra` with JDK 25 `KEM`/`X25519`/`SHA3-256`, matching `XtraSymmetricKeyStore` locking and backup rules.
3. Add `ALGORITHM_HYBRID_PQ = 5` and `AesGcmStrategy.hybridPq(...)` in `AesGcmStrategy.kt`.
4. Add `AES_GCM_PQ` to `XtraAlgorithm.kt` and wire `init-pq`, `change-passphrase-pq`, `export-key`, `import-key`, and optional public-key export in `core/app/cli`.
5. Tests:
   - Official X-Wing test vectors (encapsulate/decapsulate parity).
   - Round-trip encrypt/decrypt, `plaintextSizeOf` parity, empty file, multi-segment file.
   - Failure paths: wrong key, flipped byte in `ct_M` / `ek_X` / `nonce` / tag, truncated `wrappedKey`, all-zero X25519 shared secret, wrong passphrase, modified iteration count, stale `changePassphrase` after concurrent import.
   - Key export/import round-trip (including `--force` backup).
   - CLI `XtraAlgorithmTest` covering `AES_GCM_PQ` and `sharedPassphraseReminders`.

## References

- Issue #1005 (hybrid KEM), parent epic #1018 (X-tra v2 / item 9 `xtra rewrap`)
- #1006 / PR #1015 (symmetric default `aes-gcm-sym`)
- NIST FIPS 203 (ML-KEM): https://csrc.nist.gov/pubs/fips/203/final
- X-Wing (`draft-connolly-cfrg-xwing-kem`): https://datatracker.ietf.org/doc/draft-connolly-cfrg-xwing-kem/
- JEP 496 (Quantum-Resistant Module-Lattice-Based Key Encapsulation Mechanism): https://openjdk.org/jeps/496
