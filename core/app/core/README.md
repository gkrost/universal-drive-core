# `:app:core` — shared provider runtime

What every provider depends on, in one module. No provider-specific code lives here; if it would, it belongs in the provider module.

## What lives here

- **`org.krost.unidrive.CloudProvider`** — the SPI surface. `list`, `delta`, `download`, `upload`, `delete`, `move`, `quota`, etc. Implementations: `internxt`, `onedrive`, `dropbox`, `s3`, and the offline-development `localfs`.
- **`org.krost.unidrive.ProviderFactory` / `ProviderRegistry`** — `ServiceLoader`-based discovery. Each provider module ships a `META-INF/services/org.krost.unidrive.ProviderFactory` entry.
- **`org.krost.unidrive.ProviderException`** — base exception with `requestId` field. Providers extract their server-correlation header into this field so cross-provider grep on `requestId=…` in `unidrive.log` finds the value regardless of which adapter raised it.
- **`org.krost.unidrive.AuthenticationException`**, `CredentialHealth` — auth contract.
- **`org.krost.unidrive.HashAlgorithm`** — `QuickXor` (OneDrive), `Md5Hex` (S3, on the ETag), `DropboxContentHash` (Dropbox), and `Sha256Hex`, which no provider declares today. Provider declares its algorithm via `CloudProvider.hashAlgorithm()`; Internxt and localfs declare none (null: no verification), and Internxt checks each download against the shard hash instead.
- **Shared HTTP helpers** under `org.krost.unidrive.http`:
  - `HttpRetryBudget` — throttle coordinator of one HTTP client: it spaces request starts after a throttle, pauses them in a throttle storm, and hands out permits (`withPermit`) where a caller takes one, which today only Internxt's heavy listings do. OneDrive wires one, Internxt one per host (Drive REST, Bridge), Dropbox one, S3 one.
  - `RequestId` — Ktor plugin that gives every request a correlation id, sent in a header of its own and logged as `req=<id>` on the request's own lines (it is not in the MDC), and reports each attempt to the request metrics.
  - `truncateErrorBody` — log-noise guard for HTML 5xx pages.
- **`org.krost.unidrive.auth`** — the refresh latch (`RefreshableTokenLatch`), the credential file and its protection at rest (`CredentialStore`, `CredentialProtectors`), PKCE and the loopback callback (`Pkce`, `awaitOAuthCallback`), and near-expiry detection (`accessTokenNearExpiry`, `JwtExtractor`). The OAuth calls themselves live in the provider modules.
- **`org.krost.unidrive.UnidriveJson`** — one `Json {}` config for the provider responses.
- **`org.krost.unidrive.io`** — small `Files`/`Path` helpers: owner-only and atomic writes, retries of short Windows locks, path hashing for the log.

## Auth refresh model

Every token-bearing provider checks expiry **per-call**, not on a scheduler. The pattern:

1. At each API call site, read credentials through a closure (`tokenProvider`, `credentialsProvider`) that returns either the cached token or triggers refresh if `isNearExpiry()` / `isJwtNearExpiry()` returns true.
2. On 401 mid-call, force-refresh once and replay the request; a second 401 is an auth failure (OneDrive, Internxt, Dropbox).
3. Refresh is mutex-serialised + double-checked so a 401 storm produces exactly one refresh.
4. Storing the refreshed token runs in `withContext(NonCancellable)` so sibling cancellation can't half-write it to disk; the network call before it stays cancellable and is bounded to 60 s (`RefreshableTokenLatch`, OneDrive, Internxt, Dropbox).

This is strictly more robust than the wall-clock `setTimeout(refresh, exp - now - lead)` pattern other clients use — a suspended-then-resumed daemon either notices the token is expired on the next call (silent refresh) or hits a 401 (reactive refresh). There is no scheduled work that can misfire.

## HTTP client rules for a provider

What every HTTP provider (OneDrive, Internxt, Dropbox, S3) does today and a new one must. The status-by-status retry matrix is the KDoc of `HttpRetryBudget`; it is not repeated here.

1. **`Retry-After` wins over your own backoff.** Order: the header, then a vendor body hint (OneDrive's CDN `retryAfterSeconds`, Internxt's and Dropbox's `retry_after`), then exponential backoff. The shared parser (`parseRetryAfterHeader`) takes delta-seconds and an HTTP date (RFC 9110 section 10.2.3). Cap each wait and the total so a hint cannot make the engine look hung. Microsoft documents that throttled requests still count against its limits, so an early retry prolongs the throttle.
2. **Throttles slow the whole client.** Record every 429 and 503 on the client's `HttpRetryBudget` and take a slot from it immediately before each attempt (innermost, so a retry re-acquires one). One throttle spaces the next request starts out; a storm (four within 20 s, fewer on a smaller budget) pauses them all. Per-request waits alone let every coroutine wake at once into the next storm.
3. **Retry only what a replay cannot change.** Reads, a `PUT` to a fixed name or URL, and `DELETE` (a 404 means gone) are replay-safe. A commit step that may have landed server-side before the response was lost (Internxt `finishUpload`) is reconciled by looking, not repeated. A request the server refuses as malformed (400, 413, 415, 422) is refused again with the same bytes: raise `PermanentUploadFailureException` so queues do not retry it (Internxt does so for these statuses, the others for a name or path that is refused).
4. **401 means refresh once, then fail.** Replay the request once after a forced refresh; a second 401 is an auth failure. A pre-authenticated URL (a download or upload URL) that answers 401 or 403 has an expired token, not a bad account: re-resolve it once before treating it as auth.
5. **A 200 with an HTML body is not data.** The downloads of OneDrive and Internxt call `assertNotHtml` (S3 does not yet; Dropbox refuses an answer without its metadata header); otherwise a captive-portal page is written to disk as the file (or, on Internxt, decrypted into noise).

## Credential vault

`org.krost.unidrive.sync.Vault` (lives in `:app:sync` for historical reasons; consumer is the CLI `vault` subcommand) is `vault.enc`, AES-256-GCM under a passphrase: provider secrets moved out of `config.toml` (`vault encrypt`), the key that seals the credential files (`vault seal-credentials on`), the X-tra passphrase and, opt-in, an Internxt password. The OAuth tokens and the Internxt mnemonic themselves stay in the profile folder under `~/.config/unidrive/<profile>/`, owner-only and under the platform protection (DPAPI, Keychain, Secret Service), and sealed under the vault's key when sealing is on; see `docs/user/local-data.md`.

## When you add a helper here

The bar is "two providers would otherwise copy this." If it's specific to OneDrive's Graph quirks or Internxt's two-tier topology, it lives in the provider module. If it's a Ktor plugin, a retry primitive, an exception base, or a JSON config singleton, lift it here. Abstractions earn their keep; the two-implementation bar above is what that looks like for provider helpers in this module.
