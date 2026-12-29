# OneDrive provider

Talks to Microsoft Graph v1.0 (`https://graph.microsoft.com/v1.0`) through `GraphApiService`, which centralises bearer-token auth, 401-on-expiry refresh, and the 429/503 throttle budget.

## Personal, work and school accounts

The profile's `authority_url` decides which Microsoft authority the device-code sign-in and the token calls use. The default is the personal authority, `https://login.microsoftonline.com/consumers/oauth2/v2.0`, which accepts personal accounts only. `profile set <profile> authority_url https://login.microsoftonline.com/organizations/oauth2/v2.0` moves the profile to work or school accounts; the segment may also be one tenant (a tenant id or verified domain) so the sign-in asks that tenant alone. The value is validated as exactly an `https://login.microsoftonline.com/{segment}/oauth2/v2.0` address, and a running daemon is restarted for it to count. The Graph host stays `graph.microsoft.com` in every case; national clouds (Germany, China, US government) answer on other Graph hosts and stay unsupported (#42).

A work or school tenant can leave user consent off, and then a sign-in is refused until the tenant admin granted consent for the app once, tenant-wide. When the profile's authority is an organization's, `auth begin` answers with `admin_consent_url` beside the device code: the admin-consent URL Microsoft documents (`https://login.microsoftonline.com/{tenant}/v2.0/adminconsent` with `client_id`, `scope` and `redirect_uri`, read 2026-11-10) built from the app registration's id, the Graph scope the provider asks for and the registered `127.0.0.1` loopback redirect (`localhost` while `oauth_redirect_host = "localhost"` is set). The admin opens it once and approves; the browser then lands on the loopback redirect, which answers nothing — the consent is already granted, and the user's sign-in goes through from then on. For the personal authority, and for `common`, no URL is derived (`common` is not to be used for admin consent).

The app registration itself must allow organizational accounts ("Accounts in any organizational directory and personal Microsoft accounts" in the Azure portal) before any tenant can use it, and `http://127.0.0.1:8080/callback` (or the port `UNIDRIVE_ONEDRIVE_OAUTH_PORT` moves it to) must be a registered redirect URI for the admin-consent reply to have somewhere to land. The profile key `oauth_redirect_host = "localhost"` switches the host back to `localhost` for one release.

## Using your own app registration (`application_id`)

By default sign-in uses this build's public client registration. A fork or redistributor that registered its own public client app sets `profile set <profile> application_id <guid>` (the Application (client) ID GUID from Entra; anything else is refused). The id is used for browser sign-in, code exchange, device-code sign-in, refresh and the admin-consent URL. Changing it on a signed-in profile makes the next refresh fail, because the stored refresh token belongs to the old registration; sign in again. The registration needs the `http://127.0.0.1:<port>/callback` redirect URI (port 8080 unless `UNIDRIVE_ONEDRIVE_OAUTH_PORT` moves it); see `docs/dev/specs/onedrive-app-registration.md`.

## Migrating `include_shared` (#1247)

`include_shared` is retired. Microsoft retired `GET /me/drive/sharedWithMe`, the listing it read, and the engine no longer calls it. A profile that still sets the key to `true` or `false` loads and logs one WARN per process; the key changes nothing. A value that is not a boolean is refused when the config is read, as before. `profile set <profile> include_shared ...` answers `key_retired`. To sync shared content, add it to My files in OneDrive ("Add shortcut to My files"): shortcuts flow through the plain delta for every profile, with no switch. A shortcut whose facets and size are only on `remoteItem` is listed under its own id and path with the facets, size and hash of `remoteItem`; before, that took `include_shared = true`.

Rows already synced under `shared:` ids stay held: never deleted by a sync. The plain delta names `DeltaPage.heldIdPrefixes = {"shared:"}` on every page, so the absence sweep keeps them. An upload to such a row is refused before any request (`SharedItemReadOnlyException`). The local `Shared` folder is no longer refreshed; it can be removed by hand. Rows of shortcuts stored under their own ids stay as they are: the listing now follows those shortcuts in every profile.

## API surface used

| Endpoint | Method in `GraphApiService` | Notes |
|---|---|---|
| `GET /me/drive/root/delta` (+ `@odata.nextLink` / `@odata.deltaLink`) | `getDelta` | Cursor-replay retry on truncated bodies; cursor is opaque, treated as long-lived. |
| `GET /me/drive/items/{id}/content` and pre-signed `@microsoft.graph.downloadUrl` | `downloadFile` | `downloadUrl` is short-lived (Microsoft: "might expire within minutes"); remembered per item id in `DownloadUrlCache`: a listing's URL is reused while fresh (45 min, LRU 20 000), delta-named siblings are read ahead 20 per `$batch`, and only a cache miss pays a `GET /items/{id}` before the GET. Azure-CDN closes mid-stream on ~5 % of 1–500 MB files; same-URL retry. |
| `GET /me/drive/items/{id}` | `getItemById` | The cache-miss path before a download; the read-ahead batches it 20 per `POST /$batch`. |
| `GET /me/drive/root:/{path}` and `GET /me/drive/root` | `getItemByPath` | Resolves a path with the same name comparison the drive applies to siblings (see "Names the drive compares as equal"), so the provider accepts the answer only when it has exactly the name asked for. |
| `GET /me/drive/root/children` and `:/{path}:/children` | `listChildren` | Paginated via `@odata.nextLink` with `$top=999`. |
| `PUT /me/drive/root:/{path}:/content` | `uploadSimple` | ≤4 MiB payloads. |
| `POST :/createUploadSession` + chunked `PUT` + `GET` (status) | `resolveUploadSession`, `uploadChunkWithRetry` | 10 MiB chunks (multiple of 320 KiB), `UploadSessionStore` persists session URL + expiry across daemon restarts; on 5xx GET session status and continue at the server-committed offset. An update opens it on the item with `replace` and `If-Match`; a new file on the empty item the engine made (next row). |
| `POST /me/drive/root/children` etc. with `file` | `createUploadItem` | The empty item of a new file above 4 MiB (#1672), with `conflictBehavior: fail` and the file times, which the drive keeps to the second. Its id is recorded before the session is opened. When the drive refuses it, the session is opened by path with `fail`, as before. |
| `DELETE /me/drive/items/{id}` | `deleteItem` | 204 and 404 both treated as success (idempotent). |
| `POST /me/drive/root/children` etc. | `createFolder` | Graph defaults to `conflictBehavior: fail`. |
| `PATCH /me/drive/items/{id}` | `moveItem` | Only sets `parentReference` when the parent actually changes; one extra `getItemByPath` to resolve the new parent's id. No cross-drive moves. |
| `GET /me/drive` | `getDrive` / `getQuota` | The drive's `owner.user.id` and `owner.user.displayName` are also the account id and the account name a profile keeps (`OneDriveIdentity.kt`; `docs/dev/specs/cli-account-name.md`). `GET /me` is not called: see "Client identity". |
| `POST /me/drive/items/{id}/createLink` | `createSharingLink` | |
| `GET /me/drive/items/{id}/permissions` | `listPermissions` | |
| `DELETE /me/drive/items/{id}/permissions/{permId}` | `deletePermission` | |
| `POST /subscriptions`, `PATCH`, `DELETE` | webhook lifecycle | |
| `GET /me/drive/root/subscriptions/socketIo` | `getSocketIoEndpoint` | The change channel (`OneDriveChangeChannel`), on unless the profile sets `remote_notifications = false`. The answered URL carries a token and is never logged. |
| `PATCH /me/drive/items/{id}` with `fileSystemInfo` | `patchFileSystemInfo` | The file times: after a simple `PUT`, which cannot carry them, and for a time set after the upload (`setModifiedTime`). |
| `POST /me/drive/items/{id}/permanentDelete` | `permanentDeleteItem` | Past the recycle bin; 404 counts as done. |
| `POST /me/drive/items/{id}/restore` | `restoreOneDriveTrashItem` | Out of the recycle bin, by id: Graph does not list the bin. |
| `GET /me/drive/items/{id}/versions`, `POST .../versions/{versionId}/restoreVersion` | `listOneDriveVersions`, `restoreOneDriveVersion` | |

## Names the drive compares as equal

OneDrive stores a name exactly (no replacement, no normalisation) but judges the uniqueness of siblings on a key that ignores some characters: N'Ko, Tifinagh, Vai, Ethiopic, Adlam, Syriac, Canadian Syllabics and emoji were measured; Cyrillic, Latin (with combining marks) and the other scripts of the golden corpus compare normally, and the full set is not documented. `g-<Tifinagh letter>.txt` and `g-<Vai letter>.txt` are the same name to it, so the second create in a folder is refused with `409 nameAlreadyExists`: "The specified item name is incompatible with a similar name on an existing item." for a file (simple PUT and upload session, whatever the conflict behaviour, so the keep-both `rename` is refused as well) and "Name already exists" for a folder (`POST /children`, no conflict behaviour). A true duplicate (the same name) answers the second shape too.

What the provider does:

- A file refused with "similar name" is created again under a server name with an ASCII discriminator, `name~ud<8 hex>.ext`, the hex being the SHA-256 of the NFC name (`OneDriveServerNames`): the same name every time, so a retry or a second run lands on the same item, and the key is unique because the discriminator is not ignorable. The create still uses `conflictBehavior=fail`; nothing is overwritten. The returned `CloudItem` has `nameOverridden = true` and the server path, and the mount front-end records the difference in the row (`SyncEntry.remotePath`).
- A refused folder create is told from a true duplicate by listing the parent: an exact-name sibling means a duplicate (the `409` stays as it was); none means a similar name, and the folder is created under the server name, or adopted when it is already there. Its children are addressed beneath it by the mount front-end.
- When the server name is refused as well, the provider raises `NameRefusedException` (reason `similar_name`, the conflicting sibling when one can be found by the ASCII part of the names). Nothing is retried; the mount blocks the entry and reports it (`daemon.status` `uploads.blocked`).
- A file create the drive refuses as a plain duplicate (`409 nameAlreadyExists`, "Name already exists") whose name folds onto a sibling of the parent's listing under another exact name is not kept as a keep-both copy (the drive would land it as `<sibling> 1.ext` and the original would go missing, cli#950): the provider raises `NameRefusedException` (reason `similar_name`, the sibling named), the mount blocks the row, nothing is renamed. The fold key (`OneDriveNameFolds`) is NFKC, full case mapping both ways, the zero-width code points U+200B..U+200D, U+2060, U+FEFF and the variation selectors U+FE00..U+FE0F, U+E0100..U+E01EF dropped; it is read from the golden-unicode-v2 smoke of 2026-11-24 and Graph's case-insensitive names, and it only chooses the sibling to name after the drive answered 409. An exact-name sibling in the listing is a true duplicate and keeps the keep-both copy. A 409 whose listing holds no exact-name sibling is a fold the key does not know: it is refused as `similar_name` as well, without a sibling when the key matches none, with a WARN that names the path hashed; the names are logged at DEBUG only (a listing that is EMPTY after the 409 is no fold either: the conflicting item is gone or not listed yet, and it is handled like a failed listing, never a permanent block; a rename of a shared-with-me item looks for its sibling in the item's own drive, below its own parent, never in the caller's; a listing that fails after the 409 answers nothing: the create fails with a retryable `ProviderException` naming the listing error, the upload ladder asks again and the later listing decides; no copy is made on an unknown answer, and after the ladder's attempts the row ends failed). A rename (`move`, `moveById`) answered 409 is classified the same way. Folders are not covered: a refused folder create lands under a server name as above, whatever the fold, unless a sibling bears exactly the name (a true duplicate, the 409 stays).
- Path lookups (`getMetadata`, `delete`, `move`, download) accept an item only when it has exactly the name asked for (NFC, case-insensitive); a lookup that resolves to a similar sibling reads as "not found", so a delete or a move never reaches the wrong item.

## Delta paths and writes by id

- **Where a delta item lives.** Graph documents `parentReference.path` as optional on a delta item and as
  percent-encoded when present; OneDrive for Business and SharePoint leave it off every item. A path that is present is
  read decoded (`DriveItem.decodedPath`: only `%XX` runs that form UTF-8 are decoded, a `+` stays a plus; a later reader
  of the path must use that form, never the raw string). A live item without a path is placed below its parent folder
  (`OneDriveProvider.placed`): the folder is found among the same page's items first, else by `GET items/{id}` up the
  chain to the item with the `root` facet, each answer remembered for the page. A folder that answers 404 leaves its
  items out of the page with a WARN (a deletion below it arrives as its own tombstone); any other failed lookup fails the
  page, because a guessed path would delete or overwrite the wrong item. A tombstone without a path gets the
  unknown-path marker `/`, which the engine resolves by remote id; it never gets `/<name>`, which would name a file at
  the drive root.
- **By-id writes address the id.** `deleteById`, `moveById` and `deletePermanentlyById` act on the id the row keeps.
  Between the gather and the call the item may have been renamed away and another item created at the old path, which
  a path lookup would delete. A 404 on the id means the item is gone and is not retried by path, on purpose. (The
  path-addressed `delete`, `move` and `deletePermanently` resolve the path first, as before.)

## Robustness

- **The bearer token goes to the Graph origin only.** `sendThrottled` refuses any URL whose scheme, host and port differ
  from `baseUrl` (a `ProviderException`, nothing is sent). Paging and delta links come out of response bodies and are
  kept as the persisted cursor, so a tampered or poisoned link cannot make the client hand its token to another host.
  The pre-signed `@microsoft.graph.downloadUrl` is fetched without the token, as before.
- **A download is timed from its declared size.** `downloadFile` sets the request timeout from the item's size
  (`UploadTimeoutPolicy.computeRequestTimeoutMs`), so a large file on a slow link is not cut by the flat 10 minute
  cap (`HttpDefaults.REQUEST_TIMEOUT_MS`).
- **Auth refresh** is per-call: `TokenManager.isNearExpiry(5 min)` is checked at each request; on 401 the token is force-refreshed once. Refresh is mutex-serialised, so a 401 storm produces exactly one refresh, and storing the new token runs in `withContext(NonCancellable)`, so sibling cancellation can't half-write it to disk.
- **The token at rest** is `token.json` in the profile folder, written atomically and readable by the current user only (`CredentialStore`). `OneDriveConfig.credentialProtector` (a `CredentialProtector`) keeps the token in a protected store instead: the file then holds an opaque reference, an existing plaintext `token.json` is rewritten protected when it is first loaded, and `OAuthService.deleteToken` (which `TokenManager.logout` calls) removes the protected copy with the file. `OneDriveConfig` itself defaults to null (no protection), but `OneDriveProviderFactory`, which the CLI and the daemon build every profile through, passes the host's native store (Windows DPAPI, the macOS Keychain, and on Linux the Secret Service where one answers; `CredentialProtectors.atRestDefaultOrNull`). On a Linux host where no Secret Service answers (no `secret-tool`, no D-Bus session, or a keyring that does not take a write on a headless host: logind lists no live graphical or local-seat session for the user and the user manager's environment has no display; see `SECURITY.md`) the token stays the owner-only plaintext file, the log says so once and `unidrive doctor` names it; the next process that finds a store moves it there. On a desktop a locked keyring is a store, also for the daemon running as a systemd user unit: a plaintext token keeps loading and its refresh stays plain (sealed over the file with `vault seal-credentials on`), but a sign-in is refused until the keyring is unlocked. With `vault seal-credentials on` the token is also sealed under the vault key, over whichever of the two it has. There is no profile key, environment variable or service-loader hook that changes this; an embedding front-end can pass its own protector to the factory.
- **Retry placement** is inline at the HTTP layer (`sendThrottled`, `downloadFileReading`, `uploadChunkWithRetry`); `SyncEngine` only sees `Done` or terminal exceptions.
- **Throttle budget** (`HttpRetryBudget`): shared across coroutines on one `GraphApiService` with `maxConcurrency = 8`, 200 ms steady spacing post-throttle, 500 ms storm spacing. Storm trigger = 4 throttles in 20 s → halve concurrency, pause `Retry-After × 1.2` (60 s at most); recovery +1 permit per 5 min of clean traffic. The budget paces request starts; no Graph call takes a permit, so the 8 does not cap the requests in flight. That is the engine's transfer limit (8 for this provider).
- **Retry-After** is honoured header-first, then JSON-body fallback (`error.retryAfterSeconds`), which is read for downloads and `$batch` answers only. Per-request cap 5 attempts / 5 min single backoff / 15 min cumulative. Download-only flake budget: 3 attempts × 2 s × 2ⁿ for mid-stream Azure-CDN drops.
- **Idempotency**: GET / PUT (simple+session) / DELETE are replay-safe. The content PUT, upload-session creation and DELETE carry `If-Match` when the engine supplies a plan-time eTag; `move` guards with the eTag of the item it fetches just before the PATCH, which narrows the race window but does not close the engine's stale-view window.
- **HTML-body guard**: download path rejects 200 + `text/html` responses (captive-portal / login-page CDN payloads).
- **Streaming**: `prepareGet().execute { bodyAsChannel() }` through fixed buffers (512 KiB at most); download memory is constant regardless of file size.

## Vendor limits and signals

**Published** = in the linked Microsoft documentation (limits are defaults that Microsoft may change). **Observed** = seen in Universal Drive runs, not documented by the vendor.

Throttling:

- Published: 429 and 503 both mean throttling and carry `Retry-After` in seconds. Throttled requests still count against the limits, so retrying early prolongs the throttle, and an app that keeps ignoring `Retry-After` can be blocked outright. While throttled, a multi-threaded client pauses all its requests, not only the failed one (`HttpRetryBudget` spaces them after one throttle and pauses them in a storm). Without the header, back off exponentially. ([Graph throttling](https://learn.microsoft.com/en-us/graph/throttling), [SharePoint Online throttling](https://learn.microsoft.com/en-us/sharepoint/dev/general-development/how-to-avoid-getting-throttled-or-blocked-in-sharepoint-online), [scan guidance](https://learn.microsoft.com/en-us/onedrive/developer/rest-api/concepts/scan-guidance))
- Published: SharePoint Online (OneDrive for Business) returns no IETF `RateLimit` headers; do not build on them.
- Published, OneDrive for Business and SharePoint: calls cost resource units. 1 for delta with a token, a single-item get and a download; 2 for list children, create, update, delete and upload; 5 for every permission call. Limits apply per app and tenant (smallest licence tier: 1,250 units per minute and 1,200,000 per day) and per user (3,000 requests per 5 minutes), and scale with the licence count. No numbers are published for personal accounts.
- Published: throttling is likelier at peak hours. Polling and rescanning collections invites it; the vendor's pattern is delta plus change notifications, with a safety-net delta sweep no more often than once a day.
- Observed: the pre-signed download CDN answers 429/503 with the wait only in the JSON body (`retryAfterSeconds`); the provider reads the header first, then the body.

Client identity:

- Published, SharePoint Online: traffic that names its app (a registered app ID plus `User-Agent: ISV|CompanyName|AppName/Version`) is prioritised over undecorated traffic. ([SharePoint Online throttling](https://learn.microsoft.com/en-us/sharepoint/dev/general-development/how-to-avoid-getting-throttled-or-blocked-in-sharepoint-online))
- Universal Drive sends `ISV|Universal-Drive|universal-drive-core/<engine version>` (`OneDriveConfig.DEFAULT_USER_AGENT`), with the version announced when the config is built. An embedding host should leave `userAgent` at its default. `DEFAULT_USER_AGENT` was a compile-time constant until #1664: code compiled against it keeps the old value until it is rebuilt, and Java code reads it through a getter now.
- Sign-in uses the personal-account authority (`OneDriveConfig.DEFAULT_AUTH_ENDPOINT`) unless the profile sets `authority_url`.
- Sign-in asks for the scopes `openid`, `offline_access` and `Files.ReadWrite` (`OneDriveConfig.requestedGraphScopes()`, the own-drive read/write form — the matrix and the wider rows are in `docs/dev/specs/onedrive-scopes.md`; a profile with `webhook = true` on another authority than the personal one also asks for `Files.Read.All`), not `User.Read`. `GET /me` wants `User.Read` and answers 403 with these scopes, so the provider reads who owns the drive from `GET /me/drive` (`owner.user.id`) instead. A drive without an owner user gives no id: nothing is recorded, and a profile that already has one cannot compare it (the sign-in is then refused as `account_unverified`, `docs/dev/specs/cli-account-name.md`).

Uploads:

- Published: a simple `PUT` takes files up to 250 MB. The switch to an upload session at 4 MiB (`OneDriveProvider.upload`) is Universal Drive's choice for resumability, not a Graph limit. The fragment size of a session is the profile key `upload_fragment_mb` (default 10; a multiple of 5, up to 50).
- Published, upload sessions ([createUploadSession](https://learn.microsoft.com/en-us/graph/api/driveitem-createuploadsession)): fragments go in order; every fragment but the last is a multiple of 320 KiB (other sizes can fail the commit after the last byte) and under 60 MiB; 5 to 10 MiB is the recommended size. Do not send `Authorization` on the `PUT` to `uploadUrl` (it can answer 401). Retry 5xx and dropped connections with exponential backoff; limit retries for other errors. 404 means the session is gone: start over. 416 means the fragment was already received: `GET` the session for the missing ranges (`nextExpectedRanges` may list several ranges and is not a fragment-size hint). A session that sees no fragment before `expirationDateTime` is discarded; each fragment extends it. A name conflict can surface only on the last fragment.

Listing and delta ([delta](https://learn.microsoft.com/en-us/graph/api/driveitem-delta)):

- Published: track items by `id`, never by path; delta omits `parentReference.path` because a folder rename does not return its descendants. The feed carries the latest state per item, not each change, and an item can appear more than once: the last occurrence wins. Deleted items carry the `deleted` facet. Delta omits some properties by service (Business: `ctag`, and `name` on deletes; personal: `ctag` and `size` on deletes).
- Published: paging through `children` is not guaranteed to return every item while writes happen; `delta` is the only complete enumeration.
- Published: 410 Gone carries a `Location` for a fresh enumeration and a `resyncChangesApplyDifferences` / `resyncChangesUploadDifferences` code that says how to reconcile.

Names ([restrictions](https://support.microsoft.com/en-us/office/restrictions-and-limitations-in-onedrive-and-sharepoint-64883a5d-228e-48f5-b3d2-eb39e07630fa)):

- Published: names cannot contain `" * : < > ? / \ |`, cannot start or end with a space, and cannot be `.lock`, `CON`, `PRN`, `AUX`, `NUL`, `COM0`-`COM9`, `LPT0`-`LPT9`, `_vti_`, `desktop.ini` or start with `~$`. Some organisations also refuse `#` and `%`. The maximum file size is 250 GB.
- `OneDriveNameRules` checks the published character, reserved-name and 400-character cloud-path restrictions before upload, folder creation and move/rename requests. Graph `400 invalidRequest` and the observed `_vti_` `403 accessDenied` responses are also mapped to `PermanentUploadFailureException` as a fallback. The mount queue and mirror engine record permanent refusals against the current content watermark; unchanged content is not retried, and `status --pending` reports the refused path and reason.

## Personal Vault (and packages)

OneDrive's Personal Vault (German "Persönlicher Tresor") is not synced: the drive exposes it in `GET /me/drive/root/children` as a facet-less,
zero-size stub, and the provider filters that stub out of every listing surface (`listChildren` and the delta walk;
`OneDriveListing.visibleItem`, `DriveItem.isPersonalVault` — a deletion tombstone short-circuits the check, so a vault deleted in the
cloud still propagates its delete). Content access is not available through Graph at all, so there is nothing to sync even without the filter.
A full delta walk did **not** carry the vault on the drive measured for gkrost/unidrive-cli#405 (one personal account, complete walk,
no decode failures): the stub appeared in `root/children` but never in delta. That exclusion is an observation on one drive, not a
documented Microsoft guarantee — which is why the `children` filter is treated as the load-bearing one and the capture instrument
reports a walk with decode skips or a page cap as INCOMPLETE rather than concluding absence. The stub's shape is the filter's signature: no folder/file/package facet, size 0, and a name from the vault locale list or any non-blank
name; an ordinary folder that merely shares a vault display name has a real folder facet and is synced normally. The skips are counted per
daemon run and surface in `daemon.status` under `provider_health.skipped` (`vault`, `package`, and `remote_item`: kept for the report's shape; OneDrive follows shortcuts whose facets are only on `remoteItem` and no longer skips them; such a shortcut is never counted as vault) (`EntrySkipReporting`; present only while a run skipped something).
A package (a OneNote notebook, the `package` facet) is left out of the listings by the same mechanism, so the engine never tries to download it.
The live capture instrument is `LiveVaultCaptureTest` (gated, read-only; run it against a test account or the account owner's own profile).

## Server-family matrix

| Tenant | Throttle docs | `retryAfterSeconds` body | CDN edge | HTML-throttle response |
|---|---|---|---|---|
| Personal (consumer) | "Lower limits" — no numbers | Yes | Azure Blob | Observed |
| Business (Office 365) | Documented: resource units per app, tenant and user (see above) | Yes | SharePoint CDN | Observed (heavier) |
| GCC / GCC High / DoD | Not publicly documented | Untested | US-government data centres | Untested |

Personal-vs-Business concurrency: the default of 8 transfers at once holds for both empirically; Business tenants with conditional-access policies may need a tighter cap.

## Known gaps

The slim `$select` delta payload has shipped ([#11](https://github.com/gkrost/universal-drive-core/issues/11)), and a download resumes from the bytes it kept through a ranged read of the download URL ([#9](https://github.com/gkrost/universal-drive-core/issues/9)); parallel segments are not built. `$batch` for reconciliation reads ([#8](https://github.com/gkrost/universal-drive-core/issues/8)) and conditional GET (`If-None-Match` + cTag) ([#10](https://github.com/gkrost/universal-drive-core/issues/10)) are not planned: delta plus the hash check stop repeated full downloads, and `$batch` carries the read-ahead of download URLs. Whether Graph checks `If-Match` again when a chunked upload session commits is still unknown: the live experiment ([#1069](https://github.com/gkrost/universal-drive-core/issues/1069), closed) saw a concurrent write invalidate the session before the last chunk, so the stale upload failed and the other write survived; chunked uploads stay declared ATOMIC (`docs/adr/capability-contract.md`). `If-Match` on PATCH, the `fileSystemInfo` round-trip, hash-based local change detection and soft-vs-hard delete semantics have shipped.

## Request-id correlation

Graph emits `request-id` on every response (preferred) plus `client-request-id` (echoed). `GraphApiService.extractRequestId` reads the former first; the value rides on `ProviderException.requestId` and shows up in `unidrive.log` as `requestId=…`.
