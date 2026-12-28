# Dropbox provider

Talks to the Dropbox HTTP API v2 directly over Ktor (no SDK) through `DropboxApi`. That class handles the bearer token, a forced refresh with one retry on 401, Dropbox's own wait on 429 and 503 (`Retry-After`, or `retry_after` in the body) on the shared `HttpRetryBudget`, and the `Dropbox-API-Arg` header, with every character above 0x7E escaped as `\uXXXX`. Behaviour notes taken from Cyberduck's `dropbox/` module are behaviour only. Cyberduck is GPL-3.0, and no code was taken from it.

## Profile

```toml
[providers.dropbox]
type = "dropbox"
sync_root = "~/Dropbox"
client_id = "<app key>"
```

Universal Drive does not ship a Dropbox app yet, so a profile names one:
- **App settings:** in the Dropbox App Console, create an app with scoped access (full Dropbox).
- **Permissions:** `files.metadata.read/write`, `files.content.read/write`, `sharing.read/write` and `account_info.read`.
- **Redirect URI:** `http://127.0.0.1:8080/callback` (the loopback IP, RFC 8252 section 7.3). An app registered earlier with `http://localhost:8080/callback` keeps working for one release with the profile key `oauth_redirect_host = "localhost"`.
- **App key:** goes in `client_id` (the OAuth client id is what Dropbox calls the app key), or in `UNIDRIVE_DROPBOX_CLIENT_ID`. The app is a public client, so there is no secret.
- **Port:** `UNIDRIVE_DROPBOX_OAUTH_PORT` moves the callback to another port, which must be registered as well.

## Sign-in

`unidrive -p <profile> auth` opens the browser for the authorization-code grant:
- **The grant:** PKCE with `token_access_type=offline`. The browser comes back to the loopback callback.
- **The token:** `token.json` in the profile folder keeps a short-lived access token and the refresh token. A refresh answer carries no new refresh token, so the old one is kept.
- **Without the callback:** `unidrive -p <profile> auth begin` answers a URL and a handle; Dropbox shows a code there, which `auth complete --handle <handle> --code-stdin` takes within ten minutes.
- **Device code:** Dropbox has none.

### Token at rest

`token.json` and the pending sign-in `pending_dropbox_flow.json` (it holds the PKCE verifier of a sign-in that has begun) are protected per platform, the same as in `SECURITY.md` and the root README:

- **Linux:** the Secret Service where one answers: the file holds an opaque reference, and a plain `token.json` written earlier is moved there the next time it is read. Where none answers (a headless daemon, no `secret-tool`, no D-Bus session) the file stays in the profile folder as plain JSON: written atomically, owner-only (`0600` in a `0700` folder), not encrypted; the log says so once and `unidrive doctor` names it.
- **Windows:** the token is protected with DPAPI for the current Windows user. A `token.json` written earlier is protected the first time it is read.
- **With sealing on** (`unidrive vault seal-credentials on`): the files are also sealed with AES-GCM under a key kept in the vault, over the platform protection above (on Linux without a Secret Service over the owner-only file). `auth complete` opens the vault first, so the new token is sealed at once (the pending sign-in of `auth begin` is sealed at the next unlocked read). A sealed file cannot be read while the vault is locked, and is lost with the vault: sign in again with `unidrive auth begin` / `auth complete`.

`logout` revokes the token at Dropbox and deletes both files. The token is sent only to Dropbox. The full list of what the engine keeps on disk is in [`docs/user/local-data.md`](../../../docs/user/local-data.md).

## API surface used

| Endpoint | Used by | Notes |
|---|---|---|
| `users/get_current_account` | first call, `currentAccountId` | Its `account_id` is also the account id recorded, with one call, for a profile signed in before ids were kept (`docs/dev/specs/cli-account-name.md`). When `root_namespace_id` is not `home_namespace_id` (a team space), every later call sends `Dropbox-API-Path-Root` with the root, so team folders are visible next to the member folder. |
| `files/list_folder` (+ `/continue`) | `delta`, `listChildren` | Recursive for `delta`. `include_deleted` is true for `delta`, because a cursor keeps its arguments and one made without deletions never reports one, and false for `listChildren`. `include_non_downloadable_files` is false. Pages of a listing that began without a cursor leave out deleted entries, which are history, not changes. A `reset` answer is `DeltaCursorExpiredException`. |
| `files/list_folder/get_latest_cursor` | `deltaFromLatest` | The fast bootstrap. |
| `files/list_folder/longpoll` (notify host, no token) | `onRemoteChangeHint` | Polls the cursor of the last finished walk. After a hint it waits for the next walk's cursor (60 s at most) and honours `backoff`. |
| `files/get_metadata` | `getMetadata`, `verifyItemExists`, the write guard | |
| `files/download` | `download`, `downloadById` | `id:` addressing. The bytes go to a staging sibling, moved over the target only when complete. `path/not_found` is `PermanentDownloadFailureException`. |
| `files/upload`; `upload_session/start`, `append_v2`, `finish` | `upload` | One call up to 128 MiB, above that 16 MiB appends. `client_modified` is the local mtime in whole seconds. |
| `files/delete_v2` | `delete`, `deleteById` | `path_lookup/not_found` counts as done. |
| `files/permanently_delete` | `deletePermanently`, `deletePermanentlyById` | `path_lookup/not_found` counts as done. A plan without it answers an error, and the delete fails. |
| `files/create_folder_v2` | `createFolder` | `path/conflict/folder` answers the existing folder. |
| `files/move_v2` | `move`, `moveById` | A rename that changes only the case goes through a temporary name. |
| `users/get_space_usage` | `quota` | |
| `auth/token/revoke` | `revokeToken` (a sign-out) | No arguments; disables the access token the call carries and the refresh token behind it. The stored grant is read first, an expired access token is refreshed once. Only a 2xx answer is `REVOKED`; the local files go either way. |
| `sharing/create_shared_link_with_settings`, `list_shared_links`, `revoke_shared_link` | shares | Expiry and password need a paid plan. The share id is the link URL. |

Every call sends `User-Agent: universal-drive-core/<engine version>` (`DropboxConfig.DEFAULT_USER_AGENT`), with the version announced when the config is built. An embedding host should leave `userAgent` at its default. `DEFAULT_USER_AGENT` was a compile-time constant until #1664: code compiled against it keeps the old value until it is rebuilt, and Java code reads it through a getter now.

## Conditional writes

The engine's write token for a file is the content hash it last saw (`remote_hash`). A guarded upload or delete:
- reads the file's metadata;
- refuses with `RemoteConflictException` when the hash moved on or the file is gone (a guarded delete of a gone file is done);
- otherwise writes against that metadata's `rev`: `update` mode with `strict_conflict` for an upload, `parent_rev` for a delete. A change that lands in between is refused by Dropbox itself, and that refusal is a conflict too.

## Hash

`HashAlgorithm.DropboxContentHash`: SHA-256 over the SHA-256s of 4 MiB blocks, as lowercase hex. `HashVerifier.computeDropboxContentHash` was written from Dropbox's published definition.

## Names and case

Dropbox compares paths without case:
- **Keys and display:** `path_lower` is the key. An item's display path is its parent's display path plus its own `name`, because `path_display` is only right in its last component.
- **Deleted entries** always carry an empty id: a Dropbox delete means the path is empty, and the engine pairs it with the row by path, so a restarted daemon and a long-running one read it alike. The one exception is a single delta walk (a `list_folder` call and the continues that chain its pages): a path created and then deleted in that walk gets the id of the entry seen earlier in it, so the engine reads one item that came and went. A probe or a write never feeds that map.
- **Names Dropbox never syncs** are refused before any request with `PermanentUploadFailureException`: Office lock and temp files (`~$*`, `.~*`, `~*.tmp`), `desktop.ini`, `thumbs.db` and `.DS_Store`.

## Not yet

- **Live tests in a routine run:** `DropboxLiveIntegrationTest` runs only by hand, against a test app and account (`UNIDRIVE_INTEGRATION_TESTS=true` and `UNIDRIVE_TEST_ACCESS_TOKEN`); it is not in the nightly tier, and the two questions in its header are still open.
