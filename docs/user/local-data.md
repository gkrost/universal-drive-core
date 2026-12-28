# Local data: what the engine keeps on disk

This page lists every local data store the Universal Drive engine writes, what each holds, and how it is protected at rest on Linux and on Windows, by default and with credential sealing on. It describes the code on the default branch; [`SECURITY.md`](../../SECURITY.md) is the security summary and the root [`README.md`](../../README.md) the command reference.

**Nothing in these stores is sent anywhere except to your own cloud provider.** The engine has no telemetry, no update check and no analytics endpoint. The only hosts it talks to are the ones of the provider you configure (Microsoft Graph and the Microsoft sign-in for OneDrive, the Dropbox API hosts, the Internxt hosts, the S3 endpoint of the profile) and, during a sign-in, the browser's own redirect back to a loopback address on your computer. The file named `history.db` below is local only: it is the transfer history that `history.list` shows, never uploaded.

## Terms

- **Config folder:** `~/.config/unidrive` on Linux. On Windows `%APPDATA%\unidrive`, unless `~/.config/unidrive` already holds a `config.toml`, or `UNIDRIVE_CONFIG_DIR` or `--config-dir` names another folder.
- **Profile folder:** `<config folder>/<profile>`. One per profile.
- **Owner-only:** on Linux a folder `0700` and a file `0600`. On Windows a protected ACL (nothing inherited) that grants full control to the current user, SYSTEM and Administrators only. The engine applies it to the config folder, `config.toml`, the profile folder and its credential files at every `daemon run` and `sync` start, and refuses to start when it cannot.
- **Platform protection:** Windows DPAPI for the current user and the macOS login Keychain, applied to a credential's value. On Linux the Secret Service through `secret-tool`: always for Internxt (a missing one is a failure), and for the other providers' secrets where one answers; where none answers (a headless daemon) those stay owner-only plain text, which the log, `unidrive doctor` and the answers of `profile add` and the sign-ins say.
- **Sealing:** `unidrive vault seal-credentials on` additionally seals the credential files and the provider secret fields of `config.toml` with AES-256-GCM under a key kept in the vault, on top of the platform protection (on Linux without a Secret Service, over the owner-only file or the plain field). `profile add` (when it writes a secret) and `auth login` / `auth complete` open the vault first and write the sealed form at once. A sealed file cannot be read while the vault is locked and is lost with the vault; the recovery is a new sign-in.

Not encrypted at rest by anything on this page, with sealing or without: the state databases, the transfer history, the journals, the caches and the logs. They are protected by owner-only access to their folders and by the disk encryption of your computer (BitLocker, LUKS), which the engine does not provide.

## Configuration and credentials

| Store | Where | What it holds | Linux | Windows | With sealing on |
|---|---|---|---|---|---|
| `config.toml` | config folder | Profiles, sync roots, options. The provider secret fields: S3 `access_key_id` / `secret_access_key`, `password`, `client_id`, `client_secret`. | Owner-only. The secret fields are Secret Service references where one answers, else plain text; one protected on another computer is refused. | Owner-only. The secret fields are DPAPI references; one protected on another computer is refused. | The secret fields are sealed over the Secret Service or the plain field (Linux) or over DPAPI (Windows). `vault encrypt` moves them into `vault.enc` altogether. |
| `credentials.json` | profile folder, Internxt | The Internxt sign-in: the session token (JWT), the account's encryption mnemonic, the account e-mail and the Internxt root folder and bucket ids. | The values are held in the Secret Service; the file holds a reference. A missing or locked Secret Service is a failure, never a plaintext file. | The values are protected with DPAPI. | Sealed over the platform protection. |
| `token.json` | profile folder, OneDrive and Dropbox | The OAuth access and refresh token. | Held in the Secret Service where one answers; the file holds a reference. Where none answers: plain JSON, owner-only, written atomically, not encrypted. | Protected with DPAPI. | Sealed over the Secret Service or the owner-only file (Linux) or DPAPI (Windows). |
| `device-flow.json`, `pending_dropbox_flow.json` | profile folder | A sign-in that has begun (OneDrive device-code state; the Dropbox PKCE verifier). A sign-out removes them. | Like `token.json`. | Like `token.json`. | Sealed like `token.json`. |
| `account_name` | profile folder | The name (e-mail) of the signed-in account, so `profile list` shows it without a network call. Personal data; never logged. | Owner-only. Not encrypted. | Owner-only. Not encrypted. | Not sealed. |
| `account_id`, `account_id_unproven`, `account_id_none` | profile folder | The provider's stable id of the account the sync state belongs to, so a sign-in as another user is refused; a marker that the id was not yet proven by a sign-in; a marker that the provider answered without an id (asked again after seven days). | Owner-only. Not encrypted. | Owner-only. Not encrypted. | Not sealed. |

A sign-out (`logout`) deletes the credential files of the profile (not `account_name`, which goes with the state) and, for Dropbox, revokes the token first.

## Vault and key files

| Store | Where | What it holds | Protection |
|---|---|---|---|
| `vault.enc` | config folder | Provider secrets moved out of `config.toml`, the credential seal key, optionally the X-tra passphrase and an Internxt password for the daemon's own re-sign-in. | Encrypted with AES-256-GCM under a key derived from the vault passphrase (PBKDF2-HMAC-SHA256, 600,000 iterations), written atomically, owner-only. The same on Linux and Windows. No command reads a stored Internxt password back. |
| `vault.enc.lock`, `vault.enc.xtra`, `vault.enc.sealing` | config folder | An empty lock file, an empty marker that says the vault holds the X-tra passphrase, and an empty marker that says credential sealing is on, so a start with the vault locked knows it without opening the vault. No secret. | Owner-only. |
| `xtra-sym.key`, `xtra.key`, `xtra-age.key`, `xtra-tink.key` | config folder, only for a profile with `xtra_encryption = true` | The key material that encrypts file content before upload, wrapped under the X-tra passphrase. Which file exists depends on `xtra_algorithm`. | Encrypted under the X-tra passphrase (not stored on disk unless you keep it in the vault), created owner-only. The same on Linux and Windows. Losing it, or the passphrase, loses the encrypted content. |
| `log-path.key` | config folder | The random key that turns a cloud path in a WARN, ERROR or INFO log line into a hash ([logging](../logging.md)). No credential. | Owner-only, also tightened when an older file is wider. |
| `keyring.hello` | config folder | Written and read by an unlock helper (`[general] unlock_helper`); the engine only names its path. | Whatever the helper makes of it. Not written by the engine. |

## State, history and journals

None of these holds file content or credentials. They hold paths and metadata, which can themselves be personal.

| Store | Where | What it holds | Protection |
|---|---|---|---|
| `state.db` (and its SQLite side files) | profile folder | One row per tracked item: path, remote id, hash, size, modification time, sync status, pending-upload and error state; pin rules; the profile's sync settings. | Owner-only profile folder and files. Not encrypted, with sealing or without. |
| `scan-staging.db` | profile folder | Paths and metadata of remote items staged during a scan. | Like `state.db`. |
| `enumeration-spill.db` | profile folder | Paths and metadata of the remote listing while a mount enumerates it; allow disk space for that listing next to `state.db`. Removed when the pass ends; the next pass replaces a file left by a crash. | Like `state.db`. |
| `history.db` | profile folder | The transfer history: per transfer the path, direction, size, result, error class and message, hashes, attempts, times; and per-minute request counts and timings by provider and endpoint class. Local only. Older versions named it `telemetry.db`; the engine renames it to `history.db` (with its side files) at the next daemon start, and keeps `history.db` if both exist. | Like `state.db`. |
| `conflicts.jsonl`, `failures.jsonl`, `skipped-ops.jsonl` | profile folder | Journals of conflicts, failed operations and skipped operations: paths and reasons. | Owner-only profile folder. Not encrypted. |
| `upload_sessions.json`, `upload_reservations.json` | profile folder | Resumable-upload state: a session id or URL and an offset (OneDrive, Dropbox), and the ids of empty items an upload reserved. The OneDrive session URL is pre-authenticated and used without an Authorization header, so while a session is live it is a temporary credential for that one upload, not the account's OAuth token (which stays in `token.json`). Leave live session files out of diagnostic material you send to anyone. | Owner-only profile folder. Not encrypted. |
| `upload-tombstones/` | profile folder, Internxt | Per interrupted upload: a JSON record (key derivation index, hashes, progress) and the encrypted content (`.enc`) staged for it, so a restart resumes without encrypting again. | Owner-only profile folder, files `0600` on POSIX. The staged content is the Internxt ciphertext; the record names the local path. |
| `s3-uploads/` | profile folder, S3 | Per unfinished multipart upload: the key, the upload id, the local path, its size, mtime and digest. | Owner-only files. Not encrypted. |
| `xtra-encryption-on` | profile folder | A one-line marker that the profile ran with X-tra encryption, so a start refuses when `config.toml` no longer turns it on. | Owner-only profile folder. |
| `.lock`, `.lock.pid` | profile folder | The process lock and the holder's process id. | Owner-only profile folder. |
| `daemon.run` | profile folder | The record of the last daemon run: its process id, its start time, the time it was last seen alive (rewritten about once a minute while it runs), whether it stopped in order, and, when it did not, the error class or that the shutdown timed out. The next start reports a run that did not stop in order in one line. | Owner-only profile folder. Not encrypted. |
| `localfs-root-seen` | profile folder, local-directory provider | An empty marker that the root was seen. | Owner-only profile folder. |
| `localfs-staging/` | profile folder, local-directory provider | One small file per upload in progress: the local path of its staging file, so that the next start removes what a killed engine left behind. Empty when nothing uploads. | Owner-only profile folder. Not encrypted. |
| `ipc.token`, `ipc.read.token` | profile folder | The random tokens a client presents to the profile's daemon (full and read-only). | Owner-only files; the daemon refuses to start when it cannot create and verify them. The same on Linux and Windows. |
| `deletes.sweep` | profile folder | Only while a release of the client's delete hold is under way: the approved list of deletes (paths and flags, counts only, no file contents) its deletes may run against. | Owner-only file, written only once sealed; where a vault exists it is sealed under the vault key like the credential files. Gone when the sweep is cancelled or its quiet window passes. |
| `conversion-journal.json`, `conversion-journal.log.jsonl`, `conversion-*/manifest.json` | profile folder | Only after a `migrate convert`: the record of the files it moved. | Owner-only profile folder. |
| `tracking.db` | profile folder | Only for the frozen tracking engine (`ts`): its entries. | Like `state.db`. |

## Caches, backups and logs

| Store | Where | What it holds | Protection |
|---|---|---|---|
| Hydration cache | `~/.cache/unidrive/hydration/<profile>` (`$XDG_CACHE_HOME` when set; on Windows under the user's home folder, `%USERPROFILE%\.cache`), mount profiles | The content of files you opened or pinned, as you see it: decrypted when X-tra is on. | The profile folder inside it is created owner-only when the daemon starts. The content is not encrypted by the engine. |
| Ignore-rule cache | `~/.cache/unidrive/ignore-rules/<profile>` | Rule files (such as `.gitignore`) a mount downloaded only to read them; [ignore rules](ignore.md). | As the hydration cache. |
| Conflict backups | `~/.local/share/unidrive/<profile>/conflict-backups` (Windows: `%LOCALAPPDATA%\unidrive\<profile>\conflict-backups`) | The losing copy of a conflicting file: file content. | Not separately restricted by the engine: the folder has the permissions of its parent. Keep your home folder private, or move the data folder. |
| Logs | `~/.local/share/unidrive` (Windows: `%LOCALAPPDATA%\unidrive`): `unidrive-<profile>.log` for a daemon or sync, `unidrive.<date>.log` for other commands, `requests.<date>.log` at debug level only; `daemon-spawn.log` in the profile folder, with the previous start's console output kept as `daemon-spawn.log.previous` | Events with file paths (WARN, ERROR and INFO lines name cloud paths by a keyed hash where the site has been converted). A provider URL's query string, which can carry a pre-authenticated token, is dropped from every line. Rolled and capped (50 MB in all for the shared and profile logs, 20 MB for the request log). | The log folder is made owner-only when the daemon or sync starts. Not encrypted. |
| Diagnostics | `~/.local/share/unidrive/diagnostics` (Windows: `%LOCALAPPDATA%\unidrive\diagnostics`, or `UNIDRIVE_DIAG_DIR`) | Three kinds of file, created at different times. A garbage-collection log, `gc-<profile>.log` (five rolled files of 10 MB each, timestamps and GC events, no file content), is written on every daemon run, `daemon run`, `sync --watch` or `autostart`, crash or not; a one-shot command writes none. A JVM crash log, `hs_err_pid<pid>.log`, appears only when the JVM itself crashes. A heap dump, `heap-<profile>.hprof` (one fixed file per profile, never overwritten), appears only when you set `UNIDRIVE_HEAP_DUMP=1` and the process runs out of memory, and can hold anything the process had in memory, keys and tokens included. | A dump is written only into a folder private to you (otherwise none). Dumps older than seven days are deleted at the next start. Do not send one to anyone. |
| IPC socket | `/run/user/<uid>` on Linux (else `<temp>/unidrive-ipc-<uid>`); `<temp>\unidrive-ipc` on Windows; or the folder `UNIDRIVE_IPC_DIR` names ([env-vars](../env-vars.md#unidrive_ipc_dir)) | A local socket, no data at rest. | An owner-only folder, checked at every start. |

## Removing what the engine keeps

`unidrive profile remove` deletes the profile's config section, its profile folder (state, history, journals, tokens) and its caches, but never your sync root or mount root; it keeps the caches when they hold edits that never reached the cloud. `unidrive logout` deletes the credentials. `unidrive vault forget` drops the vault entry of a profile that is gone. Files outside the engine's folders (the sync root, a backup you made, an exported X-tra key) are yours to remove.
