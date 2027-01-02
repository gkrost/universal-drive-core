# Security Policy

## Reporting a vulnerability

Please report security vulnerabilities privately through GitHub's
**[Report a vulnerability](https://github.com/gkrost/universal-drive-core/security/advisories/new)**
form (the **Security** tab → *Report a vulnerability*). Private vulnerability
reporting is enabled on this repository, so the report and any discussion stay
confidential until a fix is published.

If you cannot use that form, write to **oss@unidrive.krost.org** (open-source topics
only). Do not put secrets in the mail; ask for a way to share details if you need one.

Do **not** open a public issue for a suspected vulnerability, and do not include
credentials, tokens, or other secrets in a report — describe how to reproduce
the problem instead.

## Scope

The Universal Drive engine is a cloud-sync engine that authenticates to third-party providers
(Internxt, OneDrive, Dropbox, S3-compatible storage) on the user's behalf and
stores their data locally and in the cloud. Reports that are especially in scope:

- Disclosure or mishandling of provider credentials, OAuth tokens, or refresh
  tokens.
- Data-integrity or data-loss defects in the sync/hydration engine.
- Weaknesses in local-cache handling, the IPC surface between the daemon and
  its clients, or the encryption path for end-to-end-encrypted providers.

## How credentials and content are handled today

What the code on the default branch does, so that a report can say what it changes. Open hardening work carries the
[`security`](https://github.com/gkrost/universal-drive-core/issues?q=is%3Aopen+label%3Asecurity) label.

- **Tokens and keys at rest.** Internxt credentials go to the host's native store (Linux Secret Service through
  `secret-tool`, Windows DPAPI for the current user, macOS login Keychain); an unavailable or locked store is a failure,
  never a plaintext file (on Linux with `vault seal-credentials on`, the owner-only file sealed under the vault key takes
  the store's place). OneDrive's and Dropbox's tokens (Dropbox also its pending sign-in) are protected the same way
  on Windows (DPAPI) and macOS (Keychain) by default, and a `token.json` written earlier is protected the first time it
  is read; a front-end that embeds the engine can pass its own `CredentialProtector`. On Linux they go to the Secret
  Service where one answers (a plaintext `token.json` is moved there the next time it is read).
  Where none answers (no `secret-tool`, no D-Bus session, or a keyring that does not take a write on a headless host),
  the token stays in `token.json` in the profile folder: written atomically, owner-only (`0600` in a `0700` folder on
  POSIX, never changed through a symbolic link), not encrypted; the engine names it once per file in a warning,
  `unidrive doctor` reports it, and a sign-in or `profile add` says so in its answer. A host is headless only when
  logind lists no live graphical or local-seat session for the user (a compositor started from a tty keeps `Type=tty`
  at a local seat) and the user manager's environment (`systemctl --user show-environment`) has no `DISPLAY` or
  `WAYLAND_DISPLAY`; the process's own environment does not decide it, since a daemon running as a systemd user unit,
  an SSH login or tmux has no `DISPLAY` on a desktop too, and a host that cannot be asked counts as a desktop. A
  `DISPLAY` in the process does count, so `ssh -X` into a headless host is treated as a desktop and refuses sign-ins
  under a locked keyring (`unset DISPLAY` first). On a desktop a locked keyring, or a dismissed unlock prompt, is a
  store and not its absence: it is asked once per process (again once a store entry has been read back), a plaintext
  `token.json` still loads and its refresh stays plain and owner-only with that warning (with `vault seal-credentials
  on`, sealed over the owner-only file instead: at the next refresh, not at a read, so `vault seal-credentials on`
  reports the profile as not migrated, `rewrite_failed`, until then), but a sign-in, a new credential, a file sealed
  over a store entry and a `config.toml` field are refused until the keyring is unlocked. A store that answered and
  then refuses a write fails the write; a file kept in the store is never replaced by a plain copy, and a sign-out
  removes its store entry or fails. An answer that there is no store holds for five minutes, then the host is asked again; asking stores and
  clears a throwaway entry of its own.
  A token or field kept in the Secret Service needs the user's session bus and an unlocked keyring to be read: a daemon
  started without them waits for a token (as for Internxt), and refuses a `config.toml` field with a retryable error
  naming the field. The provider secret fields of
  `config.toml` (S3 `access_key_id` / `secret_access_key`, `password`, `client_id`, `client_secret`) are protected field
  by field the same way: DPAPI on Windows, the Keychain on macOS, the Secret Service on Linux where one answers, and plain
  where none does; no S3 key is read from the environment. `profile add --secret-stdin` writes the protected form at
  once, and a plaintext field is protected by the next daemon or sync start. A field protected on another computer is
  refused, never sent as a credential. Provider notes:
  [`core/providers/onedrive`](core/providers/onedrive/README.md), [`core/providers/internxt`](core/providers/internxt/README.md).
- **The vault and the seal.** `vault.enc` is a passphrase-encrypted file for secrets a headless daemon needs. With
  `vault seal-credentials on`, the files above (the Internxt mnemonic, the OneDrive and Dropbox tokens and pending
  sign-ins) and the `config.toml` secret fields are sealed with AES-GCM under a key kept in the vault, inside the
  platform protection (on a Linux host without a Secret Service over the owner-only file or the plain field). A sign-in
  or `profile add` opens the vault first and writes the sealed form at once; one that cannot open it (no passphrase
  source, or a running daemon whose vault is locked) writes the platform form, says so, and the next unlocked process
  seals it. Turning sealing off rewrites a sealed file into the platform form; under a locked keyring it stays sealed
  until the keyring is unlocked. A sealed file cannot be read while the
  vault is locked, and is lost with the vault: the recovery is a new sign-in (README, `vault`). The vault can also keep
  the X-tra passphrase and, opt-in, an Internxt password for the daemon's own re-sign-in; no command reads the password
  back. The passphrase reaches the engine on standard input or through the unlock helper
  ([spec](docs/dev/specs/unlock-helper-protocol.md)), never as an argument, and child processes the engine starts do not
  inherit `UNIDRIVE_VAULT_PASS` or `UNIDRIVE_XTRA_PASS`, except a daemon of its own that a command starts, which needs them. On Windows, enrolling Windows Hello in the Windows client
  turns sealing on, and turning Hello off turns it off; an install without Hello keeps DPAPI. Which processes can read a
  credential under each setting, and what Hello proves and does not: [design note](docs/dev/specs/windows-credential-sealing-design.md).
- **Unattended vault unlock.** A daemon that starts without a person gets the vault passphrase from one of these, safest first. Where more than one is set, the engine takes the first in its own order (environment variable, systemd credential, unlock helper, console), so an environment variable set by mistake overrides the credential: leave it unset.

  1. **A systemd credential** (`LoadCredentialEncrypted=unidrive-vault-pass`, which the shipped units use). The passphrase sits encrypted in `~/.config/credstore.encrypted/`, bound to this machine by systemd's host key or TPM. systemd decrypts it into the unit's own memory-backed credential folder when the service starts. It is never in an environment, so it is not in `/proc/<pid>/environ`, not in a command line and not inherited by child processes. It can be read by the service's own user (through that folder) and by root; processes of other users cannot read it.
  2. **The unlock helper** (`[general] unlock_helper`, [protocol](docs/dev/specs/unlock-helper-protocol.md)). The engine starts the helper at its fixed absolute path and reads the passphrase from its standard output; nothing is stored in the engine's own files or environment. On POSIX the engine refuses a helper that group or others can write. Which other processes can obtain the passphrase is up to the helper (a helper that asks for the user's presence, such as Windows Hello, releases it only to a person); a helper that answers any caller releases it to any process of the same user that can run it.
  3. **The environment variable `UNIDRIVE_VAULT_PASS`** (the weakest, still supported). The passphrase sits in the process environment, so any process of the same user, and root, can read it from `/proc/<pid>/environ`, and wherever the launcher keeps it (a unit's `Environment=` line is readable with `systemctl show`). The engine passes it on to no process it starts except a daemon of its own that a command starts (`mount`, `refresh`, `get`), which needs it. Use it only where nothing above is available.

  A person can also unlock a started daemon later (`vault.unlock` over IPC) or type the passphrase at a console; neither is unattended.
- **Local data.** Every store the engine writes, with what it holds and how it is protected on Linux and Windows, is in [`docs/user/local-data.md`](docs/user/local-data.md).
- **Client-side encryption (X-tra).** A profile with `xtra_encryption = true` encrypts file content before upload
  (`aes-gcm-sym`, the default for new keys, `aes-gcm`, `age-v1`, `tink-aes-gcm` or `aes-gcm-pq`); names, sizes and the folder tree
  stay visible to the provider. The symmetric algorithms (`aes-gcm-sym`, `tink-aes-gcm`) and the hybrid post-quantum
  algorithm (`aes-gcm-pq`, X-Wing `ML-KEM-768` + `X25519`) are quantum-resistant: `aes-gcm` wraps each file key with
  RSA-2048 and `age-v1` with X25519, which a large quantum computer can break. Because `aes-gcm-pq` wraps file keys to a
  public key, it does not authenticate the writer (like `aes-gcm` and `age-v1`): anyone holding the public keys can write a
  file that decrypts cleanly. A file of
  another algorithm is refused before any key is asked for, and a decrypt is staged, so a corrupt or truncated download
  does not replace the previous file. A profile that ran encrypted refuses to start when config.toml no longer turns
  encryption on (a hand edit, a restored older config); only `profile set <p> xtra_encryption false` turns it off.
- **Where the bearer token goes.** OneDrive requests that carry the token are refused unless the URL has the scheme,
  host and port of the Graph endpoint, so a paging or delta link taken from a response body cannot send the token to
  another host. The pre-signed download URL is fetched without the token.
- **Integrity of Internxt downloads.** The content is AES-CTR with no authentication tag; the hash the network recorded
  for the stored shard is the only check, and a mismatch refuses the content. A recorded hash in an unknown shape (blank,
  another length, not hex) cannot be checked, and the download is refused before the shard is requested. The profile key
  `allow_unverified_shard_hash = true` opts a profile out, with one warning per object and run. A shard URL that is not
  `https` is refused. A plaintext hash recorded at upload and compared at download is not built yet.
- **The daemon's IPC.** Every daemon requires an authenticated handshake over two owner-only token files in the profile's
  config folder; the daemon refuses to start when it cannot create and verify them
  ([spec](docs/dev/specs/ipc-authentication.md)). The engine's own client and the Windows client fail closed without a
  token file. The Linux co-daemon speaks only protocol 2 (unidrive-mount-linux#133). The MCP bridge still carries a temporary
  protocol-1 fallback: a client that finds no token
  file talks without the handshake, with a logged warning (every daemon of this engine requires the handshake, so
  this only helps against an older engine). The engine side of removing it is done
  ([#33](https://github.com/gkrost/universal-drive-core/issues/33), closed); the bridge drops its fallback in a release of its
  own. With `[general] require_presence` set to `destructive` or
  `admin`, the daemon also asks for a presence proof before guarded verbs: a signature by the user's platform
  credential (Windows Hello) over a single-use nonce bound to the verb and its parameters, valid for 60 s. The first
  enrollment of the signing key needs the vault passphrase, and a key rotation a proof under the current key. The
  default is `off`.
- **Build and repository.** The release build verifies every dependency checksum strictly; normal builds verify
  leniently. `main` requires a pull request and the `check`, `windows-security` and `product-name` status checks. The state of the
  repository's GitHub settings is in [`docs/dev/ops/security-posture.md`](docs/dev/ops/security-posture.md).

## Verifying a release

The steps to check a signed release (import the key, verify both signatures, check the checksum) are on the
[install page](https://unidrive.krost.org/install/). The release signing key (`releases@unidrive.krost.org`) has this
fingerprint:

```
C114 9DEF CF77 CF57 EB78 B3FB 749F EDA7 6CB3 6B2F
```

The install page shows the same fingerprint. Both copies live in this repository and a test keeps them equal, so they
guard against a typo, not against a changed repository or site; confirm the fingerprint through a channel that is
independent of both. Only builds that verify against this key are Universal Drive releases: do not sign in to
cloud accounts with a build you cannot verify.

## Supported versions

The Universal Drive engine has published preview releases only (0.0.x; the latest is
on the [releases page](https://github.com/gkrost/universal-drive-core/releases)). Security fixes are applied to the
default branch and ship with the next release; there are no separately maintained release branches to
backport to. Once a stable release is out, this section will record which versions are supported.

## What to expect

After a report is received, we aim to acknowledge it, confirm the issue, and
work on a fix in coordination with the reporter. Credit is offered to reporters
who wish to be named once a fix is published.
