package org.krost.unidrive

/**
 * Names that are stored data or a wire label, never a product name: bytes in encrypted files, key files, credential
 * stores, state.db, the cloud accounts, the IPC handshake and files on users' disks. Renaming one breaks decryption,
 * sign-in or a client, or orphans data, so they keep "unidrive". FrozenNamesKeepTheirBytesTest pins each.
 * Other repositories carry the same bytes: the Windows client (IPC labels and client names, namespace ids, the socket
 * folder, the legacy logon files), the Linux mount (IPC labels, the socket, [FUSE_FSNAME]) and the MCP bridge.
 */
object FrozenNames {
    // ── X-tra encrypted files and key files ─────────────────────────────────────────────────────────────────────

    /** Associated data prefix of every Tink streaming seal (TinkStreamingStrategy). */
    const val XTRA_TINK_AAD_PREFIX = "unidrive-xtra-tink"

    /** Associated data of every file-key wrap of the symmetric strategy (XtraSymmetricKeyStore). */
    const val XTRA_SYM_WRAP_LABEL = "unidrive-xtra aes-gcm-sym file key v1"
    const val XTRA_PQ_WRAP_LABEL = "XTRA-PQ-WRAP-V1"

    /** The first four bytes of every X-tra-encrypted file (XtraHeader). */
    const val XTRA_HEADER_MAGIC = "XTRA"
    const val XTRA_PQ_KEY_MAGIC = "XTRQ"

    /** The key-id magic in the Tink header's wrapped-key slot (TinkStreamingStrategy). */
    const val XTRA_TINK_KEY_ID_MAGIC = "TKID"

    /** The magics of the versioned [org.krost.unidrive.io.VaultEnvelope]: the vault and the three X-tra key files. */
    const val VAULT_MAGIC = "UD-VAULT"
    const val XTRA_RSA_KEY_MAGIC = "UD-XTRSA"
    const val XTRA_AGE_KEY_MAGIC = "UD-XTAGE"
    const val XTRA_TINK_KEY_MAGIC = "UD-XTTNK"

    // ── Credentials ─────────────────────────────────────────────────────────────────────────────────────────────

    /** HKDF info of the credential-seal data key (KeyedCredentialProtector). */
    const val CREDENTIAL_SEAL_HKDF_INFO = "unidrive/credential-seal/v1"

    /** The vault section that holds the credential-seal key and switch. */
    const val CREDENTIAL_SEAL_VAULT_SECTION = "unidrive:credential-seal"

    /** Prefixes of a stored credential file, one per protector. */
    const val CREDENTIAL_PREFIX_DPAPI = "unidrive-dpapi-v1:"
    const val CREDENTIAL_PREFIX_KEYED = "unidrive-keyed-v1:"
    const val CREDENTIAL_PREFIX_SECRET_SERVICE = "unidrive-secret-service-v1:"
    const val CREDENTIAL_PREFIX_KEYCHAIN = "unidrive-keychain-v1:"

    /** The value of the `application` attribute of every Secret Service entry. */
    const val SECRET_SERVICE_APPLICATION = "unidrive"

    /** The macOS Keychain service of the provider credentials. */
    const val KEYCHAIN_SERVICE = "org.krost.unidrive.provider-credentials"

    /** systemd credential names: `LoadCredentialEncrypted=` binds the name into the encrypted blob (the dist/ units). */
    const val SYSTEMD_CREDENTIAL_VAULT_PASS = "unidrive-vault-pass"
    const val SYSTEMD_CREDENTIAL_XTRA_PASS = "unidrive-xtra-pass"

    // ── IPC ─────────────────────────────────────────────────────────────────────────────────────────────────────

    /** The label of the IPC authentication proofs (IpcAuth). */
    const val IPC_AUTH_LABEL = "unidrive-ipc-v2"

    /** The label of a presence proof (PresenceProofs). */
    const val IPC_PRESENCE_LABEL = "unidrive-presence-v1"

    /** The socket folder in the Windows temp folder, and the prefix of the POSIX fallback `unidrive-ipc-<uid>`. */
    const val IPC_SOCKET_DIR_WINDOWS = "unidrive-ipc"
    const val IPC_SOCKET_DIR_POSIX_PREFIX = "unidrive-ipc-"

    /** A profile's socket is `unidrive-<disk name>.sock`; ProfileDiskName measures its length. */
    const val IPC_SOCKET_PREFIX = "unidrive-"
    const val IPC_SOCKET_SUFFIX = ".sock"

    /** The client names of the IPC hello: this CLI's, and the Windows client's (its IpcAuth.cs; no engine call site). */
    const val IPC_CLIENT_CLI = "unidrive-cli"
    const val IPC_CLIENT_WINDOWS = "unidrive-win"

    /** The correlation header sent with every provider request (RequestIdPlugin); provider support quotes it back.
     *  Frozen by owner decision, although it goes on the wire to the providers. */
    const val REQUEST_ID_HEADER = "X-Unidrive-Request-Id"

    // ── Files and folders on disk and on the cloud ──────────────────────────────────────────────────────────────

    /** S3 object metadata key of the content digest (`x-amz-meta-unidrive-sha256-v1`). */
    const val S3_SHA256_METADATA_KEY = "unidrive-sha256-v1"

    /** The rule file users keep in their folders and on the cloud. */
    const val IGNORE_FILE_NAME = ".unidrive.ignore"

    /** The operational folders in a sync root, and the prefix every operational name starts with. */
    const val TRASH_DIR_NAME = ".unidrive-trash"
    const val VERSIONS_DIR_NAME = ".unidrive-versions"
    const val OPERATIONAL_PREFIX = ".unidrive-"

    /** The suffix of every staging file (`*.unidrive-tmp`) the sweepers match. */
    const val STAGING_SUFFIX = ".unidrive-tmp"

    /** Temp folder prefixes in `java.io.tmpdir` that a later run sweeps by name (XtraStaging, StateDatabase, CloudRelocator). */
    const val XTRA_STAGING_DIR_PREFIX = "unidrive-xtra-"
    const val DRYRUN_SNAPSHOT_DIR_PREFIX = "unidrive-dryrun-"
    const val RELOCATE_TEMP_DIR_PREFIX = "unidrive-relocate-"

    /** The prefix of the probe file a local-folder root is tested for writes with (RootAccess). */
    const val WRITE_PROBE_PREFIX = ".unidrive-write-probe"

    /** Internxt's keep-overwritten archive of a replaced file, `<name>.unidrive-prev-<stamp>`, kept on users' clouds (InternxtNames). */
    const val ARCHIVE_PREV_INFIX = ".unidrive-prev-"

    /** Internxt's temporary name of a file being moved, `.unidrive-move-<id>`, the move's occupancy token (InternxtProvider). */
    const val MOVE_TEMP_PREFIX = ".unidrive-move-"

    /** The suffix a displaced entry is parked under during a rename, `<name>.unidrive-rename[.<n>]` (MergeDisplacement, RemoteGather). */
    const val RENAME_PARK_SUFFIX = ".unidrive-rename"
    const val LOCAL_PARK_PREFIX = ".unidrive-rename-"

    /** Dropbox's temporary name for a case-only rename, `.unidrive-case-<id>` (DropboxProvider). */
    const val CASE_PARK_PREFIX = ".unidrive-case-"

    /** The temporary file `verify` writes its report through (VerifyCommand). */
    const val VERIFY_REPORT_TEMP_PREFIX = ".unidrive-verify-"

    /** The file the PowerShell launcher probes the CDS archive with, beside the jar (dist/launcher/unidrive.ps1.tmpl). */
    const val CDS_PROBE_FILE = ".unidrive-cds-probe"

    /** The infix of the tracking engine's download staging file (`.<name>.unidrive-download-<uuid>`), matched by the
     *  default excludes, the ignore tree and the resumable-staging sweep. */
    const val DOWNLOAD_STAGING_INFIX = ".unidrive-download-"

    /** The suffix of a file the hydration parks beside its target while replacing it (HydrationImpl). */
    const val REPLACE_PARKING_SUFFIX = ".unidrive-replaced"

    /** The FUSE fsname the Linux mount sets (its run.rs) and StaleMountDetector matches in /proc/self/mounts. */
    const val FUSE_FSNAME = "unidrive"

    /** The folder under each per-user root that holds the config, the tokens, state.db and the logs:
     *  `~/.config/unidrive`, `~/.local/share/unidrive`, `%APPDATA%\unidrive`, `%LOCALAPPDATA%\unidrive` (logback.xml's LOG_DIR). */
    const val DATA_DIR_NAME = "unidrive"

    /** The Linux mount's binary, and the system folder it is installed into (or `~/.local/lib/<DATA_DIR_NAME>`). */
    const val MOUNT_BINARY_NAME = "unidrive-mount"
    const val SYSTEM_LIB_DIR = "/usr/lib/unidrive"

    /** The log files: the shared `unidrive.<date>.log` (logback.xml) and a long-running process's `unidrive-<profile>.log`. */
    const val LOG_FILE_BASE_NAME = "unidrive"
    const val PROFILE_LOG_PREFIX = "unidrive-"

    /** Files an earlier deploy put into the Windows Startup folder, which the cleanup matches by name (LegacyLogonEntry). */
    const val LEGACY_STARTUP_VBS = "unidrive.vbs"
    const val LEGACY_WATCH_CMD = "unidrive-watch.cmd"

    // ── state.db and cross-process values ───────────────────────────────────────────────────────────────────────

    /** Namespace ids stored as `remote_id` in state.db and read by the client. */
    const val TRASH_NAMESPACE_ID = "unidrive:trash"
    const val BACKUPS_NAMESPACE_ID = "unidrive:backups"
    const val VIEW_NAMESPACE_PREFIX = "unidrive:view:"

    /** The salt of `scope.set`'s scope version, compared across processes (ScopeSwap). */
    const val SCOPE_VERSION_SALT = "unidrive-scope-v1\n"

    /** The prefix of an Internxt one-off upload key, stored in the upload tombstone. */
    const val INTERNXT_STREAM_KEY_PREFIX = "unidrive-stream:"

    // ── Internal (no client use), pinned so a rename does not move data or break a running setup ────────────────

    /** The cache sub-folders under `$XDG_CACHE_HOME` (HydrationCacheLayout). */
    const val HYDRATION_CACHE_DIR = "unidrive/hydration"
    const val IGNORE_RULES_CACHE_DIR = "unidrive/ignore-rules"
    const val HYDRATION_WRITES_DIR = "unidrive/hydration-writes"

    /** System properties. */
    const val CLIENT_VERSION_PROPERTY = "unidrive.client.version"
    const val SECRET_SERVICE_PROPERTY = "unidrive.secret-service"

    /** The startup caches beside the jar (DaemonAutospawn, dist/install.sh). */
    const val AOT_CACHE_FILE = "unidrive.aot"
    const val CDS_ARCHIVE_FILE = "unidrive.jsa"

    /** The JFR event category (StateDatabaseHold). */
    const val JFR_CATEGORY = "unidrive"
}
