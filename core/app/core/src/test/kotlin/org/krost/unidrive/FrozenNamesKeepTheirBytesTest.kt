package org.krost.unidrive

import java.lang.reflect.Modifier
import java.util.HexFormat
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * #1480: every [FrozenNames] constant keeps its exact bytes through the product rename (#1461). Each name is pinned twice:
 * as a readable literal, and as the hex of its UTF-8 bytes, which a sed or IDE rename of "unidrive" over the whole tree
 * (this file included) cannot rewrite. One test per name, so a failure names the identifier. If this test is removed or
 * loosened, a rename silently breaks decryption, sign-in, the IPC handshake or the data on users' disks and accounts.
 */
class FrozenNamesKeepTheirBytesTest {
    private fun pinned(
        literal: String,
        utf8Hex: String,
        actual: String,
    ) {
        assertEquals(literal, actual)
        assertEquals(utf8Hex, HexFormat.of().formatHex(actual.toByteArray(Charsets.UTF_8)))
    }

    @Test
    fun `every frozen name has its own pin`() {
        val declared =
            FrozenNames::class.java.declaredFields
                .filter { Modifier.isStatic(it.modifiers) && it.type == String::class.java }
                .map { it.name }
                .toSortedSet()
        val pinned =
            javaClass.declaredMethods
                .map { it.name }
                .filter { it.endsWith(" keeps its bytes") }
                .map { it.removeSuffix(" keeps its bytes") }
                .toSortedSet()
        assertEquals(declared, pinned)
    }

    @Test
    fun `a profile's socket name is unidrive-profile-sock`() =
        assertEquals("unidrive-work.sock", FrozenNames.IPC_SOCKET_PREFIX + "work" + FrozenNames.IPC_SOCKET_SUFFIX)

    @Test
    fun `XTRA_TINK_AAD_PREFIX keeps its bytes`() = pinned("unidrive-xtra-tink", "756e6964726976652d787472612d74696e6b", FrozenNames.XTRA_TINK_AAD_PREFIX)

    @Test
    fun `XTRA_SYM_WRAP_LABEL keeps its bytes`() = pinned("unidrive-xtra aes-gcm-sym file key v1", "756e6964726976652d78747261206165732d67636d2d73796d2066696c65206b6579207631", FrozenNames.XTRA_SYM_WRAP_LABEL)

    @Test
    fun `XTRA_PQ_WRAP_LABEL keeps its bytes`() = pinned("XTRA-PQ-WRAP-V1", "585452412d50512d575241502d5631", FrozenNames.XTRA_PQ_WRAP_LABEL)

    @Test
    fun `XTRA_HEADER_MAGIC keeps its bytes`() = pinned("XTRA", "58545241", FrozenNames.XTRA_HEADER_MAGIC)

    @Test
    fun `XTRA_PQ_KEY_MAGIC keeps its bytes`() = pinned("XTRQ", "58545251", FrozenNames.XTRA_PQ_KEY_MAGIC)

    @Test
    fun `XTRA_TINK_KEY_ID_MAGIC keeps its bytes`() = pinned("TKID", "544b4944", FrozenNames.XTRA_TINK_KEY_ID_MAGIC)

    @Test
    fun `VAULT_MAGIC keeps its bytes`() = pinned("UD-VAULT", "55442d5641554c54", FrozenNames.VAULT_MAGIC)

    @Test
    fun `XTRA_RSA_KEY_MAGIC keeps its bytes`() = pinned("UD-XTRSA", "55442d5854525341", FrozenNames.XTRA_RSA_KEY_MAGIC)

    @Test
    fun `XTRA_AGE_KEY_MAGIC keeps its bytes`() = pinned("UD-XTAGE", "55442d5854414745", FrozenNames.XTRA_AGE_KEY_MAGIC)

    @Test
    fun `XTRA_TINK_KEY_MAGIC keeps its bytes`() = pinned("UD-XTTNK", "55442d5854544e4b", FrozenNames.XTRA_TINK_KEY_MAGIC)

    @Test
    fun `CREDENTIAL_SEAL_HKDF_INFO keeps its bytes`() = pinned("unidrive/credential-seal/v1", "756e6964726976652f63726564656e7469616c2d7365616c2f7631", FrozenNames.CREDENTIAL_SEAL_HKDF_INFO)

    @Test
    fun `CREDENTIAL_SEAL_VAULT_SECTION keeps its bytes`() = pinned("unidrive:credential-seal", "756e6964726976653a63726564656e7469616c2d7365616c", FrozenNames.CREDENTIAL_SEAL_VAULT_SECTION)

    @Test
    fun `CREDENTIAL_PREFIX_DPAPI keeps its bytes`() = pinned("unidrive-dpapi-v1:", "756e6964726976652d64706170692d76313a", FrozenNames.CREDENTIAL_PREFIX_DPAPI)

    @Test
    fun `CREDENTIAL_PREFIX_KEYED keeps its bytes`() = pinned("unidrive-keyed-v1:", "756e6964726976652d6b657965642d76313a", FrozenNames.CREDENTIAL_PREFIX_KEYED)

    @Test
    fun `CREDENTIAL_PREFIX_SECRET_SERVICE keeps its bytes`() = pinned("unidrive-secret-service-v1:", "756e6964726976652d7365637265742d736572766963652d76313a", FrozenNames.CREDENTIAL_PREFIX_SECRET_SERVICE)

    @Test
    fun `CREDENTIAL_PREFIX_KEYCHAIN keeps its bytes`() = pinned("unidrive-keychain-v1:", "756e6964726976652d6b6579636861696e2d76313a", FrozenNames.CREDENTIAL_PREFIX_KEYCHAIN)

    @Test
    fun `SECRET_SERVICE_APPLICATION keeps its bytes`() = pinned("unidrive", "756e696472697665", FrozenNames.SECRET_SERVICE_APPLICATION)

    @Test
    fun `KEYCHAIN_SERVICE keeps its bytes`() = pinned("org.krost.unidrive.provider-credentials", "6f72672e6b726f73742e756e6964726976652e70726f76696465722d63726564656e7469616c73", FrozenNames.KEYCHAIN_SERVICE)

    @Test
    fun `SYSTEMD_CREDENTIAL_VAULT_PASS keeps its bytes`() = pinned("unidrive-vault-pass", "756e6964726976652d7661756c742d70617373", FrozenNames.SYSTEMD_CREDENTIAL_VAULT_PASS)

    @Test
    fun `SYSTEMD_CREDENTIAL_XTRA_PASS keeps its bytes`() = pinned("unidrive-xtra-pass", "756e6964726976652d787472612d70617373", FrozenNames.SYSTEMD_CREDENTIAL_XTRA_PASS)

    @Test
    fun `IPC_AUTH_LABEL keeps its bytes`() = pinned("unidrive-ipc-v2", "756e6964726976652d6970632d7632", FrozenNames.IPC_AUTH_LABEL)

    @Test
    fun `IPC_PRESENCE_LABEL keeps its bytes`() = pinned("unidrive-presence-v1", "756e6964726976652d70726573656e63652d7631", FrozenNames.IPC_PRESENCE_LABEL)

    @Test
    fun `IPC_SOCKET_DIR_WINDOWS keeps its bytes`() = pinned("unidrive-ipc", "756e6964726976652d697063", FrozenNames.IPC_SOCKET_DIR_WINDOWS)

    @Test
    fun `IPC_SOCKET_DIR_POSIX_PREFIX keeps its bytes`() = pinned("unidrive-ipc-", "756e6964726976652d6970632d", FrozenNames.IPC_SOCKET_DIR_POSIX_PREFIX)

    @Test
    fun `IPC_SOCKET_PREFIX keeps its bytes`() = pinned("unidrive-", "756e6964726976652d", FrozenNames.IPC_SOCKET_PREFIX)

    @Test
    fun `IPC_SOCKET_SUFFIX keeps its bytes`() = pinned(".sock", "2e736f636b", FrozenNames.IPC_SOCKET_SUFFIX)

    @Test
    fun `IPC_CLIENT_CLI keeps its bytes`() = pinned("unidrive-cli", "756e6964726976652d636c69", FrozenNames.IPC_CLIENT_CLI)

    @Test
    fun `IPC_CLIENT_WINDOWS keeps its bytes`() = pinned("unidrive-win", "756e6964726976652d77696e", FrozenNames.IPC_CLIENT_WINDOWS)

    @Test
    fun `S3_SHA256_METADATA_KEY keeps its bytes`() = pinned("unidrive-sha256-v1", "756e6964726976652d7368613235362d7631", FrozenNames.S3_SHA256_METADATA_KEY)

    @Test
    fun `IGNORE_FILE_NAME keeps its bytes`() = pinned(".unidrive.ignore", "2e756e6964726976652e69676e6f7265", FrozenNames.IGNORE_FILE_NAME)

    @Test
    fun `TRASH_DIR_NAME keeps its bytes`() = pinned(".unidrive-trash", "2e756e6964726976652d7472617368", FrozenNames.TRASH_DIR_NAME)

    @Test
    fun `VERSIONS_DIR_NAME keeps its bytes`() = pinned(".unidrive-versions", "2e756e6964726976652d76657273696f6e73", FrozenNames.VERSIONS_DIR_NAME)

    @Test
    fun `OPERATIONAL_PREFIX keeps its bytes`() = pinned(".unidrive-", "2e756e6964726976652d", FrozenNames.OPERATIONAL_PREFIX)

    @Test
    fun `STAGING_SUFFIX keeps its bytes`() = pinned(".unidrive-tmp", "2e756e6964726976652d746d70", FrozenNames.STAGING_SUFFIX)

    @Test
    fun `FUSE_FSNAME keeps its bytes`() = pinned("unidrive", "756e696472697665", FrozenNames.FUSE_FSNAME)

    @Test
    fun `LOG_FILE_BASE_NAME keeps its bytes`() = pinned("unidrive", "756e696472697665", FrozenNames.LOG_FILE_BASE_NAME)

    @Test
    fun `PROFILE_LOG_PREFIX keeps its bytes`() = pinned("unidrive-", "756e6964726976652d", FrozenNames.PROFILE_LOG_PREFIX)

    @Test
    fun `LEGACY_STARTUP_VBS keeps its bytes`() = pinned("unidrive.vbs", "756e6964726976652e766273", FrozenNames.LEGACY_STARTUP_VBS)

    @Test
    fun `LEGACY_WATCH_CMD keeps its bytes`() = pinned("unidrive-watch.cmd", "756e6964726976652d77617463682e636d64", FrozenNames.LEGACY_WATCH_CMD)

    @Test
    fun `TRASH_NAMESPACE_ID keeps its bytes`() = pinned("unidrive:trash", "756e6964726976653a7472617368", FrozenNames.TRASH_NAMESPACE_ID)

    @Test
    fun `BACKUPS_NAMESPACE_ID keeps its bytes`() = pinned("unidrive:backups", "756e6964726976653a6261636b757073", FrozenNames.BACKUPS_NAMESPACE_ID)

    @Test
    fun `VIEW_NAMESPACE_PREFIX keeps its bytes`() = pinned("unidrive:view:", "756e6964726976653a766965773a", FrozenNames.VIEW_NAMESPACE_PREFIX)

    @Test
    fun `SCOPE_VERSION_SALT keeps its bytes`() = pinned("unidrive-scope-v1\n", "756e6964726976652d73636f70652d76310a", FrozenNames.SCOPE_VERSION_SALT)

    @Test
    fun `INTERNXT_STREAM_KEY_PREFIX keeps its bytes`() = pinned("unidrive-stream:", "756e6964726976652d73747265616d3a", FrozenNames.INTERNXT_STREAM_KEY_PREFIX)

    @Test
    fun `HYDRATION_CACHE_DIR keeps its bytes`() = pinned("unidrive/hydration", "756e6964726976652f687964726174696f6e", FrozenNames.HYDRATION_CACHE_DIR)

    @Test
    fun `IGNORE_RULES_CACHE_DIR keeps its bytes`() = pinned("unidrive/ignore-rules", "756e6964726976652f69676e6f72652d72756c6573", FrozenNames.IGNORE_RULES_CACHE_DIR)

    @Test
    fun `HYDRATION_WRITES_DIR keeps its bytes`() = pinned("unidrive/hydration-writes", "756e6964726976652f687964726174696f6e2d777269746573", FrozenNames.HYDRATION_WRITES_DIR)

    @Test
    fun `CLIENT_VERSION_PROPERTY keeps its bytes`() = pinned("unidrive.client.version", "756e6964726976652e636c69656e742e76657273696f6e", FrozenNames.CLIENT_VERSION_PROPERTY)

    @Test
    fun `SECRET_SERVICE_PROPERTY keeps its bytes`() = pinned("unidrive.secret-service", "756e6964726976652e7365637265742d73657276696365", FrozenNames.SECRET_SERVICE_PROPERTY)

    @Test
    fun `AOT_CACHE_FILE keeps its bytes`() = pinned("unidrive.aot", "756e6964726976652e616f74", FrozenNames.AOT_CACHE_FILE)

    @Test
    fun `CDS_ARCHIVE_FILE keeps its bytes`() = pinned("unidrive.jsa", "756e6964726976652e6a7361", FrozenNames.CDS_ARCHIVE_FILE)

    @Test
    fun `JFR_CATEGORY keeps its bytes`() = pinned("unidrive", "756e696472697665", FrozenNames.JFR_CATEGORY)

    @Test
    fun `DOWNLOAD_STAGING_INFIX keeps its bytes`() = pinned(".unidrive-download-", "2e756e6964726976652d646f776e6c6f61642d", FrozenNames.DOWNLOAD_STAGING_INFIX)

    @Test
    fun `REPLACE_PARKING_SUFFIX keeps its bytes`() = pinned(".unidrive-replaced", "2e756e6964726976652d7265706c61636564", FrozenNames.REPLACE_PARKING_SUFFIX)

    @Test
    fun `REQUEST_ID_HEADER keeps its bytes`() = pinned("X-Unidrive-Request-Id", "582d556e6964726976652d526571756573742d4964", FrozenNames.REQUEST_ID_HEADER)

    @Test
    fun `DATA_DIR_NAME keeps its bytes`() = pinned("unidrive", "756e696472697665", FrozenNames.DATA_DIR_NAME)

    @Test
    fun `MOUNT_BINARY_NAME keeps its bytes`() = pinned("unidrive-mount", "756e6964726976652d6d6f756e74", FrozenNames.MOUNT_BINARY_NAME)

    @Test
    fun `SYSTEM_LIB_DIR keeps its bytes`() = pinned("/usr/lib/unidrive", "2f7573722f6c69622f756e696472697665", FrozenNames.SYSTEM_LIB_DIR)

    @Test
    fun `XTRA_STAGING_DIR_PREFIX keeps its bytes`() = pinned("unidrive-xtra-", "756e6964726976652d787472612d", FrozenNames.XTRA_STAGING_DIR_PREFIX)

    @Test
    fun `DRYRUN_SNAPSHOT_DIR_PREFIX keeps its bytes`() = pinned("unidrive-dryrun-", "756e6964726976652d64727972756e2d", FrozenNames.DRYRUN_SNAPSHOT_DIR_PREFIX)

    @Test
    fun `RELOCATE_TEMP_DIR_PREFIX keeps its bytes`() = pinned("unidrive-relocate-", "756e6964726976652d72656c6f636174652d", FrozenNames.RELOCATE_TEMP_DIR_PREFIX)

    @Test
    fun `WRITE_PROBE_PREFIX keeps its bytes`() = pinned(".unidrive-write-probe", "2e756e6964726976652d77726974652d70726f6265", FrozenNames.WRITE_PROBE_PREFIX)

    @Test
    fun `ARCHIVE_PREV_INFIX keeps its bytes`() = pinned(".unidrive-prev-", "2e756e6964726976652d707265762d", FrozenNames.ARCHIVE_PREV_INFIX)

    @Test
    fun `MOVE_TEMP_PREFIX keeps its bytes`() = pinned(".unidrive-move-", "2e756e6964726976652d6d6f76652d", FrozenNames.MOVE_TEMP_PREFIX)

    @Test
    fun `RENAME_PARK_SUFFIX keeps its bytes`() = pinned(".unidrive-rename", "2e756e6964726976652d72656e616d65", FrozenNames.RENAME_PARK_SUFFIX)

    @Test
    fun `LOCAL_PARK_PREFIX keeps its bytes`() = pinned(".unidrive-rename-", "2e756e6964726976652d72656e616d652d", FrozenNames.LOCAL_PARK_PREFIX)

    @Test
    fun `CASE_PARK_PREFIX keeps its bytes`() = pinned(".unidrive-case-", "2e756e6964726976652d636173652d", FrozenNames.CASE_PARK_PREFIX)

    @Test
    fun `VERIFY_REPORT_TEMP_PREFIX keeps its bytes`() = pinned(".unidrive-verify-", "2e756e6964726976652d7665726966792d", FrozenNames.VERIFY_REPORT_TEMP_PREFIX)

    @Test
    fun `CDS_PROBE_FILE keeps its bytes`() = pinned(".unidrive-cds-probe", "2e756e6964726976652d6364732d70726f6265", FrozenNames.CDS_PROBE_FILE)
}
