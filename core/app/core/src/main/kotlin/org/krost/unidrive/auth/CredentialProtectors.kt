package org.krost.unidrive.auth

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.Os
import java.util.Locale

/** Selects a native at-rest credential backend; unsupported systems fail closed. */
object CredentialProtectors {
    /** The on-disk reference prefix of every native protector; a stored value starting with one is a reference, never plaintext. */
    val REFERENCE_PREFIXES: List<String> =
        listOf(
            WindowsDpapiCredentialProtector.PREFIX,
            MacKeychainCredentialProtector.STORED_PREFIX,
            LinuxSecretServiceCredentialProtector.STORED_PREFIX,
        )

    /** Protector for the Internxt mnemonic; uses [LinuxSealFallbackCredentialProtector] on Linux. */
    fun internxtPlatform(osName: String = System.getProperty("os.name")): CredentialProtector =
        if (Os.of(osName).isLinux) {
            LinuxSealFallbackCredentialProtector()
        } else {
            forCurrentPlatform()
        }

    fun forCurrentPlatform(): CredentialProtector =
        forPlatform(
            System.getProperty("os.name"),
            System.getProperty("java.vm.name").orEmpty(),
            System.getProperty("java.vendor").orEmpty(),
        )

    /**
     * Platform default for OAuth tokens and config.toml secrets (DPAPI, Keychain, or [LinuxAtRestCredentialProtector]).
     * Null means owner-only plaintext (Android, unknown hosts, or [SECRET_SERVICE_PROPERTY]=`off`).
     */
    fun atRestDefaultOrNull(): CredentialProtector? =
        atRestDefaultOrNull(
            System.getProperty("os.name"),
            System.getProperty("java.vm.name").orEmpty(),
            System.getProperty("java.vendor").orEmpty(),
        )

    internal fun atRestDefaultOrNull(
        osName: String,
        vmName: String = "",
        vendor: String = "",
        secretService: Boolean = secretServiceEnabled(),
    ): CredentialProtector? {
        val kind = Os.of(osName)
        val android = vmName.equals("Dalvik", ignoreCase = true) || vendor.contains("Android", ignoreCase = true)
        return when {
            android -> null // the app passes its Keystore-backed protector itself
            kind.isWindows || kind.isMac || osName.lowercase(Locale.ROOT).contains("darwin") -> forPlatform(osName, vmName, vendor)
            kind.isLinux && secretService -> LinuxAtRestCredentialProtector.system
            else -> null
        }
    }

    /** System property that switches the Linux at-rest default's Secret Service off (`off`). */
    const val SECRET_SERVICE_PROPERTY = FrozenNames.SECRET_SERVICE_PROPERTY

    private fun secretServiceEnabled(): Boolean = !System.getProperty(SECRET_SERVICE_PROPERTY).equals("off", ignoreCase = true)

    /**
     * The protector of the OAuth token files and pending sign-ins (OneDrive, Dropbox): the vault-key seal
     * ([KeyedCredentialProtector]) over [atRestDefaultOrNull], or over the owner-only file where that is null.
     * Without a seal key in the process (or with sealing off) it writes what the platform default writes.
     */
    fun sealableAtRestDefault(): CredentialProtector =
        sealableAtRestDefault(
            System.getProperty("os.name"),
            System.getProperty("java.vm.name").orEmpty(),
            System.getProperty("java.vendor").orEmpty(),
        )

    internal fun sealableAtRestDefault(
        osName: String,
        vmName: String = "",
        vendor: String = "",
        secretService: Boolean = secretServiceEnabled(),
    ): CredentialProtector = KeyedCredentialProtector(atRestDefaultOrNull(osName, vmName, vendor, secretService) ?: OwnerOnlyFileProtector)

    internal fun forPlatform(
        osName: String,
        vmName: String = "",
        vendor: String = "",
    ): CredentialProtector {
        val kind = Os.of(osName)
        // Android reports os.name "Linux" but has no secret-tool; its app passes a Keystore-backed protector itself.
        val android = vmName.equals("Dalvik", ignoreCase = true) || vendor.contains("Android", ignoreCase = true)
        return when {
            android -> throw CredentialProtectionException(
                "Credential protection has no default on Android; pass a CredentialProtector (e.g. Keystore-backed) in the provider config",
            )
            kind.isLinux -> LinuxSecretServiceCredentialProtector()
            kind.isWindows -> WindowsDpapiCredentialProtector()
            kind.isMac || osName.lowercase(Locale.ROOT).contains("darwin") -> MacKeychainCredentialProtector()
            else -> throw CredentialProtectionException("Credential protection is unsupported on this platform")
        }
    }
}
