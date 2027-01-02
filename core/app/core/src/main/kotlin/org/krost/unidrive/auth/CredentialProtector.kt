package org.krost.unidrive.auth

/** Protects serialized credentials before they are persisted by [CredentialStore]. */
public interface CredentialProtector {
    public fun protect(id: String, plaintext: String): String

    /** [CredentialData.protected] is false for legacy plaintext. */
    public fun decode(id: String, stored: String): CredentialData

    public fun delete(id: String)

    public fun discard(id: String, reference: String) = Unit
}

public data class CredentialData(
    val plaintext: String,
    val protected: Boolean,
)

/** A protection backend failure must never be treated as a missing credential. */
public open class CredentialProtectionException(message: String, cause: Throwable? = null) :
    IllegalStateException(message, cause)

/** The backend could not be asked (service not running, keyring locked, timeout) and may answer later, unlike a completed lookup that found nothing. */
public open class CredentialBackendUnavailableException(message: String, cause: Throwable? = null) :
    CredentialProtectionException(message, cause)

/** Upgrade refused because the keyring is locked; existing file is left untouched and still readable. */
public class CredentialUpgradeRefusedException(message: String, cause: Throwable? = null) :
    CredentialBackendUnavailableException(message, cause)

/** Sealed under the vault key and this process holds no key; neither missing nor corrupt. */
public class CredentialLockedException(message: String) : CredentialProtectionException(message)

/** Pass-through protector for owner-only files; [KeyedCredentialProtector] seals over it where no platform store exists. */
public object OwnerOnlyFileProtector : CredentialProtector {
    override fun protect(id: String, plaintext: String): String = plaintext

    override fun decode(id: String, stored: String): CredentialData = CredentialData(stored, true)

    override fun delete(id: String) = Unit
}
