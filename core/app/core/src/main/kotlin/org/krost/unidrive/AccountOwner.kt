package org.krost.unidrive

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import java.io.IOException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.util.HexFormat

/**
 * Stable user id persisted in [FILE_NAME] so sign-in refuses a different account before storing credentials.
 * Kept across sign-out; removed only with sync state. Personal data: never logged (see docs/dev/specs/cli-account-name.md).
 */
object AccountOwner {
    private val log = org.slf4j.LoggerFactory.getLogger(AccountOwner::class.java)

    const val FILE_NAME = "account_id"

    /** Marker written when the provider answered with no id; suppresses retries for [NO_ID_RETRY_MS]. */
    const val NO_ID_FILE_NAME = "account_id_none"

    const val NO_ID_RETRY_MS = 7L * 24 * 60 * 60 * 1000

    enum class Verdict {
        SAME,
        ADOPT,
        UNVERIFIED,
        CHANGED,
    }

    /** The stored id, or null when none was stored or the file cannot be read. */
    fun read(profileDir: Path): String? =
        try {
            readStored(profileDir)
        } catch (_: IOException) {
            null
        }

    /** Null when none is stored (no file or blank); an unreadable file throws. */
    private fun readStored(profileDir: Path): String? =
        try {
            Files.readString(profileDir.resolve(FILE_NAME), Charsets.UTF_8).trim().takeIf { it.isNotEmpty() }
        } catch (_: NoSuchFileException) {
            null
        }

    /** [signedIn] null: the provider could not say who signed in. */
    fun verdict(
        profileDir: Path,
        signedIn: String?,
    ): Verdict {
        val stored =
            try {
                readStored(profileDir)
            } catch (_: IOException) {
                // An unreadable file says nothing about the stored user: refuse rather than adopt.
                return Verdict.UNVERIFIED
            } ?: return Verdict.ADOPT
        val user = signedIn?.trim()?.takeIf { it.isNotEmpty() } ?: return Verdict.UNVERIFIED
        // Graph ids are GUID-like and compared without case; ids of two users differ in more than case.
        return if (stored.equals(user, ignoreCase = true)) Verdict.SAME else Verdict.CHANGED
    }

    /** Throws unless a sign-in as [signedIn] may store its credentials. Call before the credentials are written; [record] after. */
    fun requireSameUser(
        profileDir: Path,
        signedIn: String?,
    ) {
        when (verdict(profileDir, signedIn)) {
            Verdict.SAME, Verdict.ADOPT -> Unit
            Verdict.CHANGED -> throw AccountChangedException()
            Verdict.UNVERIFIED -> throw AccountUnverifiedException()
        }
    }

    /** Records [signedIn] only if no id is stored; never fails sign-in. */
    fun record(
        profileDir: Path,
        signedIn: String?,
    ) {
        val id = signedIn?.trim()?.takeIf { it.isNotEmpty() } ?: return
        if (read(profileDir) != null) return
        write(profileDir, id)
    }

    internal fun write(
        profileDir: Path,
        id: String,
    ) {
        try {
            Files.createDirectories(profileDir)
            val tmp = Files.createTempFile(profileDir, "$FILE_NAME.", ".tmp")
            Files.writeString(tmp, id, Charsets.UTF_8)
            Files.move(tmp, profileDir.resolve(FILE_NAME), StandardCopyOption.REPLACE_EXISTING)
            Files.deleteIfExists(profileDir.resolve(NO_ID_FILE_NAME))
        } catch (_: IOException) {
        }
    }

    suspend fun recordIfMissing(
        profileDir: Path,
        provider: CloudProvider,
        timeoutMs: Long = RECORD_TIMEOUT_MS,
    ): Boolean {
        if (!provider.isAuthenticated) return false
        return recordIfMissing(profileDir, timeoutMs) { provider.currentAccountId() }
    }

    const val RECORD_TIMEOUT_MS = 10_000L

    fun recordInBackground(
        scope: CoroutineScope,
        profileDir: Path,
        provider: CloudProvider,
    ): Job = scope.launch { recordIfMissing(profileDir, provider) }

    /** Fetches and stores the account id if none is recorded. Logs only a short hash, never the id. */
    @Suppress("TooGenericExceptionCaught")
    suspend fun recordIfMissing(
        profileDir: Path,
        timeoutMs: Long = RECORD_TIMEOUT_MS,
        fetch: suspend () -> String?,
    ): Boolean {
        if (read(profileDir) != null) return false
        if (NoIdNote.isFresh(profileDir)) return false
        val id =
            try {
                var answered = false
                val got = withTimeoutOrNull(timeoutMs) { fetch().also { answered = true } }?.takeIf { it.isNotBlank() }
                if (got == null) {
                    if (answered) {
                        NoIdNote.mark(profileDir)
                        log.info("account id not recorded: the provider gave none; asked again in a week")
                    } else {
                        log.info("account id not recorded: the provider did not answer within {} ms; tried again at the next start", timeoutMs)
                    }
                    return false
                }
                got
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // The class only: a message may quote the provider's answer.
                log.info("account id not recorded: the identity call failed ({}); tried again at the next start", e.javaClass.simpleName)
                return false
            }
        record(profileDir, id)
        val stored = read(profileDir) ?: return false
        if (!stored.equals(id.trim(), ignoreCase = true)) return false
        log.info("account id recorded (ref {})", shortHash(stored))
        return true
    }

    private fun shortHash(id: String): String =
        HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(id.toByteArray(Charsets.UTF_8)), 0, 4)
}

/** The [NO_ID_FILE_NAME] note. */
private object NoIdNote {
    fun isFresh(profileDir: Path): Boolean =
        try {
            System.currentTimeMillis() - Files.getLastModifiedTime(profileDir.resolve(AccountOwner.NO_ID_FILE_NAME)).toMillis() < AccountOwner.NO_ID_RETRY_MS
        } catch (_: IOException) {
            false
        }

    fun mark(profileDir: Path) {
        try {
            Files.createDirectories(profileDir)
            Files.writeString(profileDir.resolve(AccountOwner.NO_ID_FILE_NAME), "1")
        } catch (_: IOException) {
        }
    }
}

/** Nothing was stored and the earlier credentials are intact. The message names no user or id. */
class AccountChangedException :
    AuthenticationException(
        "this is another account than the one this profile belongs to; nothing was stored. Add it as a new account, " +
            "or delete this profile's sync state first (logout --delete-state) to start the profile over with it",
    )

/** The provider did not say who signed in while a user is stored; nothing was stored. */
class AccountUnverifiedException :
    AuthenticationException("the provider did not say which account signed in, so it could not be compared; nothing was stored. Try again")
