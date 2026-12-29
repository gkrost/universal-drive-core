package org.krost.unidrive.auth

import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.OwnerOnly
import org.krost.unidrive.io.withLocalIoRetryBlocking
import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path

/**
 * Credential-file load, save and delete with an atomic write, so a crash never leaves a corrupted file. No I/O at
 * construction. [validate] rejects a parseable but bad value (an empty access token).
 */
public class CredentialStore<T>(
    private val dir: Path,
    private val fileName: String,
    private val serializer: KSerializer<T>,
    private val validate: (T) -> Boolean = { true },
    private val protector: CredentialProtector? = null,
) {
    private val log = org.slf4j.LoggerFactory.getLogger(CredentialStore::class.java)
    private val json = Json { ignoreUnknownKeys = true }

    private val file: Path get() = dir.resolve(fileName)
    private val superseded = SupersededReferences(dir, fileName)

    // Test seam for a file that vanishes between exists() and the read.
    internal var readFile: (Path) -> String = { Files.readString(it) }

    /**
     * Returns `null` only for a missing file, corrupt content (logged, so the caller re-authenticates) or a failed
     * [validate]. Everything else throws rather than reading as "signed out": a [CredentialProtectionException] and any
     * I/O failure on an existing file (a lock outlasting the retry, a permission error).
     */
    public fun load(): T? = load(migrate = true)

    /** `migrate = false` decodes and validates **without writing**, for a read-only diagnostic. */
    public fun load(migrate: Boolean): T? {
        if (!Files.exists(file)) return null
        if (migrate && protector != null && superseded.pending().isNotEmpty()) settleSuperseded(protector, null)

        return try {
            // A file locked by antivirus or backup is not "not signed in" (that caused needless re-sign-ins): retry, then throw.
            val raw = withLocalIoRetryBlocking { readFile(file) }
            requireSealReadable(raw)
            val decoded = protector?.let { decodeWithAnyId(it, raw) }
            // Protect even malformed legacy content before parsing. The decoded text, not the raw file: a re-seal rewrites a value
            // protected by another layer.
            if (migrate && decoded != null) upgradeOrKeep(file, raw, decoded.protected, log) { saveSerialized(keepPlain = false) { decoded.plaintext } }
            val parsed = json.decodeFromString(serializer, decoded?.plaintext ?: raw)
            if (!validate(parsed)) {
                // A local infrastructure path, in clear on purpose (#1161 owner decision); cloud paths are hashed.
                log.warn(
                    "Credential file at {} failed the validate() guard — discarding so caller refreshes",
                    file,
                )
                return null
            }
            parsed
        } catch (e: CredentialProtectionException) {
            throw e
        } catch (e: kotlinx.serialization.SerializationException) {
            // A decode error's message quotes the JSON, here the secret; name the shape instead.
            // A local infrastructure path, in clear on purpose (#1161 owner decision); cloud paths are hashed.
            log.warn(
                "Credential file at {} is not readable ({}); discarding so the caller refreshes",
                file,
                describeDecodeError(e),
            )
            null
        } catch (e: NoSuchFileException) {
            // A local infrastructure path, in clear on purpose (#1161 owner decision); cloud paths are hashed.
            log.warn("Credential file at {} vanished while it was read; treating as signed out", file, e)
            null
        } catch (e: Exception) {
            // An I/O failure's message names the path in clear; the WARN uses LogPath and the kind.
            val named = LogPath.of(file)
            log.warn("Failed to load credentials from {}: {}", named, e.javaClass.simpleName)
            log.debug("Credential file {} is {}: {}", named, file, e.message)
            throw e
        }
    }

    /**
     * Atomic ([OwnerOnlyAtomicWrite]); where `ATOMIC_MOVE` is rejected (some Windows shares) `REPLACE_EXISTING` narrows
     * but does not close the race. Directory and file are made owner-only ([OwnerOnly]); throws [java.io.IOException] when
     * that fails, checking the directory before writing.
     */
    public fun save(value: T) {
        saveSerialized { json.encodeToString(serializer, value) }
    }

    /**
     * [save] for a sign-in, which brings new credentials, so it may replace a file sealed under a key this process lacks.
     * [save] stays strict, so a refresh in a locked process never downgrades a sealed file.
     */
    public fun saveReplacingSealed(value: T) {
        // A new credential is never kept plain where the store refuses it.
        saveSerialized(replaceSealed = true, keepPlain = false) { json.encodeToString(serializer, value) }
    }

    // [keepPlain]: a refresh may keep the form the store refused to replace (plain, or the vault seal over the owner-only
    // file where sealing is on). A sign-in or a re-protecting read may not: that leaves the file untouched.
    private fun saveSerialized(
        replaceSealed: Boolean = false,
        keepPlain: Boolean = true,
        serialize: () -> String,
    ) {
        Files.createDirectories(dir)
        OwnerOnly.requireDirectory(dir)
        val previousReference = if (Files.exists(file)) Files.readString(file) else null
        val keepable =
            previousReference?.takeIf { previous ->
                // Never a store reference: a seal over the owner-only file must not replace one.
                val platform = previous.removePrefix(KeyedCredentialProtector.PREFIX)
                keepPlain &&
                    CredentialProtectors.REFERENCE_PREFIXES.none { platform.startsWith(it) } &&
                    (AtRestProtection.of(previous) == AtRestProtection.SEALED || runCatching { json.decodeFromString(serializer, previous) }.isSuccess)
            }
        val id = canonicalId()
        val backend = protector
        var onDisk: String? = null
        var committed = false
        try {
            // Bytes are asked for only once the owner-only temp file exists and are synced before the move, so a power loss never
            // leaves an empty credential file.
            OwnerOnlyAtomicWrite.replace(file, {
                val serialized = serialize()
                val written =
                    protector?.let { p ->
                        keepFormIfRefused(file, keepable, serialized, log, { (p as? KeyedCredentialProtector)?.sealOverFile(id, serialized) }) {
                            if (replaceSealed && p is KeyedCredentialProtector) p.protectReplacingSealed(id, serialized) else p.protect(id, serialized)
                        }
                    } ?: serialized
                onDisk = written
                written.toByteArray(Charsets.UTF_8)
            })
            committed = true
            OwnerOnly.requireFile(file)
            if (backend != null) settleSuperseded(backend, previousReference)
        } finally {
            if (!committed && backend != null) {
                val reference = onDisk
                if (reference != null) runCatching { backend.discard(id, reference) }
            }
        }
    }

    // The prior version is discarded under each spelling it may be bound to (absent counts as settled, a failure not); an
    // unsettled reference stays pending for later writes and starts, never the live one.
    private fun settleSuperseded(
        backend: CredentialProtector,
        previousReference: String?,
    ) {
        val live = runCatching { Files.readString(file) }.getOrNull()
        superseded.settle(previousReference, live) { reference ->
            val attempts = candidateIds().map { id -> runCatching { backend.discard(id, reference) } }
            // A local infrastructure path, in clear on purpose (#1161 owner decision); cloud paths are hashed.
            attempts.all { it.isSuccess }.also { if (!it) log.warn("Could not remove a superseded protected credential version for {}", file) }
        }
    }

    /** The superseded platform entries of this file whose removal has not succeeded yet. */
    public fun supersededPending(): Int = superseded.pending().size

    /**
     * Rewrites under the protection now asked for, without parsing. True when rewritten, false when absent or already
     * protected; a failure throws and keeps the old file.
     */
    public fun migrate(): Boolean {
        val backend = protector ?: return false
        if (!Files.exists(file)) return false
        val raw = withLocalIoRetryBlocking { readFile(file) }
        requireSealReadable(raw)
        val decoded = decodeWithAnyId(backend, raw)
        if (decoded.protected) return false
        saveSerialized(keepPlain = false) { decoded.plaintext }
        return true
    }

    /** Deletes the credential file if it exists. */
    public fun delete() {
        protector?.let { p -> candidateIds().forEach { p.delete(it) } }
        superseded.clear()
        Files.deleteIfExists(file)
    }

    // A vault-sealed file is never "legacy plaintext" to a reader without the seal layer.
    private fun requireSealReadable(raw: String) {
        if (raw.startsWith(KeyedCredentialProtector.PREFIX) && protector !is KeyedCredentialProtector) {
            throw CredentialProtectionException("$file is sealed under the vault key; this reader has no credential seal")
        }
    }

    private fun literalId(): String = file.toAbsolutePath().normalize().toString()

    /**
     * The protector binds data to the file's real path, so another case, an 8.3 name, a junction or symlink is one
     * identity (`normalize()` keeps the spelling). A missing file takes its folder's real path, else the literal path.
     */
    private fun canonicalId(): String =
        runCatching { file.toRealPath().toString() }
            .recoverCatching { dir.toRealPath().resolve(fileName).toString() }
            .getOrElse { literalId() }

    /** The literal id is what files written before the canonical one are bound to. */
    private fun candidateIds(): List<String> = listOf(canonicalId(), literalId()).distinct()

    private fun decodeWithAnyId(
        backend: CredentialProtector,
        raw: String,
    ): CredentialData {
        var first: CredentialProtectionException? = null
        for (id in candidateIds()) {
            try {
                return backend.decode(id, raw)
            } catch (e: CredentialProtectionException) {
                first = first ?: e
            }
        }
        throw first ?: CredentialProtectionException("no credential identity for $file")
    }
}

// After a read, a file still plain although a protector is set is made owner-only and named once per process in a
// WARN: where no store exists, and where the store refused it ([CredentialUpgradeRefusedException]: nothing written,
// so a sealed file stays sealed). Any other rewrite failure throws (Internxt's strict Secret Service, the vault-locked
// policy, a file that cannot be made owner-only).
private fun upgradeOrKeep(
    file: Path,
    raw: String,
    protectedAlready: Boolean,
    log: org.slf4j.Logger,
    upgrade: () -> Unit,
) {
    if (!protectedAlready) {
        try {
            upgrade()
            return
        } catch (_: CredentialUpgradeRefusedException) {
        }
    }
    if (AtRestProtection.of(raw) != AtRestProtection.PLAINTEXT) return
    // Not through a link: the target's permissions are not ours to change.
    if (Files.isSymbolicLink(file)) throw java.io.IOException("Credential file ${LogPath.of(file)} is a symbolic link; not restricting its target")
    OwnerOnly.requireFile(file)
    warnPlainOnce(file, log)
}

// A refused protection keeps the form on disk, never a downgrade: the vault seal over the owner-only file
// ([sealOverFile]) where sealing is on, else plain over plain. [keepable] null (a new credential) is refused.
private fun keepFormIfRefused(
    file: Path,
    keepable: String?,
    serialized: String,
    log: org.slf4j.Logger,
    sealOverFile: () -> String?,
    protect: () -> String,
): String =
    try {
        protect()
    } catch (e: CredentialUpgradeRefusedException) {
        val kept = keepable?.let(AtRestProtection::of)
        val sealed = if (kept == AtRestProtection.PLAINTEXT || kept == AtRestProtection.SEALED) sealOverFile() else null
        when {
            sealed != null -> sealed
            kept == AtRestProtection.PLAINTEXT -> serialized.also { warnPlainOnce(file, log) }
            else -> throw e
        }
    }

private val warnedPlain: MutableSet<String> = java.util.concurrent.ConcurrentHashMap.newKeySet()

// Fixed text: a protector's message may name a path in clear.
private fun warnPlainOnce(
    file: Path,
    log: org.slf4j.Logger,
) {
    if (!warnedPlain.add(file.toAbsolutePath().normalize().toString())) return
    val named = LogPath.of(file)
    log.warn("Credential file {} is kept unencrypted (owner-only): no Secret Service takes it now", named)
    log.debug("Credential file {} is {}", named, file)
}
