package org.krost.unidrive.io

import kotlinx.serialization.KSerializer
import kotlinx.serialization.builtins.MapSerializer
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.decodeFromJsonElement
import kotlinx.serialization.json.jsonObject
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path

/**
 * The resumable upload sessions of one provider, keyed by remote path, in one JSON file of the profile folder
 * (OneDrive session URLs, Dropbox session ids and offsets). Providers keep their own entry shape and expiry rules.
 *
 * - Writes go through a synced temp file and an atomic move, so a crash cannot tear the file.
 * - An unparseable file is moved aside (bytes kept for the post-mortem) and the store starts empty with one WARN;
 *   silently overwriting it would wipe every resumable session of the profile.
 * - Nothing is written at construction.
 *
 * The store holds a session id or URL and an offset, no token. The daemon makes the profile folder owner-only at start.
 */
class ResumeSessionStore<T : Any>(
    private val storeDir: Path,
    private val serializer: KSerializer<T>,
    private val json: Json = Json { ignoreUnknownKeys = true },
    private val fileName: String = FILE_NAME,
) {
    private val log = LoggerFactory.getLogger(ResumeSessionStore::class.java)
    private val storeFile: Path get() = storeDir.resolve(fileName)
    private val mapSerializer = MapSerializer(String.serializer(), serializer)

    @Synchronized
    fun load(): Map<String, T> {
        if (!Files.exists(storeFile)) return emptyMap()
        // The read is not the parse: a transient lock (antivirus, indexer) or other I/O failure must not quarantine
        // the file, or every session restarts from byte 0. The read is retried and rethrows; only a file that was
        // read and cannot be parsed is torn.
        val text = try {
            withLocalIoRetryBlocking { Files.readString(storeFile) }
        } catch (cause: java.nio.charset.CharacterCodingException) {
            quarantine(cause)
            return emptyMap()
        }
        val root = try {
            json.parseToJsonElement(text).jsonObject
        } catch (cause: kotlinx.serialization.SerializationException) {
            quarantine(cause)
            return emptyMap()
        } catch (cause: IllegalArgumentException) {
            quarantine(cause)
            return emptyMap()
        }
        // One damaged entry is dropped, not the whole store.
        val map = root.mapNotNull { (path, element) ->
            runCatching { json.decodeFromJsonElement(serializer, element) }.getOrNull()?.let { path to it }
        }.toMap()
        if (map.size < root.size)
            // Local infrastructure path, intentionally unhashed.
            log.warn(
                "upload session store {}: {} of {} entr{} unreadable and dropped (a session the provider no longer has answers not_found; the next upload starts over)",
                storeFile, root.size - map.size, root.size, if (root.size - map.size == 1) "y" else "ies",
            )
        return map
    }

    /** Replaces the stored sessions with [map], through [OwnerOnlyAtomicWrite]. */
    @Synchronized
    fun replace(map: Map<String, T>) {
        ensureDirectory(storeDir)
        // The profile folder is owner-only; a share that cannot restrict a file still gets the sessions.
        OwnerOnlyAtomicWrite.replace(
            storeFile,
            json.encodeToString(mapSerializer, map).toByteArray(Charsets.UTF_8),
            onUnrestricted = { outcome -> log.debug("upload session store {} could not be restricted to the owner: {}", storeFile, outcome) },
        )
    }

    private fun quarantine(cause: Throwable) {
        val aside = storeFile.resolveSibling("$fileName.torn-${System.currentTimeMillis()}")
        val moved = runCatching { Files.move(storeFile, aside) }.isSuccess
        // Local infrastructure path, intentionally unhashed.
        log.warn(
            "upload session store {} is unreadable ({}) and {} as {}; the resumable sessions it held are lost and the next upload starts over",
            storeFile, cause.javaClass.simpleName, if (moved) "is moved aside" else "could not be moved aside", aside,
        )
    }

    companion object {
        const val FILE_NAME: String = "upload_sessions.json"
    }
}
