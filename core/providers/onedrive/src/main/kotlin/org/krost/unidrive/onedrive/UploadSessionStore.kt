package org.krost.unidrive.onedrive

import kotlinx.serialization.Serializable
import org.krost.unidrive.io.ResumeSessionStore
import java.nio.file.Path
import java.time.Instant

/**
 * OneDrive upload session URLs on disk, so large uploads resume across process restarts: a JSON map of remote path to
 * [StoredSession] in the profile folder, on the shared [ResumeSessionStore] (atomic write, no write at construction).
 *
 * Expired entries (past [StoredSession.expiresAt]) are discarded on read and dropped with the next write. A missing or
 * corrupt file is an empty store; a corrupt one is moved aside with one WARN, never silently overwritten. An entry that
 * fails to decode (an older format) counts as absent.
 */
class UploadSessionStore(
    storeDir: Path,
) {
    @Serializable
    data class StoredSession(
        val uploadUrl: String,
        val expiresAt: String, // ISO-8601 Instant
        val localSize: Long,
        val localMtimeMillis: Long,
        val ifMatchETag: String? = null,
        // The behaviour the session was created with stays the file's for the whole upload; null in older entries.
        val conflictBehavior: String? = null,
    )

    private val store = ResumeSessionStore(storeDir, StoredSession.serializer())

    @Synchronized
    fun get(remotePath: String): String? = getSession(remotePath)?.uploadUrl

    @Synchronized
    fun getSession(remotePath: String): StoredSession? {
        val session = store.load()[remotePath] ?: return null
        if (Instant.parse(session.expiresAt).isBefore(Instant.now())) {
            delete(remotePath)
            return null
        }
        return session
    }

    /**
     * Binds [uploadUrl] to the local file's identity ([localSize], [localMtimeMillis]), the [ifMatchETag] it was created
     * under (null = no guard) and its [conflictBehavior].
     */
    @Synchronized
    fun put(
        remotePath: String,
        uploadUrl: String,
        expiresAt: Instant,
        localSize: Long,
        localMtimeMillis: Long,
        ifMatchETag: String? = null,
        conflictBehavior: String? = null,
    ) {
        put(remotePath, StoredSession(uploadUrl, expiresAt.toString(), localSize, localMtimeMillis, ifMatchETag, conflictBehavior))
    }

    /** Replaces what was stored for [remotePath]; expired entries of other paths go with the write. */
    @Synchronized
    fun put(
        remotePath: String,
        session: StoredSession,
    ) {
        val now = Instant.now()
        val map = store.load().filterValues { Instant.parse(it.expiresAt).isAfter(now) }.toMutableMap()
        map[remotePath] = session
        store.replace(map)
    }

    /** Call on success or permanent failure. */
    @Synchronized
    fun delete(remotePath: String) {
        val map = store.load().toMutableMap()
        if (map.remove(remotePath) != null) store.replace(map)
    }

    @Synchronized
    fun pruneExpired() {
        val now = Instant.now()
        store.replace(store.load().filterValues { Instant.parse(it.expiresAt).isAfter(now) })
    }
}
