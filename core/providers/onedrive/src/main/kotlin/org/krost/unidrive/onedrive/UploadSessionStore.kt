package org.krost.unidrive.onedrive

import kotlinx.serialization.Serializable
import org.krost.unidrive.io.ResumeSessionStore
import java.nio.file.Path
import java.time.Instant

/** Persisted upload session URLs keyed by remote path so large uploads resume across restarts. */
class UploadSessionStore(
    storeDir: Path,
) {
    @Serializable
    data class StoredSession(
        val uploadUrl: String,
        val expiresAt: String,
        val localSize: Long,
        val localMtimeMillis: Long,
        val ifMatchETag: String? = null,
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
