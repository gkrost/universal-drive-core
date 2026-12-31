package org.krost.unidrive.sync

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CloudItem
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant

/** The rule by which [FolderPairing] forms a pair (#1835), and what it asks the cloud for it. */
internal class PairForming(
    private val db: StateDatabase,
    private val syncRoot: Path,
    private val userDirs: Map<String, String>,
    private val cloud: FolderPairing.Cloud,
    private val mayPair: (path: String) -> Boolean,
) {
    private val log = LoggerFactory.getLogger(PairForming::class.java)

    class Undecided(
        val local: String,
        // The cloud folder its rows name; null when it has none.
        val provenCloud: String?,
        val names: Set<String>,
    )

    /** The folders [here] that no row decides on. A guess by name needs the whole drive; rows of the folder's own are proof enough. */
    fun undecided(
        here: Set<String>,
        rows: List<SyncEntry>,
        scoped: Boolean,
    ): List<Undecided> = here.mapNotNull { candidate(it, here, rows) }.filter { it.provenCloud != null || !scoped && mayGuess(it.names) }

    private fun candidate(
        local: String,
        here: Set<String>,
        rows: List<SyncEntry>,
    ): Undecided? {
        val names = userFolderNamesOf(local) ?: return null
        if (rows.any { it.isFolder && it.path == "/$local" } || !mayPair("/$local")) return null
        val proven = db.cloudTopBelow(local)?.takeIf { it != local && names.holdsName(it) }
        if (proven != null) {
            // The rows of an existing pair without the folder's own: a pair, unless the cloud's folder has a place here.
            val row = rows.firstOrNull { it.isFolder && it.remoteId != null && FolderPairs.topOf(it.remotePath ?: it.path) == proven }
            if (row == null) return Undecided(local, proven, names)
            if (row.path == "/$proven" && proven !in here && !db.hasRemoteRowBelow(proven)) db.upsertEntry(row.copy(path = "/$local", remotePath = "/$proven"), keepMarks = true)
            return null
        }
        val known = rows.any { it.isFolder && it.remoteId != null && names.holdsName(FolderPairs.topOf(it.remotePath ?: it.path)) }
        return if (known || here.any { it != local && names.holdsName(it) }) null else Undecided(local, null, names)
    }

    private fun StateDatabase.hasRemoteRowBelow(top: String) = getEntriesByPrefix("/$top/").any { it.remoteId != null }

    // Owner decision 2026-12-31: the cloud's Public may be shared, so no folder is taken for it by its name.
    private fun mayGuess(names: Set<String>) = !names.holdsName("Public")

    private fun userFolderNamesOf(local: String): Set<String>? =
        userFolderOf(local)
            ?: userDirs.entries.firstOrNull { it.value.equals(local, ignoreCase = true) }?.let { (key, name) ->
                userFolderOf(key.removePrefix("XDG_").removeSuffix("_DIR"))?.plus(name)
            }

    // Asks the cloud for the folders [undecided] may stand for, and records the pairs. Without an answer the pass fails and is
    // tried again, like one whose listing fails: a guess would send files to the wrong folder or make a second one.
    suspend fun decide(undecided: List<Undecided>) {
        val root = rootOrNull()?.filter { it.isFolder && !it.deleted }
        for (one in undecided) {
            val folders = root ?: one.names.mapNotNull { cloud.find("/$it") }.filter { it.isFolder }
            val named = folders.filter { one.names.holdsName(PathNormalizer.nfc(it.name)) }.distinctBy { it.id }
            val match = if (one.provenCloud == null) named.singleOrNull() else named.singleOrNull { PathNormalizer.nfc(it.name) == one.provenCloud }
            val name = match?.let { PathNormalizer.nfc(it.name) } ?: continue
            if (!name.equals(one.local, ignoreCase = true) && mayPair("/$name")) db.upsertEntry(rowOf(one.local, name, match))
        }
    }

    @Suppress("TooGenericExceptionCaught") // whatever a provider throws here, the names are asked for one by one instead
    private suspend fun rootOrNull(): List<CloudItem>? =
        try {
            cloud.listRoot()
        } catch (e: CancellationException) {
            throw e
        } catch (e: AuthenticationException) {
            throw e
        } catch (e: Exception) {
            log.warn("#1835: the cloud's root cannot be listed ({}); its folders are looked up by name", e.nameAndStatus())
            null
        }

    private fun rowOf(
        local: String,
        cloudName: String,
        item: CloudItem,
    ) = SyncEntry(
        path = "/$local",
        remotePath = "/$cloudName",
        remoteId = item.id,
        remoteHash = item.hash,
        remoteVersion = item.version,
        remoteSize = item.size,
        remoteModified = item.modified,
        localMtime = Files.getLastModifiedTime(syncRoot.resolve(local)).toMillis(),
        localSize = 0,
        isFolder = true,
        isPinned = false,
        isHydrated = true,
        lastSynced = Instant.now(),
    )
}
