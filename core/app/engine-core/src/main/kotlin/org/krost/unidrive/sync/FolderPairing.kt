package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path

/**
 * #1835: forms and ends the pairs of a mirror ([FolderPairs]), once at the start of each pass; the whole pass uses that answer.
 *
 * A pair is formed for a folder here that has no row, when no other folder of its user folder is here, no row stands for one
 * in the cloud, and the cloud holds exactly one, under another name. From then on the row is the pair, whatever appears
 * beside it. A folder with the cloud's own name that appears later waits, untouched, until the user merges or renames.
 */
class FolderPairing(
    private val db: StateDatabase,
    private val syncRoot: Path,
    userDirs: Map<String, String>,
    cloud: Cloud,
    /** Whether the top-level folder at this path may be paired: not excluded, not ignored, not read-only. */
    mayPair: (path: String) -> Boolean,
    warn: (String) -> Unit,
) {
    interface Cloud {
        suspend fun listRoot(): List<CloudItem>

        /** The item at [path], null when the cloud says there is none. */
        suspend fun find(path: String): CloudItem?
    }

    /** What a pass can do. [settles]: it applies every kind of change, on both sides. */
    class Pass(
        val gathers: Boolean,
        val scoped: Boolean,
        val settles: Boolean,
    )

    private val forming = PairForming(db, syncRoot, userDirs, cloud, mayPair)
    private val repair = FolderPairRepair(db, syncRoot)
    private val renames = FolderRenames(db, syncRoot)
    private val waitingFolders = WaitingFolders(db, warn)
    private var running = false

    @Volatile
    var pairs: FolderPairs = FolderPairs.NONE
        private set

    // The folders here that take no part in this pass, with the folder that stands for the cloud's one of that name.
    // Null: this pass does not ask the cloud, and could not tell what the files are.
    @Volatile
    private var held: Map<String, String?> = emptyMap()
    private val heldWithFiles = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()

    /** The pairs for a merge: this pass's, and outside of a pass what the rows say. */
    val forMerge: FolderPairs get() = if (running) pairs else db.folderPairs()

    suspend fun begin(pass: Pass) {
        running = true
        heldWithFiles.clear()
        val here = foldersHere()
        if (pass.settles && pass.gathers && !pass.scoped) here += renames.giveNamesBack(here)
        renames.follow(here)
        var rows = topRows()
        val undecided = forming.undecided(here, rows, pass.scoped)
        val unknown = if (undecided.isEmpty() || pass.gathers) emptySet() else undecided.mapTo(HashSet()) { it.local }
        if (undecided.isNotEmpty() && pass.gathers) {
            forming.decide(undecided)
            rows = topRows()
        }
        val repaired = repair.begin(rows, here, pass)
        pairs = repaired.pairs
        val waiting = pairs.localOf.filter { (cloudName, _) -> cloudName in here && cloudName !in pairs.cloudOf && rows.none { it.remoteId != null && it.path == "/$cloudName" } }
        held = repaired.held.associateWith { null } + unknown.associateWith { null } + waiting
    }

    /** Whether the scan leaves the item at [path] out: it lies in a folder that waits, and no row knows it. */
    fun waits(
        path: String,
        row: SyncEntry?,
        isFolder: Boolean,
    ): Boolean {
        if (!leavesOut(path) || row != null && !row.isPendingUpload) return false
        if (!isFolder) heldWithFiles += FolderPairs.topOf(path)
        return true
    }

    val leavesAnythingOut: Boolean get() = held.isNotEmpty()

    /** Whether [path] is in a folder that takes no part in this pass. */
    fun leavesOut(path: String): Boolean = held.isNotEmpty() && FolderPairs.topOf(path) in held

    /** Whether the file of [row], gone from its place, may have been moved into the folder that waits beside its own: one of its name is there. */
    fun movedToWaiting(row: SyncEntry): Boolean {
        if (held.isEmpty() || row.isFolder) return false
        val local = FolderPairs.topOf(row.path)
        val waiting = held.entries.firstOrNull { it.value == local }?.key ?: return false
        return renames.isFileHere(waiting + row.path.substring(1 + local.length))
    }

    /** Whether both sides of a conflict at [path] are kept whatever the policy says: a pass that repairs old state. */
    fun keepsBoth(path: String): Boolean = FolderPairs.topOf(path) in repair.keepsBoth

    /** The scan is over: warns once of each folder that waits. A [scoped] scan did not see all of them. */
    fun scanned(scoped: Boolean) {
        val waiting = held.mapNotNull { (name, stoodFor) -> stoodFor?.takeIf { name in heldWithFiles }?.let { WaitingFolder(name, it) } }
        waitingFolders.remember(waiting, forget = !scoped)
    }

    /** The pass got through: called in the transaction that ends it. */
    fun ended(pass: Pass) = repair.ended(pass)

    /** The pass is over, however it ended. */
    fun over() {
        running = false
    }

    private fun topRows(): List<SyncEntry> = db.listDirectChildren("")

    private fun foldersHere(): MutableSet<String> {
        if (!Files.isDirectory(syncRoot)) return HashSet()
        return Files.newDirectoryStream(syncRoot) { Files.isDirectory(it, LinkOption.NOFOLLOW_LINKS) }.use { ds ->
            ds.mapTo(HashSet()) { PathNormalizer.nfc(it.fileName.toString()) }
        }
    }
}
