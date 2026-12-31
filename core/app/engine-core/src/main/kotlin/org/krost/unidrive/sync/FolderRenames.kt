package org.krost.unidrive.sync

import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path

/** #1835: a pair ends without a transfer when its folder here gets the cloud's name. */
internal class FolderRenames(
    private val db: StateDatabase,
    private val syncRoot: Path,
) {
    private val log = LoggerFactory.getLogger(FolderRenames::class.java)

    // "Bilder (cloud)" gets its name in the cloud as soon as no other folder has that here. Only the folder is renamed;
    // [follow] takes the rows along, in this pass or, when it is killed, in the next.
    fun giveNamesBack(here: Set<String>): Set<String> =
        FolderPairs.of(db.listDirectChildren("")).cloudOf.filter { (local, cloudName) -> FolderPairs.isBeside(local, cloudName) && local in here && cloudName !in here }
            .filter { (local, cloudName) -> !isKnown(cloudName) && allFilesHere(local) }
            .filter { (local, cloudName) -> renamed(local, cloudName) }
            .values.toSet()

    // A folder something holds open keeps its name for now; the next pass tries again.
    private fun renamed(
        from: String,
        to: String,
    ): Boolean =
        try {
            Files.move(syncRoot.resolve(from), syncRoot.resolve(to))
            true
        } catch (e: java.io.IOException) {
            log.info("#1835: a folder could not get its name back yet ({})", e.javaClass.simpleName)
            false
        }

    private fun allFilesHere(local: String): Boolean {
        val files = db.getEntriesByPrefix("/$local/").filter { !it.isFolder }
        return files.isNotEmpty() && files.all { it.isHydrated && isFileHere(it.path.drop(1)) }
    }

    // The pair's folder is gone and the one that waited is here: renamed, when it holds files of at least half of the
    // names. The rows follow then and nothing moves in the cloud. By name, not by content: a file edited since the rename is an
    // edit, and one that was never the same replaces the cloud's, as it would after the delete of the pair's folder.
    fun follow(here: Set<String>) {
        for ((local, cloudName) in FolderPairs.of(db.listDirectChildren("")).cloudOf) {
            if (local in here || cloudName !in here || isKnown(cloudName)) continue
            if (db.pendingLocalMarks().any { (row, _) -> row.path.startsWith("/$local/") || row.path == "/$local" }) continue
            val files = db.getEntriesByPrefix("/$local/").filter { !it.isFolder && it.isHydrated }
            if (files.isEmpty() || files.count { isFileHere(cloudName + it.path.substring(1 + local.length)) } * 2 < files.size) continue
            log.info("#1835: a paired folder was renamed here to its name in the cloud; its {} file(s) follow", files.size)
            db.renamePrefix("/$local", "/$cloudName")
        }
    }

    fun isFileHere(relative: String): Boolean =
        safeResolveLocalOrNull(syncRoot, "/$relative")?.let { Files.isRegularFile(it, LinkOption.NOFOLLOW_LINKS) } == true

    private fun isKnown(name: String): Boolean = db.getEntry("/$name") != null || db.hasEntriesBelow("/$name/")
}
