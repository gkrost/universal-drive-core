package org.krost.unidrive.sync

/** A folder here that is left out of the sync; [stoodFor]: the folder here that stands for the cloud's folder of its name. */
data class WaitingFolder(
    val name: String,
    val stoodFor: String,
)

/** The folders that wait ([FolderPairing]). Kept, so that the user is told once, and again when one waits anew. */
internal class WaitingFolders(
    private val db: StateDatabase,
    private val warn: (String) -> Unit,
) {
    fun remember(
        now: List<WaitingFolder>,
        forget: Boolean,
    ) {
        val known = db.waitingFolders()
        for (folder in now) if (folder !in known) warn(textOf(folder))
        val all = if (forget) now else (known + now).associateBy { it.name }.values
        if (all.toSet() != known.toSet()) db.setSyncState(KEY, all.sortedBy { it.name }.joinToString("\n") { "${it.name}\t${it.stoodFor}" })
    }

    private fun textOf(folder: WaitingFolder): String =
        "${folder.name}: this folder waits and is not synced. On this computer ${folder.stoodFor} is the cloud's ${folder.name}. " +
            "Move its files into ${folder.stoodFor}, or give it another name."

    companion object {
        const val KEY = "waiting_folders"
    }
}

fun StateDatabase.waitingFolders(): List<WaitingFolder> =
    getSyncState(WaitingFolders.KEY).orEmpty().split('\n').filter { it.isNotEmpty() }.map { WaitingFolder(it.substringBefore('\t'), it.substringAfter('\t')) }
