package org.krost.unidrive.sync

/** Moves whose new name an exclude pattern or an ignore rule leaves out: they wait until the rule goes, not for the next pass. The ids are kept, so that the user is told once. */
internal class LeftOutMoves(
    private val db: StateDatabase,
    private val warn: (String) -> Unit,
) {
    fun remember(moves: List<OpenMove>) {
        val known = db.leftOutMoves()
        val now = moves.mapTo(LinkedHashSet()) { it.id }
        if (now == known) return
        for (move in moves) if (move.id !in known) warn("${move.to}: renamed in the cloud to a name that an exclude pattern or an ignore rule leaves out. It stays here as ${move.at}, and changes to it are not sent. Remove the rule, or give it another name in the cloud.")
        db.setSyncState(KEY, now.joinToString("\n"))
    }

    companion object {
        const val KEY = "left_out_moves"
    }
}

internal fun StateDatabase.leftOutMoves(): Set<String> = getSyncState(LeftOutMoves.KEY).orEmpty().split('\n').filterTo(LinkedHashSet()) { it.isNotEmpty() }
