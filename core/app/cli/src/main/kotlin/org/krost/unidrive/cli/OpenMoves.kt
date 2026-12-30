package org.krost.unidrive.cli

import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.openLocalMoveAt

internal fun refusesForOpenMove(
    verb: String,
    db: StateDatabase,
    path: String,
): Boolean {
    val move = db.openLocalMoveAt(path) ?: return false
    System.err.println("$verb: ${move.from} was renamed to ${move.to} in the cloud and is not moved here yet. Run a normal sync first; `unidrive status --pending` says what holds it up.")
    return true
}
