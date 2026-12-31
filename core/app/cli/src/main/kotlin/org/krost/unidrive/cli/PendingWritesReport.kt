package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.sync.JdbcStateDatabaseConnector
import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.StateDatabaseConnector
import org.krost.unidrive.sync.WaitingConflictCount
import org.krost.unidrive.sync.newerSchemaOf
import org.krost.unidrive.sync.pendingSnapshot
import org.krost.unidrive.sync.scanAliveRowsOncePerPath
import org.krost.unidrive.sync.unfinishedLocalMoves
import org.krost.unidrive.sync.waitingFolders
import java.nio.file.Files
import java.nio.file.Path
import java.sql.SQLException

/**
 * gkrost/unidrive-cli#1198, `status --pending --json`: how many writes of a profile never reached the cloud, answered without a
 * daemon and without writing. state.db is opened read-only ([StateDatabase] `readOnly`: no migration, no schema stamp, no file
 * created) and no provider is built. Documented for clients in `docs/dev/specs/pending-writes-report.md`.
 *
 * Every outcome is one `answer`; only `ok` is `complete`. A client that acts on "nothing pending" must see `ok` and a zero count.
 */
internal object PendingWritesReport {
    const val CONTRACT_VERSION = 1

    /** The one line of `status --pending --json` for the current profile. */
    fun printFor(main: Main) {
        val profile = main.resolveCurrentProfile()
        val base = main.configBaseDir()
        println(read(base, profile.name, profileLockHolder(base.resolve(profile.name)), mirrorRoot = mirrorRootOf(profile)).toString())
    }

    fun read(
        configBase: Path,
        profile: String,
        holder: ProfileLockHolder,
        connector: StateDatabaseConnector = JdbcStateDatabaseConnector,
        mirrorRoot: Path? = null,
    ): JsonObject {
        // A daemon is named, never raced: its own `daemon.status` (`uploads.pending`) is the live answer.
        if (holder == ProfileLockHolder.DAEMON) return answer(profile, "daemon_running", daemonRunning = true)
        if (holder == ProfileLockHolder.OTHER) return answer(profile, "profile_in_use")
        val configDir = configBase.resolve(profile)
        val stateDbPath = configDir.resolve("state.db")
        if (!Files.exists(stateDbPath)) return answer(profile, "no_database")
        val db = StateDatabase(stateDbPath, readOnly = true, connector = connector)
        try {
            db.initialize()
            val snapshot = db.pendingSnapshot()
            val sizes = snapshot.rows.associate { it.path to (it.localSize ?: 0L) }
            val rows = snapshot.rows.map { StateDatabase.PendingUploadRow(it.path, it.lastSynced, it.lastErrorAt) }
            val split = PendingGate.splitOf(db, configBase, profile, rows)
            val bytes = split.waiting.sumOf { sizes.getValue(it.path) }
            return answer(
                profile,
                "ok",
                stateSchema = snapshot.schema,
                uploads =
                    buildJsonObject {
                        put("count", split.waiting.size)
                        put("bytes", bytes)
                        put("failed", split.waiting.count { it.lastErrorAt != null })
                        put("kept_local", split.keptLocal.size)
                        put("gone", split.gone.size)
                        put("conflicts", WaitingConflictCount(db, mirrorRoot).also { counted -> if (mirrorRoot != null) db.scanAliveRowsOncePerPath { counted.add(it.entry()) } }.count)
                    },
            )
        } catch (e: SQLException) {
            return answer(profile, if (isBusy(e)) "locked" else "unreadable")
        } catch (_: IllegalStateException) {
            // Newer schema, no schema stamp or a damaged file: the stamp of the file itself tells the first from the rest.
            val newer = runCatching { newerSchemaOf(stateDbPath, connector) }.getOrNull()
            return if (newer != null) answer(profile, "newer_schema", stateSchema = newer) else answer(profile, "unreadable")
        } finally {
            db.close()
        }
    }

    private fun isBusy(e: SQLException): Boolean {
        val text = e.message.orEmpty()
        return "SQLITE_BUSY" in text || "SQLITE_LOCKED" in text || "database is locked" in text
    }

    private fun answer(
        profile: String,
        answer: String,
        daemonRunning: Boolean = false,
        stateSchema: Int? = null,
        uploads: JsonObject? = null,
    ): JsonObject =
        buildJsonObject {
            put("contract", "pending-writes")
            put("contract_version", CONTRACT_VERSION)
            put("profile", profile)
            put("answer", answer)
            put("complete", answer == "ok")
            put("daemon_running", daemonRunning)
            put("state_schema", stateSchema?.let { JsonPrimitive(it) } ?: JsonNull)
            put("uploads", uploads ?: JsonNull)
            // What state.db does not record: a local delete or move is found by the next scan, so a stopped profile cannot count it.
            put("not_tracked", JsonArray(listOf(JsonPrimitive("deletes"), JsonPrimitive("moves"))))
        }
}

private fun mirrorRootOf(profile: ProfileInfo): Path? = profile.syncRoot.takeIf { profile.mode == ProfileMode.MIRROR }

internal fun waitingText(
    profile: ProfileInfo,
    db: StateDatabase,
    conflicts: Int,
): List<String> {
    val changedOnBothSides = (if (conflicts == 0) emptyList() else listOf("Changed here and in the cloud, waiting for a normal sync: $conflicts file(s)")) + waitingFolderText(profile, db)
    val moves = if (mirrorRootOf(profile) == null) emptyList() else db.unfinishedLocalMoves()
    if (moves.isEmpty()) return changedOnBothSides
    return changedOnBothSides + listOf("Renamed in the cloud, but could not be moved here yet, and changes to them wait: ${moves.size}") +
        moves.take(5).map { "  ${it.from} -> ${it.to} (${if (it.leftOut) "an exclude pattern or an ignore rule matches the new name" else "tried ${it.attempts} ${if (it.attempts == 1) "time" else "times"}"})" } + if (moves.size > 5) listOf("  and ${moves.size - 5} more") else emptyList()
}

private fun waitingFolderText(
    profile: ProfileInfo,
    db: StateDatabase,
): List<String> {
    val folders = if (mirrorRootOf(profile) == null) emptyList() else db.waitingFolders()
    if (folders.isEmpty()) return emptyList()
    return listOf("Folders that wait and are not synced: ${folders.size}") +
        folders.map { "  ${it.name} (${it.stoodFor} is the cloud's ${it.name} on this computer; move its files there, or give it another name)" }
}

internal fun waitingConflictsOf(
    profile: ProfileInfo,
    db: StateDatabase,
) = WaitingConflictCount(db, mirrorRootOf(profile))
