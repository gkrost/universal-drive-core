package org.krost.unidrive.hydration

import org.krost.unidrive.engine.DuplicateNames
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.StateDatabase
import java.util.concurrent.ConcurrentHashMap

/**
 * The spelling a client used first for each name, so that a second spelling is refused: the engine keys paths in NFC,
 * so two files spelled composed and decomposed would be one cloud path and overwrite each other. Plain ASCII names have
 * no twin and are not tracked. The record persists in state.db across restarts; a null [store] is in memory only (tests).
 */
internal class NameSpellings(private val store: NameSpellingStore? = null) {
    // NFC path (the name and each folder above it) to its record.
    private val seen = ConcurrentHashMap<String, Spelling>()

    // NFC files whose decomposed spelling the NFC arrival in flight may replace ([NfcSpellingWins]).
    private val permits = ConcurrentHashMap.newKeySet<String>()
    private val swapped = ConcurrentHashMap<String, Spelling>()
    private val dropped = ConcurrentHashMap<String, StaleSpelling>()

    // Decomposed names whose NFC upload has not landed; the old object goes once it has.
    private val stale = ConcurrentHashMap<String, StaleSpelling>()

    fun takeStale(nfcPath: String): StaleSpelling? = stale.remove(nfcPath)

    fun hasStale(nfcPath: String): Boolean = stale.containsKey(nfcPath)

    fun permit(nfcPath: String) {
        permits.add(nfcPath)
    }

    fun endPermit(nfcPath: String) {
        permits.remove(nfcPath)
    }

    private class Spelling(val raw: String) {
        // One per active claim; a record with no claims and nothing committed is removed.
        val claims = java.util.concurrent.atomic.AtomicInteger(0)

        // A verb succeeded with this spelling: it outlives every rollback until [forget].
        @Volatile
        var committed = false
    }

    init {
        // Persisted records were successes, which no rollback lifts.
        store?.load()?.forEach { (nfc, raw) -> seen[nfc] = Spelling(raw).also { it.committed = true } }
    }

    /** Whether a name in [rawPath] is spelled other than recorded. */
    fun clashes(rawPath: String): Boolean = walk(rawPath) { nfc, raw -> seen[nfc]?.let { it.raw != raw } ?: pairSpellingDiffers(nfc, raw) }

    // A twin pair the cloud listing brought in: the other spelling of the survivor's clashes.
    private fun pairSpellingDiffers(
        nfc: String,
        raw: String,
    ): Boolean = store?.known(nfc)?.let { it != raw } == true

    /** The record of the name [rawPath] ends in, not of a folder above. */
    fun leafRecord(rawPath: String): String? = seen[PathNormalizer.nfc(rawPath.trimEnd('/'))]?.raw

    /** The spelling [rawPath] clashed with, or null. */
    fun siblingOf(rawPath: String): String? {
        var found: String? = null
        walk(rawPath) { nfc, raw ->
            val recorded = seen[nfc]?.raw ?: store?.known(nfc)
            if (recorded != null && recorded != raw) found = recorded
            found != null
        }
        return found
    }

    /**
     * Claims the spellings of [rawPath] before the verb runs. Check and reservation are one step, and a claim of the
     * same spelling adds a reference, so two spellings cannot both pass however calls interleave. Null: a recorded
     * spelling clashes and nothing is left. Otherwise the (NFC, raw) prefixes for [commit] on success or [rollback] on
     * failure; a rollback removes a record only as its last reference with no success behind it. Only [commit] writes
     * the store.
     */
    fun claim(rawPath: String): List<Pair<String, String>>? {
        val claimed = ArrayList<Pair<String, String>>()
        val clash = walk(rawPath) { nfc, raw ->
            var raced = true
            var isClash = false
            while (raced) {
                raced = false
                when (val known = seen[nfc]) {
                    null ->
                        if (pairSpellingDiffers(nfc, raw)) {
                            isClash = true
                        } else {
                            val fresh = Spelling(raw)
                            if (seen.putIfAbsent(nfc, fresh) != null) {
                                raced = true // claimed first by another thread: judge against its record
                            } else {
                                fresh.claims.incrementAndGet()
                                claimed += nfc to raw
                            }
                        }
                    else ->
                        if (known.raw != raw) {
                            // The permitted NFC arrival takes the record over for its verb.
                            if (raw == nfc && nfc in permits) {
                                // The row drops its decomposed cloud name before the upload starts, atomically: a row changed
                                // underneath is not adopted. A failed verb gives the name back ([rollback]).
                                val adoption = store?.adoptNfc(nfc) ?: Adoption.NothingToDrop
                                val fresh = Spelling(raw)
                                if (adoption is Adoption.Changed) {
                                    isClash = true
                                } else if (seen.replace(nfc, known, fresh)) {
                                    fresh.claims.incrementAndGet()
                                    swapped[nfc] = known
                                    (adoption as? Adoption.Dropped)?.let { dropped[nfc] = it.stale }
                                    claimed += nfc to raw
                                } else {
                                    (adoption as? Adoption.Dropped)?.let { store?.restoreSpelling(nfc, it.stale) }
                                    raced = true
                                }
                            } else {
                                isClash = true
                            }
                        } else {
                            known.claims.incrementAndGet()
                            claimed += nfc to known.raw
                        }
                }
            }
            isClash
        }
        if (clash) {
            rollback(claimed)
            return null
        }
        return claimed
    }

    /** The records of a succeeded verb are owned by the success and written to the store. */
    fun commit(claim: List<Pair<String, String>>) {
        val replaced = claim.filter { (nfc, _) -> swapped.remove(nfc) != null }
        for ((nfc, _) in replaced) dropped.remove(nfc)?.let { stale[nfc] = it }
        val persisted = store ?: return
        for ((nfc, _) in replaced) {
            persisted.forgetUnder(nfc)
        }
        for ((nfc, raw) in claim) {
            val s = seen[nfc]
            if (s != null && s.raw == raw) {
                s.committed = true
                persisted.record(nfc, raw)
            }
        }
    }

    /**
     * Takes a failed verb's claim back. A record goes only as its last reference with no success: another claim or a
     * commit keeps it.
     */
    fun rollback(claim: List<Pair<String, String>>) {
        for ((nfc, raw) in claim) {
            val s = seen[nfc] ?: continue
            if (s.raw != raw) continue
            val old = swapped.remove(nfc)
            if (old != null) {
                seen.replace(nfc, s, old)
                dropped.remove(nfc)?.let { store?.restoreSpelling(nfc, it) }
                continue
            }
            if (s.claims.decrementAndGet() <= 0 && !s.committed) seen.remove(nfc, s)
        }
    }

    /** The name and everything below is gone or moved: its spellings are free. */
    fun forget(rawPath: String) {
        val nfc = PathNormalizer.nfc(rawPath.trimEnd('/'))
        if (nfc.isEmpty()) return
        // The store mirrors memory, so it is asked only when something was dropped: an ASCII name costs no write.
        if (seen.keys.removeIf { it == nfc || it.startsWith("$nfc/") }) store?.forgetUnder(nfc)
    }

    // [visit] gets (NFC, raw) for every prefix whose last name is not ASCII; stops at the first true.
    private inline fun walk(
        rawPath: String,
        visit: (nfcPrefix: String, rawPrefix: String) -> Boolean,
    ): Boolean {
        val raw = StringBuilder()
        val nfc = StringBuilder()
        for (name in rawPath.split('/')) {
            if (name.isEmpty()) continue
            raw.append('/').append(name)
            nfc.append('/').append(PathNormalizer.nfc(name))
            if (name.all { it.code < ASCII_LIMIT }) continue
            if (visit(nfc.toString(), raw.toString())) return true
        }
        return false
    }

    private companion object {
        const val ASCII_LIMIT = 128
    }
}

/** The persisted half of [NameSpellings]. */
interface NameSpellingStore {
    /**
     * Every recorded spelling. A store first drops names that no longer exist: one deleted in the cloud or reaped must
     * not refuse its other spelling for ever.
     */
    fun load(): Map<String, String>

    /** The row at [nfcPath] stops addressing its cloud item by a decomposed name. */
    fun adoptNfc(nfcPath: String): Adoption = Adoption.NothingToDrop

    /** Gives back what [adoptNfc] dropped, when the adopting verb failed. */
    fun restoreSpelling(
        nfcPath: String,
        stale: StaleSpelling,
    ) {}

    /**
     * The spelling the state holds although no verb recorded it: the NFC item of a listed twin pair. Null otherwise; a
     * decomposed cloud name without a twin takes either spelling.
     */
    fun known(nfcPath: String): String? = null

    /** The first one wins. */
    fun record(
        nfcPath: String,
        rawPath: String,
    )

    /** Frees the name and everything below. */
    fun forgetUnder(nfcPath: String)
}

/** The decomposed name a row addressed its cloud item by, and the item's id. */
data class StaleSpelling(val remotePath: String, val remoteId: String)

/** What [NameSpellingStore.adoptNfc] did. */
sealed class Adoption {
    /** No decomposed name to drop. */
    data object NothingToDrop : Adoption()

    /** The row changed underneath (upload in flight, edit noted): nothing was dropped. */
    data object Changed : Adoption()

    /** [stale] is what the row had. */
    data class Dropped(val stale: StaleSpelling) : Adoption()
}

/** On the profile's state.db (the `name_spellings` table). */
class StateDbNameSpellingStore(private val db: StateDatabase) : NameSpellingStore {
    override fun load(): Map<String, String> {
        db.pruneNameSpellings()
        return db.loadNameSpellings()
    }

    override fun known(nfcPath: String): String? {
        val row = db.getEntry(nfcPath) ?: return null
        if (row.remotePath != null && row.remotePath != nfcPath) return null
        // The twin sits under its decorated name, so the folder's rows are searched.
        val name = nfcPath.substringAfterLast('/')
        val twinned =
            db.listDirectChildren(nfcPath.substringBeforeLast('/', "")).any { twin ->
                twin.path != nfcPath &&
                    twin.remotePath?.let { PathNormalizer.nfc(it) == nfcPath } == true &&
                    DuplicateNames.isDecorationOf(twin.path.substringAfterLast('/'), name)
            }
        return nfcPath.takeIf { twinned }
    }

    // One transaction, so a concurrent upload completion is wholly before or after.
    override fun adoptNfc(nfcPath: String): Adoption =
        db.batch {
            val row = db.getEntry(nfcPath)
            val remote = row?.remotePath
            val id = row?.remoteId
            when {
                row == null || remote == null || id == null || row.isFolder || remote == nfcPath || PathNormalizer.nfc(remote) != nfcPath ->
                    Adoption.NothingToDrop
                row.isPendingUpload || row.editBase != null -> Adoption.Changed
                else -> {
                    db.upsertEntry(row.copy(remotePath = null), keepMarks = true)
                    Adoption.Dropped(StaleSpelling(remote, id))
                }
            }
        }

    override fun restoreSpelling(
        nfcPath: String,
        stale: StaleSpelling,
    ) {
        db.batch {
            val row = db.getEntry(nfcPath)
            if (row != null && row.remotePath == null && row.remoteId == stale.remoteId) {
                db.upsertEntry(row.copy(remotePath = stale.remotePath), keepMarks = true)
            }
        }
    }

    override fun record(
        nfcPath: String,
        rawPath: String,
    ) {
        db.recordNameSpelling(nfcPath, rawPath)
    }

    override fun forgetUnder(nfcPath: String) {
        db.forgetNameSpellings(nfcPath)
    }
}
