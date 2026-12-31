package org.krost.unidrive.hydration

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.jsonObject
import org.krost.unidrive.auth.CredentialProtectionException
import org.krost.unidrive.auth.CredentialProtector
import org.krost.unidrive.auth.CredentialProtectors
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.OkReply
import org.krost.unidrive.ipc.SweepAddedReply
import org.krost.unidrive.ipc.SweepBeganReply
import org.krost.unidrive.ipc.SweepUnspendFailedReply
import org.slf4j.LoggerFactory
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.Base64
import java.util.UUID

/**
 * The held-delete sweep: the authorisation a presence proof buys for releasing the client's delete hold. The verbs and
 * refusals are in docs/dev/specs/ipc-write-protocol.md section 3.11.
 *
 * It outlives the process: the stored form is [FILE] in the profile folder, written only through [sealer] (the
 * credential files' at-rest sealing). A restart resumes it without a second prompt, the quiet expiry
 * ([DeleteSweepProgress.SWEEP_QUIET_MS]) still applying. One sweep at a time. Limit: it guards the approved release,
 * not a stolen token, and an unmarked recursive `rmdir` has no ceiling.
 */
@Suppress("TooManyFunctions") // the sweep's whole life (begin, pages, seal, gate, give-back, bar) in one place
class DeleteSweepAuthorizations(
    private val file: Path,
    // Progress for the status: a sealed sweep starts it with the begin's sweep_id and count.
    private val deleteSweep: DeleteSweepProgress? = null,
    // At-rest seal of the stored record; the id is the file's path.
    private val sealer: CredentialProtector = CredentialProtectors.sealableAtRestDefault(),
    // Test seam for the issued ids.
    private val newSweepId: () -> String = { UUID.randomUUID().toString() },
    // Wall time: the quiet window outlives the process.
    private val nowMs: () -> Long = System::currentTimeMillis,
) {
    /** One approved delete of the item list, flags materialised exactly as the engine will run them. */
    class SweepItem(
        val op: String,
        val path: String,
        val recursive: Boolean,
        val discardLocal: Boolean,
        val permanent: Boolean,
        var spent: Boolean,
        // The delete landed ok; only then is a retry answered spent:true.
        var landed: Boolean = false,
    ) {
        fun matches(
            op: String,
            path: String,
            recursive: Boolean,
            discardLocal: Boolean,
            permanent: Boolean,
        ): Boolean = this.op == op && this.path == path && this.recursive == recursive && this.discardLocal == discardLocal && this.permanent == permanent
    }

    /** The delete as it will run; an approved item must match all of it. */
    data class DeleteFacts(
        val op: String,
        val path: String,
        val recursive: Boolean,
        val discardLocal: Boolean,
        val permanent: Boolean,
    )

    /** Run the delete ([Approved]), answer `spent:true` ([SpentAlready]), or refuse. */
    sealed interface DeleteSweepAuth {
        /** [item] is confirmed when the delete lands ok; null when no sweep is involved. */
        data class Approved(
            val item: SweepItem?,
        ) : DeleteSweepAuth

        /** Spent and landed: must not run again. */
        data object SpentAlready : DeleteSweepAuth

        data class Refused(
            val token: String,
        ) : DeleteSweepAuth
    }

    /** What the proof bound (count, hash), the items received and the quiet-expiry stamp. */
    private class Sweep(
        val sweepId: String,
        val count: Int,
        val itemsHash: String,
        // As sent (the hashed text) and materialised for the match.
        val raw: MutableList<JsonElement>,
        val items: MutableList<SweepItem>,
        var sealed: Boolean,
        var lastActivityMs: Long,
    )

    private var sweep: Sweep? = load()?.also { resumed ->
        // A resumed sealed sweep restarts its bar over the items it can still run, unless its quiet window is already
        // over. The stored stamp is kept, so the bar ends when the sweep does.
        if (resumed.sealed && nowMs() - resumed.lastActivityMs <= DeleteSweepProgress.SWEEP_QUIET_MS) {
            deleteSweep?.beginSealed(resumed.sweepId, resumed.items.count { !it.spent }, lastActivityAtMs = resumed.lastActivityMs)
        }
    }

    // ---- the verbs ----

    /** The gate has checked the presence proof. */
    @Synchronized
    fun beginVerb(jsonRequest: String): String {
        val body = parseObject(jsonRequest) ?: return errorReply(INVALID_COUNT)
        // The cap load() enforces: a larger count would open a sweep no restart takes.
        val count = body.countOf("count")?.takeIf { it in 1..DeleteSweepProgress.SWEEP_TOTAL_MAX } ?: return errorReply(INVALID_COUNT)
        val itemsHash = body.stringOf("items_hash")?.takeIf { decodeHash(it) != null } ?: return errorReply(INVALID_ITEMS_HASH)
        return try {
            beginLocked(count, itemsHash)
            SweepBeganReply(sweepId = sweep?.sweepId.orEmpty()).encode()
        } catch (_: SweepStoreUnavailable) {
            errorReply(SWEEP_STORE_FAILED)
        }
    }

    /** One page of the item list; the last page checks the hash and seals the sweep. */
    @Synchronized
    fun addVerb(jsonRequest: String): String {
        val body = parseObject(jsonRequest) ?: return errorReply(INVALID_ITEMS)
        val sweepId = body.stringOf("sweep_id") ?: return errorReply(MISSING_SWEEP_ID)
        val current = live(sweepId) ?: return errorReply(SWEEP_UNKNOWN)
        if (current.sealed) {
            dropLocked()
            return errorReply(SWEEP_MISMATCH)
        }
        val parsed = body.items() ?: return errorReply(INVALID_ITEMS)
        if (current.raw.size + parsed.size > current.count) return dropAndReply(SWEEP_MISMATCH)
        current.raw += parsed.map { it.first }
        current.items += parsed.map { it.second }
        current.lastActivityMs = nowMs()
        if (current.items.size < current.count) {
            try {
                persistLocked()
            } catch (e: SweepStoreUnavailable) {
                log.warn("deletes.sweep: the page of {} cannot be written: {}", current.sweepId, e.cause?.javaClass?.simpleName)
                log.debug("deletes.sweep: the page of {} cannot be written: {}", current.sweepId, e.cause)
                return dropAndReply(SWEEP_STORE_FAILED)
            }
            return SweepAddedReply(sealed = false, received = current.items.size).encode()
        }
        // Hashed over the items AS SENT.
        if (itemsHashOf(current.raw) != current.itemsHash) return dropAndReply(SWEEP_MISMATCH)
        current.sealed = true
        try {
            persistLocked()
        } catch (e: SweepStoreUnavailable) {
            // A sealed sweep must not stay live in memory over a record saying sealed=false.
            log.warn("deletes.sweep: the sealed record of {} cannot be written: {}", current.sweepId, e.cause?.javaClass?.simpleName)
            log.debug("deletes.sweep: the sealed record of {} cannot be written: {}", current.sweepId, e.cause)
            return dropAndReply(SWEEP_STORE_FAILED)
        }
        deleteSweep?.beginSealed(current.sweepId, current.count)
        return SweepAddedReply(sealed = true).encode()
    }

    /** A sweep already gone is `sweep_unknown`. */
    @Synchronized
    fun cancelVerb(jsonRequest: String): String {
        val body = parseObject(jsonRequest) ?: return errorReply(MISSING_SWEEP_ID)
        val sweepId = body.stringOf("sweep_id") ?: return errorReply(MISSING_SWEEP_ID)
        if (live(sweepId) == null) return errorReply(SWEEP_UNKNOWN)
        dropLocked()
        return OkReply().encode()
    }

    // ---- the delete gate ----

    /**
     * Checks one unlink or rmdir before anything is deleted. The flags are those the request runs with: an approval for
     * trashing never covers `permanent` or `discard_local`.
     */
    @Synchronized
    fun authoriseDelete(
        delete: DeleteFacts,
        sweepId: String?,
        marked: Boolean,
        needsSweep: Boolean,
    ): DeleteSweepAuth {
        if (sweepId == null) {
            // A marked delete without sweep_id fails closed under the destructive policy; unmarked ones are unguarded.
            return if (needsSweep && marked) DeleteSweepAuth.Refused(SWEEP_REQUIRED) else DeleteSweepAuth.Approved(null)
        }
        val current = live(sweepId) ?: return DeleteSweepAuth.Refused(SWEEP_UNKNOWN)
        if (!current.sealed) return DeleteSweepAuth.Refused(SWEEP_NOT_SEALED)
        val item =
            current.items.firstOrNull { it.matches(delete.op, delete.path, delete.recursive, delete.discardLocal, delete.permanent) }
                ?: return DeleteSweepAuth.Refused(SWEEP_ITEM_UNKNOWN)
        // A spent item never runs again; spent:true is true only for one that landed.
        if (item.spent) return if (item.landed) DeleteSweepAuth.SpentAlready else DeleteSweepAuth.Refused(SWEEP_ITEM_NOT_LANDED)
        // The spend is on disk BEFORE the delete runs: a failed write refuses the delete, and a failure at the provider
        // leaves the item spent; a refusal that did not complete gives it back ([refused]).
        item.spent = true
        if (!tryPersist(current)) {
            // Disk still says owed, so memory must too, or a retry would answer spent:true and delete nothing.
            item.spent = false
            return DeleteSweepAuth.Refused(SWEEP_STORE_FAILED)
        }
        return DeleteSweepAuth.Approved(item)
    }

    /**
     * The approved delete was refused ([token]) and a retry continues it: the item is owed again, on disk before
     * [refusal] is answered, so a retry with the same `sweep_id` runs it even after a restart. One `busy` path has
     * already deleted (rmdir of a rowless folder unlinks child rows one by one); the retry continues the tree. A
     * provider failure never comes here (it may have deleted), so its item stays spent. An un-spend that cannot be
     * written keeps the item spent and answers `sweep_unspend_failed` carrying [refusal]. A sweep dropped meanwhile
     * leaves the refusal as it is.
     */
    @Synchronized
    fun refused(
        auth: DeleteSweepAuth,
        token: String,
        refusal: String,
    ): String {
        val item = (auth as? DeleteSweepAuth.Approved)?.item ?: return refusal
        val current = sweep?.takeIf { s -> s.items.any { it === item } } ?: return refusal
        item.spent = false
        if (tryPersist(current)) return refusal
        item.spent = true
        // It can never run again, so the bar counts it off.
        deleteSweep?.completed(current.sweepId, landed = false)
        return SweepUnspendFailedReply(refused = token, reply = Json.parseToJsonElement(refusal).jsonObject).encode()
    }

    /**
     * The delete failed at the provider and may or may not have deleted: the item stays spent, the bar counts it off,
     * no quiet window restarts.
     */
    @Synchronized
    fun failed(auth: DeleteSweepAuth) {
        val item = (auth as? DeleteSweepAuth.Approved)?.item ?: return
        val current = sweep?.takeIf { s -> s.items.any { it === item } } ?: return
        deleteSweep?.completed(current.sweepId, landed = false)
    }

    /**
     * The delete of [item] landed: marked landed, the quiet window restarts, the bar counts one. A failed persist only
     * logs: after a restart the retry is refused `sweep_item_not_landed`. A sweep dropped or replaced meanwhile counts
     * nothing.
     */
    @Synchronized
    fun confirmDelete(item: SweepItem) {
        val current = sweep?.takeIf { s -> s.items.any { it === item } } ?: return
        item.landed = true
        current.lastActivityMs = nowMs()
        tryPersist(current)
        deleteSweep?.completed(current.sweepId)
    }

    // ---- state ----

    private fun beginLocked(
        count: Int,
        itemsHash: String,
    ) {
        sweep?.let(::dropBar)
        sweep = Sweep(newSweepId(), count, itemsHash, mutableListOf(), mutableListOf(), sealed = false, lastActivityMs = nowMs())
        try {
            persistLocked()
        } catch (e: SweepStoreUnavailable) {
            // The authorisation must not exist in memory alone.
            sweep = null
            throw e
        }
    }

    /** Best effort; a failure is logged and the in-memory state stands. */
    private fun tryPersist(current: Sweep): Boolean =
        try {
            persistLocked()
            true
        } catch (e: SweepStoreUnavailable) {
            log.warn("deletes.sweep: the record of {} cannot be written: {}", current.sweepId, e.cause?.javaClass?.simpleName)
            log.debug("deletes.sweep: the record of {} cannot be written: {}", current.sweepId, e.cause)
            false
        }

    /** The named sweep if not expired; an expired one is dropped. */
    private fun live(sweepId: String): Sweep? {
        val current = sweep ?: return null
        if (current.sweepId != sweepId) return null
        if (nowMs() - current.lastActivityMs > DeleteSweepProgress.SWEEP_QUIET_MS) {
            dropLocked()
            return null
        }
        return current
    }

    private fun dropLocked() {
        sweep?.let(::dropBar)
        sweep = null
        runCatching { Files.deleteIfExists(file) }.onFailure {
            log.warn("deletes.sweep: the stored sweep cannot be removed: {}", it.javaClass.simpleName)
            log.debug("deletes.sweep: the stored sweep cannot be removed: {}", it.message)
        }
    }

    // A dropped sealed sweep can run nothing, so its bar goes too.
    private fun dropBar(dropped: Sweep) {
        if (dropped.sealed) deleteSweep?.dropped(dropped.sweepId)
    }

    private fun dropAndReply(token: String): String {
        dropLocked()
        return errorReply(token)
    }

    /**
     * The stored record, always sealed. A refused seal (vault locked, backend down) and a failed write are both
     * [SweepStoreUnavailable]; the reference [CredentialProtector.protect] added is discarded when the write fails, so
     * the keyring keeps no revision of a record that never landed.
     */
    @Throws(SweepStoreUnavailable::class)
    private fun persistLocked() {
        val current = sweep ?: return
        val record =
            JsonObject(
                linkedMapOf(
                    "count" to JsonPrimitive(current.count),
                    "items" to JsonArray(current.raw),
                    "items_hash" to JsonPrimitive(current.itemsHash),
                    "last_activity_ms" to JsonPrimitive(current.lastActivityMs),
                    "sealed" to JsonPrimitive(current.sealed),
                    "landed" to JsonArray(current.items.map { JsonPrimitive(it.landed) }),
                    "spent" to JsonArray(current.items.map { JsonPrimitive(it.spent) }),
                    "sweep_id" to JsonPrimitive(current.sweepId),
                    "version" to JsonPrimitive(1),
                ),
            )
        val stored =
            try {
                sealer.protect(file.toString(), record.toString())
            } catch (e: CredentialProtectionException) {
                throw SweepStoreUnavailable(e)
            }
        try {
            OwnerOnlyAtomicWrite.replace(file, (stored + "\n").toByteArray(StandardCharsets.UTF_8))
        } catch (e: java.io.IOException) {
            runCatching { sealer.discard(file.toString(), stored) }
                .onFailure { d ->
                    log.warn("deletes.sweep: the superseded reference of {} cannot be discarded: {}", current.sweepId, d.javaClass.simpleName)
                    log.debug("deletes.sweep: the superseded reference of {} cannot be discarded: {}", current.sweepId, d.message)
                }
            throw SweepStoreUnavailable(e)
        }
    }

    // At WARN the sweep file is named only as its `LogPath` hash; the clear path and [detail] stay at DEBUG.
    private fun sweepStoreWarn(
        template: String,
        detail: Any? = null,
    ) {
        log.warn(template, LogPath.of(file), detail)
        log.debug(template, file, detail)
    }

    /** Null for no file, an unreadable one, or a record this engine cannot trust. */
    private fun load(): Sweep? {
        if (!Files.exists(file)) return null
        val stored =
            try {
                Files.readString(file, StandardCharsets.UTF_8).trim()
            } catch (_: java.io.IOException) {
                sweepStoreWarn("deletes.sweep: {} cannot be read; no sweep is resumed")
                return null
            }
        val record =
            try {
                sealer.decode(file.toString(), stored).plaintext
            } catch (e: CredentialProtectionException) {
                // Vault locked or a damaged file: no sweep is resumed.
                sweepStoreWarn("deletes.sweep: {} does not open ({}); no sweep is resumed", e.javaClass.simpleName)
                return null
            }
        val body = (runCatching { Json.parseToJsonElement(record) }.getOrNull() as? JsonObject) ?: return null.also { sweepStoreWarn("deletes.sweep: {} holds no record") }
        if ((body["version"] as? JsonPrimitive)?.let { !it.isString && it.content == "1" } != true) return null.also { sweepStoreWarn("deletes.sweep: {} holds an unknown record version") }
        val sweepId = body.stringOf("sweep_id") ?: return null.also { sweepStoreWarn("deletes.sweep: {} holds no sweep id") }
        val count = body.countOf("count")?.takeIf { it in 1..DeleteSweepProgress.SWEEP_TOTAL_MAX } ?: return null.also { sweepStoreWarn("deletes.sweep: {} holds no usable count") }
        val itemsHash = body.stringOf("items_hash")?.takeIf { decodeHash(it) != null } ?: return null.also { sweepStoreWarn("deletes.sweep: {} holds no usable items hash") }
        val lastActivityMs = (body["last_activity_ms"] as? JsonPrimitive)?.content?.toLongOrNull() ?: 0L
        val spent = (body["spent"] as? JsonArray)?.map { (it as? JsonPrimitive)?.booleanOrNull == true }
        val parsed = body.items() ?: return null.also { sweepStoreWarn("deletes.sweep: {} holds no usable items") }
        if (parsed.size > count) return null.also { sweepStoreWarn("deletes.sweep: {} holds more items than its count") }
        if (spent != null && spent.size != parsed.size) return null.also { sweepStoreWarn("deletes.sweep: {} holds a spent array of another length") }
        val loaded = Sweep(sweepId, count, itemsHash, parsed.map { it.first }.toMutableList(), parsed.map { it.second }.toMutableList(), sealed = body.boolOf("sealed"), lastActivityMs = lastActivityMs)
        spent?.forEachIndexed { i, s -> loaded.items[i].spent = s }
        if (!loaded.takeLanded(body["landed"] as? JsonArray)) return null.also { sweepStoreWarn("deletes.sweep: {} holds a landed array of another length") }
        if (loaded.sealed && itemsHashOf(loaded.raw) != itemsHash) return null.also { sweepStoreWarn("deletes.sweep: {} fails its own items hash") }
        return loaded
    }

    // Applies the stored landed marks; false when they are not one per item. An older record has none: its spent items
    // read as not landed.
    private fun Sweep.takeLanded(landed: JsonArray?): Boolean {
        if (landed == null) return true
        if (landed.size != items.size) return false
        landed.forEachIndexed { i, mark -> items[i].landed = (mark as? JsonPrimitive)?.booleanOrNull == true && items[i].spent }
        return true
    }

    /** The verb answers `sweep_store_failed`. */
    private class SweepStoreUnavailable(
        cause: Throwable,
    ) : RuntimeException(cause)

    companion object {
        private val log = LoggerFactory.getLogger(DeleteSweepAuthorizations::class.java)

        const val BEGIN: String = "deletes.sweep_begin"
        const val ADD: String = "deletes.sweep_add"
        const val CANCEL: String = "deletes.sweep_cancel"
        const val OP_UNLINK: String = "unlink"
        const val OP_RMDIR: String = "rmdir"

        /** Beside the IPC tokens and the presence anchor. */
        const val FILE: String = "deletes.sweep"

        const val MISSING_SWEEP_ID: String = "missing_sweep_id"
        const val SWEEP_UNKNOWN: String = "sweep_unknown"
        const val SWEEP_NOT_SEALED: String = "sweep_not_sealed"
        const val SWEEP_ITEM_UNKNOWN: String = "sweep_item_unknown"
        const val SWEEP_ITEM_NOT_LANDED: String = "sweep_item_not_landed"
        const val SWEEP_REQUIRED: String = "sweep_required"
        const val SWEEP_MISMATCH: String = "sweep_mismatch"
        const val INVALID_ITEMS: String = "invalid_items"
        const val INVALID_COUNT: String = "invalid_count"
        const val INVALID_ITEMS_HASH: String = "invalid_items_hash"
        const val SWEEP_STORE_FAILED: String = "sweep_store_failed"

        private fun errorReply(token: String): String = ErrorReply(error = token).encode()

        private val BOOLEAN_FLAGS = listOf("recursive", "discard_local", "permanent")

        /**
         * No whitespace, members sorted by name (UTF-16 code units, as RFC 8785), numbers as their literal: what
         * [itemsHashOf] hashes.
         */
        internal fun canonical(element: JsonElement): String =
            when (element) {
                is JsonObject -> element.entries.sortedBy { it.key }.joinToString(",", "{", "}") { (k, v) -> "${JsonPrimitive(k)}:${canonical(v)}" }
                is JsonArray -> element.joinToString(",", "[", "]") { canonical(it) }
                JsonNull -> "null"
                is JsonPrimitive -> element.toString()
            }

        /** SHA-256 over one canonical line per item AS SENT, each ending `\n`, base64url unpadded. */
        internal fun itemsHashOf(items: List<JsonElement>): String {
            val text = items.joinToString("") { canonical(it) + "\n" }
            return encode(MessageDigest.getInstance("SHA-256").digest(text.toByteArray(StandardCharsets.UTF_8)))
        }

        private fun encode(bytes: ByteArray): String = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)

        // base64url's alphabet.
        private fun isHashChar(c: Char): Boolean = (c.isLetterOrDigit() && c.code < 128) || c == '-' || c == '_'


        /** Null unless [text] is exactly the unpadded encoding of the bytes. */
        private fun decodeHash(text: String): ByteArray? {
            if (text.isEmpty() || text.length > 512) return null
            if (text.any { !isHashChar(it) }) return null
            val bytes = runCatching { Base64.getUrlDecoder().decode(text) }.getOrNull() ?: return null
            return bytes.takeIf { encode(it) == text }
        }

        // Unknown members stay (the hash binds them), unknown types refuse.
        private fun JsonObject.stringOf(key: String): String? = (this[key] as? JsonPrimitive)?.takeIf { it.isString }?.content

        private fun JsonObject.boolOf(key: String): Boolean = (this[key] as? JsonPrimitive)?.booleanOrNull == true

        // Digits only, as the request parser counts.
        private fun JsonObject.countOf(key: String): Int? {
            val digits = (this[key] as? JsonPrimitive)?.takeIf { !it.isString }?.content ?: return null
            if (digits.isEmpty() || digits.length > 10 || !digits.all { it in '0'..'9' }) return null
            return digits.toIntOrNull()?.takeIf { it >= 0 }
        }

        /** Null unless `items` is an array of well-formed items. */
        private fun JsonObject.items(): List<Pair<JsonElement, SweepItem>>? {
            val array = (this["items"] as? JsonArray) ?: return null
            val items = mutableListOf<Pair<JsonElement, SweepItem>>()
            for (entry in array) {
                val obj = entry as? JsonObject ?: return null
                val op = obj.stringOf("op")?.takeIf { it == OP_UNLINK || it == OP_RMDIR } ?: return null
                val path = obj.stringOf("path")?.takeIf(::validPath) ?: return null
                // A non-boolean flag refuses the list: the hash binds what was sent, the match runs what was meant.
                for (flag in BOOLEAN_FLAGS) {
                    if (obj[flag] != null && (obj[flag] as? JsonPrimitive)?.booleanOrNull == null) return null
                }
                items += entry to SweepItem(op, path, obj.boolOf("recursive"), obj.boolOf("discard_local"), obj.boolOf("permanent"), spent = false)
            }
            return items
        }

    }
}

private fun parseObject(line: String): JsonObject? = runCatching { Json.parseToJsonElement(line) as? JsonObject }.getOrNull()

/** The hydration verbs' path rule: an approved list holds only paths a delete could name. */
private fun validPath(path: String): Boolean {
    val segments = path.split('/')
    for ((i, segment) in segments.withIndex()) {
        val emptyInside = segment.isEmpty() && i != 0 && i != segments.lastIndex
        if (emptyInside || segment == "." || segment == "..") return false
        // The longest name NTFS and the common Linux file systems hold.
        if (segment.length > 255 || segment.any { it < ' ' }) return false
    }
    return true
}
