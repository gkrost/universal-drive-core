package org.krost.unidrive.internxt

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.DeleteRequest

/** The server cap of one `POST /storage/trash/add` (`MoveItemsToTrashDto`, `@ArrayMaxSize(50)`). */
internal const val TRASH_BATCH_MAX = 50

/**
 * The batched delete of [InternxtProvider.deleteMany]: listed items go to the trash up to [batchSize] per call; every
 * other item, and every item of a refused call, takes [single], so each is answered as its own `deleteById` would.
 *
 * - [listedKind] gives a listed item's wire kind after the refusals the listing settles (a refusal throws and is that
 *   item's answer); null sends it to [single].
 * - A 400 names no item (one bad uuid refuses the set), so each item of that call takes [single].
 * - Any other failure is the answer of every item of the call: none is known to be trashed.
 * - A repeated id is batched once; repeats take [single] after the batches.
 * - [forget] runs for each item a call trashed.
 */
@Suppress("TooGenericExceptionCaught", "LongParameterList") // an item's error is its answer; the collaborators are the seams
internal suspend fun trashInBatches(
    items: List<DeleteRequest>,
    listedKind: suspend (DeleteRequest) -> String?,
    trash: suspend (List<Pair<String, String>>) -> Unit,
    forget: (String) -> Unit,
    single: suspend (DeleteRequest) -> Unit,
    batchSize: Int = TRASH_BATCH_MAX,
): List<Throwable?> {
    val answers = arrayOfNulls<Throwable>(items.size)

    suspend fun attempt(block: suspend () -> Unit): Throwable? =
        try {
            block()
            null
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            e
        }
    val batched = ArrayList<Pair<Int, String>>()
    val singles = ArrayList<Int>()
    val seen = HashSet<String>()
    items.forEachIndexed { i, item ->
        var kind: String? = null
        val refused = attempt { kind = listedKind(item) }
        when {
            refused != null -> answers[i] = refused
            kind != null && seen.add(item.remoteId) -> batched += i to kind!!
            else -> singles += i
        }
    }
    for (call in batched.chunked(batchSize)) {
        val failed = attempt { trash(call.map { (i, type) -> items[i].remoteId to type }) }
        when {
            failed == null -> call.forEach { (i, _) -> forget(items[i].remoteId) }
            failed is InternxtApiException && failed.statusCode == 400 -> singles += call.map { it.first }
            else -> call.forEach { (i, _) -> answers[i] = failed }
        }
    }
    for (i in singles.sorted()) answers[i] = attempt { single(items[i]) }
    return answers.toList()
}
