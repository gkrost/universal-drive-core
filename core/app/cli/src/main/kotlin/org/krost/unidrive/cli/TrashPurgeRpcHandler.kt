package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.TrashItem
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.TrashNotInTrashReply
import org.krost.unidrive.ipc.TrashPurgedReply

/**
 * The `trash.purge` verb: deletes the named items of the provider's own trash for good, what `trash purge --remote --id`
 * does, served by the daemon's live provider and its unlocked credentials. ADMIN class and in
 * [org.krost.unidrive.sync.IpcAuth.PRESENCE_DESTRUCTIVE_VERBS] like `trash.empty` (owner decision 2026-12-07): under
 * `require_presence = "destructive"` or `"admin"` the gate refuses it before this handler runs unless the request carries a
 * presence proof bound to its `ids` array, the target and params hash the CLI's by-id purge signs; under `"off"` it runs on
 * the full-scope token alone. Emptying the whole trash is `trash.empty` and has no form here.
 *
 * - The request names `ids`: a non-empty array of non-empty strings, the ids `trash.list` answers. A repeated id counts once.
 * - The daemon lists the trash first; every id must name exactly one item of it, or the request is refused with
 *   `not_in_trash` and the `ids` that do not, and nothing is purged. Only the listed items go to the provider
 *   ([CloudProvider.purgeTrash]), so a caller can only name items the provider itself holds in the trash.
 * - The reply is `{"ok":true,"result":"purged","count":N,"skipped":M}`, the words of `trash purge --remote --id ... --json`:
 *   `count` is what the provider purged, `skipped` what it found no longer in the trash when it looked again right before
 *   the delete (restored, or purged elsewhere since the listing) and left alone ([org.krost.unidrive.TrashPurgeOutcome]).
 * - Refusals: `unsupported` (the provider declares no [Capability.RemoteTrash], checked first, or its SPI answers
 *   [CapabilityResult.Unsupported]), `missing_ids` (absent, not an array, or empty), `invalid_ids` (a member that is not a
 *   non-empty string), `not_in_trash`, `provider_error` with the redacted message.
 * - After a purge that purged something the daemon runs [afterPurge] off the reply (the quota refresh).
 */
class TrashPurgeRpcHandler(
    private val provider: CloudProvider,
    private val afterPurge: suspend () -> Unit = {},
    private val launcher: CoroutineScope? = null,
    private val io: CoroutineDispatcher = Dispatchers.IO,
) {
    // The listing and the purge are the provider's own code: whatever they throw is provider_error with the redacted
    // message, so the daemon keeps serving (cancellation is rethrown first).
    @Suppress("TooGenericExceptionCaught", "ReturnCount")
    suspend fun handle(jsonRequest: String): String {
        if (Capability.RemoteTrash !in provider.capabilities()) return refusal(IpcErrorTokens.Unsupported)
        val array = jsonRequest.asJsonObjectOrNull()?.get("ids") as? JsonArray
        if (array == null || array.isEmpty()) return refusal(IpcErrorTokens.MissingIds)
        val ids =
            array.map { (it as? JsonPrimitive)?.takeIf { p -> p.isString }?.content?.takeIf { s -> s.isNotEmpty() } ?: return refusal(IpcErrorTokens.InvalidIds) }
                .distinct()
        val outcome =
            try {
                withContext(io) {
                    val listed = provider.listTrash() as? CapabilityResult.Success ?: return@withContext Outcome.Unsupported
                    val byId = listed.value.groupBy { it.id }
                    val unknown = ids.filter { byId[it]?.size != 1 }
                    if (unknown.isNotEmpty()) {
                        Outcome.NotInTrash(unknown)
                    } else {
                        val selected: List<TrashItem> = ids.map { byId.getValue(it).single() }
                        when (val purged = provider.purgeTrash(selected)) {
                            is CapabilityResult.Success -> Outcome.Purged(purged.value.purged.size, purged.value.skipped.size)
                            is CapabilityResult.Unsupported -> Outcome.Unsupported
                        }
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val reason = e.message?.let(UrlRedaction::redact) ?: e.javaClass.simpleName
                return ErrorReply(error = IpcErrorTokens.ProviderError.token, message = reason).encode()
            }
        return when (outcome) {
            Outcome.Unsupported -> refusal(IpcErrorTokens.Unsupported)
            is Outcome.NotInTrash -> TrashNotInTrashReply(ids = outcome.ids).encode()
            is Outcome.Purged -> {
                if (outcome.count > 0) {
                    if (launcher != null) launcher.launch { afterPurge() } else afterPurge()
                }
                TrashPurgedReply(count = outcome.count, skipped = outcome.skipped).encode()
            }
        }
    }

    private sealed interface Outcome {
        data object Unsupported : Outcome

        // Ids the listing does not hold exactly once: nothing was purged.
        class NotInTrash(
            val ids: List<String>,
        ) : Outcome

        class Purged(
            val count: Int,
            val skipped: Int,
        ) : Outcome
    }

    companion object {
        /** The verb, and the `daemon.status` capability that says the daemon's provider can serve it. */
        const val VERB = "trash.purge"

        private fun refusal(token: IpcErrorTokens) = ErrorReply(error = token.token).encode()
    }
}
