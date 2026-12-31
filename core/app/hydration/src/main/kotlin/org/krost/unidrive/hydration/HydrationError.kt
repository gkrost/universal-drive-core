package org.krost.unidrive.hydration

import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens

/** Sealed hydration failure modes. Each token is a cross-repo contract: the mount crate matches it verbatim. */
sealed interface HydrationError {
    val message: String

    /**
     * A typed token answers as is (a parameterised one as `"<token>: <payload>"`); [Generic]'s text moves, redacted,
     * to `ErrorReply.message` and `error` says [IpcErrorTokens.ProviderError].
     */
    fun toWire(): ErrorReply =
        when (this) {
            is Generic -> ErrorReply(error = IpcErrorTokens.ProviderError.token, message = UrlRedaction.redact(message))
            else -> ErrorReply(error = UrlRedaction.redact(message))
        }

    data class Generic(override val message: String) : HydrationError

    /**
     * The remote object is gone (still not found after the re-resolve); an object that exists but cannot be served has
     * its own token. The mount crate maps `not_found` to ENOENT.
     */
    data object NotFound : HydrationError {
        override val message: String = NOT_FOUND_TOKEN
    }

    /**
     * No state.db row for the path, the same for every verb that needs one. The mount crate maps `unknown_path` to
     * ENOENT.
     */
    data object UnknownPath : HydrationError {
        override val message: String = UNKNOWN_PATH_TOKEN
    }

    /**
     * The client's base etag no longer matches the row's write token: refused BEFORE any upload, so the client can keep
     * both.
     */
    data object Conflict : HydrationError {
        override val message: String = CONFLICT_TOKEN
    }

    /**
     * Outside the sync_path set: a create there would land in the cloud and never show in the mounted view, so nothing
     * is created.
     */
    data object OutOfScope : HydrationError {
        override val message: String = OUTSIDE_SCOPE_TOKEN
    }

    /**
     * The path is keep-local (exclude_patterns). On create/open_write it is not a refusal: the write is accepted and
     * never uploaded, and [Completed.error] carries this so the client does not mark it in-sync. On rename of a synced
     * source it refuses, since the cloud object would drop out of every sync action. On open_read it refuses only where
     * a download would be needed.
     */
    data object Excluded : HydrationError {
        override val message: String = EXCLUDED_TOKEN
    }

    /**
     * Cancelled through [Hydration.cancelUpload]; carried as [Completed.error] so the handle ends with a cause.
     */
    data object Cancelled : HydrationError {
        override val message: String = CANCELLED_TOKEN
    }

    /**
     * The stored object's size differs from the drive's (truncated or longer): it cannot decrypt to a whole file, but
     * the file is not gone. Wire form `remote_incomplete: got <stored> of <declared> bytes`.
     */
    data class RemoteIncomplete(
        val storedBytes: Long,
        val declaredBytes: Long,
    ) : HydrationError {
        override val message: String = "$REMOTE_INCOMPLETE_TOKEN: got $storedBytes of $declaredBytes bytes"
    }

    /**
     * Downloaded, but the content failed the integrity check the network recorded; the bytes were discarded. A retry
     * reads the same bytes. Wire form `content_refused: <reason>`, without a file name.
     */
    data class ContentRefused(
        val reason: String,
    ) : HydrationError {
        override val message: String = "$CONTENT_REFUSED_TOKEN: ${reason.ifBlank { "integrity check failed" }}"
    }

    /**
     * This client cannot read the object as stored (several shards, a non-hex encryption index, a name the local file
     * system cannot hold). Wire form `unsupported_object: <reason>`.
     */
    data class UnsupportedObject(
        val reason: String,
    ) : HydrationError {
        override val message: String = "$UNSUPPORTED_OBJECT_TOKEN: ${reason.ifBlank { "this client cannot read it" }}"
    }

    /** The drive lists this item but its stored cloud object is missing. */
    data object RemoteObjectMissing : HydrationError {
        override val message: String = "$REMOTE_OBJECT_MISSING_TOKEN: drive item exists, but its stored cloud object is missing"
    }

    /**
     * The download by the row's id answered gone and the file the provider shows at the row's path cannot stand in (same
     * id, a folder, another row's id, or a failed lookup): state.db and the cloud disagree, so not [NotFound]. Wire
     * form `unresolvable_row: <reason>`. The row is marked `download_quarantined` until a read or refresh heals it.
     */
    data class UnresolvableRow(
        val reason: String,
    ) : HydrationError {
        override val message: String = "$UNRESOLVABLE_ROW_TOKEN: $reason"
    }

    /**
     * A client path refused before anything changes; which paths: docs/dev/specs/ipc-write-protocol.md section 7.
     */
    data object InvalidPath : HydrationError {
        override val message: String = INVALID_PATH_TOKEN
    }

    /**
     * The drive compares the name as equal to a sibling's (OneDrive ignores some characters) and refused another name
     * too: not retried, the local file stays, the entry is blocked. Wire form `similar_name[: <sibling>]`.
     *
     * Also a new name the provider refuses by its own rules before any request (`internxt_strict_names`): [reason] is
     * `name_incompatible: <rule>` and [sibling] null.
     */
    data class NameRefused(
        val reason: String,
        val sibling: String?,
    ) : HydrationError {
        override val message: String = if (sibling != null) "$reason: $sibling" else reason
    }

    /**
     * A folder above was refused by name, so nothing below it can reach the drive; no request was made. Wire form
     * `blocked_by_parent: <folder>`.
     */
    data class BlockedByParent(
        val parent: String,
    ) : HydrationError {
        override val message: String = "$BLOCKED_BY_PARENT_TOKEN: $parent"
    }

    /**
     * The provider listed the folder above successfully and [parent] (the first folder of the upload's path it did not
     * find) was not in it: not retried or resent, the bytes stay in the cache. A failed listing is never this. Wire
     * form `parent_gone: <parent>`.
     */
    data class ParentGone(
        val parent: String,
    ) : HydrationError {
        override val message: String = "$PARENT_GONE_TOKEN: $parent"

        companion object {
            /** From a wire form or stored refusal reason, else null. */
            fun parse(text: String): ParentGone? =
                text.takeIf { it.startsWith("$PARENT_GONE_TOKEN: ") }?.let { ParentGone(it.substring(PARENT_GONE_TOKEN.length + 2)) }
        }
    }

    /**
     * The plan does not allow the upload (HTTP 402; Internxt's free plan refuses empty files). Tried once and not sent
     * again until the content changes; the bytes stay in the cache. Wire form `plan_limit[: <provider's sentence>]`.
     */
    data class PlanLimit(
        val detail: String?,
    ) : HydrationError {
        override val message: String = if (detail.isNullOrBlank()) PLAN_LIMIT_TOKEN else "$PLAN_LIMIT_TOKEN: $detail"

        companion object {
            /** From a wire form or stored refusal reason, else null. */
            fun parse(text: String): PlanLimit? =
                when {
                    text == PLAN_LIMIT_TOKEN -> PlanLimit(null)
                    text.startsWith("$PLAN_LIMIT_TOKEN: ") -> PlanLimit(text.substring(PLAN_LIMIT_TOKEN.length + 2))
                    else -> null
                }
        }
    }

    /**
     * An upload into an item of someone else's drive (stored `shared:` id), refused by the provider before any request
     * and not retried or replayed for this content.
     */
    data object SharedItemReadOnly : HydrationError {
        override val message: String = SHARED_ITEM_READ_ONLY_TOKEN
    }

    /**
     * No room on the staging volume (`local_space`) or in the account (`remote_space`): deferred, not retried on the
     * ladder, and not resent before the refusal's deadline.
     */
    data class SpaceDeferred(
        override val message: String,
    ) : HydrationError {
        companion object {
            const val LOCAL_SPACE_TOKEN = "local_space"
            const val REMOTE_SPACE_TOKEN = "remote_space"

            /** From a stored refusal reason, else null. */
            fun parse(text: String): SpaceDeferred? = text.takeIf { it == LOCAL_SPACE_TOKEN || it == REMOTE_SPACE_TOKEN }?.let(::SpaceDeferred)
        }
    }

    /**
     * The daemon is paused and the request would start a download: refused at once, nothing waits. Cached files are
     * still served. The front-end offers `daemon.resume` (which unpauses everything) and sends again.
     */
    data object Paused : HydrationError {
        override val message: String = PAUSED_TOKEN
    }

    /**
     * A streamed read whose download restarted after bytes were visible (retry from zero, abandoned stalled attempt):
     * what the client read may be another version, so it dehydrates and reopens.
     */
    data object VersionChanged : HydrationError {
        override val message: String = VERSION_CHANGED_TOKEN
    }

    /**
     * The trash namespace is never written: readable and hydratable, but every writing verb is refused before anything
     * is touched. `hydration.list` entries carry `read_only: true`.
     */
    data object ReadOnly : HydrationError {
        override val message: String = READ_ONLY_TOKEN
    }

    /** Only `rm --permanent` asks: the provider lacks [org.krost.unidrive.Capability.PermanentDelete]. */
    data object PermanentUnsupported : HydrationError {
        override val message: String = PERMANENT_UNSUPPORTED_TOKEN
    }

    /**
     * An upload is queued or running for the path, or an async read is pending under the handle id: nothing is touched,
     * the client retries after `completed`. The mount crate matches `busy` exactly (EBUSY).
     */
    data object Busy : HydrationError {
        override val message: String = BUSY_TOKEN
    }

    /**
     * A file stands where a folder is asked for. The mount crate matches the token exactly.
     */
    data object PathIsFile : HydrationError {
        override val message: String = PATH_IS_FILE_TOKEN
    }

    /**
     * A folder stands where a file is asked for. The mount crate matches the token exactly.
     */
    data object PathIsFolder : HydrationError {
        override val message: String = PATH_IS_FOLDER_TOKEN
    }

    /**
     * matches_local's `local_path` is not absolute.
     */
    data object InvalidLocalPath : HydrationError {
        override val message: String = INVALID_LOCAL_PATH_TOKEN
    }

    /**
     * matches_local's `local_path` cannot be read.
     */
    data object LocalFileUnreadable : HydrationError {
        override val message: String = LOCAL_FILE_UNREADABLE_TOKEN
    }

    /**
     * The front-end has no state or cloud behind the verb ([Hydration] defaults).
     */
    data object NotSupported : HydrationError {
        override val message: String = NOT_SUPPORTED_TOKEN
    }

    /**
     * The connection's handle limit is reached; nothing is opened until the client closes one.
     */
    data object TooManyHandles : HydrationError {
        override val message: String = TOO_MANY_HANDLES_TOKEN
    }

    companion object {
        // Wire tokens, shared verbatim with the clients; a prefix is followed by ": <payload>".
        const val READ_ONLY_TOKEN = "read_only"

        const val PERMANENT_UNSUPPORTED_TOKEN = "permanent_unsupported"

        const val PARENT_GONE_TOKEN = "parent_gone"

        const val PLAN_LIMIT_TOKEN = org.krost.unidrive.PlanLimitException.REASON

        const val SHARED_ITEM_READ_ONLY_TOKEN = org.krost.unidrive.SharedItemReadOnlyException.REASON

        const val BLOCKED_BY_PARENT_TOKEN = "blocked_by_parent"

        const val NOT_FOUND_TOKEN = "not_found"

        const val REMOTE_INCOMPLETE_TOKEN = "remote_incomplete"

        const val CONTENT_REFUSED_TOKEN = "content_refused"

        const val UNSUPPORTED_OBJECT_TOKEN = "unsupported_object"

        const val REMOTE_OBJECT_MISSING_TOKEN = "remote_object_missing"

        const val UNRESOLVABLE_ROW_TOKEN = "unresolvable_row"

        const val UNKNOWN_PATH_TOKEN = "unknown_path"

        const val CONFLICT_TOKEN = "conflict"

        const val OUTSIDE_SCOPE_TOKEN = "outside_scope"

        const val EXCLUDED_TOKEN = "excluded"

        const val CANCELLED_TOKEN = "cancelled"

        const val INVALID_PATH_TOKEN = "invalid_path"

        const val NAME_CLASH_TOKEN = "name_clash"

        // Refused by the client itself: another file of the folder is the same name after NFC.
        const val NAME_COLLIDES_TOKEN = "name_collides_after_normalisation"

        const val PAUSED_TOKEN = "paused"

        const val VERSION_CHANGED_TOKEN = "version_changed"

        // Matched exactly by the mount crate (EBUSY).
        const val BUSY_TOKEN = "busy"

        const val PATH_IS_FILE_TOKEN = "path_is_file"

        const val PATH_IS_FOLDER_TOKEN = "path_is_folder"

        const val INVALID_LOCAL_PATH_TOKEN = "invalid_local_path"

        const val LOCAL_FILE_UNREADABLE_TOKEN = "local_file_unreadable"

        const val NOT_SUPPORTED_TOKEN = "not_supported"

        const val TOO_MANY_HANDLES_TOKEN = "too_many_handles"
    }
}
