package org.krost.unidrive.internxt.model

import kotlinx.serialization.Serializable

// The `sharings` answers carry, beside every item and at the top, what no listing may keep: the owner's bridge
// `credentials`, `encryptionKey`, a `token`, e-mail and avatar. For a legacy public link the key and the link code open
// the whole account mnemonic. So the wire models declare only what a reference needs, and undeclared keys are skipped
// and never exist as a value. A new field is a decision: InternxtSharingsSecretsTest fails on every new field name, and
// each wants a canary in the fixtures.

/**
 * One page of either route (`folders` or `files`). No empty-list default: a missing array must refuse the page, or an
 * answer of another shape reads as the end of a complete listing.
 */
@Serializable
internal data class SharedItemsPageWire(
    val folders: List<SharedItemWire>? = null,
    val files: List<SharedItemWire>? = null,
)

/** `sharedWithMe` has no default: an item that does not say whose it is must fail the page, not be guessed. */
@Serializable
internal data class SharedItemWire(
    val uuid: String,
    val plainName: String? = null,
    val sharedWithMe: Boolean,
        // A folder may carry no status and say deleted/removed instead.
    val status: String? = null,
    val deleted: Boolean = false,
    val removed: Boolean = false,
) {
        /** The routes list live items only; anything else is dropped. */
    val isLive: Boolean get() = !deleted && !removed && (status == null || status == "EXISTS")
}

/** One thing the account shares by itself: the uuid of the real drive item, its kind and its plain name. */
internal data class SharedRef(
    val uuid: String,
    val isFolder: Boolean,
    val plainName: String?,
)

/** What [org.krost.unidrive.internxt.InternxtApiService.listSharedByMe] answers. */
internal sealed interface SharedByMe {
        /**
     * [refs]: folders first, then files, once each. [truncated] and [foldersCut]: more than [SharedRefCollector.cap]
     * exist. The text form names counts only: names stay out of logs.
     */
    data class Listed(
        val refs: List<SharedRef>,
        val truncated: Boolean,
        val foldersCut: Boolean = false,
    ) : SharedByMe {
        override fun toString(): String = "Listed(refs=${refs.size}, truncated=$truncated, foldersCut=$foldersCut)"
    }

        /** No such route (404 or 405 on the first page): not a failure. */
    data object Unsupported : SharedByMe
}

/**
 * Collects references from the pages. The server's paging has no stable order, so items are taken once by uuid. Own live
 * items only, at most [cap] files and, apart, [cap] folders, so a long run of folders does not crowd the files out.
 */
internal class SharedRefCollector(
    val cap: Int,
) {
    private val refs = LinkedHashMap<String, SharedRef>()
    private val seen = HashSet<String>()
    private var files = 0
    private var folders = 0

        /** True once [cap] folders are kept: the folders route is not read further. */
    var foldersFull: Boolean = false
        private set

    var truncated: Boolean = false
        private set

        /** Returns how many items no earlier page had served, foreign and dropped ones included. */
    fun offer(
        items: List<SharedItemWire>,
        isFolder: Boolean,
    ): Int {
        var fresh = 0
        for (item in items) {
            if (!seen.add(item.uuid)) continue
            fresh++
            if (item.sharedWithMe || !item.isLive) continue
            if (isFolder) {
                if (folders >= cap) {
                    foldersFull = true
                    break
                }
                folders++
            } else {
                if (files >= cap) {
                    truncated = true
                    break
                }
                files++
            }
            refs[item.uuid] = SharedRef(item.uuid, isFolder, item.plainName?.takeIf { it.isNotBlank() })
        }
        return fresh
    }

    fun result(): SharedByMe.Listed = SharedByMe.Listed(refs.values.toList(), truncated, foldersFull)
}
