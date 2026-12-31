package org.krost.unidrive.onedrive

/**
 * The `$select` of the full enumeration (the delta call without a token): exactly the top-level fields
 * [org.krost.unidrive.onedrive.model.DriveItem] decodes. A nested facet comes whole. Graph documents
 * `@microsoft.graph.downloadUrl` as selectable. Incremental deltas and `?token=latest` stay unselected: they are small, and
 * a facet missing from them would go unnoticed.
 */
internal val DELTA_FULL_ENUMERATION_SELECT: List<String> =
    listOf(
        "id",
        "name",
        "size",
        "lastModifiedDateTime",
        "createdDateTime",
        "webUrl",
        "@microsoft.graph.downloadUrl",
        "folder",
        "file",
        "parentReference",
        "fileSystemInfo",
        "remoteItem",
        "@microsoft.graph.removed",
        "deleted",
        "root",
        "malware",
        "package",
        "eTag",
    )

internal fun deltaFullEnumerationUrl(driveBase: String): String = "$driveBase/root/delta?\$select=${DELTA_FULL_ENUMERATION_SELECT.joinToString(",")}"

/**
 * The delta cursor without the bootstrap `$select`. Graph hands the first request's query options back in the nextLink and
 * deltaLink, so a kept one would project every incremental delta. The nextLink keeps it; the saved deltaLink does not.
 * Unverified: whether Graph folds it into an opaque token instead, where this cannot remove it (archive#11).
 */
internal fun withoutDeltaSelect(link: String): String {
    val queryStart = link.indexOf('?')
    if (queryStart < 0) return link
    val kept =
        link.substring(queryStart + 1).split('&').filterNot {
            java.net.URLDecoder.decode(it.substringBefore('='), Charsets.UTF_8).equals("\$select", ignoreCase = true)
        }
    return if (kept.isEmpty()) link.substring(0, queryStart) else link.substring(0, queryStart) + "?" + kept.joinToString("&")
}
