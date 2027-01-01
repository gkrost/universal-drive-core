package org.krost.unidrive.onedrive

/** Top-level fields selected on full delta enumeration; incremental deltas and `?token=latest` stay unselected. */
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

/** Strips `$select` from a saved deltaLink so incremental deltas do not inherit the bootstrap projection. */
internal fun withoutDeltaSelect(link: String): String {
    val queryStart = link.indexOf('?')
    if (queryStart < 0) return link
    val kept =
        link.substring(queryStart + 1).split('&').filterNot {
            java.net.URLDecoder.decode(it.substringBefore('='), Charsets.UTF_8).equals("\$select", ignoreCase = true)
        }
    return if (kept.isEmpty()) link.substring(0, queryStart) else link.substring(0, queryStart) + "?" + kept.joinToString("&")
}
