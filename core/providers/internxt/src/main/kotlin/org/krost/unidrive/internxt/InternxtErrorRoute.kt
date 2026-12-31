package org.krost.unidrive.internxt

// The route of a failed call for its error text. An id segment (a uuid, or 16 or more hex digits) is masked as {id} and
// the query is never included: the text names the route, not the item.
internal fun maskedRoute(encodedPath: String): String =
    encodedPath.split('/').joinToString("/") { segment -> if (ROUTE_ID.matches(segment)) "{id}" else segment }

// A route segment that names an item (see maskedRoute): a uuid, or 16 or more hex digits.
private val ROUTE_ID = Regex("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|[0-9a-fA-F]{16,}")
