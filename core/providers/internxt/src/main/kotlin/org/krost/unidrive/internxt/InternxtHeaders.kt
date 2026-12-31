package org.krost.unidrive.internxt

import io.ktor.client.request.HttpRequestBuilder
import io.ktor.client.request.accept
import io.ktor.client.request.header
import io.ktor.http.ContentType

/**
 * `internxt-client`, `internxt-version` and `Accept`, on every authenticated call; `Authorization` is the caller's.
 * `x-internxt-desktop-header` is never sent: unidrive has no such token.
 */
internal fun HttpRequestBuilder.applyInternxtHeaders(config: InternxtConfig) {
    header("internxt-client", InternxtConfig.CLIENT_NAME)
    header("internxt-version", config.clientVersion)
    accept(ContentType.Application.Json)
}
