package org.krost.unidrive.http

import io.ktor.client.statement.HttpResponse
import io.ktor.http.ContentType
import io.ktor.http.contentLength
import io.ktor.http.contentType
import java.io.IOException

/**
 * Rejects `text/html` download responses (captive portal/error pages) before writing to disk.
 * Pass [expectHtml] for real HTML files; mismatched declared lengths against [expectedSize] are still rejected.
 */
public suspend fun assertNotHtml(
    response: HttpResponse,
    contextMsg: String? = null,
    expectHtml: Boolean = false,
    expectedSize: Long? = null,
) {
    val ct = response.contentType()
    if (ct != null && ct.match(ContentType.Text.Html)) {
        if (expectHtml) {
            val declared = response.contentLength()
            if (expectedSize == null || declared == null || declared == expectedSize) return
        }
        val snippet = readBoundedErrorBody(response, maxBytes = 4096).take(200)
        val ctxLabel = contextMsg?.let { " [$it]" }.orEmpty()
        throw HtmlInsteadOfContentException(
            "Download returned HTML instead of file bytes (status=${response.status.value}, " +
                "Content-Type=$ct)$ctxLabel: $snippet",
        )
    }
}

public class HtmlInsteadOfContentException(
    message: String,
) : IOException(message)

/** True when [name] or [mimeType] says the file is an HTML document, so a `text/html` download is its real content. */
public fun isHtmlDocument(
    name: String?,
    mimeType: String?,
): Boolean {
    if (mimeType != null && (mimeType.substringBefore(';').trim().equals("text/html", true) || mimeType.equals("application/xhtml+xml", true))) return true
    val ext = name?.substringAfterLast('.', "")?.lowercase().orEmpty()
    return ext == "html" || ext == "htm" || ext == "xhtml"
}
