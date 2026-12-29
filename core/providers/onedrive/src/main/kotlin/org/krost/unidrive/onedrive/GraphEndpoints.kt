package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.HttpClientConfig
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.plugins.UserAgent
import io.ktor.client.statement.HttpResponse
import io.ktor.http.HttpMethod
import org.krost.unidrive.HttpDefaults
import org.krost.unidrive.ProviderException
import org.krost.unidrive.http.EndpointClassifier
import org.krost.unidrive.http.RequestId
import org.krost.unidrive.http.RequestInFlight
import org.krost.unidrive.http.RequestMetricsTap
import org.krost.unidrive.http.unidriveHttpClient

/**
 * The words of the Graph API this client calls; any other path segment is an identifier and becomes `{id}` in an endpoint
 * class (see [EndpointClassifier]). Items addressed by name (`root:/Folder/file:/content`) become `{path}`. Pre-signed
 * upload and download URLs are on other hosts and are `external`.
 */
internal object GraphEndpoints {
    val classifier =
        EndpointClassifier(
            apiHosts = setOf(java.net.URI(OneDriveConfig.GRAPH_BASE_URL).host),
            literals =
                setOf(
                    OneDriveConfig.GRAPH_VERSION, "me", "drive", "drives", "root", "items", "children", "content", "delta",
                    "createUploadSession", "createLink", "permissions", "subscriptions", "socketIo",
                ),
        )
}

/** The Graph HTTP client: timeouts, the `User-Agent` [userAgent] on every request, the request id, and the attempt metrics reported through [tap]. */
internal fun graphHttpClient(
    tap: RequestMetricsTap,
    userAgent: String,
    engine: HttpClientEngine? = null,
    profile: String? = null,
    inFlight: RequestInFlight? = null,
): HttpClient {
    val configure: HttpClientConfig<*>.() -> Unit = {
        install(HttpTimeout) {
            connectTimeoutMillis = HttpDefaults.CONNECT_TIMEOUT_MS
            socketTimeoutMillis = HttpDefaults.SOCKET_TIMEOUT_MS
            requestTimeoutMillis = HttpDefaults.REQUEST_TIMEOUT_MS
        }
        install(UserAgent) { agent = userAgent }
        // archive#644: the token path's leaf is the profile name; Graph answers request-id / client-request-id.
        // gkrost/unidrive-cli#1214: the attempts open now are counted for daemon.status's `requests` object.
        install(RequestId) {
            metrics = tap
            this.inFlight = inFlight
            provider = "onedrive"
            endpoints = GraphEndpoints.classifier
            this.profile = profile
            serverRequestIdHeaders = listOf("request-id", "client-request-id")
        }
    }
    return if (engine != null) HttpClient(engine, configure) else unidriveHttpClient(configure = configure)
}

internal fun graphEndpointClass(
    method: HttpMethod,
    endpoint: String,
): String {
    val uri =
        try {
            java.net.URI(endpoint)
        } catch (_: java.net.URISyntaxException) {
            null
        }
    val host = uri?.host
    val path = uri?.rawPath
    if (host.isNullOrEmpty() || path.isNullOrEmpty()) return "${method.value} (unparsable URL)"
    return GraphEndpoints.classifier.classify(method.value, host, path)
}

internal fun Throwable.nameAndStatus(): String = javaClass.simpleName + (this as? ProviderException)?.httpStatus?.let { " $it" }.orEmpty()

// Same origin (scheme, host, port) as the service's [GraphApiService.baseUrl], which is the Graph host over https; a
// test points it at a loopback server. Split out of GraphApiService (gkrost/unidrive-cli#1214): the file sits at its
// size-ratchet baseline and the origin check belongs beside the classifier that names the same origin.
internal fun GraphApiService.isGraphUrl(url: String): Boolean =
    try {
        val target = java.net.URI(url)
        val graph = java.net.URI(baseUrl)
        target.scheme.equals(graph.scheme, ignoreCase = true) &&
            target.host.equals(graph.host, ignoreCase = true) &&
            target.port == graph.port
    } catch (_: java.net.URISyntaxException) {
        false
    }

/**
 * UD-203: pull the Microsoft Graph server-side request id off a response.
 *
 * Graph sets two correlation headers per response: `request-id` (the
 * server-side trace id, surfaced in Microsoft support tickets and
 * Graph's own logs) and `client-request-id` (echoed from the request if
 * the client supplied one). We prefer `request-id` when both are
 * present; fall back to `client-request-id` so a missing server header
 * still gives the user something to grep on.
 *
 * Returns null when neither header is present, e.g. for synthetic
 * responses (MockEngine, captive-portal HTML pages) or pre-flight
 * failures that never reached Graph's edge.
 */
internal fun extractRequestId(response: HttpResponse): String? =
    response.headers["request-id"]
        ?: response.headers["client-request-id"]
