package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.HttpClientConfig
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.plugins.UserAgent
import io.ktor.client.statement.HttpResponse
import io.ktor.http.HttpMethod
import org.krost.unidrive.HttpDefaults
import org.krost.unidrive.http.EndpointClassifier
import org.krost.unidrive.http.RequestId
import org.krost.unidrive.http.RequestInFlight
import org.krost.unidrive.http.RequestMetricsTap
import org.krost.unidrive.http.unidriveHttpClient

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

internal fun extractRequestId(response: HttpResponse): String? =
    response.headers["request-id"]
        ?: response.headers["client-request-id"]
