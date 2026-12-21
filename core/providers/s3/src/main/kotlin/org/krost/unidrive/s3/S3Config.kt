package org.krost.unidrive.s3

import org.krost.unidrive.auth.maskSecret
import org.krost.unidrive.io.defaultTokenPath
import java.net.URI
import java.nio.file.Path

/**
 * One S3 profile: a bucket on an endpoint, addressed path-style (`<endpoint>/<bucket>/<key>`), which every vendor
 * serves. What differs between vendors is read off the endpoint's host ([vendor]): how many parts a multipart upload
 * may have, and whether a write can be made conditional on the ETag the engine saw.
 */
data class S3Config(
    val bucket: String,
    val region: String,
    val endpoint: String,
    val accessKey: String,
    val secretKey: String,
    val tokenPath: Path = defaultTokenPath("s3"),
    val multipartThreshold: Long = MULTIPART_THRESHOLD,
    val minPartSize: Long = MIN_PART_SIZE,
    val vendor: Vendor = Vendor.of(endpoint),
    /**
     * Profile key `s3_create_from_listing`, default off. Only a vendor that refuses `If-None-Match` is affected: its
     * creates are normally guarded by a HEAD before the PUT. With this on the HEAD is skipped and the sync's listing
     * says the key was free, so an object another writer added after that listing is overwritten. Turn it on only
     * where nothing else writes to the bucket.
     */
    val createFromListing: Boolean = false,
    /**
     * Profile key `s3_no_head`, default off (rclone's `no_head`). A single-part upload then skips the HEAD after the PUT
     * and takes the ETag, the encryption kind and the answer's `Date` (whole seconds, as `modified`) from the PUT's
     * answer. Turn it on only for a vendor whose `Last-Modified` equals that `Date`; otherwise the next listing shows a
     * different time than the engine recorded and the file reads as remotely changed. Multipart uploads keep the HEAD.
     */
    val noHead: Boolean = false,
) {
    /** The host as the Host header carries it on the wire: lower-case, with the scheme's default port left out. */
    val host: String
        get() =
            URI(endpoint).let {
                val name = it.host.lowercase()
                val defaultPort = (it.scheme.equals("https", true) && it.port == 443) || (it.scheme.equals("http", true) && it.port == 80)
                if (it.port == -1 || defaultPort) name else "$name:${it.port}"
            }

    override fun toString(): String =
        "S3Config(bucket=$bucket, region=$region, endpoint=$endpoint, accessKey=${maskSecret(accessKey)}, " +
            "secretKey=${maskSecret(secretKey)}, tokenPath=$tokenPath, multipartThreshold=$multipartThreshold, " +
            "minPartSize=$minPartSize, vendor=$vendor, createFromListing=$createFromListing, noHead=$noHead)"

    data class Vendor(
        val name: String,
        /** Most parts one multipart upload may have. */
        val maxParts: Int,
        /** Whether PUT and CompleteMultipartUpload honour `If-Match` (412 when the ETag moved on). */
        val conditionalWrites: Boolean,
    ) {
        companion object {
            // Scaleway documents 1,000 parts; every other non-AWS vendor gets AWS's part limit and no conditional writes.
            fun of(endpoint: String): Vendor {
                val host = runCatching { URI(endpoint).host?.lowercase() }.getOrNull() ?: ""
                return when {
                    host == "amazonaws.com" || host.endsWith(".amazonaws.com") -> Vendor("aws", 10_000, conditionalWrites = true)
                    host.endsWith(".scw.cloud") -> Vendor("scaleway", 1_000, conditionalWrites = false)
                    else -> Vendor("s3-compatible", 10_000, conditionalWrites = false)
                }
            }
        }
    }

    companion object {
        const val MULTIPART_THRESHOLD: Long = 100L * 1024 * 1024
        const val MIN_PART_SIZE: Long = 16L * 1024 * 1024

        const val DEFAULT_REGION = "us-east-1"

        /** S3's own bounds: a part (and a single copy) holds at most 5 GiB, every part but the last at least 5 MiB. */
        const val MAX_PART_SIZE: Long = 5L * 1024 * 1024 * 1024
        const val MAX_SINGLE_COPY: Long = 5L * 1024 * 1024 * 1024

        fun awsEndpoint(region: String): String =
            if (region == DEFAULT_REGION) "https://s3.amazonaws.com" else "https://s3.$region.amazonaws.com"
    }
}
