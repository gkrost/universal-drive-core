package org.krost.unidrive.internxt.model

import kotlinx.serialization.Serializable
import org.krost.unidrive.auth.maskSecret

@Serializable
data class Farmer(
    val userAgent: String = "",
    val protocol: String = "https",
    val address: String,
    val port: Int,
    val nodeID: String = "",
    val lastSeen: String = "",
)

@Serializable
data class Mirror(
    val index: Int = 0,
    val hash: String = "",
    val size: Long = 0,
    val parity: Boolean = false,
    val token: String = "",
    val healthy: Boolean? = null,
    val farmer: Farmer,
    val url: String,
    val operation: String = "",
) {
    override fun toString(): String = "Mirror(index=$index, hash=$hash, size=$size, parity=$parity, token=${maskSecret(token)}, healthy=$healthy, farmer=$farmer, url=$url, operation=$operation)"
}

@Serializable
data class BridgeShard(
    val index: Int = 0,
    val hash: String = "",
    val url: String = "", // presigned download URL
)

@Serializable
data class BridgeFileInfo(
    val bucket: String,
    val mimetype: String = "",
    val filename: String = "",
    val frame: String = "",
    val size: Long = 0,
    val id: String,
    val index: String, // 64-char hex — the encryption index
    val shards: List<BridgeShard> = emptyList(),
)

@Serializable
data class UploadDescriptor(
    val index: Int = 0,
    val uuid: String,
    val url: String? = null,
        // A multipart session answers ONE descriptor with a presigned PUT URL per part in `urls` and the upload id; `url` is
        // the single-part form.
    val urls: List<String> = emptyList(),
    @kotlinx.serialization.SerialName("UploadId") val uploadId: String? = null,
)

@Serializable
data class StartUploadResponse(
    val uploads: List<UploadDescriptor>,
)

@Serializable
data class ShardMeta(
    val hash: String,
    val uuid: String,
)

// The multipart finish echoes the upload id and the parts (1-based numbers, the server's ETag), with the bridge's
// capitalised keys.
@Serializable
data class MultipartPart(
    @kotlinx.serialization.SerialName("PartNumber") val partNumber: Int,
    @kotlinx.serialization.SerialName("ETag") val etag: String,
)

@Serializable
data class MultipartShardMeta(
    val uuid: String,
    val hash: String,
    @kotlinx.serialization.SerialName("UploadId") val uploadId: String,
    val parts: List<MultipartPart>,
)

@Serializable
data class FinishMultipartUploadRequest(
    val index: String, // 64-char hex
    val shards: List<MultipartShardMeta>,
)

@Serializable
data class FinishUploadRequest(
    val index: String, // 64-char hex
    val shards: List<ShardMeta>,
)

@Serializable
data class BucketEntry(
    val id: String, // fileId for drive registration
    val index: String = "",
    val bucket: String = "",
    val name: String = "",
)
