package org.krost.unidrive.internxt.model

import kotlinx.serialization.Serializable
import kotlinx.serialization.Transient
import java.time.Instant

@Serializable
data class InternxtFolder(
    val id: Long = 0,
    val uuid: String,
    val name: String? = null,
    val plainName: String? = null,
    val type: String? = null,
        // Null is the top of a tree (the server's rule), sent explicitly with a null parentUuid. parentUuid builds the path.
    val parentId: Long? = null,
    val parentUuid: String? = null,
    val bucket: String? = null,
    val encryptVersion: String? = null,
    val status: String = "EXISTS",
    val size: Long = 0,
    val creationTime: String? = null,
    val modificationTime: String? = null,
    val createdAt: String? = null,
    val updatedAt: String? = null,
    val removed: Boolean = false,
    val deleted: Boolean = false,
) {
        // Parsed eagerly, for the hot delta() loop.
    @Transient
    val creationInstant: Instant? = tryParseInternxtInstant(creationTime)

    @Transient
    val modificationInstant: Instant? = tryParseInternxtInstant(modificationTime)
}

// One entry of `GET /backup/deviceAsFolder`: the device's folder ([uuid], the top of its tree) and a few device fields.
// [plainName] is a host name, never logged; a device folder of an old desktop app has only an encrypted `name`.
@Serializable
data class BackupDevice(
    val uuid: String,
    val plainName: String? = null,
    val status: String? = null,
    val removed: Boolean = false,
    val deleted: Boolean = false,
    val hasBackups: Boolean? = null,
) {
        // As the desktop app: live, not removed or deleted, with something backed up. An absent field does not hide it.
    val shown: Boolean get() = !removed && !deleted && (status == null || status == "EXISTS") && hasBackups != false
}

