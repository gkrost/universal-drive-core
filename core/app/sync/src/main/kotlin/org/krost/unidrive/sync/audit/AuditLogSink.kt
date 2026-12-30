package org.krost.unidrive.sync.audit

import org.krost.unidrive.engine.AuditSink

internal fun AuditLog.asSink(): AuditSink {
    val audit = this
    return object : AuditSink {
        override fun emit(
            action: String,
            path: String,
            result: String,
            size: Long?,
            oldHash: String?,
            newHash: String?,
        ) = audit.emit(action = action, path = path, result = result, size = size, oldHash = oldHash, newHash = newHash)
    }
}
