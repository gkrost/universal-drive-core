package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.sync.HashVerifier
import org.krost.unidrive.sync.RowHashProof
import org.slf4j.Logger
import java.nio.file.Files
import java.nio.file.Path

/**
 * Whether an item at the path of a never-uploaded row holds the bytes of its cache copy: the row's own upload that
 * landed unrecorded (a "ghost"), not another device's file.
 *
 * Size first, then content where both sides have it (the item's hash, or for a hashless provider its stored-object
 * proof). What cannot be compared decides nothing. A row without a cache copy had an empty upload. With `strict` (the
 * create was refused as name-taken, so only proof counts) "cannot compare" and "no copy" mean not the same.
 */
internal object GhostMatch {
    @Suppress("TooGenericExceptionCaught") // whatever the provider's proof throws, it proved nothing: size decides unless strict
    suspend fun holdsCacheBytes(
        provider: CloudProvider,
        item: CloudItem,
        cache: Path,
        remotePath: String,
        log: Logger,
        strict: Boolean = false,
    ): Boolean {
        // In line, as rename and unlink move and delete their copies.
        val size = if (Files.isRegularFile(cache)) Files.size(cache) else null
        if (item.size != (size ?: 0L)) return false
        if (size == null) return !strict
        val algorithm = provider.hashAlgorithm()
        if (algorithm != null) {
            val hash = item.hash?.takeIf { it.isNotEmpty() }
            if (hash != null) {
                return RowHashProof.prove(cache, hash, algorithm)?.same
                    ?: if (strict) HashVerifier.compare(cache, hash, algorithm) == true else HashVerifier.verify(cache, hash, algorithm)
            }
        }
        val proof =
            try {
                provider.contentMatchesLocal(item.id, remotePath, cache)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // Class name only: a message may carry a URL or id.
                log.debug("the stored object at {} could not be compared with its cache copy: {}", remotePath, e.javaClass.simpleName)
                null
            }
        if (proof?.same == true && item.version != null) {
            // The provider may prove a later object than the one the refusal found.
            val now = try {
                provider.getMetadata(remotePath)
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                return false
            }
            if (now.id != item.id || now.version != item.version || now.size != item.size) return false
        }
        return proof?.same ?: !strict
    }
}
