package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.hydration.PauseGate
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import org.slf4j.LoggerFactory

/**
 * gkrost/unidrive-cli#1083: a provider's push channel is closed while the daemon is paused and reopened on resume, so a
 * paused account does not keep reconnecting to an endpoint nobody listens to. The channel is best effort: a failure here
 * leaves the poll, as a channel that cannot start does.
 */
internal object RemoteChangeChannelPause {
    private val log = LoggerFactory.getLogger(RemoteChangeChannelPause::class.java)

    @Suppress("TooGenericExceptionCaught") // best effort: any failure leaves the poll
    fun attach(
        provider: CloudProvider,
        pause: PauseGate,
        scope: CoroutineScope,
    ) {
        // One worker takes the changes in order, so a quick pause and resume cannot overtake each other.
        val changes = Channel<Boolean>(Channel.UNLIMITED)
        scope.launch {
            for (paused in changes) {
                try {
                    provider.onRemoteChangePaused(paused)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    LogPath.warn(log, "the push channel did not follow the pause ({}: {})", e.nameAndStatus(), LogPath.atDebug(e.message))
                }
            }
        }
        pause.onPause { changes.trySend(true) }
        pause.onResume { changes.trySend(false) }
        // A pause that landed before the listeners were registered would otherwise leave the channel open.
        if (pause.isPaused) changes.trySend(true)
    }
}
