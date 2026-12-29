package org.krost.unidrive.testing

import org.krost.unidrive.CloudProvider

/** How the scripted content host of a resume contract answers a ranged request (#47 item 2, #9). */
enum class RangeReply {
    /** 206 with the rest of the object and a `Content-Range` from the asked offset to the last byte. */
    HONOUR,

    /** 200 with the whole object: a host that ignores Range. */
    WHOLE_BODY,

    /** 206 with the whole object and `Content-Range: bytes 0-<last>/<size>`: a range that starts elsewhere. */
    WRONG_START,

    /** 206 from the asked offset whose `Content-Range` (and body) end one byte before the last: a short range. */
    SHORT_END,
}

/** One answer of the scripted content host: with a [reset] the body breaks (a connection reset) once [StagedReset.sendUntilStaged] returned. */
class ScriptedAnswer(
    val status: Int,
    val contentLength: Long,
    val contentRange: String?,
    val body: ByteArray,
    val reset: StagedReset? = null,
)

/**
 * The content host of a resume contract, independent of the transport: each provider module turns a [ScriptedAnswer]
 * into a response of its own fake. The first request's body breaks after at most [breakAt] bytes, as soon as the partial
 * file holds some ([StagedReset]; its announced length is the whole object), so a test takes the offset of the retry from
 * [stagedAtRequest] and never from [breakAt]; every later request is answered by [reply] when it carries `Range`, and with the whole object when not.
 * [content] is what the host stores (Internxt: the ciphertext), so a Range offset is an offset into it.
 */
class ResumeScript(
    private val content: ByteArray,
    val breakAt: Int,
    private val reply: RangeReply,
) {
    /** The `Range` header of each content request, in order (null: none). */
    val ranges: MutableList<String?> = mutableListOf()

    /** What the suite measures of the staged partial when a request arrives; recorded per request in [stagedAtRequest]. */
    var stagedBytes: () -> Long? = { null }

    /** The bytes the staged partial held when each content request arrived (null: no partial). */
    val stagedAtRequest: MutableList<Long?> = mutableListOf()

    private val reset = StagedReset { stagedBytes() ?: 0L }

    fun answer(range: String?): ScriptedAnswer {
        reset.check()
        val n = ranges.size
        ranges += range
        stagedAtRequest += stagedBytes()
        val size = content.size
        if (n == 0) {
            return ScriptedAnswer(200, size.toLong(), null, content.copyOfRange(0, breakAt), reset)
        }
        val from = range?.removePrefix("bytes=")?.removeSuffix("-")?.toIntOrNull() ?: return whole()
        return when (reply) {
            RangeReply.HONOUR -> partial(from, size - 1)
            RangeReply.WHOLE_BODY -> whole()
            RangeReply.WRONG_START -> partial(0, size - 1)
            RangeReply.SHORT_END -> partial(from, size - 2)
        }
    }

    private fun whole() = ScriptedAnswer(200, content.size.toLong(), null, content.copyOf())

    private fun partial(
        from: Int,
        last: Int,
    ) = ScriptedAnswer(206, (last - from + 1).toLong(), "bytes $from-$last/${content.size}", content.copyOfRange(from, last + 1))
}

/** A provider wired to a [ResumeScript]: download the item [remoteId] names (at [remotePath]) and expect [expected] (the plaintext, for an encrypting provider). */
class ResumeBackend(
    val provider: CloudProvider,
    val remoteId: String,
    val remotePath: String,
    val expected: ByteArray,
    val script: ResumeScript,
)
