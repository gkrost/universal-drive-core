package org.krost.unidrive.io

import java.io.IOException
import java.lang.foreign.Arena
import java.lang.foreign.FunctionDescriptor
import java.lang.foreign.Linker
import java.lang.foreign.MemoryLayout
import java.lang.foreign.SymbolLookup
import java.lang.foreign.ValueLayout
import java.nio.charset.StandardCharsets
import java.nio.file.Path

/**
 * Whether a name is there, asked with one `GetFileAttributesW` and its last error (gkrost/universal-drive-core#1172).
 *
 * The JDK has no cheap question for this on Windows: `File.exists` folds "not there" and "may not be read" into one
 * false, a `java.nio.file.Files` read of a missing name constructs two exceptions, and `Files.isExecutable` on the
 * folder reads its ACL (`GetFileSecurity` twice, a token copy and an `AccessCheck`). The error code tells the cases
 * apart: Windows answers a name that does not exist with "file not found" or "path not found" even in a folder whose
 * listing is denied, and an existing name it may not read with "access denied".
 */
object WindowsPathPresence {
    enum class Answer {
        /** The name is there (a file, a folder, a link of either kind). */
        PRESENT,

        /** Neither the name nor, possibly, a folder on its way is there, or Windows cannot spell it (it cannot be there). */
        ABSENT,

        /** Windows answered another error: the name may be there but not to be read (access denied), or a share did not answer. */
        OTHER,

        /** Windows could not be asked (no native access): the caller asks its own way. */
        UNASKED,
    }

    private const val INVALID_FILE_ATTRIBUTES = -1
    private const val ERROR_FILE_NOT_FOUND = 2
    private const val ERROR_PATH_NOT_FOUND = 3
    private const val ERROR_INVALID_NAME = 123
    private const val ERROR_BAD_PATHNAME = 161
    private const val ERROR_DIRECTORY = 267

    private val linker by lazy { Linker.nativeLinker() }
    private val callState by lazy { Linker.Option.captureStateLayout() }
    private val lastErrorOffset by lazy { callState.byteOffset(MemoryLayout.PathElement.groupElement("GetLastError")) }
    private val getFileAttributes by lazy {
        val kernel32 = SymbolLookup.libraryLookup("kernel32", Arena.global())
        linker.downcallHandle(
            kernel32.find("GetFileAttributesW").orElseThrow { IOException("GetFileAttributesW not found") },
            FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS),
            Linker.Option.captureCallState("GetLastError"),
        )
    }

    /** What Windows answers for [path]; never throws. */
    fun of(path: Path): Answer =
        runCatching {
            Arena.ofConfined().use { arena ->
                val state = arena.allocate(callState)
                val name = arena.allocateFrom(WindowsSecurity.win32Path(path), StandardCharsets.UTF_16LE)
                val attributes = getFileAttributes.invoke(state, name) as Int
                if (attributes != INVALID_FILE_ATTRIBUTES) Answer.PRESENT else answerFor(state.get(ValueLayout.JAVA_INT, lastErrorOffset))
            }
        }.getOrDefault(Answer.UNASKED)

    internal fun answerFor(lastError: Int): Answer =
        when (lastError) {
            ERROR_FILE_NOT_FOUND, ERROR_PATH_NOT_FOUND, ERROR_INVALID_NAME, ERROR_BAD_PATHNAME, ERROR_DIRECTORY -> Answer.ABSENT
            else -> Answer.OTHER
        }
}
