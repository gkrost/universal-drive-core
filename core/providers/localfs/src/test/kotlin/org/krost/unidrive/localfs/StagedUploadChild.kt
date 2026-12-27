package org.krost.unidrive.localfs

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.UploadSource
import java.io.InputStream
import java.nio.file.Files
import java.nio.file.Path

private const val STAGED = "staged"

/** An engine process of its own that is in the middle of an upload to `/real.bin`: its staging file is half written. */
internal class StagedUploadChild(
    root: Path,
    profileDir: Path,
    reloadMidUpload: Boolean = false,
) : AutoCloseable {
    private val process: Process =
        ProcessBuilder(
            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
            "-cp",
            System.getProperty("java.class.path"),
            "org.krost.unidrive.localfs.StagedUploadChildKt",
            root.toString(),
            profileDir.toString(),
            reloadMidUpload.toString(),
        ).redirectError(ProcessBuilder.Redirect.INHERIT).start()

    /** The staging file, once the child holds it half written. */
    val staging: Path

    init {
        val reader = process.inputStream.bufferedReader()
        check(generateSequence { reader.readLine() }.any { it == STAGED }) { "the child ended before it staged a byte" }
        staging = Files.list(root).use { files -> files.filter { isUploadStagingName(it.fileName.toString()) }.toList() }.single()
    }

    /** What `kill -9` does: no cleanup of the child runs. */
    fun kill() {
        process.destroyForcibly().waitFor()
    }

    /** Lets the upload run to its end; the child's exit code. */
    fun finish(): Int {
        process.outputStream.use { it.write('\n'.code) }
        return process.waitFor()
    }

    override fun close() = kill()
}

fun main(args: Array<String>) {
    val (root, profileDir, reload) = args
    val provider = LocalFsProvider(Path.of(root), Path.of(profileDir).resolve(LocalFsProviderFactory.ROOT_SEEN_MARKER))
    val source =
        object : UploadSource {
            override val length = 4L
            override val modifiedMillis = 0L
            override val createdMillis: Long? = null
            override val resumeKey: String? = null
            override val localPath: Path? = null

            override fun ensureUnchanged() = Unit

            override fun open(offset: Long): InputStream =
                object : InputStream() {
                    private var sent = false

                    override fun read(): Int = throw UnsupportedOperationException()

                    override fun read(
                        b: ByteArray,
                        off: Int,
                        len: Int,
                    ): Int {
                        if (!sent) {
                            sent = true
                            "half".toByteArray().copyInto(b, off)
                            return 4
                        }
                        if (reload.toBoolean()) runBlocking { provider.reloadCredentials() }
                        println(STAGED)
                        System.`in`.read() // until the parent answers, dies or kills this process
                        return -1
                    }
                }
        }
    runBlocking {
        provider.authenticate()
        provider.upload(source, "/real.bin", null, null, null)
    }
}
