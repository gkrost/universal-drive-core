package org.krost.unidrive.cli

import org.krost.unidrive.testing.TestScratch
import org.krost.unidrive.xtra.XtraHybridKeyStore
import picocli.CommandLine
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class XtraPqCliTest {
    private val pass = "pq-cli-passphrase-1005"
    private val newPass = "pq-cli-new-pass-2006"
    private lateinit var dir: Path
    private lateinit var backup: Path
    private val originalOut = System.out
    private val originalErr = System.err
    private val out = ByteArrayOutputStream()
    private val err = ByteArrayOutputStream()

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("xtra-pq-cli")
        backup = Files.createDirectories(dir.resolve("backup"))
        Files.writeString(
            dir.resolve("config.toml"),
            """
            default_profile = "work"

            [providers.work]
            type = "localfs"
            sync_root = "${dir.resolve("root").toString().replace('\\', '/')}"
            root_path = "${dir.resolve("remote").toString().replace('\\', '/')}"
            """.trimIndent() + "\n",
        )
    }

    @AfterTest
    fun tearDown() {
        System.setOut(originalOut)
        System.setErr(originalErr)
        dir.toFile().deleteRecursively()
    }

    private fun run(
        vararg args: String,
        configDir: Path = dir,
        answer: String = pass,
    ): Int {
        out.reset()
        err.reset()
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        System.setErr(PrintStream(err, true, Charsets.UTF_8))
        val main =
            Main().also { m ->
                m.passphraseSourcesFactory = {
                    PassphraseSources(
                        env = { null },
                        consolePresent = { true },
                        consoleRead = { answer.toCharArray() },
                    )
                }
            }
        val code = CommandLine(main).execute("-c", configDir.toString(), *args)
        System.out.flush()
        System.err.flush()
        return code
    }

    @Test
    fun `init export-key and import-key round-trip for aes-gcm-pq`() {
        assertEquals(0, run("xtra", "init", "--algorithm", "aes-gcm-pq"), err.toString(Charsets.UTF_8))
        val keyPath = dir.resolve("xtra-pq.key")
        assertTrue(Files.exists(keyPath))
        assertTrue(xtraKeyFileOpens(XtraAlgorithm.AES_GCM_PQ, dir, pass.toCharArray()))
        assertFalse(xtraKeyFileOpens(XtraAlgorithm.AES_GCM_PQ, dir, "wrong-passphrase".toCharArray()))

        assertEquals(0, run("xtra", "export-key", "--output", backup.toString()), err.toString(Charsets.UTF_8))
        val exported = backup.resolve("xtra-pq.key")
        assertContentEquals(Files.readAllBytes(keyPath), Files.readAllBytes(exported))

        val dest = Files.createDirectories(dir.resolve("second-install"))
        assertEquals(0, run("xtra", "import-key", "--input", backup.toString(), configDir = dest), err.toString(Charsets.UTF_8))
        assertContentEquals(Files.readAllBytes(keyPath), Files.readAllBytes(dest.resolve("xtra-pq.key")))
    }

    @Test
    fun `change-passphrase rewraps xtra-pq_key under the new passphrase`() {
        val keyPath = dir.resolve("xtra-pq.key")
        XtraHybridKeyStore(keyPath).generate(pass.toCharArray())

        val cmd = XtraChangePassphraseCommand()
        val xtra = XtraCommand().also { it.parent = Main() }
        cmd.xtraCmd = xtra
        cmd.algorithmName = "aes-gcm-pq"
        val answers = ArrayDeque(listOf(pass, newPass, newPass))
        cmd.consoleSource = {
            object : WizardConsole {
                override fun readLine(): String? = null

                override fun readPassword(prompt: String): CharArray? = answers.removeFirstOrNull()?.toCharArray()
            }
        }
        val main = Main().also { m ->
            CommandLine(m).parseArgs("-c", dir.toString())
        }
        xtra.parent = main
        assertEquals(0, cmd.call())

        assertFalse(xtraKeyFileOpens(XtraAlgorithm.AES_GCM_PQ, dir, pass.toCharArray()))
        assertTrue(xtraKeyFileOpens(XtraAlgorithm.AES_GCM_PQ, dir, newPass.toCharArray()))
    }

    @Test
    fun `importAlgorithmOf recognizes xtra-pq_key and refuses header mismatch or ambiguity`() {
        val pqOnly = Files.createDirectories(dir.resolve("pq-only"))
        XtraHybridKeyStore(pqOnly.resolve("xtra-pq.key")).generate(pass.toCharArray())
        assertEquals(XtraAlgorithm.AES_GCM_PQ, importAlgorithmOf(pqOnly))

        val badMagic = Files.createDirectories(dir.resolve("pq-bad"))
        Files.write(badMagic.resolve("xtra-pq.key"), "NOPE".toByteArray(Charsets.US_ASCII) + ByteArray(64))
        assertNull(importAlgorithmOf(badMagic))

        val both = Files.createDirectories(dir.resolve("pq-and-sym"))
        XtraHybridKeyStore(both.resolve("xtra-pq.key")).generate(pass.toCharArray())
        Files.write(both.resolve("xtra-sym.key"), "XSYM".toByteArray(Charsets.US_ASCII) + ByteArray(64))
        assertNull(importAlgorithmOf(both))
    }
}
