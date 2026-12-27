package org.krost.unidrive.cli

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.ProcessLock
import org.krost.unidrive.sync.ProfileDiskName
import org.krost.unidrive.testing.TestScratch
import java.io.File
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.util.Collections
import java.util.concurrent.TimeUnit
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * The harness of the mount-verb tests (#1450, [MountGetFreeTest], [MountPinUnpinTest]): the CLI as a subprocess, pointed
 * by `UNIDRIVE_IPC_DIR` at a socket folder in the scratch folder, and a stand-in daemon in this JVM (a real [IpcServer]
 * with the profile's tokens, holding the profile lock as a daemon), or a real `daemon run`.
 */
internal class MountRun(val exit: Int, val output: String)

internal class MountAsked(val verb: String, val scope: String?, val path: String?)

internal class MountFixture(val scratch: Path, val name: String = "mgf${ProcessHandle.current().pid() % 100000}") {
    val configDir: Path = Files.createDirectories(scratch.resolve("config"))
    val profileDir: Path = Files.createDirectories(configDir.resolve(name))
    val remote: Path = Files.createDirectories(scratch.resolve("remote"))
    val syncRoot: Path = Files.createDirectories(scratch.resolve("sync-root"))
    val ipcDir: Path =
        Files.createDirectories(scratch.resolve("ipc")).also { dir ->
            // Owner-only, as the CLI requires of a UNIDRIVE_IPC_DIR folder.
            if (File.separatorChar == '/') Files.setPosixFilePermissions(dir, java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))
        }
    val tmp: Path = Files.createDirectories(scratch.resolve("t"))
    val home: Path = Files.createDirectories(scratch.resolve("home"))

    // The name the CLI looks for: measured against the CLI's own temp dir ([tmp]), hashed when that path is too long (#1600).
    val socket: Path =
        ProfileDiskName.legacySocketDirectory(tmp, windows = File.separatorChar == '\\').let { nameDir ->
            ipcDir.resolve(FrozenNames.IPC_SOCKET_PREFIX + ProfileDiskName.canonicalDiskName(name, nameDir) + FrozenNames.IPC_SOCKET_SUFFIX)
        }

    init {
        Files.writeString(
            configDir.resolve("config.toml"),
            """
            [providers.$name]
            type = "localfs"
            mode = "mount"
            sync_root = "${mountToml(syncRoot)}"
            root_path = "${mountToml(remote)}"
            exclude_patterns = ["*.tmp"]
            """.trimIndent() + "\n",
        )
    }

    fun cli(vararg args: String): ProcessBuilder {
        val builder =
            ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED",
                "-Djava.io.tmpdir=$tmp",
                "-Duser.home=$home",
                "-jar", System.getProperty("unidrive.runtime.test.jar"),
                "-c", configDir.toString(), "-p", name, *args,
            )
        val env = builder.environment()
        env.keys.removeIf { it.startsWith("UNIDRIVE_") || it.startsWith("XDG_") }
        env["UNIDRIVE_IPC_DIR"] = ipcDir.toString()
        env["HOME"] = home.toString()
        env["XDG_CACHE_HOME"] = Files.createDirectories(scratch.resolve("cache")).toString()
        env["XDG_DATA_HOME"] = Files.createDirectories(scratch.resolve("data")).toString()
        env["TMPDIR"] = tmp.toString()
        return builder
    }

    fun run(vararg args: String): MountRun {
        val process = cli(*args).redirectErrorStream(true).start()
        if (!process.waitFor(120, TimeUnit.SECONDS)) {
            process.destroyForcibly()
            fail("`unidrive ${args.joinToString(" ")}` did not terminate")
        }
        return MountRun(process.exitValue(), process.inputStream.bufferedReader().readText())
    }

    /**
     * A real `daemon run` of the profile, once its stdout says it is ready (at most [READY_TIMEOUT_S]). Its output is
     * drained on a thread of its own for as long as it runs, so a full pipe never blocks it.
     */
    fun startRealDaemon(): Process {
        val daemon = cli("daemon", "run", "--poll-interval", "0").redirectErrorStream(true).start()
        val lines = java.util.concurrent.LinkedBlockingQueue<String>()
        Thread {
            daemon.inputStream.bufferedReader().useLines { all -> all.forEach { lines.add(it) } }
            lines.add(END_OF_OUTPUT)
        }.apply { isDaemon = true }.start()
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(READY_TIMEOUT_S)
        while (true) {
            val line = lines.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)
            if (line == null || line == END_OF_OUTPUT) {
                daemon.destroyForcibly()
                fail(if (line == null) "daemon run was not ready within ${READY_TIMEOUT_S}s" else "daemon run ended before it was ready")
            }
            if (line.startsWith("daemon ready, pid ")) return daemon
        }
    }
}

internal fun withMountFixture(name: String? = null, body: (MountFixture) -> Unit) {
    // A short base: an AF_UNIX path holds about 100 bytes, and the test JVM's tmpdir is deep.
    val scratch = TestScratch.directory(if (File.separatorChar == '\\') Path.of(System.getProperty("java.io.tmpdir")) else Path.of("/tmp"), "mgf")
    try {
        body(if (name == null) MountFixture(scratch) else MountFixture(scratch, name))
    } finally {
        runCatching { scratch.toFile().deleteRecursively() }
    }
}

/**
 * A stand-in daemon: holds the profile lock as a daemon, answers `daemon.status` like one, and answers the
 * hydration verbs from [replies] (verb to a function of the request's path). Every hydration request is recorded.
 */
internal fun MountFixture.withStandIn(
    replies: Map<String, (String?) -> String>,
    afterIssue: () -> Unit = {},
    body: (List<MountAsked>) -> Unit,
) {
    val lock = ProcessLock(profileDir.resolve(".lock"))
    assertTrue(lock.tryLock(ProcessLock.Mode.DAEMON))
    val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    val server = IpcServer(socketPath = socket, auth = IpcAuth.issue(profileDir, name, "test-engine"))
    afterIssue()
    val asked = Collections.synchronizedList(mutableListOf<MountAsked>())
    server.registerHandler("daemon.status") { _, _ -> """{"ok":true,"protocol_version":2}""" }
    for ((verb, reply) in replies) {
        server.registerHandler(verb) { conn, json ->
            val path = Json.parseToJsonElement(json).jsonObject.let { (it["path"] ?: it["prefix"] ?: it["pattern"])?.jsonPrimitive?.content }
            asked += MountAsked(verb, server.scopeOf(conn), path)
            reply(path)
        }
    }
    try {
        server.start(scope)
        body(asked)
    } finally {
        server.close()
        scope.cancel()
        lock.unlock()
    }
}

internal fun fileEntry(path: String, excluded: Boolean = false) =
    """{"path":"$path","size":5,"mtime_ms":1,"folder":false,"hydrated":false${if (excluded) ",\"excluded\":true" else ""}}"""

internal fun folderEntry(path: String) = """{"path":"$path","size":0,"mtime_ms":1,"folder":true,"hydrated":false}"""

internal fun statReplies(entries: Map<String, String>): (String?) -> String = { path ->
    entries[path]?.let { """{"ok":true,"entry":$it}""" } ?: """{"ok":false,"error":"unknown_path"}"""
}

internal val okReply: (String?) -> String = { """{"ok":true}""" }

/** `hydration.stat` of [path] from the profile's daemon, as the reply line. */
internal fun MountFixture.statOf(path: String): String =
    IpcAuthClient.connect(IpcEndpoint(socket, profileDir, name), IpcAuth.Scope.READ).use { channel ->
        channel.write(ByteBuffer.wrap(("""{"verb":"hydration.stat","path":"$path"}""" + "\n").toByteArray()))
        val reply = StringBuilder()
        val buf = ByteBuffer.allocate(8192)
        while (!reply.contains('\n')) {
            buf.clear()
            if (channel.read(buf) <= 0) break
            reply.append(String(buf.array(), 0, buf.position()))
        }
        reply.toString().substringBefore('\n')
    }

internal fun MountFixture.stopDaemon() {
    val stop = cli("daemon", "stop").redirectErrorStream(true).start()
    if (!stop.waitFor(30, TimeUnit.SECONDS)) stop.destroyForcibly()
    // A daemon that did not stop is ended, and waited for, so no test leaves a process behind or deletes its folder under it.
    ProcessLock(profileDir.resolve(".lock")).readHolderInfo()?.pid?.let { pid ->
        ProcessHandle.of(pid).ifPresent { holder ->
            holder.destroyForcibly()
            runCatching { holder.onExit().get(30, TimeUnit.SECONDS) }
        }
    }
}

private const val READY_TIMEOUT_S = 60L
private const val END_OF_OUTPUT = "\u0000end"


internal fun mountToml(p: Path) = p.toAbsolutePath().toString().replace('\\', '/')
