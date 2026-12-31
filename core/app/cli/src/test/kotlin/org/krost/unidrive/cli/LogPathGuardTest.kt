package org.krost.unidrive.cli

import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Keeps a WARN, ERROR or INFO call from naming a path in clear: a call in a main source file whose arguments (outside
 * the words of its string literals) mention an identifier with a path-like camelCase component (`path`, `dir`, `file`,
 * `folder`, `root`, `target` or `trigger`), or the bare word `name`, must pass the path through `LogPath`, or be listed
 * in `log-path-guard-baseline.txt`. The baseline holds the sites of today and only shrinks: a listed site that was
 * converted or removed must be taken out of the list.
 *
 * The same calls must not read an exception's `message` (or `localizedMessage`) outside `LogPath.atDebug(…)` or
 * `HistorySanitizer.message(…)`: a message can quote a path. Nor may they hand a throwable over whole (itself, its
 * cause or its `toString()`), which writes that message too: `LogPath.atDebug(e)` as the last argument of a `LogPath`
 * call keeps the trace at DEBUG. `log-message-guard-baseline.txt` holds the exceptions, each under a comment line that
 * gives its reason, and only shrinks too.
 */
class LogPathGuardTest {
    private val scratch = TestScratch.directory("log-path-guard")

    @Test
    fun `a new warn with a path argument fails the guard`() {
        val source =
            """
            class X {
                fun a() {
                    log.warn("x {}", path)
                    LogPath.error(log, "z {}", LogPath.hashed(remotePath), file)
                    log.error(
                        "y {}",
                        remotePath,
                    )
                    log.warn("inline ${'$'}{file.fileName} gone")
                    log.warn("short ${'$'}dir gone")
                    log.info("loaded {}", syncRoot)
                    log.info("watching {}", item.targetFolder)
                    log.warn("d {}", triggerPath)
                    log.warn("u {}", ROOT_DIR)
                    log.warn("a {}", URLPath)
                    log.warn("v {}", v2Folder)
                    log.warn("p {} {}", profile, pathless)
                }
            }
            """.trimIndent()
        val findings = scanFixture("m/src/main/kotlin/X.kt", source)
        assertEquals(
            listOf(
                "m/src/main/kotlin/X.kt|log.warn(\"x {}\", path)",
                "m/src/main/kotlin/X.kt|LogPath.error(log, \"z {}\", LogPath.hashed(remotePath), file)",
                "m/src/main/kotlin/X.kt|log.error( \"y {}\", remotePath, )",
                "m/src/main/kotlin/X.kt|log.warn(\"inline ${'$'}{file.fileName} gone\")",
                "m/src/main/kotlin/X.kt|log.warn(\"short ${'$'}dir gone\")",
                "m/src/main/kotlin/X.kt|log.info(\"loaded {}\", syncRoot)",
                "m/src/main/kotlin/X.kt|log.info(\"watching {}\", item.targetFolder)",
                "m/src/main/kotlin/X.kt|log.warn(\"d {}\", triggerPath)",
                "m/src/main/kotlin/X.kt|log.warn(\"u {}\", ROOT_DIR)",
                "m/src/main/kotlin/X.kt|log.warn(\"a {}\", URLPath)",
                "m/src/main/kotlin/X.kt|log.warn(\"v {}\", v2Folder)",
            ),
            findings,
        )
    }

    @Test
    fun `a call that converts its path or names none passes the guard`() {
        val source =
            """
            class X {
                fun a() {
                    log.warn("x {}", LogPath.of(path))
                    LogPath.warn(log, "x {} {}", LogPath.hashed(path), LogPath.atDebug(e.message))
                    LogPath.info(fileLog, "x {}", LogPath.hashed(remotePath))
                    log.warn("x {} -> {}", LogPath.of(path), LogPath.of(remotePath))
                    log.warn("folded {} in {}", LogPath.of(paths.fold("") { acc, path -> acc + path }), LogPath.of(dir))
                    log.warn("failed: {}", e.message)
                    log.warn("the path, name, file and dir words in a literal are only words")
                    // log.warn("x {}", path)
                    log.debug("x {}", path)
                    log.info("{} items under {}", count, LogPath.of(syncRoot))
                    log.info("paths, pathless and triggers are no components: {} {} {}", paths, pathless, triggers)
                    logWarn("x {}", path)
                }
            }
            """.trimIndent()
        assertEquals(emptyList(), scanFixture("m/src/main/kotlin/X.kt", source))
    }

    @Test
    fun `a call with one converted and one unconverted path argument fails the guard`() {
        val source =
            """
            class X {
                fun a() {
                    log.warn("x {} -> {}", LogPath.of(path), name)
                    log.error(
                        "y {} in {}",
                        LogPath.of(remotePath),
                        file,
                    )
                }
            }
            """.trimIndent()
        val findings = scanFixture("m/src/main/kotlin/X.kt", source)
        assertEquals(2, findings.size, findings.toString())
    }

    @Test
    fun `only main sources are scanned`() {
        val source = """log.warn("x {}", path)"""
        assertEquals(emptyList(), scanFixture("m/src/test/kotlin/XTest.kt", source))
        assertEquals(emptyList(), scanFixture("m/build/generated/src/main/kotlin/G.kt", source))
    }

    @Test
    fun `every site that names a path is listed in the baseline or converted`() {
        val unlisted = unlisted(scan(repositoryCore()), baseline())
        assertTrue(
            unlisted.isEmpty(),
            "WARN, ERROR and INFO calls that name a path in clear: pass it through LogPath.of(...) and log the clear path at DEBUG.\n" +
                unlisted.joinToString("\n"),
        )
    }

    @Test
    fun `the baseline lists no site that no longer exists`() {
        val stale = unlisted(baseline(), scan(repositoryCore()))
        assertTrue(stale.isEmpty(), "Remove from $PATH_BASELINE (converted or gone):\n" + stale.joinToString("\n"))
    }

    @Test
    fun `a log line that reads an exception message fails the guard`() {
        val source =
            """
            class X {
                fun a() {
                    log.warn("x {}", e.message)
                    log.error("y {}", e?.message ?: "none")
                    log.info("z {}", e.cause?.localizedMessage)
                    log.warn("inline ${'$'}{e.message} gone")
                    log.warn("lambda {}", failures.joinToString { it.message.orEmpty() })
                    LogPath.warn(log, "v {} {}", LogPath.hashed(path), e.message)
                    LogPath.error(log, "w {} {}", LogPath.atDebug(e.message), other.message)
                }
            }
            """.trimIndent()
        assertEquals(
            listOf(
                "m/src/main/kotlin/X.kt|log.warn(\"x {}\", e.message)",
                "m/src/main/kotlin/X.kt|log.error(\"y {}\", e?.message ?: \"none\")",
                "m/src/main/kotlin/X.kt|log.info(\"z {}\", e.cause?.localizedMessage)",
                "m/src/main/kotlin/X.kt|log.warn(\"inline ${'$'}{e.message} gone\")",
                "m/src/main/kotlin/X.kt|log.warn(\"lambda {}\", failures.joinToString { it.message.orEmpty() })",
                "m/src/main/kotlin/X.kt|LogPath.warn(log, \"v {} {}\", LogPath.hashed(path), e.message)",
                "m/src/main/kotlin/X.kt|LogPath.error(log, \"w {} {}\", LogPath.atDebug(e.message), other.message)",
            ),
            scanMessageFixture("m/src/main/kotlin/X.kt", source),
        )
    }

    @Test
    fun `a throwable handed whole to a log line fails the guard`() {
        val source =
            """
            class X {
                fun a() {
                    log.warn("x failed", e)
                    log.error("handler '@verb' threw", t)
                    log.info("@{items.size} rows, then {}", items.size, failure)
                    log.warn("v {}", e.toString())
                    log.warn("cause {}", e.cause)
                    log.warn("inline @e gone")
                    log.warn("close failed", it)
                    LogPath.warn(log, "walk {}", LogPath.hashed(path), LogPath.atDebug(e.message), e)
                }

                fun b() =
                    try {
                        run()
                    } catch (@Suppress("TooGenericExceptionCaught") boom: Exception) {
                        log.warn("x failed", boom)
                    }
            }
            """.trimIndent().replace('@', '$')
        val findings = scanMessageFixture("m/src/main/kotlin/X.kt", source)
        assertEquals(9, findings.size, findings.joinToString("\n"))
    }

    @Test
    fun `a throwable handed whole on a line of its own fails the guard`() {
        val source =
            """
            class X {
                fun a() {
                    log.warn(
                        "Skipping {} ({})",
                        id,
                        status,
                        e,
                    )
                    LogPath.warn(
                        log, "restore of {} failed",
                        LogPath.hashed(path),
                        e,
                    )
                }
            }
            """.trimIndent()
        assertEquals(
            listOf(
                "m/src/main/kotlin/X.kt|log.warn( \"Skipping {} ({})\", id, status, e, )",
                "m/src/main/kotlin/X.kt|LogPath.warn( log, \"restore of {} failed\", LogPath.hashed(path), e, )",
            ),
            scanMessageFixture("m/src/main/kotlin/X.kt", source),
        )
    }

    @Test
    fun `a throwable kept for debug or reduced to its class passes the guard`() {
        val source =
            """
            class X {
                fun a() {
                    LogPath.warn(log, "x failed ({})", e.nameAndStatus(), LogPath.atDebug(e))
                    LogPath.error(log, "x {} @{requestIdSuffix(e)}", e.javaClass.simpleName, LogPath.atDebug(e))
                    log.warn("x {} {} {}", e.statusCode, describe(cause), result.error?.length)
                    log.warn("e, it and the error are only words in a literal")
                    log.info("{} failures, first @{failures.firstOrNull { it.fatal }?.code}", failures.size)
                    log.debug("x failed", e)
                }
            }
            """.trimIndent().replace('@', '$')
        assertEquals(emptyList(), scanMessageFixture("m/src/main/kotlin/X.kt", source))
    }

    @Test
    fun `a message kept for debug or sanitized passes the guard`() {
        val source =
            """
            class X {
                fun a() {
                    LogPath.warn(log, "x {}", LogPath.atDebug(e.message ?: e.toString()))
                    LogPath.info(log, "x {}", LogPath.atDebug("${'$'}{e.message} (${'$'}{it.localizedMessage})"))
                    log.warn("x {}", HistorySanitizer.message(e.message))
                    log.warn("x {}", e.javaClass.simpleName)
                    log.warn("the word e.message in a literal is only words {}", record.messageId)
                    log.debug("x {}", e.message)
                    // log.warn("x {}", e.message)
                }
            }
            """.trimIndent()
        assertEquals(emptyList(), scanMessageFixture("m/src/main/kotlin/X.kt", source))
    }

    @Test
    fun `every site that logs an exception message is listed in the baseline or converted`() {
        val unlisted = unlisted(scanMessages(repositoryCore()), baseline(MESSAGE_BASELINE))
        assertTrue(
            unlisted.isEmpty(),
            "WARN, ERROR and INFO calls that log an exception message: log the class and pass the message through " +
                "LogPath.atDebug(...).\n" + unlisted.joinToString("\n"),
        )
    }

    @Test
    fun `the message baseline lists no site that no longer exists`() {
        val stale = unlisted(baseline(MESSAGE_BASELINE), scanMessages(repositoryCore()))
        assertTrue(stale.isEmpty(), "Remove from $MESSAGE_BASELINE (converted or gone):\n" + stale.joinToString("\n"))
    }

    @Test
    fun `every file a baseline names exists`() {
        for (name in listOf(PATH_BASELINE, MESSAGE_BASELINE)) {
            val gone = baseline(name).map { it.substringBefore('|') }.distinct().filterNot { Files.isRegularFile(repositoryCore().resolve(it)) }
            assertEquals(emptyList(), gone, "$name names files that moved or are gone: move their entries with them")
        }
    }

    @Test
    fun `every entry of the message baseline stands under a reason`() {
        var reason = false
        val bare =
            resource(MESSAGE_BASELINE).filter { line ->
                if (line.isBlank()) reason = false
                if (line.startsWith("#")) reason = true
                line.isNotBlank() && !reason
            }
        assertEquals(emptyList(), bare, "each block of entries needs a comment line above it that says why it may stay")
    }

    private fun scanFixture(
        relative: String,
        source: String,
    ): List<String> = scan(fixture(relative, source))

    private fun scanMessageFixture(
        relative: String,
        source: String,
    ): List<String> = scanMessages(fixture(relative, source))

    private fun fixture(
        relative: String,
        source: String,
    ): Path {
        val root = Files.createTempDirectory(scratch, "fixture")
        val file = root.resolve(relative)
        Files.createDirectories(file.parent)
        Files.writeString(file, source)
        return root
    }

    private fun unlisted(
        sites: List<String>,
        allowed: List<String>,
    ): List<String> {
        val remaining = allowed.groupingBy { it }.eachCount().toMutableMap()
        return sites.filter { site ->
            val left = remaining[site] ?: 0
            if (left > 0) remaining[site] = left - 1
            left == 0
        }
    }

    private fun baseline(name: String = PATH_BASELINE): List<String> =
        resource(name).filter { it.isNotBlank() && !it.startsWith("#") }

    private fun resource(name: String): List<String> =
        checkNotNull(javaClass.getResourceAsStream("/$name")) { "$name missing" }.bufferedReader().readLines()

    private fun repositoryCore(): Path {
        var d: Path? = Path.of(System.getProperty("user.dir")).toAbsolutePath()
        while (d != null) {
            if (Files.exists(d.resolve("settings.gradle.kts")) && Files.isDirectory(d.resolve("app"))) return d
            d = d.parent
        }
        error("core/ not found above ${System.getProperty("user.dir")}")
    }

    private fun scan(root: Path): List<String> = scanMain(root, ::findings)

    private fun scanMessages(root: Path): List<String> = scanMain(root, ::messageFindings)

    private fun scanMain(
        root: Path,
        findingsOf: (String, String) -> List<String>,
    ): List<String> =
        Files.walk(root).use { files ->
            files
                .filter { it.toString().endsWith(".kt") }
                .map { root.relativize(it).toString().replace('\\', '/') }
                .filter { "/src/main/" in "/$it" && "/build/" !in "/$it" }
                .toList()
        }.sorted().flatMap { relative ->
            findingsOf(relative, Files.readString(root.resolve(relative)))
        }

    // `LogPath.warn(log, format, ...)` (and error, info) is a call too: its arguments are checked like those of `log.warn`.
    private val callStart = Regex("""(?:\b\w*(?:[Ll]og|[Ll]ogger|LOG)|getLogger\([^)]*\)|\bLogPath)\.(warn|error|info)\(""")
    private val identifier = Regex("""\b[A-Za-z_][A-Za-z0-9_]*\b""")
    private val camelBoundary = Regex("""_|(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])""")
    private val pathComponents = setOf("path", "dir", "file", "folder", "root", "target", "trigger")

    private val messageRead = Regex("""\.\s*(?:message|localizedMessage)\b(?!\s*\()""")
    private val usualThrowable =
        listOf("e", "ex", "t", "th", "it", "err", "error", "cause", "failure", "exception", "throwable", "\\w*(?:Error|Exception|Failure|Cause|Throwable)")
    private val declaredThrowable =
        Regex("""catch\s*\((?:\s*@Suppress\([^)]*\))?\s*(\w+)\s*:|\b(\w+)\s*:\s*(?:[\w.]*\.)?\w*(?:Exception|Error|Throwable)\b|onFailure\s*\{\s*(\w+)\s*->""")
    private val sameThrowable = Regex("""!!|\??\.\s*(?:toString\(\)|cause\b)""")
    private val nested = Regex("""\([^()]*\)|\{[^{}]*\}""")
    private val safeCall = Regex("""\b(?:LogPath\.atDebug|HistorySanitizer\.message)\(""")

    // An identifier names a path when one of its camelCase components is path-like (`remotePath`, `syncRoot`,
    // `fileName`, `ROOT_DIR`), or it is the bare word `name`.
    private fun namesPath(argument: String): Boolean =
        identifier.findAll(argument).any { m ->
            m.value == "name" || m.value.split(camelBoundary).any { it.lowercase() in pathComponents }
        }

    // Entries are "<file>|<call with its white space collapsed>"; a call is one when an argument names a path that
    // the argument itself does not pass through LogPath, even if another argument is converted.
    private fun findings(
        relative: String,
        text: String,
    ): List<String> =
        calls(relative, text) { code, helper ->
            arguments(code).drop(if (helper) 1 else 0).any { argument -> namesPath(argument) && "LogPath." !in argument }
        }

    private fun messageFindings(
        relative: String,
        text: String,
    ): List<String> {
        val throwable = wholeThrowable(text)
        return calls(relative, text) { code, _ ->
            messageRead.containsMatchIn(withoutSafeCalls(code)) || throwable.containsMatchIn(withoutNested(code))
        }
    }

    // A throwable by name: the usual ones, and those the file declares in a catch, a parameter or an onFailure lambda.
    // Not one that is only read from (`e.statusCode`, `f(e)`, which [withoutNested] removes).
    private fun wholeThrowable(text: String): Regex {
        val names = (usualThrowable + declaredThrowable.findAll(text).map { m -> m.groupValues.drop(1).first { it.isNotEmpty() } }).distinct()
        return Regex("""(?<![\w.])(?:${names.joinToString("|")}|\w+\.(?:error|cause|failure|exception))(?![\w])(?!\s*(?:\?\.|\.|=[^=]|->|::|§))""")
    }

    // The code with `toString()` and `cause` read as the throwable itself, and what stands in parentheses or in a lambda reduced to `§`, so that
    // a call (`f§`) is told from a value.
    private fun withoutNested(code: String): String {
        var left = code.replace(sameThrowable, "")
        while (true) {
            val next = left.replace(nested, "§")
            if (next == left) return left
            left = next
        }
    }

    private fun calls(
        relative: String,
        text: String,
        isFinding: (code: String, helper: Boolean) -> Boolean,
    ): List<String> =
        callStart.findAll(text).mapNotNull { m ->
            val lineStart = text.lastIndexOf('\n', m.range.first) + 1
            if (text.substring(lineStart, m.range.first).trimStart().let { it.startsWith("*") || it.startsWith("//") }) return@mapNotNull null
            val (end, code) = callBody(text, m.range.last + 1)
            if (!isFinding(code, text.startsWith("LogPath.", m.range.first))) return@mapNotNull null
            "$relative|" + text.substring(m.range.first, end).replace(Regex("""\s+"""), " ")
        }.toList()

    // The code without the calls that may take a message, each cut out up to its matching ")".
    private fun withoutSafeCalls(code: String): String {
        val call = safeCall.find(code) ?: return code
        var depth = 1
        var end = call.range.last + 1
        while (end < code.length && depth > 0) {
            if (code[end] == '(') depth++
            if (code[end] == ')') depth--
            end++
        }
        return code.substring(0, call.range.first) + withoutSafeCalls(code.substring(end))
    }

    // The arguments of a call: its code split at the commas outside every nested call and lambda.
    private fun arguments(code: String): List<String> {
        val arguments = mutableListOf<String>()
        var start = 0
        var parens = 0
        var braces = 0
        code.forEachIndexed { index, c ->
            when (c) {
                '(' -> parens++
                ')' -> parens--
                '{' -> braces++
                '}' -> braces--
                ',' ->
                    if (parens == 0 && braces == 0) {
                        arguments += code.substring(start, index)
                        start = index + 1
                    }
            }
        }
        arguments += code.substring(start)
        return arguments
    }

    // The code of a call from just after its "(" to its matching ")": string text is left out, string templates are kept.
    private fun callBody(
        text: String,
        from: Int,
    ): Pair<Int, String> = CodeScan(text, from).run()

    private companion object {
        const val PATH_BASELINE = "log-path-guard-baseline.txt"
        const val MESSAGE_BASELINE = "log-message-guard-baseline.txt"
    }

    private class CodeScan(
        private val text: String,
        private var i: Int,
    ) {
        private val code = StringBuilder()
        private val stack = ArrayDeque<Char>()
        private var depth = 1

        fun run(): Pair<Int, String> {
            while (i < text.length) {
                val c = text[i]
                val inLiteral = stack.lastOrNull().let { it == 'S' || it == 'R' }
                if (inLiteral) literal(c) else if (code(c)) return (i + 1) to code.toString()
                i++
            }
            return text.length to code.toString()
        }

        private fun literal(c: Char) {
            val raw = stack.last() == 'R'
            when {
                !raw && c == '\\' -> i++
                !raw && c == '"' -> stack.removeLast()
                raw && text.startsWith("\"\"\"", i) -> {
                    stack.removeLast()
                    i += 2
                }
                c == '$' && text.startsWith("{", i + 1) -> {
                    stack.addLast('{')
                    code.append(' ')
                    i++
                }
                c == '$' && i + 1 < text.length && text[i + 1].isLetter() -> {
                    var j = i + 1
                    while (j < text.length && (text[j].isLetterOrDigit() || text[j] == '_')) j++
                    code.append(' ').append(text, i + 1, j).append(' ')
                    i = j - 1
                }
            }
        }

        // True when the call's closing parenthesis is at the current position.
        private fun code(c: Char): Boolean {
            when (c) {
                '"' -> openString()
                '\'' -> skipCharLiteral()
                '{' -> {
                    stack.addLast('{')
                    code.append(c)
                }
                '}' -> {
                    if (stack.isNotEmpty()) stack.removeLast()
                    code.append('}')
                }
                else -> {
                    if (c == '(') depth++
                    if (c == ')') depth--
                    if (depth == 0 && stack.isEmpty()) return true
                    code.append(c)
                }
            }
            return false
        }

        private fun openString() {
            if (text.startsWith("\"\"\"", i)) {
                stack.addLast('R')
                i += 2
            } else {
                stack.addLast('S')
            }
        }

        private fun skipCharLiteral() {
            val close = text.indexOf('\'', if (text.startsWith("\\", i + 1)) i + 3 else i + 2)
            if (close >= 0) i = close
        }
    }
}
