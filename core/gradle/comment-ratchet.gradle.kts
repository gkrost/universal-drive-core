// Comment ratchet (gkrost/universal-drive-core#1269): the comment lines of a module may not grow.
//
//   commentRatchet        the gate task (`check` depends on it). Fails when
//                           - a module's comment lines exceed its baseline value,
//                           - a module with comments is not in the baseline (a new module is a new entry, recorded
//                             deliberately),
//                           - with -PcommentRatchetBase=<git ref>: a module has more comment lines than at the ref, or a
//                             baseline value is higher than the ref's or added (the baseline only goes down). CI passes
//                             the commit the pull request merges into; locally pass `git merge-base HEAD origin/main`.
//                             The ref's counts judge a change by what it adds itself, so the slack a cleanup left under
//                             the baseline cannot be spent twice by changes that each pass alone. A module that gained
//                             is a move, not a gain, when the total over all modules did not grow and its entry is its
//                             count or one the change did not raise. A ref git cannot
//                             resolve fails; a ref without a baseline (before the ratchet) skips only that comparison.
//                         A module under its baseline passes and says so: lower the baseline with commentRatchetLower.
//   commentRatchetLower   rewrites config/comment-ratchet/baseline.txt DOWN only: lowers every value that shrank,
//                         never raises or adds one.
//   commentRatchetRecord  seeds the baseline: adds the modules it lacks at their current count, keeps the smaller of
//                         a recorded and the current value.
//
// The count and the check are `scripts/dev/strip-kotlin-comments.py` (--stats, --check; tests beside it): the physical
// lines of a module's main sources that a // or /* */ comment touches. A cleanup PR that removes comments lowers it; the
// policy is docs/audits/comment-density.md. Needs python3 (python on Windows) on the PATH, as the CI runners have.
val commentRatchetBaseline = layout.projectDirectory.file("config/comment-ratchet/baseline.txt").asFile
val commentRatchetScript = rootDir.parentFile.resolve("scripts/dev/strip-kotlin-comments.py")

fun commentRatchetParse(text: String): Map<String, Int> =
    text.lineSequence().map { it.trim() }.filter { it.isNotEmpty() && !it.startsWith("#") }.associate {
        val at = it.lastIndexOf(' ')
        it.substring(0, at).trim() to it.substring(at + 1).toInt()
    }.toSortedMap()

val commentRatchetPython: List<String> by lazy {
    // A Windows "python3" App Execution Alias stub exits non-zero without running anything: try the next name. Probed
    // apart from the script, so that the script's own failure is reported as such and not as a missing python.
    listOf(listOf("python3"), listOf("python"), listOf("py", "-3")).firstOrNull { python ->
        try {
            val proc = ProcessBuilder(python + listOf("-I", "-c", "pass")).redirectErrorStream(true).start()
            proc.inputStream.readAllBytes()
            proc.waitFor() == 0
        } catch (_: java.io.IOException) {
            false
        }
    } ?: throw GradleException("commentRatchet: no working python3 found (tried python3, python, py -3); the ratchet counts comments with ${commentRatchetScript.name}")
}

/** Runs the script with [args]; returns its exit code and its output (stdout and stderr). */
fun commentRatchetRun(args: List<String>): Pair<Int, String> {
    val proc = ProcessBuilder(commentRatchetPython + listOf("-I", commentRatchetScript.absolutePath) + args)
        .directory(projectDir).redirectErrorStream(true).start()
    val out = proc.inputStream.bufferedReader().readText()
    return proc.waitFor() to out.trimEnd()
}

fun commentRatchetMeasure(): Map<String, Int> {
    val (code, out) = commentRatchetRun(listOf("--stats", projectDir.absolutePath))
    if (code != 0) throw GradleException("commentRatchet: ${commentRatchetScript.name} --stats failed (exit $code):\n$out")
    return commentRatchetParse(out)
}

fun commentRatchetWrite(values: Map<String, Int>) {
    val header = commentRatchetBaseline.readLines().takeWhile { it.startsWith("#") }
    commentRatchetBaseline.writeText((header + values.toSortedMap().map { "${it.key} ${it.value}" }).joinToString("\n") + "\n")
}

tasks.register("commentRatchet") {
    group = "verification"
    description = "Fails when a module's comment lines grow past config/comment-ratchet/baseline.txt, or past -PcommentRatchetBase."
    doLast {
        val baseRef = providers.gradleProperty("commentRatchetBase").orNull
        val args = listOf("--check", commentRatchetBaseline.absolutePath, projectDir.absolutePath) +
            (baseRef?.let { listOf("--base", it) } ?: emptyList())
        val (code, out) = commentRatchetRun(args)
        if (code != 0) throw GradleException(out)
        logger.lifecycle(out)
    }
}

tasks.register("commentRatchetRecord") {
    group = "verification"
    description = "Seeds config/comment-ratchet/baseline.txt: adds modules it lacks, keeps the smaller of recorded and current."
    doLast {
        val recorded = commentRatchetParse(commentRatchetBaseline.readText())
        val out = commentRatchetMeasure().mapValues { (k, v) -> recorded[k]?.let { minOf(it, v) } ?: v }
        commentRatchetWrite(out)
        logger.lifecycle("commentRatchetRecord: ${out.size} modules.")
    }
}

tasks.register("commentRatchetLower") {
    group = "verification"
    description = "Lowers config/comment-ratchet/baseline.txt to the current counts; never raises or adds an entry."
    doLast {
        val base = commentRatchetParse(commentRatchetBaseline.readText())
        val now = commentRatchetMeasure()
        commentRatchetWrite(base.mapValues { (k, v) -> minOf(v, now[k] ?: v) })
        logger.lifecycle("commentRatchetLower: ${base.size} modules.")
    }
}
