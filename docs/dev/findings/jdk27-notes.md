# JDK 27 notes (from the 2026-11-07 audits)

What the runtime audits found about JDK 27, what the build does on 27 today, and what is still
open. This closes the "JDK 27 notes" item of [gkrost/unidrive-cli#1028](https://github.com/gkrost/universal-drive-core/issues/1028)
(item 17, carried over from #444 finding 17).

The audits' full evidence lives in the issues, not in this repository: **#444** (runtime image and
startup, audit of 2026-11-07 at `d45d1c3c`, index **#446**) and **#456** (the JVM 25/27 +
duplication addendum at `b0746997`). The flag side continues **#34** (wave 2; the search harness
is #843, `scripts/dev/jvm-tune`). Every file and line below was re-read against `origin/main` at
`0b891030` on 2026-12-08; the pinned build-state claims in the second section are enforced by
`Jdk27NotesDocTest` (`:app:cli`), which fails when a claim stops holding.

## What the audits found

From **#444** (its numbering), the runtime-relevant findings:

- **5 — no CDS archive in the jlinked image, 6 — no AOT cache.** The packaged image had no
  `classes.jsa` and no AOT cache (JEP 483/514/515), so every CLI one-shot (`status`, `ls`, the
  autospawn probe) loaded and linked cold; the daemon only paid time-to-ready. Both are since
  done: the CDS archive in #497, the AOT cache with a CDS fallback in #619, the measuring tool
  (`scripts/dev/CdsBench.java`, per-variant flag files) in #655 — which is #456 item 3's fix.
- **7 — compact object headers (JEP 519).** A daemon-profile heap win (JEP 519 reports 10–20 %
  on object-heavy workloads, unmeasured here); refused as unrecognized on 24 and below without
  unlocking. Product on 25, default on 27 via JEP 534. Done in #783.
- **8 — idle heap return.** The daemon could sit at ~470 MB committed until a GC that never came;
  `-XX:G1PeriodicGCInterval` (JEP 346) fixes it. Done for the daemon and the `sync` watch
  launchers in #1189, on the measurement recorded in #1028 (RSS 649 MB forty minutes after an
  upload burst, 28.7 MB of heap actually in use).
- **9 — `--compress zip-9` start cost.** The jlink compression level is a size versus start-time
  trade that was never measured against `zip-6`/none. Still open (#1028 item 9).
- **10 — IPC transport on a fixed 4-thread pool.** The accept loop parks one platform thread
  forever; virtual threads are viable since JEP 491 (JDK 24) stopped `synchronized` from pinning.
  The audit's warning stands: do **not** move `Dispatchers.IO` to virtual threads — sqlite-jdbc
  JNI frames pin the carrier regardless. Still open (#1028 item 10).
- **15 — Ktor CIO's own TLS stack.** CIO did its own handshake with no TLS 1.3, so JDK TLS
  improvements (JEP 527 post-quantum hybrid key exchange in 27) never reached provider traffic.
  **Obsolete since #589**: the shipping engine is one shared OkHttp engine, which rides JSSE.
- **16 — sqlite-jdbc native extraction at first use.** A few ms and a temp-file write per start.
  #706 pins `org.sqlite.tmpdir` to `<config>/.sqlite-native`; nothing pre-extracts at install
  time. Open owner question: is #706 enough? (#1028 item 16.)
- **17 — JDK 27 items to evaluate.** JEP 534 (compact headers default on 27): covered by the
  bundled image, `-XX:-UseCompactObjectHeaders` is the escape hatch. JEP 523 (G1 default in all
  environments): removes the SerialGC fallback on small VMs, nothing to do. JEP 536 (JFR
  in-process redaction): recordings can carry command lines and environment — evaluated and
  **adopted** in #522/#785 (below). Bytecode 27: not a goal — run on 27, target lower, as the
  build already does.

From **#456** (the addendum), the JDK-train items:

- **1 — the detekt launcher's JDK 21 pin was unnecessary.** detekt-cli 1.23.8 runs clean on 25,
  26 and 27 (the four-part-version crash, detekt#8980, hits only the in-process plugin). Since
  applied: detekt runs as a plain process on the compile toolchain (25) (`core/build.gradle.kts`,
  the detekt block), and CI's `detekt.yml` sets up JDK 25.
- **2 — `jdk.crypto.ec` in the jlink module list.** An empty shell deprecated for removal since
  JDK 22 (SunEC lives in `java.base` since 22); a later runtime JDK removing it would fail the
  jlink. Removed, with the reason recorded at `core/app/cli/build.gradle.kts:55-59`.
- **3 — `CdsBench` could not measure what #444 proposed.** Fixed in #655: per-variant JVM flag
  files, the production `jvm-flags.txt` read from beside the jar, readiness from the daemon log
  instead of an unauthenticated wire probe.

From the index **#446** modern-JDK summary: HexFormat, NIO, ProcessHandle, Unix-domain socket
channels and the collections additions are already in use; Scoped Values, Structured Concurrency,
Gatherers, KDF and Lazy Constants have no concrete use next to coroutines. Virtual threads are
worth evaluating only for the IPC transport, after the sqlite JNI pinning is measured.

## What the build does on 27

The compile toolchain and the bytecode target stay at **25** (`jvmToolchain(25)` in
`core/app/cli/build.gradle.kts:41`; `JavaLanguageVersion.of(25)` and `JvmTarget.JVM_25` in
`core/build.gradle.kts:281,324`); the **runtime JDK 27** leads the bytecode target on purpose,
because jlink produces an image of its own version (`core/app/cli/build.gradle.kts:89-97`).
Kotlin is 2.5.0 (`core/gradle/libs.versions.toml:2`).

CI: once a day on main, `.github/workflows/nightly.yml` runs the whole `check` gate with Gradle and
the test JVMs on Zulu 27 (`check-runtime-jdk`, `-PunidriveTestJvm=27`), and `runtime-image` builds
the image on `ubuntu-24.04` and `windows-2025` from the Zulu 27 toolchain and boots the packaged
launcher against it. A runtime regression surfaces there within a day, not on the pull request that
brings it: `build.yml` has the same two jobs, but skips them on every event while the repository
variable `SECONDARY_CHECKS` is `off` (since 2026-11-17, #1721). A red night of these jobs blocks a
release tag (the rule is in `release.yml`'s header), and `release.yml` boots the release jar once on
Zulu 27 before it stages it. All other CI legs and the local default are JDK 25;
JDK 21 appears nowhere anymore (#456 item 1).

The image (`:app:cli:runtimeImage`, `core/app/cli/build.gradle.kts:344-434`):

- The module set is what `jdeps --print-module-deps --multi-release 25` reports for the fat jar,
  pinned here **and** in `RuntimeModulesTest`, plus the service-loaded/reflective extras
  (`java.net.http`, `jdk.jfr`, `jdk.charsets`, `jdk.localedata`, `jdk.zipfs`, `jdk.crypto.mscapi`
  on Windows hosts). `jdk.crypto.ec` is deliberately absent (#456 item 2); `java.desktop` is
  deliberately absent (the OAuth opener uses the platform openers).
- `--strip-debug --no-man-pages --no-header-files --compress zip-9` — the `zip-9` of open
  item 9.
- The default CDS archive is dumped with the image's own JVM (`bin/java -Xshare:dump`,
  `:407`), not with jlink's `--generate-cds-archive`: the plugin would write four archives
  (compressed-oops × compact-headers variants, ~14 MB each) of which only the default is ever
  mapped. The build fails when the archive is missing or `-Xshare:on -version` does not report
  sharing (`:411-418`). Done in #497.

Runtime flags and caches (the launcher templates `dist/launcher/unidrive.sh.tmpl` and
`dist/launcher/unidrive.ps1.tmpl`, `dist/launcher/jvm-flags.txt`, and `DaemonAutospawn`):

- `-XX:+UseCompactObjectHeaders` is a plain flag line: a no-op on the bundled 27 (default via
  JEP 534), the opt-in for the Linux system-JDK path, whose Java 25 floor both launchers check
  before any flags ride along (`dist/launcher/unidrive.sh.tmpl:162,179`,
  `dist/launcher/unidrive.ps1.tmpl:225`) (#783).
- The startup cache is armed per install, never as a plain line: `-XX:AOTCache=<jar
  dir>/unidrive.aot` when that file exists (and no `-javaagent` is armed), else
  `-XX:+AutoCreateSharedArchive -XX:SharedArchiveFile=<jar dir>/unidrive.jsa` when the jar's
  folder is writable. `DaemonAutospawn.kt:375-383` and `dist/launcher/unidrive.ps1.tmpl:163-176`
  pick the AOT cache when it exists and fall back to the auto-created archive; the Linux
  launcher implements the fallback only (`dist/launcher/unidrive.sh.tmpl:142-144`). JDK 27
  refuses both caches in one JVM, so exactly one applies; a deploy that replaces the jar deletes
  the stale archives in the same step (`dist/install.sh`). The installer then fills the archive
  from a throwaway mount daemon, which loads more classes than a one-shot command (#1720). (#619, arming conditions #572.)
- `-XX:G1PeriodicGCInterval=300000` on the daemon command only (`DaemonAutospawn.kt:57`,
  `dist/launcher/unidrive.sh.tmpl:112`, `dist/launcher/unidrive.ps1.tmpl:123`) — the idle heap
  return of #1189, off the CLI one-shots as finding 8 proposed.
- `-XX:TrimNativeHeapInterval=60000` beside it on Linux only (`DaemonAutospawn.TRIM_NATIVE_HEAP_FLAG`, the sh launcher):
  returns glibc's freed malloc-arena memory (~0.9 GB held in 64 arenas, #1441). Off Linux the JVM ignores it but warns on every start, so it is not passed there.
- JFR redaction is added only on Java 27 or newer:
  `-XX:FlightRecorderOptions=redact-key=+*pass*` (`DaemonAutospawn.kt:44`,
  `dist/launcher/unidrive.sh.tmpl:195-200`, `dist/launcher/unidrive.ps1.tmpl:233`,
  `scripts/dev/unidrive-jfr.sh:155-162`; 25 and 26
  reject the option and refuse to start). This is #444 finding 17's JEP 536 item, evaluated and
  adopted in #522/#785: a passphrase env var (`UNIDRIVE_VAULT_PASS`, `UNIDRIVE_XTRA_PASS`) no
  longer lands in a recording's clear.
- TLS named groups pin the JDK 27 defaults with `secp256r1` moved to the front
  (`-Djdk.tls.namedGroups=…`, `jvm-flags.txt`; #1364): the post-quantum hybrid
  `X25519MLKEM768` stays in the set, and the reorder removes the HelloRetryRequest round trip
  against the two Graph hosts that refuse the default second share.
- Provider TLS rides OkHttp, hence JSSE: the JDK 27 post-quantum hybrid key exchange (JEP 527)
  reaches provider traffic, and #444 finding 15 (Ktor CIO, TLS 1.2 only) stays obsolete
  (`ktor-client-okhttp`, `core/gradle/libs.versions.toml:46`; no `ktor-client-cio`).

## Build state on 27, pinned to the files

Each row is a claim of the previous section pinned to the file that makes it true;
`Jdk27NotesDocTest` (`:app:cli`) fails when a row stops holding, so the notes are updated in the
same change as the build.

| Claim | File | Literal that must be there |
|---|---|---|
| The Kotlin bytecode target is 25 | `core/build.gradle.kts` | `JvmTarget.JVM_25` |
| The `:app:cli` compile toolchain is 25 | `core/app/cli/build.gradle.kts` | `jvmToolchain(25)` |
| The packaged image is jlinked from a JDK 27 toolchain | `core/app/cli/build.gradle.kts` | `JavaLanguageVersion.of(27)` |
| The jlink call still compresses zip-9 (open item 9) | `core/app/cli/build.gradle.kts` | `zip-9` |
| The image's CDS archive is dumped with the image's own JVM | `core/app/cli/build.gradle.kts` | `-Xshare:dump` |
| The image build fails when sharing does not map | `core/app/cli/build.gradle.kts` | `-Xshare:on` |
| Compact object headers are a plain launcher flag | `dist/launcher/jvm-flags.txt` | `-XX:+UseCompactObjectHeaders` |
| The daemon returns idle heap through periodic G1 | `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/DaemonAutospawn.kt` | `-XX:G1PeriodicGCInterval=300000` |
| The AOT cache beside the jar is armed when it exists | `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/DaemonAutospawn.kt` | `-XX:AOTCache=` |
| JFR redaction rides the Java-27-only flag | `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/DaemonAutospawn.kt` | `-XX:FlightRecorderOptions=redact-key=+*pass*` |
| Provider TLS rides OkHttp and JSSE, no Ktor CIO | `core/gradle/libs.versions.toml` | `ktor-client-okhttp` |
| Kotlin is 2.5.0 | `core/gradle/libs.versions.toml` | `kotlin = "2.5.0"` |
| The nightly runs the gate on the runtime JDK 27 | `.github/workflows/nightly.yml` | `-PunidriveTestJvm=27` |
| The nightly sets up the Zulu 27 runtime JDK | `.github/workflows/nightly.yml` | `java-version: '27'` |
| The nightly builds and boots the packaged image | `.github/workflows/nightly.yml` | `:app:cli:runtimeImage --no-daemon` |
| The release boots its jar on the runtime JDK 27 | `.github/workflows/release.yml` | `Boot the release jar on the runtime JDK` |
| The shell launcher refuses a Java below 25 before the flags ride along | `dist/launcher/unidrive.sh.tmpl` | `-lt 25` |
| The Windows launcher refuses a Java below 25 | `dist/launcher/unidrive.ps1.tmpl` | `-lt 25` |
| The shell launcher falls back to an auto-created CDS archive | `dist/launcher/unidrive.sh.tmpl` | `-XX:+AutoCreateSharedArchive` |
| The daemon autospawn falls back to the auto-created archive | `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/DaemonAutospawn.kt` | `-XX:+AutoCreateSharedArchive` |
| The Windows launcher arms the AOT cache beside the jar | `dist/launcher/unidrive.ps1.tmpl` | `-XX:AOTCache=` |
| The Windows launcher falls back to the auto-created archive | `dist/launcher/unidrive.ps1.tmpl` | `-XX:+AutoCreateSharedArchive` |
| The shell launcher passes the periodic-GC flag on the daemon paths | `dist/launcher/unidrive.sh.tmpl` | `-XX:G1PeriodicGCInterval=300000` |
| The Windows launcher passes the periodic-GC flag too | `dist/launcher/unidrive.ps1.tmpl` | `-XX:G1PeriodicGCInterval=300000` |
| The shell launcher adds JFR redaction on 27 only | `dist/launcher/unidrive.sh.tmpl` | `-XX:FlightRecorderOptions=redact-key=+*pass*` |
| The Windows launcher adds JFR redaction on 27 only | `dist/launcher/unidrive.ps1.tmpl` | `-XX:FlightRecorderOptions=redact-key=+*pass*` |
| The developer recording script redacts passphrases | `scripts/dev/unidrive-jfr.sh` | `redact-key=+*pass*` |
| A deploy deletes the stale caches beside the jar | `dist/install.sh` | `rm -f "${INSTALL_LIB}/unidrive.jsa" "${INSTALL_LIB}/unidrive.aot"` |
| TLS named groups: JDK 27 defaults with secp256r1 promoted | `dist/launcher/jvm-flags.txt` | `-Djdk.tls.namedGroups=X25519MLKEM768,secp256r1,x25519,secp384r1` |

## What is open

From #1028 (the remainder issue), nothing here is new:

- **Item 9.** Re-measure `--compress zip-9` against `zip-6`/none for `--version` start time and
  image size, now that the CDS archive carries the JDK classes; `scripts/dev/CdsBench.java` is
  the tool (#655).
- **Item 10.** A virtual-thread executor for the IPC accept and handler threads
  (`IpcServer.kt`'s fixed pool and `Dispatchers.IO` split stands as the audit drew it); JEP 491
  removed the `synchronized` pinning, the sqlite JNI pinning remains the reason `Dispatchers.IO`
  stays.
- **Item 16.** Pre-extract the sqlite-jdbc native library at install time instead of the first
  use; #706 already pins `org.sqlite.tmpdir` under the config directory. Open owner question: is
  #706 enough?
- **From #34.** Run the evolutionary JVM-flag search (`scripts/dev/jvm-tune`, the #843 harness)
  on an idle machine, and the owner signs off the fitness weights; `CdsBench` covers the
  archive-level variants the search space deliberately excludes.
- **Bytecode 27.** Deliberately not pursued (#444 finding 17): the runtime JDK leads the
  bytecode target, which stays at the compile toolchain level — 25 — until the release train
  bumps it together with the jlink toolchain (`core/app/cli/build.gradle.kts:89-93`).
