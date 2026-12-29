// Maven Central rate-limits by client IP, and GitHub-hosted CI runners share
// egress ranges — a build can fail with `429 Too Many Requests` from
// repo.maven.apache.org (Gradle retries with backoff, but a rate-limit window
// outlasts the default budget). Gradle only falls through to the next
// repository on a NOT-FOUND response, never on an HTTP error, so the complete
// Central mirrors below must be tried BEFORE mavenCentral: they answer with
// the artifact and Central is only reached on a mirror miss (404), while
// mavenCentral itself stays the last-resort fallback for mirror outages or
// sync lag. Dependency lockfiles pin exact versions, so a mirror serving the
// locked artifact is interchangeable with Central.
//
// Google's storage mirror is an official, continuously-synced full copy of
// Central and stays unrestricted, like mavenCentral(). Aliyun/Tencent/Huawei are
// third-party copies kept as additional fallbacks, so they are restricted with a
// content filter: they may serve only the groups listed in gradle/mirror-groups.txt
// (everything the build resolves), never a plugin marker, and never the
// implementation jar of a build plugin (those come from the Portal or Central).
// A group outside the list skips the three mirrors and resolves from mavenCentral().
// The checksum metadata (gradle/verification-metadata.xml) still applies on top.
// The same list lives in allprojects.repositories in the root build script — keep
// the two in sync.
//
// The Portal comes AFTER the mirrors. For a module it does not host itself (an
// ordinary library or BOM on a plugin's classpath) it answers with a redirect to
// repo.maven.apache.org, so a 429 there is an HTTP error of the Portal: Gradle
// disables the Portal instead of falling through, and a parent POM that imports
// such a BOM then fails to parse on the mirror as well (one 429 on junit-bom took
// the whole :app:cli buildscript classpath down on 2026-11-30). With the mirrors
// first, libraries resolve there; plugin markers and Portal-only plugin jars are
// a 404 on every mirror (the third-party ones exclude them outright) and fall
// through to the Portal, which serves those itself.
pluginManagement {
    val mirrorGroups =
        settings.settingsDir
            .resolve("gradle/mirror-groups.txt")
            .readLines()
            .map { it.trim() }
            .filter { it.isNotEmpty() && !it.startsWith("#") }

    fun RepositoryHandler.restrictedMirror(url: String) =
        maven(url) {
            content {
                mirrorGroups.forEach { includeGroup(it) }
                excludeModuleByRegex(".*", ".*\\.gradle\\.plugin")
                excludeModule("com.gradleup.shadow", "shadow-gradle-plugin")
                excludeModule("org.cyclonedx", "cyclonedx-gradle-plugin")
                excludeModule("org.jetbrains.kotlin", "kotlin-gradle-plugin")
            }
        }

    repositories {
        maven("https://maven-central.storage-download.googleapis.com/maven2/")
        restrictedMirror("https://maven.aliyun.com/repository/public")
        restrictedMirror("https://mirrors.cloud.tencent.com/nexus/repository/maven-public/")
        restrictedMirror("https://repo.huaweicloud.com/repository/maven/")
        gradlePluginPortal()
        mavenCentral()
    }
}

// Gradle 10 refuses a JDK it had to download without a toolchain repository ("installed via auto-provisioning without
// toolchain repositories"). The Foojay resolver is that repository for the JDKs the build asks for (25 to compile, 27 for
// the runtime legs). CI installs both with setup-java and never downloads; a developer machine without them does, once.
// It stays above rootProject.name and include: a settings `plugins {}` block may only be preceded by pluginManagement.
plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "unidrive"

include(
    "app:core", "app:engine-core", "app:daemon", "app:sync", "app:sync-tracking", "app:hydration", "app:xtra", "app:cli", "app:cli-spi", "app:ipc-model",
    "providers:internxt", "providers:onedrive", "providers:localfs", "providers:dropbox", "providers:s3",
)
