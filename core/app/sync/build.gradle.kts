plugins {
    kotlin("jvm")
    kotlin("plugin.serialization")
    // The engine test fakes (FakeCloudProvider) are shared with the mount front-end's tests in
    // :app:hydration, which build their SyncEngine host on them.
    `java-test-fixtures`
}

kotlin {
    jvmToolchain(25)
}

dependencies {
    implementation(project(":app:core"))
    // The state repository, path and scope rules, and the remote-operation guards
    // shared with the mount operations (archive#560 U2). api: this module's public API names its types
    // (SyncConfig throws ConfigValueException).
    api(project(":app:engine-core"))
    // The profile mode of a config section, and the IPC server the progress reporter writes to (#265 E5). api for the
    // same reason: ProfileInfo.mode and IpcProgressReporter name them, and :app:cli-spi hands this module to extensions.
    api(project(":app:daemon"))

    implementation(libs.kotlinx.coroutines.core)
    // gkrost/unidrive-cli#225: MDCContext, so a daemon's scan id and a rule-file download keep the daemon's log context.
    implementation(libs.kotlinx.coroutines.slf4j)
    implementation(libs.kotlinx.serialization.json)
    implementation(libs.sqlite.jdbc)
    implementation(libs.ktoml.core)
    implementation(libs.ktoml.file)
    implementation(libs.slf4j.api)
    testImplementation(libs.logback.classic)

    // FakeCloudProvider implements the provider SPI and suspends (delay).
    testFixturesApi(project(":app:core"))
    // FakeCloudProvider makes its scratch with TestScratch, which deletes it at JVM exit (#790).
    testFixturesImplementation(testFixtures(project(":app:core")))
    // The content hash a hash-capable fake answers is the engine's own HashVerifier, so the two cannot disagree.
    testFixturesImplementation(project(":app:engine-core"))
    testFixturesImplementation(libs.kotlinx.coroutines.core)

    testImplementation(kotlin("test"))
    testImplementation(libs.kotlinx.coroutines.test)
    // The ignore tests that stay (they drive SyncEngine and Reconciler) share the engine's
    // in-memory IgnoreFileSource fixture (#265 E1 moved the ignore package to :app:engine-core).
    testImplementation(testFixtures(project(":app:engine-core")))
}

tasks.test {
    useJUnit()
    // IpcProgressReporterSpecTest reads this spec at runtime: a docs-only change must re-run it, not reuse a cached result.
    inputs
        .file(rootProject.layout.projectDirectory.file("../docs/dev/specs/sync-progress-events.md"))
        .withPathSensitivity(PathSensitivity.RELATIVE)
        .withPropertyName("syncProgressEventsSpec")
}
