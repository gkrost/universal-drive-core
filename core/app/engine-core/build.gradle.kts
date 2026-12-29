plugins {
    kotlin("jvm")
    // The engine test fakes (FakeCloudProvider, and MemoryIgnoreSource of the ignore tests) are shared with the tests
    // of :app:sync, :app:hydration, :app:xtra and :app:cli.
    `java-test-fixtures`
}

kotlin {
    jvmToolchain(25)
}

// archive#560 (4A.2): the primitives the mirror engine (:app:sync) and the mount
// operations (:app:hydration) both use — the state repository, path and scope
// rules, and the guards in front of a remote operation. Depends on the
// provider SPI in :app:core only; checkModuleEdges (root build) enforces that.
dependencies {
    implementation(project(":app:core"))

    implementation(libs.kotlinx.coroutines.core)
    // gkrost/unidrive-cli#225: MDCContext, so a rule-file download keeps the daemon's log context
    // (the ignore package of the engine lives here since #265 E1).
    implementation(libs.kotlinx.coroutines.slf4j)
    implementation(libs.sqlite.jdbc)
    // slf4j-api for StateDatabase's log lines (same route app:sync takes).
    implementation(libs.slf4j.api)

    // FakeCloudProvider implements the provider SPI and suspends (delay); its scratch is TestScratch's.
    testFixturesApi(project(":app:core"))
    testFixturesImplementation(testFixtures(project(":app:core")))
    testFixturesImplementation(libs.kotlinx.coroutines.core)

    // The ignore tests make their scratch with TestScratch, which deletes it at JVM exit (#790).
    testImplementation(testFixtures(project(":app:core")))
    testImplementation(libs.logback.classic)

    testImplementation(kotlin("test"))
    testImplementation(libs.kotlinx.coroutines.test)
}

tasks.test {
    useJUnit()
}

// archive#891: the retained-heap probe of a full enumeration (fresh vs resumed), opt-in so `check` is unchanged.
// Sizes via -Psizes=100000,200000,400000 (default 100k/200k/400k inside the probe).
tasks.register<JavaExec>("heapProbe") {
    group = "verification"
    description = "Retained heap of a full enumeration, fresh vs resumed; caps the extra bytes per staged item."
    classpath = sourceSets["test"].runtimeClasspath
    mainClass.set("org.krost.unidrive.engine.HeapProbeKt")
    jvmArgs("-Xmx2g")
    args = (project.findProperty("sizes") as String?)?.split(',') ?: emptyList()
}

// The reader latency harness of the state database: readers against a merge replay, opt-in so `check` is unchanged.
// Rows via -Prows=372588 (default 200,000).
tasks.register<JavaExec>("readerLatencyProbe") {
    group = "verification"
    description = "Latency of state database readers while a writer replays a merge over every row of a temp state.db."
    classpath = sourceSets["test"].runtimeClasspath
    mainClass.set("org.krost.unidrive.sync.ReaderLatencyProbeKt")
    args = listOfNotNull(project.findProperty("rows") as String?)
}
