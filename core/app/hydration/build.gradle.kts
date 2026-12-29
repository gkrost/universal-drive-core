plugins {
    kotlin("jvm")
}

kotlin {
    jvmToolchain(25)
}

dependencies {
    implementation(project(":app:core"))
    // The shared engine core: state repository, path and scope rules, the remote-operation guards,
    // the gather and the enumeration MountEngine runs on (archive#560 U2, U3). No :app:sync: the mount
    // front-end does not depend on the mirror engine (checkModuleEdges).
    implementation(project(":app:engine-core"))
    implementation(libs.kotlinx.coroutines.core)
    // gkrost/unidrive-cli#223: the request reader and the reply writer of HydrationIpcHandler (it hand-wrote both).
    implementation(libs.kotlinx.serialization.json)
    // gkrost/unidrive-cli#266: the typed replies (the ok/error reply, mkdir, stat, locate so far).
    implementation(project(":app:ipc-model"))

    // slf4j-api for the upload-failure WARN line (same route app:sync takes).
    implementation(libs.slf4j.api)
    testImplementation(libs.logback.classic)

    testImplementation(kotlin("test"))
    testImplementation(libs.kotlinx.coroutines.test)
    // The engine host of the second run (testOnEngineHost) and mountCoreHost. Test scope only, until #265 E7.
    testImplementation(project(":app:sync"))
    // The engine test fakes (FakeCloudProvider) the mount-operation tests share with :app:sync.
    testImplementation(testFixtures(project(":app:sync")))
}

// #265 E6: the host the suite's testHost builds: "core" (the shared core host a mount daemon runs on, the default) or
// "engine" (a SyncEngine). `check` runs the suite on both, until E7 removes the engine from this module's tests.
// -PunidriveTestHost=engine switches `test`, for a focused run only: with it `check` runs the engine host twice.
tasks.test {
    useJUnit()
    systemProperty("unidrive.test.host", providers.gradleProperty("unidriveTestHost").getOrElse("core"))
}

val testOnEngineHost = tasks.register<Test>("testOnEngineHost") {
    group = "verification"
    description = "Runs the hydration tests on a SyncEngine as the mount's host (#265)."
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnit()
    systemProperty("unidrive.test.host", "engine")
    // Both runs share build/test-home, and the suite is timing-sensitive: one after the other.
    mustRunAfter(tasks.test)
}

tasks.check {
    dependsOn(testOnEngineHost)
}
