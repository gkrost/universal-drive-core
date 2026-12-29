plugins {
    kotlin("jvm")
}

kotlin {
    jvmToolchain(25)
}

// #265 E5: what every daemon needs, whichever front-end it hosts: the IPC server and its client, the authentication and
// presence proofs, the profile lock, the profile mode, the subscription store. The package stays org.krost.unidrive.sync.
// Depends on :app:core, :app:engine-core and :app:ipc-model only (checkModuleEdges enforces that); :app:sync depends on
// it, for the profile mode of a config section and the progress reporter over the IPC server.
dependencies {
    implementation(project(":app:core"))
    // The socket folder and the canonical on-disk name of a profile, shared with the cache layout (#265 E1).
    implementation(project(":app:engine-core"))
    // The typed IPC wire model: the event lines of the server and its fan-out.
    implementation(project(":app:ipc-model"))

    implementation(libs.kotlinx.coroutines.core)
    // gkrost/unidrive-cli#1121: MDCContext, for the scan id of a daemon's scan (PerScanMdc).
    implementation(libs.kotlinx.coroutines.slf4j)
    implementation(libs.kotlinx.serialization.json)
    implementation(libs.sqlite.jdbc)
    implementation(libs.slf4j.api)

    // The tests make their scratch with TestScratch, which deletes it at JVM exit (#790).
    testImplementation(testFixtures(project(":app:core")))
    testImplementation(libs.logback.classic)
    testImplementation(kotlin("test"))
    testImplementation(libs.kotlinx.coroutines.test)
}

tasks.test {
    useJUnit()
}
