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
    // The engine test fakes (FakeCloudProvider) the mount-operation tests share with :app:sync. No :app:sync, in the
    // tests neither (#265 E7, checkModuleEdges): the suite runs on the host a mount daemon runs on.
    testImplementation(testFixtures(project(":app:engine-core")))
}

tasks.test {
    useJUnit()
}
