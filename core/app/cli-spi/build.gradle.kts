plugins {
    kotlin("jvm")
}

kotlin {
    jvmToolchain(25)
}

// The CLI extension SPI (package org.krost.unidrive.cli.ext): the contract
// extensions implement and :app:cli loads (the `ts` commands are one). Kept
// out of :app:cli so an extension does not depend on the CLI that loads it
// (archive#560). The SPI's signatures expose CloudProvider (:app:core) and
// SyncConfig (:app:sync), so both are api. SyncConfig's API names types of :app:engine-core and :app:daemon
// (ConfigValueException, ProfileMode, IpcServer); :app:sync exports both with api, so they reach an extension
// through this module. CloudProvider's methods are suspend and addSubcommand takes a
// picocli-annotated object, so coroutines and picocli are api too, at the CLI's versions: an extension declares
// :app:cli-spi alone.
dependencies {
    api(project(":app:core"))
    api(project(":app:sync"))
    api(libs.kotlinx.coroutines.core)
    api(libs.picocli)
}

// An extension author declares :app:cli-spi and nothing else (gkrost/unidrive-cli#32, item 2.5). This source set is that
// author: it depends on this module alone, and `check` compiles it, so a signature of the SPI that names a type its
// consumer cannot see stops the build.
val consumer = sourceSets.create("consumer")

dependencies {
    "consumerImplementation"(project(path))
}

tasks.named("check") { dependsOn("compileConsumerKotlin") }
