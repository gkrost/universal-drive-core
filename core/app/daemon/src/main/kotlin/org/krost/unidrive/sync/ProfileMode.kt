package org.krost.unidrive.sync

/** A profile's immutable hosting mode; modeless profiles are refused. */
enum class ProfileMode(
    val wireName: String,
    /** Capabilities reported in `daemon.status`. */
    val capabilities: List<String>,
) {
    MIRROR(
        "mirror",
        listOf("sync", "refresh", "apply", "sweep", "status", "pause"),
    ),
    MOUNT(
        "mount",
        listOf("mount", "hydration", "enumerate", "refresh", "status", "pause", "open_write_create_handle_ids"),
    ),
    ;

    companion object {
        const val CONFIG_KEY: String = "mode"

        /** Parses `[providers.<profile>] mode`; null/blank yields null, unknown values throw. */
        fun fromConfig(raw: String?): ProfileMode? =
            when (raw?.trim()?.lowercase()) {
                null, "" -> null
                "mirror" -> MIRROR
                "mount" -> MOUNT
                else ->
                    throw IllegalArgumentException(
                        "mode = ${raw.inspect()}: a profile's mode is \"mirror\" or \"mount\" (#603). " +
                            "\"mirror\" is bidirectional folder sync over a sync_root; \"mount\" serves the drive as a filesystem.",
                    )
            }

        /** Error message refusing [command] on a profile without a declared mode. */
        fun modelessMessage(
            profileName: String,
            command: String,
        ): String =
            "profile '$profileName' has no mode. Every profile declares " +
                "mode = \"mirror\" | \"mount\" in its [providers.$profileName] section (#603), and this build " +
                "supports no profiles without one. Refusing '$command' before anything was touched: create the " +
                "profile anew with a mode — mode = \"mirror\" for bidirectional folder sync, mode = \"mount\" " +
                "for the drive as a filesystem — or add the key to config.toml. A profile's mode is fixed " +
                "afterwards; there is no switch."

        private fun String?.inspect(): String = if (this == null) "<absent>" else "\"$this\""
    }
}
