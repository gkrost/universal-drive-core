package org.krost.unidrive.sync

/** A config value the schema refuses (out of range, not one of the enum spellings); the message names the key. The CLI exits 78. */
class ConfigValueException(message: String) : IllegalArgumentException(message)
