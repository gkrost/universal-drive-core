# Frozen names and the product-name ratchet (#1480)

The product is being renamed to Universal Drive (#1461), but some "unidrive" strings are not product names: they are
bytes in stored data or wire labels. Examples are the X-tra associated data and key-file magics, the credential prefixes
and HKDF info, the IPC proof labels and socket name, the namespace ids in state.db, `.unidrive.ignore`,
`.unidrive-trash` and `*.unidrive-tmp`. Renaming one breaks decryption, sign-in or the clients, or orphans data on every
account, so they never change. They live in one place, `org.krost.unidrive.FrozenNames` (`:app:core`), and the code
references them from there. `FrozenNamesKeepTheirBytesTest` pins each name as a literal and as the hex of its UTF-8
bytes, so a sed or IDE rename over the tree fails CI. `FrozenNamesOutsideKotlinTest` pins the copies in files that
cannot reference the constants (systemd units, logback.xml, launchers, install.sh). A new stored or wire name joins
`FrozenNames` with its own pin. The Windows client, the Linux mount and the MCP bridge carry some of the same bytes.

The folders stay too: `DATA_DIR_NAME` is the folder under `~/.config`, `~/.local/share`, `%APPDATA%` and
`%LOCALAPPDATA%` that holds the config, tokens, state.db and logs, and `MOUNT_BINARY_NAME` and `SYSTEM_LIB_DIR` name
the Linux mount's binary and its system folder. So do the temp-folder prefixes a later run sweeps by name (X-tra
staging, the dry-run snapshot, the relocation scratch) and the write probe, and the operational names other code or
the default excludes match: Internxt's `.unidrive-prev-` archives (on users' clouds) and `.unidrive-move-` names, the
`.unidrive-rename` parking suffix, Dropbox's `.unidrive-case-` names, `verify`'s `.unidrive-verify-` report file and the
PowerShell launcher's `.unidrive-cds-probe`. The Secret Service label is not frozen: the
entries are found by their attributes, and #1481 renames it.

The product name itself comes from `core/gradle.properties` (`productName`, `siteUrl`), generated into
`org.krost.unidrive.ProductNames`. `scripts/check-product-name.sh` counts the remaining "unidrive" strings, in any
case, in tracked files. It skips the names that stay by decision, each listed exactly: the frozen names, the package,
the jar, the `UNIDRIVE_*` variables, the directories, the domain, and the command where it is a command (in backticks,
`<code>` or single quotes, in help text and usage lines). Prose about the product counts. It skips tests and history:
files with a date in the name and the ADRs, audits and benchmarks; the living docs under `docs/dev` count.

The command's name also stays where it names the process, not the product (decided 2026-12-20): the daemon's start log
line, the header of the coroutine dump, the Gradle deploy output, the exact thread names and the title of the gitleaks
configuration. A new thread name is added to `ALLOWED` by decision, never by a wildcard.

`scripts/product-name-baseline.txt` records the count per file, and every file must match it: a new name fails even
when a rename elsewhere lowered the total, and a lower count fails until `scripts/check-product-name.sh --lower`
records it and the baseline is committed with the rename. A moved file keeps its count under its new path: `--lower`
and the base-branch check accept a new path up to the count of the recorded path git reports it renamed from (`git diff
-M` against the base branch, or against the commit that last wrote the baseline). A deleted file, or a renamed file
whose names are gone, pays for nothing else, and no existing file may grow. On a pull request CI also runs the base branch's copy of the
script against the base branch's baseline, so a pull request can neither raise the baseline nor widen `ALLOWED` for
itself. A name that stays by decision goes into `ALLOWED` in a pull request of its own. `--list` shows every counted
line.
