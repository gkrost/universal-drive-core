#!/usr/bin/env bash
#
# Universal Drive end-user installer.
#
# Installs:
#   ~/.local/lib/unidrive/unidrive-<ver>.jar       (fat shadowJar, CLI)
#   ~/.local/bin/unidrive                          (wrapper -> CLI)
#   ~/.config/systemd/user/universal-drive.service        (user-mode systemd unit)
#   ~/.config/systemd/user/universal-drive@.service       (per-profile template)
#   ~/.config/systemd/user/universal-drive-mount@.service (per-profile FUSE mount template)
#   a drop-in directory under an old unit name (unidrive@.service.d/) moves to the current name when that has none yet
#   the alias symlinks of the old unit names an earlier install left in ~/.local/share/systemd/user/ are removed
#   ~/.local/share/unidrive/                       (log dir)
#
# Usage:
#   bash dist/install.sh                # use locally-built JAR from core/app/cli/build/libs
#   bash dist/install.sh <path/to.jar>  # use the given CLI fat JAR (e.g. from a GitHub release)
#
# After install:
#   systemctl --user daemon-reload
#   systemctl --user enable --now universal-drive.service
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

INSTALL_LIB="${HOME}/.local/lib/unidrive"
INSTALL_BIN="${HOME}/.local/bin"
LOG_DIR="${HOME}/.local/share/unidrive"
SYSTEMD_DIR="${HOME}/.config/systemd/user"
# Where earlier installs kept the old unit names, as alias symlinks of the units in SYSTEMD_DIR.
SYSTEMD_ALIAS_DIR="${HOME}/.local/share/systemd/user"

# The shipped units' current name for an old one (unidrive@work.service -> universal-drive@work.service), empty for
# any other unit. The old names no longer work; an upgrade moves what an earlier install left under them.
current_unit_name() {
    case "$1" in
        unidrive.service) printf 'universal-drive.service' ;;
        unidrive@*.service) printf 'universal-drive@%s' "${1#*@}" ;;
        unidrive-mount@*.service) printf 'universal-drive-mount@%s' "${1#*@}" ;;
    esac
}

# Fingerprint of the release signing key (release.yml signs the published JAR).
# When set and a .asc signature sits next to the JAR being installed, the
# signature is verified against it. Empty (default) skips the signature check
# with a note; never fill this in with anything but the real fingerprint.
RELEASE_KEY_FINGERPRINT="${UNIDRIVE_RELEASE_KEY_FINGERPRINT:-}"

resolve_jar() {
    local dir="$1"
    local prefix="$2"
    local found=""
    if [[ -d "${dir}" ]]; then
        # shellcheck disable=SC2012  # ls -1 is fine; filenames are project-controlled
        found="$(ls -1 "${dir}"/"${prefix}"-*.jar 2>/dev/null \
            | sort -V \
            | tail -1)"
    fi
    printf '%s' "${found}"
}

CLI_JAR=""

if [[ $# -ge 1 ]]; then
    CLI_JAR="$1"
    if [[ ! -f "${CLI_JAR}" ]]; then
        echo "ERROR: CLI JAR not found at: ${CLI_JAR}" >&2
        exit 1
    fi
else
    CLI_JAR="$(resolve_jar "${REPO_ROOT}/core/app/cli/build/libs" "unidrive")"

    if [[ -z "${CLI_JAR}" ]]; then
        echo "ERROR: Universal Drive CLI JAR not found in core/app/cli/build/libs/" >&2
        echo "Build it first:" >&2
        echo "  (cd core && ./gradlew :app:cli:shadowJar -q)" >&2
        exit 1
    fi
fi

CLI_BASENAME="$(basename "${CLI_JAR}")"

# Verify the artefacts when they sit next to the JAR (as published by the
# release workflow): sha256sum -c on the .sha256 file, and gpg --verify on the
# .asc file against RELEASE_KEY_FINGERPRINT. A mismatch fails the install,
# before any service is stopped or file touched.
sha_file="${CLI_JAR}.sha256"
if [[ -f "${sha_file}" ]]; then
    echo "Verifying checksum: ${sha_file}"
    (cd "$(dirname "${CLI_JAR}")" && sha256sum -c --ignore-missing "$(basename "${sha_file}")")
else
    echo "NOTE: no checksum file at ${sha_file}; skipping sha256 verification"
fi

# gpg --verify of <asc> against <file>, with the rules the JAR block had: a
# missing (or empty) .asc stays allowed — a checksum-only release installs —
# a present .asc without a configured fingerprint or without gpg warns, and a
# bad or foreign signature fails the install (exit 1) before anything is
# replaced. The co-daemon download runs the same check on its tarball.
verify_release_signature() { # <file> <asc>
    local file="$1" asc="$2"
    if [[ ! -s "${asc}" ]]; then
        return 0
    fi
    if [[ -z "${RELEASE_KEY_FINGERPRINT}" ]]; then
        echo "NOTE: signature file present at ${asc} but no release key fingerprint is configured"
        echo "      (set UNIDRIVE_RELEASE_KEY_FINGERPRINT); skipping signature verification"
        return 0
    fi
    if ! command -v gpg >/dev/null 2>&1; then
        echo "ERROR: ${asc} is present but gpg is not installed; cannot verify the signature" >&2
        exit 1
    fi
    echo "Verifying signature: ${asc}"
    verify_out="$(gpg --verify "${asc}" "${file}" 2>&1)" || {
        printf '%s\n' "${verify_out}" >&2
        echo "ERROR: signature verification failed for ${file}" >&2
        exit 1
    }
    # gpg prints the primary key fingerprint in spaced hex groups; strip
    # the spaces before comparing with the configured fingerprint.
    if ! tr -d ' \n' <<<"${verify_out}" | grep -qF -- "${RELEASE_KEY_FINGERPRINT}"; then
        printf '%s\n' "${verify_out}" >&2
        echo "ERROR: signature was made by a key other than ${RELEASE_KEY_FINGERPRINT}" >&2
        exit 1
    fi
}

verify_release_signature "${CLI_JAR}" "${CLI_JAR}.asc"

# Java is checked by the launcher on every run; warn here too so a missing runtime shows at install time.
java_ok=0
for cand in "${UNIDRIVE_JAVA:-}" "$(command -v java || true)" /usr/lib/jvm/*/bin/java; do
    if [[ -n "${cand}" && -x "${cand}" ]]; then
        major="$("${cand}" -version 2>&1 | sed -n 's/.*version "\([0-9]*\).*/\1/p' | head -1)"
        if [[ -n "${major}" && "${major}" -ge 25 ]]; then java_ok=1; break; fi
    fi
done
if [[ "${java_ok}" == "0" ]]; then
    echo "WARNING: no Java 25+ runtime found; Universal Drive will not start until one is installed" >&2
    echo "         (Debian/Ubuntu: sudo apt install openjdk-25-jre-headless) or UNIDRIVE_JAVA is set." >&2
fi

# Stop every active unidrive service (daemon, per-profile, mount units) before replacing the jar they
# run, and restart exactly those afterwards; a deliberately stopped service stays stopped. One stop and
# one start call each so systemd applies the units' own ordering. A shipped unit still running under its
# old name is started again under its current one.
ACTIVE_UNITS=()
if command -v systemctl >/dev/null 2>&1; then
    while read -r unit _; do
        if [[ "${unit}" == unidrive*.service || "${unit}" == universal-drive*.service ]]; then ACTIVE_UNITS+=("${unit}"); fi
    done < <(systemctl --user list-units --state=active --no-legend --plain 'unidrive*.service' 'universal-drive*.service' 2>/dev/null || true)
    if [[ ${#ACTIVE_UNITS[@]} -gt 0 ]]; then
        echo "Stopping: ${ACTIVE_UNITS[*]}"
        systemctl --user stop "${ACTIVE_UNITS[@]}"
    fi
fi

# Processes still running the previous jar from this install, not started by a unit. Captured while the
# active units are stopped: a service daemon restarted further down must not be mistaken for one of
# these. A hand-started JVM is safe (it holds the old jar's inode) but keeps the old code until restarted.
STALE_PIDS=()
for cmdline in /proc/[0-9]*/cmdline; do
    pid="${cmdline#/proc/}"; pid="${pid%/cmdline}"
    if [[ "${pid}" != "$$" ]] && { tr '\0' ' ' < "${cmdline}"; } 2>/dev/null | grep -qF -- "-jar ${INSTALL_LIB}/unidrive"; then
        STALE_PIDS+=("${pid}")
    fi
done

echo "Installing Universal Drive..."

# JAR
mkdir -p "${INSTALL_LIB}"
# Sweep legacy / stale jars before the copy. Pre-slim builds shipped
# the MCP module's jar alongside the CLI jar; the MCP module was deleted
# but old artifacts linger from prior installs.
find "${INSTALL_LIB}" -maxdepth 1 -type f -name 'unidrive*.jar' \
    ! -name "${CLI_BASENAME}" -print -delete 2>/dev/null \
  | sed 's|^|  pruned stale jar: |'
# Unlink, then copy to a fresh inode: a JVM that still holds the old jar open (a daemon or mount not
# started by a service) keeps reading the old, intact file instead of a truncated one.
rm -f "${INSTALL_LIB}/${CLI_BASENAME}"
cp "${CLI_JAR}" "${INSTALL_LIB}/${CLI_BASENAME}"
echo "  ${INSTALL_LIB}/${CLI_BASENAME}"
# The startup caches beside the jar are keyed to the jar that built them. After a jar replacement a stale
# unidrive.jsa is rejected on every start ("shared class paths mismatch") and AutoCreateSharedArchive never
# regenerates a rejected archive (verified on JDK 27), so a stale one degrades every launch until removed by
# hand; a stale unidrive.aot is equally dead. The deploy that replaces the jar deletes them in the same step,
# and any other deploy that copies the jar must do the same; the next start recreates whichever cache the
# launcher then picks.
rm -f "${INSTALL_LIB}/unidrive.jsa" "${INSTALL_LIB}/unidrive.aot"

# jvm-flags.txt beside the jar: DaemonAutospawn reads the same single source the wrapper above was
# rendered from when it spawns the daemon itself.
cp "${SCRIPT_DIR}/launcher/jvm-flags.txt" "${INSTALL_LIB}/"
echo "  ${INSTALL_LIB}/jvm-flags.txt"

# Coroutine-debug probe jar (archive#613 ask 1): deployed beside the fat jar so the
# launcher's UNIDRIVE_COROUTINE_DEBUG gate can -javaagent it at daemon JVM start. Optional:
# a tree without the probe jar (an older build, a slim release tarball) installs fine without it.
DEBUG_AGENT_JAR=""
for candidate in "$(dirname "${CLI_JAR}")"/kotlinx-coroutines-debug-*.jar; do
    if [[ -f "${candidate}" ]]; then
        cp "${candidate}" "${INSTALL_LIB}/"
        DEBUG_AGENT_JAR="${INSTALL_LIB}/$(basename "${candidate}")"
        echo "  ${DEBUG_AGENT_JAR}"
        break
    fi
done

# CLI wrapper, rendered from the same template and flag list as the Gradle deploy launcher.
mkdir -p "${INSTALL_BIN}"
STATIC_FLAGS=""
while IFS= read -r flag; do
    flag="${flag%%#*}"; flag="${flag//[[:space:]]/}"
    [[ -n "${flag}" ]] && STATIC_FLAGS+="\"${flag}\" "
done < "${SCRIPT_DIR}/launcher/jvm-flags.txt"
sed -e "s|@STATIC_FLAGS_SH@|${STATIC_FLAGS% }|" -e "s|@JAR@|${INSTALL_LIB}/${CLI_BASENAME}|" \
    -e "s|@COROUTINES_DEBUG_AGENT@|${DEBUG_AGENT_JAR}|" \
    "${SCRIPT_DIR}/launcher/unidrive.sh.tmpl" > "${INSTALL_BIN}/unidrive"
chmod +x "${INSTALL_BIN}/unidrive"
echo "  ${INSTALL_BIN}/unidrive"

# Training run for the startup cache (gkrost/unidrive-cli#1392). The launcher's AutoCreateSharedArchive writes
# unidrive.jsa at the exit of the FIRST run after a jar change, holding only the classes THAT run loaded: a first
# `--version` or `auth` leaves every later command and daemon loading the engine from the jar. Make the first run a
# representative one: a mount daemon of a localfs profile that downloads one file (`pin`). Measured against the
# earlier training by `sync --dry-run` in gkrost/universal-drive-core#1720.
# Everything the daemon opens is below the scratch dir (config, home, IPC socket, hydration cache, logs): it never
# meets the user's config, vault, state or running daemon.
# The daemon is stopped by signal, not by `daemon stop`: the JVM that ends last writes the cache, and that must be the
# daemon. `pin` runs only while the daemon lives; without one it would start another that outlives this script. A daemon
# that dies in the gap between the script's liveness check and pin's own probe has pin start one anyway
# (gkrost/unidrive-cli#142's auto-spawn), so pin counts only when the training daemon outlives it, and the EXIT trap ends
# whatever still holds the throwaway profile: the PID its lock sidecar names is killed only when that PID's command line
# carries the scratch config dir, so a reused PID is left alone.
# Best effort: after a failure in ANY step the poor cache a failed run may have written is removed, one warning is
# printed, the first real command trains the cache instead, and the install continues (gkrost/unidrive-cli#1401):
# every step is && chained in a guarded subshell (the || guard suspends errexit inside its left operand, so set -e
# alone would keep running), and the EXIT trap ends the daemon and removes the scratch dir on every path.
(
    daemon=""
    lockpid=""
    TRAIN_DIR="$(mktemp -d)" &&
    trap '[[ -z "${daemon}" ]] || { kill "${daemon}" && wait "${daemon}"; } 2>/dev/null || true
        # pin may have auto-spawned a daemon of the throwaway profile (gkrost/unidrive-cli#142) when the training
        # daemon died under it: the profile lock sidecar names the holder, and a live holder whose command line
        # carries the scratch config dir is ended and waited out here, before the scratch dir and the poor cache go.
        lockpid="$(cut -d" " -f1 "${TRAIN_DIR}/cfg/train/.lock.pid" 2>/dev/null || true)"
        if [[ -n "${lockpid}" ]] && kill -0 "${lockpid}" 2>/dev/null \
            && tr "\0" " " <"/proc/${lockpid}/cmdline" 2>/dev/null | grep -qF -- "${TRAIN_DIR}/cfg"; then
            kill "${lockpid}" 2>/dev/null || true
            for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
                kill -0 "${lockpid}" 2>/dev/null || break
                sleep 0.1
            done
            # The -9 only for a holder that still is one: the PID may have been reused while this waited.
            if tr "\0" " " <"/proc/${lockpid}/cmdline" 2>/dev/null | grep -qF -- "${TRAIN_DIR}/cfg"; then
                kill -9 "${lockpid}" 2>/dev/null || true
            fi
        fi
        rm -rf "${TRAIN_DIR}"' EXIT &&
    mkdir -p "${TRAIN_DIR}/cfg" "${TRAIN_DIR}/remote" "${TRAIN_DIR}/sync" "${TRAIN_DIR}/home" &&
    mkdir -m 700 "${TRAIN_DIR}/ipc" &&
    echo train > "${TRAIN_DIR}/remote/a.txt" &&
    printf '[general]\ndefault_profile = "train"\n\n[providers.train]\ntype = "localfs"\nmode = "mount"\nsync_root = "%s"\nroot_path = "%s"\n' \
        "${TRAIN_DIR}/sync" "${TRAIN_DIR}/remote" > "${TRAIN_DIR}/cfg/config.toml" &&
    unset UNIDRIVE_DIAG_DIR &&
    export HOME="${TRAIN_DIR}/home" XDG_CACHE_HOME="${TRAIN_DIR}/home/.cache" XDG_DATA_HOME="${TRAIN_DIR}/home/.local/share" \
        UNIDRIVE_IPC_DIR="${TRAIN_DIR}/ipc" JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -Duser.home='${TRAIN_DIR}/home'" &&
    {
        cli=("${INSTALL_BIN}/unidrive" -c "${TRAIN_DIR}/cfg")
        timeout 120 "${cli[@]}" daemon run train >/dev/null 2>&1 </dev/null &
        daemon=$!
        while [[ ! -S "${TRAIN_DIR}/ipc/unidrive-train.sock" ]] && kill -0 "${daemon}" 2>/dev/null; do sleep 0.1; done
        kill -0 "${daemon}" 2>/dev/null
    } &&
    timeout 60 "${cli[@]}" pin /a.txt >/dev/null 2>&1 </dev/null && kill -0 "${daemon}" 2>/dev/null
) || {
    rm -f "${INSTALL_LIB}/unidrive.jsa"
    echo "WARNING: startup-cache training failed; the first real command trains the cache instead" >&2
}

# Log directory
mkdir -p "${LOG_DIR}"

# The Linux co-daemon (unidrive-mount) is built and released by
# gkrost/unidrive-mount-linux; this script does not fetch it. `unidrive mount` looks it up at
# ~/.local/lib/unidrive/unidrive-mount, /usr/lib/unidrive/unidrive-mount, or UNIDRIVE_MOUNT_BIN
# (see dist/README.md). Install it from that repository's release or build.

# Systemd user units
mkdir -p "${SYSTEMD_DIR}"
for old in unidrive.service unidrive@.service unidrive-mount@.service; do
    unit="$(current_unit_name "${old}")"
    cp "${SCRIPT_DIR}/${unit}" "${SYSTEMD_DIR}/${unit}"
    echo "  ${SYSTEMD_DIR}/${unit}"
    # An old unit file left in SYSTEMD_DIR would run as a second unit for the same profile.
    rm -f "${SYSTEMD_DIR}/${old}"
    # An earlier install's alias would keep the old name working. Only that link goes: a file or link of the user's
    # own under the same name, pointing elsewhere, stays.
    alias_link="${SYSTEMD_ALIAS_DIR}/${old}"
    if [[ -L "${alias_link}" && "$(readlink "${alias_link}")" == "${SYSTEMD_DIR}/${unit}" ]]; then
        rm -f "${alias_link}"
        echo "  removed the old name ${alias_link}"
    fi
done
# A drop-in directory under an old unit name (unidrive@.service.d/, unidrive@work.service.d/) applies to no unit
# any more and would be silently ignored. Move it to the current name, unless a directory of the current name exists
# already (then both stay: the user has set the new one up, and merging two sets of drop-ins is not this script's
# call). Only the shipped units' names move; a drop-in of a unit of the user's own with a similar name is left alone.
for dropin in "${SYSTEMD_DIR}"/unidrive*.service.d; do
    [[ -d "${dropin}" && ! -L "${dropin}" ]] || continue
    renamed="$(current_unit_name "$(basename "${dropin}" .d)")"
    [[ -n "${renamed}" ]] || continue
    if [[ -e "${SYSTEMD_DIR}/${renamed}.d" || -L "${SYSTEMD_DIR}/${renamed}.d" ]]; then
        echo "  NOTE: ${SYSTEMD_DIR}/${renamed}.d exists; left $(basename "${dropin}") where it is (it no longer applies)"
        continue
    fi
    mv "${dropin}" "${SYSTEMD_DIR}/${renamed}.d"
    echo "  moved drop-in $(basename "${dropin}") to ${renamed}.d"
done
# An enablement link under an old name (default.target.wants/unidrive@work.service) moves to the current name, so
# that `systemctl --user disable universal-drive@work.service` finds it and the unit still starts at login.
# Only links to a shipped unit file move; a unit of the user's own with a similar name is left alone.
for link in "${SYSTEMD_DIR}"/*.wants/unidrive*.service "${SYSTEMD_DIR}"/*.requires/unidrive*.service; do
    [[ -L "${link}" ]] || continue
    target="$(basename "$(readlink "${link}")")"
    case "${target}" in unidrive.service | unidrive@.service | unidrive-mount@.service) ;; *) continue ;; esac
    renamed="$(current_unit_name "$(basename "${link}")")"
    [[ -n "${renamed}" ]] || continue
    ln -sfn "${SYSTEMD_DIR}/$(current_unit_name "${target}")" "$(dirname "${link}")/${renamed}"
    rm -f "${link}"
    echo "  moved $(basename "$(dirname "${link}")")/$(basename "${link}") to ${renamed}"
done

if command -v systemctl >/dev/null 2>&1; then
    systemctl --user daemon-reload || true
    if [[ ${#ACTIVE_UNITS[@]} -gt 0 ]]; then
        RESTART_UNITS=()
        for unit in "${ACTIVE_UNITS[@]}"; do
            renamed="$(current_unit_name "${unit}")"
            renamed="${renamed:-${unit}}"
            [[ " ${RESTART_UNITS[*]} " == *" ${renamed} "* ]] || RESTART_UNITS+=("${renamed}")
        done
        systemctl --user start "${RESTART_UNITS[@]}"
        echo "Restarted: ${RESTART_UNITS[*]}"
    fi
fi

if [[ ${#STALE_PIDS[@]} -gt 0 ]]; then
    echo ""
    echo "NOTE: still running the previous jar (pid ${STALE_PIDS[*]}); restart it to pick up the new code:"
    echo "  unidrive -p <profile> daemon stop   # then start it again; stop any manual mount first"
fi

echo ""
echo "Done. Usage:"
echo "  unidrive --help                                  # CLI help"
echo "  unidrive auth                                    # authenticate first"
echo "  unidrive autostart                              # start the selected profile's mode"
echo "  systemctl --user enable --now universal-drive.service   # auto-start on login (default profile)"
echo "  systemctl --user enable --now universal-drive@<profile>.service         # ... or one unit per profile"
echo "  systemctl --user enable --now universal-drive-mount@<profile>.service   # FUSE mount, see dist/README.md"
echo "      (needs the unidrive-mount binary, not installed here: get it from the gkrost/unidrive-mount-linux release)"
echo "  systemctl --user status universal-drive.service         # check daemon status"
echo "  journalctl --user -u universal-drive.service -f         # follow logs"
echo "  (the old unit names, unidrive.service and so on, no longer work: use the universal-drive names)"
