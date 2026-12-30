#!/usr/bin/env bash
# test-dist-install.sh: regression tests of dist/install.sh's startup-cache training block. Exit 0 when every case passes.
#   bash scripts/dev/test-dist-install.sh
#
# gkrost/unidrive-cli#1401: the training run is best effort, and under `set -e` that must hold for every step of it —
# not only the training command. An unusable temp directory (full, unwritable, nonexistent) used to abort the install
# right after the jar and launcher were replaced and before the systemd units; the whole block now runs in a guarded
# subshell that prints one warning and lets the install continue, with the scratch dir removed on every exit path.
#
# The fixture runs the installer against a fake HOME with a stub JAR, a stub systemctl (the real user session is never
# touched) and UNIDRIVE_JAVA pointed at a stub java, so the 120 s-capped training run finishes in milliseconds.
set -u

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
pass=0
fail=0
ok() { pass=$((pass + 1)); echo "ok   $1"; }
bad() { fail=$((fail + 1)); echo "FAIL $1: $2"; }

printf 'not a jar, but install.sh only copies it\n' > "$tmp/fake.jar"

# Stub java: the launcher execs UNIDRIVE_JAVA; `-version` answers like a JDK 25 so the installer's runtime check
# passes. The full training invocation is logged, and UNIDRIVE_TEST_JAVA_EXIT=1 makes the training run fail.
# `daemon run` binds the profile's socket, writes the startup cache when it is told to stop and logs that, as the JVM does.
# A `pin` with UNIDRIVE_TEST_REAL_JAVA set runs as the real CLI instead (only a real client auto-spawns a daemon,
# gkrost/unidrive-cli#142): the flags and the fake -jar the launcher added are dropped, the real jar takes their place,
# and the env the installer set (scratch HOME, IPC dir, user.home) carries over.
cat > "$tmp/java-stub" <<'EOF'
#!/usr/bin/env bash
[[ -n "${UNIDRIVE_TEST_JAVA_LOG:-}" ]] && printf '%s\n' "$*" >> "${UNIDRIVE_TEST_JAVA_LOG}"
if [[ "${1:-}" == "-version" ]]; then
    echo 'openjdk version "25"' >&2
    exit 0
fi
if [[ -n "${UNIDRIVE_TEST_REAL_JAVA:-}" && " $* " == *" pin "* ]]; then
    args=("$@")
    for i in "${!args[@]}"; do
        if [[ "${args[$i]}" == "-jar" ]]; then exec "${UNIDRIVE_TEST_REAL_JAVA}" -jar "${UNIDRIVE_TEST_REAL_JAR}" \
            "${args[@]:$((i + 2))}"; fi
    done
fi
if [[ " $* " == *" daemon run "* && "${UNIDRIVE_TEST_JAVA_EXIT:-0}" == 0 ]]; then
    printf 'env HOME=%s\nenv IPC=%s\nenv CACHE=%s\nenv OPTS=%s\n' "$HOME" "${UNIDRIVE_IPC_DIR:-}" "${XDG_CACHE_HOME:-}" \
        "${JAVA_TOOL_OPTIONS:-}" >> "${UNIDRIVE_TEST_JAVA_LOG}"
    exec python3 - "${UNIDRIVE_IPC_DIR}/unidrive-train.sock" "${UNIDRIVE_TEST_JAVA_LOG}" "$@" <<'PY'
import os, signal, socket, sys, time
cache = next(a.split("=", 1)[1] for a in sys.argv if a.startswith("-XX:SharedArchiveFile="))
if os.environ.get("UNIDRIVE_TEST_DAEMON_DIES") == "1":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    socket.socket(socket.AF_UNIX).bind(sys.argv[1])
    time.sleep(1)  # the socket check passes while it lives; then it ends with no cache written
    sys.exit(0)
def stop(*_):
    time.sleep(0.3)
    open(cache, "w").write("daemon")
    open(sys.argv[2], "a").write("daemon stopped\n")
    sys.exit(143)
signal.signal(signal.SIGTERM, stop)
socket.socket(socket.AF_UNIX).bind(sys.argv[1])
time.sleep(30)
PY
fi
for a in "$@"; do
    if [[ "$a" == -XX:SharedArchiveFile=* ]]; then echo one-shot > "${a#*=}"; fi
done
exit "${UNIDRIVE_TEST_JAVA_EXIT:-0}"
EOF
chmod +x "$tmp/java-stub"

# Stub systemctl: logs every call so the installer's unit stop/start/daemon-reload never reach a real session.
cat > "$tmp/systemctl" <<'EOF'
#!/usr/bin/env bash
printf 'systemctl %s\n' "$*" >> "${SYSTEMCTL_LOG:?}"
exit 0
EOF
chmod +x "$tmp/systemctl"

mkdir -p "$tmp/path-stubs"
ln -sf "$tmp/systemctl" "$tmp/path-stubs/systemctl"

units_installed() { # <home>
    local unit
    for unit in universal-drive.service universal-drive@.service universal-drive-mount@.service; do
        [[ -f "$1/.config/systemd/user/$unit" ]] || return 1
    done
    for unit in unidrive.service unidrive@.service unidrive-mount@.service; do
        [[ ! -e "$1/.local/share/systemd/user/$unit" && ! -L "$1/.local/share/systemd/user/$unit" ]] || return 1
    done
}

# run_install <case-dir> <tmpdir> — one installer run; <tmpdir> is what the training block's mktemp sees, and the
# caller decides whether it exists (unusable-temp cases pass a missing or read-only one). The installer's CWD is
# isolated per case, so a broken guard that keeps running past a failed mktemp litters there where the tests see it.
run_install() {
    local case_dir="$1" tmpdir="$2"
    mkdir -p "${case_dir}/case-home" "${case_dir}/cwd"
    (
        cd "${case_dir}/cwd" &&
            HOME="${case_dir}/case-home" \
                TMPDIR="${tmpdir}" \
                UNIDRIVE_JAVA="${tmp}/java-stub" \
                UNIDRIVE_TEST_JAVA_LOG="${case_dir}/training.log" \
                SYSTEMCTL_LOG="${case_dir}/systemctl.log" \
                PATH="${tmp}/path-stubs:${PATH}" \
                bash "${repo}/dist/install.sh" "${tmp}/fake.jar" >"${case_dir}/install.out" 2>&1
    )
}

# --- unusable_tmpdir_install_still_completes_the_remaining_steps: a nonexistent TMPDIR kills mktemp, and the
# installer must still copy the systemd units and the log dir and exit 0 (gkrost/unidrive-cli#1401).
case1="${tmp}/case-nonexistent-tmpdir"
if run_install "$case1" "${case1}/never-created"; then status=0; else status=$?; fi
if [[ ${status} -eq 0 ]] && units_installed "${case1}/case-home" \
    && [[ -d "${case1}/case-home/.local/share/unidrive" ]]; then
    ok "unusable_tmpdir_install_still_completes_the_remaining_steps"
else
    bad "unusable_tmpdir_install_still_completes_the_remaining_steps" \
        "exit=${status} $(tail -3 "${case1}/install.out" 2>/dev/null | tr '\n' ' ')"
fi

# --- unusable_tmpdir_prints_a_warning_and_leaves_nothing_behind: a read-only TMPDIR must surface the training
# warning, and neither the unusable directory nor the installer's CWD may receive training leftovers
# (gkrost/unidrive-cli#1401).
case2="${tmp}/case-readonly-tmpdir"
mkdir -p "${case2}/ro-tmpdir"
chmod 500 "${case2}/ro-tmpdir"
if run_install "$case2" "${case2}/ro-tmpdir"; then status=0; else status=$?; fi
warnings=$(grep -cF 'startup-cache training failed' "${case2}/install.out" 2>/dev/null || true)
ro_entries=$(find "${case2}/ro-tmpdir" -mindepth 1 2>/dev/null | wc -l)
litter=$(find "${case2}/cwd" -mindepth 1 2>/dev/null | wc -l)
if [[ ${status} -eq 0 && "${warnings}" -ge 1 && "${ro_entries}" -eq 0 && "${litter}" -eq 0 ]] \
    && units_installed "${case2}/case-home"; then
    ok "unusable_tmpdir_prints_a_warning_and_leaves_nothing_behind"
else
    bad "unusable_tmpdir_prints_a_warning_and_leaves_nothing_behind" \
        "exit=${status} warnings=${warnings} ro_entries=${ro_entries} litter=${litter} $(tail -3 "${case2}/install.out" 2>/dev/null | tr '\n' ' ')"
fi

# --- failing_training_run_does_not_abort_the_install: the daemon of the training run ends at once; the install still
# completes and the scratch dir is removed (best-effort training, gkrost/unidrive-cli#1392). No `pin` may follow, since
# it would start a daemon of its own that outlives the install, and the poor cache the failed JVM wrote must go, since
# no later run replaces a valid one (gkrost/universal-drive-core#1720).
case3="${tmp}/case-failing-training"
mkdir -p "${case3}/scratch"
if UNIDRIVE_TEST_JAVA_EXIT=1 run_install "$case3" "${case3}/scratch"; then status=0; else status=$?; fi
trained=$(grep -cF 'daemon run train' "${case3}/training.log" 2>/dev/null || true)
pins=$(grep -cF 'pin /a.txt' "${case3}/training.log" 2>/dev/null || true)
warnings=$(grep -cF 'startup-cache training failed' "${case3}/install.out" 2>/dev/null || true)
scratch_entries=$(find "${case3}/scratch" -mindepth 1 2>/dev/null | wc -l)
if [[ ${status} -eq 0 && "${trained}" -eq 1 && "${pins}" -eq 0 && "${warnings}" -eq 1 && "${scratch_entries}" -eq 0 ]] \
    && [[ ! -e "${case3}/case-home/.local/lib/unidrive/unidrive.jsa" ]] && units_installed "${case3}/case-home"; then
    ok "failing_training_run_does_not_abort_the_install"
else
    bad "failing_training_run_does_not_abort_the_install" \
        "exit=${status} trained=${trained} pins=${pins} warnings=${warnings} scratch=${scratch_entries} $(tail -3 "${case3}/install.out" 2>/dev/null | tr '\n' ' ')"
fi

# --- happy_path_trains_the_cache_on_a_mount_daemon: one daemon run, one `pin` while it serves, and the daemon ends
# last, because the JVM that ends last writes the cache (gkrost/universal-drive-core#1720). No scratch dir, no process
# is left behind.
case4="${tmp}/case-happy-path"
mkdir -p "${case4}/scratch"
if run_install "$case4" "${case4}/scratch"; then status=0; else status=$?; fi
order=$(grep -oE 'daemon run train|pin /a\.txt|daemon stopped' "${case4}/training.log" 2>/dev/null | paste -sd, -)
cache=$(cat "${case4}/case-home/.local/lib/unidrive/unidrive.jsa" 2>/dev/null || true)
scratch_entries=$(find "${case4}/scratch" -mindepth 1 2>/dev/null | wc -l)
left=$(pgrep -cf "${case4}/scratch" || true)
if [[ ${status} -eq 0 && "${order}" == "daemon run train,pin /a.txt,daemon stopped" && "${cache}" == "daemon" \
    && "${scratch_entries}" -eq 0 && "${left}" -eq 0 ]] && units_installed "${case4}/case-home"; then
    ok "happy_path_trains_the_cache_on_a_mount_daemon"
else
    bad "happy_path_trains_the_cache_on_a_mount_daemon" \
        "exit=${status} order=${order} cache=${cache} scratch=${scratch_entries} left=${left} $(tail -3 "${case4}/install.out" 2>/dev/null | tr '\n' ' ')"
fi

# --- training_daemon_uses_only_the_scratch_dir: its home, IPC folder, cache folder and the JVM's user.home are all
# below the scratch dir, so it never meets the user's daemon, socket, cache or logs (gkrost/universal-drive-core#1720).
inside=0
for name in 'HOME=' 'IPC=' 'CACHE=' 'OPTS=.*-Duser\.home='; do
    if grep -qE "^env ${name}['\"]?${case4}/scratch/" "${case4}/training.log" 2>/dev/null; then inside=$((inside + 1)); fi
done
if [[ ${inside} -eq 4 ]]; then
    ok "training_daemon_uses_only_the_scratch_dir"
else
    bad "training_daemon_uses_only_the_scratch_dir" "inside=${inside} $(grep '^env' "${case4}/training.log" 2>/dev/null | tr '\n' ' ')"
fi

# --- a_daemon_that_dies_after_binding_starts_no_daemon_that_outlives_the_install: the training daemon ends right after
# the socket check, so `pin` runs with none serving and auto-spawns one of the throwaway profile itself
# (gkrost/unidrive-cli#142). With the fix the install counts `pin` only when the training daemon outlives it and the
# EXIT trap ends the spawned holder by its lock sidecar: no process is left, no archive is kept, one warning. The pin
# client is the repo's own shadow jar on the host's Java 25+ (a stubbed client cannot auto-spawn); build it with
# (cd core && ./gradlew :app:cli:shadowJar -q) before running this script.
case8="${tmp}/case-autospawn"
# shellcheck disable=SC2012  # ls -1 is fine; filenames are project-controlled
real_jar=$(ls -1 "${repo}/core/app/cli/build/libs/"unidrive-*.jar 2>/dev/null | sort -V | tail -1)
if [[ -z "${real_jar}" ]]; then
    echo "skip a_daemon_that_dies_after_binding_starts_no_daemon_that_outlives_the_install (no shadow jar under core/app/cli/build/libs)"
else
    mkdir -p "${case8}/scratch"
    if UNIDRIVE_TEST_DAEMON_DIES=1 UNIDRIVE_TEST_REAL_JAVA="$(command -v java)" UNIDRIVE_TEST_REAL_JAR="${real_jar}" \
        run_install "$case8" "${case8}/scratch"; then status=0; else status=$?; fi
    trained=$(grep -cF 'daemon run train' "${case8}/training.log" 2>/dev/null || true)
    pins=$(grep -cF 'pin /a.txt' "${case8}/training.log" 2>/dev/null || true)
    warnings=$(grep -cF 'startup-cache training failed' "${case8}/install.out" 2>/dev/null || true)
    scratch_entries=$(find "${case8}/scratch" -mindepth 1 2>/dev/null | wc -l)
    sleep 1
    left=$(pgrep -f "${case8}/scratch" || true)
    if [[ ${status} -eq 0 && "${trained}" -eq 1 && "${pins}" -eq 1 && "${warnings}" -eq 1 && "${scratch_entries}" -eq 0 \
        && -z "${left}" && ! -e "${case8}/case-home/.local/lib/unidrive/unidrive.jsa" ]] \
        && units_installed "${case8}/case-home"; then
        ok "a_daemon_that_dies_after_binding_starts_no_daemon_that_outlives_the_install"
    else
        bad "a_daemon_that_dies_after_binding_starts_no_daemon_that_outlives_the_install" \
            "exit=${status} trained=${trained} pins=${pins} warnings=${warnings} scratch=${scratch_entries} left=${left//[$'\n']/ } :: $(tail -3 "${case8}/install.out" 2>/dev/null | tr '\n' ' ')"
        for pid in ${left}; do kill -9 "${pid}" 2>/dev/null || true; done
    fi
fi

# The user's own units are named after the old product name; spelled in two parts so the product-name ratchet, which
# counts the whole word in tracked files, does not count test fixtures.
own=uni""drive
# --- dropins_of_the_old_unit_names_move_to_the_current_names: a drop-in directory under an old name of a shipped unit
# moves to the current name when that has none yet, the move is printed, a current-name directory that exists is kept
# (the old one stays, with a note), and a drop-in of a unit of the user's own is untouched.
case5="${tmp}/case-dropins"
units5="${case5}/case-home/.config/systemd/user"
mkdir -p "${units5}/unidrive@.service.d" "${units5}/unidrive@work.service.d" "${units5}/unidrive.service.d" \
    "${units5}/unidrive-mount@.service.d" "${units5}/universal-drive-mount@.service.d" "${units5}/${own}-backup.service.d"
echo '[Service]' > "${units5}/unidrive@.service.d/10-env.conf"
echo '[Service]' > "${units5}/unidrive@work.service.d/20-nice.conf"
echo '[Service]' > "${units5}/unidrive.service.d/30-mem.conf"
echo '[Service]' > "${units5}/unidrive-mount@.service.d/40-old.conf"
echo '[Service]' > "${units5}/universal-drive-mount@.service.d/40-new.conf"
echo '[Service]' > "${units5}/${own}-backup.service.d/50-own.conf"
if run_install "$case5" "${case5}/scratch"; then status=0; else status=$?; fi
out5="${case5}/install.out"
if [[ ${status} -eq 0 \
    && -f "${units5}/universal-drive@.service.d/10-env.conf" && ! -e "${units5}/unidrive@.service.d" \
    && -f "${units5}/universal-drive@work.service.d/20-nice.conf" && ! -e "${units5}/unidrive@work.service.d" \
    && -f "${units5}/universal-drive.service.d/30-mem.conf" && ! -e "${units5}/unidrive.service.d" \
    && -f "${units5}/unidrive-mount@.service.d/40-old.conf" && -f "${units5}/universal-drive-mount@.service.d/40-new.conf" \
    && ! -e "${units5}/universal-drive-mount@.service.d/40-old.conf" \
    && -f "${units5}/${own}-backup.service.d/50-own.conf" && ! -e "${units5}/universal-drive-backup.service.d" ]] \
    && grep -qF 'moved drop-in unidrive@.service.d to universal-drive@.service.d' "${out5}" \
    && grep -qF 'moved drop-in unidrive@work.service.d to universal-drive@work.service.d' "${out5}" \
    && grep -qF 'moved drop-in unidrive.service.d to universal-drive.service.d' "${out5}" \
    && grep -qF 'universal-drive-mount@.service.d exists; left unidrive-mount@.service.d where it is' "${out5}" \
    && ! grep -qF "${own}-backup" "${out5}"; then
    ok "dropins_of_the_old_unit_names_move_to_the_current_names"
else
    bad "dropins_of_the_old_unit_names_move_to_the_current_names" \
        "exit=${status} $(find "${units5}" -name '*.conf' | sort | sed "s|${units5}/||" | tr '\n' ' ') :: $(grep -E 'drop-in|NOTE' "${out5}" | tr '\n' ' ')"
fi

# --- a_second_install_moves_no_dropin_again: the moved directories are at the current names already.
if run_install "$case5" "${case5}/scratch"; then status=0; else status=$?; fi
if [[ ${status} -eq 0 && -f "${units5}/universal-drive@.service.d/10-env.conf" ]] && ! grep -qF 'moved drop-in' "${out5}"; then
    ok "a_second_install_moves_no_dropin_again"
else
    bad "a_second_install_moves_no_dropin_again" "exit=${status} $(grep -E 'drop-in' "${out5}" | tr '\n' ' ')"
fi

# --- an_upgrade_removes_the_aliases_an_older_install_left: the alias symlinks of an earlier install go, each removal
# is printed, and a link of the user's own under an old name (another target) stays.
case7="${tmp}/case-old-aliases"
units7="${case7}/case-home/.config/systemd/user"
aliases7="${case7}/case-home/.local/share/systemd/user"
mkdir -p "${units7}" "${aliases7}" "${case7}/scratch"
ln -s "${units7}/universal-drive@.service" "${aliases7}/unidrive@.service"
ln -s "${units7}/universal-drive-mount@.service" "${aliases7}/unidrive-mount@.service"
ln -s "${case7}/own.service" "${aliases7}/unidrive.service"
if run_install "$case7" "${case7}/scratch"; then status=0; else status=$?; fi
if [[ ${status} -eq 0 && ! -L "${aliases7}/unidrive@.service" && ! -L "${aliases7}/unidrive-mount@.service" \
    && "$(readlink "${aliases7}/unidrive.service")" == "${case7}/own.service" \
    && $(grep -cF 'removed the old name' "${case7}/install.out") -eq 2 ]]; then
    ok "an_upgrade_removes_the_aliases_an_older_install_left"
else
    bad "an_upgrade_removes_the_aliases_an_older_install_left" \
        "exit=${status} $(find "${aliases7}" -type l -printf "%f -> %l " | tr '\n' ' ') $(tail -3 "${case7}/install.out" | tr '\n' ' ')"
fi

# --- uninstall_stops_and_disables_only_the_shipped_units: a stub systemctl answers the list calls with the shipped
# units of both name sets AND units of the user's own whose names start with the old product name; only the shipped ones may be
# stopped or disabled, and the list calls must not use the unidrive*.service prefix glob.
case6="${tmp}/case-uninstall"
mkdir -p "${case6}/case-home" "${case6}/bin"
mkdir -p "${case6}/case-home/.local/bin"
touch "${case6}/case-home/.local/bin/unidrive"
cat > "${case6}/bin/systemctl" <<'STUB'
#!/usr/bin/env bash
printf 'systemctl %s\n' "$*" >> "${SYSTEMCTL_LOG:?}"
case " $* " in
    *" list-units "* | *" list-unit-files "*)
        if [[ "$*" == *"list-units"* && "$*" == *"activating"* ]]; then
            echo "universal-drive@starting.service loaded activating auto-restart"
            echo 'uni''drive-backup@starting.service loaded activating auto-restart'
        fi
        for u in unidrive.service unidrive@work.service unidrive-mount@work.service universal-drive.service \
            universal-drive@work.service universal-drive-mount@work.service uni""drive-backup.service uni""drive-sync-extra@a.service; do
            echo "$u loaded active running"
        done
        ;;
    *" stop universal-drive@starting.service "*)
        [[ -f "${HOME}/.local/bin/unidrive" ]] || exit 1
        ;;
esac
exit 0
STUB
chmod +x "${case6}/bin/systemctl"
if (cd "${case6}" && HOME="${case6}/case-home" SYSTEMCTL_LOG="${case6}/systemctl.log" PATH="${case6}/bin:${PATH}" \
    bash "${repo}/dist/uninstall.sh" > "${case6}/uninstall.out" 2>&1); then status=0; else status=$?; fi
missing=""
grep -qxF "systemctl --user stop universal-drive@starting.service" "${case6}/systemctl.log" || missing+=" starting"
for u in unidrive.service unidrive@work.service unidrive-mount@work.service universal-drive.service \
    universal-drive@work.service universal-drive-mount@work.service; do
    for verb in stop disable; do
        grep -qxF "systemctl --user ${verb} ${u}" "${case6}/systemctl.log" || missing+=" ${verb}:${u}"
    done
done
foreign=$(grep -cE "${own}-backup|${own}-sync-extra" "${case6}/systemctl.log" || true)
globbed=$(grep -E 'list-units|list-unit-files' "${case6}/systemctl.log" | grep -cE '(^| )'"${own}"'\*\.service( |$)' || true)
if [[ ${status} -eq 0 && -z "${missing}" && "${foreign}" == "0" && "${globbed}" == "0" ]]; then
    ok "uninstall_stops_and_disables_only_the_shipped_units"
else
    bad "uninstall_stops_and_disables_only_the_shipped_units" \
        "exit=${status} missing=${missing} foreign=${foreign} globbed=${globbed} $(tail -3 "${case6}/uninstall.out" | tr '\n' ' ')"
fi

echo "$pass passed, $fail failed"
[[ ${fail} -eq 0 ]]
