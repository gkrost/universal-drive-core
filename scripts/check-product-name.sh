#!/usr/bin/env bash
# check-product-name.sh: the product-name ratchet of the rename to Universal Drive (#1480, #1461).
#
#   scripts/check-product-name.sh              fail unless every file holds exactly its recorded count of product-name strings
#   scripts/check-product-name.sh --base REF   fail when a file holds more than its count in the baseline at REF
#   scripts/check-product-name.sh --lower      rewrite the baseline to the current counts; refused when any file grew
#   scripts/check-product-name.sh --list       print every counted line (path:line: text), to find what to rename
#
# Counted: every "unidrive", in any case (UniDrive, Unidrive, UNIDRIVE, ...), in a tracked text file, after the
# allow-list below has taken out the names that stay by decision. The baseline (scripts/product-name-baseline.txt)
# records the count per file, and each file is held to its own count: a new name in one file is not hidden by a rename
# in another. A count that went down fails too, until scripts/check-product-name.sh --lower records it in the baseline
# and the baseline is committed with the rename. CI runs the base branch's copy of this script with --base on a pull
# request, so a pull request can neither raise the baseline nor widen ALLOWED for itself. A name that stays by decision
# belongs in ALLOWED, in a pull request of its own, never in the baseline.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
BASELINE=scripts/product-name-baseline.txt

# Files not counted at all: history (dated records keep the name they were written with: a file with a date in its
# name, the ADRs, audits and benchmarks), tests (never shipped or shown; their expectations follow the main sources,
# which are counted), the frozen names, and the ratchet's own files. The living docs under docs/dev are counted.
EXCLUDED=(
  ':(exclude,glob)**/CHANGELOG*'
  ':(exclude,glob)docs/dev/**/*20[0-9][0-9]-[0-9][0-9]*'
  ':(exclude,glob)docs/dev/adr/**'
  ':(exclude,glob)docs/dev/audits/**'
  ':(exclude,glob)docs/dev/benchmarks/**'
  ':(exclude,glob)docs/adr/**'
  ':(exclude,glob)docs/audits/**'
  ':(exclude,glob)docs/benchmarks/**'
  ':(exclude)site/releases/index.html'
  ':(exclude,glob)**/src/test/**'
  ':(exclude,glob)**/src/testFixtures/**'
  ':(exclude,glob)**/FrozenNames*.kt'
  ':(exclude)scripts/check-product-name.sh'
  ':(exclude)scripts/test-check-product-name.sh'
  ":(exclude)$BASELINE"
)

# The command's subcommands, for the command examples below.
SUBCOMMANDS='auth|autostart|backup|logout|sync|mount|daemon|refresh|apply|sweep|status|verify|doctor|get|ls|free|pin|unpin|quota|log|profile|vault|xtra|conflicts|pending|scope|relocate|share|trash|rm|dedupe|versions|migrate|ts'

# Names that stay (decided 2026-12-12, #1461): taken out of each line before counting. POSIX extended regular
# expressions, case-sensitive, applied in this order. The frozen names are listed exactly: a new stored or wire name
# joins FrozenNames (and this list) by decision, never by a wildcard.
ALLOWED=(
  # the Java package and the Gradle group (also as a path), and the root project's name
  'org[./]krost[./]unidrive[A-Za-z0-9_.-]*'
  'rootProject\.name = "unidrive"'
  # repository references: gkrost/unidrive-cli#NNN, URLs, the sibling repositories; links to the history files
  'gkrost/unidrive[A-Za-z0-9_-]*'
  'docs/dev/[^[:space:]"`)]*'
  # environment variables
  'UNIDRIVE_[A-Z0-9_]*'
  # the frozen names (core/app/core/src/main/kotlin/org/krost/unidrive/FrozenNames.kt)
  'unidrive-xtra(-tink| aes-gcm-sym)'
  'unidrive[/:]credential-seal'
  'unidrive-(dpapi|keyed|secret-service|keychain)-v1'
  'unidrive-ipc(-v2)?'
  'unidrive-presence-v1'
  'unidrive-[^[:space:]"`/]*\.sock'
  'unidrive-sha256-v1'
  '\.unidrive\.ignore'
  '\.unidrive-(trash|versions|download|replaced|write-probe|prev|move|rename|case|verify|cds-probe)'
  'unidrive-tmp'
  'unidrive-(vault|xtra)-pass'
  'unidrive[.-][^[:space:]"`/]*\.log'
  'unidrive:(trash|backups|view)'
  'unidrive-scope-v1'
  'unidrive-stream:'
  'unidrive\.vbs'
  'unidrive-watch\.cmd'
  'unidrive/(hydration|ignore-rules)'
  'unidrive\.(client\.version|secret-service|aot|jsa)'
  'unidrive-(cli|win)'
  # the domain (and its mail addresses)
  'unidrive\.krost\.org'
  # the command: an example in backticks, <code> or single quotes ("run `unidrive vault init`"), with an option, a
  # subcommand at the start of a line or a string or after a colon or parenthesis (help text: "Add one with: unidrive
  # profile add", the message prefix "unidrive refresh: ..."), its usage line, its name (Main, the jar build,
  # install.sh), the scripts that look it up on the PATH, a process command line that names it (ProcessLock), and the
  # installed launcher. Prose about the product ("an older unidrive") is counted.
  "\`unidrive( [^\`]*)?\`"
  '<code>unidrive( [^<]*)?</code>'
  "'unidrive (-[^']*|($SUBCOMMANDS)( [^']*)?)'"
  'unidrive --?[A-Za-z]'
  "(^|[\"(]|: ) *unidrive ($SUBCOMMANDS)( |$|[,.:)\"<])"
  '[Uu]sage: unidrive '
  "[\"']unidrive: "
  'name = "unidrive",'
  'archiveBaseName\.set\("unidrive"\)'
  'startsWith\("unidrive"\) && [A-Za-z.]*endsWith\("\.(jar|service)"\)'
  'resolve_jar "[^"]*" "unidrive"'
  "which\\(['\"]unidrive['\"]\\)"
  'command\.contains\("unidrive"\)'
  '/bin/unidrive'
  'unidrive\*\.(jar|service)'
  # jar and asset names, the launchers, the Linux mount's binary
  'unidrive-[^[:space:]"`/]*\.(jar|asc|sha256|bom\.json)'
  'unidrive\.(jar|sh|ps1|cmd)'
  'unidrive-releases\.gpg'
  'unidrive-mount'
  # the systemd units, kept as aliases after their rename (#1484)
  'unidrive(@[^[:space:]"`/]*)?\.service'
  # directories
  '\.(config|cache)/unidrive'
  '\.local/(share|lib|bin|state)/unidrive'
  '[Aa][Pp][Pp][Dd][Aa][Tt][Aa]%?[\\/]+unidrive'
  '/usr/lib/unidrive'
  '(~|%h)/unidrive/'
  "(config|cache|share|APPDATA)['\"]?\\)? *[/ ] *['\"]unidrive['\"]"
  # the command's own name where it is a process name or a log or build line, not a statement about the product
  # (decided 2026-12-20, #1481): the daemon's start log line (Main.kt), the header of the coroutine dump
  # (CoroutineDebug.kt, which CoroutineDebugTest pins), the Gradle deploy output (core/app/cli/build.gradle.kts), the
  # names of the threads (a thread dump and a log line name the process, so they keep the command's name) and the
  # title of the gitleaks configuration. The threads are listed exactly; a new thread name does not join by wildcard.
  'log\.info\("unidrive \{\} starting'
  'unidrive coroutine dump:'
  'Deployed unidrive '
  '"unidrive-(watcher-coalescer|http|sync-shutdown|exit-watchdog|internxt-notifications-refresh|onedrive-notifications)"'
  'unidrive gitleaks config(uration)?'
  # internal code identifiers (camelCase, snake_case, dotted keys), which may stay
  'unidrive\.[a-z][A-Za-z]*'
  '[A-Za-z0-9_]+[Uu]nidrive[A-Za-z0-9_]*'
  '[Uu]nidrive[A-Z0-9_][A-Za-z0-9_]*'
)

usage() { sed -n '2,7p' "$0" >&2; exit 2; }

mode=check
base=
while (($#)); do
  case "$1" in
    --lower) mode=lower ;;
    --list) mode=list ;;
    --base) base=${2:?--base needs a git ref}; shift ;;
    *) usage ;;
  esac
  shift
done

# Prints "<count> <path>" for every file with a counted name, sorted by path; with $1 = list, the counted lines instead.
measure() {
  git grep -I -i -n -z -e unidrive -- . "${EXCLUDED[@]}" | tr '\0' '\t' |
    awk -F '\t' -v mode="${1:-count}" '
      FNR == NR { allowed[++n] = $0; next }
      {
        path = $1; line = $2
        text = substr($0, length(path) + length(line) + 3)
        for (i = 1; i <= n; i++) gsub(allowed[i], "~", text)
        c = gsub(/[Uu][Nn][Ii][Dd][Rr][Ii][Vv][Ee]/, "&", text)
        if (c == 0) next
        if (mode == "list") print path ":" line ": " text
        else counts[path] += c
      }
      END { if (mode != "list") for (p in counts) print counts[p], p }
    ' <(printf '%s\n' "${ALLOWED[@]}") - |
    LC_ALL=C sort -k2
}

total() { awk '!/^#/ && NF == 2 { t += $1 } END { print t + 0 }'; }

if [[ $mode == list ]]; then
  measure list
  exit 0
fi

current=$(measure)
now=$(total <<< "$current")

if [[ -n $base ]]; then
  recorded=$(git show "$base:$BASELINE" 2>/dev/null) || {
    echo "check-product-name: no $BASELINE at $base; checking against the working tree's baseline" >&2
    recorded=$(< "$BASELINE")
  }
else
  recorded=$(< "$BASELINE")
fi
recorded_total=$(total <<< "$recorded")

# Prints "<now> <recorded> <path>" for every file whose count differs from its record.
compare() {
  awk '
    FNR == NR { if (!/^#/ && NF == 2) rec[$2] = $1; next }
    { now[$2] = $1 }
    END {
      for (p in now) if (now[p] != rec[p] + 0) printf "  %5d %5d  %s\n", now[p], rec[p] + 0, p
      for (p in rec) if (!(p in now)) printf "  %5d %5d  %s\n", 0, rec[p], p
    }
  ' <(printf '%s\n' "$recorded") <(printf '%s\n' "$current") | LC_ALL=C sort -k3
}

# Renames since the baseline's reference ("<new path>\t<old path>"): against the base branch with --base, otherwise
# since the commit that last wrote the baseline.
renames() {
  local ref=${base:-$(git log -1 --format=%H -- "$BASELINE" 2>/dev/null)}
  [[ -n $ref ]] || return 0
  git diff -M --name-status "$ref" -- 2>/dev/null | awk -F '\t' '$1 ~ /^R/ { print $3 "\t" $2 }'
}

# Prints "<now> <recorded> <path>" for the counts that may not pass: a file above its record, or a new path above the
# count of the recorded path git sees it renamed from (#1484 moves unit files). Only a rename carries a count over: a
# deleted file, or a renamed file whose names are gone, pays for nothing else.
grown() {
  awk -F '\t' '
    FILENAME == ARGV[1] { if ($0 !~ /^#/) { split($0, f, " "); if (f[2] != "") rec[f[2]] = f[1] }; next }
    FILENAME == ARGV[2] { from[$1] = $2; next }
    { split($0, f, " "); now[f[2]] = f[1] }
    END {
      for (p in now) {
        if (p in rec) { if (now[p] > rec[p]) printf "  %5d %5d  %s\n", now[p], rec[p], p; continue }
        src = from[p]
        credit = (src != "" && (src in rec) && !(src in now)) ? rec[src] : 0
        if (now[p] > credit) printf "  %5d %5d  %s\n", now[p], credit, p
      }
    }
  ' <(printf '%s\n' "$recorded") <(renames) <(printf '%s\n' "$current") | LC_ALL=C sort -k3
}

above=$(grown)
if [[ -n $above ]]; then
  if [[ $mode == lower ]]; then
    echo "check-product-name: these files hold more product-name strings than recorded; the baseline is never raised" >&2
  else
    echo "check-product-name: $now product-name strings (UniDrive/unidrive) in tracked files, baseline ${base:+at $base }$recorded_total (#1480)." >&2
    echo "Files above their recorded count (now, recorded, path):" >&2
  fi
  printf '%s\n' "$above" >&2
  echo "Use the product name (ProductNames.PRODUCT_NAME in code). A name that stays by decision goes into ALLOWED in" >&2
  echo "scripts/check-product-name.sh, in a pull request of its own. scripts/check-product-name.sh --list shows every counted line." >&2
  exit 1
fi

if [[ $mode == lower ]]; then
  {
    echo "# Product-name strings per file, counted by scripts/check-product-name.sh (#1480). Only goes down:"
    echo "# rewrite it with scripts/check-product-name.sh --lower after a rename lowered the count."
    printf '%s\n' "$current"
  } > "$BASELINE"
  echo "check-product-name: baseline lowered from $recorded_total to $now"
  exit 0
fi

# Against the base branch only a rise fails: the pull request's own baseline records its renames.
if [[ -n $base ]]; then
  echo "check-product-name: $now product-name strings, no file above its count in the baseline at $base ($recorded_total)"
  exit 0
fi

below=$(compare)
if [[ -n $below ]]; then
  echo "check-product-name: $now product-name strings, baseline $recorded_total; the baseline no longer matches (now, recorded, path):" >&2
  printf '%s\n' "$below" >&2
  echo "Lock the gain in: run scripts/check-product-name.sh --lower and commit $BASELINE." >&2
  exit 1
fi
echo "check-product-name: $now product-name strings, at the baseline"
