#!/usr/bin/env bash
# test-release-workflow.sh: structural tests of .github/workflows/release.yml (#1479). The workflow only fires on
# a tag push, so nothing exercises it between releases; these tests pin the pieces that make a waiting publish
# approval visible. Exit 0 when every case passes.
#   bash scripts/release/test-release-workflow.sh
#
# One named test per invariant:
#   the_workflow_file_parses_as_yaml
#   the_build_job_ends_with_a_summary_step_naming_the_run
#   the_summary_step_cannot_fail_the_build_job
#   the_commit_comment_is_posted_by_a_separate_job_outside_the_release_environment
#   the_write_token_sits_with_the_comment_job_not_the_build
#   the_comment_job_runs_no_third_party_action
#   a_failing_comment_does_not_fail_the_run
#   the_publish_job_still_waits_in_the_release_environment
#   the_tagging_checklist_lists_the_waiting_runs_and_the_cancel_same_day_rule
#   the_workflow_header_names_its_test_suite
#   the_release_jar_boots_on_the_runtime_jdk_before_it_is_staged
#   the_release_gate_says_a_red_jdk27_night_blocks_the_tag
set -u

here=$(cd "$(dirname "$0")" && pwd)
workflow="$here/../../.github/workflows/release.yml"
pass=0
fail=0
ok() { pass=$((pass + 1)); echo "ok   $1"; }
bad() { fail=$((fail + 1)); echo "FAIL $1: $2"; }

# job_block <job>: the lines of that job, from its header to the next job's header or comment.
job_block() {
    awk -v job="  $1:" '
        $0 == job { inside = 1; print; next }
        inside && /^  [A-Za-z][A-Za-z0-9_-]*:$/ { inside = 0 }
        inside { print }
    ' "$workflow"
}

# last_step <job>: the job's last `- name:` step, from its name line to the end of the job block
# (the next job's header or its leading comment ends the slice).
last_step() {
    job_block "$1" | awk '
        NR == 1 { next }
        /^  [^ ]/ { exit }
        /^      - name: / { buf = "" }
        { buf = buf $0 "\n" }
        END { printf "%s", buf }
    '
}

# One named test = begin/have/havent/finish. have greps fixed strings, havent greps an
# extended regex that must not match; the first failing assertion is the one reported.
name= failed=
begin() { name=$1; failed=; }
have() {
    [ -n "$failed" ] && return 0
    printf '%s\n' "$1" | grep -Fq -- "$2" || failed="no line contains '$2'"
}
havent() {
    [ -n "$failed" ] && return 0
    printf '%s\n' "$1" | grep -Eq "$2" && failed="a line matches '$2'"
}
finish() {
    if [ -n "$failed" ]; then bad "$name" "$failed"; else ok "$name"; fi
}

# --- the file is valid YAML: a syntax error would only surface at the next tag push --------------------------------

if python3 - "$workflow" <<'PYEOF'
import sys, yaml
yaml.safe_load(open(sys.argv[1]))
PYEOF
then
    ok "the_workflow_file_parses_as_yaml"
else
    bad "the_workflow_file_parses_as_yaml" "python3 yaml.safe_load failed, see its error above"
fi

build=$(job_block build)
notify=$(job_block notify)
publish=$(job_block publish)
whole=$(cat "$workflow")

# --- the wait is visible where the build ends ----------------------------------------------------------------------

begin "the_build_job_ends_with_a_summary_step_naming_the_run"
step=$(last_step build)
have "$step" 'GITHUB_STEP_SUMMARY'
have "$step" 'GITHUB_SERVER_URL'
have "$step" 'actions/runs/${GITHUB_RUN_ID}'
finish

begin "the_summary_step_cannot_fail_the_build_job"
step=$(last_step build)
have "$step" 'continue-on-error: true'
have "$step" 'GITHUB_STEP_SUMMARY'
finish

# --- the tag's commit learns about the wait from a job that only comments ------------------------------------------

begin "the_commit_comment_is_posted_by_a_separate_job_outside_the_release_environment"
have "$notify" '  notify:'
have "$notify" 'needs: build'
have "$notify" 'publish waits for approval: '
have "$notify" 'commits/${GITHUB_SHA}/comments'
have "$notify" 'actions/runs/'
havent "$notify" '^[[:space:]]*environment:'   # outside the release environment: no approval gate, no env secrets
havent "$notify" 'secrets\.'
havent "$notify" 'gradlew'                     # it only comments: no build runs under its write token
finish

begin "the_write_token_sits_with_the_comment_job_not_the_build"
have "$build" 'contents: read'
havent "$build" 'contents: write'
have "$notify" 'contents: write'
finish

begin "the_comment_job_runs_no_third_party_action"
havent "$notify" '^[[:space:]]*(-[[:space:]]*)?uses:'   # no action code executes under a write token no reviewer gates
finish

begin "a_failing_comment_does_not_fail_the_run"
have "$notify" 'continue-on-error: true'
have "$publish" '    needs: build'
havent "$publish" 'needs:.*notify'             # a red comment job can never block the release
finish

# --- the visibility must not weaken the gate it announces ----------------------------------------------------------

begin "the_publish_job_still_waits_in_the_release_environment"
have "$publish" 'environment: release'
have "$publish" 'contents: write'
finish

# --- the tagging checklist carries the listing and the written cancel rule -----------------------------------------

begin "the_tagging_checklist_lists_the_waiting_runs_and_the_cancel_same_day_rule"
have "$whole" 'gh run list --workflow release --status waiting'
have "$whole" 'stays tag-only'
have "$whole" 'cancelled the same day'
finish

begin "the_workflow_header_names_its_test_suite"
have "$whole" 'bash scripts/release/test-release-workflow.sh'
finish

# --- the shipped runtime is tested before a tag and before the jar is staged (#1721) --------------------------------

begin "the_release_jar_boots_on_the_runtime_jdk_before_it_is_staged"
before_staging=${build%%'- name: Stage release artefacts'*}
boot=${before_staging##*'- name: Set up runtime JDK'}
have "$build" '- name: Set up runtime JDK'
have "$boot" "java-version: '27'"
have "$boot" '- name: Boot the release jar on the runtime JDK'
havent "$boot" 'continue-on-error'
havent "$boot" 'gradlew'                       # the Gradle steps stay on JDK 25, before the switch
finish

begin "the_release_gate_says_a_red_jdk27_night_blocks_the_tag"
have "$whole" 'a red JDK 27 night blocks the tag'
have "$whole" 'gh run list --workflow nightly.yml'
finish

echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
