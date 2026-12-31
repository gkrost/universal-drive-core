# Load-flaky tests of 2026-12-07/08: the investigation record (#1349)

Three tests failed once each under machine load and passed alone. This file is the run record of
the investigation: what was run, at what scale, what was diagnosed, and what was not reproduced.
Claims below that a reader cannot take from the code cite the exact commands and counts.

Resolved by PR #1384 (2026-12-09); #1349 is closed.

## The three tests

1. `AsyncOpenReadsRaceTest` (`:app:hydration`): "latch not reached" timeout, 1 failure in about
   6 full-module runs during the IPC wave (issue body).
2. `IpcAuthServerTest.removing_a_refused_connection_leaves_unrelated_clients_registered`
   (`:app:sync`): the registry still listed extra connections after the 15 s wait; failed once in
   a full `check` (issue body; same test had failed twice on CI on 2026-11-30, PRs #1150/#1148,
   at the then 5 s wait — commit `ea645520`).
3. `OneDriveDownloadResumeTest` "a resumed download hashes through the staging's own channel…"
   (`:providers:onedrive`): NullPointerException once, in a full parallel `check` on #1370's
   branch (issue comment 2026-12-08T12:13Z; the failing run's log is no longer in the retained
   CI history — checked `gh run list` back 200 runs and `gh run view --log-failed` on every
   failure of 2026-12-08: 48098862832 gitleaks, 48098664932 Internxt, 48081443893 main, none
   contain this test).

## How the load was made

The lane's machine to itself; the load was a full `check` forced to rerun everything
(`./gradlew --console=plain -q -PnoCoverage --offline check --rerun-tasks`) in a second detached
worktree at `origin/main` (`c3fca561`), looping under both Gradle locks; the test loops took the
same locks, so lane and load interleaved (never ran two Gradle builds at once). Measured load
average 6–11 on 8 cores while both ran. The direct-JUnit loops (below) ran beside the check
without Gradle, which is the "in parallel with a full check" of the issue.

## What was run (all green unless named)

- Module loop: `:app:hydration:test --rerun :app:sync:test --rerun`, 8 iterations, green.
- Check loop: `check --rerun-tasks`, 7 iterations, green.
- Targeted: the two named classes together, `Tests: 4` and `Tests: 31`, green.
- Direct JUnit (compiled classes run by `org.junit.runner.JUnitCore`, no Gradle), under the
  check's saturation: `AsyncOpenReadsRaceTest` 120 solo-method + 60 whole-class runs;
  `IpcAuthServerTest` 60 solo-method + 60 whole-class runs + 12 rounds of all 31 `Ipc*Test`
  classes in one JVM; an aggressive churn harness (8 workers × 100 rounds of the churn test's
  scenario, `clientCount` watched at 20 ms) 65 runs; a dip-rise tracer sampling the registry at
  2 ms after the churn, 40 runs.
- None of the loops reproduced test 1 or test 2. The churn tracer measured the race of test 2:
  in 14 of 40 runs the registry dipped to the bystanders' count while the churn's backlog was
  still draining — the window the test's old poll/assert pair raced.

## What was diagnosed

- Test 1: the sequencing waits (the worker IS at its gate, the outcome IS delivered, the
  canceller HAS answered) were bounded at 10 s inside a 60 s test envelope; a loaded machine can
  outlast 10 s. Fixed in the test: every wait spans the envelope.
- Test 2: two independent observations — the wait's poll sample and the assert's fresh read.
  The wait exits at the first sample that reads the expected count (the tracer's 14 dips show
  that happens mid-drain), and the assert can then read a count that rose with a connection the
  accept loop admitted out of the listen backlog after the churn's workers had joined
  (`IpcServer.kt` accept loop admits by `clients.add` with no event; `since_last_request_ms` is
  the frozen injected clock in this test, so the failure listing's `0` names no state). Fixed in
  the test: wait rides the close events (one per registry leave) and asserts the settled sample;
  a sentinel client served after the churn proves the accept backlog drained before the count is
  trusted (admissions are otherwise invisible to both the count and the close events).
- Test 3: the only NPE-capable site in the file is the `range!!` where the resume request's
  Range header is read (`OneDriveDownloadResumeTest`, `onContent`, n ≥ 1). The premise of the
  resume contract — the broken body left bytes staged — was awaited with `awaitStagedBytes`
  (`docs` in `ResumeScript.kt`), bounded at 10 s; a reader starved past it on a loaded runner
  made attempt 1 end with nothing staged, the retry went whole-object without a Range, and the
  `!!` threw. Reproduced at will by collapsing the premise bound locally
  (`awaitStagedBytes(timeoutMs = 0)`): the named test failed with exactly
  `java.lang.NullPointerException` thrown from the MockEngine handler. Fixed: the premise bound
  is a staging-regression bound, not a load allowance (default 45 s), the staging-holds deadline
  of the named test's ranged body matches it, and a missing Range now fails naming the broken
  premise instead of throwing NPE.
  Since PR #1703 (#1693) `awaitStagedBytes` is gone: `StagedReset` (test fixtures) sends the last
  bytes of the broken body one by one until the partial file holds bytes, and a wait that runs out
  (still 45 s by default) fails the test with "The partial file held no byte …".

## Honest limits

Neither test 1 nor test 2 reproduced in-session despite the loops above; the mechanisms are
diagnosed from the failure sites' code paths, the CI history of 2026-11-30, and the measured
dip window. Test 3's mechanism was reproduced (premise collapsed locally), but the original
CI stack trace is gone, so the identification of the reported NPE with the `range!!` site rests
on it being the only NPE-capable site in the file. The red checks on PR #1384 show each fixed
test still failing under its mutation, with the full names and messages.
