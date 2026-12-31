# Engine log

Several Universal Drive processes can run at once (a daemon per profile, `sync --watch`, one-shot commands), and a logback rolling
file is not safe for more than one writing process (gkrost/unidrive-cli#897: a process that rolls can replace the rolled
file of another, and the lines of the replaced file are in no file). So no rolling file has two writers:

| File (Windows: `%LOCALAPPDATA%\unidrive\`; Linux: `~/.local/share/unidrive/`) | Written by | Rolling |
|---|---|---|
| `unidrive-<profile>.log` | the one long-running process of that profile (`daemon run`, `sync --watch`), from the moment its profile is resolved | 10 MB per file and per day, five files, 50 MB in all (`unidrive-<profile>.<yyyy-MM-dd>.<n>.log`) |
| `unidrive.<yyyy-MM-dd>.log` | every other process (one-shot commands) and the first lines of every start, before the profile is known | one file per day, five days, 50 MB in all; logback prudent mode, so any number of processes may write it |
| `requests.<yyyy-MM-dd>.log` | every process, only at `UNIDRIVE_LOG_LEVEL=debug`: one line per HTTP request and response (`org.krost.unidrive.http.RequestId`) | one file per day, two days, 20 MB in all; prudent mode |

`scripts/dev/log-watch.sh` reads the engine logs (`unidrive*.log`). The logger `org.krost.unidrive` is at the level
`UNIDRIVE_LOG_LEVEL` sets (`warn`, `info` or `debug`; `info` by default, see [env-vars.md](env-vars.md)), so the DEBUG
events below reach the file only with `debug`; the console shows WARN and above (`core/app/cli/src/main/resources/logback.xml`,
`LogLevelPolicy`, `LogOwnership`). Every line passes through `UrlRedaction`
(`RedactingMessageConverter`), which keeps scheme, host and path of a URL and drops its query, so a pre-authenticated URL
that an exception quotes does not reach the file. Every line carries `[build] [profile] [scan]`; a grep of `scan=<id>` or
`[<id>]` gives the slice of one sync pass.

A WARN, ERROR or INFO line names a cloud path or file name by `LogPath` (`core/app/core`): 12 hex characters of an
HMAC-SHA256 under a random key, `log-path.key`, kept owner-only in the config folder. The same path gives the same text
within one install, so the lines about one file can be matched; without the key the text cannot be turned back into a
path. A site that hashes logs the clear path at DEBUG beside it. `core/app/cli/src/test/resources/log-path-guard-baseline.txt`
lists the sites that are left, and the local paths, ids and constants that stay in clear on purpose.

An HTTP attempt that ends without an answer logs one WARN, `request abandoned (<kind>): <provider> <endpoint class>
[<profile>] after <n> ms`, with kind `timeout` or `cancelled` and no request id, path or query (`RequestIdPlugin`). An
attempt that was cancelled because another request of its group failed (a parallel fetch whose sibling got a 400 or
timed out) logs the same line at DEBUG, ending `, cancelled by a failing sibling`, and counts as `cancelled` in the
metrics: the sibling's own failure is the WARN to read (#1387). A cancel by the caller, a shutdown, the upload watchdog's
cut and the attempt's own timeout stay WARN.

An exception's message can quote a path, so a WARN, ERROR or INFO line names the exception's class and the message goes to
the DEBUG line beside it (`LogPath.atDebug`); `log-message-guard-baseline.txt` lists the lines that keep it, each block with its reason. The same holds for an exception handed over whole, stack and all: `LogPath.atDebug(e)` as the last argument keeps it on the DEBUG line, and the list names the sites that keep it higher. The two ERROR lines for an unexpected error (IPC handler, daemon lifecycle) also print `LogPath.frames(e)`: class names and frames, no messages.

## Wall clocks

The log's timestamps are local: logback renders the file pattern's `%d` (`yyyy-MM-dd HH:mm:ss.SSS`) in the JVM's default
timezone — the pattern names no UTC — and nothing pins `user.timezone`. A reader that turns a line's stamp into an
instant must parse it as local time, with the date's own daylight-saving offset, never as UTC. This is a contract: a
change to UTC is a change for every reader that measures a window against these stamps (a busy-period check, for
example), and belongs in a change of its own that says so here.

## Per-file events

One shared helper, `org.krost.unidrive.engine.FileEvents` (`core/app/core`), writes the events of a file's way through
the engine. All of them go to the logger `org.krost.unidrive.FileEvents`, so a single logger setting switches them. The
`file_event` lines need `UNIDRIVE_LOG_LEVEL=debug`; at the default `info` only the INFO summaries are written.

```
file_event phase=<phase> path="<path>" [bytes=<n>] [ms=<n>] [retries=<n>] [key=value ...]     DEBUG
file_trace phase=<phase> path="<path>" [bytes=<n>] [key=value ...]                              TRACE
file_summary scan=<id> remote_changes=<n> uploads=<n> upload_bytes=<n> upload_ms=<n> upload_failed=<n> retries=<n> hash_bytes=<n> hash_ms=<n>     INFO
```

- `path` is always quoted (`"` and `\` escaped, control characters as `\n`, `\t`, `\uXXXX`), in the engine's own spelling
  (sync-relative, leading slash), and passed through `UrlRedaction`. Other values are numbers or words; a value with blanks is quoted.
- `bytes` is the size of the file's content that the phase concerns; `ms` the wall time of the phase; `retries` the earlier
  failed attempts of this upload by this process (a provider's own retries inside one call, for example on an HTTP 429,
  are not visible to the engine and are not counted).
- Events never carry exception text, tokens or URLs. A failure names the exception class (`error=ProviderException`).
- DEBUG: one to four lines per file and phase, never one per chunk. TRACE: `upload_progress`, once per 4 MiB and at the end.
- `file_summary` is INFO, once at the end of a sync pass that moved or saw something, and sums the pass: the same numbers a
  script gets by adding up the `file_event` lines of that `scan`. `remote_change` lines are capped at 2000 per pass; the
  summary says `remote_change_lines_suppressed=<n>` when the cap held lines back.

| `phase`            | written when                                                                                  | where |
|--------------------|-----------------------------------------------------------------------------------------------|-------|
| `pickup`           | the local watcher hands a debounced path to the next pass                                     | `LocalWatcher` |
| `remote_change`    | the cloud reports a file that is new (`state=new`), differs from the row (`changed`) or is gone (`deleted`); in the mount, a rename the cloud made is one `state=renamed from=<old> kind=file\|folder` line at the new path (one per renamed folder, not per row below it) beside an INFO line `rename seen in the cloud: <kind> <old> -> <new>` (both paths as `LogPath` hashes, clear at DEBUG) | `SyncEngine.logRemoteChanges` / `RemoteEnumeration` (`RemoteRenames`) |
| `upload_start`     | before `provider.upload`; `bytes` is the size on disk, `remote=` when the target path differs | `SyncEngine.applyUpload` / `MountEngine.uploadFromCache` |
| `upload_done`      | the provider answered (the cloud confirmed the bytes); `ms` is the whole call                 | `SyncEngine.applyUpload` / `MountEngine.uploadFromCache` |
| `upload_failed`    | the upload threw; `ms` until the failure, `error=<class>`                                     | `SyncEngine.applyUpload` / `MountEngine.uploadFromCache` |
| `hash_done`        | the SHA-256 of the sent bytes was recorded; `via=provider` (taken from the send pass, no read) or `via=file` (one more read, `ms` is its time) | `SyncEngine` / `Transfers` |
| `upload_confirmed` | the row of the uploaded file was written                                                      | `SyncEngine.applyUpload` / `MountEngine.uploadFromCache` |
| `upload_progress`  | TRACE only                                                                                    | `SyncEngine.applyUpload` / `MountEngine.uploadFromCache` |
| `download_start`, `download_done`, `download_failed` | provider call begins, returns staged plaintext, or throws | `Transfers` (mirror and mount) |
| `cache_store` | validated download placed in the mount cache | `MountEngine` |
| `hydrate_served`, `hydrate_failed` | cache readiness request returns or throws; `cache_hit` distinguishes warm and cold requests | `MountEngine` |
| `cache_evict` | a cache file was actually deleted; `reason=budget` or `reason=dehydrate` | `MountEngine` / `HydrationImpl` |
| `source_read`, `encrypt_done`, `encrypt_failed` | Internxt's source encryption pass completes or fails | `InternxtProvider` |
| `download_progress` | TRACE ciphertext bytes received, at coarse intervals and the declared size | `InternxtProvider` |
| `upload_skipped` | mount cache content already matches the cloud | `MountEngine` |

Reading a run: `grep 'file_event phase=upload_done'` gives bytes and wall time per file; the sum of `bytes` over `upload_done`
lines against the process's own read and write counters tells the amplification (#393); `hash_done via=file` counts the
files the engine had to read a second time.

### Summarizing a captured run

```sh
python scripts/dev/file-events.py run.log run.log.1
python scripts/dev/file-events.py --per-file run.log
python -m unittest discover -s scripts/dev -p test_file_events.py
```

Supply only the files from the run being measured, once each. The tool emits JSON grouped by phase (and optionally path),
ignores TRACE progress and INFO summaries, and rejects malformed event records. `byte_samples` and `duration_samples`
say how many events supplied a measurement: zero samples means unknown, not zero work. `recovered_retries` sums prior
failed engine attempts on successful transfers only; failure events are counted separately. Mount download retry history
survives successive requests within the process. Histories are bounded and reset on restart, so these are not lifetime totals.

Mount operations write an INFO summary per hydration, upload or eviction, and enumeration writes one per changed poll.
Download, hydration and cache totals use `<phase>_count`, `<phase>_bytes` and `<phase>_ms`; upload summaries retain the
existing fields. A mount summary's `scan` identifies the operation type, not a unique request. Use the log's profile and
scan context to select a run before combining files; `--per-file` groups identical paths across the supplied logs.

Interpret the phases separately:

- `upload_start` and `download_start` carry the expected content size, not completed bytes. Use the corresponding
  `*_done` events for completed transfer totals.

- `download_done` measures the provider call and its plaintext receipt. A subsequent validation or cache placement can
  still fail, producing `hydrate_failed`. Partial failed downloads have no byte measurement at this layer.
- `hydrate_served` means the cache path is ready, with its current full file size. It does not measure the bytes a client
  subsequently reads. A warm hit adds served bytes but no downloaded bytes. Its duration includes lock waiting.
- `source_read` and `encrypt_done` describe the same Internxt streaming pass and overlap. Their time is also inside
  `upload_done`; do not add the durations. Other providers need no encryption pass and do not emit these events.
- Durations are summed operation milliseconds, not elapsed run time: transfers can overlap. Byte counts are content
  bytes, not socket traffic or process disk counters. TLS, metadata, failed partial transfers, provider-internal retries
  and unrelated process I/O explain differences from external samplers. TRACE download progress is cumulative per
  attempt; it is not additional completed bytes.
- `cache_evict` covers budget reclamation and explicit dehydration, not every deletion caused by remote replacement,
  corruption cleanup or unlink. Refused eviction and an already absent file produce no successful eviction event.

The logger remains bounded by log rotation; capture all rotated files before they expire. Remote-change detail remains
capped per pass, with suppression recorded in the summary, so a truncated run cannot supply an exhaustive item audit.

### Writing an event from another module

```kotlin
FileEvents.event(FileEvents.Phase.CACHE_EVICT, path, bytes = freed, ms = tookMs, extra = listOf("reason" to "unpin"))
```

Pass a `FileEventTally` as `tally =` to have the event counted in a pass summary (the sync engine owns one). Keep the rate to a
line per file and phase; byte-level detail goes through `FileEvents.trace`, guarded by `FileEvents.traceEnabled()`.

To see TRACE, run the daemon with its own logback configuration (`-Dlogback.configurationFile=...`) that sets
`<logger name="org.krost.unidrive.FileEvents" level="TRACE"/>`.
