# Pending-writes report (`status --pending --json`)

**Status:** implemented (`StatusCommand.kt` with `--pending`, `PendingWritesReport.kt`).

A client that is about to unregister or relocate the sync root of a stopped mount asks the engine whether writes are still owed to the cloud. The question has to work with no daemon running, so it is a CLI mode, not an IPC verb.

```
unidrive -p <profile> status --pending --json
```

The command prints exactly one line of JSON on stdout and exits 0 for every answer below (a usage error exits 2). It opens `state.db` read-only: no migration, no schema stamp, no provider built, no network. A test pins that `state.db` is byte- and mtime-identical afterwards and that nothing appears in the profile folder but SQLite's own empty `-wal` and `-shm` sidecars.

Without `--json`, `status --pending` keeps its human report (pending downloads and uploads).

## Reply

| member | type | meaning |
|---|---|---|
| `contract` | string | always `pending-writes` |
| `contract_version` | int | `1`. A client that does not know the value must not act on the reply. Additive members keep the version; a changed meaning raises it. |
| `profile` | string | the profile asked about |
| `answer` | string | one of the values below |
| `complete` | bool | true only for `ok`: the database was read in full |
| `daemon_running` | bool | a daemon holds the profile |
| `state_schema` | int or null | the schema stamp of the file itself, when it could be read (for `newer_schema`, the newer stamp) |
| `uploads` | object or null | present for `ok` only |
| `not_tracked` | string list | what `state.db` does not record: `deletes`, `moves` |

`uploads`:

| member | meaning |
|---|---|
| `count`, `bytes` | files that still wait for an upload, and their local bytes |
| `failed` | how many of `count` failed an earlier attempt |
| `kept_local` | rows the exclude patterns, ignore rules or the standing scope keep here for good: never uploaded, not counted in `count` |
| `gone` | rows whose local file is gone: nothing can upload them, not counted in `count` |
| `conflicts` | mirror profiles: files changed here and in the cloud that a one-way sync left for a normal sync, not counted in `count`; always 0 for a mount |

`count` is the rule `profile remove` gates on, so a client and the CLI never disagree.

## Answers

| `answer` | `complete` | meaning | what a client does |
|---|---|---|---|
| `ok` | true | read in full; `uploads` is the answer, zero included | act on `uploads.count` |
| `no_database` | false | the profile has no `state.db` (never synced, or removed) | no evidence either way; the client decides |
| `locked` | false | another process holds `state.db` past the busy timeout | try again later |
| `newer_schema` | false | written by a newer unidrive; `state_schema` is its stamp | do not act; upgrade |
| `unreadable` | false | damaged, not a database, or no schema stamp | do not act |
| `daemon_running` | false | a daemon holds the profile; its database is not read, so the answer is never raced | ask the daemon (`daemon.status`, `uploads.pending`); a mirror daemon has no `uploads` there, and plain `status --pending` counts from `state.db` |
| `profile_in_use` | false | another process (a sync watcher) holds the profile | try again later |

## What it does not cover

Only uploads are durable in `state.db`. A file deleted or moved in the sync root while no engine ran is found by the next scan, so a stopped profile cannot count it; `not_tracked` says so in every reply. An empty `uploads` is therefore "no upload is owed", not "the cloud matches the local folder".
