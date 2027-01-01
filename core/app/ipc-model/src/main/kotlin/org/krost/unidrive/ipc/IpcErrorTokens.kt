package org.krost.unidrive.ipc

/**
 * The registry of the daemon's stable error tokens (gkrost/unidrive-cli#266): every value the wire `error` member of a
 * reply or event may carry, and the one generic token, [ProviderError], that answers where the provider's own free text
 * used to. The token tables are the cross-repo contract the clients match on: ipc-write-protocol.md section 7,
 * ipc-authentication.md section 6 and the `auth check` verb (cli-auth-check.md) name them; the golden corpus and the
 * daemon's own error literals are pinned against this registry by the invariant tests (`every_corpus_error_is_a_registry_token`,
 * `every_error_literal_in_the_daemon_code_is_a_registry_token` in :app:cli, `the_bare_tokens_the_linux_mount_matches_exactly_stay_bare`
 * in :app:hydration), and every line [IpcWire] encodes is checked against it in every test run (gkrost/unidrive-cli#1332).
 *
 * [parameterised] marks a token whose wire form carries a payload after `": "` (`parent_gone: /Trashed folder`,
 * `remote_incomplete: got 298844160 of 360951317 bytes`); the text before `": "` is the token a client matches, exactly
 * for the bare ones (the Linux mount answers EBUSY on `busy`, ENOENT on `not_found`, ...). A token marked bare never
 * gains a suffix. Since contract level 31 (`error.tokens:v1`), the provider's free text no longer rides in `error` at
 * all: it answers [ProviderError] and the redacted text moves to `ErrorReply.message`.
 */
enum class IpcErrorTokens(
    val token: String,
    val parameterised: Boolean,
) {
    // ipc-write-protocol.md section 7: the hydration verbs' refusals (bare).
    UnknownPath("unknown_path", false),
    ParentNotFound("parent_not_found", false),
    PathExists("path_exists", false),
    NewPathExists("new_path_exists", false),
    OldPathNotFound("old_path_not_found", false),
    NewParentNotFound("new_parent_not_found", false),
    PathIsFolder("path_is_folder", false),
    PathIsFile("path_is_file", false),
    NotEmpty("not_empty", false),
    PermanentUnsupported("permanent_unsupported", false),
    Conflict("conflict", false),
    InvalidPath("invalid_path", false),
    InvalidMtimeMs("invalid_mtime_ms", false),
    OutsideScope("outside_scope", false),
    ReadOnly("read_only", false),
    Busy("busy", false),
    InvalidAsync("invalid_async", false),
    InvalidStream("invalid_stream", false),
    InvalidHandleId("invalid_handle_id", false),
    NameClash("name_clash", false),
    Excluded("excluded", false),
    Cancelled("cancelled", false),
    NameCollidesAfterNormalisation("name_collides_after_normalisation", false),

    // section 7: the refusals whose payload rides after ": ".
    SimilarName("similar_name", true),
    NameIncompatible("name_incompatible", true),
    BlockedByParent("blocked_by_parent", true),
    ParentGone("parent_gone", true),
    UnresolvableRow("unresolvable_row", true),
    ContentRefused("content_refused", true),
    UnsupportedObject("unsupported_object", true),
    RemoteObjectMissing("remote_object_missing", true),
    RemoteIncomplete("remote_incomplete", true),
    PlanLimit("plan_limit", true),
    // gkrost/universal-drive-core#1588: an upload through a stored `shared:` id, refused before any request.
    SharedItemReadOnly("shared_item_read_only", false),

    // section 7: the reads' state tokens and the paused gate.
    NotFound("not_found", false),
    Paused("paused", false),
    VersionChanged("version_changed", false),

    // section 7: request-level and view/history refusals.
    UnknownView("unknown_view", false),
    UnknownSource("unknown_source", false),
    ReportNotRecorded("report_not_recorded", false),
    InvalidSinceSeq("invalid_since_seq", false),
    MissingRunId("missing_run_id", false),
    MissingKind("missing_kind", false),
    InvalidOffset("invalid_offset", false),
    InvalidLimit("invalid_limit", false),
    InvalidCursor("invalid_cursor", false),
    UnknownVerb("unknown_verb", false),
    MissingVerb("missing_verb", false),
    MissingHandleId("missing_handle_id", false),
    MissingPath("missing_path", false),
    MissingCachePath("missing_cache_path", false),
    MissingAttemptId("missing_attempt_id", false),
    UnknownAttempt("unknown_attempt", false),
    StaleAttempt("stale_attempt", false),
    InvalidRev("invalid_rev", false),
    MissingOldPath("missing_old_path", false),
    MissingNewPath("missing_new_path", false),
    MissingLocalPath("missing_local_path", false),
    MissingPrefix("missing_prefix", false),
    WrongMode("wrong_mode", false),
    VersionConflict("version_conflict", false),
    UnsyncedInRemovedScope("unsynced_in_removed_scope", false),
    TooManyClients("too_many_clients", false),

    // `too_many_handles`: ipc-write-protocol.md section 5 (an async read's completed event carries it as the
    // failure token). The two space deferrals: the corpus's history rows (`space_reason`) and
    // unidrive-daemon-design.md (the quota hold, the history's space rows).
    TooManyHandles("too_many_handles", false),
    LocalSpace("local_space", false),
    RemoteSpace("remote_space", false),

    // hydration.matches_local and hydration.locate (archive#1219, gkrost/unidrive-cli#632).
    InvalidLocalPath("invalid_local_path", false),
    LocalFileUnreadable("local_file_unreadable", false),
    NotSupported("not_supported", false),
    FolderUnknown("folder_unknown", false),
    NotParentGone("not_parent_gone", false),
    TooManyIds("too_many_ids", false),
    CreateFailed("create_failed", false),

    // hydration.pin / hydration.unpin (gkrost/universal-drive-core#1450).
    MissingPattern("missing_pattern", false),
    InvalidPattern("invalid_pattern", false),
    NoSuchRule("no_such_rule", false),

    // hydration.set_times (#968): the request names no time to set.
    MissingMtimeMs("missing_mtime_ms", false),

    // The generic answer where the provider's own code failed: the redacted text is `message` (level 31).
    ProviderError("provider_error", false),

    // The held-delete sweep token (gkrost/unidrive-cli#798, ipc-write-protocol.md section 3.11): the sweep's own
    // verbs' refusals, and the sweep check of a delete that carries a `sweep_id` (a marked delete without one
    // answers SweepRequired under `require_presence = "destructive"`).
    SweepRequired("sweep_required", false),
    SweepUnknown("sweep_unknown", false),
    SweepNotSealed("sweep_not_sealed", false),
    SweepItemUnknown("sweep_item_unknown", false),
    // gkrost/unidrive-cli#1356: a spent item whose delete did not land ok; nothing runs, the client asks for a new approval.
    SweepItemNotLanded("sweep_item_not_landed", false),
    SweepMismatch("sweep_mismatch", false),
    SweepStoreFailed("sweep_store_failed", false),
    // gkrost/unidrive-cli#1330: a refused delete whose item could not be given back; the item stays spent.
    SweepUnspendFailed("sweep_unspend_failed", false),
    InvalidItems("invalid_items", false),
    InvalidCount("invalid_count", false),
    InvalidItemsHash("invalid_items_hash", false),
    MissingSweepId("missing_sweep_id", false),

    // The `refresh.done` / `enumerate.done` terminal events' other tokens (unidrive-daemon-design.md section 4.2).
    EngineGuard("engine_guard", false),
    Shutdown("shutdown", false),
    NotRetryable("not_retryable", false),
    HistoryUnavailable("history_unavailable", false),
    IdempotencyConflict("idempotency_conflict", false),

    // ipc-authentication.md section 6.
    AuthRequired("auth_required", false),
    AuthFailed("auth_failed", false),
    Forbidden("forbidden", false),
    // gkrost/unidrive-cli#1119: a read-scope connection past its provider budget (sections 1a and 6). The wait rides in
    // the reply's `retry_after_ms` member, never after ": ", so the token stays bare.
    RateLimited("rate_limited", false),
    PresenceRequired("presence_required", false),
    PresenceInvalid("presence_invalid", false),
    PresenceExpired("presence_expired", false),
    PresenceDisabled("presence_disabled", false),
    InvalidPublicKey("invalid_public_key", false),
    MissingProof("missing_proof", false),
    VaultAbsent("vault_absent", false),
    AnchorWriteFailed("anchor_write_failed", false),
    HandlerThrew("handler_threw", false),

    // cli-auth-check.md (the `auth check` verdicts and its CLI).
    NotSignedIn("not_signed_in", false),
    CredentialsRejected("credentials_rejected", false),
    NetworkError("network_error", false),
    Unsupported("unsupported", false),
    CredentialSealed("credential_sealed", false),
    CredentialProtectionUnavailable("credential_protection_unavailable", false),
    InvalidTimeout("invalid_timeout", false),

    // The vault verbs.
    VaultBadPassphrase("vault_bad_passphrase", false),

    /**
     * The vault is locked: the Internxt sign-in verbs while it is, and (contract level 35, gkrost/unidrive-cli#1329) every
     * documented verb outside the locked set on a daemon that started locked, until its provider tail serves.
     */
    VaultLocked("vault_locked", false),
    AlreadyUnlocked("already_unlocked", false),
    MissingPassphrase("missing_passphrase", false),
    InvalidPassphrase("invalid_passphrase", false),
    PassphraseRequired("passphrase_required", false),
    EmptyPassword("empty_password", false),
    MissingPassword("missing_password", false),
    InvalidPassword("invalid_password", false),

    // The sign-in verbs (auth.login / auth.begin / auth.complete).
    BadCredentials("bad_credentials", false),
    AccountChanged("account_changed", false),
    TfaInvalid("tfa_invalid", false),
    NoDeviceCodeFlow("no_device_code_flow", false),

    // The daemon.pause verb.
    InvalidUntil("invalid_until", false),
    UntilInPast("until_in_past", false),

    // trash.restore and trash.list (the provider's own trash).
    NotInTrash("not_in_trash", false),
    NameTaken("name_taken", false),

    // trash.empty: the trash no longer holds the expected_count or expected_bytes the caller approved (the reply says what it holds).
    TrashChanged("trash_changed", false),
    InvalidExpectedCount("invalid_expected_count", false),
    InvalidExpectedBytes("invalid_expected_bytes", false),

    // trash.purge: no `ids` (absent, not an array, empty), or a member that is not a non-empty string.
    MissingIds("missing_ids", false),
    InvalidIds("invalid_ids", false),

    NotAVersion("not_a_version", false),
    AlreadyCurrent("already_current", false),
    MissingGroup("missing_group", false),
    UnknownGroup("unknown_group", false),
    MissingLevel("missing_level", false),
    InvalidLevel("invalid_level", false),
    InvalidTtlMs("invalid_ttl_ms", false),
    MissingAction("missing_action", false),
    InvalidDurationMs("invalid_duration_ms", false),

    // The remaining request-validation refusals the corpus pins.
    InvalidRequest("invalid_request", false),
    InvalidAction("invalid_action", false),
    InvalidAuto("invalid_auto", false),
    InvalidDirection("invalid_direction", false),
    InvalidDryRun("invalid_dry_run", false),
    InvalidEndpointClass("invalid_endpoint_class", false),
    InvalidFilters("invalid_filters", false),
    InvalidForceDelete("invalid_force_delete", false),
    InvalidIncluded("invalid_included", false),
    InvalidIsDir("invalid_is_dir", false),
    InvalidListExcluded("invalid_list_excluded", false),
    InvalidOrder("invalid_order", false),
    InvalidParamsHash("invalid_params_hash", false),
    InvalidPathPrefix("invalid_path_prefix", false),
    InvalidPaths("invalid_paths", false),
    InvalidPrefix("invalid_prefix", false),
    InvalidRange("invalid_range", false),
    InvalidReason("invalid_reason", false),
    InvalidReset("invalid_reset", false),
    InvalidResult("invalid_result", false),
    InvalidSuperseded("invalid_superseded", false),
    InvalidTarget("invalid_target", false),
    InvalidTimeRange("invalid_time_range", false),
    MissingEmail("missing_email", false),
    MissingFolder("missing_folder", false),
    MissingHandle("missing_handle", false),
    MissingId("missing_id", false),
    MissingIncluded("missing_included", false),
    MissingReason("missing_reason", false),
    MissingRemoteIds("missing_remote_ids", false),
    MissingVersion("missing_version", false),

    // The sign-in verbs' own refusals (auth.begin, auth.complete, auth.login): wire tokens that long predate the registry's scan.
    SignInUnavailable("sign_in_unavailable", false),
    InternalError("internal_error", false),

    // gkrost/unidrive-cli#1332: wire tokens the literal scan never saw, because they reach the wire through a typed reply's
    // default, a constant, a helper or another module's error type. The encode-site check (IpcWire) now sees them.
    // ignore.explain: a batch over the cap (the reply carries `max`).
    TooManyPaths("too_many_paths", false),

    // auth.logout: uploads still on their way (the reply carries the counts and the first paths); a `force` that is not a flag.
    UploadsPending("uploads_pending", false),
    InvalidForce("invalid_force", false),

    // The vault verbs: an unlock that failed for another reason than the passphrase, a vault write that failed (the vault is
    // kept as it was), and the Internxt sign-in verbs on a daemon whose profile is no Internxt one (also auth.login).
    VaultUnlockFailed("vault_unlock_failed", false),
    VaultWriteFailed("vault_write_failed", false),
    LoginNotSupported("login_not_supported", false),

    // history.retry (unidrive-daemon-design.md section 4.8): no history or mount to retry from, the answer could not be put on
    // file, and the admission checks of the mount (the cache copy is gone, the quota hold stands, the provider refused these
    // bytes, the cloud version moved since the edit began).
    RetryUnavailable("retry_unavailable", false),
    QueueUnavailable("queue_unavailable", false),
    SourceChanged("source_changed", false),
    QuotaHold("quota_hold", false),
    RefusedBytes("refused_bytes", false),
    DestinationChanged("destination_changed", false),

    // scope.get (the cloud root could not be listed) and scope.set (a `version` that is not a string; config.toml could not
    // take the new set: not written, sync_path over several lines, unparsable, the profile gone from it, or an edit that
    // does not read back as written).
    InvalidVersion("invalid_version", false),
    ListingFailed("listing_failed", false),
    WriteFailed("write_failed", false),
    UnsupportedLayout("unsupported_layout", false),
    ConfigInvalid("config_invalid", false),
    ProfileNotFound("profile_not_found", false),
    InvalidValue("invalid_value", false),

    // metrics.query: the metrics file cannot be read.
    Unavailable("unavailable", false),

    // The sign-in verbs' pass-throughs (auth.begin, auth.complete, auth.login): the provider's sign-in step refused or failed.
    FlowExpired("flow_expired", false),
    UnknownHandle("unknown_handle", false),
    AccessDenied("access_denied", false),
    TfaRequired("tfa_required", false),
    AccountUnverified("account_unverified", false),
    BeginFailed("begin_failed", false),
    CompleteFailed("complete_failed", false),
    LoginFailed("login_failed", false),
    ReloadFailed("reload_failed", false),

    // hydration.last_synced: the row holds no local time.
    NoMtime("no_mtime", false),

    /**
     * A de-facto parameterised token the Windows client's table names: a row whose stored refusal reason the engine
     * re-renders as it is, `refused earlier: <reason>` (HydrationImpl's `storedRefusalError`). It keeps its text.
     */
    RefusedEarlier("refused earlier", true),
    ;

    companion object {
        /** The registry entry of [token], or null when the token is not one of the registry. */
        fun of(token: String): IpcErrorTokens? = entries.firstOrNull { it.token == token }

        /** The registry entry a wire `error` value carries: the text before the first `": "`. */
        fun ofWireError(wireError: String): IpcErrorTokens? = of(wireError.substringBefore(": "))
    }
}
