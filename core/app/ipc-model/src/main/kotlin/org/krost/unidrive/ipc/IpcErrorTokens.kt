package org.krost.unidrive.ipc

/**
 * Registry of stable wire `error` tokens (`ipc-write-protocol.md` §7, `ipc-authentication.md` §6, `cli-auth-check.md`).
 * Enforced by `every_corpus_error_is_a_registry_token`, `every_error_literal_in_the_daemon_code_is_a_registry_token`
 * (`:app:cli`), `the_bare_tokens_the_linux_mount_matches_exactly_stay_bare` (`:app:hydration`), and [IpcWire] in tests.
 *
 * [parameterised] tokens carry a payload after `": "`; bare tokens never gain a suffix. Provider free text always uses
 * [ProviderError] with the redacted text in `ErrorReply.message`.
 */
enum class IpcErrorTokens(
    val token: String,
    val parameterised: Boolean,
) {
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
    // Refused before any request for an upload through a stored `shared:` id.
    SharedItemReadOnly("shared_item_read_only", false),

    NotFound("not_found", false),
    Paused("paused", false),
    VersionChanged("version_changed", false),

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

    TooManyHandles("too_many_handles", false),
    LocalSpace("local_space", false),
    RemoteSpace("remote_space", false),

    InvalidLocalPath("invalid_local_path", false),
    LocalFileUnreadable("local_file_unreadable", false),
    NotSupported("not_supported", false),
    FolderUnknown("folder_unknown", false),
    NotParentGone("not_parent_gone", false),
    TooManyIds("too_many_ids", false),
    CreateFailed("create_failed", false),

    MissingPattern("missing_pattern", false),
    InvalidPattern("invalid_pattern", false),
    NoSuchRule("no_such_rule", false),

    MissingMtimeMs("missing_mtime_ms", false),

    ProviderError("provider_error", false),

    SweepRequired("sweep_required", false),
    SweepUnknown("sweep_unknown", false),
    SweepNotSealed("sweep_not_sealed", false),
    SweepItemUnknown("sweep_item_unknown", false),
    // Spent item whose delete did not land ok; nothing runs until a new approval is given.
    SweepItemNotLanded("sweep_item_not_landed", false),
    SweepMismatch("sweep_mismatch", false),
    SweepStoreFailed("sweep_store_failed", false),
    // Refused delete whose item could not be given back; the item stays spent.
    SweepUnspendFailed("sweep_unspend_failed", false),
    InvalidItems("invalid_items", false),
    InvalidCount("invalid_count", false),
    InvalidItemsHash("invalid_items_hash", false),
    MissingSweepId("missing_sweep_id", false),

    EngineGuard("engine_guard", false),
    Shutdown("shutdown", false),
    NotRetryable("not_retryable", false),
    HistoryUnavailable("history_unavailable", false),
    IdempotencyConflict("idempotency_conflict", false),

    AuthRequired("auth_required", false),
    AuthFailed("auth_failed", false),
    Forbidden("forbidden", false),
    // Wait rides in `retry_after_ms`, never after ": ", so the token stays bare.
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

    NotSignedIn("not_signed_in", false),
    CredentialsRejected("credentials_rejected", false),
    NetworkError("network_error", false),
    Unsupported("unsupported", false),
    CredentialSealed("credential_sealed", false),
    CredentialProtectionUnavailable("credential_protection_unavailable", false),
    InvalidTimeout("invalid_timeout", false),

    VaultBadPassphrase("vault_bad_passphrase", false),
    // Also returned for every verb outside the locked set on a daemon started locked until its provider tail serves.
    VaultLocked("vault_locked", false),
    AlreadyUnlocked("already_unlocked", false),
    MissingPassphrase("missing_passphrase", false),
    InvalidPassphrase("invalid_passphrase", false),
    PassphraseRequired("passphrase_required", false),
    EmptyPassword("empty_password", false),
    MissingPassword("missing_password", false),
    InvalidPassword("invalid_password", false),

    BadCredentials("bad_credentials", false),
    AccountChanged("account_changed", false),
    TfaInvalid("tfa_invalid", false),
    NoDeviceCodeFlow("no_device_code_flow", false),

    InvalidUntil("invalid_until", false),
    UntilInPast("until_in_past", false),

    NotInTrash("not_in_trash", false),
    NameTaken("name_taken", false),

    TrashChanged("trash_changed", false),
    InvalidExpectedCount("invalid_expected_count", false),
    InvalidExpectedBytes("invalid_expected_bytes", false),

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

    SignInUnavailable("sign_in_unavailable", false),
    InternalError("internal_error", false),

    TooManyPaths("too_many_paths", false),

    UploadsPending("uploads_pending", false),
    InvalidForce("invalid_force", false),

    VaultUnlockFailed("vault_unlock_failed", false),
    VaultWriteFailed("vault_write_failed", false),
    LoginNotSupported("login_not_supported", false),

    RetryUnavailable("retry_unavailable", false),
    QueueUnavailable("queue_unavailable", false),
    SourceChanged("source_changed", false),
    QuotaHold("quota_hold", false),
    RefusedBytes("refused_bytes", false),
    DestinationChanged("destination_changed", false),

    InvalidVersion("invalid_version", false),
    ListingFailed("listing_failed", false),
    WriteFailed("write_failed", false),
    UnsupportedLayout("unsupported_layout", false),
    ConfigInvalid("config_invalid", false),
    ProfileNotFound("profile_not_found", false),
    InvalidValue("invalid_value", false),

    Unavailable("unavailable", false),

    FlowExpired("flow_expired", false),
    UnknownHandle("unknown_handle", false),
    AccessDenied("access_denied", false),
    TfaRequired("tfa_required", false),
    AccountUnverified("account_unverified", false),
    BeginFailed("begin_failed", false),
    CompleteFailed("complete_failed", false),
    LoginFailed("login_failed", false),
    ReloadFailed("reload_failed", false),

    NoMtime("no_mtime", false),

    // Re-rendered stored refusal reason from HydrationImpl's `storedRefusalError`: `refused earlier: <reason>`.
    RefusedEarlier("refused earlier", true),
    ;

    companion object {
        fun of(token: String): IpcErrorTokens? = entries.firstOrNull { it.token == token }

        /** Matches the text before the first `": "`. */
        fun ofWireError(wireError: String): IpcErrorTokens? = of(wireError.substringBefore(": "))
    }
}
