# IPC error tokens

Generated from `IpcErrorTokens` (`:app:ipc-model`) by `IpcErrorTokenDocTest`; do not edit by hand.
The meaning of each token and the verbs that raise it are in [ipc-write-protocol.md](ipc-write-protocol.md)
section 7, [ipc-authentication.md](ipc-authentication.md) section 6 and [cli-auth-check.md](cli-auth-check.md).
A client matches the text before the first `: `; a bare token never gains a suffix.

| Token | Wire form |
|---|---|
| `unknown_path` | bare |
| `parent_not_found` | bare |
| `path_exists` | bare |
| `new_path_exists` | bare |
| `old_path_not_found` | bare |
| `new_parent_not_found` | bare |
| `path_is_folder` | bare |
| `path_is_file` | bare |
| `not_empty` | bare |
| `permanent_unsupported` | bare |
| `conflict` | bare |
| `invalid_path` | bare |
| `invalid_mtime_ms` | bare |
| `outside_scope` | bare |
| `read_only` | bare |
| `busy` | bare |
| `invalid_async` | bare |
| `invalid_stream` | bare |
| `invalid_handle_id` | bare |
| `name_clash` | bare |
| `excluded` | bare |
| `cancelled` | bare |
| `name_collides_after_normalisation` | bare |
| `similar_name` | `similar_name: <payload>` (parameterised) |
| `name_incompatible` | `name_incompatible: <payload>` (parameterised) |
| `blocked_by_parent` | `blocked_by_parent: <payload>` (parameterised) |
| `parent_gone` | `parent_gone: <payload>` (parameterised) |
| `unresolvable_row` | `unresolvable_row: <payload>` (parameterised) |
| `content_refused` | `content_refused: <payload>` (parameterised) |
| `unsupported_object` | `unsupported_object: <payload>` (parameterised) |
| `remote_object_missing` | `remote_object_missing: <payload>` (parameterised) |
| `remote_incomplete` | `remote_incomplete: <payload>` (parameterised) |
| `plan_limit` | `plan_limit: <payload>` (parameterised) |
| `shared_item_read_only` | bare |
| `not_found` | bare |
| `paused` | bare |
| `version_changed` | bare |
| `unknown_view` | bare |
| `unknown_source` | bare |
| `report_not_recorded` | bare |
| `invalid_since_seq` | bare |
| `missing_run_id` | bare |
| `missing_kind` | bare |
| `invalid_offset` | bare |
| `invalid_limit` | bare |
| `invalid_cursor` | bare |
| `unknown_verb` | bare |
| `missing_verb` | bare |
| `missing_handle_id` | bare |
| `missing_path` | bare |
| `missing_cache_path` | bare |
| `missing_old_path` | bare |
| `missing_new_path` | bare |
| `missing_local_path` | bare |
| `missing_prefix` | bare |
| `wrong_mode` | bare |
| `version_conflict` | bare |
| `unsynced_in_removed_scope` | bare |
| `too_many_clients` | bare |
| `too_many_handles` | bare |
| `local_space` | bare |
| `remote_space` | bare |
| `invalid_local_path` | bare |
| `local_file_unreadable` | bare |
| `not_supported` | bare |
| `folder_unknown` | bare |
| `not_parent_gone` | bare |
| `too_many_ids` | bare |
| `create_failed` | bare |
| `missing_pattern` | bare |
| `invalid_pattern` | bare |
| `no_such_rule` | bare |
| `missing_mtime_ms` | bare |
| `provider_error` | bare |
| `sweep_required` | bare |
| `sweep_unknown` | bare |
| `sweep_not_sealed` | bare |
| `sweep_item_unknown` | bare |
| `sweep_item_not_landed` | bare |
| `sweep_mismatch` | bare |
| `sweep_store_failed` | bare |
| `sweep_unspend_failed` | bare |
| `invalid_items` | bare |
| `invalid_count` | bare |
| `invalid_items_hash` | bare |
| `missing_sweep_id` | bare |
| `engine_guard` | bare |
| `shutdown` | bare |
| `not_retryable` | bare |
| `history_unavailable` | bare |
| `idempotency_conflict` | bare |
| `auth_required` | bare |
| `auth_failed` | bare |
| `forbidden` | bare |
| `rate_limited` | bare |
| `presence_required` | bare |
| `presence_invalid` | bare |
| `presence_expired` | bare |
| `presence_disabled` | bare |
| `invalid_public_key` | bare |
| `missing_proof` | bare |
| `vault_absent` | bare |
| `anchor_write_failed` | bare |
| `handler_threw` | bare |
| `not_signed_in` | bare |
| `credentials_rejected` | bare |
| `network_error` | bare |
| `unsupported` | bare |
| `credential_sealed` | bare |
| `credential_protection_unavailable` | bare |
| `invalid_timeout` | bare |
| `vault_bad_passphrase` | bare |
| `vault_locked` | bare |
| `already_unlocked` | bare |
| `missing_passphrase` | bare |
| `invalid_passphrase` | bare |
| `passphrase_required` | bare |
| `empty_password` | bare |
| `missing_password` | bare |
| `invalid_password` | bare |
| `bad_credentials` | bare |
| `account_changed` | bare |
| `tfa_invalid` | bare |
| `no_device_code_flow` | bare |
| `invalid_until` | bare |
| `until_in_past` | bare |
| `not_in_trash` | bare |
| `name_taken` | bare |
| `trash_changed` | bare |
| `invalid_expected_count` | bare |
| `missing_ids` | bare |
| `invalid_ids` | bare |
| `not_a_version` | bare |
| `already_current` | bare |
| `invalid_request` | bare |
| `invalid_action` | bare |
| `invalid_auto` | bare |
| `invalid_direction` | bare |
| `invalid_dry_run` | bare |
| `invalid_endpoint_class` | bare |
| `invalid_filters` | bare |
| `invalid_force_delete` | bare |
| `invalid_included` | bare |
| `invalid_is_dir` | bare |
| `invalid_list_excluded` | bare |
| `invalid_order` | bare |
| `invalid_params_hash` | bare |
| `invalid_path_prefix` | bare |
| `invalid_paths` | bare |
| `invalid_prefix` | bare |
| `invalid_range` | bare |
| `invalid_reason` | bare |
| `invalid_reset` | bare |
| `invalid_result` | bare |
| `invalid_superseded` | bare |
| `invalid_target` | bare |
| `invalid_time_range` | bare |
| `missing_email` | bare |
| `missing_folder` | bare |
| `missing_handle` | bare |
| `missing_id` | bare |
| `missing_included` | bare |
| `missing_reason` | bare |
| `missing_remote_ids` | bare |
| `missing_version` | bare |
| `sign_in_unavailable` | bare |
| `internal_error` | bare |
| `too_many_paths` | bare |
| `uploads_pending` | bare |
| `invalid_force` | bare |
| `vault_unlock_failed` | bare |
| `vault_write_failed` | bare |
| `login_not_supported` | bare |
| `retry_unavailable` | bare |
| `queue_unavailable` | bare |
| `source_changed` | bare |
| `quota_hold` | bare |
| `refused_bytes` | bare |
| `destination_changed` | bare |
| `invalid_version` | bare |
| `listing_failed` | bare |
| `write_failed` | bare |
| `unsupported_layout` | bare |
| `config_invalid` | bare |
| `profile_not_found` | bare |
| `invalid_value` | bare |
| `unavailable` | bare |
| `flow_expired` | bare |
| `unknown_handle` | bare |
| `access_denied` | bare |
| `tfa_required` | bare |
| `account_unverified` | bare |
| `begin_failed` | bare |
| `complete_failed` | bare |
| `login_failed` | bare |
| `reload_failed` | bare |
| `no_mtime` | bare |
| `refused earlier` | `refused earlier: <payload>` (parameterised) |
