#!/usr/bin/env bash
# Nightly live tests (#189): exchange the OneDrive refresh token for a short-lived access token and hand it to the
# next steps as UNIDRIVE_TEST_ACCESS_TOKEN (what LiveGraphIntegrationTest reads). Never prints a token.
# Inputs (env): ONEDRIVE_REFRESH_TOKEN (required), ONEDRIVE_CLIENT_ID (optional, defaults to the app id in OneDriveConfig).
# The refreshed refresh token is NOT written back (owner decision 2026-11-21): on invalid_grant the owner re-seeds by hand.
set -euo pipefail

client_id="${ONEDRIVE_CLIENT_ID:-aa961a73-f4ac-41d9-8150-0a18f330ff6c}"
endpoint="https://login.microsoftonline.com/consumers/oauth2/v2.0/token"
response="$(mktemp)"
trap 'rm -f "$response"' EXIT

status="$(curl --silent --show-error --output "$response" --write-out '%{http_code}' \
    --data-urlencode "client_id=${client_id}" \
    --data-urlencode "grant_type=refresh_token" \
    --data-urlencode "refresh_token=${ONEDRIVE_REFRESH_TOKEN:?ONEDRIVE_REFRESH_TOKEN is not set}" \
    --data-urlencode "scope=openid offline_access https://graph.microsoft.com/Files.ReadWrite" \
    "$endpoint")" || status="000"

if [[ "$status" == "200" ]]; then
    token="$(jq -r '.access_token // empty' "$response")"
    if [[ -z "$token" ]]; then
        echo "::error title=OneDrive token::The token endpoint answered 200 without an access_token."
        exit 1
    fi
    echo "::add-mask::${token}"
    echo "UNIDRIVE_TEST_ACCESS_TOKEN=${token}" >> "${GITHUB_ENV:?GITHUB_ENV is not set}"
    echo "Minted a OneDrive access token."
    exit 0
fi

error="$(jq -r '.error // empty' "$response" 2>/dev/null || true)"
if [[ "$error" == "invalid_grant" ]]; then
    echo "::error title=Re-seed the OneDrive token::The OneDrive refresh token was rejected (invalid_grant). Re-seed the UNIDRIVE_LIVE_ONEDRIVE_REFRESH_TOKEN repository secret by hand: see docs/dev/nightly-live-tests.md."
    echo "**Re-seed the OneDrive token.** The refresh token was rejected (invalid_grant); update the UNIDRIVE_LIVE_ONEDRIVE_REFRESH_TOKEN secret, see docs/dev/nightly-live-tests.md." >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
    exit 1
fi
echo "::error title=OneDrive token::Token refresh failed: HTTP ${status}, error=${error:-none}."
exit 1
