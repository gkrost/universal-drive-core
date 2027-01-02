# Nightly provider live tests (#189)

**State (2026-12-28).** Wired: `nightly.yml` has the jobs `live-nightly`, `live-onedrive`, `live-internxt` and, from #596, `check-windows` (the Windows `check`; its `app/sync` tests run in three parts as `check-windows-sync`, #1820). The Internxt secret is set; the OneDrive one is not, so `live-onedrive` skips its tests with a notice. #189 stays open for that secret and the re-seed routine below.

`nightly.yml` runs the OneDrive and Internxt live tests once a day (03:17 UTC) and on manual dispatch, never on
`pull_request`. The jobs are advisory: nothing requires them, and a red run is the notification. Dropbox is not wired
until `DropboxLiveIntegrationTest` is validated.

The repository owner creates the secrets (Settings, Secrets and variables, Actions). No agent handles their values.

| Secret | Used by | Content |
|---|---|---|
| `UNIDRIVE_LIVE_ONEDRIVE_REFRESH_TOKEN` | `live-onedrive` | Refresh token of a dedicated personal OneDrive test account, for the app id in `OneDriveConfig.DEFAULT_APP_ID` (its `token.json` field `refreshToken`) |
| `UNIDRIVE_LIVE_ONEDRIVE_CLIENT_ID` | `live-onedrive` | Optional; only when the token was issued to another app id |
| `UNIDRIVE_LIVE_INTERNXT_CREDENTIALS_JSON` | `live-internxt` | The whole `credentials.json` of the `internxt_test` profile (use a dedicated test account, not the primary one) |

A job whose secret is absent skips with a notice (and a job-summary line); it does not fail.

## How the tests take their credentials

- OneDrive: `LiveGraphIntegrationTest` reads a short-lived access token from `UNIDRIVE_TEST_ACCESS_TOKEN`. The job
  exchanges the refresh secret for one (`scripts/ci/mint-onedrive-access-token.sh`, masked, never printed).
- Internxt: `InternxtSmokeLiveTest` reads `~/.config/unidrive/internxt_test/credentials.json` and needs
  `UNIDRIVE_INTEGRATION_TESTS=true`. The job writes the secret there.
- Both jobs then run `scripts/ci/require-live-tests-ran.sh`, which fails when every test of the class skipped: a green
  run is never a silent skip.

## Re-seeding the OneDrive token (owner decision 2026-11-21, B)

There is no write-back of a rotated token (a workflow cannot rewrite its own secret without a secret-writing PAT). When
the refresh token lapses the job fails with the error annotation "Re-seed the OneDrive token" (`invalid_grant`). Then:
sign in the test account with `unidrive` locally on Linux, with credential sealing off, and replace the
`UNIDRIVE_LIVE_ONEDRIVE_REFRESH_TOKEN` secret with the plain `refreshToken`. Where it is depends on how `token.json` starts:

- `{`: no Secret Service answered, the file is plain JSON. Copy its `refreshToken`.
- `unidrive-secret-service-v1:`: the file only names an entry of the keyring, which holds the JSON. In the profile folder,
  with the keyring unlocked (nothing is printed):

  ```bash
  ref="$(cat token.json)"
  token="$(secret-tool lookup revision "${ref#unidrive-secret-service-v1:}" | jq -er .refreshToken)" &&
    printf %s "$token" | gh secret set UNIDRIVE_LIVE_ONEDRIVE_REFRESH_TOKEN --repo gkrost/universal-drive-core
  ```

- Anything else (`unidrive-keyed-v1:`, or DPAPI/Keychain-protected on Windows or macOS): the content is useless as a secret.

The script asks for the scopes of a default sign-in (`NightlyTokenScopeTest` keeps the two equal). A wider scope can be
missing from the token's grant, and re-seeding would not help.

Expect to do this periodically: with no write-back the stored token is never rotated, so it lapses whenever Microsoft
expires it (inactivity of about 90 days, or a password change or revoked consent on the test account). Each nightly
mint uses the token but does not renew the secret. Budget a manual re-seed every few months; the red run is the cue. Internxt logs no rotation; if its JWT in the secret lapses, replace the
secret with a fresh `credentials.json` the same way.
