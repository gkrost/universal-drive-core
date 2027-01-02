# Working in this repository

These rules apply to every agent and person who changes this repository.

## Claim an issue before working on it

Several agent sessions may work here at once, all under the same GitHub user, so an assignee does not tell them apart. The claim is the branch `issue/<number>`.

1. Check that nobody has it: no branch `issue/<number>` and no open pull request naming the issue.
2. Create the branch on GitHub. This is the claim:

   ```sh
   git fetch origin
   gh api repos/{owner}/{repo}/git/refs \
     -f ref=refs/heads/issue/<number> -f sha="$(git rev-parse origin/main)"
   ```

   `Reference already exists` (HTTP 422) means the issue is taken. Stop and take another one. Do not use `git push` to claim: it succeeds when the branch already exists at the same commit.
3. Open a draft pull request at once. An empty commit is enough to open it:

   ```sh
   git switch -c issue/<number> origin/issue/<number>
   git commit --allow-empty -m "wip: claim #<number>"
   git push
   gh pr create --draft --title "<title>" --body "Part of #<number>"
   ```
4. Only the session that created the branch writes to it.
5. To give an issue up, close the draft and delete the branch. GitHub deletes the branch when the pull request is merged, so a later pull request for the same issue claims it anew.

A branch that belongs to another session is not taken over without the owner's word, however old it looks.

Work without an issue uses a `feat/`, `fix/` or `docs/` branch and needs no claim.

## Board

The board shows the state; the branch holds the claim. When the two disagree, the branch is right.

| Status | Meaning | Set when |
|---|---|---|
| Backlog | not chosen for a milestone | the issue is filed |
| Todo | chosen and free to claim | it joins a milestone and nothing blocks it |
| In progress | claimed, draft pull request open | right after the claim |
| In review | pull request ready for review | the draft is marked ready |
| Done | closed or merged | GitHub sets it |

An issue that waits for the owner, for example for a measurement or an account step, stays in Backlog.

## Merging

The owner merges. Agents do not.
