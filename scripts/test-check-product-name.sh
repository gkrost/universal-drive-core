#!/usr/bin/env bash
# test-check-product-name.sh: tests of check-product-name.sh against a throwaway repository. Exit 0 when every case passes.
#   bash scripts/test-check-product-name.sh
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
pass=0
fail=0
ok() { pass=$((pass + 1)); echo "ok   $1"; }
bad() { fail=$((fail + 1)); echo "FAIL $1: $2"; }

repo="$tmp/repo"
mkdir -p "$repo/scripts" "$repo/docs/dev" "$repo/m/src/test" "$repo/m/src/main"
cp "$here/check-product-name.sh" "$repo/scripts/"
cd "$repo"
git init -q -b main
git config user.email t@example.com
git config user.name t
check() { scripts/check-product-name.sh "$@" > "$tmp/out" 2>&1; }

# Names that stay by decision: none of them counts.
cat > m/src/main/Allowed.kt <<'EOF'
package org.krost.unidrive.cli
// gkrost/unidrive-cli#1480, see https://unidrive.krost.org/install/ and UNIDRIVE_VAULT_PASS
val a = listOf(".unidrive-trash", ".unidrive.ignore", "unidrive:trash", "unidrive-ipc-v2", "unidrive-work.sock")
val b = "run `unidrive vault init`, or 'unidrive -p work auth'"
val c = "~/.config/unidrive/config.toml, unidrive-0.0.6.jar, unidrive@.service, unidrive-vault-pass"
val d = UnidriveJson
// the command's name as a process name: the start log line, the dump header, the deploy output, thread names
val e = listOf(log.info("unidrive {} starting (built {})", v, t), "unidrive coroutine dump: 3", "Deployed unidrive 1.0", Thread(r, "unidrive-http"))
EOF
# History and tests are not counted.
echo "UniDrive in a dated plan" > docs/dev/plan-2026-12-01.md
echo "UniDrive in a test" > m/src/test/T.kt
# Product names: each spelling counts.
printf 'UniDrive is a sync engine.\nUnidrive, UNIDRIVE and unidrive are product names here.\n' > m/src/main/Product.txt
printf '# baseline\n4 m/src/main/Product.txt\n' > scripts/product-name-baseline.txt
git add -A
git commit -qm base

if check --list && [[ $(grep -c '' "$tmp/out") == 2 ]] && grep -q '^m/src/main/Product.txt:' "$tmp/out"; then
  ok "only the product names are counted; allowed names, history and tests are not"
else
  bad "allow-list" "$(cat "$tmp/out")"
fi

if check && grep -q 'at the baseline' "$tmp/out"; then ok "a tree at its baseline passes"; else bad "at baseline" "$(cat "$tmp/out")"; fi

echo "A new UniDrive mention." >> m/src/main/Allowed.kt
if ! check && grep -q '5 product-name strings' "$tmp/out" && grep -qE '^ +1 +0  m/src/main/Allowed.kt$' "$tmp/out"; then
  ok "a new product name fails and the breakdown names the file"
else
  bad "new name" "$(cat "$tmp/out")"
fi

if ! check --lower && grep -q 'never raised' "$tmp/out" && grep -q '^4 m/src/main/Product.txt$' scripts/product-name-baseline.txt; then
  ok "--lower refuses to raise the baseline"
else
  bad "--lower raise" "$(cat "$tmp/out")"
fi

# A branch that raises its own baseline still fails against the base branch's.
printf '4 m/src/main/Product.txt\n1 m/src/main/Allowed.kt\n' > scripts/product-name-baseline.txt
if check && ! check --base main && grep -qE '^ +1 +0  m/src/main/Allowed.kt$' "$tmp/out"; then
  ok "--base holds each file to the base branch's baseline"
else
  bad "--base" "$(cat "$tmp/out")"
fi
git checkout -q -- scripts/product-name-baseline.txt m/src/main/Allowed.kt

# Renaming one site and adding one in another file keeps the total, but not the counts per file.
printf 'UniDrive is a sync engine.\nUnidrive, UNIDRIVE and Universal Drive are product names here.\n' > m/src/main/Product.txt
echo "A new UniDrive mention." >> m/src/main/Allowed.kt
if ! check && grep -qE '^ +1 +0  m/src/main/Allowed.kt$' "$tmp/out"; then
  ok "renaming one name and adding one elsewhere fails"
else
  bad "rename one, add one" "$(cat "$tmp/out")"
fi

# A rise in one file is not hidden by a larger fall in another, in the check and in --lower.
printf 'UniDrive is a sync engine.\n' > m/src/main/Product.txt
if ! check && grep -qE '^ +1 +0  m/src/main/Allowed.kt$' "$tmp/out"; then
  ok "a rise in one file hidden by a fall elsewhere fails"
else
  bad "hidden rise" "$(cat "$tmp/out")"
fi
if ! check --lower && grep -q '^4 m/src/main/Product.txt$' scripts/product-name-baseline.txt; then
  ok "--lower refuses a rise in one file hidden by a fall elsewhere"
else
  bad "--lower hidden rise" "$(cat "$tmp/out")"
fi
git checkout -q -- m/src/main/Allowed.kt scripts/product-name-baseline.txt

# A lower count fails until the baseline records it; then the tree passes, also against the base branch.
if ! check && grep -q -- '--lower' "$tmp/out"; then
  ok "a lower count without --lower fails"
else
  bad "lower without --lower" "$(cat "$tmp/out")"
fi
if check --lower && check && grep -q '1 product-name strings, at the baseline' "$tmp/out" &&
  grep -q '^1 m/src/main/Product.txt$' scripts/product-name-baseline.txt && check --base main; then
  ok "--lower records a lower count, which passes against the base branch"
else
  bad "--lower" "$(cat "$tmp/out")"
fi

# Moves. The tree so far is committed, so git sees a later move as a rename of a recorded path.
git add -A
git commit -qm lowered

# A moved file keeps its count under its new path: the base branch's check and --lower accept it, and once --lower
# records the new path the tree passes. A move that also grows is refused.
git mv -f m/src/main/Product.txt m/src/main/Moved.txt
echo "Another UniDrive." >> m/src/main/Moved.txt
if ! check --lower && grep -q 'never raised' "$tmp/out" && grep -qE '^ +2 +1  m/src/main/Moved.txt$' "$tmp/out"; then
  ok "a moved file that grows is refused"
else
  bad "move and grow" "$(cat "$tmp/out")"
fi
printf 'UniDrive is a sync engine.\n' > m/src/main/Moved.txt
if ! check && grep -q -- '--lower' "$tmp/out" && check --base main && check --lower &&
  grep -q '^1 m/src/main/Moved.txt$' scripts/product-name-baseline.txt && ! grep -q 'Product.txt' scripts/product-name-baseline.txt &&
  check && check --base main; then
  ok "a moved file passes against the base branch, and --lower records it under its new path"
else
  bad "move" "$(cat "$tmp/out")"
fi
git reset -q --hard
git clean -qfd

# Only a rename carries a count over: deleting a file does not pay for names in an unrelated new one.
git rm -q m/src/main/Product.txt
echo "UniDrive in a new file." > m/src/main/Readme2.md
git add m/src/main/Readme2.md
if ! check --lower && ! check --base main && grep -qE '^ +1 +0  m/src/main/Readme2.md$' "$tmp/out"; then
  ok "a deleted file does not pay for names in an unrelated new file"
else
  bad "delete and add" "$(cat "$tmp/out")"
fi
git reset -q --hard
git clean -qfd

# A renamed file whose names are all gone does not pay for names in another file.
git mv -f m/src/main/Product.txt m/src/main/Moved.txt
printf 'Universal Drive is a sync engine.\n' > m/src/main/Moved.txt
echo "UniDrive in another file." > m/src/main/Other.txt
git add -A
if ! check --lower && ! check --base main && grep -qE '^ +1 +0  m/src/main/Other.txt$' "$tmp/out"; then
  ok "a renamed file whose names are gone does not pay for names elsewhere"
else
  bad "renamed to zero" "$(cat "$tmp/out")"
fi
git reset -q --hard
git clean -qfd

# Near misses of the allow-list: a bare quoted name, an operational name not in FrozenNames, prose that starts like a
# command, and an undated file under docs/dev all count; dated history and the ADRs do not.
mkdir -p docs/dev/adr
cat > m/src/main/NearMiss.kt <<'EOF'
val x = "unidrive"
val y = ".unidrive-newthing"
val z = "the unidrive sync runs"
val worker = "unidrive-http-worker"
EOF
echo "UniDrive in a living doc" > docs/dev/notes.md
echo "UniDrive in an ADR" > docs/dev/adr/0001-x.md
git add -A
if check --list && [[ $(grep -c '^m/src/main/NearMiss.kt:' "$tmp/out") == 4 ]] && grep -q '^docs/dev/notes.md:' "$tmp/out" &&
  ! grep -q '^docs/dev/adr/' "$tmp/out" && ! grep -q '^docs/dev/plan-' "$tmp/out"; then
  ok "near misses of the allow-list and undated docs/dev files count"
else
  bad "near misses" "$(cat "$tmp/out")"
fi

echo "$pass passed, $fail failed"
((fail == 0))
