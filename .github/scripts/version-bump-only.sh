#!/usr/bin/env bash
# Succeeds only if a commit is a release bump and nothing more (the changelog, the crate's version
# and the freemkv-unlock pin in Cargo.toml and Cargo.lock) on a parent this workflow passed in
# full. In any doubt it fails, and CI runs.
set -euo pipefail
commit=${1:-HEAD}

# CI must have seen the parent as the branch tip: not after a forced push or on a new branch.
if [ -n "${BEFORE:-}" ]; then
  [ "$(git rev-parse "$commit^1")" = "$BEFORE" ]
fi

# A file of a revision, with the version text a bump may change blanked.
blanked() {
  git show "$1:$2" | sed -E \
    -e '/^name = "(libfreemkv|freemkv-unlock)"$/{' -e n -e 's/^version = "[0-9.]+"$/version = V/' -e '}' \
    -e '/^freemkv-unlock = \{/s/(version|tag) = "v?[0-9.]+"/\1 = V/' \
    -e 's|^(source = "git\+https://github\.com/freemkv/freemkv-unlock)\?tag=v[0-9.]+#[0-9a-f]{40}"$|\1 V|'
}

# `set -e` is off inside an `if`: every step says so itself.
is_bump() {
  local files f before after
  files=$(git diff --name-only "$1^1" "$1") || return 1
  [ -n "$files" ] || return 1
  if grep -qvxE 'CHANGELOG\.md|Cargo\.(toml|lock)' <<<"$files"; then return 1; fi
  for f in Cargo.toml Cargo.lock; do
    before=$(blanked "$1^1" "$f") && after=$(blanked "$1" "$f") || return 1
    [ "$before" = "$after" ] || return 1
  done
}
is_bump "$commit"

# The parent must have run in full and passed. One that is a bump itself skipped its jobs.
git rev-parse --verify --quiet "$commit~2^{commit}" >/dev/null
if is_bump "$commit^1"; then exit 1; fi
workflow=${GITHUB_WORKFLOW_REF%@*}
parent=$(git rev-parse "$commit^1")
run=$(curl --fail --silent --show-error --location --max-time 30 \
  --header "Authorization: Bearer $GH_TOKEN" --header 'Accept: application/vnd.github+json' \
  "$GITHUB_API_URL/repos/$GITHUB_REPOSITORY/actions/workflows/${workflow##*/}/runs?head_sha=$parent&branch=$GITHUB_REF_NAME&event=push&per_page=1")
grep -qE '"conclusion": ?"success"' <<<"$run"
