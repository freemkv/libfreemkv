#!/usr/bin/env bash
# Succeeds only if a commit is a release bump and nothing more: the changelog, the crate's version
# and the freemkv-unlock pin in Cargo.toml and Cargo.lock. In any doubt it fails, and CI runs.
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

files=$(git diff --name-only "$commit^1" "$commit")
[ -n "$files" ]
if grep -qvxE 'CHANGELOG\.md|Cargo\.(toml|lock)' <<<"$files"; then exit 1; fi
for f in Cargo.toml Cargo.lock; do
  before=$(blanked "$commit^1" "$f")
  after=$(blanked "$commit" "$f")
  [ "$before" = "$after" ]
done
