#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Fails on the banned term in any tracked text file; the rule is in AGENTS.md, Terminology.
#
#   bash scripts/check-terminology.sh
set -uo pipefail

cd "$(git rev-parse --show-toplevel)" || exit 2

banned=ingest
# AGENTS.md and this script name the term to state the rule. Lockfiles are not ours to reword.
exempt=(
  ':!AGENTS.md'
  ':!scripts/check-terminology.sh'
  ':!Cargo.lock'
  ':!dashboard/package-lock.json'
  ':!python/uv.lock'
)

git grep -n -I -i -e "$banned" -- . "${exempt[@]}"
case $? in
  0) echo "error: say \"write\", not \"$banned\" (AGENTS.md, Terminology)" >&2; exit 1 ;;
  1) exit 0 ;;
  *) echo "error: git grep failed" >&2; exit 2 ;;
esac
