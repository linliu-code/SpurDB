#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Fails on a tracked file without the Apache-2.0 header in its first lines, like Apache RAT.
# New files and file types are checked by default; exempt only what cannot carry a comment or
# is not ours to license.
#
#   bash scripts/check-license-headers.sh
set -uo pipefail

cd "$(git rev-parse --show-toplevel)" || exit 2

exempt=(
  # No comment syntax.
  ':!*.json'
  ':!*.png'
  # Brand artwork, not code.
  ':!docs/brand/*.svg'
  ':!dashboard/public/favicon.svg'
  # Generated: lockfiles, and cargo-dist's release workflow (its own MIT/Apache header).
  ':!Cargo.lock'
  ':!dashboard/package-lock.json'
  ':!.github/workflows/release.yml'
  # License texts and third-party notices, kept verbatim.
  ':!LICENSE.txt'
  ':!NOTICE'
  ':!licenses/'
  ':!dashboard/licenses/'
  # Vendored third-party crates keep their own license headers (vendor/*/README.md says where from).
  ':!vendor/'
  # Contributor Covenant text, under CC BY 4.0.
  ':!CODE_OF_CONDUCT.md'
  # GitHub copies it into every PR description.
  ':!.github/PULL_REQUEST_TEMPLATE.md'
)

status=0
while IFS= read -r -d '' f; do
  head -n 10 -- "$f" | grep -q 'Copyright [0-9]\{4\} Onehouse, Inc\.' \
    && head -n 10 -- "$f" | grep -q 'SPDX-License-Identifier: Apache-2.0' \
    && continue
  echo "$f: missing the license header (Copyright <year> Onehouse, Inc. and SPDX-License-Identifier: Apache-2.0)" >&2
  status=1
done < <(git ls-files -z -- . "${exempt[@]}")
exit $status
