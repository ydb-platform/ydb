#!/usr/bin/env bash

set -euo pipefail

profile_path=ydb/ci/build_profiles/build_profiles.py
destination=$1
if [[ -n ${GITHUB_WORKFLOW_SHA:-} ]]; then
    if ! git cat-file -e "$GITHUB_WORKFLOW_SHA^{commit}" 2>/dev/null; then
        git fetch --no-tags --depth=1 origin "$GITHUB_WORKFLOW_SHA"
    fi
    if git cat-file -e "$GITHUB_WORKFLOW_SHA:$profile_path" 2>/dev/null; then
        git show "$GITHUB_WORKFLOW_SHA:$profile_path" > "$destination"
        exit
    fi
fi

# The first rollout can run on a workflow revision predating the Python module.
# This script is invoked only after the source revision is admitted to the build.
cp "$profile_path" "$destination"
