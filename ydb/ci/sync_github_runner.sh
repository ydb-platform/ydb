#!/usr/bin/env bash
if [ -z "$BUCKET_PATH" ]; then
  echo "BUCKET_PATH is empty"
  exit 1
fi

set -xeuo pipefail

BUCKET_LATEST_PATH=$BUCKET_PATH/latest
RELEASES_JSON=https://api.github.com/repos/actions/runner/releases/latest

latest_release=$(gh api $RELEASES_JSON |  jq -r 'limit(1; .assets[] | select(.name | test("-linux-x64-\\d+\\.\\d+\\.\\d+.tar.gz")).browser_download_url)')
latest_fn=$(basename $latest_release)

archive_path="$BUCKET_PATH/$latest_fn"
# Listing the prefix does not require access to the ACL of an existing object.
objects=$(s3cmd ls "$archive_path")
if awk -v archive="$archive_path" '$NF == archive { found = 1 } END { exit !found }' <<< "$objects"; then
  exit 0
fi

curl -sSL -w "%{url_effective} %{remote_ip} %{speed_download} %{size_download}\n" -o "$latest_fn" "$latest_release"
s3cmd put --acl-public --no-preserve "$latest_fn" "$archive_path"
echo "$latest_fn" | s3cmd put --acl-public - "$BUCKET_LATEST_PATH"

