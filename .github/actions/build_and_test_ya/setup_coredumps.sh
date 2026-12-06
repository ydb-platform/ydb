#!/usr/bin/env bash

if [ "${COLLECT_COREDUMPS}" = "true" ]; then
  # Bounded loop volume so a flaky suite cannot fill the runner root FS.
  # File pattern (not a pipe): ya recovers via core_pattern and /coredumps/%p.%s.
  # %e is the crashing thread's comm, which actor pools rename (ydbd.System),
  # so a name-based pattern does not match the core ya looks up.
  COREDUMP_SIZE_GB=100
  COREDUMP_IMG=/var/lib/ydb-ci-coredumps.img
  COREDUMP_MNT=/coredumps

  if mountpoint -q "$COREDUMP_MNT"; then
    sudo umount "$COREDUMP_MNT" || true
  fi
  sudo rm -f "$COREDUMP_IMG"
  sudo mkdir -p "$COREDUMP_MNT"

  avail_kb=$(df -Pk "$(dirname "$COREDUMP_IMG")" | awk 'NR==2 {print $4}')
  need_kb=$((COREDUMP_SIZE_GB * 1024 * 1024))
  if [ "$avail_kb" -lt "$need_kb" ]; then
    echo "Not enough space for ${COREDUMP_SIZE_GB}G coredump volume (available ${avail_kb} KiB)"
    exit 1
  fi

  if ! sudo fallocate -l "${COREDUMP_SIZE_GB}G" "$COREDUMP_IMG"; then
    sudo dd if=/dev/zero of="$COREDUMP_IMG" bs=1M count=$((COREDUMP_SIZE_GB * 1024)) status=none
  fi
  sudo mkfs.ext4 -q -F "$COREDUMP_IMG"
  sudo mount -o loop,rw,nosuid,nodev "$COREDUMP_IMG" "$COREDUMP_MNT"
  sudo chmod 1777 "$COREDUMP_MNT"

  echo "/coredumps/%p.%s" | sudo tee /proc/sys/kernel/core_pattern

  echo "COREDUMP_IMG=$COREDUMP_IMG" >> "$GITHUB_ENV"
  echo "COREDUMP_MNT=$COREDUMP_MNT" >> "$GITHUB_ENV"

  echo "::group::coredump diagnostics"
  echo "core_pattern=$(cat /proc/sys/kernel/core_pattern)"
  echo "coredump_img=$COREDUMP_IMG (${COREDUMP_SIZE_GB}G)"
  ls -la "$COREDUMP_MNT"
  df -h "$COREDUMP_MNT" /
  echo "::endgroup::"
else
  ulimit -c 0
fi
