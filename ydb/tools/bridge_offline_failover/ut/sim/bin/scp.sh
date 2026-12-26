#!/bin/bash
# fake scp: scp [-q] SRC HOST:DST
[ "$1" = "-q" ] && shift
src="$1"; dst="$2"; host="${dst%%:*}"; path="${dst#*:}"
mkdir -p "$SIM_STORE/$host/files$(dirname "$path")"
cp "$src" "$SIM_STORE/$host/files$path"
