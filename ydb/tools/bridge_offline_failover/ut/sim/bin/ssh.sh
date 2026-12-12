#!/bin/bash
# fake ssh: ssh [-n] HOST CMD... ; runs CMD locally with FAKE_HOST set
[ "$1" = "-n" ] && shift
export FAKE_HOST="$1"; shift
exec bash -c "$*"
