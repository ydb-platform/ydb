#!/usr/bin/env bash
set -euo pipefail

echo -n "Building library: "
ya make -DBUILD_POSTGRES_ONLY || exit $?

echo -n "Checking static variables: "

COMPILER=$(ya tool --print-path c++)
DIR=$(dirname "$COMPILER")
symbols=$("$DIR/llvm-objdump" yql-abi-stable-essentials-parser-pg_wrapper.a -t)
data=$(printf '%s\n' "$symbols" | awk '
    /\.data\.|\.bss\./ &&
    !/\.data\.rel\.ro\./ &&
    !/pg_comp_crc32c|pg_popcount32|pg_popcount64/ &&
    !/BlockSig|StartupBlockSig|UnBlockSig/
')

if [ ${#data} -eq 0 ]; then
    echo "OK";
    exit 0;
fi

cnt=$(echo "$data" | wc -l)

echo "***GOT $cnt UNEXPECTED SYMBOLS***"
echo "$data"
exit 1;
