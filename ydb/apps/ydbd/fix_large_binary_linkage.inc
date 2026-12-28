# Discard .debug_aranges to avoid DWARF32 relocation overflow in large binaries
# (DWARF32 4 GB limit on .debug_info, see https://github.com/ydb-platform/ydb/pull/46154).
# mold cannot parse SECTIONS-based linker scripts, so the script is skipped only when
# the mold linker is actually in use: mold flags are added for clang builds only.
# Such builds are expected to carry -gdwarf-5 -fdebug-types-section (e.g. via
# ya.conf [flags]) to keep .debug_info under the 4 GB DWARF32 limit.
IF (OS_LINUX)
    IF (NOT CLANG OR NOT USE_MOLD_LINKER)
        LINKER_SCRIPT(${ARCADIA_ROOT}/ydb/apps/ydbd/strip_debug.ld)
    ENDIF()
ENDIF()
