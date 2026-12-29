#pragma once

#include <library/cpp/lwtrace/all.h>

namespace NKikimr::NColumnShard {

#define YDB_CS_MOVE_DATA(PROBE, EVENT, GROUPS, TYPES, NAMES)                                                                                \
    PROBE(MoveDataQueued, GROUPS("Orbit", "MoveData"), TYPES(ui64, ui64, ui64, ui64, ui64, bool, bool),                                     \
        NAMES("tabletId", "generation", "requestId", "groups", "queueDepth", "portionsLoaded", "mediatorReady"))                            \
    PROBE(MoveDataEvent, GROUPS("MoveData"), TYPES(ui64, ui64, ui64, TString, TDuration),                                                   \
        NAMES("tabletId", "generation", "requestId", "event", "elapsedMs"))                                                                 \
    PROBE(MoveDataProgress, GROUPS("MoveData"), TYPES(ui64, ui64, ui64, TString, bool, ui64, ui64, ui64, ui64, bool, ui64, bool),           \
        NAMES("tabletId", "generation", "requestId", "phase", "scanning", "tracked", "waitingForCommit", "ready", "tasks", "retryDeferred", \
            "pendingDeletes", "vacuumCompleted"))                                                                                           \
    PROBE(MoveDataRewrite, GROUPS("MoveData"), TYPES(ui64, ui64, ui64, TString, TString, TString, ui64),                                    \
        NAMES("tabletId", "generation", "requestId", "event", "reason", "taskId", "portions"))

LWTRACE_DECLARE_PROVIDER(YDB_CS_MOVE_DATA)

}   // namespace NKikimr::NColumnShard
