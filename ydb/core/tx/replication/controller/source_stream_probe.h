#pragma once

#include "replication.h"

#include <ydb/library/actors/async/async.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <optional>

namespace NYdb::inline Dev::NTable {
    class TIndexDescription;
}

namespace NKikimr::NReplication::NController {

bool MayHaveImplTable(const NYdb::NTable::TIndexDescription& index, TStringBuf name);

// An inherited feed with no recorded step cannot prove replacement by time.
inline bool IsNewerIndexTable(ui64 feedCreationStep, ui64 tableCreationStep) {
    return feedCreationStep && tableCreationStep > feedCreationStep;
}

struct TSecretProbeTopic {
    struct TIndex {
        ui64 TargetId;
        TString TablePath;
        TString Name;
        std::optional<ui64> RowFeedCreationStep = std::nullopt; // zero if registration predates the recorded step
    };

    TString Path;
    std::optional<TIndex> SchemaManagedIndex;
    TString LegacyStreamPath = {}; // base feed of a table still awaiting catalog adoption
};

NActors::async<NYdb::EStatus> ProbeSourceStream(const TActorId& proxy, const TSecretProbeTopic& topic,
    TIndexRecoveries& missingIndexStreams, TDuration timeout);

} // NKikimr::NReplication::NController
