#pragma once

#include <ydb/core/base/defs.h>
#include <ydb/library/actors/async/async.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <util/generic/hash_set.h>

#include <optional>

namespace NKikimr::NReplication::NController {

struct TSecretProbeTopic {
    struct TIndex {
        ui64 TargetId;
        TString TablePath;
        TString Name;
    };

    TString Path;
    std::optional<TIndex> SchemaManagedIndex;
};

NActors::async<NYdb::EStatus> ProbeSourceStream(const TActorId& proxy, const TSecretProbeTopic& topic,
    THashSet<ui64>& missingIndexStreams);

} // NKikimr::NReplication::NController
