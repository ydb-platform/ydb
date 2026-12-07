#pragma once

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/library/aclib/aclib.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

namespace NKikimr::NReplication {

// Tickets for the reserved system domain cannot be issued by the public API.
inline constexpr TStringBuf ReplicaLocalWriterSidPrefix = "replica-index:";
inline constexpr TStringBuf ReplicaLocalWriterSidSuffix = "@" BUILTIN_SYSTEM_DOMAIN;
inline constexpr TStringBuf ReplicaLocalCheckpointTable = "replica_local_fulltext_checkpoints";
inline constexpr TStringBuf ReplicaLocalCheckpointSuffix = "/.metadata/replica_local_fulltext_checkpoints";

inline TString MakeReplicaLocalWriterSid(const TPathId& pathId) {
    return TStringBuilder() << ReplicaLocalWriterSidPrefix << pathId.OwnerId << ':' << pathId.LocalPathId
        << ReplicaLocalWriterSidSuffix;
}

inline TPathId ParseReplicaLocalWriterSid(TStringBuf sid) {
    TStringBuf owner, table;
    TPathId pathId;
    if (sid.SkipPrefix(ReplicaLocalWriterSidPrefix) && sid.ChopSuffix(ReplicaLocalWriterSidSuffix)
            && sid.TrySplit(':', owner, table)
            && TryFromString(owner, pathId.OwnerId) && TryFromString(table, pathId.LocalPathId))
    {
        return pathId;
    }
    return {};
}

} // namespace NKikimr::NReplication
