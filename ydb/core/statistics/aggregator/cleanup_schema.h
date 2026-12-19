#pragma once

#include <ydb/core/statistics/events.h>
#include <ydb/library/actors/core/actor.h>

#include <util/generic/hash_set.h>

#include <optional>
#include <set>

namespace NKikimr::NStat {

    struct TCleanupTableSchema {
        ui64 TableVersion = 0;
        ui64 SchemaVersion = 0;
        THashSet<ui32> ColumnIds;
        std::set<std::pair<EStatType, TString>> MultiColumnKeys;

        bool IsObsolete(ui32 statType, TStringBuf columnTags) const;
    };

    enum class ECleanupDescribeStatus {
        Root, // An absent version requires checking individual paths (legacy, missing or redirected root).
        Table,
        NotFound,
        Unavailable,
    };

    struct TEvStatisticsCleanupDescribeResult
        : NActors::TEventLocal<TEvStatisticsCleanupDescribeResult, TEvStatistics::EvCleanupDescribeResult> {
        TPathId PathId;
        ui64 SchemeShardId = 0;
        TVector<ui64> DeletedSchemeShards;
        ECleanupDescribeStatus Status = ECleanupDescribeStatus::Unavailable;
        std::optional<ui64> DatabaseSchemaVersion;
        TCleanupTableSchema Schema;
    };

    // Describe the local root (schemeShardId, 1) to obtain the database version,
    // or a physical table ID to obtain its current schema.
    IActor* CreateStatisticsCleanupDescribe(TActorId replyTo, ui64 schemeShardId, TPathId pathId,
                                            bool schemeShardDeleted = false);

} // namespace NKikimr::NStat
