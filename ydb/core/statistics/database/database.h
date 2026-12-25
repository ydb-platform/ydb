#pragma once

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/protos/statistics.pb.h>
#include <ydb/core/statistics/events.h>
#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NStat {

inline constexpr TStringBuf StatisticsTablePath = ".metadata/statistics_v2";
inline constexpr ui32 StatisticsKeysPageSize = 256;

struct TStatisticsKey {
    ui32 StatType;
    TString ColumnTags;

    bool operator==(const TStatisticsKey&) const = default;
};

struct TEvReadStatisticsKeysResponse : TEventLocal<TEvReadStatisticsKeysResponse,
    TEvStatistics::EvReadStatisticsKeysResponse> {
    Ydb::StatusIds::StatusCode Status;
    NYql::TIssues Issues;
    std::vector<TStatisticsKey> Keys;
    std::vector<TPathId> Paths;
    // Inclusive upper path for the next discovery page, even after a page of fences.
    std::optional<TPathId> NextUpperBound;
    bool End = false;
};

NActors::IActor* CreateReadStatisticsKeysQuery(const NActors::TActorId& replyTo,
    const TString& database, const TPathId& pathId,
    std::optional<TStatisticsKey> after = {}, ui32 limit = StatisticsKeysPageSize);

// Return paths with statistics encountered in a bounded primary-key page.
// Descending path IDs keep newly appended tables behind the cursor.
NActors::IActor* CreateDiscoverStatisticsPathsQuery(const NActors::TActorId& replyTo,
    const TString& database, std::optional<TPathId> upperBound, ui32 limit = StatisticsKeysPageSize);

NActors::IActor* CreateStatisticsTableCreator(std::unique_ptr<NActors::IEventBase> event, const TString& database);

NActors::IActor* CreateSaveStatisticsQuery(const NActors::TActorId& replyActorId, const TString& database,
    const TPathId& pathId, std::vector<TStatisticsItem>&& items, ui64 attemptId = 0);

void DispatchLoadStatisticsQuery(
    const NActors::TActorId& replyActorId, ui64 queryId,
    const TString& database, const TPathId& pathId, EStatType statType, const TColumnTags& columnTags,
    bool acceptSampledStatistics = false);

NActors::IActor* CreateDeleteStatisticsQuery(const NActors::TActorId& replyActorId, const TString& database,
    const TPathId& pathId, ui64 attemptId = 0);

NActors::IActor* CreateDeleteStatisticsQuery(const NActors::TActorId& replyActorId, const TString& database,
    const TPathId& pathId, ui64 attemptId, std::vector<TStatisticsKey> keys);

};
