#pragma once

#include <ydb/core/base/events.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/protos/statistics.pb.h>
#include <ydb/core/protos/analyze_operation.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <ydb/library/actors/core/events.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <bit>
#include <variant>


namespace NKikimr {

// Count-min sketch and equi-width histogram blobs are serialized in native
// byte order and persisted in .metadata/statistics_v2, then read back by other
// nodes. That pins those stored formats to little-endian architectures.
// Equi-height histograms use protobuf (endian-independent).
// The count-min sketch additionally pins struct layout (member order, padding,
// sizeof) since its blob is the in-memory object reinterpreted directly, so a
// byte-swap layer alone would not unblock a big-endian port.
static_assert(std::endian::native == std::endian::little,
              "statistics blobs in .metadata/statistics_v2 are little-endian");

class TCountMinSketch;
class TEqWidthHistogram;
class TEqHeightHistogram;

namespace NStat {

struct TStatSimple {
    ui64 RowCount = 0;
    ui64 BytesSize = 0;
};

struct TStatSimpleColumn {
    std::optional<NKikimrStat::TSimpleColumnStatistics> Data;
};

struct TStatCountMinSketch {
    std::shared_ptr<TCountMinSketch> CountMin;
};

struct TStatEqWidthHistogram {
    std::shared_ptr<TEqWidthHistogram> Data;
};

struct TStatEqHeightHistogram {
    std::shared_ptr<TEqHeightHistogram> Data;
};

struct TStatTableSummary {
    std::optional<NKikimrStat::TTableSummaryStatistics> Data;
};

// NB: enum values are serialized into the .metadata/statistics_v2 table.
enum class EStatType {
    // Simple table statistics calculated by aggregating shard statistics reports
    // (row count may be incorrect if the table is not fully compacted as it counts all row versions).
    SIMPLE = 0,
    // Simple column statistics (number of distinct values, min/max).
    SIMPLE_COLUMN = 1,
    // Count-min sketch column statistics.
    COUNT_MIN_SKETCH = 2,
    // Equi-width histogram column statistics.
    EQ_WIDTH_HISTOGRAM = 3,
    // Correct table row count calculated during ANALYZE.
    TABLE_SUMMARY = 4,
    // Equi-height histogram over a tuple of columns (multi-column).
    EQ_HEIGHT_HISTOGRAM = 5,
};

// Absent for SIMPLE/TABLE_SUMMARY stats;
// a single column tag (most stat types)
// an ordered column-tag tuple (multi-column stats).
class TColumnTags {
public:
    TColumnTags() = default;
    TColumnTags(ui32 tag) : Tags(tag) {}
    TColumnTags(std::vector<ui32> tags) : Tags(std::move(tags)) {}

    // The single column tag, or nullopt if unset or multi-column.
    std::optional<ui32> AsSingle() const {
        if (const auto* tag = std::get_if<ui32>(&Tags)) {
            return *tag;
        }
        return std::nullopt;
    }

    // The multi-column tuple, or nullptr if unset or single-column.
    const std::vector<ui32>* AsMulti() const {
        return std::get_if<std::vector<ui32>>(&Tags);
    }

private:
    std::variant<std::monostate, ui32, std::vector<ui32>> Tags;
};

struct TRequest {
    TPathId PathId;
    TColumnTags ColumnTags;
    // Requires understanding TResponse::Sampling.
    bool AcceptSampledStatistics = false;
};

struct TResponse {
    bool Success = true;
    TRequest Req;
    TStatSimple Simple;
    TStatSimpleColumn SimpleColumn;
    TStatCountMinSketch CountMinSketch;
    TStatEqWidthHistogram EqWidthHistogram;
    TStatEqHeightHistogram EqHeightHistogram;
    TStatTableSummary TableSummary;
    std::optional<NKikimrStat::TSamplingStatistics> Sampling;
};

// A single item of columnar statistics ready to be saved in the internal table.
struct TStatisticsItem {
    TStatisticsItem(
            std::optional<ui32> columnTag,
            EStatType type,
            TString data)
        : ColumnTags(columnTag ? TColumnTags(*columnTag) : TColumnTags())
        , Type(type)
        , Data(std::move(data))
    {}

    TStatisticsItem(
            std::vector<ui32> columnTags,
            EStatType type,
            TString data)
        : ColumnTags(std::move(columnTags))
        , Type(type)
        , Data(std::move(data))
    {}

    TColumnTags ColumnTags;
    EStatType Type;
    TString Data;
    std::optional<NKikimrStat::TSamplingStatistics> Sampling;
};

struct TEvStatistics {
    enum EEv {
        EvGetStatistics = EventSpaceBegin(TKikimrEvents::ES_STATISTICS),
        EvGetStatisticsResult,

        EvGetStatisticsFromSS, // deprecated
        EvGetStatisticsFromSSResult, // deprecated

        EvBroadcastStatistics, // deprecated
        EvRegisterNode, // deprecated

        EvConfigureAggregator,

        EvConnectSchemeShard,
        EvSchemeShardStats,
        EvConnectNode,
        EvRequestStats,
        EvPropagateStatistics,
        EvStatisticsIsDisabled,
        EvPropagateStatisticsResponse,

        EvStatTableCreationResponse,
        EvSaveStatisticsQueryResponse,
        EvDeleteStatisticsQueryResponse,
        EvLoadStatisticsQueryResponse,

        EvAnalyze,
        EvAnalyzeResponse,
        EvAnalyzeStatus,
        EvAnalyzeStatusResponse,

        EvAnalyzeShard, // deprecated (old aggregation tree, kept for enum value stability)
        EvAnalyzeShardResponse, // deprecated

        EvStatisticsRequest, // deprecated
        EvStatisticsResponse, // deprecated

        EvAggregateStatistics, // deprecated
        EvAggregateStatisticsResponse, // deprecated
        EvAggregateKeepAlive, // deprecated
        EvAggregateKeepAliveAck, // deprecated

        EvAnalyzeActorResult,

        EvAnalyzeCancel,

        EvAnalyzeOpListRequest,
        EvAnalyzeOpListResponse,
        EvAnalyzeOpGetRequest,
        EvAnalyzeOpGetResponse,
        EvAnalyzeOpCancelRequest,
        EvAnalyzeOpCancelResponse,
        EvAnalyzeOpForgetRequest,
        EvAnalyzeOpForgetResponse,
        EvAnalyzeActorProgress,
        EvAnalyzeScanBudgetConfigure,
        EvAnalyzeScanBudgetOpen,
        EvAnalyzeScanBudgetSubmit,
        EvAnalyzeScanBudgetClose,
        EvAnalyzeScanBudgetStopped,
        EvAnalyzeScanBudgetSetUserDependencies,
        EvCleanupDescribeResult,
        EvReadStatisticsKeysResponse,

        EvEnd
    };

    struct TEvGetStatistics : public TEventLocal<TEvGetStatistics, EvGetStatistics> {
        TString Database;
        EStatType StatType;
        std::vector<TRequest> StatRequests;
    };

    struct TEvGetStatisticsResult : public TEventLocal<TEvGetStatisticsResult, EvGetStatisticsResult> {
        bool Success = true;
        std::vector<TResponse> StatResponses;
    };

    struct TEvConfigureAggregator : public TEventPB<
        TEvConfigureAggregator,
        NKikimrStat::TEvConfigureAggregator,
        EvConfigureAggregator>
    {
        TEvConfigureAggregator() = default;

        explicit TEvConfigureAggregator(const TString& database) {
            Record.SetDatabase(database);
        }
    };

    struct TEvConnectSchemeShard : public TEventPB<
        TEvConnectSchemeShard,
        NKikimrStat::TEvConnectSchemeShard,
        EvConnectSchemeShard>
    {};

    struct TEvSchemeShardStats : public TEventPB<
        TEvSchemeShardStats,
        NKikimrStat::TEvSchemeShardStats,
        EvSchemeShardStats>
    {};

    struct TEvConnectNode : public TEventPB<
        TEvConnectNode,
        NKikimrStat::TEvConnectNode,
        EvConnectNode>
    {};

    struct TEvRequestStats : public TEventPB<
        TEvRequestStats,
        NKikimrStat::TEvRequestStats,
        EvRequestStats>
    {};

    struct TEvPropagateStatistics : public TEventPreSerializedPB<
        TEvPropagateStatistics,
        NKikimrStat::TEvPropagateStatistics,
        EvPropagateStatistics>
    {};

    struct TEvStatisticsIsDisabled : public TEventPB<
        TEvStatisticsIsDisabled,
        NKikimrStat::TEvStatisticsIsDisabled,
        EvStatisticsIsDisabled>
    {};

    struct TEvPropagateStatisticsResponse : public TEventPB<
        TEvPropagateStatisticsResponse,
        NKikimrStat::TEvPropagateStatisticsResponse,
        EvPropagateStatisticsResponse>
    {};

    struct TEvStatTableCreationResponse : public TEventLocal<
        TEvStatTableCreationResponse,
        EvStatTableCreationResponse>
    {
        bool Success = true;
    };

    struct TEvSaveStatisticsQueryResponse : public TEventLocal<
        TEvSaveStatisticsQueryResponse,
        EvSaveStatisticsQueryResponse>
    {
        TEvSaveStatisticsQueryResponse(
                Ydb::StatusIds::StatusCode status,
                NYql::TIssues issues,
                TPathId pathId)
            : Status(status)
            , Issues(std::move(issues))
            , PathId(std::move(pathId))
            , Success(Status == Ydb::StatusIds::SUCCESS)
        {}

        Ydb::StatusIds::StatusCode Status;
        NYql::TIssues Issues;
        TPathId PathId;
        bool Success = true;
    };

    struct TEvLoadStatisticsQueryResponse : public TEventLocal<
        TEvLoadStatisticsQueryResponse,
        EvLoadStatisticsQueryResponse>
    {
        Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::STATUS_CODE_UNSPECIFIED;
        NYql::TIssues Issues;
        bool Success = true;
        std::optional<TString> Data;
        std::optional<NKikimrStat::TSamplingStatistics> Sampling;
    };

    struct TEvDeleteStatisticsQueryResponse : public TEventLocal<
        TEvDeleteStatisticsQueryResponse,
        EvDeleteStatisticsQueryResponse>
    {
        Ydb::StatusIds::StatusCode Status;
        NYql::TIssues Issues;
        bool Success = true;
    };

    struct TEvAnalyze : public TEventPB<
        TEvAnalyze,
        NKikimrStat::TEvAnalyze,
        EvAnalyze>
    {};

    struct TEvAnalyzeResponse : public TEventPB<
        TEvAnalyzeResponse,
        NKikimrStat::TEvAnalyzeResponse,
        EvAnalyzeResponse>
    {};

    struct TEvAnalyzeStatus : public TEventPB<
        TEvAnalyzeStatus,
        NKikimrStat::TEvAnalyzeStatus,
        EvAnalyzeStatus>
    {};

    struct TEvAnalyzeStatusResponse : public TEventPB<
        TEvAnalyzeStatusResponse,
        NKikimrStat::TEvAnalyzeStatusResponse,
        EvAnalyzeStatusResponse>
    {};

    struct TEvAnalyzeCancel : public TEventPB<
        TEvAnalyzeCancel,
        NKikimrStat::TEvAnalyzeCancel,
        EvAnalyzeCancel>
    {};

    struct TEvAnalyzeActorResult : public TEventLocal<
        TEvAnalyzeActorResult, EvAnalyzeActorResult>
    {
        enum class EStatus {
            Success,
            InternalError,
            TableNotFound,
        };
        EStatus Status;
        NYql::TIssues Issues;
        std::vector<TStatisticsItem> Statistics;
        bool Final; // Indicates that the actor has finished.

        TEvAnalyzeActorResult(std::vector<TStatisticsItem> statistics, bool final)
            : Status(EStatus::Success)
            , Statistics(std::move(statistics))
            , Final(final)
        {}

        explicit TEvAnalyzeActorResult(EStatus status) : Status(status), Final(true) {}
    };

    struct TEvAnalyzeOpListRequest : public TEventPB<
        TEvAnalyzeOpListRequest,
        NKikimrAnalyzeOp::TEvListRequest,
        EvAnalyzeOpListRequest>
    {
        TEvAnalyzeOpListRequest() = default;
        explicit TEvAnalyzeOpListRequest(const TString& dbName, ui64 pageSize, const TString& pageToken) {
            Record.SetDatabaseName(dbName);
            Record.SetPageSize(pageSize);
            Record.SetPageToken(pageToken);
        }
    };

    struct TEvAnalyzeOpListResponse : public TEventPB<
        TEvAnalyzeOpListResponse,
        NKikimrAnalyzeOp::TEvListResponse,
        EvAnalyzeOpListResponse>
    {};

    struct TEvAnalyzeOpGetRequest : public TEventPB<
        TEvAnalyzeOpGetRequest,
        NKikimrAnalyzeOp::TEvGetRequest,
        EvAnalyzeOpGetRequest>
    {
        TEvAnalyzeOpGetRequest() = default;
        TEvAnalyzeOpGetRequest(const TString& dbName, const TString& operationId) {
            Record.SetDatabaseName(dbName);
            Record.SetOperationId(operationId);
        }
    };

    struct TEvAnalyzeOpGetResponse : public TEventPB<
        TEvAnalyzeOpGetResponse,
        NKikimrAnalyzeOp::TEvGetResponse,
        EvAnalyzeOpGetResponse>
    {};

    struct TEvAnalyzeOpCancelRequest : public TEventPB<
        TEvAnalyzeOpCancelRequest,
        NKikimrAnalyzeOp::TEvCancelRequest,
        EvAnalyzeOpCancelRequest>
    {
        TEvAnalyzeOpCancelRequest() = default;
        TEvAnalyzeOpCancelRequest(const TString& dbName, const TString& operationId) {
            Record.SetDatabaseName(dbName);
            Record.SetOperationId(operationId);
        }
    };

    struct TEvAnalyzeOpCancelResponse : public TEventPB<
        TEvAnalyzeOpCancelResponse,
        NKikimrAnalyzeOp::TEvCancelResponse,
        EvAnalyzeOpCancelResponse>
    {};

    struct TEvAnalyzeOpForgetRequest : public TEventPB<
        TEvAnalyzeOpForgetRequest,
        NKikimrAnalyzeOp::TEvForgetRequest,
        EvAnalyzeOpForgetRequest>
    {
        TEvAnalyzeOpForgetRequest() = default;
        TEvAnalyzeOpForgetRequest(const TString& dbName, const TString& operationId) {
            Record.SetDatabaseName(dbName);
            Record.SetOperationId(operationId);
        }
    };

    struct TEvAnalyzeOpForgetResponse : public TEventPB<
        TEvAnalyzeOpForgetResponse,
        NKikimrAnalyzeOp::TEvForgetResponse,
        EvAnalyzeOpForgetResponse>
    {};

    struct TEvAnalyzeActorProgress : public TEventLocal<TEvAnalyzeActorProgress, EvAnalyzeActorProgress> {
        TString OperationId;   // binary ULID
        TPathId PathId;
        ui32 ShardsTotal = 0;
        ui32 ShardsDone  = 0;

        TEvAnalyzeActorProgress(TString operationId, TPathId pathId, ui32 shardsTotal, ui32 shardsDone)
            : OperationId(std::move(operationId))
            , PathId(pathId)
            , ShardsTotal(shardsTotal)
            , ShardsDone(shardsDone)
        {}
    };
};

} // NStat
} // NKikimr
