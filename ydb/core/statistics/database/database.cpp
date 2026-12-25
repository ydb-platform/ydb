#include "database.h"

#include <ydb/core/statistics/events.h>

#include <ydb/library/table_creator/table_creator.h>
#include <ydb/library/query_actor/query_actor.h>
#include <ydb/public/lib/scheme_types/scheme_type_id.h>

#include <util/string/cast.h>
#include <util/string/join.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::STATISTICS

namespace NKikimr::NStat {

// Canonical `column_tags` key for a statistic: the comma-joined ordered tag tuple for multi-column
// stats, the single decimal tag for single-column stats, or the empty string for stats with no
// column (SIMPLE/TABLE_SUMMARY). Producer (save) and consumer (load) must agree on this encoding.
static TString SerializeColumnTags(const TColumnTags& tags) {
    if (const auto* multi = tags.AsMulti()) {
        return JoinSeq(",", *multi);
    }
    if (const auto single = tags.AsSingle()) {
        return ToString(*single);
    }
    return {};
}

static bool IsCompleteSamplingMetadata(const NKikimrStat::TSamplingStatistics& sampling) {
    if (!sampling.HasRequestedRate() || !sampling.HasSampleRows()) {
        return false;
    }
    switch (sampling.GetMethod()) {
        case NKikimrStat::TSamplingStatistics::METHOD_UNSPECIFIED: // Older shard-subset samples.
        case NKikimrStat::TSamplingStatistics::SHARD_SUBSET:
            return sampling.HasEligibleUnits() && sampling.HasSelectedUnits();
        case NKikimrStat::TSamplingStatistics::PK_UNIT_BERNOULLI:
            return sampling.HasSeed();
        default:
            return false;
    }
}

class TStatisticsTableCreator : public TActorBootstrapped<TStatisticsTableCreator> {
public:
    explicit TStatisticsTableCreator(std::unique_ptr<NActors::IEventBase> resultEvent, const TString& database)
        : ResultEvent(std::move(resultEvent))
        , Database(database)
    {}

    void Registered(NActors::TActorSystem* sys, const NActors::TActorId& owner) override {
        NActors::TActorBootstrapped<TStatisticsTableCreator>::Registered(sys, owner);
        Owner = owner;
    }

    void Bootstrap() {
        Become(&TStatisticsTableCreator::StateFunc);

        NKikimrSchemeOp::TPartitioningPolicy partitioningPolicy;
        partitioningPolicy.SetSizeToSplit(2 << 30);

        Register(
            CreateTableCreator(
                { ".metadata", "statistics_v2" },
                {
                    Col("owner_id", NScheme::NTypeIds::Uint64),
                    Col("local_path_id", NScheme::NTypeIds::Uint64),
                    Col("stat_type", NScheme::NTypeIds::Uint32),
                    Col("column_tags", NScheme::NTypeIds::String),
                    Col("data", NScheme::NTypeIds::String),
                    Col("sampled_data", NScheme::NTypeIds::String),
                },
                { "owner_id", "local_path_id", "stat_type", "column_tags"},
                NKikimrServices::STATISTICS,
                Nothing(),
                Database,
                true,
                std::move(partitioningPolicy)
            )
        );
    }

private:
    static NKikimrSchemeOp::TColumnDescription Col(const TString& columnName, const char* columnType) {
        NKikimrSchemeOp::TColumnDescription desc;
        desc.SetName(columnName);
        desc.SetType(columnType);
        return desc;
    }

    static NKikimrSchemeOp::TColumnDescription Col(const TString& columnName, NScheme::TTypeId columnType) {
        return Col(columnName, NScheme::TypeName(columnType));
    }

    void Handle(TEvTableCreator::TEvCreateTableResponse::TPtr&) {
        Send(Owner, std::move(ResultEvent));
        PassAway();
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvTableCreator::TEvCreateTableResponse, Handle);
    )

private:
    std::unique_ptr<NActors::IEventBase> ResultEvent;
    const TString Database;
    NActors::TActorId Owner;
};

NActors::IActor* CreateStatisticsTableCreator(std::unique_ptr<NActors::IEventBase> event, const TString& database) {
    return new TStatisticsTableCreator(std::move(event), database);
}


// A reserved key in the same table keeps old retry actors from overwriting a
// newer traversal. Reading the fence and changing the statistics must share a
// serializable transaction, including when retrying a failed transaction.
static constexpr ui32 TraversalFenceType = std::numeric_limits<ui32>::max();

class TReadStatisticsKeysQuery : public TQueryBase {
public:
    TReadStatisticsKeysQuery(TActorId replyTo, const TString& database, bool discoverPaths,
        std::optional<TPathId> path, std::optional<TStatisticsKey> after, ui32 limit)
        : TQueryBase(NKikimrServices::STATISTICS, {}, database, true)
        , ReplyTo(replyTo), DiscoverPaths(discoverPaths), Path(path), After(std::move(after)), Limit(limit)
    {}

private:
    const TActorId ReplyTo;
    const bool DiscoverPaths;
    const std::optional<TPathId> Path;
    const std::optional<TStatisticsKey> After;
    const ui32 Limit;
    std::unique_ptr<TEvReadStatisticsKeysResponse> Reply = std::make_unique<TEvReadStatisticsKeysResponse>();

    void OnRunQuery() override {
        if (!Limit || Limit > StatisticsKeysPageSize) {
            Finish(Ydb::StatusIds::BAD_REQUEST, "Invalid statistics key page size");
            return;
        }
        TStringBuilder sql;
        NYdb::TParamsBuilder params;
        sql << "DECLARE $limit AS Uint64; DECLARE $fence AS Uint32;\n";
        params.AddParam("$limit").Uint64(Limit).Build();
        params.AddParam("$fence").Uint32(TraversalFenceType).Build();
        if (Path) {
            sql << "DECLARE $owner AS Uint64; DECLARE $path AS Uint64;\n";
            params.AddParam("$owner").Uint64(Path->OwnerId).Build();
            params.AddParam("$path").Uint64(Path->LocalPathId).Build();
        }
        if (DiscoverPaths) {
            sql << "SELECT COALESCE(owner_id, 0ul), COALESCE(local_path_id, 0ul), COALESCE(stat_type = $fence, false)"
                << " FROM `" << StatisticsTablePath << "` WHERE owner_id > 0ul AND local_path_id > 0ul";
            if (Path) {
                sql << " AND ((owner_id, local_path_id) < ($owner, $path) OR"
                    << " (owner_id = $owner AND local_path_id = $path AND (stat_type IS NULL OR stat_type < $fence)))";
            }
            sql << " ORDER BY owner_id DESC, local_path_id DESC, stat_type DESC";
        } else {
            if (After) {
                sql << "DECLARE $type AS Uint32; DECLARE $tags AS String;\n";
                params.AddParam("$type").Uint32(After->StatType).Build();
                params.AddParam("$tags").String(After->ColumnTags).Build();
            }
            sql << "SELECT COALESCE(stat_type, 0u), COALESCE(column_tags, '') FROM `" << StatisticsTablePath
                << "` WHERE owner_id = $owner AND local_path_id = $path AND stat_type != $fence AND column_tags IS NOT NULL";
            if (After) {
                sql << " AND (stat_type, column_tags) > ($type, $tags)";
            }
            sql << " ORDER BY stat_type, column_tags";
        }
        RunDataQuery(sql << " LIMIT $limit;", &params);
    }

    void OnQueryResult() override {
        const auto& result = ResultSets.at(0);
        if (result.Truncated() && !result.RowsCount()) {
            Finish(Ydb::StatusIds::PRECONDITION_FAILED, "Truncated statistics key page contains no cursor");
            return;
        }
        Reply->End = !result.Truncated() && result.RowsCount() < Limit;
        NYdb::TResultSetParser rows(result);
        while (rows.TryNextRow()) {
            if (DiscoverPaths) {
                const TPathId path(rows.ColumnParser(0).GetUint64(), rows.ColumnParser(1).GetUint64());
                const bool atFence = rows.ColumnParser(2).GetBool();
                if (!atFence && (Reply->Paths.empty() || Reply->Paths.back() != path)) {
                    Reply->Paths.push_back(path);
                }
                if (!Reply->End) {
                    // The fence sorts first. Keep its path eligible until we have seen a statistic.
                    Reply->NextUpperBound = atFence ? path : TPathId(path.OwnerId, path.LocalPathId - 1);
                }
            } else {
                Reply->Keys.push_back({rows.ColumnParser(0).GetUint32(), TString(rows.ColumnParser(1).GetString())});
            }
        }
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        Reply->Status = status;
        Reply->Issues = std::move(issues);
        Send(ReplyTo, Reply.release());
    }
};

NActors::IActor* CreateReadStatisticsKeysQuery(const TActorId& replyTo, const TString& database,
        const TPathId& pathId, std::optional<TStatisticsKey> after, ui32 limit) {
    return new TReadStatisticsKeysQuery(replyTo, database, false, pathId, std::move(after), limit);
}

NActors::IActor* CreateDiscoverStatisticsPathsQuery(const TActorId& replyTo, const TString& database,
        std::optional<TPathId> upperBound, ui32 limit) {
    return new TReadStatisticsKeysQuery(replyTo, database, true, upperBound, {}, limit);
}

class TTraversalWriteQuery : public TQueryBase {
protected:
    TTraversalWriteQuery(const TString& database, const TPathId& pathId, ui64 attemptId)
        : TQueryBase(NKikimrServices::STATISTICS, {}, database, true)
        , PathId(pathId)
        , AttemptId(attemptId)
    {}

    const TPathId PathId;
    virtual void WriteStatistics() = 0;
    virtual void OnWriteResult() = 0;

    TTxControl WriteTx(bool commit) const {
        if (TxId) {
            return commit ? TTxControl::ContinueAndCommitTx() : TTxControl::ContinueTx();
        }
        return commit ? TTxControl::BeginAndCommitTx() : TTxControl::BeginTx();
    }

    NYdb::TParamsBuilder FenceKey() const {
        NYdb::TParamsBuilder params;
        params.AddParam("$owner").Uint64(PathId.OwnerId).Build();
        params.AddParam("$path").Uint64(PathId.LocalPathId).Build();
        params.AddParam("$type").Uint32(TraversalFenceType).Build();
        return params;
    }

private:
    const ui64 AttemptId;

    void OnRunQuery() final {
        if (!AttemptId) {
            StartWrite();
            return;
        }
        auto params = FenceKey();
        SetQueryResultHandler(&TTraversalWriteQuery::OnReadFence);
        RunDataQuery(TStringBuilder() << R"(
            DECLARE $owner AS Uint64;
            DECLARE $path AS Uint64;
            DECLARE $type AS Uint32;
            SELECT data FROM `)" << StatisticsTablePath << R"(`
            WHERE owner_id = $owner AND local_path_id = $path
                AND stat_type = $type AND column_tags = '';
        )", &params, TTxControl::BeginTx());
    }

    void OnReadFence() {
        NYdb::TResultSetParser rows(ResultSets.at(0));
        if (rows.TryNextRow()) {
            auto& data = rows.ColumnParser("data");
            const ui64 previous = FromString<ui64>(data.GetKind() == NYdb::TTypeParser::ETypeKind::Optional
                ? data.GetOptionalString().value() : data.GetString());
            if (previous > AttemptId) {
                CommitTransaction();
                return;
            }
            if (previous == AttemptId) {
                StartWrite();
                return;
            }
        }
        auto params = FenceKey();
        params.AddParam("$attempt").String(ToString(AttemptId)).Build();
        SetQueryResultHandler(&TTraversalWriteQuery::StartWrite);
        RunDataQuery(TStringBuilder() << R"(
            DECLARE $owner AS Uint64;
            DECLARE $path AS Uint64;
            DECLARE $type AS Uint32;
            DECLARE $attempt AS String;
            UPSERT INTO `)" << StatisticsTablePath << R"(`
                (owner_id, local_path_id, stat_type, column_tags, data)
                VALUES ($owner, $path, $type, '', $attempt);
        )", &params, TTxControl::ContinueTx());
    }

    void StartWrite() {
        SetQueryResultHandler(&TTraversalWriteQuery::OnWriteResult);
        WriteStatistics();
    }
};

class TSaveStatisticsQuery : public TTraversalWriteQuery, public TQueryRetryActorMixin<TSaveStatisticsQuery, TEvStatistics::TEvSaveStatisticsQueryResponse> {
private:
    std::vector<TStatisticsItem> SampledItems;
    std::vector<TStatisticsItem> FullItems;
    bool SavingSampledRows = true;

public:
    TSaveStatisticsQuery(
        const TString& database, const TPathId& pathId, std::vector<TStatisticsItem> items, ui64 attemptId)
        : TTraversalWriteQuery(database, pathId, attemptId)
    {
        for (auto& item : items) {
            if (item.Sampling) {
                SampledItems.push_back(std::move(item));
            } else {
                FullItems.push_back(std::move(item));
            }
        }
    }

    void WriteStatistics() override {
        if (SavingSampledRows && SampledItems.empty()) {
            SavingSampledRows = false;
        }
        const auto& items = SavingSampledRows ? SampledItems : FullItems;
        if (items.empty()) {
            if (TxId) {
                CommitTransaction();
                return;
            }
            Finish();
            return;
        }

        TStringBuilder sql;
        sql << R"(
            DECLARE $rows AS List<Struct<
                column_tags: String,
                data: String,
                local_path_id: Uint64,
                owner_id: Uint64,
                stat_type: Uint32
            >>;

            UPSERT INTO `)" << StatisticsTablePath << R"(`
        )";
        if (SavingSampledRows) {
            sql << R"(
                (column_tags, local_path_id, owner_id, sampled_data, stat_type)
            SELECT column_tags, local_path_id, owner_id, data AS sampled_data, stat_type
            FROM AS_TABLE($rows);
            )";
        } else {
            sql << R"(
                (column_tags, data, local_path_id, owner_id, sampled_data, stat_type)
            SELECT column_tags, data, local_path_id, owner_id, NULL AS sampled_data, stat_type
            FROM AS_TABLE($rows);
            )";
        }

        NYdb::TParamsBuilder params;
        auto& rows = params.AddParam("$rows").BeginList();
        for (const auto& item : items) {
            auto& row = rows.AddListItem().BeginStruct();
            row.AddMember("column_tags").String(SerializeColumnTags(item.ColumnTags));
            row.AddMember("local_path_id").Uint64(PathId.LocalPathId);
            row.AddMember("owner_id").Uint64(PathId.OwnerId);
            row.AddMember("stat_type").Uint32(static_cast<ui32>(item.Type));
            if (item.Sampling) {
                NKikimrStat::TSampledStatistic payload;
                *payload.MutableSampling() = *item.Sampling;
                // No data supersedes an older sample without touching full statistics.
                if (!item.Data.empty()) {
                    payload.SetData(item.Data);
                }
                row.AddMember("data").String(payload.SerializeAsString());
            } else {
                row.AddMember("data").String(item.Data);
            }
            row.EndStruct();
        }
        rows.EndList().Build();

        // Separate statements avoid multiple write effects in RBO; one transaction keeps the batch atomic.
        RunDataQuery(sql, &params, WriteTx(!SavingSampledRows || FullItems.empty()));
    }

    void OnWriteResult() override {
        if (SavingSampledRows) {
            SavingSampledRows = false;
            if (!FullItems.empty()) {
                WriteStatistics();
                return;
            }
        }
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        auto response = std::make_unique<TEvStatistics::TEvSaveStatisticsQueryResponse>(
            status, std::move(issues), PathId);
        Send(Owner, response.release());
    }
};

class TSaveStatisticsRetryingQuery : public TActorBootstrapped<TSaveStatisticsRetryingQuery> {
private:
    const NActors::TActorId ReplyActorId;
    const TString Database;
    const TPathId PathId;
    const std::vector<TStatisticsItem> Items;
    const ui64 AttemptId;

public:
    TSaveStatisticsRetryingQuery(const NActors::TActorId& replyActorId, const TString& database,
        const TPathId& pathId, std::vector<TStatisticsItem>&& items, ui64 attemptId)
        : ReplyActorId(replyActorId)
        , Database(database)
        , PathId(pathId)
        , Items(std::move(items))
        , AttemptId(attemptId)
    {}

    void Bootstrap() {
        Register(TSaveStatisticsQuery::MakeRetry(
            SelfId(),
            TQueryRetryActorBase::IRetryPolicy::GetExponentialBackoffPolicy(
                TQueryRetryActorBase::Retryable, TDuration::MilliSeconds(10),
                TDuration::MilliSeconds(200), TDuration::Seconds(1),
                std::numeric_limits<size_t>::max(), TDuration::Seconds(1)),
            Database, PathId, std::move(Items), AttemptId
        ));
        Become(&TSaveStatisticsRetryingQuery::StateFunc);
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvStatistics::TEvSaveStatisticsQueryResponse, Handle);
    )

    void Handle(TEvStatistics::TEvSaveStatisticsQueryResponse::TPtr& ev) {
        Send(ReplyActorId, ev->Release().Release());
        PassAway();
    }
};

NActors::IActor* CreateSaveStatisticsQuery(const NActors::TActorId& replyActorId, const TString& database,
    const TPathId& pathId, std::vector<TStatisticsItem>&& items, ui64 attemptId)
{
    return new TSaveStatisticsRetryingQuery(replyActorId, database, pathId, std::move(items), attemptId);
}


void DispatchLoadStatisticsQuery(
        const TActorId& replyToActor, ui64 queryId,
        const TString& database, const TPathId& pathId, EStatType statType, const TColumnTags& columnTags,
        bool acceptSampledStatistics) {
    const TString serializedColumnTags = SerializeColumnTags(columnTags);
    YDB_LOG_DEBUG("[DispatchLoadStatisticsQuery]",
        {"queryId", queryId},
        {"pathId", pathId},
        {"statType", static_cast<ui32>(statType)},
        {"columnTags", serializedColumnTags});

    const auto statisticsTablePath = CanonizePath(
        TStringBuilder() << database << '/' << StatisticsTablePath);

    auto readRowsRequest = Ydb::Table::ReadRowsRequest();
    readRowsRequest.set_path(statisticsTablePath);
    readRowsRequest.add_columns("data");
    if (acceptSampledStatistics) {
        readRowsRequest.add_columns("sampled_data");
    }

    NYdb::TValueBuilder keys_builder;
    keys_builder.BeginList()
        .AddListItem()
            .BeginStruct()
                .AddMember("owner_id").Uint64(pathId.OwnerId)
                .AddMember("local_path_id").Uint64(pathId.LocalPathId)
                .AddMember("stat_type").Uint32(static_cast<ui32>(statType))
                .AddMember("column_tags").String(serializedColumnTags)
            .EndStruct()
        .EndList();
    auto keys = keys_builder.Build();
    auto protoKeys = readRowsRequest.mutable_keys();
    *protoKeys->mutable_type() = NYdb::TProtoAccessor::GetProto(keys.GetType());
    *protoKeys->mutable_value() = NYdb::TProtoAccessor::GetProto(keys);

    using TEvReadRowsRequest = NGRpcService::TGrpcRequestNoOperationCall<Ydb::Table::ReadRowsRequest, Ydb::Table::ReadRowsResponse>;

    auto actorSystem = TlsActivationContext->ActorSystem();
    auto rpcFuture = NRpcService::DoLocalRpc<TEvReadRowsRequest>(
        std::move(readRowsRequest), database, Nothing(), TActivationContext::ActorSystem(), true
    );
    rpcFuture.Subscribe([replyTo = replyToActor, queryId, actorSystem, acceptSampledStatistics](const NThreading::TFuture<Ydb::Table::ReadRowsResponse>& future) mutable {
        const auto& response = future.GetValueSync();
        auto query_response = std::make_unique<TEvStatistics::TEvLoadStatisticsQueryResponse>();
        query_response->Status = response.status();
        NYql::IssuesFromMessage(response.issues(), query_response->Issues);

        if (response.status() == Ydb::StatusIds::SUCCESS) {
            NYdb::TResultSetParser parser(response.result_set());
            const auto rowsCount = parser.RowsCount();
            Y_ABORT_UNLESS(rowsCount < 2);

            if (rowsCount == 0) {
                YDB_LOG_WARN("[ReadRowsResponse]",
                    {"queryId", queryId},
                    {"rowsCount", 0});
            }

            if (parser.TryNextRow()) {
                auto& col = parser.ColumnParser("data");
                // may be not optional from versions before fix of bug https://github.com/ydb-platform/ydb/issues/15701
                query_response->Data = col.GetKind() == NYdb::TTypeParser::ETypeKind::Optional
                    ? col.GetOptionalString()
                    : col.GetString();
                if (acceptSampledStatistics) {
                    const auto sampledData = parser.ColumnParser("sampled_data").GetOptionalString();
                    NKikimrStat::TSampledStatistic payload;
                    if (sampledData && payload.ParseFromString(*sampledData) && payload.HasData() && payload.HasSampling()
                            && IsCompleteSamplingMetadata(payload.GetSampling())) {
                        query_response->Data = std::move(*payload.MutableData());
                        query_response->Sampling = std::move(*payload.MutableSampling());
                    }
                }
            }
            query_response->Success = query_response->Data.has_value();
        } else {
            YDB_LOG_ERROR("[ReadRowsResponse]",
                {"queryId", queryId},
                {"status", response.status()},
                {"issues", query_response->Issues.ToOneLineString()});
            query_response->Success = false;
        }

        actorSystem->Send(replyTo, query_response.release(), 0, queryId);
    });
}


class TDeleteStatisticsQuery : public TTraversalWriteQuery, public TQueryRetryActorMixin<TDeleteStatisticsQuery, TEvStatistics::TEvDeleteStatisticsQueryResponse> {
public:
    TDeleteStatisticsQuery(const TString& database, const TPathId& pathId, ui64 attemptId,
        std::optional<std::vector<TStatisticsKey>> keys)
        : TTraversalWriteQuery(database, pathId, attemptId)
        , Keys(std::move(keys))
    {}

private:
    const std::optional<std::vector<TStatisticsKey>> Keys;

    void WriteStatistics() override {
        if (Keys) {
            if (!Keys->empty()) {
                DeleteSelectedKeys();
            } else if (TxId) {
                CommitTransaction();
            } else {
                Finish();
            }
            return;
        }
        // Keep one fence row for the retired path. An older save can reach the
        // database after this delete and would recreate the statistics without it.
        TString sql = TStringBuilder() << R"(
            DECLARE $owner_id AS Uint64;
            DECLARE $local_path_id AS Uint64;
            DECLARE $fence_type AS Uint32;

            DELETE FROM `)" << StatisticsTablePath << R"(`
            WHERE
                owner_id = $owner_id AND
                local_path_id = $local_path_id AND
                (stat_type IS NULL OR stat_type != $fence_type);
        )";

        NYdb::TParamsBuilder params;
        params
            .AddParam("$owner_id")
                .Uint64(PathId.OwnerId)
                .Build()
            .AddParam("$local_path_id")
                .Uint64(PathId.LocalPathId)
                .Build();

        params.AddParam("$fence_type").Uint32(TraversalFenceType).Build();
        RunDataQuery(sql, &params, WriteTx(true));
    }

    void DeleteSelectedKeys() {
        auto params = FenceKey();
        auto& rows = params.AddParam("$keys").BeginList();
        for (const auto& key : *Keys) {
            auto& row = rows.AddListItem().BeginStruct();
            row.AddMember("column_tags").String(key.ColumnTags);
            row.AddMember("stat_type").Uint32(key.StatType);
            row.EndStruct();
        }
        rows.EndList().Build();
        TString sql = TStringBuilder() << R"(
            DECLARE $owner AS Uint64;
            DECLARE $path AS Uint64;
            DECLARE $type AS Uint32;
            DECLARE $keys AS List<Struct<column_tags: String, stat_type: Uint32>>;
            DELETE FROM `)" << StatisticsTablePath << R"(` ON
            SELECT $owner AS owner_id, $path AS local_path_id, stat_type, column_tags
            FROM AS_TABLE($keys) WHERE stat_type != $type;
        )";
        RunDataQuery(sql, &params, WriteTx(true));
    }

    void OnWriteResult() override {
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        auto response = std::make_unique<TEvStatistics::TEvDeleteStatisticsQueryResponse>();
        response->Status = status;
        response->Issues = std::move(issues);
        response->Success = (status == Ydb::StatusIds::SUCCESS);
        Send(Owner, response.release());
    }
};

class TDeleteStatisticsRetryingQuery : public TActorBootstrapped<TDeleteStatisticsRetryingQuery> {
private:
    const NActors::TActorId ReplyActorId;
    const TString Database;
    const TPathId PathId;
    const ui64 AttemptId;
    std::optional<std::vector<TStatisticsKey>> Keys;

public:
    TDeleteStatisticsRetryingQuery(const NActors::TActorId& replyActorId, const TString& database,
        const TPathId& pathId, ui64 attemptId, std::optional<std::vector<TStatisticsKey>> keys)
        : ReplyActorId(replyActorId)
        , Database(database)
        , PathId(pathId)
        , AttemptId(attemptId)
        , Keys(std::move(keys))
    {}

    void Bootstrap() {
        Register(TDeleteStatisticsQuery::MakeRetry(
            SelfId(),
            TQueryRetryActorBase::IRetryPolicy::GetExponentialBackoffPolicy(
                TQueryRetryActorBase::Retryable, TDuration::MilliSeconds(10),
                TDuration::MilliSeconds(200), TDuration::Seconds(1),
                std::numeric_limits<size_t>::max(), TDuration::Seconds(1)),
            Database, PathId, AttemptId, std::move(Keys)
        ));
        Become(&TDeleteStatisticsRetryingQuery::StateFunc);
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvStatistics::TEvDeleteStatisticsQueryResponse, Handle);
    )

    void Handle(TEvStatistics::TEvDeleteStatisticsQueryResponse::TPtr& ev) {
        Send(ReplyActorId, ev->Release().Release());
        PassAway();
    }
};

NActors::IActor* CreateDeleteStatisticsQuery(const NActors::TActorId& replyActorId, const TString& database,
    const TPathId& pathId, ui64 attemptId)
{
    return new TDeleteStatisticsRetryingQuery(replyActorId, database, pathId, attemptId, std::nullopt);
}

NActors::IActor* CreateDeleteStatisticsQuery(const NActors::TActorId& replyActorId, const TString& database,
    const TPathId& pathId, ui64 attemptId, std::vector<TStatisticsKey> keys)
{
    return new TDeleteStatisticsRetryingQuery(replyActorId, database, pathId, attemptId, std::move(keys));
}

} // NKikimr::NStat
