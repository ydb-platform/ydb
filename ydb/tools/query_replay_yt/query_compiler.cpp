#include "query_replay.h"

#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/host/kqp_host.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/session_actor/kqp_worker_common.h>
#include <ydb/public/api/protos/ydb_value.pb.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/json/json_value.h>
#include <library/cpp/json/json_reader.h>
#include <ydb/core/client/minikql_compile/mkql_compile_service.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/stream/file.h>
#include <util/string/strip.h>
#include <util/system/env.h>

#include <ydb/core/client/scheme_cache_lib/yql_db_scheme_resolver.h>

#include <memory>

using namespace NKikimrConfig;
using namespace NThreading;
using namespace NYql;
using namespace NYql::NDq;
using namespace NKikimr;
using namespace NKikimr::NKqp;

// Opt-in UT diagnostic only (YDB_QUERY_REPLAY_DUMP_GUC=1). Off by default:
// real captures can contain ydb_user / session identity.
static void MaybeDumpReplayGuc(const TGUCSettings& gucSettings, const TString& queryId) {
    if (GetEnv("YDB_QUERY_REPLAY_DUMP_GUC") != "1") {
        return;
    }
    // One write so concurrent --query actors cannot interleave prefix/payload.
    const TString line = TStringBuilder()
        << "Replay GUC: query_id=" << queryId << ' '
        << gucSettings.SerializeToString() << '\n';
    Cerr << line;
}

struct TMetadataInfoHolder {
    const THashMap<TString, NYql::TKikimrTableMetadataPtr> TableMetadata;
    THashMap<TString, NYql::TKikimrTableMetadataPtr> Indexes;

    explicit TMetadataInfoHolder(THashMap<TString,  NYql::TKikimrTableMetadataPtr>&& tableMetadata)
        : TableMetadata(std::move(tableMetadata))
    {
        for (const auto& [name, ptr] : TableMetadata) {
            for (auto impl : ptr->ImplTables) {
                // Local indexes have no implementation. Global indexes can have several.
                for (; impl; impl = impl->Next) {
                    // New RBO uses this marker to find the base table for lookup costing.
                    impl->IsIndexImplTable = true;
                    Indexes.emplace(impl->Name, impl);
                }
            }
        }
    }

    const NYql::TKikimrTableMetadataPtr* FindPtr(const TString& key) const {
        if (const auto* index = Indexes.FindPtr(key)) {
            return index;
        }
        return TableMetadata.FindPtr(key);
    }
};


static THashMap<TString, NYql::TKikimrTableMetadataPtr> ExtractStaticMetadata(const NKikimrKqp::TQueryReplay& replay) {
    THashMap<TString, NYql::TKikimrTableMetadataPtr> meta;
    for (const auto& table : replay.GetTableMetadata()) {
        meta.emplace(table.GetName(), MakeIntrusive<NYql::TKikimrTableMetadata>(&table));
    }
    return meta;
}

class TStaticTableMetadataLoader: public NYql::IKikimrGateway::IKqpTableMetadataLoader, public NYql::IDbSchemeResolver {
    TActorSystem* ActorSystem;
    std::shared_ptr<TMetadataInfoHolder> TableMetadata;
    bool IsMissingTableMetadata = false;

public:
    TStaticTableMetadataLoader(TActorSystem* actorSystem, std::shared_ptr<TMetadataInfoHolder>& tableMetadata)
        : ActorSystem(actorSystem)
        , TableMetadata(tableMetadata)
    {}

    NThreading::TFuture<NYql::IKikimrGateway::TTableMetadataResult> LoadTableMetadata(
        const TString& cluster, const TString& table, const NYql::IKikimrGateway::TLoadTableMetadataSettings& settings, const TString& database,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken) override {
        Y_UNUSED(cluster);
        Y_UNUSED(settings);
        Y_UNUSED(database);
        Y_UNUSED(userToken);
        const auto* ptr = TableMetadata->FindPtr(table);
        if (!ptr) {
            IsMissingTableMetadata = true;
        }
        Y_ENSURE(ptr, "Missing replay metadata for " << table);

        NYql::IKikimrGateway::TTableMetadataResult result;
        result.SetSuccess();
        result.Metadata = *ptr;
        return MakeFuture<NYql::IKikimrGateway::TTableMetadataResult>(result);
    }

    TTableResult MakeTable(const TTable& table, const NYql::TKikimrTableMetadataPtr meta) const {
        TTableResult reply{TTableResult::Ok};
        reply.Status = TTableResult::Ok;
        reply.Table.TableName = table.TableName;
        reply.CacheGeneration = meta->SchemaVersion;
        reply.TableId = new TTableId(meta->PathId.OwnerId(), meta->PathId.TableId(), meta->SchemaVersion);
        reply.KeyColumnCount = meta->KeyColumnNames.size();
        TVector<TString> ColumnNames;
        ColumnNames.reserve(meta->Columns.size());
        THashMap<TString, i32> KeyPosition;
        i32 idx = 0;
        for (auto& key : meta->KeyColumnNames) {
            KeyPosition[key] = idx;
            ++idx;
        }

        for (auto& [name, column] : meta->Columns) {
            ColumnNames.push_back(name);
            reply.Columns[name] = TTableResult::TColumn{column.Id, KeyPosition[name], column.TypeInfo, 0, EColumnTypeConstraint::Nullable};
        }

        return reply;
    }

    TTableResults Resolve(const TVector<TTable>& tables) const {
        TTableResults results;
        for (auto& table : tables) {
            const NYql::TKikimrTableMetadataPtr* metaIt = TableMetadata->FindPtr(table.TableName);
            if (metaIt != nullptr) {
                results.push_back(MakeTable(table, *metaIt));
                continue;
            }

            results.push_back({TTableResult::LookupError, TStringBuilder() << "Unknow table " << table.TableName});
        }

        return results;
    }

    bool HasMissingTableMetadata() const {
        return IsMissingTableMetadata;
    }

    virtual NThreading::TFuture<TTableResults> ResolveTables(const TVector<TTable>& tables) override {
        return NThreading::MakeFuture(Resolve(tables));
    }

    virtual void ResolveTables(const TVector<TTable>& tables, NActors::TActorId responseTo) override {
        auto results = Resolve(tables);
        ActorSystem->Send(responseTo, new NYql::IDbSchemeResolver::TEvents::TEvResolveTablesResult(std::move(results)));
    }

    TVector<NKikimrKqp::TKqpTableMetadataProto> GetCollectedSchemeData() override {
        return {};
    }
};

class TReplayCompileActor: public TActorBootstrapped<TReplayCompileActor> {
public:
    TReplayCompileActor(TIntrusivePtr<TModuleResolverState> moduleResolverState, const NMiniKQL::IFunctionRegistry* functionRegistry,
        NYql::IHTTPGateway::TPtr httpGateway, bool antlr4ParserIsAmbiguityError)
        : ModuleResolverState(moduleResolverState)
        , KqpSettings()
        , FunctionRegistry(functionRegistry)
        , HttpGateway(std::move(httpGateway))
        , Antlr4ParserIsAmbiguityError(antlr4ParserIsAmbiguityError)
    {}

    void Bootstrap() {
        Become(&TThis::StateInit);
    }

    void PassAway() override {
        TActor::PassAway();
    }

private:
    STATEFN(StateInit) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TQueryReplayEvents::TEvCompileRequest, Handle);
                default:
                    Reply(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected event in StateInit");
            }
        } catch (const yexception& e) {
            ReplyInternalError(e.what());
        }
    }
    STATEFN(StateCompile) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqp::TEvContinueProcess, Handle);
                cFunc(TEvents::TEvWakeup::EventType, HandleTimeout);
                default:
                    Reply(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected event in CompileState");
            }
        } catch (const yexception& e) {
            ReplyInternalError(e.what());
        }
    }

private:

    TKqpQueryRef MakeQueryRef() {
        return TKqpQueryRef(Query->Text(), Query->QueryParameterTypes());
    }

    void StartCompilation(bool useLegacyOptimizer = false) {
        Config = MakeIntrusive<TKikimrConfiguration>();
        Config->Init(KqpSettings.DefaultSettings.GetDefaultSettings(), ReplayDetails->GetQueryCluster(), KqpSettings.Settings, false);
        if (!Query->Database().empty()) {
            Config->_KqpTablePathPrefix = ReplayDetails->GetQueryDatabase();
        }
        Config->ReplayInput = ReplayDetails;
        if (GetEnv("QR_VERIFY")) {
            Config->ReplayOutput = std::make_shared<NKikimrKqp::TQueryReplay>();
            if (ReplayDetails->GetColumnStatisticsOmitted()) {
                Config->ReplayOutput->SetColumnStatisticsOmitted(true);
            }
        }
        if (ReplayDetails->HasFeatureFlags()) {
            Config->FeatureFlags = ReplayDetails->GetFeatureFlags();
            if (Query->Settings().QueryType == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY
                || Query->Settings().QueryType == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY) {
                Config->_KqpYqlConstraintsTransformerEnabled = Config->FeatureFlags.GetEnableKqpConstraintsTransformer();
            }
        }
        if (ReplayDetails->HasTableServiceConfig()) {
            Config->ApplyServiceConfig(ReplayDetails->GetTableServiceConfig());
        }
        if (ReplayDetails->HasKqpEnableSpilling()) {
            Config->_KqpEnableSpilling = ReplayDetails->GetKqpEnableSpilling();
        }
        NJson::TJsonValue overrides;
        for (const auto& [path, inputs] : ReplayDetails->GetNewRboTableInputs()) {
            if (const auto* table = TableMetadata->FindPtr(path)) {
                const auto& columns = inputs.GetPartitionedByColumns();
                (*table)->PartitionedByColumns.assign(columns.begin(), columns.end());
            }
            if (inputs.HasOverrideRows()) {
                overrides[path]["n_rows"] = inputs.GetOverrideRows();
            }
            if (inputs.HasOverrideBytes()) {
                overrides[path]["byte_size"] = inputs.GetOverrideBytes();
            }
        }
        if (overrides.IsMap()) {
            Config->OptOverrideStatistics = NJson::WriteJson(overrides);
        }
        if (Antlr4ParserIsAmbiguityError) {
            Config->SetAntlr4ParserIsAmbiguityError(true);
        }
        if (useLegacyOptimizer) {
            Config->SetEnableNewRBO(false);
        }
        Config->FreezeDefaults();

        MetadataLoader = make_shared<TStaticTableMetadataLoader>(TlsActivationContext->ActorSystem(), TableMetadata);

        auto c = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto counters = MakeIntrusive<TKqpRequestCounters>();
        counters->Counters = new TKqpCounters(c);
        counters->TxProxyMon = new NTxProxy::TTxProxyMon(c);

        Gateway = CreateKikimrIcGateway(TString(Query->Cluster()), Query->Settings().QueryType, TString(Query->Database()),
            TString(Query->DatabaseId()), MetadataLoader, TActivationContext::ActorSystem(), SelfId().NodeId(), counters);
        auto federatedQuerySetup = std::make_optional<TKqpFederatedQuerySetup>(TKqpFederatedQuerySetup{
            .HttpGateway = HttpGateway,
        });
        auto gucSettings = std::make_shared<TGUCSettings>(ReplayDetails->GetSerializedGUCSettings());
        KqpHost = CreateKqpHost(Gateway, TString(Query->Cluster()), TString(Query->Database()), Config, ModuleResolverState->ModuleResolver,
            federatedQuerySetup, nullptr, gucSettings, NKikimrConfig::TQueryServiceConfig(), Nothing(), FunctionRegistry, false);
        MaybeDumpReplayGuc(*gucSettings, ReplayDetails->GetQueryId());

        IKqpHost::TPrepareSettings prepareSettings;
        prepareSettings.DocumentApiRestricted = false;
        if (ReplayDetails->HasTableServiceConfig() && Config->GetEnableNewRBO()) {
            prepareSettings.YqlSelect = NSQLTranslation::EYqlSelect::Force;
        }

        switch (Query->Settings().QueryType) {
            case NKikimrKqp::QUERY_TYPE_SQL_DML:
                AsyncCompileResult = KqpHost->PrepareDataQuery(MakeQueryRef(), prepareSettings);
                break;

            case NKikimrKqp::QUERY_TYPE_AST_DML:
                AsyncCompileResult = KqpHost->PrepareDataQueryAst(MakeQueryRef(), prepareSettings);
                break;

            case NKikimrKqp::QUERY_TYPE_SQL_SCAN:
            case NKikimrKqp::QUERY_TYPE_AST_SCAN:
                AsyncCompileResult = KqpHost->PrepareScanQuery(MakeQueryRef(), Query->IsSql(), prepareSettings);
                break;
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT:
                AsyncCompileResult = KqpHost->PrepareGenericScript(MakeQueryRef(), prepareSettings);
                break;
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY: {
                prepareSettings.ConcurrentResults = false;
                AsyncCompileResult = KqpHost->PrepareGenericQuery(MakeQueryRef(), prepareSettings, nullptr);
                break;
            }
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY: {
                AsyncCompileResult = KqpHost->PrepareGenericQuery(MakeQueryRef(), prepareSettings, nullptr);
                break;
            }

            default:
                YQL_ENSURE(false, "Unexpected query type: " << Query->Settings().QueryType);
        }

        Continue();
    }
    void Continue() {
        TActorSystem* actorSystem = TActivationContext::ActorSystem();
        TActorId selfId = SelfId();
        auto callback = [actorSystem, selfId](const TFuture<bool>& future) {
            bool finished = future.GetValue();
            auto processEv = MakeHolder<TEvKqp::TEvContinueProcess>(0, finished);
            actorSystem->Send(selfId, processEv.Release());
        };

        AsyncCompileResult->Continue().Apply(callback);
    }

    NJson::TJsonValue ExtractQueryPlan(const TString& plan) {
        static NJson::TJsonReaderConfig readConfig;
        TStringInput in(plan);
        NJson::TJsonValue reply;
        NJson::ReadJsonTree(&in, &readConfig, &reply, false);
        return reply;
    }

    std::map<std::string, TTableStats> ExtractTableStats(const NJson::TJsonValue& rhs) {
        std::map<std::string, TTableStats> result;

        if (rhs.Has("tables")) {
            for(const auto& table : rhs["tables"].GetArraySafe()) {
                TString name = table["name"].GetStringSafe();
                std::vector<TTableReadAccessInfo> reads;
                std::vector<TTableWriteInfo> writes;

                if (table.Has("reads")) {
                    for(const auto& read: table["reads"].GetArraySafe()) {
                        std::vector <std::string> columns;
                        if (read.Has("columns")) {
                            const auto tableMetadata = TableMetadata->FindPtr(name);
                            Y_ENSURE(tableMetadata);
                            const auto &keyColumnNames = tableMetadata->Get()->KeyColumnNames;
                            std::unordered_set <std::string_view> keyColumns(keyColumnNames.begin(),
                                                                             keyColumnNames.end());
                            for (const auto &column : read["columns"].GetArraySafe()) {
                                if (!keyColumns.contains(column.GetStringSafe())) {
                                    columns.push_back(column.GetStringSafe());
                                }
                            }
                            std::sort(columns.begin(), columns.end());
                        }

                        const auto &type = read["type"].GetStringSafe();
                        i32 limit = -1;
                        if (read.Has("limit") && read["limit"].IsInteger()) {
                            limit = read["limit"].GetIntegerSafe();
                        }

                        bool probablyLookupScan = false;
                        if (read.Has("lookup_by") && read.Has("scan_by")) {
                            probablyLookupScan = true;
                        }

                        if (type == "Lookup") {
                            if (probablyLookupScan) {
                                reads.push_back(TTableReadAccessInfo{"Scan", limit, columns});
                            } else {
                                reads.push_back(TTableReadAccessInfo{"Lookup", limit, columns});
                            }
                        } else if (type == "MultiLookup") {
                            reads.push_back(TTableReadAccessInfo{"Lookup", limit, columns});
                        } else {
                            reads.push_back(TTableReadAccessInfo({type, limit, columns}));
                        }
                    }

                    std::sort(reads.begin(), reads.end());
                }

                if (table.Has("writes")) {
                    for (const auto& write : table["writes"].GetArraySafe()) {
                        std::vector<std::string> columns;
                        std::vector<std::string> planColumns;
                        if (write.Has("columns")) {
                            const auto tableMetadata = TableMetadata->FindPtr(name);
                            Y_ENSURE(tableMetadata);
                            const auto& keyColumnNames = tableMetadata->Get()->KeyColumnNames;
                            std::unordered_set<std::string_view> keyColumns(keyColumnNames.begin(), keyColumnNames.end());
                            for (const auto& column : write["columns"].GetArraySafe()) {
                                planColumns.push_back(column.GetStringSafe());
                                if (!keyColumns.contains(column.GetStringSafe())) {
                                    columns.push_back(column.GetStringSafe());
                                }
                            }
                            std::sort(columns.begin(), columns.end());
                        }

                        const auto& type = write["type"].GetStringSafe();
                        writes.push_back(TTableWriteInfo{type, std::move(columns), std::move(planColumns)});
                    }

                    std::sort(writes.begin(), writes.end());
                }

                result.emplace(name, TTableStats{name, std::move(reads), std::move(writes)});
            }
        }

        return result;
    }

    void WriteRepro() {
        TFileOutput out(ReplayDetails->GetQueryId() + "-repro.pb");
        out.Write(ReplayDetails->SerializeAsString());
    }

    void WriteJsonData(const TString& fname, const NJson::TJsonValue& data) {
        TFileOutput out(ReplayDetails->GetQueryId() + fname);
        NJson::WriteJson(&out, &data, true);
    }

    void WriteQueryMismatchInfo(const NJson::TJsonValue& lhs, const NJson::TJsonValue& rhs) {
        Cerr << "Found plan mismatch, query " << ReplayDetails->GetQueryId() << Endl;
        WriteRepro();
        WriteJsonData("-plan-lhs.txt", lhs);
        WriteJsonData("-plan-rhs.txt", rhs);
    }

    static TString DescribeWriteColumns(const TTableStats& recorded, const TTableStats& replayed, size_t i) {
        return TStringBuilder() << "table " << recorded.Name
            << ", recorded [" << JoinSeq(", ", recorded.Writes[i].PlanColumns)
            << "], replay [" << JoinSeq(", ", replayed.Writes[i].PlanColumns) << "]";
    }

    // Some serializers describe the output of ReturningSink in tables[].writes.
    // Accept that projection only if the physical insert still writes the recorded columns.
    static bool IsInsertReturningProjection(const TTableStats& recorded, const TTableStats& replayed,
                                            const NKikimrKqp::TPreparedQuery* query) {
        if (!query || recorded.Reads != replayed.Reads || recorded.Writes.size() != 1 || replayed.Writes.size() != 1
            || recorded.Writes.front().WriteType != "MultiInsert" || replayed.Writes.front().WriteType != "MultiInsert") {
            return false;
        }
        const NKikimrKqp::TKqpTableSinkSettings* insert = nullptr;
        for (const auto& tx : query->GetPhysicalQuery().GetTransactions()) {
            for (const auto& stage : tx.GetStages()) {
                for (const auto& transform : stage.GetOutputTransforms()) {
                    const auto& sink = transform.GetInternalSink().GetTableSinkSettings();
                    if (sink.GetType() == NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT
                        && sink.GetTable().GetPath() == recorded.Name && sink.ReturningColumnsSize()) {
                        if (insert) {
                            return false;
                        }
                        insert = &sink;
                    }
                }
            }
        }
        if (!insert) {
            return false;
        }

        THashSet<TString> keys;
        for (const auto& key : insert->GetKeyColumns()) {
            keys.insert(key.GetName());
        }
        std::vector<std::string> written;
        for (const auto& column : insert->GetColumns()) {
            if (!keys.contains(column.GetName())) {
                written.push_back(column.GetName());
            }
        }
        std::sort(written.begin(), written.end());
        std::vector<std::string> returned;
        for (const auto& column : insert->GetReturningColumns()) {
            returned.push_back(column.GetName());
        }
        const auto& projection = replayed.Writes.front().PlanColumns;
        return recorded.Writes.front().WriteColumns == written
            && std::is_permutation(returned.begin(), returned.end(), projection.begin(), projection.end());
    }

    std::pair<TQueryReplayEvents::TCheckQueryPlanStatus, TString> OnTableOperationsMismatch(const TTableStats& oldEngineStats, const TTableStats& newEngineStats) {
        Y_ENSURE(oldEngineStats.Name == newEngineStats.Name);
        if (oldEngineStats.Reads.size() > newEngineStats.Reads.size()) {
            return {TQueryReplayEvents::ExtraReadingOldEngine, TStringBuilder()
                << "Extra reading in old engine plan for table " << oldEngineStats.Name};
        }

        if (oldEngineStats.Reads.size() < newEngineStats.Reads.size()) {
            return {TQueryReplayEvents::ExtraReadingNewEngine, TStringBuilder()
                << "Extra reading in new engine plan for table " << newEngineStats.Name};
        }

        for (size_t i = 0; i < oldEngineStats.Reads.size(); ++i) {
            if (oldEngineStats.Reads[i].ReadType != newEngineStats.Reads[i].ReadType) {
                return {TQueryReplayEvents::ReadTypesMismatch, TStringBuilder() << "Read types mismatch, old engine: "
                    << ToString(oldEngineStats.Reads[i].ReadType) << ", new engine: " << ToString(newEngineStats.Reads[i].ReadType)};
            }

            if (oldEngineStats.Reads[i].PushedLimit != newEngineStats.Reads[i].PushedLimit) {
                return {TQueryReplayEvents::ReadLimitsMismatch, TStringBuilder() << "Read limits mismatch, old engine: "
                    << oldEngineStats.Reads[i].PushedLimit << ", new engine: " << newEngineStats.Reads[i].PushedLimit};
            }

            if (oldEngineStats.Reads[i].ReadColumns != newEngineStats.Reads[i].ReadColumns) {
                return {TQueryReplayEvents::ReadColumnsMismatch, TStringBuilder() << "Read columns mismatch"};
            }
        }

        if (oldEngineStats.Writes.size() > newEngineStats.Writes.size()) {
            return {TQueryReplayEvents::ExtraWriting, TStringBuilder()
                << "Extra write operation in old engine plan for table " << oldEngineStats.Name};
        }

        if (oldEngineStats.Writes.size() < newEngineStats.Writes.size()) {
            return {TQueryReplayEvents::ExtraWriting, TStringBuilder()
                << "Extra write operation in new engine plan for table " << newEngineStats.Name};
        }

        for (size_t i = 0; i < oldEngineStats.Writes.size(); ++i) {
            if (oldEngineStats.Writes[i].WriteColumns != newEngineStats.Writes[i].WriteColumns) {
                return {TQueryReplayEvents::WriteColumnsMismatch, TStringBuilder() << "Write columns mismatch for "
                    << DescribeWriteColumns(oldEngineStats, newEngineStats, i)};
            }
        }

        return {TQueryReplayEvents::UncategorizedPlanMismatch, ""};
    }

    std::pair<TQueryReplayEvents::TCheckQueryPlanStatus, TString> CheckQueryPlan(std::unique_ptr<TQueryReplayEvents::TEvCompileResponse>& ev,
        const NJson::TJsonValue& newEnginePlan, const NKikimrKqp::TPreparedQuery* query)
    {
        NJson::TJsonValue oldEnginePlan = ExtractQueryPlan(ReplayDetails->GetQueryPlan());
        const auto oldEngineStats = ExtractTableStats(oldEnginePlan);
        ev->EngineTableStats = ExtractTableStats(newEnginePlan);

        for (const auto& [table, stats] : oldEngineStats) {
            auto it = ev->EngineTableStats.find(table);
            if (it == ev->EngineTableStats.end()) {
                WriteQueryMismatchInfo(oldEnginePlan, newEnginePlan);
                return {TQueryReplayEvents::TableMissing,
                    TStringBuilder() << "Table " << table << " not found in new engine plan"};
            }

            if (stats != it->second) {
                if (IsInsertReturningProjection(stats, it->second, query)) {
                    Cerr << "INSERT RETURNING projection for " << DescribeWriteColumns(stats, it->second, 0) << Endl;
                    continue;
                }
                WriteQueryMismatchInfo(oldEnginePlan, newEnginePlan);
                return OnTableOperationsMismatch(stats, it->second);
            }
        }

        return {TQueryReplayEvents::Success, ""};
    }

    void Reply(const Ydb::StatusIds::StatusCode& status, const TString& message) {
        NYql::TIssue issue(NYql::TPosition(), message);
        Reply(status, {issue});
    }

    // Aborts of the replay tool itself (YQL_ENSURE / yexception caught in a STATEFN)
    // must not be classified as product compile errors. Product failures arrive as a
    // result status via TEvContinueProcess, never as an exception.
    void ReplyInternalError(const TString& message) {
        auto ev = std::make_unique<TQueryReplayEvents::TEvCompileResponse>(false);
        ev->Status = TQueryReplayEvents::QrInternalError;
        ev->Message = message;
        Cerr << "Query replay internal error: " << ev->Message << Endl;
        WriteRepro();
        Send(Owner, ev.release());
        PassAway();
    }

    void Reply(const Ydb::StatusIds::StatusCode& status, const TIssues& issues, const std::optional<TString>& queryPlan = std::nullopt,
               const NKikimrKqp::TPreparedQuery* query = nullptr) {
        std::unique_ptr<TQueryReplayEvents::TEvCompileResponse> ev = std::make_unique<TQueryReplayEvents::TEvCompileResponse>(true);
        Y_UNUSED(queryPlan);
        if (status != Ydb::StatusIds::SUCCESS) {
            ev->Success = false;
            if (!MetadataLoader) {
                // Metadata loader is created at the very end of request handling; a failure
                // before that point is an internal problem of the tool, not of the product.
                ev->Status = TQueryReplayEvents::QrInternalError;
            } else if (MetadataLoader->HasMissingTableMetadata()) {
                ev->Status = TQueryReplayEvents::MissingTableMetadata;
            } else if (status == Ydb::StatusIds::TIMEOUT) {
                ev->Status = TQueryReplayEvents::CompileTimeout;
            } else {
                ev->Status = TQueryReplayEvents::CompileError;
            }
            ev->Message = issues.ToString();
            // StatisticsInternal is part of the server. An incomplete replay build
            // must not report its absence as a query compilation regression.
            if (ev->Status == TQueryReplayEvents::CompileError
                && !FunctionRegistry->IsLoadedUdfModule("StatisticsInternal")
                && ev->Message.Contains("Module StatisticsInternal is not registered")) {
                ev->Status = TQueryReplayEvents::QrInternalError;
            }
            Cerr << "Failed to compile query: " << ev->Message << Endl;
            WriteRepro();
        } else {
            Y_ENSURE(queryPlan);
            ev->Plan = *queryPlan;
            if (Config->ReplayOutput) {
                Config->ReplayOutput->SetQueryPlan(*queryPlan);
                *Config->ReplayOutput->MutableFeatureFlags() = Config->FeatureFlags;
                Config->ReplayOutput->MutableTableServiceConfig()->CopyFrom(*Config);
                Config->ReplayOutput->SetKqpEnableSpilling(Config->SpillingEnabled());
                TFileOutput out(GetEnv("QR_VERIFY"));
                out.Write(Config->ReplayOutput->SerializeAsString());
                out.Finish();
            }
            std::tie(ev->Status, ev->Message) = CheckQueryPlan(ev, ExtractQueryPlan(*queryPlan), query);
        }

        Send(Owner, ev.release());
        PassAway();
    }

    void Handle(TQueryReplayEvents::TEvCompileRequest::TPtr& ev) {
        Owner = ev->Sender;

        ReplayDetails = std::move(ev->Get()->ReplayDetails);

        TableMetadata = std::make_shared<TMetadataInfoHolder>(ExtractStaticMetadata(*ReplayDetails));
        std::shared_ptr<TKqpQueryId::TParameterTypes> types;
        if (!ReplayDetails->GetQueryParameterTypes().empty()) {
            types = std::make_shared<TKqpQueryId::TParameterTypes>();
            for (const auto& [name, type] : ReplayDetails->GetQueryParameterTypes()) {
                types->emplace(name, type);
            }
        }

        const auto& database = ReplayDetails->GetQueryDatabase();
        Query = std::make_unique<TKqpQueryId>(
            ReplayDetails->GetQueryCluster(), database, database, ReplayDetails->GetQueryText(),
            TKqpQuerySettings(ReplayDetails->GetQueryType()), std::move(types),
            TGUCSettings(ReplayDetails->GetSerializedGUCSettings()));

        StartCompilation();
        Schedule(TDuration::Seconds(60), new TEvents::TEvWakeup());
        Become(&TThis::StateCompile);
    }

    void Handle(TEvKqp::TEvContinueProcess::TPtr& ev) {
        Y_ENSURE(!ev->Get()->QueryId);

        if (!ev->Get()->Finished) {
            Continue();
            return;
        }

        auto kqpResult = AsyncCompileResult->GetResult();
        auto status = GetYdbStatus(kqpResult);

        const bool fallbackEnabled = Config->GetEnableFallbackToYqlOptimizer()
            || Config->GetEnableFallbackOnDML()
            || Config->GetEnableFallbackOnMultipleStatements()
            || Config->GetEnableFallbackOnRowTables()
            || Config->OptFallbackToLegacyOptimizer.Get().GetOrElse(false);
        if (status != Ydb::StatusIds::SUCCESS && !kqpResult.NeedToSplit && Config->GetEnableNewRBO() && fallbackEnabled) {
            // Release the result before replacing its host and expression context.
            AsyncCompileResult.Reset();
            StartCompilation(/* useLegacyOptimizer */ true);
            return;
        }

        std::optional<TString> queryPlan;

        if (status == Ydb::StatusIds::SUCCESS) {
            queryPlan = std::move(kqpResult.QueryPlan);
        }

        Reply(status, kqpResult.Issues(), queryPlan, kqpResult.PreparingQuery.get());
    }

    void HandleTimeout() {
        return Reply(Ydb::StatusIds::TIMEOUT, "Query compilation timed out.");
    }

private:
    TActorId Owner;
    TIntrusivePtr<TModuleResolverState> ModuleResolverState;
    std::unique_ptr<TKqpQueryId> Query;
    TKqpSettings KqpSettings;
    TKikimrConfiguration::TPtr Config;
    TIntrusivePtr<IKqpGateway> Gateway;
    TIntrusivePtr<IKqpHost> KqpHost;
    TIntrusivePtr<IKqpHost::IAsyncQueryResult> AsyncCompileResult;
    const NMiniKQL::IFunctionRegistry* FunctionRegistry;
    std::shared_ptr<TMetadataInfoHolder> TableMetadata;
    TActorId MiniKQLCompileService;
    TReplayPtr ReplayDetails;
    std::shared_ptr<TStaticTableMetadataLoader> MetadataLoader;
    NYql::IHTTPGateway::TPtr HttpGateway;
    const bool Antlr4ParserIsAmbiguityError;
};

IActor* CreateQueryCompiler(TIntrusivePtr<TModuleResolverState> moduleResolverState,
    const NMiniKQL::IFunctionRegistry* functionRegistry, NYql::IHTTPGateway::TPtr httpGateway, bool antlr4ParserIsAmbiguityError)
{
    return new TReplayCompileActor(moduleResolverState, functionRegistry, httpGateway, antlr4ParserIsAmbiguityError);
}
