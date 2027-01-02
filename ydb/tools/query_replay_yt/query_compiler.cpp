#include "query_replay.h"

#include <ydb/tools/query_replay/index_schema_race.h>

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
#include <library/cpp/protobuf/json/json2proto.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/json/json_value.h>
#include <library/cpp/json/json_reader.h>
#include <ydb/core/client/minikql_compile/mkql_compile_service.h>
#include <util/string/builder.h>
#include <util/string/escape.h>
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
static void MaybeDumpReplayGuc(const TGUCSettings& gucSettings, const NJson::TJsonValue& replayDetails) {
    if (GetEnv("YDB_QUERY_REPLAY_DUMP_GUC") != "1") {
        return;
    }
    // One write so concurrent --query actors cannot interleave prefix/payload.
    const TString line = TStringBuilder()
        << "Replay GUC: query_id=" << replayDetails["query_id"].GetStringSafe() << ' '
        << gucSettings.SerializeToString() << '\n';
    Cerr << line;
}

struct TMetadataInfoHolder {
    const THashMap<TString, NYql::TKikimrTableMetadataPtr> TableMetadata;
    THashMap<TString, NYql::TKikimrTableMetadataPtr> Indexes;

    explicit TMetadataInfoHolder(THashMap<TString,  NYql::TKikimrTableMetadataPtr>&& tableMetadata)
        : TableMetadata(tableMetadata)
    {
        for (auto& [name, ptr] : TableMetadata) {
            for (auto implTable : ptr->ImplTables) {
                // Local indexes (e.g. column-store bloom / bloom-ngram / min-max) have no impl
                // tables, so their ImplTables slot is null (see TKikimrTableMetadata ctor).
                if (!implTable) {
                    continue;
                }
                do {
                    auto nextImplTable = implTable->Next;
                    Indexes.emplace(implTable->Name, std::move(implTable));
                    implTable = std::move(nextImplTable);
                } while (implTable);
            }
        }
    }

    THashMap<TString, NYql::TKikimrTableMetadataPtr>::const_iterator find(const TString& key) {
        return TableMetadata.find(key);
    }

    const NYql::TKikimrTableMetadataPtr* FindPtr(const TString& key) const {
        const auto* result = TableMetadata.FindPtr(key);
        if (result != nullptr) {
            return result;
        }

        return Indexes.FindPtr(key);
    }

    THashMap<TString, NYql::TKikimrTableMetadataPtr>::const_iterator begin() const {
        return TableMetadata.begin();
    }

    THashMap<TString, NYql::TKikimrTableMetadataPtr>::const_iterator end() const {
        return TableMetadata.end();
    }
};


THashMap<TString, NYql::TKikimrTableMetadataPtr> ExtractStaticMetadata(const NJson::TJsonValue& data) {
    EMetaSerializationType metaType = EMetaSerializationType::EncodedProto;
    if (data.Has("table_meta_serialization_type")) {
        metaType = static_cast<EMetaSerializationType>(data["table_meta_serialization_type"].GetUIntegerSafe());
    }
    THashMap<TString, NYql::TKikimrTableMetadataPtr> meta;

    if (metaType == EMetaSerializationType::EncodedProto) {
        static NJson::TJsonReaderConfig readerConfig;
        NJson::TJsonValue tablemetajson;
        TStringInput in(data["table_metadata"].GetStringSafe());
        NJson::ReadJsonTree(&in, &readerConfig, &tablemetajson, false);
        Y_ENSURE(tablemetajson.IsArray());
        for (auto& node : tablemetajson.GetArray()) {
            NKikimrKqp::TKqpTableMetadataProto proto;

            TString decoded = Base64Decode(node.GetStringRobust());
            Y_ENSURE(proto.ParseFromString(decoded));

            NYql::TKikimrTableMetadataPtr ptr = MakeIntrusive<NYql::TKikimrTableMetadata>(&proto);
            meta.emplace(proto.GetName(), ptr);
        }
    } else {
        Y_ENSURE(data["table_metadata"].IsArray());
        for (auto& node : data["table_metadata"].GetArray()) {
            NKikimrKqp::TKqpTableMetadataProto proto;
            NProtobufJson::Json2Proto(node.GetStringRobust(), proto);
            NYql::TKikimrTableMetadataPtr ptr = MakeIntrusive<NYql::TKikimrTableMetadata>(&proto);
            meta.emplace(proto.GetName(), ptr);
        }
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
        auto ptr = TableMetadata->find(table);
        if (ptr == TableMetadata->end()) {
            IsMissingTableMetadata = true;
        }

        Y_ENSURE(ptr != TableMetadata->end());

        NYql::IKikimrGateway::TTableMetadataResult result;
        result.SetSuccess();
        result.Metadata = ptr->second;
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
        Config->SetAntlr4ParserIsAmbiguityError(Antlr4ParserIsAmbiguityError);
        Config->Init(KqpSettings.DefaultSettings.GetDefaultSettings(), ReplayDetails["query_cluster"].GetStringSafe(), KqpSettings.Settings, false);
        if (!Query->Database().empty()) {
            Config->_KqpTablePathPrefix = ReplayDetails["query_database"].GetStringSafe();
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
        auto gucSettings = std::make_shared<TGUCSettings>();
        gucSettings->ImportFromJson(ReplayDetails);
        KqpHost = CreateKqpHost(Gateway, TString(Query->Cluster()), TString(Query->Database()), Config, ModuleResolverState->ModuleResolver,
            federatedQuerySetup, nullptr, gucSettings, NKikimrConfig::TQueryServiceConfig(), Nothing(), FunctionRegistry, false);
        MaybeDumpReplayGuc(*gucSettings, ReplayDetails);

        IKqpHost::TPrepareSettings prepareSettings;
        prepareSettings.DocumentApiRestricted = false;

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
                        if (write.Has("columns")) {
                            const auto tableMetadata = TableMetadata->FindPtr(name);
                            Y_ENSURE(tableMetadata);
                            const auto& keyColumnNames = tableMetadata->Get()->KeyColumnNames;
                            std::unordered_set<std::string_view> keyColumns(keyColumnNames.begin(), keyColumnNames.end());
                            for (const auto& column : write["columns"].GetArraySafe()) {
                                if (!keyColumns.contains(column.GetStringSafe())) {
                                    columns.push_back(column.GetStringSafe());
                                }
                            }
                            std::sort(columns.begin(), columns.end());
                        }

                        const auto& type = write["type"].GetStringSafe();
                        writes.push_back(TTableWriteInfo{type, columns});
                    }

                    std::sort(writes.begin(), writes.end());
                }

                result.emplace(name, TTableStats{name, std::move(reads), std::move(writes)});
            }
        }

        return result;
    }

    void WriteJsonData(const TString& fname, const NJson::TJsonValue& data) {
        TFileOutput out(ReplayDetails["query_id"].GetStringSafe() + fname);
        NJson::WriteJson(&out, &data, true);
    }

    void WriteQueryMismatchInfo(const NJson::TJsonValue& lhs, const NJson::TJsonValue& rhs) {
        Cerr << "Found plan mismatch, query " << ReplayDetails["query_id"].GetStringSafe() << Endl;
        WriteJsonData("-repro.txt", ReplayDetails);
        WriteJsonData("-plan-lhs.txt", lhs);
        WriteJsonData("-plan-rhs.txt", rhs);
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
                return {TQueryReplayEvents::WriteColumnsMismatch, TStringBuilder() << "Write columns mismatch"};
            }
        }

        return {TQueryReplayEvents::UncategorizedPlanMismatch, ""};
    }

    std::pair<TQueryReplayEvents::TCheckQueryPlanStatus, TString> CheckQueryPlan(std::unique_ptr<TQueryReplayEvents::TEvCompileResponse>& ev,
        const NJson::TJsonValue& newEnginePlan)
    {
        NJson::TJsonValue oldEnginePlan = ExtractQueryPlan(ReplayDetails["query_plan"].GetStringSafe());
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
        WriteJsonData("-repro.txt", ReplayDetails);
        Send(Owner, ev.release());
        PassAway();
    }

    void Reply(const Ydb::StatusIds::StatusCode& status, const TIssues& issues, const std::optional<TString>& queryPlan = std::nullopt) {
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
            } else if (NQueryReplay::IsIndexSchemaRace(status, issues)) {
                ev->Status = TQueryReplayEvents::SkippedIndexSchemaRace;
            } else {
                ev->Status = TQueryReplayEvents::CompileError;
            }
            ev->Message = issues.ToString();
            if (ev->Status != TQueryReplayEvents::SkippedIndexSchemaRace) {
                Cerr << "Failed to compile query: " << ev->Message << Endl;
                WriteJsonData("-repro.txt", ReplayDetails);
            }
        } else {
            Y_ENSURE(queryPlan);
            ev->Plan = *queryPlan;
            std::tie(ev->Status, ev->Message) = CheckQueryPlan(ev, ExtractQueryPlan(*queryPlan));
        }

        Send(Owner, ev.release());
        PassAway();
    }

    void Handle(TQueryReplayEvents::TEvCompileRequest::TPtr& ev) {
        Owner = ev->Sender;

        ReplayDetails = std::move(ev->Get()->ReplayDetails);

        TableMetadata = std::make_shared<TMetadataInfoHolder>(std::move(ExtractStaticMetadata(ReplayDetails)));
        TString queryText = UnescapeC(ReplayDetails["query_text"].GetStringSafe());

        std::map<TString, Ydb::Type> queryParameterTypes;
        if (ReplayDetails.Has("query_parameter_types")) {
            NJson::TJsonValue qpt;
            Y_ENSURE(ReplayDetails["query_parameter_types"].IsString());
            static NJson::TJsonReaderConfig readConfig;
            TStringInput in(ReplayDetails["query_parameter_types"].GetStringSafe());
            NJson::ReadJsonTree(&in, &readConfig, &qpt, false);

            Y_ENSURE(qpt.IsMap());
            for (const auto& [paramName, paramType] : qpt.GetMapSafe()) {
                if (!queryParameterTypes[paramName].ParseFromString(Base64Decode(paramType.GetStringSafe()))) {
                    queryParameterTypes.erase(paramName);
                }
            }
        }

        const google::protobuf::EnumDescriptor *descriptor = NKikimrKqp::EQueryType_descriptor();
        auto queryType = NKikimrKqp::QUERY_TYPE_SQL_DML;
        if (ReplayDetails.Has("query_type")) {
            auto res = descriptor->FindValueByName(ReplayDetails["query_type"].GetStringSafe());
            if (res) {
                queryType = static_cast<NKikimrKqp::EQueryType>(res->number());
            }
        }

        QueryId = ReplayDetails["query_id"].GetStringSafe();

        TKqpQuerySettings settings(queryType);
        const auto& database = ReplayDetails["query_database"].GetStringSafe();
        Query = std::make_unique<NKikimr::NKqp::TKqpQueryId>(
            ReplayDetails["query_cluster"].GetStringSafe(),
            database,
            database,
            queryText,
            settings,
            !queryParameterTypes.empty()
                ? std::make_shared<std::map<TString, Ydb::Type>>(std::move(queryParameterTypes))
                : nullptr,
            TGUCSettings());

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

        Reply(status, kqpResult.Issues(), queryPlan);
    }

    void HandleTimeout() {
        return Reply(Ydb::StatusIds::TIMEOUT, "Query compilation timed out.");
    }

private:
    TActorId Owner;
    TIntrusivePtr<TModuleResolverState> ModuleResolverState;
    TString QueryId;
    std::unique_ptr<TKqpQueryId> Query;
    TKqpSettings KqpSettings;
    TKikimrConfiguration::TPtr Config;
    TIntrusivePtr<IKqpGateway> Gateway;
    TIntrusivePtr<IKqpHost> KqpHost;
    TIntrusivePtr<IKqpHost::IAsyncQueryResult> AsyncCompileResult;
    const NMiniKQL::IFunctionRegistry* FunctionRegistry;
    std::shared_ptr<TMetadataInfoHolder> TableMetadata;
    TActorId MiniKQLCompileService;
    NJson::TJsonValue ReplayDetails;
    std::shared_ptr<TStaticTableMetadataLoader> MetadataLoader;
    NYql::IHTTPGateway::TPtr HttpGateway;
    const bool Antlr4ParserIsAmbiguityError;
};

IActor* CreateQueryCompiler(TIntrusivePtr<TModuleResolverState> moduleResolverState,
    const NMiniKQL::IFunctionRegistry* functionRegistry, NYql::IHTTPGateway::TPtr httpGateway, bool antlr4ParserIsAmbiguityError)
{
    return new TReplayCompileActor(moduleResolverState, functionRegistry, httpGateway, antlr4ParserIsAmbiguityError);
}
