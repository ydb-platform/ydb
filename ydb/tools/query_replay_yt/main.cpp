#include "query_replay.h"

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/core/client/minikql_compile/mkql_compile_service.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <ydb/library/yql/providers/common/http_gateway/yql_http_gateway.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <yt/cpp/mapreduce/interface/operation.h>
#include <yt/cpp/mapreduce/interface/client.h>
#include <yt/cpp/mapreduce/interface/config.h>

#include <yt/cpp/mapreduce/interface/logging/logger.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/logger/backend.h>
#include <ydb/library/yql/utils/actor_log/log.h>

#include <util/string/split.h>
#include <util/string/strip.h>
#include <util/system/fs.h>
#include <util/datetime/base.h>
#include <util/generic/yexception.h>
#include <cctype>
#include <exception>

using namespace NActors;

namespace {

constexpr size_t MaxOutputFieldBytes = 1024 * 1024; // 1 MiB per heavy text field
constexpr TStringBuf TruncatedSuffix = "...[truncated]";
constexpr TStringBuf FailedToFindUdfPrefix = "Failed to find UDF function: ";

// Best-effort module name from --udf-file path:
// libunicode_udf.so → Unicode, libreservoir_sampling_udf.so → ReservoirSampling.
TString GuessUdfModuleFromPath(const TString& path) {
    TString name = path;
    const size_t slash = name.rfind('/');
    if (slash != TString::npos) {
        name = name.substr(slash + 1);
    }
    if (name.StartsWith("lib")) {
        name = name.substr(3);
    }
    if (name.EndsWith(".so")) {
        name.resize(name.size() - 3);
    }
    if (name.EndsWith("_udf")) {
        name.resize(name.size() - 4);
    }
    name = StripString(name);
    if (name.empty()) {
        return {};
    }

    TVector<TString> parts;
    Split(name, "_", parts);
    TString out;
    for (TString part : parts) {
        part = StripString(part);
        if (part.empty()) {
            continue;
        }
        part.to_lower();
        part[0] = toupper(part[0]);
        out += part;
    }
    return out;
}

// "Failed to find UDF function: Unicode.IsUtf" → "Unicode"
TString ExtractMissingUdfModule(const TString& message) {
    const size_t pos = message.find(FailedToFindUdfPrefix);
    if (pos == TString::npos) {
        return {};
    }
    TStringBuf rest = TStringBuf(message).SubString(
        pos + FailedToFindUdfPrefix.size(),
        message.size() - (pos + FailedToFindUdfPrefix.size()));
    const size_t dot = rest.find('.');
    if (dot == TStringBuf::npos || dot == 0) {
        return {};
    }
    return TString(rest.SubString(0, dot));
}

TString TruncateOutputField(TString value, TStringBuf fieldName, TStringBuf queryId) {
    if (value.size() <= MaxOutputFieldBytes) {
        return value;
    }

    Cerr << "Truncating output field '" << fieldName
        << "' for query_id=" << queryId
        << " from " << value.size()
        << " bytes to " << MaxOutputFieldBytes << " bytes" << Endl;

    if (MaxOutputFieldBytes > TruncatedSuffix.size()) {
        value.resize(MaxOutputFieldBytes - TruncatedSuffix.size());
        value += TruncatedSuffix;
    } else {
        value.resize(MaxOutputFieldBytes);
    }

    return value;
}

} // anonymous namespace

TVector<std::pair<TString, TString>> GetJobFiles(TVector<TString> udfs) {
    TVector<std::pair<TString, TString>> result;

    for(const TString& udf: udfs) {
        TVector<TString> splitResult;
        Split(udf.data(), "/", splitResult);
        while(!splitResult.empty() && splitResult.back().empty()) {
            splitResult.pop_back();
        }

        Y_ENSURE(!splitResult.empty());

        result.push_back(std::make_pair(udf, splitResult.back()));
    }

    return result;
}

class TQueryReplayMapper
    : public NYT::IMapper<NYT::TTableReader<NYT::TNode>, NYT::TTableWriter<NYT::TNode>>
{

    THolder<NActors::TActorSystem> ActorSystem;
    TAutoPtr<TLogBackend> LogBackend;
    std::unique_ptr<NYql::NLog::YqlLoggerScope> YqlLogger;
    TIntrusivePtr<NActors::NLog::TSettings> LogSettings;
    THolder<NKikimr::TAppData> AppData;
    TIntrusivePtr<NKikimr::NScheme::TKikimrTypeRegistry> TypeRegistry;
    TIntrusivePtr<NKikimr::NMiniKQL::IMutableFunctionRegistry> FunctionRegistry;
    TIntrusivePtr<NKikimr::NKqp::TModuleResolverState> ModuleResolverState;

    NYql::IHTTPGateway::TPtr HttpGateway;
    TVector<TString> UdfFiles;
    ui32 ActorSystemThreadsCount = 5;
    NActors::NLog::EPriority YqlLogPriority = NActors::NLog::EPriority::PRI_ERROR;
    bool Antlr4ParserIsAmbiguityError = false;
    bool UdfLoadFailed = false;
    THashSet<TString> FailedUdfModules;

public:
    static TString GetFailReason(const TQueryReplayEvents::TCheckQueryPlanStatus& status) {
        switch (status) {
            case TQueryReplayEvents::CompileError:
                return "compile_error";
            case TQueryReplayEvents::CompileTimeout:
                return "compile_timeout";
            case TQueryReplayEvents::TableMissing:
                return "table_missing";
            case TQueryReplayEvents::ExtraReadingOldEngine:
                return "extra_reading_old_engine";
            case TQueryReplayEvents::ExtraReadingNewEngine:
                return "extra_reading_new_engine";
            case TQueryReplayEvents::ReadTypesMismatch:
                return "read_types_mismatch";
            case TQueryReplayEvents::ReadLimitsMismatch:
                return "read_limits_mismatch";
            case TQueryReplayEvents::ReadColumnsMismatch:
                return "read_columns_mismatch";
            case TQueryReplayEvents::ExtraWriting:
                return "extra_writing";
            case TQueryReplayEvents::WriteColumnsMismatch:
                return "write_columns_mismatch";
            case TQueryReplayEvents::UncategorizedPlanMismatch:
                return "uncategorized_plan_mismatch";
            case TQueryReplayEvents::MissingTableMetadata:
                return "missing_table_metadata";
            case TQueryReplayEvents::UncategorizedFailure:
                return "uncategorized_failure";
            case TQueryReplayEvents::QrInternalError:
                return "qr_internal_error";
            default:
                return "unspecified";
        }
    }

    // udf_load_failed only when the missing module matches a failed --udf-file
    // and that module is not already registered (e.g. static Math).
    TString ResolveFailReason(const TQueryReplayEvents::TCheckQueryPlanStatus& status,
        const TString& message) const {
        if (status == TQueryReplayEvents::CompileError && !FailedUdfModules.empty()) {
            const TString module = ExtractMissingUdfModule(message);
            if (!module.empty()
                    && FailedUdfModules.contains(module)
                    && FunctionRegistry
                    && FunctionRegistry->GetModuleFunctions(module).empty()) {
                return "udf_load_failed";
            }
        }
        return GetFailReason(status);
    }

    TQueryReplayMapper() = default;

    Y_SAVELOAD_JOB(UdfFiles, ActorSystemThreadsCount, YqlLogPriority, Antlr4ParserIsAmbiguityError);

    TQueryReplayMapper(TVector<TString> udfFiles, ui32 actorSystemThreadsCount, bool antlr4ParserIsAmbiguityError,
        NActors::NLog::EPriority yqlLogPriority = NActors::NLog::EPriority::PRI_ERROR)
        : UdfFiles(udfFiles)
        , ActorSystemThreadsCount(actorSystemThreadsCount)
        , YqlLogPriority(yqlLogPriority)
        , Antlr4ParserIsAmbiguityError(antlr4ParserIsAmbiguityError)
    {}

    void Start(NYT::TTableWriter<NYT::TNode>*) override {
        YqlLogger = std::make_unique<NYql::NLog::YqlLoggerScope>(&Cerr);
        NYql::NDq::SetYqlLogLevels(YqlLogPriority);

        TypeRegistry.Reset(new NKikimr::NScheme::TKikimrTypeRegistry());
        FunctionRegistry.Reset(NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry())->Clone());
        NKikimr::NMiniKQL::FillStaticModules(*FunctionRegistry);
        NKikimr::NMiniKQL::TUdfModuleRemappings remappings;
        THashSet<TString> usedUdfPaths;

        auto noteFailedUdf = [&](const TString& path) {
            UdfLoadFailed = true;
            const TString module = GuessUdfModuleFromPath(path);
            if (!module.empty()) {
                FailedUdfModules.insert(module);
            }
        };

        auto tryLoadUdf = [&](const TString& path) -> bool {
            try {
                THashSet<TString> loadedModules;
                FunctionRegistry->LoadUdfs(path, remappings, 0, {}, &loadedModules);
                if (loadedModules.empty()) {
                    Cerr << "Failed to load UDF '" << path
                        << "': no UDF modules registered" << Endl;
                    noteFailedUdf(path);
                    return false;
                }
                return true;
            } catch (const yexception& e) {
                Cerr << "Failed to load UDF '" << path << "': " << e.what() << Endl;
                noteFailedUdf(path);
                return false;
            }
        };

        for (const auto& [realPath, udfPath] : GetJobFiles(UdfFiles)) {
            if (!usedUdfPaths.insert(udfPath).second) {
                continue;
            }
            if (NFs::Exists(udfPath)) {
                tryLoadUdf(udfPath);
            } else if (NFs::Exists(realPath)) {
                tryLoadUdf(realPath);
            } else {
                Cerr << "Failed to load UDF '" << realPath << "': file not found"
                    << " (also missing as '" << udfPath << "' in job cwd)" << Endl;
                noteFailedUdf(realPath);
            }
        }

        AppData.Reset(new NKikimr::TAppData(0, 0, 0, 0, {}, TypeRegistry.Get(), FunctionRegistry.Get(), nullptr, nullptr));
        AppData->Counters = MakeIntrusive<NMonitoring::TDynamicCounters>(new NMonitoring::TDynamicCounters());
        auto setup = BuildActorSystemSetup(ActorSystemThreadsCount);
        ActorSystem.Reset(new TActorSystem(setup, AppData.Get()));
        ActorSystem->Start();
        ActorSystem->Register(NKikimr::NKqp::CreateKqpResourceManagerActor({}, nullptr));
        ModuleResolverState = MakeIntrusive<NKikimr::NKqp::TModuleResolverState>();
        HttpGateway = NYql::IHTTPGateway::Make();
        Y_ABORT_UNLESS(GetYqlDefaultModuleResolver(ModuleResolverState->ExprCtx, ModuleResolverState->ModuleResolver));
    }

    THolder<TQueryReplayEvents::TEvCompileResponse> RunReplay(NJson::TJsonValue&& json) {
        TString queryType = json["query_type"].GetStringSafe();
        if (queryType == "QUERY_TYPE_AST_SCAN" || queryType == "QUERY_TYPE_AST_DML") {
            return nullptr;
        }

        if (queryType == "QUERY_TYPE_SQL_GENERIC_SCRIPT") {
            return nullptr;
        }

        NJson::TJsonValue replayJson = std::move(json);

        THolder<TQueryReplayEvents::TEvCompileResponse> replayResult;
        {
            NJson::TJsonValue firstCompileReplayJson = replayJson;
            auto compileActorId = ActorSystem->Register(CreateQueryCompiler(ModuleResolverState, FunctionRegistry.Get(), HttpGateway, Antlr4ParserIsAmbiguityError));

            auto future = ActorSystem->Ask<TQueryReplayEvents::TEvCompileResponse>(
                compileActorId,
                THolder(new TQueryReplayEvents::TEvCompileRequest(std::move(firstCompileReplayJson))),
                TDuration::Seconds(600));

            replayResult.Reset(future.ExtractValueSync().Release());
        }

        return replayResult;
    }

    void Do(NYT::TTableReader<NYT::TNode>* in, NYT::TTableWriter<NYT::TNode>* out) override {
        for (; in->IsValid(); in->Next()) {
            const auto& row = in->GetRow();
            const TString queryId = row["query_id"].AsString();
            NJson::TJsonValue json(NJson::JSON_MAP);
            for (const auto& [key, child]: row.AsMap()) {
                if (key == "_logfeller_timestamp")
                    continue;
                json.InsertValue(key, NJson::TJsonValue(child.AsString()));
            }

            auto response = RunReplay(std::move(json));
            if (response == nullptr)
                continue;

            auto status = response.Get()->Status;

            TString failReason = ResolveFailReason(status, response.Get()->Message);

            if (failReason == "unspecified" || status == TQueryReplayEvents::MissingTableMetadata) {
                continue;
            }

            const TString queryPlan = TruncateOutputField(row["query_plan"].AsString(), "query_plan", queryId);
            const TString queryText = TruncateOutputField(row["query_text"].AsString(), "query_text", queryId);
            const TString tableMetadata = TruncateOutputField(row["table_metadata"].AsString(), "table_metadata", queryId);
            const TString extraMessage = TruncateOutputField(response.Get()->Message, "extra_message", queryId);
            const TString newQueryPlan = TruncateOutputField(response.Get()->Plan, "new_query_plan", queryId);

            NYT::TNode result;
            result = result("query_id", queryId);

            result = result("created_at", row["created_at"].AsString());
            result = result("query_cluster", row["query_cluster"].AsString());
            result = result("query_database", row["query_database"].AsString());

            result = result("query_plan", queryPlan);
            result = result("query_syntax", row["query_syntax"].AsString());
            result = result("query_text", queryText);

            result = result("query_type", row["query_type"].AsString());
            result = result("table_metadata", tableMetadata);
            result = result("version", row["version"].AsString());

            result = result("fail_reason", failReason);
            result = result("extra_message", extraMessage);
            result = result("new_query_plan", newQueryPlan);

            out->AddRow(result);
        }
    }

    void Finish(NYT::TTableWriter<NYT::TNode>*) override {
        ActorSystem->Stop();
    }

    bool HasUdfLoadFailed() const {
        return UdfLoadFailed;
    }
};

static NYT::TTableSchema OutputSchema() {
    NYT::TTableSchema schema;
    schema.AddColumn(NYT::TColumnSchema().Name("fail_reason").Type(NYT::VT_STRING));
    schema.AddColumn(NYT::TColumnSchema().Name("extra_message").Type(NYT::VT_STRING));
    schema.AddColumn(NYT::TColumnSchema().Name("new_query_plan").Type(NYT::VT_STRING));

    schema.AddColumn(NYT::TColumnSchema().Name("query_id").Type(NYT::VT_STRING));
    schema.AddColumn(NYT::TColumnSchema().Name("created_at").Type(NYT::VT_STRING));
    schema.AddColumn(NYT::TColumnSchema().Name("query_cluster").Type(NYT::VT_STRING));
    schema.AddColumn(NYT::TColumnSchema().Name("query_database").Type(NYT::VT_STRING));

    schema.AddColumn(NYT::TColumnSchema().Name("query_plan").Type(NYT::VT_STRING));
    schema.AddColumn(NYT::TColumnSchema().Name("query_syntax").Type(NYT::VT_STRING));
    schema.AddColumn(NYT::TColumnSchema().Name("query_text").Type(NYT::VT_STRING));

    schema.AddColumn(NYT::TColumnSchema().Name("query_type").Type(NYT::VT_STRING));
    schema.AddColumn(NYT::TColumnSchema().Name("table_metadata").Type(NYT::VT_STRING));
    schema.AddColumn(NYT::TColumnSchema().Name("version").Type(NYT::VT_STRING));
    return schema;
}

REGISTER_NAMED_MAPPER("Query replay mapper", TQueryReplayMapper);

int main(int argc, const char** argv) {
    NYT::TConfig::Get()->LogLevel = NYT::NLogLevel::Info;
    NYT::Initialize(argc, argv);

    TQueryReplayConfig config;
    config.ParseConfig(argc, argv);
    Cerr << "query_replay_yt config: "
        << "cluster=" << config.Cluster
        << ", src-path=" << config.SrcPath
        << ", dst-path=" << config.DstPath
        << ", core-table-path=" << config.CoreTablePath
        << ", threads=" << config.ActorSystemThreadsCount
        << ", udf-files=" << config.UdfFiles.size()
        << ", antlr4-ambiguity-error=" << (config.Antlr4ParserIsAmbiguityError ? "true" : "false")
        << Endl;

    if (config.QueryFile) {
        Cerr << "Running in local mode for single query file: " << config.QueryFile << Endl;
        auto fakeMapper = TQueryReplayMapper(config.UdfFiles, config.ActorSystemThreadsCount, config.Antlr4ParserIsAmbiguityError, config.YqlLogLevel);
        fakeMapper.Start(nullptr);
        Y_DEFER {
            fakeMapper.Finish(nullptr);
        };

        NJson::TJsonValue queryJson;
        {
            static NJson::TJsonReaderConfig readConfig;
            TFileInput in(config.QueryFile);
            NJson::ReadJsonTree(&in, &readConfig, &queryJson, false);
        }

        Cerr << "Running local replay of the query:" << Endl
            << "Database: " << queryJson["query_database"].GetStringSafe() << Endl
            << UnescapeC(queryJson["query_text"].GetStringSafe()) << Endl;

        auto TableMetadata = ExtractStaticMetadata(queryJson);
        Cerr << "Tables: " << Endl;

	    for(auto& [name, meta]: TableMetadata) {
            Cerr << "TableName: " << name << Endl;
            NKikimrKqp::TKqpTableMetadataProto protoDescription;
            meta->ToMessage(&protoDescription);
            Cerr << protoDescription.Utf8DebugString() << Endl;
        }

        auto result = fakeMapper.RunReplay(std::move(queryJson));

        auto status = result.Get()->Status;
        TString failReason = fakeMapper.ResolveFailReason(status, result.Get()->Message);
        Cerr << failReason << Endl;
        Cerr << result.Get()->Message << Endl;
        if (fakeMapper.HasUdfLoadFailed()) {
            Cerr << "One or more --udf-file failed to load" << Endl;
            return EXIT_FAILURE;
        }
        return 0;
    }

    if (config.Cluster.empty() || config.SrcPath.empty() || config.DstPath.empty()) {
        Cerr << "Non local execution requires Cluster and SrcPath and DstPath options to be specified.";
        return EXIT_FAILURE;
    }

    Cerr << "Creating YT client for cluster: " << config.Cluster << Endl;
    auto client = NYT::CreateClient(config.Cluster);
    Cerr << "YT client created successfully." << Endl;

    NYT::TMapOperationSpec spec;
    spec.AddInput<NYT::TNode>(config.SrcPath);
    spec.AddOutput<NYT::TNode>(NYT::TRichYPath(config.DstPath).Schema(OutputSchema()));

    auto userJobSpec = NYT::TUserJobSpec();
    userJobSpec.MemoryLimit(5_GB);

    for (const auto& [udf, udfInJob] : GetJobFiles(config.UdfFiles)) {
        if (!NFs::Exists(udf)) {
            // Let the mapper record udf_load_failed; do not abort upload/map setup.
            Cerr << "Skipping missing --udf-file for YT upload: " << udf << Endl;
            continue;
        }
        userJobSpec.AddLocalFile(udf, NYT::TAddLocalFileOptions().PathInJob(udfInJob));
    }

    spec.MapperSpec(userJobSpec);
    if (!config.CoreTablePath.empty()) {
        spec.CoreTablePath(config.CoreTablePath);
    }
    spec.MaxFailedJobCount(10000);

    Cerr << "Starting map operation. src-path=" << config.SrcPath
        << ", dst-path=" << config.DstPath << Endl;
    const auto mapStart = TInstant::Now();
    try {
        client->Map(spec, new TQueryReplayMapper(config.UdfFiles, config.ActorSystemThreadsCount, config.Antlr4ParserIsAmbiguityError, config.YqlLogLevel));
    } catch (const std::exception& e) {
        Cerr << "Map operation failed after " << (TInstant::Now() - mapStart) << ": " << e.what() << Endl;
        return EXIT_FAILURE;
    } catch (...) {
        Cerr << "Map operation failed after " << (TInstant::Now() - mapStart) << ": unknown exception" << Endl;
        return EXIT_FAILURE;
    }
    Cerr << "Map operation finished in " << (TInstant::Now() - mapStart) << Endl;

    auto mergeSpec = NYT::TMergeOperationSpec();
    mergeSpec.AddInput(NYT::TRichYPath(config.DstPath));
    mergeSpec.Output(NYT::TRichYPath(config.DstPath));
    mergeSpec.CombineChunks(true);
    mergeSpec.ForceTransform(true);

    Cerr << "Starting merge operation for dst-path=" << config.DstPath << Endl;
    const auto mergeStart = TInstant::Now();
    try {
        client->Merge(mergeSpec);
    } catch (const std::exception& e) {
        Cerr << "Merge operation failed after " << (TInstant::Now() - mergeStart) << ": " << e.what() << Endl;
        return EXIT_FAILURE;
    } catch (...) {
        Cerr << "Merge operation failed after " << (TInstant::Now() - mergeStart) << ": unknown exception" << Endl;
        return EXIT_FAILURE;
    }
    Cerr << "Merge operation finished in " << (TInstant::Now() - mergeStart) << Endl;

    return EXIT_SUCCESS;
}
