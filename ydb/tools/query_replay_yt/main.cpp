#include "query_replay.h"
#include "format/replay.h"

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/core/client/minikql_compile/mkql_compile_service.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <ydb/library/yql/providers/common/http_gateway/yql_http_gateway.h>

#include <library/cpp/json/json_writer.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/yson/node/node_io.h>

#include <yt/cpp/mapreduce/interface/operation.h>
#include <yt/cpp/mapreduce/interface/client.h>
#include <yt/cpp/mapreduce/interface/config.h>

#include <yt/cpp/mapreduce/interface/logging/logger.h>
#include <util/stream/file.h>
#include <library/cpp/logger/backend.h>
#include <ydb/library/yql/utils/actor_log/log.h>

#include <util/string/split.h>
#include <util/system/fs.h>
#include <util/datetime/base.h>
#include <util/generic/yexception.h>
#include <exception>

using namespace NActors;

namespace {

constexpr size_t MaxOutputFieldBytes = 1024 * 1024; // 1 MiB per heavy text field
constexpr TStringBuf TruncatedSuffix = "...[truncated]";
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
    NQueryReplay::TReplayOverrides Overrides;
    bool UdfLoadFailed = false;
    NQueryReplay::TAnalysisConfig Analysis;
    THolder<NQueryReplay::TAnalysisWorker> Worker;
    bool AnalysisFailed = false;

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

    TQueryReplayMapper() = default;

    Y_SAVELOAD_JOB(UdfFiles, ActorSystemThreadsCount, YqlLogPriority, Antlr4ParserIsAmbiguityError, Overrides, Analysis);

    explicit TQueryReplayMapper(const TQueryReplayConfig& config)
        : UdfFiles(config.UdfFiles)
        , ActorSystemThreadsCount(config.ActorSystemThreadsCount)
        , YqlLogPriority(config.YqlLogLevel)
        , Antlr4ParserIsAmbiguityError(config.Antlr4ParserIsAmbiguityError)
        , Overrides(config.Overrides)
        , Analysis(config.Analysis)
    {}

    void Start(NYT::TTableWriter<NYT::TNode>*) override {
        if (!Analysis.Scripts.empty()) {
            Worker = MakeHolder<NQueryReplay::TAnalysisWorker>(Analysis);
        }
        YqlLogger = std::make_unique<NYql::NLog::YqlLoggerScope>(&Cerr);
        NYql::NDq::SetYqlLogLevels(YqlLogPriority);

        TypeRegistry.Reset(new NKikimr::NScheme::TKikimrTypeRegistry());
        FunctionRegistry.Reset(NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry())->Clone());
        NKikimr::NMiniKQL::FillStaticModules(*FunctionRegistry);
        NKikimr::NMiniKQL::TUdfModuleRemappings remappings;
        THashSet<TString> usedUdfPaths;

        auto tryLoadUdf = [&](const TString& path) -> bool {
            try {
                THashSet<TString> loadedModules;
                FunctionRegistry->LoadUdfs(path, remappings, 0, {}, &loadedModules);
                if (loadedModules.empty()) {
                    Cerr << "Failed to load UDF '" << path
                        << "': no UDF modules registered" << Endl;
                    UdfLoadFailed = true;
                    return false;
                }
                return true;
            } catch (const yexception& e) {
                Cerr << "Failed to load UDF '" << path << "': " << e.what() << Endl;
                UdfLoadFailed = true;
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
                UdfLoadFailed = true;
            }
        }

        AppData.Reset(new NKikimr::TAppData(0, 0, 0, 0, {}, TypeRegistry.Get(), FunctionRegistry.Get(), nullptr, nullptr));
        AppData->Counters = MakeIntrusive<NMonitoring::TDynamicCounters>(
            NMonitoring::TCountableBase::EVisibility::Unspecified);
        auto setup = BuildActorSystemSetup(ActorSystemThreadsCount);
        ActorSystem.Reset(new TActorSystem(setup, AppData.Get()));
        ActorSystem->Start();
        ActorSystem->Register(NKikimr::NKqp::CreateKqpResourceManagerActor({}, nullptr));
        ModuleResolverState = MakeIntrusive<NKikimr::NKqp::TModuleResolverState>();
        HttpGateway = NYql::IHTTPGateway::Make();
        Y_ABORT_UNLESS(GetYqlDefaultModuleResolver(ModuleResolverState->ExprCtx, ModuleResolverState->ModuleResolver));
    }

    THolder<TQueryReplayEvents::TEvCompileResponse> RunReplay(TReplayPtr replay) {
        const auto type = replay->GetQueryType();
        if (type == NKikimrKqp::QUERY_TYPE_AST_SCAN || type == NKikimrKqp::QUERY_TYPE_AST_DML
            || type == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT) {
            return nullptr;
        }

        // The mapper compiles one row at a time. Reset even for legacy captures
        // so providers reading AppData cannot inherit flags from a previous row.
        AppData->InitFeatureFlags(replay->GetFeatureFlags());
        AppData->EnableKqpSpilling = replay->GetKqpEnableSpilling();
        auto compileActorId = ActorSystem->Register(CreateQueryCompiler(ModuleResolverState, FunctionRegistry.Get(),
            HttpGateway, Antlr4ParserIsAmbiguityError));
        auto future = ActorSystem->Ask<TQueryReplayEvents::TEvCompileResponse>(
            compileActorId, MakeHolder<TQueryReplayEvents::TEvCompileRequest>(std::move(replay)), TDuration::Seconds(600));
        return future.ExtractValueSync();
    }

    void Analyze(NYT::TTableWriter<NYT::TNode>* out, TStringBuf id, TStringBuf status,
                 const NKikimrKqp::TQueryReplay* replay, TStringBuf newPlan) {
        for (const auto& result : Worker->Analyze(id, status, replay, newPlan)) {
            if (out) {
                out->AddRow(NYT::NodeFromJsonValue(result), 1);
            } else {
                Cout << NJson::WriteJson(result, false) << Endl;
                AnalysisFailed |= result["analysis_status"].GetStringSafe() == "error";
            }
        }
    }

    auto ProcessReplay(const TReplayPtr& replay, NYT::TTableWriter<NYT::TNode>* out) {
        auto response = RunReplay(replay);
        if (Worker) {
            // Analyze successes too, before filtering or truncating the failure table.
            TString status = "unsupported_query_type";
            if (response) {
                status = response->Status == TQueryReplayEvents::Success ? "success" : GetFailReason(response->Status);
            }
            Analyze(out, replay->GetQueryId(), status, replay.get(),
                response ? TStringBuf(response->Plan) : TStringBuf());
        }
        return response;
    }

    bool HasAnalysisFailed() const {
        return AnalysisFailed;
    }

    void Do(NYT::TTableReader<NYT::TNode>* in, NYT::TTableWriter<NYT::TNode>* out) override {
        for (; in->IsValid(); in->Next()) {
            const auto& row = in->GetRow();
            TReplayPtr replay;
            try {
                replay = std::make_shared<NKikimrKqp::TQueryReplay>(NQueryReplay::DecodeRow(row, Overrides));
            } catch (const std::exception& e) {
                // A damaged record or an unsupported version must not fail the entire YT job.
                NYT::TNode error;
                error["fail_reason"] = GetFailReason(TQueryReplayEvents::QrInternalError);
                error["extra_message"] = TruncateOutputField(e.what(), "extra_message", {});
                out->AddRow(error);
                if (Worker) {
                    const auto id = row.HasKey("query_id") && row["query_id"].IsString()
                        ? TStringBuf(row["query_id"].AsString()) : TStringBuf();
                    Analyze(out, id, "qr_internal_error", nullptr, {});
                }
                continue;
            }

            auto response = ProcessReplay(replay, out);
            if (!response || response->Status == TQueryReplayEvents::MissingTableMetadata) {
                continue;
            }
            const auto failReason = GetFailReason(response->Status);
            if (failReason == "unspecified") {
                continue;
            }

            auto result = NQueryReplay::MakeOutputRow(row, *replay);
            const auto& queryId = replay->GetQueryId();
            for (const auto* key : {"query_plan", "query_text", "table_metadata"}) {
                result[key] = TruncateOutputField(result[key].AsString(), key, queryId);
            }
            result["fail_reason"] = failReason;
            result["extra_message"] = TruncateOutputField(response->Message, "extra_message", queryId);
            result["new_query_plan"] = TruncateOutputField(response->Plan, "new_query_plan", queryId);
            out->AddRow(result);
        }
    }

    void Finish(NYT::TTableWriter<NYT::TNode>*) override {
        Worker.Reset();
        ActorSystem->Stop();
    }

    bool HasUdfLoadFailed() const {
        return UdfLoadFailed;
    }
};

static NYT::TTableSchema AnalysisSchema() {
    NYT::TTableSchema schema;
    for (const auto* key : {"query_id", "analysis_name", "script_hash", "replay_status", "analysis_status", "error"}) {
        schema.AddColumn(NYT::TColumnSchema().Name(key).Type(NYT::VT_STRING));
    }
    schema.AddColumn(NYT::TColumnSchema().Name("duration_us").Type(NYT::VT_INT64));
    schema.AddColumn(NYT::TColumnSchema().Name("features").Type(NYT::VT_ANY));
    schema.AddColumn(NYT::TColumnSchema().Name("checks").Type(NYT::VT_ANY));
    return schema;
}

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
    try {
        config.ParseConfig(argc, argv);
    } catch (const std::exception& e) {
        Cerr << "Invalid replay configuration: " << e.what() << Endl;
        return EXIT_FAILURE;
    }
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
        TReplayPtr replay;
        try {
            replay = std::make_shared<NKikimrKqp::TQueryReplay>(
                NQueryReplay::DecodeMessage(TFileInput(config.QueryFile).ReadAll(), config.Overrides));
        } catch (const std::exception& e) {
            Cerr << "Cannot read replay message: " << e.what() << Endl;
            return EXIT_FAILURE;
        }

        TQueryReplayMapper fakeMapper(config);
        fakeMapper.Start(nullptr);
        Y_DEFER {
            fakeMapper.Finish(nullptr);
        };

        Cerr << "Running local replay of the query:" << Endl
            << "Database: " << replay->GetQueryDatabase() << Endl
            << replay->GetQueryText() << Endl;
        Cerr << "Tables: " << Endl;
        for (const auto& table : replay->GetTableMetadata()) {
            Cerr << "TableName: " << table.GetName() << Endl;
            Cerr << table.Utf8DebugString() << Endl;
        }

        auto result = fakeMapper.ProcessReplay(replay, nullptr);
        if (!result) {
            if (fakeMapper.HasUdfLoadFailed()) {
                Cerr << "One or more --udf-file failed to load" << Endl;
            }
            return EXIT_FAILURE;
        }

        auto status = result.Get()->Status;
        TString failReason = TQueryReplayMapper::GetFailReason(status);
        Cerr << failReason << Endl;
        Cerr << result.Get()->Message << Endl;
        if (fakeMapper.HasUdfLoadFailed()) {
            Cerr << "One or more --udf-file failed to load" << Endl;
            return EXIT_FAILURE;
        }
        return fakeMapper.HasAnalysisFailed() ? EXIT_FAILURE : EXIT_SUCCESS;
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
            Cerr << "Skipping missing --udf-file for YT upload: " << udf << Endl;
            continue;
        }
        userJobSpec.AddLocalFile(udf, NYT::TAddLocalFileOptions().PathInJob(udfInJob));
    }

    if (!config.Analysis.Scripts.empty()) {
        spec.AddOutput<NYT::TNode>(NYT::TRichYPath(config.AnalysisDst).Schema(AnalysisSchema()));
        if (config.AnalysisImage) {
            userJobSpec.DockerImage(config.AnalysisImage);
        }
        size_t index = 0;
        for (auto& script : config.Analysis.Scripts) {
            const TString path = TStringBuilder() << "qr_analysis_" << index++ << ".py";
            userJobSpec.AddLocalFile(script.Path, NYT::TAddLocalFileOptions().PathInJob(path));
            script.Path = path;
        }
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
        client->Map(spec, new TQueryReplayMapper(config));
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
