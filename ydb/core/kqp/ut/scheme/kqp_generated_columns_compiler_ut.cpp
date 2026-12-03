#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/tx.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/yql/sql_row_program/sql_program.h>

#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/public/purecalc/common/interface.h>
#include <yql/essentials/public/udf/udf_type_builder.h>
#include <yql/essentials/utils/log/log.h>

#include <library/cpp/logger/backend.h>
#include <library/cpp/logger/record.h>
#include <library/cpp/threading/future/async.h>

#include <util/datetime/base.h>
#include <util/generic/scope.h>
#include <util/system/event.h>
#include <util/thread/pool.h>

#include <atomic>
#include <memory>

namespace NKikimr::NKqp {
namespace {

using namespace NSqlRowProgram;

/* TODO: Restore these helpers with PureCalc's runtime UDF registry and compilation cancellation support.
const TVector<TSqlColumn> IntInput = {{"a", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}}};
const TVector<TSqlColumn> IntOutput = {{"g", NScheme::TTypeInfo(NScheme::NTypeIds::Int32), true, {}}};
constexpr TStringBuf IntQuery = "SELECT a + 1 AS g FROM Input;";

// This module is installed into the registry at runtime, not the static UDF registry.
class TInjectedModule final : public NUdf::IUdfModule {
    class TPlusOne final : public NUdf::TBoxedValue {
        NUdf::TUnboxedValue Run(const NUdf::IValueBuilder*, const NUdf::TUnboxedValuePod* args) const override {
            return NUdf::TUnboxedValuePod(args[0].Get<i32>() + 1);
        }
    };

    void GetAllFunctions(NUdf::IFunctionsSink&) const override {}
    void BuildFunctionTypeInfo(const NUdf::TStringRef& name, NUdf::TType*, const NUdf::TStringRef&,
        ui32, NUdf::IFunctionTypeInfoBuilder& builder) const override
    {
        if (name == NUdf::TStringRef::Of("PlusOne")) {
            builder.SimpleSignature<i32(i32)>();
            builder.Implementation(new TPlusOne);
        }
    }
    void CleanupOnTerminate() const override {}
};

void CheckReusableIntProgram(ISqlProgram& program) {
    for (const i32 input : {7, 41, -1}) {
        const TSerializedCellVec row(program.Evaluate(TVector<TCell>{TCell::Make(input)}));
        UNIT_ASSERT_VALUES_EQUAL(row.GetCells().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(row.GetCells()[0].AsValue<i32>(), input + 1);
    }
}

struct TCompilationBarrier {
    TManualEvent Entered;
    TManualEvent Release;
    TManualEvent Cancelled;
    std::atomic<bool> Armed = false;
    std::atomic<bool> TimedOut = false;
    TActorId Compiler;
};

// PureCalc's existing statistics message is emitted after SQL parsing and
// expression optimization, before the MiniKQL worker is constructed. Holding
// this log write keeps the real BatchPool compiler call alive during cancellation.
class TCompilationLogBackend final : public TLogBackend {
public:
    explicit TCompilationLogBackend(std::shared_ptr<TCompilationBarrier> barrier)
        : Barrier(std::move(barrier))
    {}

    void WriteData(const TLogRecord& record) override {
        const TStringBuf message(record.Data, record.Len);
        if (message.Contains("SQL compilation cancelled") && TlsActivationContext
            && TActivationContext::AsActorContext().SelfID == Barrier->Compiler) {
            Barrier->Cancelled.Signal();
        }
        if (message.Contains("Transform stats:") && Barrier->Armed.exchange(false)) {
            Barrier->Compiler = TActivationContext::AsActorContext().SelfID;
            Barrier->Entered.Signal();
            if (!Barrier->Release.WaitT(TDuration::Seconds(30))) {
                Barrier->TimedOut = true;
            }
        }
    }

    void ReopenLog() override {}

private:
    const std::shared_ptr<TCompilationBarrier> Barrier;
};
*/

} // namespace

Y_UNIT_TEST_SUITE(GeneratedColumnsCompiler) {
    /* TODO: Restore when PureCalc can use the server's runtime UDF registry.
    Y_UNIT_TEST(BackfillUsesInjectedRuntimeUdfRegistry) {
        const TString sql = "SELECT Injected::PlusOne(a) AS g FROM Input;";
        auto absent = CompileSqlProgram(sql, IntInput, IntOutput);
        UNIT_ASSERT(!absent.Program);

        auto registry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry())->Clone();
        // The implementation exists only in this registry. Mark its path as
        // in-process so KQP does not try to ship a nonexistent shared library.
        registry->AddModule(TString(NMiniKQL::StaticModulePrefix) + "Injected", "Injected", new TInjectedModule);
        TSqlProgramOptions options;
        options.FunctionRegistry = registry;
        auto compiled = CompileSqlProgram(sql, IntInput, IntOutput, options);
        UNIT_ASSERT_C(compiled.Program, compiled.Issues.ToString());
        options.FunctionRegistry.Reset();
        registry.Reset();
        CheckReusableIntProgram(*compiled.Program);
    }

    Y_UNIT_TEST(AlterBackfillUsesServerRuntimeUdfRegistry) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableGeneratedStored(true);
        config.MutableFeatureFlags()->SetEnableAddColumnGeneratedStored(true);
        config.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false).SetUseRealThreads(false));
        const auto* readOnlyRegistry = kikimr.GetTestServer().GetFunctionRegistry();
        auto* registry = const_cast<NMiniKQL::IMutableFunctionRegistry*>(
            dynamic_cast<const NMiniKQL::IMutableFunctionRegistry*>(readOnlyRegistry));
        UNIT_ASSERT(registry);
        registry->AddModule(TString(NMiniKQL::StaticModulePrefix) + "Injected", "Injected", new TInjectedModule);

        auto client = kikimr.GetQueryClient();
        const auto query = [&](const std::string& sql) {
            auto result = kikimr.RunCall([&] {
                return client.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
            return result;
        };
        query("CREATE TABLE Reference(k Int32 NOT NULL,a Int32 NOT NULL,g Int32 NOT NULL "
            "GENERATED ALWAYS AS (Injected::PlusOne(a)) STORED,PRIMARY KEY(k));");
        query("CREATE TABLE Building(k Int32 NOT NULL,a Int32 NOT NULL,PRIMARY KEY(k));");
        for (const std::string table : {"Reference", "Building"}) {
            query("UPSERT INTO " + table + "(k,a) VALUES(1,7),(2,41);");
        }
        query("ALTER TABLE Building ADD COLUMN g Int32 NOT NULL GENERATED ALWAYS AS (Injected::PlusOne(a)) STORED;");
        for (const std::string table : {"Reference", "Building"}) {
            query("UPSERT INTO " + table + "(k,a) VALUES(3,-1);");
            CompareYson("[[1;8];[2;42];[3;0]]",
                FormatResultSetYson(query("SELECT k,g FROM " + table + " ORDER BY k;").GetResultSet(0)));
        }
    }

    */

    /* TODO: Restore when PureCalc supports cooperative compilation cancellation.
    Y_UNIT_TEST(CancelConcurrentSqlCompilation) {
        // First compile the same SQL without cancellation. Besides checking the
        // result, this finds a checkpoint in the middle of the real pipeline.
        size_t controlChecks = 0;
        TSqlProgramOptions controlOptions;
        controlOptions.IsCancelled = [&] { ++controlChecks; return false; };
        auto control = CompileSqlProgram(TString(IntQuery), IntInput, IntOutput, controlOptions);
        UNIT_ASSERT_C(control.Program, control.Issues.ToString());
        UNIT_ASSERT_C(controlChecks > 8, "cancellation must be checked throughout compilation");
        CheckReusableIntProgram(*control.Program);

        struct TState {
            TManualEvent Entered;
            TManualEvent Release;
            std::atomic<bool> Cancelled = false;
            bool TimedOut = false;
        };
        const auto state = std::make_shared<TState>();
        TSqlProgramOptions options;
        options.IsCancelled = [state, pauseAt = controlChecks / 2, checks = size_t(0)]() mutable {
            if (++checks == pauseAt) {
                state->Entered.Signal();
                state->TimedOut = !state->Release.WaitT(TDuration::Seconds(30));
            }
            return state->Cancelled.load();
        };

        TThreadPool pool;
        pool.Start(1);
        Y_DEFER { state->Release.Signal(); pool.Stop(); };
        auto compiling = NThreading::Async([options] {
            return CompileSqlProgram(TString(IntQuery), IntInput, IntOutput, options);
        }, pool);

        UNIT_ASSERT_C(state->Entered.WaitT(TDuration::Seconds(30)), "real SQL compilation did not reach its checkpoint");
        UNIT_ASSERT(!compiling.HasValue());
        state->Cancelled = true;
        state->Release.Signal();
        UNIT_ASSERT_C(compiling.Wait(TDuration::Seconds(5)), "cancelled compiler did not stop at its next checkpoint");
        auto cancelled = compiling.ExtractValue();
        UNIT_ASSERT(!state->TimedOut);
        UNIT_ASSERT(!cancelled.Program);
        UNIT_ASSERT_STRING_CONTAINS(cancelled.Issues.ToString(), "SQL compilation cancelled");

        // Cancellation belongs to one compilation attempt, and does not affect
        // either an existing reusable worker or a new attempt of the same SQL.
        CheckReusableIntProgram(*control.Program);
        auto retry = CompileSqlProgram(TString(IntQuery), IntInput, IntOutput);
        UNIT_ASSERT_C(retry.Program, retry.Issues.ToString());
        CheckReusableIntProgram(*retry.Program);
    }

    */

    Y_UNIT_TEST(PgTypmodCoercionFailureAndCleanup) {
        const auto* numeric = NPg::TypeDescFromPgTypeName("pgnumeric");
        UNIT_ASSERT(numeric);
        const NScheme::TTypeInfo pgType(numeric);
        const TVector<TSqlColumn> input = {{"n", pgType, false, {}}};
        const TString sql = "SELECT n AS amount FROM Input;";
        const auto makeProgram = [&](TString typeMod) {
            auto compiled = CompileSqlProgram(sql, input, TVector<TSqlColumn>{{"amount", pgType, false, std::move(typeMod)}});
            UNIT_ASSERT_C(compiled.Program, compiled.Issues.ToString());
            return std::move(compiled.Program);
        };
        const auto evaluate = [&](ISqlProgram& program, const TString& text) {
            const auto value = NPg::PgNativeBinaryFromNativeText(text, numeric);
            UNIT_ASSERT_C(!value.Error, value.Error.GetOrElse(""));
            const TSerializedCellVec row(program.Evaluate(TVector<TCell>{TCell(value.Str.data(), value.Str.size())}));
            UNIT_ASSERT_VALUES_EQUAL(row.GetCells().size(), 1u);
            const auto result = NPg::PgNativeTextFromNativeBinary(row.GetCells()[0].AsBuf(), numeric);
            UNIT_ASSERT_C(!result.Error, result.Error.GetOrElse(""));
            return result.Str;
        };

        auto wide = makeProgram("5,2");
        UNIT_ASSERT_VALUES_EQUAL(evaluate(*wide, "123.45"), "123.45");
        auto narrow = makeProgram("3,1");
        UNIT_ASSERT_VALUES_EQUAL(evaluate(*narrow, "9.94"), "9.9");
        try {
            evaluate(*narrow, "123.45");
            UNIT_FAIL("numeric(3,1) must reject a value outside its precision");
        } catch (const yexception& error) {
            UNIT_ASSERT_STRING_CONTAINS(error.what(), "numeric field overflow");
            UNIT_ASSERT_STRING_CONTAINS(error.what(), "amount");
        }
        const TSerializedCellVec null(narrow->Evaluate(TVector<TCell>{TCell()}));
        UNIT_ASSERT(null.GetCells()[0].IsNull());
        UNIT_ASSERT_VALUES_EQUAL(evaluate(*narrow, "1.25"), "1.3");
        narrow.Reset();

        // Destroying a worker after a PostgreSQL coercion exception must release
        // its allocator and PG state, so a subsequent compile/evaluation succeeds.
        auto retry = makeProgram("5,2");
        UNIT_ASSERT_VALUES_EQUAL(evaluate(*retry, "123.45"), "123.45");
        auto invalid = CompileSqlProgram(sql, input, TVector<TSqlColumn>{{"amount", pgType, false, "0,0"}});
        UNIT_ASSERT(!invalid.Program);
        UNIT_ASSERT_STRING_CONTAINS(invalid.Issues.ToString(), "precision");
    }

    /* TODO: Restore when cancelling a scan can interrupt PureCalc compilation.
    Y_UNIT_TEST(CancelScanDuringConcurrentSqlCompilation) {
        const auto barrier = std::make_shared<TCompilationBarrier>();
        NYql::NPureCalc::ConfigureLogging(NYql::NPureCalc::TLoggingOptions().SetLogLevel(TLOG_DEBUG));
        Y_DEFER { NYql::NLog::CleanupLogger(); };
        // Earlier compiler tests may already have initialized the global logger,
        // in which case another YqlLoggerScope ignores its supplied backend.
        // Swap before the runner starts threads, and restore after it shuts down.
        auto& yqlLogger = NYql::NLog::YqlLogger();
        auto previousBackend = yqlLogger.ReleaseBackend();
        yqlLogger.ResetBackend(MakeHolder<TCompilationLogBackend>(barrier));
        Y_DEFER { yqlLogger.ResetBackend(std::move(previousBackend)); };

        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableGeneratedStored(true);
        config.MutableFeatureFlags()->SetEnableAddColumnGeneratedStored(true);
        config.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        // KQP proxy initialization synchronizes global YQL component levels
        // with KQP_YQL. Keep the real PureCalc statistics checkpoint enabled
        // after the runner starts and after subsequent log-config updates.
        auto* yqlLogging = config.MutableLogConfig()->AddEntry();
        yqlLogging->SetComponent(NKikimrServices::EServiceKikimr_Name(NKikimrServices::KQP_YQL));
        yqlLogging->SetLevel(NActors::NLog::PRI_DEBUG);
        const TCapturedLog actorLogs(true);
        TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false).SetUseRealThreads(true).SetLogCapture(actorLogs));
        // This guard runs before runner destruction, including assertion and
        // exception paths, so shutdown can never strand the BatchPool thread.
        Y_DEFER { barrier->Release.Signal(); };
        auto client = kikimr.GetQueryClient();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_ERROR);
        const auto query = [&](const std::string& sql) {
            auto result = client.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
            return result;
        };
        query("CREATE TABLE Target(k Int32 NOT NULL, a Int32 NOT NULL, PRIMARY KEY(k));");
        query("UPSERT INTO Target(k,a) VALUES(1,10),(2,20);");
        NYql::NLog::YqlLogger().SetComponentLevel(NYql::NLog::EComponent::Core, NYql::NLog::ELevel::DEBUG);
        barrier->Armed = true;
        auto altered = client.ExecuteQuery(
            "ALTER TABLE Target ADD COLUMN g Int32 GENERATED ALWAYS AS(a+1) STORED;", NYdb::NQuery::TTxControl::NoTx());
        UNIT_ASSERT_C(barrier->Entered.WaitT(TDuration::Seconds(30)),
            "backfill SQL compiler did not reach its checkpoint; query ready=" << altered.HasValue()
                << ", YQL Core level=" << ui32(yqlLogger.GetComponentLevel(NYql::NLog::EComponent::Core))
                << ", actor logs: " << actorLogs.Snapshot());
        UNIT_ASSERT(barrier->Compiler);

        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(Tests::SchemeRoot, sender,
            new NSchemeShard::TEvIndexBuilder::TEvListRequest("/Root", 100, ""), 0, GetPipeConfigWithRetries());
        auto listed = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvIndexBuilder::TEvListResponse>(sender, TDuration::Seconds(30));
        UNIT_ASSERT(listed);
        const auto& list = listed->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(list.GetStatus(), Ydb::StatusIds::SUCCESS, list.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(list.EntriesSize(), 1);
        const auto buildId = list.GetEntries(0).GetId();
        runtime.SendToPipe(Tests::SchemeRoot, sender,
            new NSchemeShard::TEvIndexBuilder::TEvCancelRequest(1, "/Root", buildId), 0, GetPipeConfigWithRetries());
        auto cancelling = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvIndexBuilder::TEvCancelResponse>(sender, TDuration::Seconds(30));
        UNIT_ASSERT(cancelling);
        UNIT_ASSERT_VALUES_EQUAL_C(cancelling->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
            cancelling->Get()->Record.DebugString());
        UNIT_ASSERT_C(altered.Wait(TDuration::Seconds(30)), "scan cancellation waited for the compiler mailbox");
        UNIT_ASSERT(!altered.GetValueSync().IsSuccess());
        CompareYson("[[10;1];[20;2]]", FormatResultSetYson(query("SELECT * FROM Target ORDER BY k;").GetResultSet(0)));

        // Schema completion only queues cancellation to the scan driver. Wait
        // for the actual scan Finish(), whose existing error log follows the
        // direct cancellation of the program shared with the compiler actor.
        const TString buildMarker = TStringBuilder() << "Id: " << buildId << ",";
        const auto scanFinished = [&] {
            const TString captured = actorLogs.Snapshot();
            TStringBuf remaining(captured);
            for (TStringBuf line; remaining.NextTok('\n', line);) {
                if (line.Contains("Scan failed") && line.Contains(buildMarker)) {
                    return true;
                }
            }
            return false;
        };
        const auto finishDeadline = TInstant::Now() + TDuration::Seconds(5);
        while (!scanFinished() && TInstant::Now() < finishDeadline) {
            Sleep(TDuration::MilliSeconds(1));
        }
        UNIT_ASSERT_C(scanFinished(), "scan Finish did not run after cancellation: " << actorLogs.Snapshot());
        runtime.Send(new IEventHandle(barrier->Compiler, sender, new TEvents::TEvPing(), IEventHandle::FlagTrackDelivery));
        barrier->Release.Signal();
        UNIT_ASSERT_C(barrier->Cancelled.WaitT(TDuration::Seconds(5)), "scan Finish did not cancel its in-flight compiler");
        auto stopped = runtime.GrabEdgeEventRethrow<TEvents::TEvUndelivered>(sender, TDuration::Seconds(5));
        UNIT_ASSERT_C(stopped, "cancelled compiler actor did not release its program");
        UNIT_ASSERT_VALUES_EQUAL(stopped->Get()->SourceType, TEvents::TEvPing::EventType);
        UNIT_ASSERT(!barrier->TimedOut);

        // The cancelled scan and its late work cannot upload rows into a new
        // column with the same name. Its expression deliberately differs.
        query("ALTER TABLE Target ADD COLUMN g Int32 GENERATED ALWAYS AS(a+100) STORED;");
        CompareYson("[[1;[110]];[2;[120]]]", FormatResultSetYson(query("SELECT k,g FROM Target ORDER BY k;").GetResultSet(0)));
        query("UPSERT INTO Target(k,a) VALUES(3,30);");
        CompareYson("[[1;[110]];[2;[120]];[3;[130]]]", FormatResultSetYson(query("SELECT k,g FROM Target ORDER BY k;").GetResultSet(0)));
    }
    */
}

} // namespace NKikimr::NKqp
