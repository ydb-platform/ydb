#include <ydb/core/base/appdata.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/mon_alloc/stats.h>
#include <ydb/core/protos/sys_view_types.pb.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/ut_backup_restore_common.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/public/api/protos/ydb_export.pb.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/gbenchmark/benchmark.h>

#include <util/generic/scope.h>
#include <util/string/printf.h>
#include <util/system/hp_timer.h>

#ifdef COUNT_EXPORT_ITEM_ALLOCATIONS
static thread_local ui64 ItemSizedAllocations = 0;

extern "C" void* __real__Znwm(size_t size);
extern "C" void* __wrap__Znwm(size_t size) {
    if (size == sizeof(Ydb::Export::ExportToS3Settings::Item)) {
        ++ItemSizedAllocations;
    }
    return __real__Znwm(size);
}
#endif

namespace {

using namespace NSchemeShardUT_Private;
using NKikimr::NWrappers::NTestHelpers::TS3Mock;

using enum NKikimrSchemeOp::EPathType;

TVector<TString> CreateExportItems(NActors::TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId,
                                   NKikimrSchemeOp::EPathType type, size_t count) {
    constexpr auto dataSource = R"(SourceType: "ObjectStorage" Location: "https://s3.example/bucket" Auth { None {} })";
    if (type == EPathTypeExternalTable) {
        TestCreateExternalDataSource(runtime, ++txId, "/MyRoot", TString(R"(Name: "DataSource" )") + dataSource);
        env.TestWaitNotification(runtime, txId);
    } else if (type == EPathTypeTransfer) {
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "key" Type: "Uint64" } KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", NDescUT::TSimpleTopic(0).GetPrivateProto().DebugString());
        env.TestWaitNotification(runtime, txId);
    } else if (type == EPathTypeView) {
        runtime.GetAppData().FeatureFlags.SetEnableViewExport(true);
    } else if (type == EPathTypeKesus) {
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->BackupControls.S3Controls.EnableKesusExport);
    }

    TVector<TString> items(Reserve(count));
    for (size_t i = 0; i < count; ++i) {
        const size_t id = 1000 + i; // Equal-length paths at every batch size.
        TString name = Sprintf("Item_%zu", id);
        const TString parent = type == EPathTypeSysView ? "/MyRoot/.sys" : "/MyRoot";
        const TString scheme = Sprintf(R"(Name: "%s" )", name.c_str());
        ++txId;
        switch (type) {
            case EPathTypePersQueueGroup: {
                const NDescUT::TSimpleTopic topic(id);
                TestCreatePQGroup(runtime, txId, parent, topic.GetPrivateProto().DebugString());
                name = topic.GetDir();
                break;
            }
            case EPathTypeView:
                TestCreateView(runtime, txId, parent, scheme + R"(QueryText: "SELECT 1")");
                break;
            case EPathTypeSysView:
                TestCreateSysView(runtime, txId, parent, scheme + Sprintf("Type: %d", int(NKikimrSysView::EPartitionStats)));
                break;
            case EPathTypeKesus:
                TestCreateKesus(runtime, txId, parent, scheme + "Config {}");
                break;
            case EPathTypeReplication:
                TestCreateReplication(runtime, txId, parent, scheme + Sprintf(R"(
                    Config {
                        SrcConnectionParams { Endpoint: "localhost:1" Database: "/MyRoot" }
                        Specific { Targets { SrcPath: "/MyRoot/Table" DstPath: "/MyRoot/Replica_%zu" } }
                    }
                )", id));
                break;
            case EPathTypeTransfer:
                TestCreateTransfer(runtime, txId, parent, scheme + R"(
                    Config { TransferSpecific { Target {
                        SrcPath: "/MyRoot/Topic_0" DstPath: "/MyRoot/Table"
                        TransformLambda: "$transform = ($msg) -> { return [<|key: $msg._offset|>]; };$__ydb_transfer_lambda = $transform;"
                    } } }
                )");
                break;
            case EPathTypeExternalDataSource:
                TestCreateExternalDataSource(runtime, txId, parent, scheme + dataSource);
                break;
            case EPathTypeExternalTable:
                TestCreateExternalTable(runtime, txId, parent, scheme + R"(
                    SourceType: "General" DataSourcePath: "/MyRoot/DataSource" Location: "bucket"
                    Columns { Name: "key" Type: "Uint64" }
                )");
                break;
            default:
                Y_ABORT("Unsupported schema object type");
        }
        env.TestWaitNotification(runtime, txId);
        items.push_back(Sprintf(R"(items { source_path: "%s/%s" destination_prefix: "%s" })",
                                parent.c_str(), name.c_str(), name.c_str()));
    }
    return items;
}

void ExportUploaders(benchmark::State& state, NKikimrSchemeOp::EPathType type) {
    const size_t count = state.range(0);
    if (!NKikimr::TAllocState::Get().AllocatedMemory) {
        state.SkipWithError("The allocator does not report live bytes");
        return;
    }
    NKikimr::InitAwsAPI();
    Y_DEFER { NKikimr::ShutdownAwsAPI(); };
    const auto port = NTesting::GetFreePort();
    TS3Mock s3{TS3Mock::TSettings(port)};
    Y_ENSURE(s3.Start());

    for (auto _ : state) {
        NActors::TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .SchemeShardLogPriority(NActors::NLog::PRI_WARN)
            .InitYdbDriver(type == EPathTypeReplication || type == EPathTypeTransfer));
        ui64 txId = 100;
        const auto items = CreateExportItems(runtime, env, txId, type, count);

        size_t registered = 0;
        i64 initialBytes = 0;
        THPTimer timer;
#ifdef COUNT_EXPORT_ITEM_ALLOCATIONS
        ui64 initialAllocations = 0;
#endif
        // The single-threaded runtime registers the entire batch in one SchemeShard
        // transaction. Measure from dispatch of that event through the last registration.
        auto dispatch = runtime.AddObserver([&](NActors::IEventHandle::TPtr&) {
            Y_ENSURE(registered == 0 || registered == count, "Uploaders were registered across multiple events");
            if (!registered) {
                initialBytes = NKikimr::TAllocState::Get().AllocatedMemory;
#ifdef COUNT_EXPORT_ITEM_ALLOCATIONS
                initialAllocations = ItemSizedAllocations;
#endif
                timer.Reset();
            }
        });
        NActors::TTestActorRuntimeBase::TRegistrationObserver previous;
        previous = runtime.SetRegistrationObserverFunc([&](auto& rt, const auto& parent, const auto& actor) {
            previous(rt, parent, actor);
            if (rt.GetActorName(actor).Contains("::TSchemeUploader<") && ++registered == count) {
                const double elapsed = timer.Passed();
                const i64 liveBytes = i64(NKikimr::TAllocState::Get().AllocatedMemory) - initialBytes;
#ifdef COUNT_EXPORT_ITEM_ALLOCATIONS
                state.counters["itemSizedAllocations"] = ItemSizedAllocations - initialAllocations;
#endif
                state.counters["liveBytes"] = liveBytes;
                state.counters["liveBytesPerItem"] = double(liveBytes) / count;
                state.SetIterationTime(elapsed);
            }
        });
        Y_DEFER { runtime.SetRegistrationObserverFunc(previous); };

        TestExport(runtime, ++txId, "/MyRoot", NDescUT::TExportRequest(port, items).GetRequest());
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        Y_ENSURE(registered == count);
    }
}

void BatchSizes(benchmark::Benchmark* bench) {
    bench->ArgName("items")->RangeMultiplier(2)->Range(16, 128)->Iterations(1)->UseManualTime();
}

BENCHMARK_CAPTURE(ExportUploaders, Topics, EPathTypePersQueueGroup)->Apply(BatchSizes);
BENCHMARK_CAPTURE(ExportUploaders, Views, EPathTypeView)->Apply(BatchSizes);
BENCHMARK_CAPTURE(ExportUploaders, SystemViews, EPathTypeSysView)->Apply(BatchSizes);
BENCHMARK_CAPTURE(ExportUploaders, CoordinationNodes, EPathTypeKesus)->Apply(BatchSizes);
BENCHMARK_CAPTURE(ExportUploaders, Replications, EPathTypeReplication)->Apply(BatchSizes);
BENCHMARK_CAPTURE(ExportUploaders, Transfers, EPathTypeTransfer)->Apply(BatchSizes);
BENCHMARK_CAPTURE(ExportUploaders, ExternalDataSources, EPathTypeExternalDataSource)->Apply(BatchSizes);
BENCHMARK_CAPTURE(ExportUploaders, ExternalTables, EPathTypeExternalTable)->Apply(BatchSizes);

} // namespace
