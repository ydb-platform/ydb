#include "ut_olap_enums.h"

#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/local_indexes.h>
#include <ydb/core/tx/schemeshard/ut_helpers/olap_helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/schemeshard_counters.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/scheme_board/events_schemeshard.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/shard_reader.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/arrow_batch_builder.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/library/testlib/helpers.h>
#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>

using namespace NKikimr::NSchemeShard;
using namespace NKikimr;
using namespace NKikimrSchemeOp;
using namespace NSchemeShardUT_Private;

namespace NKikimr {
namespace {

namespace NTypeIds = NScheme::NTypeIds;
using TTypeInfo = NScheme::TTypeInfo;

bool IsSchemeTxCompleted(TTestBasicRuntime& runtime, ui64 txId) {
    const TActorId subscriber = NSchemeShardUT_Private::CreateNotificationSubscriber(runtime, TTestTxConfig::SchemeShard);
    const TActorId sender = runtime.AllocateEdgeActor();
    runtime.Send(new IEventHandle(subscriber, sender, new TEvSchemeShard::TEvNotifyTxCompletion(txId)));

    TAutoPtr<IEventHandle> handle;
    const auto* ev = runtime.GrabEdgeEventIf<TEvSchemeShard::TEvNotifyTxCompletionResult>(
        handle,
        [txId](const TEvSchemeShard::TEvNotifyTxCompletionResult& msg) {
            return msg.Record.GetTxId() == txId;
        },
        TDuration::Zero());
    return ev != nullptr;
}

// A ColumnShard test controller that can pause compaction after every single compaction wave. The shard
// re-schedules compaction as soon as one completes, so once enabled it would normally collapse all portions
// in one go; disabling the Compaction background from inside the completion hook breaks that cascade, letting
// a test run compaction exactly one wave at a time (see StoreStatsSmallBlobsQuotaImpl).
class TPauseAfterCompactionController: public NYDBTest::NColumnShard::TController {
private:
    using TBase = NYDBTest::NColumnShard::TController;

protected:
    bool DoOnWriteIndexComplete(const NOlap::TColumnEngineChanges& change, const ::NKikimr::NColumnShard::TColumnShard& shard) override {
        const bool result = TBase::DoOnWriteIndexComplete(change, shard);
        if (PauseCompactionAfterEachWave && change.TypeString() == "CS::GENERAL") {
            DisableBackground(EBackground::Compaction);
        }
        return result;
    }

public:
    bool PauseCompactionAfterEachWave = false;
};

static const TString defaultStoreSchema = R"(
    Name: "OlapStore"
    ColumnShardCount: 1
    SchemaPresets {
        Name: "default"
        Schema {
            Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
            Columns { Name: "data" Type: "Utf8" }
            KeyColumnNames: "timestamp"
        }
    }
)";

static const TString invalidStoreSchema = R"(
    Name: "OlapStore"
    ColumnShardCount: 1
    SchemaPresets {
        Name: "default"
        Schema {
            Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
            Columns { Name: "data" Type: "Utf8" }
            Columns { Name: "mess age" Type: "Utf8" }
            KeyColumnNames: "timestamp"
        }
    }
)";

static const TString defaultTableName = "ColumnTable";
static const TString defaultTableSchema = R"(
    Name: "ColumnTable"
    ColumnShardCount: 1
    Schema {
        Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
        Columns { Name: "data" Type: "Utf8" }
        KeyColumnNames: "timestamp"
    }
)";

static const TVector<NArrow::NTest::TTestColumn> defaultYdbSchema = {
    NArrow::NTest::TTestColumn("timestamp", TTypeInfo(NTypeIds::Timestamp)).SetNullable(false),
    NArrow::NTest::TTestColumn("data", TTypeInfo(NTypeIds::Utf8) )
};

static const TString tableSchemaFormat = R"(
    Name: "TestTable"
    Schema {
        Columns {
            Name: "Id"
            Type: "Int32"
            NotNull: True
        }
        Columns {
            Name: "%s"
            Type: "Utf8"
        }
        KeyColumnNames: ["Id"]
    }
)";

#define DEBUG_HINT (TStringBuilder() << "at line " << __LINE__)

ui32 MiniKqlRangeSize(const NKikimrMiniKQL::TResult& result) {
    return result.GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize();
}

ui64 MiniKqlSelectUint64(const NKikimrMiniKQL::TResult& result) {
    const auto& opt = result.GetValue().GetStruct(0).GetOptional();
    UNIT_ASSERT(opt.HasOptional());
    return opt.GetOptional().GetStruct(0).GetOptional().GetUint64();
}

ui32 CountTxInFlightV2(TTestBasicRuntime& runtime) {
    const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
        (
            (let range '(
                '('TxId (Null) (Void))
                '('TxPartId (Null) (Void))
            ))
            (let fields '('TxId 'TxPartId))
            (return (AsList
                (SetResult 'Result (SelectRange 'TxInFlightV2 range fields '()))
            ))
        )
    )");
    return MiniKqlRangeSize(result);
}

ui32 CountColumnTablesAlters(TTestBasicRuntime& runtime) {
    const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
        (
            (let range '('('PathId (Null) (Void))))
            (let fields '('PathId))
            (return (AsList
                (SetResult 'Result (SelectRange 'ColumnTablesAlters range fields '()))
            ))
        )
    )");
    return MiniKqlRangeSize(result);
}

ui64 ReadPathLastTxId(TTestBasicRuntime& runtime, ui64 localPathId) {
    const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
        (
            (let key '('('Id (Uint64 '%lu))))
            (let select '('LastTxId))
            (return (AsList
                (SetResult 'Result (SelectRow 'Paths key select))
            ))
        )
    )", localPathId));
    return MiniKqlSelectUint64(result);
}

ui64 ReadShardLastTxId(TTestBasicRuntime& runtime, ui64 localShardIdx) {
    const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
        (
            (let key '('('ShardIdx (Uint64 '%lu))))
            (let select '('LastTxId))
            (return (AsList
                (SetResult 'Result (SelectRow 'Shards key select))
            ))
        )
    )", localShardIdx));
    return MiniKqlSelectUint64(result);
}

TVector<ui64> ReadColumnShardLastTxIds(TTestBasicRuntime& runtime, const TString& path) {
    TVector<ui64> lastTxIds;
    for (const ui64 tabletId : GetColumnShardTabletIds(runtime, path)) {
        const ui64 shardIdx = ResolveLocalShardIdxByTabletId(runtime, tabletId);
        UNIT_ASSERT_VALUES_UNEQUAL_C(shardIdx, 0u, path);
        lastTxIds.push_back(ReadShardLastTxId(runtime, shardIdx));
    }
    return lastTxIds;
}

bool ColumnTableHasColumn(const NKikimrScheme::TEvDescribeSchemeResult& descr, const TString& name) {
    const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
    for (const auto& col : schema.GetColumns()) {
        if (col.GetName() == name) {
            return true;
        }
    }
    return false;
}

THashSet<TString> ColumnTableIndexNames(const NKikimrScheme::TEvDescribeSchemeResult& descr) {
    THashSet<TString> names;
    const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
    for (const auto& idx : schema.GetIndexes()) {
        names.insert(idx.GetName());
    }
    return names;
}

NLs::TCheckFunc LsCheckDiskQuotaExceeded(
    bool expectExceeded = true,
    const TString& debugHint = ""
) {
    return [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
        auto& desc = record.GetPathDescription().GetDomainDescription();
        UNIT_ASSERT_VALUES_EQUAL_C(
            desc.GetDomainState().GetDiskQuotaExceeded(),
            expectExceeded,
            debugHint << ", subdomain's disk space usage:\n" << desc.GetDiskSpaceUsage().DebugString()
        );
    };
}

// A single flag covers both the volume and the count small-blobs quota
bool GetSmallBlobsQuotaExceeded(const NKikimrScheme::TEvDescribeSchemeResult& record) {
    const auto& state = record.GetPathDescription().GetDomainDescription().GetDomainState();
    return state.GetSmallBlobsQuotaExceeded();
}

NLs::TCheckFunc LsCheckSmallBlobsQuotaExceeded(
    bool expectExceeded = true,
    const TString& debugHint = ""
) {
    return [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
        auto& desc = record.GetPathDescription().GetDomainDescription();
        UNIT_ASSERT_VALUES_EQUAL_C(
            GetSmallBlobsQuotaExceeded(record),
            expectExceeded,
            debugHint << ", subdomain's disk space usage:\n" << desc.GetDiskSpaceUsage().DebugString()
        );
    };
}

void CheckSmallBlobsQuotaExceedance(TTestActorRuntime& runtime,
                                    ui64 schemeShard,
                                    const TString& pathToSubdomain,
                                    bool expectExceeded,
                                    const TString& debugHint = ""
) {
    TestDescribeResult(DescribePath(runtime, schemeShard, pathToSubdomain), {
        LsCheckSmallBlobsQuotaExceeded(expectExceeded, debugHint)
    });
}

void CheckQuotaExceedance(TTestActorRuntime& runtime,
                          ui64 schemeShard,
                          const TString& pathToSubdomain,
                          bool expectExceeded,
                          const TString& debugHint = ""
) {
    TestDescribeResult(DescribePath(runtime, schemeShard, pathToSubdomain), {
        LsCheckDiskQuotaExceeded(expectExceeded, debugHint)
    });
}

NKikimrTxDataShard::TEvPeriodicTableStats WaitTableStats(TTestActorRuntime& runtime, ui64 columnShardId, ui64 minPartCount = 0) {
    NKikimrTxDataShard::TEvPeriodicTableStats stats;
    bool captured = false;

    auto observer = runtime.AddObserver<TEvDataShard::TEvPeriodicTableStats>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetDatashardId() == columnShardId && record.GetTableStats().GetPartCount() >= minPartCount) {
                stats = record;
                captured = true;
            }
        }
    );

    for (int i = 0; i < 30 && !captured; ++i) {
        runtime.SimulateSleep(TDuration::Seconds(1));
        TDispatchOptions options;
        options.CustomFinalCondition = [&]() { return captured; };
        runtime.DispatchEvents(options, TDuration::Seconds(1));
    }

    observer.Remove();

    UNIT_ASSERT(captured);

    return stats;
}

// Drives a ColumnShard subdomain past one of its small-blobs quotas and back, verifying that writes are
// rejected while the quota is exceeded and accepted again once compaction + cleanup bring the usage back down.
// checkCount picks which quota to exercise: the count quota when true, the volume quota when false.
void StoreStatsSmallBlobsQuotaImpl(bool checkCount) {
    TTestBasicRuntime runtime;

    TTestEnvOptions opts;
    // Report partition stats to SchemeShard without batching, so the small-blobs usage (and hence the
    // "quota exceeded" flag) is published promptly instead of after a batch timeout
    opts.DisableStatsBatching(true);
    opts.EnablePersistentPartitionStats(true);

    TTestEnv env(runtime, opts);
    runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);
    runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD_COMPACTION, NActors::NLog::PRI_DEBUG);
    // The optimizer's add path classifies a portion as compactable only once the *real* wall clock
    // (TInstant::Now() inside the optimizer) has passed the portion's snapshot time, but the snapshot is
    // stamped with the runtime's *virtual* clock. SimulateSleep advances the virtual clock far faster than
    // the real clock, so fresh portions would look like they are timestamped in the future and never become
    // compaction-eligible. Starting the virtual clock well behind wall-clock now() keeps portion snapshots
    // safely in the (real) past for the whole test.
    runtime.UpdateCurrentTime(TInstant::Now() - TDuration::Seconds(600));

    auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<TPauseAfterCompactionController>();
    // Keep compaction off until the quota is exceeded, so each write accumulates as its own small portion.
    csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
    csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
    // Keep the cleanup floor close to the plan step so compaction-replaced portions become collectable ~1s
    // after they are replaced (see the recovery loop below).
    csController->SetOverrideMaxReadStaleness(TDuration::Seconds(1));

    auto& appData = runtime.GetAppData();
    appData.FeatureFlags.SetEnableSmallBlobsQuotaEnforcement(true);

    // Each identical upsert batch lands as one small portion contributing ~perPortionBytes of small-blobs
    // volume and 1 to the small-blobs count (every blob is "small", see the 1 GB threshold below).
    const ui64 perPortionBytes = 1'225'216;
    // Place the hard quota at hardPortions worth of small blobs and use a wide hysteresis band (soft = half
    // of hard). The wide band plus a gradual, one-portion-at-a-time reduction (see CompactionMemoryLimit
    // below) makes usage clearly step through the soft..hard band both on the way up and on the way down, so
    // all four hysteresis transitions are observable.
    const ui64 hardPortions = 20;
    const double softRatio = 0.5;

    auto* smallBlobsQuota = &appData.SmallBlobsQuotaConfig;
    smallBlobsQuota->SetSoftRatio(softRatio);
    // Treat every blob as "small" (1 GB threshold) so all written data counts toward the small-blobs quotas.
    smallBlobsQuota->SetSmallBlobSizeThresholdBytes(1'000'000'000);
    // Both quotas scale as (diskHardQuota / 10TiB) * per10TiB, and the 1 GiB disk hard quota set below makes
    // that factor exactly 1/10240, so per10TiB = X * 10240 yields a hard quota of exactly X. We set count
    // and volume so both are crossed by the *same* number of portions (hardPortions); the quota not under
    // test is disabled (per10TiB = 0, i.e. unlimited) so exactly one limit is exercised.
    if (checkCount) {
        smallBlobsQuota->SetCountPer10TiB(hardPortions * 10240);
        smallBlobsQuota->SetVolumeBytesPer10TiB(0);
    } else {
        smallBlobsQuota->SetCountPer10TiB(0);
        smallBlobsQuota->SetVolumeBytesPer10TiB(hardPortions * perPortionBytes * 10240);
    }

    // The reported small-blobs usage that SchemeShard compares to the quotas above, in the same units.
    const ui64 hardQuota = checkCount ? hardPortions : hardPortions * perPortionBytes;
    const ui64 softQuota = static_cast<ui64>(hardQuota * softRatio);

    // Throttle compaction to a couple of input portions per task (the optimizer always merges at least 2).
    // Recovery then collapses the written portions a few at a time - lowering the active small-blobs usage in
    // small steps - instead of merging everything in a single task. That gradual descent, combined with the
    // wide soft..hard band, is what lets usage be observed inside the band on the way down (transition 3).
    appData.ColumnShardConfig.SetCompactionMemoryLimit(1);

    // Use the local scan-snapshot guard (not the registry one) so the cleanup floor is simply
    // GetOutdatedStep() - MaxReadStaleness, i.e. it tracks the plan step directly. The registry guard's
    // default window is ~60s wide and ignores MaxReadStaleness, which is much harder to drive here.
    appData.FeatureFlags.SetEnableSnapshotsLocking(false);

    // apply config via reboot
    TActorId sender = runtime.AllocateEdgeActor();
    GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

    // Disk hard quota of 1 GiB - large enough that it is never approached here (the write burst peaks at a
    // few tens of MB), so this test exercises only the small-blobs quota. 1 GiB also makes the small-blobs
    // quota scaling above exact (1 GiB / 10 TiB = 1/10240).
    constexpr const char* databaseDescription = R"(
        DatabaseQuotas {
            data_size_hard_quota: 1073741824
            data_size_soft_quota: 1000000000
        }
    )";

    ui64 txId = 100;

    TestCreateSubDomain(runtime, ++txId,  "/MyRoot", TStringBuilder() << R"(
            Name: "SomeDatabase"
        )" << databaseDescription
    );

    const TString& olapSchema = defaultStoreSchema;

    const auto expectedStorePathId = GetNextLocalPathId(runtime, txId);
    TestCreateOlapStore(runtime, ++txId, "/MyRoot/SomeDatabase", olapSchema);
    env.TestWaitNotification(runtime, txId);

    TestLs(runtime, "/MyRoot/SomeDatabase/OlapStore", false, NLs::PathExist);
    TestLsPathId(runtime, expectedStorePathId, NLs::PathStringEqual("/MyRoot/SomeDatabase/OlapStore"));

    TString tableSchema = R"(
        Name: "ColumnTable"
        ColumnShardCount: 1
    )";

    const auto expectedTablePathId = GetNextLocalPathId(runtime, txId);
    TestCreateColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase/OlapStore", tableSchema);
    env.TestWaitNotification(runtime, txId);

    ui64 pathId = 0;
    ui64 shardId = 0;
    NTxUT::TPlanStep planStep;
    auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
        auto& self = record.GetPathDescription().GetSelf();
        pathId = self.GetPathId();
        txId = self.GetCreateTxId() + 1;
        planStep = NTxUT::TPlanStep{self.GetCreateStep()};
        auto& sharding = record.GetPathDescription().GetColumnTableDescription().GetSharding();
        UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
        shardId = sharding.GetColumnShards()[0];
        UNIT_ASSERT_VALUES_EQUAL(record.GetPath(), "/MyRoot/SomeDatabase/OlapStore/ColumnTable");
    };

    TestLsPathId(runtime, expectedTablePathId, checkFn);
    UNIT_ASSERT(shardId);
    UNIT_ASSERT(pathId);
    UNIT_ASSERT(planStep.Val());

    CheckSmallBlobsQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", false, DEBUG_HINT);

    ui64 writeId = 0;
    const ui32 rowsInBatch = 100000;
    const TString data = NTxUT::MakeTestBlob({0, rowsInBatch}, defaultYdbSchema, {}, {"timestamp"});

    // Follow the exact small-blobs usage the shard reports to SchemeShard - this is the value the quota
    // check compares against the hard/soft quotas, so it lets us pin down which side of the band we are on.
    ui64 reportedSmallBlobsCount = 0;
    ui64 reportedSmallBlobsVolume = 0;
    auto statsObserver = runtime.AddObserver<TEvDataShard::TEvPeriodicTableStats>([&](const auto& ev) {
        const auto& record = ev->Get()->Record;
        if (record.GetDatashardId() == shardId) {
            reportedSmallBlobsCount = record.GetTableStats().GetSmallBlobsCount();
            reportedSmallBlobsVolume = record.GetTableStats().GetSmallBlobsVolumeBytes();
        }
    });
    const auto usage = [&]() { return checkCount ? reportedSmallBlobsCount : reportedSmallBlobsVolume; };
    const auto inBand = [&](const ui64 u) { return softQuota <= u && u <= hardQuota; };

    // The quota uses hysteresis: the "exceeded" flag is raised only when usage rises strictly above the hard
    // quota, and cleared only when usage falls strictly below the soft quota; inside the [soft, hard] band it
    // keeps its previous value. We walk usage up across the band and then back down across it, checking all
    // four transitions:
    //   (1) usage reaches the band on the way up           -> still not blocked
    //   (2) usage rises above the hard quota               -> blocked
    //   (3) usage falls back into the band on the way down  -> still blocked
    //   (4) usage falls below the soft quota               -> unblocked

    // Phase up. Write identical upsert batches - each lands as its own small portion (compaction is still
    // off) - until SchemeShard reports the quota exceeded. The "exceeded" flag travels back through
    // SchemeShard asynchronously, so it flips a few batches after the limit is actually crossed; we submit a
    // batch only while it still reads "not exceeded", so every batch issued here is expected to succeed.
    bool sawBandNotBlockedGoingUp = false;
    int batches = 0;
    while (!GetSmallBlobsQuotaExceeded(DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase"))) {
        UNIT_ASSERT_C(++batches <= 100, "small-blobs quota was never exceeded; " << DEBUG_HINT);
        std::vector<ui64> writeIds;
        ++txId;
        UNIT_ASSERT_C(
            NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId),
            DEBUG_HINT);
        planStep = NTxUT::ProposeCommit(runtime, sender, shardId, txId, writeIds, txId);
        NTxUT::PlanCommit(runtime, sender, shardId, planStep, {txId});
        runtime.SimulateSleep(TDuration::Seconds(1));   // let the stats and the quota flag propagate
        // (1) Usage is rising, so SchemeShard's view lags below the shard's: whenever the shard is already in
        // the band, SchemeShard still sees "not exceeded". Catching such a sample proves reaching the soft
        // quota does not block writes.
        if (inBand(usage())) {
            sawBandNotBlockedGoingUp = true;
        }
    }
    // (2) Above the hard quota -> blocked.
    CheckSmallBlobsQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", true, DEBUG_HINT);
    UNIT_ASSERT_C(sawBandNotBlockedGoingUp, "usage never observed inside the soft..hard band while unblocked; " << DEBUG_HINT);

    // The quota calibration above (perPortionBytes -> VolumeBytesPer10TiB and the hard/soft volume quotas) assumes
    // each identical batch produces a portion of ~perPortionBytes of small blobs. Cross-check that assumption
    // against what the shard actually reports (volume / count == per-portion volume, independent of which quota is
    // under test) so that a change in Arrow serialization/encoding fails here with a clear message instead of
    // silently miscalibrating the test into a hang or premature exit.
    UNIT_ASSERT_C(reportedSmallBlobsCount > 0, DEBUG_HINT);
    const ui64 actualPerPortionBytes = reportedSmallBlobsVolume / reportedSmallBlobsCount;
    UNIT_ASSERT_C(actualPerPortionBytes > perPortionBytes * 0.9 && actualPerPortionBytes < perPortionBytes * 1.1,
        "per-portion small-blobs volume " << actualPerPortionBytes << " deviates >10% from the hardcoded perPortionBytes "
            << perPortionBytes << "; update the constant (and the quota calibration); " << DEBUG_HINT);

    {   // With the quota exceeded, a further write must be refused. The shard does not reject it outright - it
        // throttles it by holding the request in its write queue (the same way it handles the local
        // BadPortions/compaction overload) and only fails it with OVERLOADED once the request timeout elapses. We
        // pass a short timeout so the blocked write fails fast instead of waiting in the queue indefinitely.
        std::vector<ui64> writeIds;
        ++txId;
        YDB_LOG_VERIFY(!NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds,
            NEvWrite::EModificationType::Upsert, txId, TDuration::Seconds(1)));
        NTxUT::ProposeCommitFail(runtime, sender, shardId, txId, writeIds, txId);
    }

    {   // Enforcement is gated by EnableSmallBlobsQuotaEnforcement. With the flag off, the very same write must go
        // through even though the quota is still exceeded (the shard simply stops consulting the quota). We restore
        // the flag right after so the rest of the test keeps exercising enforcement.
        runtime.GetAppData().FeatureFlags.SetEnableSmallBlobsQuotaEnforcement(false);
        std::vector<ui64> writeIds;
        ++txId;
        UNIT_ASSERT_C(NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds,
                          NEvWrite::EModificationType::Upsert, txId),
            "write must be accepted while enforcement is disabled; " << DEBUG_HINT);
        planStep = NTxUT::ProposeCommit(runtime, sender, shardId, txId, writeIds, txId);
        NTxUT::PlanCommit(runtime, sender, shardId, planStep, {txId});
        runtime.GetAppData().FeatureFlags.SetEnableSmallBlobsQuotaEnforcement(true);
    }

    {   // Persistence across restarts. The "exceeded" flags live in the SubDomains table (SchemeShard) and in the
        // shard's local state, so neither a SchemeShard nor a ColumnShard restart may silently reset them - writes
        // must stay blocked. Restart SchemeShard first and confirm it reloaded the persisted flag...
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);
        CheckSmallBlobsQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", true, DEBUG_HINT);

        // ...then restart the ColumnShard and confirm it reloaded its persisted flag and still refuses writes.
        GracefulRestartTablet(runtime, shardId, sender);
        std::vector<ui64> writeIds;
        ++txId;
        YDB_LOG_VERIFY(!NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds,
            NEvWrite::EModificationType::Upsert, txId, TDuration::Seconds(1)));
        NTxUT::ProposeCommitFail(runtime, sender, shardId, txId, writeIds, txId);
    }

    // Phase down. Compaction (throttled to a couple of portions per task) merges the tiny upsert portions a
    // few at a time and marks the originals for removal; background cleanup then physically drops those
    // replaced portions and GC frees their blobs, lowering the active small-blobs usage in small steps.
    //
    // We must observe a *settled* usage that lies inside the band: while a wave is in flight the shard reports
    // the blobs still pending deletion on top of the active portions, which briefly inflates the usage far
    // above the band. So we step one wave at a time - re-enable compaction for a single wave (the controller
    // disables it again as soon as that wave completes), then let cleanup + GC fully drain - and only then
    // sample. That gives a clean, monotonically decreasing active-portion usage that lands inside the band.
    const auto tick = [&]() {
        NTxUT::AdvanceMediatorTime(runtime, sender, runtime.GetCurrentTime().MilliSeconds());
        NTxUT::Wakeup(runtime, sender, shardId);
        runtime.SimulateSleep(TDuration::Seconds(1));
    };
    // The controller disables compaction again after each compaction wave, so re-enabling it lets exactly one
    // throttled wave (~2 portions -> 1) run per loop iteration; cleanup + GC then drain in the settle ticks.
    csController->PauseCompactionAfterEachWave = true;
    bool sawBandStillBlockedGoingDown = false;
    bool recovered = false;
    for (int i = 0; i < 60 && !recovered; ++i) {
        // One throttled compaction wave...
        csController->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        tick();
        // ...then let cleanup + GC drain so the reported usage reflects only the active portions again.
        for (int j = 0; j < 5; ++j) {
            tick();
        }
        const bool exceeded = GetSmallBlobsQuotaExceeded(DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase"));
        // (3) Usage is back inside the band but not yet below the soft quota -> still blocked.
        if (exceeded && inBand(usage())) {
            sawBandStillBlockedGoingDown = true;
        }
        recovered = !exceeded;
    }
    // (4) Below the soft quota -> unblocked.
    UNIT_ASSERT_C(recovered, DEBUG_HINT);
    CheckSmallBlobsQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", false, DEBUG_HINT);
    UNIT_ASSERT_C(sawBandStillBlockedGoingDown, "usage never observed inside the soft..hard band while blocked; " << DEBUG_HINT);

    {   // Quota recovered - writes should be accepted again
        std::vector<ui64> writeIds;
        ++txId;
        bool writeResult =
            NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId);
        UNIT_ASSERT_C(writeResult, DEBUG_HINT);
        planStep = NTxUT::ProposeCommit(runtime, sender, shardId, txId, writeIds, txId);
        TSet<ui64> txIds = { txId };
        NTxUT::PlanCommit(runtime, sender, shardId, planStep, txIds);
    }

    statsObserver.Remove();
}

}}

Y_UNIT_TEST_SUITE(TOlap) {
    Y_UNIT_TEST(DefaultValueRequiresFlags) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableCsDefaultValues(false));
        runtime.GetAppData().FeatureFlags.SetEnableSparsedColumns(false);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);
        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);

        const TString column = R"({ Name: "value" Type: "Uint32" DefaultValue { Scalar { Uint32: 5 } } })";
        const TString schema = TStringBuilder() << R"(
            Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
            KeyColumnNames: "timestamp"
            Columns )" << column;
        const TExpectedResult rejected(NKikimrScheme::StatusSchemeError, "Default values for column tables are disabled");

        auto tryAll = [&](const TString& suffix, const TVector<TExpectedResult>& expected) {
            TestCreateColumnTable(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"DefTable" << suffix << "\" ColumnShardCount: 1 Schema { " << schema << " }", expected);
            env.TestWaitNotification(runtime, txId);
            TestCreateOlapStore(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"DefStore" << suffix << "\" ColumnShardCount: 1 SchemaPresets { Name: \"default\" Schema { "
                    << schema << " } }", expected);
            env.TestWaitNotification(runtime, txId);
            TestAlterColumnTable(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"ColumnTable\" AlterSchema { AddColumns { Name: \"value" << suffix
                    << "\" Type: \"Uint32\" DefaultValue { Scalar { Uint32: 5 } } } }", expected);
            env.TestWaitNotification(runtime, txId);
        };

        tryAll("Off", {rejected});
        TestLs(runtime, "/MyRoot/DefTableOff", false, NLs::PathNotExist);
        TestLs(runtime, "/MyRoot/DefStoreOff", false, NLs::PathNotExist);

        runtime.GetAppData().FeatureFlags.SetEnableCsDefaultValues(true);
        tryAll("Cs", {NKikimrScheme::StatusAccepted});

        runtime.GetAppData().FeatureFlags.SetEnableCsDefaultValues(false);
        runtime.GetAppData().FeatureFlags.SetEnableSparsedColumns(true);
        tryAll("Sparsed", {NKikimrScheme::StatusAccepted});
    }

    Y_UNIT_TEST(SetAndDropDefaultRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableCsDefaultValues(true));
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { AlterColumns { Name: "data" DefaultScalar { Scalar { String: "a" } } DropDefault: true } }
        )", {{NKikimrScheme::StatusSchemeError, "Cannot set and drop default value of column 'data' in one request"}});
    }

    Y_UNIT_TEST(InvalidEncodedDefaultsRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableCsDefaultValues(true));
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);
        const TExpectedResult rejected(NKikimrScheme::StatusSchemeError, "Invalid JsonDocument default");
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { AddColumns { Name: "doc" Type: "JsonDocument" DefaultValue { Scalar { Bytes: "" } } } }
        )", {rejected});
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { AddColumns { Name: "doc" Type: "JsonDocument" } }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { AlterColumns { Name: "doc" DefaultScalar { Scalar { Bytes: "" } } } }
        )", {rejected});
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { AddColumns { Name: "text" Type: "Utf8" DefaultValue { Scalar { String: "\xff" } } } }
        )", {{NKikimrScheme::StatusSchemeError, "Invalid Utf8 default"}});
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { AddColumns { Name: "day" Type: "Date" DefaultValue { Scalar { Uint16: 65000 } } } }
        )", {{NKikimrScheme::StatusSchemeError, "Invalid Date default"}});
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { AddColumns { Name: "id" Type: "Uuid" DefaultValue { Scalar { Bytes: "abc" } } } }
        )", {{NKikimrScheme::StatusSchemeError, "does not match column type Uuid"}});
    }

    Y_UNIT_TEST(TtlOnDefaultColumnRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableCsDefaultValues(true));
        ui64 txId = 100;

        const TString ttl = R"(TtlSettings { Enabled { ColumnName: "ts" ExpireAfterSeconds: 300 ColumnUnit: UNIT_SECONDS } })";
        const auto schema = [](const TString& name, const TString& tsDefault) {
            return TStringBuilder() << R"(
                Name: ")" << name << R"("
                ColumnShardCount: 1
                Schema {
                    Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                    Columns { Id: 2 Name: "ts" Type: "Uint64" )" << tsDefault << R"( }
                    KeyColumnNames: "id"
                    Indexes {
                        Id: 3 Name: "ttl_max" ClassName: "MIN_MAX"
                        StorageId: "__LOCAL_METADATA" InheritPortionStorage: false
                        MinMaxIndex { ColumnId: 2 }
                    }
                }
            )";
        };
        const TString withDefault = "DefaultValue { Scalar { Uint64: 5 } }";
        const TExpectedResult rejected(NKikimrScheme::StatusSchemeError, "Default value is not supported for the TTL column");

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", schema("CreateTtl", withDefault) + ttl, {rejected});
        TestLs(runtime, "/MyRoot/CreateTtl", false, NLs::PathNotExist);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", schema("AlterTtl", withDefault));
        env.TestWaitNotification(runtime, txId);
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(Name: "AlterTtl" Alter)" + ttl, {rejected});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", schema("SetDefault", "") + ttl);
        env.TestWaitNotification(runtime, txId);
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "SetDefault"
            AlterSchema { AlterColumns { Name: "ts" DefaultScalar { Scalar { Uint64: 5 } } } }
        )", {rejected});
    }

    Y_UNIT_TEST_FLAG(PgTypesRejected, EnableTablePgTypes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableTablePgTypes(EnableTablePgTypes));
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);
        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        for (const TString type : {"pgint2", "pgint4", "pgint8", "pgfloat4", "pgfloat8", "pgtext", "pgbool"}) {
            const TString column = TStringBuilder() << "{ Name: \"value\" Type: \"" << type << "\" }";
            const TString schema = TStringBuilder() << R"(
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                KeyColumnNames: "timestamp"
                Columns )" << column;
            const TExpectedResult rejected(NKikimrScheme::StatusSchemeError,
                TStringBuilder() << "Type '" << type << "' specified for column 'value' is not supported for column tables");

            TestCreateColumnTable(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"PgTable\" ColumnShardCount: 1 Schema { " << schema << " }", {rejected});
            TestCreateOlapStore(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"PgStore\" ColumnShardCount: 1 SchemaPresets { Name: \"default\" Schema { "
                    << schema << " } }", {rejected});
            TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore",
                TStringBuilder() << R"(Name: "PgTable" ColumnShardCount: 1 Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    KeyColumnNames: "timestamp"
                    Columns { Name: "data" Type: ")" << type << "\" } }",
                {{NKikimrScheme::StatusSchemeError, TStringBuilder() << "Type '" << type
                    << "' specified for column 'data' is not supported for column tables"}});
            TestAlterColumnTable(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"ColumnTable\" AlterSchema { AddColumns " << column << " }", {rejected});
            TestAlterOlapStore(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"OlapStore\" AlterSchemaPresets { Name: \"default\" AlterSchema { AddColumns "
                    << column << " } }", {rejected});
        }

        TestLs(runtime, "/MyRoot/PgTable", false, NLs::PathNotExist);
        TestLs(runtime, "/MyRoot/PgStore", false, NLs::PathNotExist);

        // Rejected additions must not prevent subsequent valid schema changes.
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { AddColumns { Name: "value" Type: "Int32" } }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema { AddColumns { Name: "value" Type: "Int32" } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST_FLAG(InFlightPgColumnAlterSurvivesReboot, EnableTablePgTypes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableTablePgTypes(EnableTablePgTypes));
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);
        const ui64 localPathId = DescribePath(runtime, "/MyRoot/ColumnTable").GetPathId();

        TBlockEvents<TEvColumnShard::TEvProposeTransaction> proposals(runtime);
        const ui64 alterTxId = ++txId;
        AsyncAlterColumnTable(runtime, alterTxId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { AddColumns { Name: "value" Type: "Int32" } }
        )");
        runtime.WaitFor("alter proposal blocked", [&]() { return !proposals.empty(); });
        const ui64 staleGeneration = proposals.front()->Get()->Record.GetSeqNo().GetGeneration();

        const auto selected = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
            (
                (let key '('('PathId (Uint64 '%lu))))
                (let select '('AlterBody 'Description))
                (return (AsList
                    (SetResult 'Result (SelectRow 'ColumnTablesAlters key select))
                ))
            )
        )", localPathId));
        const auto& row = selected.GetValue().GetStruct(0).GetOptional();
        UNIT_ASSERT_C(row.HasOptional(), "the in-flight ALTER must be persisted");
        UNIT_ASSERT(row.GetOptional().GetStruct(0).HasOptional());
        UNIT_ASSERT(row.GetOptional().GetStruct(1).HasOptional());
        NKikimrSchemeOp::TAlterColumnTable alterBody;
        UNIT_ASSERT(alterBody.ParseFromString(row.GetOptional().GetStruct(0).GetOptional().GetBytes()));
        NKikimrSchemeOp::TColumnTableDescription description;
        UNIT_ASSERT(description.ParseFromString(row.GetOptional().GetStruct(1).GetOptional().GetBytes()));

        const auto pgType = NScheme::ProtoColumnTypeFromTypeInfoMod(NScheme::TTypeInfo(NPg::TypeDescFromPgTypeName("pgint4")), "");
        UNIT_ASSERT_VALUES_EQUAL(alterBody.GetAlterSchema().AddColumnsSize(), 1);
        auto* added = alterBody.MutableAlterSchema()->MutableAddColumns(0);
        added->SetType("pgint4");
        added->ClearTypeId();
        added->ClearTypeInfo();
        bool described = false;
        for (auto& column : *description.MutableSchema()->MutableColumns()) {
            if (column.GetName() == "value") {
                column.SetType("pgint4");
                column.SetTypeId(pgType.TypeId);
                UNIT_ASSERT(pgType.TypeInfo);
                *column.MutableTypeInfo() = *pgType.TypeInfo;
                described = true;
            }
        }
        UNIT_ASSERT(described);

        auto escape = [](const google::protobuf::Message& proto) {
            TString serialized;
            UNIT_ASSERT(proto.SerializeToString(&serialized));
            TStringStream escaped;
            NYql::EscapeArbitraryAtom(serialized, '"', &escaped);
            return escaped.Str();
        };
        LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
            (
                (let key '('('PathId (Uint64 '%lu))))
                (let row '('('AlterBody (String '%s)) '('Description (String '%s))))
                (return (AsList (UpdateRow 'ColumnTablesAlters key row)))
            )
        )", localPathId, escape(alterBody).c_str(), escape(description).c_str()));

        auto isRestored = [&](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetTxId() == alterTxId && record.GetSeqNo().GetGeneration() > staleGeneration;
        };
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("proposal after reboot", [&]() { return std::any_of(proposals.begin(), proposals.end(), isRestored); });
        std::erase_if(proposals, [&](const auto& ev) { return !isRestored(ev); });
        for (const auto& ev : proposals) {
            NKikimrTxColumnShard::TSchemaTxBody txBody;
            UNIT_ASSERT(txBody.ParseFromString(ev->Get()->Record.GetTxBody()));
            bool proposed = false;
            for (const auto& column : txBody.GetAlterTable().GetSchema().GetColumns()) {
                if (column.GetName() == "value") {
                    UNIT_ASSERT_VALUES_EQUAL(column.GetType(), "pgint4");
                    proposed = true;
                }
            }
            UNIT_ASSERT(proposed);
        }
        proposals.Stop().Unblock();

        env.TestWaitNotification(runtime, alterTxId);
        const auto checkSchema = [&]() {
            const auto table = DescribePath(runtime, "/MyRoot/ColumnTable").GetPathDescription().GetColumnTableDescription();
            UNIT_ASSERT_VALUES_EQUAL(table.GetSchema().ColumnsSize(), 3);
            bool found = false;
            for (const auto& column : table.GetSchema().GetColumns()) {
                if (column.GetName() == "value") {
                    UNIT_ASSERT_VALUES_EQUAL(column.GetType(), "pgint4");
                    UNIT_ASSERT_VALUES_EQUAL(column.GetTypeId(), pgType.TypeId);
                    UNIT_ASSERT_VALUES_EQUAL(column.GetTypeInfo().GetPgTypeId(), pgType.TypeInfo->GetPgTypeId());
                    found = true;
                }
            }
            UNIT_ASSERT(found);
        };
        checkSchema();

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { AddColumns { Name: "new_value" Type: "pgint4" } }
        )", {{NKikimrScheme::StatusSchemeError,
            "Type 'pgint4' specified for column 'new_value' is not supported for column tables"}});

        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        checkSchema();
    }

    Y_UNIT_TEST(CreateStore) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const TString& olapSchema = defaultStoreSchema;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", olapSchema);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore", false, NLs::PathExist);

        TString olapSchema1 = R"(
            Name: "OlapStore1"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "data" Type: "Utf8" }
                    KeyColumnNames: "timestamp"
                }
            }
        )";

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", olapSchema1, {NKikimrScheme::StatusAccepted});
    }

    Y_UNIT_TEST(CreateStoreWithDirs) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "DirA/DirB/OlapStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "data" Type: "Utf8" }
                    KeyColumnNames: "timestamp"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/DirA/DirB/OlapStore", false, NLs::PathExist);
    }

    Y_UNIT_TEST(CreateTableWithNullableKeysNotAllowed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto& appData = runtime.GetAppData();
        appData.ColumnShardConfig.SetAllowNullableColumnsInPK(false);

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "MyStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "key1" Type: "Uint32" }
                    Columns { Name: "data" Type: "Utf8" }
                    KeyColumnNames: [ "timestamp", "key1" ]
                }
            }
        )", {NKikimrScheme::StatusSchemeError});
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CreateTableWithNullableKeys) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto& appData = runtime.GetAppData();
        appData.ColumnShardConfig.SetAllowNullableColumnsInPK(true);

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "MyStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "key1" Type: "Uint32" }
                    Columns { Name: "data" Type: "Utf8" }
                    KeyColumnNames: [ "timestamp", "key1" ]
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyStore", false, NLs::PathExist);

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir", false, NLs::PathExist);

        const auto expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", R"(
            Name: "MyTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "key1" Type: "Uint32" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: [ "timestamp", "key1" ]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLsPathId(runtime, expectedTablePathId, NLs::PathStringEqual("/MyRoot/MyDir/MyTable"));

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "MyTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir/MyTable", false, NLs::PathNotExist);
        TestLsPathId(runtime, expectedTablePathId, NLs::PathStringEqual(""));
    }

    Y_UNIT_TEST(MultiColumnStatistics) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const auto describe = [&] {
            return DescribePrivatePath(runtime, "/MyRoot/ColumnTable").GetPathDescription().GetColumnTableDescription();
        };
        auto checkMultiColumnStatistics = [&](const TSet<TString>& expectedNames) {
            const auto tableDesc = describe();
            THashMap<TString, ui32> columnIds;
            for (const auto& column : tableDesc.GetSchema().GetColumns()) {
                columnIds.emplace(column.GetName(), column.GetId());
            }
            TSet<TString> names;
            for (const auto& stat : tableDesc.GetMultiColumnStatistics()) {
                names.insert(stat.GetName());
                // column names must be resolved to ids on persist
                UNIT_ASSERT_VALUES_EQUAL(stat.ColumnNamesSize(), stat.ColumnIdsSize());
                UNIT_ASSERT(stat.ColumnNamesSize() > 0);
                for (size_t i = 0; i < stat.ColumnNamesSize(); ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(stat.GetColumnIds(i), columnIds.at(stat.GetColumnNames(i)));
                }
                UNIT_ASSERT(stat.TypesSize() > 0);
                for (const auto type : stat.GetTypes()) {
                    UNIT_ASSERT_EQUAL(
                        static_cast<NKikimrSchemeOp::EMultiColumnStatisticsType>(type),
                        NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(names, expectedNames);
        };

        auto checkStatisticsColumns = [&](const TString& statName, const TVector<TString>& expectedColumns) {
            const auto tableDesc = describe();
            for (const auto& stat : tableDesc.GetMultiColumnStatistics()) {
                if (stat.GetName() != statName) {
                    continue;
                }
                TVector<TString> columns(stat.GetColumnNames().begin(), stat.GetColumnNames().end());
                UNIT_ASSERT_VALUES_EQUAL(columns, expectedColumns);
                return;
            }
            UNIT_FAIL("MultiColumnStatistics '" << statName << "' not found");
        };

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "key1" Type: "Uint32" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: [ "timestamp" ]
            }
            MultiColumnStatistics { Name: "s1" ColumnNames: "key1" ColumnNames: "data" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);
        checkMultiColumnStatistics({"s1"});

        // MultiColumnStatistics must survive a SchemeShard restart (persist -> load round-trip).
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        checkMultiColumnStatistics({"s1"});

        // ADD STATISTICS
        // A stats-only alter updates SchemeShard-local state without a shard round-trip,
        // but waits for schema publication before notifying completion.
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            UpsertMultiColumnStatistics { Name: "s2" ColumnNames: "data" Types: COUNT_MIN_SKETCH }
        )", {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);
        checkMultiColumnStatistics({"s1", "s2"});

        // DROP STATISTICS
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            DropMultiColumnStatistics: "s2"
        )", {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);
        checkMultiColumnStatistics({"s1"});

        // Validation: referencing an unknown column must fail.
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            UpsertMultiColumnStatistics { Name: "bad" ColumnNames: "missing" Types: COUNT_MIN_SKETCH }
        )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        // True upsert: re-adding an existing name overwrites its definition instead of failing.
        checkStatisticsColumns("s1", {"key1", "data"});
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            UpsertMultiColumnStatistics { Name: "s1" ColumnNames: "data" Types: COUNT_MIN_SKETCH }
            UpsertMultiColumnStatistics { Name: "dependent" ColumnNames: "key1" ColumnNames: "data" Types: COUNT_MIN_SKETCH }
            UpsertMultiColumnStatistics { Name: "retained" ColumnNames: "timestamp" Types: COUNT_MIN_SKETCH }
        )", {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);
        checkMultiColumnStatistics({"s1", "dependent", "retained"});
        checkStatisticsColumns("s1", {"data"});

        const auto before = describe().SerializeAsString();
        const auto localId = DescribePath(runtime, "/MyRoot/ColumnTable").GetPathId();
        for (const auto& field : TVector<TString>{
                "ReplicationConfig { Mode: REPLICATION_MODE_READ_ONLY }", "Id_Deprecated: 999",
                TStringBuilder() << "PathId { OwnerId: " << TTestTxConfig::SchemeShard << " LocalId: " << localId << " }"}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
                Name: "ColumnTable"
                DropMultiColumnStatistics: "retained"
                MultiColumnStatistics { Name: "new_stat" ColumnNames: "data" }
            )" << field, {{NKikimrScheme::StatusSchemeError, "is not supported alongside statistics on column tables"}});
        }
        UNIT_ASSERT_VALUES_EQUAL(describe().SerializeAsString(), before);
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { DropColumns { Name: "data" } }
            UpsertMultiColumnStatistics { Name: "invalid" ColumnNames: "data" }
        )", {{NKikimrScheme::StatusSchemeError, "Undefined column: data"}});
        UNIT_ASSERT_VALUES_EQUAL(describe().SerializeAsString(), before);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema {
                DropColumns { Name: "data" }
                AddColumns { Name: "other" Type: "Utf8" }
            }
            UpsertMultiColumnStatistics { Name: "s1" ColumnNames: "other" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        checkMultiColumnStatistics({"s1", "retained"});
        checkStatisticsColumns("s1", {"other"});

        runtime.GetAppData().FeatureFlags.SetEnableColumnStatistics(false);
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { DropColumns { Name: "other" } }
        )");
        env.TestWaitNotification(runtime, txId);
        checkMultiColumnStatistics({"retained"});
    }

    Y_UNIT_TEST(AlterShardReadFlagsCompletesSynchronously) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableAlterShardingInColumnShard(true);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);

        const auto describe = DescribePath(runtime, "/MyRoot/OlapStore/ColumnTable");
        const auto& sharding = describe.GetPathDescription().GetColumnTableDescription().GetSharding();
        UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);

        const ui64 alterTxId = ++txId;
        TBlockEvents<NSchemeBoard::NSchemeshardEvents::TEvUpdateAck> publicationAcks(runtime,
            [alterTxId](const auto& ev) {
                return ev->Cookie == alterTxId;
            });

        // Reopening the readable shard exercises the same metadata-only update
        // used by MERGE, which must retain its synchronous completion behavior.
        TestAlterColumnTable(runtime, alterTxId, "/MyRoot/OlapStore", TStringBuilder()
            << "Name: \"ColumnTable\" AlterShards { Modification { OpenReadIds: "
            << sharding.GetColumnShards(0) << " } }", {NKikimrScheme::StatusSuccess});
        env.TestWaitNotification(runtime, alterTxId);
        publicationAcks.Stop().Unblock();
    }

    Y_UNIT_TEST_FLAG(InStoreShardAlterSurvivesReboot, Transfer) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableAlterShardingInColumnShard(true);
        // Sharing still uses SchemeShard path IDs, so run it with legacy IDs.
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetForcedGenerateInternalPathId(!Transfer);
        runtime.GetAppData().ColumnShardConfig.SetGenerateInternalPathId(!Transfer);
        if (Transfer) {
            runtime.GetAppData().ColumnShardConfig.MutableDeferredPortionLoadingSettings()->SetEnabled(false);
        }
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            ColumnShardCount: 2
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "data" Type: "Utf8" }
                    KeyColumnNames: "timestamp"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 2
            Sharding {
                HashSharding { Function: HASH_FUNCTION_MODULO_N Columns: "timestamp" }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto table = DescribePath(runtime, "/MyRoot/OlapStore/ColumnTable")
            .GetPathDescription().GetColumnTableDescription();
        UNIT_ASSERT_VALUES_EQUAL(table.GetSharding().ColumnShardsSize(), 2);
        const ui64 shardId = table.GetSharding().GetColumnShards(0);
        TString alter = TStringBuilder() << R"(
            Name: "ColumnTable"
            AlterShards { Modification {
                OpenWriteIds: )" << shardId << R"(
                Modulo { PartsCount: 2 Shards { TabletId: )" << shardId << R"( AppropriateMods: 0 } }
            } }
        )";
        if (Transfer) {
            // Establish the destination's snapshot barrier through a regular ALTER.
            TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", alter);
            env.TestWaitNotification(runtime, txId);
            alter = TStringBuilder() << R"(
                Name: "ColumnTable"
                AlterShards { Transfer { Transfers {
                    SessionId: "reboot-transfer"
                    DestinationTabletId: )" << shardId << R"(
                    SourceTabletIds: )" << table.GetSharding().GetColumnShards(1) << R"(
                } } }
            )";
        }

        const ui64 alterTxId = ++txId;
        TBlockEvents<TEvColumnShard::TEvProposeTransaction> proposals(runtime,
            [alterTxId](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
                return ev->Get()->Record.GetTxId() == alterTxId;
            });
        TestAlterColumnTable(runtime, alterTxId, "/MyRoot/OlapStore", alter);
        runtime.WaitFor("sharding proposal blocked", [&]() { return !proposals.empty(); });
        const ui64 staleGeneration = proposals.front()->Get()->Record.GetSeqNo().GetGeneration();
        const auto originalProposal = proposals.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(originalProposal.GetTxKind(),
            Transfer ? NKikimrTxColumnShard::TX_KIND_SHARING : NKikimrTxColumnShard::TX_KIND_SCHEMA);
        auto getBody = [](const auto& proposal) -> TString {
            if (Transfer) {
                return proposal.GetTxBody();
            }

            NKikimrTxColumnShard::TSchemaTxBody body;
            UNIT_ASSERT(body.ParseFromString(proposal.GetTxBody()));
            UNIT_ASSERT(body.HasGranuleShardingInfo());
            body.ClearSeqNo();
            return body.SerializeAsString();
        };

        const TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        auto isRestored = [&](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
            return ev->Get()->Record.GetSeqNo().GetGeneration() > staleGeneration;
        };
        runtime.WaitFor("sharding proposal after reboot", [&]() {
            return std::any_of(proposals.begin(), proposals.end(), isRestored);
        });
        std::erase_if(proposals, [&](const auto& ev) { return !isRestored(ev); });
        for (const auto& ev : proposals) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxKind(), originalProposal.GetTxKind());
            UNIT_ASSERT_VALUES_EQUAL(getBody(ev->Get()->Record), getBody(originalProposal));
        }

        proposals.Stop().Unblock();
        env.TestWaitNotification(runtime, alterTxId);
        const auto altered = DescribePath(runtime, "/MyRoot/OlapStore/ColumnTable")
            .GetPathDescription().GetColumnTableDescription();
        UNIT_ASSERT_VALUES_EQUAL(altered.GetSharding().ColumnShardsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(altered.GetSharding().GetColumnShards(0), shardId);
        UNIT_ASSERT(altered.GetSharding().GetShardsInfo(0).HasOpenForWriteSnapshot());
        if (!Transfer) {
            NKikimrTxColumnShard::TSchemaTxBody body;
            UNIT_ASSERT(body.ParseFromString(originalProposal.GetTxBody()));
            UNIT_ASSERT_VALUES_EQUAL(altered.GetSharding().GetShardsInfo(0).GetShardingVersion(),
                body.GetGranuleShardingInfo().GetVersionId());
        }

        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        const auto restored = DescribePath(runtime, "/MyRoot/OlapStore/ColumnTable")
            .GetPathDescription().GetColumnTableDescription();
        UNIT_ASSERT_VALUES_EQUAL(restored.GetSharding().SerializeAsString(), altered.GetSharding().SerializeAsString());
    }

    Y_UNIT_TEST_TWIN(MultiColumnStatisticsWaitsForPublication, Restart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        const ui64 alterTxId = ++txId;
        TBlockEvents<NSchemeBoard::NSchemeshardEvents::TEvUpdateAck> publicationAcks(runtime,
            [alterTxId](const auto& ev) {
                return ev->Cookie == alterTxId;
            });

        if constexpr (Restart) {
            TestAlterTable(runtime, alterTxId, "/MyRoot", R"(
                Name: "ColumnTable"
                MultiColumnStatistics { Name: "s1" ColumnNames: "data" Types: EQ_HEIGHT_HISTOGRAM }
            )", {NKikimrScheme::StatusAccepted});
        } else {
            TestAlterColumnTable(runtime, alterTxId, "/MyRoot", R"(
                Name: "ColumnTable"
                UpsertMultiColumnStatistics { Name: "s1" ColumnNames: "data" Types: EQ_HEIGHT_HISTOGRAM }
            )", {NKikimrScheme::StatusAccepted});
        }

        runtime.WaitFor("statistics publication acknowledgement", [&] { return !publicationAcks.empty(); });
        if constexpr (Restart) {
            const auto previousGeneration = publicationAcks.front()->Get()->Record.GetGeneration();
            GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            runtime.WaitFor("statistics publication after restart", [&] {
                for (const auto& ack : publicationAcks) {
                    if (ack->Get()->Record.GetGeneration() > previousGeneration) {
                        return true;
                    }
                }
                return false;
            });
        }

        bool registered = false;
        bool completed = false;
        auto registeredObserver = runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionRegistered>(
            [&](const auto& ev) {
                if (ev->Get()->Record.GetTxId() == alterTxId) {
                    registered = true;
                }
            });
        auto completedObserver = runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionResult>(
            [&](const auto& ev) {
                if (ev->Get()->Record.GetTxId() == alterTxId) {
                    completed = true;
                }
            });

        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(TTestTxConfig::SchemeShard, sender,
            new TEvSchemeShard::TEvNotifyTxCompletion(alterTxId), 0, GetPipeConfigWithRetries());
        runtime.WaitFor("statistics alter completion subscription", [&] { return registered || completed; });
        UNIT_ASSERT_C(registered && !completed,
            "A statistics-only ALTER must wait for SchemeBoard publication before completing");

        publicationAcks.Stop().Unblock();
        runtime.WaitFor("statistics alter completion", [&] { return completed; });
    }

    Y_UNIT_TEST(MultiColumnStatisticsWithoutTypesMeansAllTypes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto checkMultiColumnStatistics = [&](const TString& expectedName) {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/ColumnTableNoTypes");
            const auto& tableDesc = descr.GetPathDescription().GetColumnTableDescription();
            UNIT_ASSERT_VALUES_EQUAL(tableDesc.MultiColumnStatisticsSize(), 1);
            const auto& stat = tableDesc.GetMultiColumnStatistics(0);
            UNIT_ASSERT_VALUES_EQUAL(stat.GetName(), expectedName);
            UNIT_ASSERT_VALUES_EQUAL(stat.TypesSize(), 0);
        };

        // CREATE with a MultiColumnStatistics entry that has no Types.
        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTableNoTypes"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: [ "timestamp" ]
            }
            MultiColumnStatistics { Name: "s1" ColumnNames: "data" }
        )");
        env.TestWaitNotification(runtime, txId);
        checkMultiColumnStatistics("s1");

        // ALTER ADD STATISTICS: also with no Types.
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTableNoTypes"
            DropMultiColumnStatistics: "s1"
        )", {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTableNoTypes"
            UpsertMultiColumnStatistics { Name: "s2" ColumnNames: "data" }
        )", {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);
        checkMultiColumnStatistics("s2");
    }

    Y_UNIT_TEST(MultiColumnStatisticsEqHeightHistogram) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto checkEqHeight = [&](const TSet<TString>& expectedNames) {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/EqHeightColumnTable");
            const auto& tableDesc = descr.GetPathDescription().GetColumnTableDescription();
            TSet<TString> names;
            for (const auto& stat : tableDesc.GetMultiColumnStatistics()) {
                names.insert(stat.GetName());
                UNIT_ASSERT_VALUES_EQUAL(stat.ColumnNamesSize(), stat.ColumnIdsSize());
                UNIT_ASSERT(stat.ColumnNamesSize() > 0);
                UNIT_ASSERT(stat.TypesSize() > 0);
                for (const auto type : stat.GetTypes()) {
                    UNIT_ASSERT_EQUAL(
                        static_cast<NKikimrSchemeOp::EMultiColumnStatisticsType>(type),
                        NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(names, expectedNames);
        };

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "EqHeightColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "key1" Type: "Uint32" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: [ "timestamp" ]
            }
            MultiColumnStatistics { Name: "h1" ColumnNames: "key1" ColumnNames: "data" Types: EQ_HEIGHT_HISTOGRAM }
        )");
        env.TestWaitNotification(runtime, txId);
        checkEqHeight({"h1"});

        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        checkEqHeight({"h1"});

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "EqHeightColumnTable"
            UpsertMultiColumnStatistics { Name: "h2" ColumnNames: "data" Types: EQ_HEIGHT_HISTOGRAM }
        )", {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);
        checkEqHeight({"h1", "h2"});
    }

    Y_UNIT_TEST(MultiColumnStatisticsEqHeightHistogramRejectsJson) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "EqHeightJsonColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "js" Type: "Json" }
                KeyColumnNames: [ "timestamp" ]
            }
            MultiColumnStatistics { Name: "h1" ColumnNames: "js" Types: EQ_HEIGHT_HISTOGRAM }
        )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "EqHeightJsonColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "js" Type: "Json" }
                KeyColumnNames: [ "timestamp" ]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "EqHeightJsonColumnTable"
            UpsertMultiColumnStatistics { Name: "h1" ColumnNames: "js" Types: EQ_HEIGHT_HISTOGRAM }
        )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});
    }

    Y_UNIT_TEST(CreateTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const TString& olapSchema = defaultStoreSchema;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", olapSchema);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore", false, NLs::PathExist);

        TestMkDir(runtime, ++txId, "/MyRoot/OlapStore", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/MyDir", false, NLs::PathExist);

        TString tableSchema = R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", tableSchema);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/MyDir/ColumnTable", false, NLs::All(
            NLs::PathExist,
            NLs::HasColumnTableSchemaPreset("default")));

        // Missing column from schema preset
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", R"(
            Name: "ColumnTableMissingDataColumn"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" }
                KeyColumnNames: "timestamp"
            }
        )", {NKikimrScheme::StatusSchemeError});

        // Extra column not in schema preset
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", R"(
            Name: "ColumnTableExtraColumn"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" }
                Columns { Name: "data" Type: "Utf8" }
                Columns { Name: "comment" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )", {NKikimrScheme::StatusSchemeError});

        // Different column order
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", R"(
            Name: "ColumnTableDifferentColumnOrder"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "data" Type: "Utf8" }
                Columns { Name: "timestamp" Type: "Timestamp" }
                KeyColumnNames: "timestamp"
            }
        )", {NKikimrScheme::StatusSchemeError});

        // Extra key column
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", R"(
            Name: "ColumnTableExtraKeyColumn"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
                KeyColumnNames: "data"
            }
        )", {NKikimrScheme::StatusSchemeError});

        // Unknown key column
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", R"(
            Name: "ColumnTableUnknownKeyColumn"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "nottimestamp"
            }
        )", {NKikimrScheme::StatusSchemeError});

        // Different data column type
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", R"(
            Name: "ColumnTableDataColumnType"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" }
                Columns { Name: "data" Type: "String" }
                KeyColumnNames: "timestamp"
            }
        )", {NKikimrScheme::StatusSchemeError});

        // Repeating preset schema should succeed
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", R"(
            Name: "ColumnTableExplicitSchema"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Creating table with directories should succeed
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "DirA/DirB/NestedTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/DirA/DirB/NestedTable", false, NLs::All(
            NLs::PathExist,
            NLs::HasColumnTableSchemaPreset("default")));

        // Additional storage tier in schema
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", R"(
            Name: "TableWithTiers"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )", {NKikimrScheme::StatusAccepted});
    }

    Y_UNIT_TEST(CustomDefaultPresets) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const TString& olapSchema = defaultStoreSchema;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", olapSchema);
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            SchemaPresetName: "default"
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/ColumnTable", false, NLs::All(
            NLs::PathExist,
            NLs::HasColumnTableSchemaPreset("default")));
    }

    Y_UNIT_TEST(CreateDropTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const TString& olapSchema = defaultStoreSchema;

        const auto expectedStorePathId = GetNextLocalPathId(runtime, txId);
        TestCreateOlapStore(runtime, ++txId, "/MyRoot", olapSchema);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore", false, NLs::PathExist);
        TestLsPathId(runtime, expectedStorePathId, NLs::PathStringEqual("/MyRoot/OlapStore"));

        TestMkDir(runtime, ++txId, "/MyRoot/OlapStore", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/MyDir", false, NLs::PathExist);

        TString tableSchema = R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )";

        const auto expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", tableSchema);
        env.TestWaitNotification(runtime, txId);

        TestLsPathId(runtime, expectedTablePathId, NLs::PathStringEqual("/MyRoot/OlapStore/MyDir/ColumnTable"));

        TestDropColumnTable(runtime, ++txId, "/MyRoot/OlapStore/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/MyDir/ColumnTable", false, NLs::PathNotExist);
        TestLsPathId(runtime, expectedTablePathId, NLs::PathStringEqual(""));

        TestDropOlapStore(runtime, ++txId, "/MyRoot", "OlapStore", {NKikimrScheme::StatusNameConflict});
        TestRmDir(runtime, ++txId, "/MyRoot/OlapStore", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestDropOlapStore(runtime, ++txId, "/MyRoot", "OlapStore");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore", false, NLs::PathNotExist);
        TestLsPathId(runtime, expectedStorePathId, NLs::PathStringEqual(""));
    }

    Y_UNIT_TEST(CreateDropStandaloneTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir", false, NLs::PathExist);

        auto expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        TestLsPathId(runtime, expectedTablePathId, NLs::PathStringEqual("/MyRoot/MyDir/ColumnTable"));

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathNotExist);
        TestLsPathId(runtime, expectedTablePathId, NLs::PathStringEqual(""));

        // PARTITION BY ()

        TString otherSchema = R"(
            Name: "ColumnTable"
            ColumnShardCount: 4
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "some" Type: "Uint64" NotNull: true }
                Columns { Name: "data" Type: "Utf8" NotNull: true }
                KeyColumnNames: "some"
                KeyColumnNames: "data"
            }
            Sharding {
                HashSharding {
                    Columns: ["some", "data"]
                }
            }
        )";

        expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", otherSchema);
        env.TestWaitNotification(runtime, txId);

        auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
            UNIT_ASSERT_VALUES_EQUAL(record.GetPath(), "/MyRoot/MyDir/ColumnTable");

            auto& sharding = record.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 4);
            UNIT_ASSERT(sharding.HasHashSharding());
            auto& hashSharding = sharding.GetHashSharding();
            UNIT_ASSERT_VALUES_EQUAL(hashSharding.ColumnsSize(), 2);
            UNIT_ASSERT_EQUAL(hashSharding.GetFunction(),
                              NKikimrSchemeOp::TColumnTableSharding::THashSharding::HASH_FUNCTION_CONSISTENCY_64);
            UNIT_ASSERT_VALUES_EQUAL(hashSharding.GetColumns()[0], "some");
            UNIT_ASSERT_VALUES_EQUAL(hashSharding.GetColumns()[1], "data");
        };

        TestLsPathId(runtime, expectedTablePathId, checkFn);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathNotExist);
        TestLsPathId(runtime, expectedTablePathId, NLs::PathStringEqual(""));
    }

    Y_UNIT_TEST(CreateDropStandaloneTableDefaultSharding) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir", false, NLs::PathExist);

        auto expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        TestLsPathId(runtime, expectedTablePathId, NLs::PathStringEqual("/MyRoot/MyDir/ColumnTable"));

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathNotExist);
        TestLsPathId(runtime, expectedTablePathId, NLs::PathStringEqual(""));

        TString otherSchema = R"(
            Name: "ColumnTable"
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "some" Type: "Uint64" NotNull: true }
                Columns { Name: "data" Type: "Utf8" NotNull: true }
                KeyColumnNames: "some"
                KeyColumnNames: "data"
            }
        )";

        expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", otherSchema);
        env.TestWaitNotification(runtime, txId);

        auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
            UNIT_ASSERT_VALUES_EQUAL(record.GetPath(), "/MyRoot/MyDir/ColumnTable");

            auto& description = record.GetPathDescription().GetColumnTableDescription();
            UNIT_ASSERT_VALUES_EQUAL(description.GetColumnShardCount(), 64);

            auto& sharding = description.GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 64);
            UNIT_ASSERT(sharding.HasHashSharding());
            auto& hashSharding = sharding.GetHashSharding();
            UNIT_ASSERT_VALUES_EQUAL(hashSharding.ColumnsSize(), 2);
            UNIT_ASSERT_EQUAL(hashSharding.GetFunction(),
                              NKikimrSchemeOp::TColumnTableSharding::THashSharding::HASH_FUNCTION_CONSISTENCY_64);
            UNIT_ASSERT_VALUES_EQUAL(hashSharding.GetColumns()[0], "some");
            UNIT_ASSERT_VALUES_EQUAL(hashSharding.GetColumns()[1], "data");
        };

        TestLsPathId(runtime, expectedTablePathId, checkFn);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathNotExist);
        TestLsPathId(runtime, expectedTablePathId, NLs::PathStringEqual(""));
    }

    Y_UNIT_TEST(ExtendedTtlTypesFeatureFlag) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        for (const TString type : {"DyNumber", "Date32", "Datetime64", "Timestamp64"}) {
            const TString ttl = TStringBuilder() << "Enabled { ColumnName: \"ts\" ExpireAfterSeconds: 300 ColumnUnit: "
                << (type == "DyNumber" ? "UNIT_SECONDS" : "UNIT_AUTO") << " }";
            const TString schema = TStringBuilder() << R"(
                Name: ")" << type << R"("
                ColumnShardCount: 1
                Schema {
                    Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                    Columns { Id: 2 Name: "ts" Type: ")" << type << R"(" }
                    KeyColumnNames: "id"
                    Indexes {
                        Id: 3 Name: "ttl_max" ClassName: "MIN_MAX"
                        StorageId: "__LOCAL_METADATA" InheritPortionStorage: false
                        MinMaxIndex { ColumnId: 2 }
                    }
                }
            )";
            const TString alter = TStringBuilder() << "Name: \"" << type << "\" AlterTtlSettings { " << ttl << " }";
            runtime.GetAppData().FeatureFlags.SetEnableColumnShardExtendedTtlTypes(false);
            TestCreateColumnTable(runtime, ++txId, "/MyRoot", schema + " TtlSettings { " + ttl + " }",
                {NKikimrScheme::StatusSchemeError});
            TestCreateColumnTable(runtime, ++txId, "/MyRoot", schema);
            env.TestWaitNotification(runtime, txId);
            TestAlterColumnTable(runtime, ++txId, "/MyRoot", alter, {NKikimrScheme::StatusSchemeError});

            runtime.GetAppData().FeatureFlags.SetEnableColumnShardExtendedTtlTypes(true);
            TestAlterColumnTable(runtime, ++txId, "/MyRoot", alter);
            env.TestWaitNotification(runtime, txId);
            TestLs(runtime, "/MyRoot/" + type, false, NLs::HasColumnTableTtlSettingsEnabled("ts", TDuration::Seconds(300)));

            runtime.GetAppData().FeatureFlags.SetEnableColumnShardExtendedTtlTypes(false);
            TestAlterColumnTable(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"" << type << "\" AlterTtlSettings { Disabled {} }");
            env.TestWaitNotification(runtime, txId);
            TestLs(runtime, "/MyRoot/" + type, false, NLs::HasColumnTableTtlSettingsDisabled());
            TestAlterColumnTable(runtime, ++txId, "/MyRoot", alter, {NKikimrScheme::StatusSchemeError});

            runtime.GetAppData().FeatureFlags.SetEnableColumnShardExtendedTtlTypes(true);
            TestAlterColumnTable(runtime, ++txId, "/MyRoot", alter);
            env.TestWaitNotification(runtime, txId);
            TestDropColumnTable(runtime, ++txId, "/MyRoot", type);
            env.TestWaitNotification(runtime, txId);
            TestCreateColumnTable(runtime, ++txId, "/MyRoot", schema + " TtlSettings { " + ttl + " }");
            env.TestWaitNotification(runtime, txId);
        }
    }

    Y_UNIT_TEST_FLAG(CompressionAlterSurvivesReboot, DisableOlapCompression) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableOlapCompression(true);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        const TString alter = R"(
            Name: "ColumnTable"
            AlterSchema {
                AlterColumns {
                    Name: "data"
                    Serializer {
                        ClassName: "ARROW_SERIALIZER"
                        ArrowCompression { Codec: ColumnCodecZSTD Level: 4 }
                    }
                }
            }
        )";
        const ui64 alterTxId = ++txId;
        TBlockEvents<TEvColumnShard::TEvProposeTransaction> proposals(runtime,
            [alterTxId](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
                return ev->Get()->Record.GetTxId() == alterTxId;
            });
        TestAlterColumnTable(runtime, alterTxId, "/MyRoot", alter);
        runtime.WaitFor("compression proposal blocked", [&]() { return !proposals.empty(); });
        const ui64 staleGeneration = proposals.front()->Get()->Record.GetSeqNo().GetGeneration();
        NKikimrTxColumnShard::TSchemaTxBody originalProposal;
        UNIT_ASSERT(originalProposal.ParseFromString(proposals.front()->Get()->Record.GetTxBody()));
        UNIT_ASSERT(originalProposal.GetAlterTable().HasSchema());
        // PersistColumnTable materializes the standalone engine in the stored copy.
        originalProposal.MutableAlterTable()->MutableSchema()->SetEngine(NKikimrSchemeOp::COLUMN_ENGINE_REPLACING_TIMESERIES);

        runtime.GetAppData().FeatureFlags.SetEnableOlapCompression(!DisableOlapCompression);
        const TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        auto isRestored = [&](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
            return ev->Get()->Record.GetSeqNo().GetGeneration() > staleGeneration;
        };
        runtime.WaitFor("compression proposal after reboot", [&]() {
            return std::any_of(proposals.begin(), proposals.end(), isRestored);
        });
        std::erase_if(proposals, [&](const auto& ev) { return !isRestored(ev); });
        for (const auto& ev : proposals) {
            NKikimrTxColumnShard::TSchemaTxBody restoredProposal;
            UNIT_ASSERT(restoredProposal.ParseFromString(ev->Get()->Record.GetTxBody()));
            UNIT_ASSERT_VALUES_EQUAL(restoredProposal.GetAlterTable().SerializeAsString(),
                originalProposal.GetAlterTable().SerializeAsString());
        }

        proposals.Stop().Unblock();
        env.TestWaitNotification(runtime, alterTxId);

        const auto checkCompression = [&]() {
            const auto table = DescribePath(runtime, "/MyRoot/ColumnTable").GetPathDescription().GetColumnTableDescription();
            bool found = false;
            for (const auto& column : table.GetSchema().GetColumns()) {
                if (column.GetName() == "data") {
                    UNIT_ASSERT_VALUES_EQUAL(column.GetSerializer().GetClassName(), "ARROW_SERIALIZER");
                    UNIT_ASSERT(column.GetSerializer().GetArrowCompression().GetCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
                    UNIT_ASSERT_VALUES_EQUAL(column.GetSerializer().GetArrowCompression().GetLevel(), 4);
                    found = true;
                }
            }

            UNIT_ASSERT(found);
        };
        checkCompression();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        checkCompression();

        if (DisableOlapCompression) {
            TestAlterColumnTable(runtime, ++txId, "/MyRoot", alter,
                {{NKikimrScheme::StatusSchemeError, "Compression is disabled for OLAP tables"}});
        }
    }

    Y_UNIT_TEST_FLAG(InStoreTtlAlterSurvivesReboot, DisableExtendedTtlTypes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableTableDatetime64(true);
        runtime.GetAppData().FeatureFlags.SetEnableColumnShardExtendedTtlTypes(true);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp64" NotNull: true }
                    Columns { Name: "data" Type: "Utf8" }
                    KeyColumnNames: "timestamp"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/OlapStore/ColumnTable", false,
            NLs::HasColumnTableSchemaPreset("default"));

        const TString alter = R"(
            Name: "ColumnTable"
            AlterTtlSettings {
                Enabled {
                    ColumnName: "timestamp"
                    ColumnUnit: UNIT_AUTO
                    ExpireAfterSeconds: 300
                }
            }
        )";
        const ui64 alterTxId = ++txId;
        TBlockEvents<TEvColumnShard::TEvProposeTransaction> proposals(runtime,
            [alterTxId](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
                return ev->Get()->Record.GetTxId() == alterTxId;
            });
        TestAlterColumnTable(runtime, alterTxId, "/MyRoot/OlapStore", alter);
        runtime.WaitFor("in-store TTL proposal blocked", [&]() { return !proposals.empty(); });
        const ui64 staleGeneration = proposals.front()->Get()->Record.GetSeqNo().GetGeneration();
        NKikimrTxColumnShard::TSchemaTxBody originalProposal;
        UNIT_ASSERT(originalProposal.ParseFromString(proposals.front()->Get()->Record.GetTxBody()));
        UNIT_ASSERT(originalProposal.GetAlterTable().HasSchemaPreset());
        UNIT_ASSERT(originalProposal.GetAlterTable().GetTtlSettings().HasEnabled());

        runtime.GetAppData().FeatureFlags.SetEnableColumnShardExtendedTtlTypes(!DisableExtendedTtlTypes);
        const TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        auto isRestored = [&](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
            return ev->Get()->Record.GetSeqNo().GetGeneration() > staleGeneration;
        };
        runtime.WaitFor("in-store TTL proposal after reboot", [&]() {
            return std::any_of(proposals.begin(), proposals.end(), isRestored);
        });
        std::erase_if(proposals, [&](const auto& ev) { return !isRestored(ev); });
        for (const auto& ev : proposals) {
            NKikimrTxColumnShard::TSchemaTxBody restoredProposal;
            UNIT_ASSERT(restoredProposal.ParseFromString(ev->Get()->Record.GetTxBody()));
            UNIT_ASSERT_VALUES_EQUAL(restoredProposal.GetAlterTable().SerializeAsString(),
                originalProposal.GetAlterTable().SerializeAsString());
        }

        proposals.Stop().Unblock();
        env.TestWaitNotification(runtime, alterTxId);

        const auto checkTtl = [&]() {
            TestLs(runtime, "/MyRoot/OlapStore/ColumnTable", false, NLs::All(
                NLs::HasColumnTableSchemaPreset("default"),
                NLs::HasColumnTableTtlSettingsVersion(originalProposal.GetAlterTable().GetTtlSettings().GetVersion()),
                NLs::HasColumnTableTtlSettingsEnabled("timestamp", TDuration::Seconds(300))));
        };
        checkTtl();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        checkTtl();

        if (DisableExtendedTtlTypes) {
            TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", alter,
                {{NKikimrScheme::StatusSchemeError,
                    "TTL on DyNumber, Date32, Datetime64 and Timestamp64 in column tables is disabled"}});
        }
    }

    Y_UNIT_TEST(InStoreTtlAlterDuringStoreAlter, EInStoreSchemaChange, EInStoreAlterReboot) {
        const auto schemaChange = Arg<0>();
        const bool reboot = Arg<1>() == EInStoreAlterReboot::WithReboot;
        const bool acceptTtl = schemaChange == EInStoreSchemaChange::AddTtlColumn;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalMinMaxIndex(true);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "id" Type: "Uint64" NotNull: true }
                    Columns { Name: "ts" Type: "Timestamp" }
                    KeyColumnNames: "id"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema {
                    UpsertIndexes {
                        Name: "ttl_max" ClassName: "MIN_MAX"
                        StorageId: "__LOCAL_METADATA" InheritPortionStorage: false
                        MinMaxIndex { ColumnName: "ts" }
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto initialStore = DescribePath(runtime, "/MyRoot/OlapStore")
            .GetPathDescription().GetColumnStoreDescription();
        UNIT_ASSERT_VALUES_EQUAL(initialStore.GetSchemaPresets(0).GetSchema().IndexesSize(), 1);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);

        TString schemaAlter;
        TString ttlError;
        switch (schemaChange) {
            case EInStoreSchemaChange::DropTtlColumn:
                schemaAlter = R"(
                    DropColumns { Name: "ts" }
                    DropIndexes: "ttl_max"
                )";
                ttlError = "Incorrect ttl column - not found in scheme";
                break;
            case EInStoreSchemaChange::DropTtlIndex:
                schemaAlter = R"(DropIndexes: "ttl_max")";
                ttlError = "TTL column must either be the first PK column, or have a MIN_MAX index";
                break;
            case EInStoreSchemaChange::AddTtlColumn:
                schemaAlter = R"(
                    AddColumns { Name: "new_ts" Type: "Timestamp" }
                    UpsertIndexes {
                        Name: "new_ttl_max" ClassName: "MIN_MAX"
                        StorageId: "__LOCAL_METADATA" InheritPortionStorage: false
                        MinMaxIndex { ColumnName: "new_ts" }
                    }
                )";
                break;
        }

        const ui64 storeTxId = ++txId;
        TBlockEvents<TEvColumnShard::TEvProposeTransaction> storeProposals(runtime,
            [storeTxId](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
                return ev->Get()->Record.GetTxId() == storeTxId;
            });
        TestAlterOlapStore(runtime, storeTxId, "/MyRoot", TStringBuilder() << R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema { )" << schemaAlter << R"( }
            }
        )");
        runtime.WaitFor("store ALTER proposal blocked", [&]() { return !storeProposals.empty(); });
        const ui64 staleGeneration = storeProposals.front()->Get()->Record.GetSeqNo().GetGeneration();

        const ui64 tableTxId = ++txId;
        TBlockEvents<TEvColumnShard::TEvProposeTransaction> tableProposals(runtime,
            [tableTxId](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
                return ev->Get()->Record.GetTxId() == tableTxId;
            });
        const TString ttlColumn = acceptTtl ? "new_ts" : "ts";
        const TString ttlAlter = TStringBuilder() << R"(
            Name: "ColumnTable"
            AlterTtlSettings {
                Enabled { ColumnName: ")" << ttlColumn << R"(" ColumnUnit: UNIT_AUTO ExpireAfterSeconds: 300 }
            }
        )";
        const TVector<TExpectedResult> expected = {{
            acceptTtl ? NKikimrScheme::StatusAccepted : NKikimrScheme::StatusSchemeError, ttlError}};
        TestAlterColumnTable(runtime, tableTxId, "/MyRoot/OlapStore", ttlAlter, expected);
        UNIT_ASSERT(tableProposals.empty());

        const TActorId sender = runtime.AllocateEdgeActor();
        if (reboot) {
            RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
            const auto isRestored = [&](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
                return ev->Get()->Record.GetSeqNo().GetGeneration() > staleGeneration;
            };

            runtime.WaitFor("store ALTER proposal after reboot", [&]() {
                return std::any_of(storeProposals.begin(), storeProposals.end(), isRestored);
            });
            std::erase_if(storeProposals, [&](const auto& ev) { return !isRestored(ev); });
            UNIT_ASSERT(tableProposals.empty());
        }

        storeProposals.Stop().Unblock();
        env.TestWaitNotification(runtime, storeTxId);
        const auto alteredStore = DescribePath(runtime, "/MyRoot/OlapStore")
            .GetPathDescription().GetColumnStoreDescription();
        const auto& schema = alteredStore.GetSchemaPresets(0).GetSchema();
        UNIT_ASSERT_VALUES_EQUAL(schema.ColumnsSize(),
            schemaChange == EInStoreSchemaChange::DropTtlColumn ? 1 : (acceptTtl ? 3 : 2));
        UNIT_ASSERT_VALUES_EQUAL(schema.IndexesSize(), acceptTtl ? 2 : 0);
        if (acceptTtl) {
            runtime.WaitFor("table TTL proposal after store ALTER", [&]() { return !tableProposals.empty(); });
        } else {
            UNIT_ASSERT(tableProposals.empty());
        }

        for (const auto& ev : tableProposals) {
            NKikimrTxColumnShard::TSchemaTxBody body;
            UNIT_ASSERT(body.ParseFromString(ev->Get()->Record.GetTxBody()));
            const auto& alter = body.GetAlterTable();
            UNIT_ASSERT(alter.HasSchemaPreset());
            UNIT_ASSERT_VALUES_EQUAL(alter.GetSchemaPreset().SerializeAsString(),
                alteredStore.GetSchemaPresets(0).SerializeAsString());
            UNIT_ASSERT(alter.GetTtlSettings().HasEnabled());
            UNIT_ASSERT_VALUES_EQUAL(alter.GetTtlSettings().GetEnabled().GetColumnName(), ttlColumn);
            const auto& columns = alter.GetSchemaPreset().GetSchema().GetColumns();
            const bool hasTtlColumn = std::any_of(columns.begin(), columns.end(), [&](const auto& column) {
                return column.GetName() == ttlColumn;
            });

            UNIT_ASSERT_C(hasTtlColumn,
                "Restored ALTER enables TTL on a column absent from its schema preset: " << alter.DebugString());
        }

        tableProposals.Stop().Unblock();
        if (acceptTtl) {
            env.TestWaitNotification(runtime, tableTxId);
        } else {
            TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", ttlAlter, expected);
        }

        const auto checkTable = [&]() {
            const auto describe = DescribePath(runtime, "/MyRoot/OlapStore/ColumnTable");
            UNIT_ASSERT(describe.GetPathDescription().GetSelf().GetPathState() == NKikimrSchemeOp::EPathStateNoChanges);
            const auto& ttl = describe.GetPathDescription().GetColumnTableDescription().GetTtlSettings();
            UNIT_ASSERT_VALUES_EQUAL(ttl.HasEnabled(), acceptTtl);
            if (acceptTtl) {
                UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetColumnName(), ttlColumn);
                UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetExpireAfterSeconds(), 300);
            }
        };

        checkTable();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        checkTable();
    }

    Y_UNIT_TEST(CreateTableTtl) {
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        options.EnableTieringInColumnShard(true);
        options.RunFakeConfigDispatcher(true);
        TTestEnv env(runtime, options);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);

        TString tableSchema1 = R"(
            Name: "Table1"
            ColumnShardCount: 1
            TtlSettings {
                Enabled { ColumnName: "timestamp" ExpireAfterSeconds: 300 }
            }
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", tableSchema1);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/Table1", false, NLs::All(
            NLs::HasColumnTableSchemaPreset("default"),
            NLs::HasColumnTableSchemaVersion(1),
            NLs::HasColumnTableTtlSettingsVersion(1),
            NLs::HasColumnTableTtlSettingsEnabled("timestamp", TDuration::Seconds(300))));

        TString tableSchema2 = R"(
            Name: "Table2"
            ColumnShardCount: 1
            TtlSettings {
                Disabled {}
            }
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", tableSchema2);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/Table2", false, NLs::All(
            NLs::HasColumnTableSchemaPreset("default"),
            NLs::HasColumnTableSchemaVersion(1),
            NLs::HasColumnTableTtlSettingsVersion(1),
            NLs::HasColumnTableTtlSettingsDisabled()));

        TestCreateExternalDataSource(runtime, ++txId, "/MyRoot", R"(
            Name: "Tier1"
            SourceType: "ObjectStorage"
            Location: "http://fake.fake/fake"
            Auth: {
                Aws: {
                    AwsAccessKeyIdSecretName: "secret"
                    AwsSecretAccessKeySecretName: "secret"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TString tableSchema3 = R"(
            Name: "Table3"
            ColumnShardCount: 1
            TtlSettings {
                Enabled: {
                    ColumnName: "timestamp"
                    ColumnUnit: UNIT_AUTO
                    Tiers: {
                        ApplyAfterSeconds: 360
                        EvictToExternalStorage {
                            Storage: "/MyRoot/Tier1"
                        }
                    }
                }
            }
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", tableSchema3);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/Table3", false, NLs::All(
            NLs::HasColumnTableSchemaPreset("default"),
            NLs::HasColumnTableSchemaVersion(1),
            NLs::HasColumnTableTtlSettingsVersion(1),
            NLs::HasColumnTableTtlSettingsTier("timestamp", TDuration::Seconds(360), "/MyRoot/Tier1")));

        TString tableSchema4 = R"(
            Name: "Table4"
            ColumnShardCount: 1
            TtlSettings {
                Enabled: {
                    ColumnName: "timestamp"
                    ColumnUnit: UNIT_AUTO
                    Tiers: {
                        ApplyAfterSeconds: 3600000000
                        EvictToExternalStorage {
                            Storage: "/MyRoot/Tier1"
                        }
                    }
                }
            }
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", tableSchema4,
                            {NKikimrScheme::StatusAccepted});
    }

    Y_UNIT_TEST(AlterStore) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const TString& olapSchema = defaultStoreSchema;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", olapSchema);
        env.TestWaitNotification(runtime, txId);

        TString tableSchemaX = R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            TtlSettings {
                Enabled {
                    ExpireAfterSeconds: 300
                }
            }
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", tableSchemaX,
                            {NKikimrScheme::StatusSchemeError});

        TString tableSchema = R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            TtlSettings {
                Enabled {
                    ColumnName: "timestamp"
                    ExpireAfterSeconds: 300
                }
            }
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", tableSchema);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/ColumnTable", false, NLs::All(
            NLs::HasColumnTableSchemaPreset("default"),
            NLs::HasColumnTableSchemaVersion(1),
            NLs::HasColumnTableTtlSettingsVersion(1),
            NLs::HasColumnTableTtlSettingsEnabled("timestamp", TDuration::Seconds(300))));

        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema {
                    AddColumns { Name: "comment" Type: "Utf8" }
                }
            }
        )", {NKikimrScheme::StatusAccepted});

        env.TestWaitNotification(runtime, txId);
        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema {
                    AlterColumns { Name: "comment" DefaultValue: "10" }
                }
            }
        )", {NKikimrScheme::StatusSchemeError});
    }

    Y_UNIT_TEST(ResetSchemaOptions) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        auto describeOptions = [&]() {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/ColumnTable");
            return descr.GetPathDescription().GetColumnTableDescription().GetSchema().GetOptions();
        };

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema {
                Options {
                    ScanReaderPolicyName: "SIMPLE"
                    DeduplicationEnabled: false
                    CacheBlobsAfterWrite: true
                    InsertOptions { BuildIndexesEnabled: true BuildIndexesMinBlobBytes: 1024 }
                    CompactionPlannerConstructor { ClassName: "tiling" Tiling { } }
                    MetadataManagerConstructor { ClassName: "local_db" LocalDB { } }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto options = describeOptions();
            UNIT_ASSERT_VALUES_EQUAL(options.GetScanReaderPolicyName(), "SIMPLE");
            UNIT_ASSERT(options.HasDeduplicationEnabled());
            UNIT_ASSERT(!options.GetDeduplicationEnabled());
            UNIT_ASSERT(options.GetCacheBlobsAfterWrite());
            UNIT_ASSERT(options.GetInsertOptions().GetBuildIndexesEnabled());
            UNIT_ASSERT_VALUES_EQUAL(options.GetInsertOptions().GetBuildIndexesMinBlobBytes(), 1024u);
            UNIT_ASSERT(options.HasCompactionPlannerConstructor());
            UNIT_ASSERT(options.HasMetadataManagerConstructor());
        }

        // an alter that does not mention an option keeps its value
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { Options { ScanReaderPolicyName: "PLAIN" } }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto options = describeOptions();
            UNIT_ASSERT(options.GetCacheBlobsAfterWrite());
            UNIT_ASSERT_VALUES_EQUAL(options.GetScanReaderPolicyName(), "PLAIN");
        }

        // A rejected request leaves the options as they were, including its resets that are fine by themselves
        // (DEDUPLICATION_ENABLED here). Explicit false and zero values conflict with a reset too.
        const TVector<std::pair<TString, TString>> rejectedRequests = {
            {R"(ResetOptions: "UNKNOWN")", "unknown option 'UNKNOWN'; known options: COMPACTION_PLANNER, COMPACTION_PLANNER.CLASS_NAME"},
            {R"(ResetOptions: "SCHEME_NEED_ACTUALIZATION")", "unknown option 'SCHEME_NEED_ACTUALIZATION'"},
            {R"(CompactionPlannerConstructor { ClassName: "tiling" Tiling { } } ResetOptions: "COMPACTION_PLANNER")",
                "option COMPACTION_PLANNER is both set and reset"},
            {R"(CompactionPlannerConstructor { ClassName: "tiling" Tiling { } } ResetOptions: "COMPACTION_PLANNER.CLASS_NAME")",
                "option COMPACTION_PLANNER.CLASS_NAME is both set and reset"},
            {R"(MetadataManagerConstructor { ClassName: "local_db" LocalDB { } } ResetOptions: "METADATA_MEMORY_MANAGER")",
                "option METADATA_MEMORY_MANAGER is both set and reset"},
            {R"(ScanReaderPolicyName: "SIMPLE" ResetOptions: "SCAN_READER_POLICY_NAME")", "option SCAN_READER_POLICY_NAME is both set and reset"},
            {R"(CacheBlobsAfterWrite: false ResetOptions: "CACHE_BLOBS_AFTER_WRITE")", "option CACHE_BLOBS_AFTER_WRITE is both set and reset"},
            {R"(InsertOptions { BuildIndexesEnabled: false } ResetOptions: "INSERT_OPTIONS")", "option INSERT_OPTIONS is both set and reset"},
            {R"(InsertOptions { BuildIndexesMinBlobBytes: 0 } ResetOptions: "INSERT_OPTIONS")", "option INSERT_OPTIONS is both set and reset"},
            {R"(DeduplicationEnabled: false)", "option DEDUPLICATION_ENABLED is both set and reset"},
        };
        const auto optionsBeforeRejected = describeOptions().SerializeAsString();
        for (const auto& [options, reason] : rejectedRequests) {
            TestAlterColumnTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
                Name: "ColumnTable"
                AlterSchema { Options { ResetOptions: "DEDUPLICATION_ENABLED" )" << options << R"( } }
            )", {{NKikimrScheme::StatusSchemeError, reason}});
            UNIT_ASSERT_VALUES_EQUAL(describeOptions().SerializeAsString(), optionsBeforeRejected);
        }

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema { Options { ResetOptions: "DEDUPLICATION_ENABLED" } }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto options = describeOptions();
            UNIT_ASSERT(!options.HasDeduplicationEnabled());
            UNIT_ASSERT_VALUES_EQUAL(options.GetScanReaderPolicyName(), "PLAIN");
            UNIT_ASSERT(options.HasCompactionPlannerConstructor());
        }

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema {
                Options {
                    ResetOptions: "SCAN_READER_POLICY_NAME"
                    ResetOptions: "INSERT_OPTIONS"
                    ResetOptions: "COMPACTION_PLANNER"
                    ResetOptions: "METADATA_MEMORY_MANAGER.CLASS_NAME"
                    ResetOptions: "CACHE_BLOBS_AFTER_WRITE"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto options = describeOptions();
            UNIT_ASSERT(!options.HasScanReaderPolicyName());
            UNIT_ASSERT(!options.HasInsertOptions());
            UNIT_ASSERT(!options.HasCompactionPlannerConstructor());
            UNIT_ASSERT(!options.HasMetadataManagerConstructor());
            UNIT_ASSERT(!options.HasCacheBlobsAfterWrite());
        }
    }

    Y_UNIT_TEST(AlterTtl) {
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        options.EnableTieringInColumnShard(true);
        options.RunFakeConfigDispatcher(true);
        TTestEnv env(runtime, options);
        ui64 txId = 100;

        TString olapSchema = R"(
            Name: "OlapStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "data" Type: "Utf8" }
                    KeyColumnNames: "timestamp"
                }
            }
        )";

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", olapSchema);
        env.TestWaitNotification(runtime, txId);

        TString tableSchema = R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            TtlSettings {
                Enabled {
                    ColumnName: "timestamp"
                    ExpireAfterSeconds: 300
                }
            }
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", tableSchema);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/ColumnTable", false, NLs::All(
            NLs::HasColumnTableSchemaPreset("default"),
            NLs::HasColumnTableSchemaVersion(1),
            NLs::HasColumnTableTtlSettingsVersion(1),
            NLs::HasColumnTableTtlSettingsEnabled("timestamp", TDuration::Seconds(300))));

        TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            AlterTtlSettings {
                Enabled {
                    ColumnName: "timestamp"
                    ExpireAfterSeconds: 600
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/ColumnTable", false, NLs::All(
            NLs::HasColumnTableSchemaPreset("default"),
            NLs::HasColumnTableSchemaVersion(1),
            NLs::HasColumnTableTtlSettingsVersion(2),
            NLs::HasColumnTableTtlSettingsEnabled("timestamp", TDuration::Seconds(600))));

        TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            AlterTtlSettings {
                Disabled {}
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateExternalDataSource(runtime, ++txId, "/MyRoot", R"(
            Name: "Tier1"
            SourceType: "ObjectStorage"
            Location: "http://fake.fake/fake"
            Auth: {
                Aws: {
                    AwsAccessKeyIdSecretName: "secret"
                    AwsSecretAccessKeySecretName: "secret"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            AlterTtlSettings {
                Enabled: {
                    ColumnName: "timestamp"
                    ColumnUnit: UNIT_AUTO
                    Tiers: {
                        ApplyAfterSeconds: 3600000000
                        EvictToExternalStorage {
                            Storage: "/MyRoot/Tier1"
                        }
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(StoreStats) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);
        runtime.UpdateCurrentTime(TInstant::Now() - TDuration::Seconds(600));

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));

        // disable stats batching
        auto& appData = runtime.GetAppData();
        appData.SchemeShardConfig.SetStatsBatchTimeoutMs(0);
        appData.SchemeShardConfig.SetStatsMaxBatchSize(0);

        // apply config via reboot
        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

        ui64 txId = 100;

        const TString& olapSchema = defaultStoreSchema;

        const auto expectedStorePathId = GetNextLocalPathId(runtime, txId);
        TestCreateOlapStore(runtime, ++txId, "/MyRoot", olapSchema);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore", false, NLs::PathExist);
        TestLsPathId(runtime, expectedStorePathId, NLs::PathStringEqual("/MyRoot/OlapStore"));

        TString tableSchema = R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )";

        const auto expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", tableSchema);
        env.TestWaitNotification(runtime, txId);

        ui64 pathId = 0;
        ui64 shardId = 0;
        NTxUT::TPlanStep planStep;
        auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
            auto& self = record.GetPathDescription().GetSelf();
            pathId = self.GetPathId();
            txId = self.GetCreateTxId() + 1;
            planStep =  NTxUT::TPlanStep{self.GetCreateStep()};
            auto& sharding = record.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
            shardId = sharding.GetColumnShards()[0];
            UNIT_ASSERT_VALUES_EQUAL(record.GetPath(), "/MyRoot/OlapStore/ColumnTable");
        };

        TestLsPathId(runtime, expectedTablePathId, checkFn);
        UNIT_ASSERT(shardId);
        UNIT_ASSERT(pathId);
        UNIT_ASSERT(planStep.Val());
        {
            auto description = DescribePrivatePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/OlapStore/ColumnTable", true, true);
            Cerr << description.DebugString() << Endl;
            auto& tabletStats = description.GetPathDescription().GetTableStats();

            UNIT_ASSERT(description.GetPathDescription().HasTableStats());
            UNIT_ASSERT_EQUAL(tabletStats.GetRowCount(), 0);
            UNIT_ASSERT_EQUAL(tabletStats.GetDataSize(), 0);
        }


        ui32 rowsInBatch = 100000;

        {   // Write data directly into shard
            TActorId sender = runtime.AllocateEdgeActor();
            TString data = NTxUT::MakeTestBlob({0, rowsInBatch}, defaultYdbSchema, {}, { "timestamp" });

            //some immidiate writes
            ui64 writeId = 0;
            for (ui32 i = 0; i < 10; ++i) {
                std::vector<ui64> writeIds;
                ++txId;
                NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Upsert, 0);
            }

            // emulate timeout
            runtime.UpdateCurrentTime(TInstant::Now());

            // trigger periodic stats at shard (after timeout)
            std::vector<ui64> writeIds;
            ++txId;
            NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId);
            planStep = NTxUT::ProposeCommit(runtime, sender, shardId, txId, writeIds, txId);
            NTxUT::PlanCommit(runtime, sender, shardId, planStep, { txId });
        }
        {
            auto description = DescribePrivatePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/OlapStore", true, true);
            Cerr << description.DebugString() << Endl;
            auto& tabletStats = description.GetPathDescription().GetTableStats();

            UNIT_ASSERT_GT(tabletStats.GetRowCount(), 0);
            UNIT_ASSERT_GT(tabletStats.GetDataSize(), 0);
            UNIT_ASSERT_GT(tabletStats.GetPartCount(), 0);
            UNIT_ASSERT_GT(tabletStats.GetRowUpdates(), 0);
            UNIT_ASSERT_EQUAL(tabletStats.GetImmediateTxCompleted(), 10);
            UNIT_ASSERT_EQUAL(tabletStats.GetPlannedTxCompleted(), 2);
            UNIT_ASSERT_GT(tabletStats.GetLastAccessTime(), 0);
            UNIT_ASSERT_GT(tabletStats.GetLastUpdateTime(), 0);
        }

        {
            auto description = DescribePrivatePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/OlapStore/ColumnTable", true, true);
            Cerr << description.DebugString() << Endl;
            auto& tabletStats = description.GetPathDescription().GetTableStats();

            UNIT_ASSERT_GT(tabletStats.GetRowCount(), 0);
            UNIT_ASSERT_GT(tabletStats.GetDataSize(), 0);
            UNIT_ASSERT_GT(tabletStats.GetPartCount(), 0);
            UNIT_ASSERT_GT(tabletStats.GetLastAccessTime(), 0);
            UNIT_ASSERT_GT(tabletStats.GetLastUpdateTime(), 0);
        }

#if 0
        TestDropColumnTable(runtime, ++txId, "/MyRoot/OlapStore", "ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore/ColumnTable", false, NLs::PathNotExist);
        TestLsPathId(runtime, 3, NLs::PathStringEqual(""));

        TestDropOlapStore(runtime, ++txId, "/MyRoot", "OlapStore");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore", false, NLs::PathNotExist);
        TestLsPathId(runtime, 2, NLs::PathStringEqual(""));
#endif
    }

    Y_UNIT_TEST(Decimal) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableParameterizedDecimal(true));
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"_(
            Name: "OlapStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "data" Type: "Decimal(35,9)" }
                    KeyColumnNames: "timestamp"
                }
            }
        )_");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore", false, NLs::PathExist);
    }

    Y_UNIT_TEST(StoreStatsQuota) {
        TTestBasicRuntime runtime;

        TTestEnvOptions opts;
        opts.DisableStatsBatching(true);
        opts.EnablePersistentPartitionStats(true);
        opts.EnableTopicDiskSubDomainQuota(false);

        TTestEnv env(runtime, opts);
        runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD_COMPACTION, NActors::NLog::PRI_DEBUG);
        runtime.UpdateCurrentTime(TInstant::Now() - TDuration::Seconds(600));

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMaxReadStaleness(TDuration::Seconds(1));

        // disable stats batching
        auto& appData = runtime.GetAppData();
        appData.SchemeShardConfig.SetStatsBatchTimeoutMs(0);
        appData.SchemeShardConfig.SetStatsMaxBatchSize(0);
        runtime.GetAppData().ColumnShardConfig.SetDefaultCompactionPreset("tiling");

        // No LongTxService keeps a live registry here, so install a stand-in whose OldestCollectionTime
        // tracks the clock; otherwise the cleanup floor stays at 0 and deleted data is never collected.
        NKikimr::NTxUT::InstallTimingBasedSnapshotRegistry(runtime);

        // apply config via reboot
        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

        constexpr const char* databaseDescription = R"(
            DatabaseQuotas {
                data_size_hard_quota: 1000000
                data_size_soft_quota: 900000
            }
        )";

        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId,  "/MyRoot", TStringBuilder() << R"(
                Name: "SomeDatabase"
            )" << databaseDescription
        );

        const TString& olapSchema = defaultStoreSchema;

        const auto expectedStorePathId = GetNextLocalPathId(runtime, txId);
        TestCreateOlapStore(runtime, ++txId, "/MyRoot/SomeDatabase", olapSchema);
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/SomeDatabase/OlapStore", false, NLs::PathExist);
        TestLsPathId(runtime, expectedStorePathId, NLs::PathStringEqual("/MyRoot/SomeDatabase/OlapStore"));

        TString tableSchema = R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )";

        const auto expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase/OlapStore", tableSchema);
        env.TestWaitNotification(runtime, txId);

        ui64 pathId = 0;
        ui64 shardId = 0;
        NTxUT::TPlanStep planStep;
        auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
            auto& self = record.GetPathDescription().GetSelf();
            pathId = self.GetPathId();
            txId = self.GetCreateTxId() + 1;
            planStep = NTxUT::TPlanStep{self.GetCreateStep()};
            auto& sharding = record.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
            shardId = sharding.GetColumnShards()[0];
            UNIT_ASSERT_VALUES_EQUAL(record.GetPath(), "/MyRoot/SomeDatabase/OlapStore/ColumnTable");
        };

        TestLsPathId(runtime, expectedTablePathId, checkFn);
        UNIT_ASSERT(shardId);
        UNIT_ASSERT(pathId);
        UNIT_ASSERT(planStep.Val());
        {
            auto description = DescribePrivatePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase/OlapStore/ColumnTable", true, true);
            Cerr << description.DebugString() << Endl;
            auto& tabletStats = description.GetPathDescription().GetTableStats();

            UNIT_ASSERT(description.GetPathDescription().HasTableStats());
            UNIT_ASSERT_EQUAL(tabletStats.GetRowCount(), 0);
            UNIT_ASSERT_EQUAL(tabletStats.GetDataSize(), 0);
        }

        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", false, DEBUG_HINT);

        ui32 rowsInBatch = 100000;
        ui64 writeId = 0;
        TString data;

        {   // Write data directly into shard
            TActorId sender = runtime.AllocateEdgeActor();
            data = NTxUT::MakeTestBlob({0, rowsInBatch}, defaultYdbSchema, {}, { "timestamp" });
            TSet<ui64> txIds;
            for (ui32 i = 0; i < 100; ++i) {
                std::vector<ui64> writeIds;
                ++txId;
                // uncommitted data counts toward the quota, so the writes stop before the commits
                if (!NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId)) {
                    break;
                }
                planStep = NTxUT::ProposeCommit(runtime, sender, shardId, txId, writeIds, txId);
                txIds.insert(txId);
            }

            NTxUT::PlanCommit(runtime, sender, shardId, planStep, txIds);

            WaitTableStats(runtime, shardId);
            CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", true, DEBUG_HINT);

            // Check that writes will fail if quota is exceeded
            std::vector<ui64> writeIds;
            ++txId;
            YDB_LOG_VERIFY(!NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId));
            NTxUT::ProposeCommitFail(runtime, sender, shardId, txId, writeIds, txId);
        }

        {
            auto description = DescribePrivatePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase/OlapStore", true, true);
            Cerr << description.DebugString() << Endl;
            auto& tabletStats = description.GetPathDescription().GetTableStats();

            UNIT_ASSERT_GT(tabletStats.GetRowCount(), 0);
            UNIT_ASSERT_GT(tabletStats.GetDataSize(), 0);
            UNIT_ASSERT_GT(tabletStats.GetPartCount(), 0);
            UNIT_ASSERT_GT(tabletStats.GetRowUpdates(), 0);
            UNIT_ASSERT_EQUAL(tabletStats.GetImmediateTxCompleted(), 0);
            UNIT_ASSERT_GT(tabletStats.GetPlannedTxCompleted(), 0);
            UNIT_ASSERT_GT(tabletStats.GetLastAccessTime(), 0);
            UNIT_ASSERT_GT(tabletStats.GetLastUpdateTime(), 0);
        }

        {
            auto description = DescribePrivatePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase/OlapStore/ColumnTable", true, true);
            Cerr << description.DebugString() << Endl;
            auto& tabletStats = description.GetPathDescription().GetTableStats();

            UNIT_ASSERT_GT(tabletStats.GetRowCount(), 0);
            UNIT_ASSERT_GT(tabletStats.GetDataSize(), 0);
            UNIT_ASSERT_GT(tabletStats.GetPartCount(), 0);
            UNIT_ASSERT_GT(tabletStats.GetLastAccessTime(), 0);
            UNIT_ASSERT_GT(tabletStats.GetLastUpdateTime(), 0);
        }

        {
            std::vector<ui64> writeIds;
            TSet<ui64> txIds;
            ++txId;
            {
                bool delResult = NTxUT::WriteData(
                    runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Delete, txId);
                Y_UNUSED(delResult);
            }
            planStep = NTxUT::ProposeCommit(runtime, sender, shardId, txId, writeIds, txId);
            txIds.insert(txId);
            NTxUT::PlanCommit(runtime, sender, shardId, planStep, txIds);
        }

        csController->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        runtime.SimulateSleep(TDuration::Seconds(10));

        runtime.UpdateCurrentTime(TInstant::Now() - TDuration::Seconds(500));
        {
            std::vector<ui64> writeIds;
            TSet<ui64> txIds;
            ++txId;
            {
                data = NTxUT::MakeTestBlob({ 0, 1 }, defaultYdbSchema, {}, { "timestamp" });
                bool delResult = NTxUT::WriteData(
                    runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Delete, txId);
                Y_UNUSED(delResult);
            }
            planStep = NTxUT::ProposeCommit(runtime, sender, shardId, txId, writeIds, txId);
            txIds.insert(txId);
            NTxUT::PlanCommit(runtime, sender, shardId, planStep, txIds);
        }
        runtime.SimulateSleep(TDuration::Seconds(10));

        WaitTableStats(runtime, shardId);
        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", false, DEBUG_HINT);
    }

    Y_UNIT_TEST(StoreStatsSmallBlobsCountQuota) {
        StoreStatsSmallBlobsQuotaImpl(/*checkCount=*/true);
    }

    Y_UNIT_TEST(StoreStatsSmallBlobsVolumeQuota) {
        StoreStatsSmallBlobsQuotaImpl(/*checkCount=*/false);
    }

    Y_UNIT_TEST(DropColumnTableResetsSmallBlobsCounters) {
        TTestBasicRuntime runtime;

        TTestEnvOptions opts;
        opts.DisableStatsBatching(true);
        opts.EnablePersistentPartitionStats(true);
        TTestEnv env(runtime, opts);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));

        auto& appData = runtime.GetAppData();
        appData.SmallBlobsQuotaConfig.SetSmallBlobSizeThresholdBytes(1'000'000'000);

        TActorId sender = runtime.AllocateEdgeActor();

        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "SomeDatabase"
        )");
        env.TestWaitNotification(runtime, txId);

        const auto expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase", R"(
            Name: "Table"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        ui64 pathId = 0;
        ui64 shardId = 0;
        NTxUT::TPlanStep planStep;
        auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
            auto& self = record.GetPathDescription().GetSelf();
            pathId = self.GetPathId();
            txId = self.GetCreateTxId() + 1;
            planStep = NTxUT::TPlanStep{self.GetCreateStep()};
            auto& sharding = record.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
            shardId = sharding.GetColumnShards()[0];
            UNIT_ASSERT_VALUES_EQUAL(record.GetPath(), "/MyRoot/SomeDatabase/Table");
        };
        TestLsPathId(runtime, expectedTablePathId, checkFn);
        UNIT_ASSERT(shardId);
        UNIT_ASSERT(pathId);
        UNIT_ASSERT(planStep.Val());

        const ui32 rowsInBatch = 100000;
        const TString data = NTxUT::MakeTestBlob({0, rowsInBatch}, defaultYdbSchema, {}, {"timestamp"});
        constexpr ui32 batchCount = 3;
        for (ui32 i = 0; i < batchCount; ++i) {
            std::vector<ui64> writeIds;
            ++txId;
            UNIT_ASSERT(NTxUT::WriteData(runtime, sender, shardId, i + 1, pathId, data, defaultYdbSchema, &writeIds,
                NEvWrite::EModificationType::Upsert, txId));
            planStep = NTxUT::ProposeCommit(runtime, sender, shardId, txId, writeIds, txId);
            NTxUT::PlanCommit(runtime, sender, shardId, planStep, {txId});
        }

        WaitTableStats(runtime, shardId);

        const auto waitForCounter = [&](const TString& name, ui64 minValue) {
            for (int i = 0; i < 30; ++i) {
                runtime.SimulateSleep(TDuration::Seconds(1));
                if (GetSimpleCounter(runtime, name) >= minValue) {
                    return;
                }
            }
            UNIT_FAIL("counter " << name << " did not reach " << minValue << "; " << DEBUG_HINT);
        };

        waitForCounter("SchemeShard/SmallBlobsCount", 1);
        waitForCounter("SchemeShard/SmallBlobsVolumeBytes", 1);

        const ui64 smallBlobsCountBefore = GetSimpleCounter(runtime, "SchemeShard/SmallBlobsCount");
        const ui64 smallBlobsVolumeBefore = GetSimpleCounter(runtime, "SchemeShard/SmallBlobsVolumeBytes");
        UNIT_ASSERT_GT_C(smallBlobsCountBefore, 0, DEBUG_HINT);
        UNIT_ASSERT_GT_C(smallBlobsVolumeBefore, 0, DEBUG_HINT);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase", "Table");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/SomeDatabase/Table", false, NLs::PathNotExist);

        CheckSimpleCounter(runtime, "SchemeShard/SmallBlobsCount", 0);
        CheckSimpleCounter(runtime, "SchemeShard/SmallBlobsVolumeBytes", 0);
    }

    Y_UNIT_TEST(UncommittedPortionsExceedSmallBlobsQuota) {
        TTestBasicRuntime runtime;

        TTestEnvOptions opts;
        opts.DisableStatsBatching(true);
        opts.EnablePersistentPartitionStats(true);
        TTestEnv env(runtime, opts);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));

        auto& appData = runtime.GetAppData();
        appData.FeatureFlags.SetEnableSmallBlobsQuotaEnforcement(true);
        appData.SmallBlobsQuotaConfig.SetSmallBlobSizeThresholdBytes(1'000'000'000);
        // the 1 GiB disk quota below scales the per-10TiB count by 1/10240
        constexpr ui64 hardCountQuota = 5;
        appData.SmallBlobsQuotaConfig.SetCountPer10TiB(hardCountQuota * 10240);
        appData.SmallBlobsQuotaConfig.SetVolumeBytesPer10TiB(0);

        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "SomeDatabase"
            DatabaseQuotas {
                data_size_hard_quota: 1073741824
                data_size_soft_quota: 1000000000
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase", R"(
            Name: "Table"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        ui64 pathId = 0;
        ui64 shardId = 0;
        auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
            pathId = record.GetPathDescription().GetSelf().GetPathId();
            txId = record.GetPathDescription().GetSelf().GetCreateTxId() + 1;
            auto& sharding = record.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
            shardId = sharding.GetColumnShards()[0];
        };
        TestLsPathId(runtime, expectedTablePathId, checkFn);
        UNIT_ASSERT(shardId);
        UNIT_ASSERT(pathId);

        const TString data = NTxUT::MakeTestBlob({0, 100000}, defaultYdbSchema, {}, {"timestamp"});
        ui64 writeId = 0;
        std::vector<ui64> uncommittedLockIds;
        for (;;) {
            UNIT_ASSERT_C(uncommittedLockIds.size() < 6 * hardCountQuota, "uncommitted portions never exceeded the small-blobs quota; " << DEBUG_HINT);
            ++txId;
            NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, nullptr,
                NEvWrite::EModificationType::Upsert, txId, TDuration::Seconds(1));
            const auto status = NTxUT::WaitWriteResult(runtime, shardId);
            if (status == NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED) {
                break;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(status, ui32(NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED), DEBUG_HINT);
            uncommittedLockIds.push_back(txId);
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        CheckSmallBlobsQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", true, DEBUG_HINT);

        ui64 planStep = 0;
        TSet<ui64> txIds;
        for (const ui64 lockId : uncommittedLockIds) {
            std::vector<ui64> writeIds;
            planStep = std::max(planStep, NTxUT::ProposeCommit(runtime, sender, shardId, lockId, writeIds, lockId).Val());
            txIds.insert(lockId);
        }
        NTxUT::PlanCommit(runtime, sender, shardId, NTxUT::TPlanStep{planStep}, txIds);
    }

    Y_UNIT_TEST(DropColumnTableWithLocalIndexesViaDropTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        // Record the initial path count to verify cleanup later.
        ui64 initialPathCount = DescribePath(runtime, "/MyRoot")
            .GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateColumnTable(runtime, ++txId, "/MyRoot",
            NLocalIndexes::OlapTableWithBloomAndNgramIndexes("Table"));
        env.TestWaitNotification(runtime, txId);

        NLocalIndexes::CheckOlapTableWithBloomAndNgramIndexesReady(runtime, "/MyRoot/Table");

        // 3 new paths: the table + 2 index children.
        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
            NLs::PathsInsideDomain(initialPathCount + 3),
        });

        // Drop the table using DropTableRequest (ESchemeOpDropTable)
        auto* dropEv = DropTableRequest(++txId, "/MyRoot", "Table");
        AsyncSend(runtime, TTestTxConfig::SchemeShard, dropEv);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusAccepted}});
        env.TestWaitNotification(runtime, txId);

        // Table and its index children should all be gone.
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/idx_bloom"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/idx_ngram"), {NLs::PathNotExist});

        // Path count must return to the initial value — no orphaned children.
        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
            NLs::PathsInsideDomain(initialPathCount),
        });
    }

    Y_UNIT_TEST(MoveNonExistentTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestMoveTable(runtime, ++txId, "/MyRoot/MyDir/non_existent", "/MyRoot/MyDir/something",
            {NKikimrScheme::StatusPathDoesNotExist});
    }

    Y_UNIT_TEST(MoveTableStats) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableMoveColumnTable(true);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));

        TActorId sender = runtime.AllocateEdgeActor();
        {
            auto& appData = runtime.GetAppData();
            appData.SchemeShardConfig.SetStatsBatchTimeoutMs(0);
            appData.SchemeShardConfig.SetStatsMaxBatchSize(0);
            // apply config via reboot
            GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);
        }

        ui64 txId = 100;

        const auto initialTablePath = "/MyRoot/" + defaultTableName;
        const auto movedTablePath = "/MyRoot/MovedColumnTable";

        const auto expectedTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        ui64 pathId = 0;
        ui64 shardId = 0;
        auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
            auto& sharding = record.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(record.GetPath(), initialTablePath);
            pathId = record.GetPathId();
            UNIT_ASSERT_VALUES_EQUAL(pathId, expectedTablePathId);
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
            shardId = sharding.GetColumnShards()[0];
        };
        TestLsPathId(runtime, expectedTablePathId, checkFn);
        UNIT_ASSERT(shardId);

        const ui32 rowsInBatch = 100000;
        {   // Write data directly into shard
            const auto& data = NTxUT::MakeTestBlob({ 0, rowsInBatch }, defaultYdbSchema, {}, { "timestamp" });
            ui64 writeId = 0;
            std::vector<ui64> writeIds;
            txId = 200;
            NTxUT::WriteData(runtime, sender, shardId, ++writeId, expectedTablePathId, data, defaultYdbSchema, &writeIds,
                NEvWrite::EModificationType::Upsert, 0);
        }

        const auto& checkStat = [&](const TString& tablePath) -> bool {
            for (auto i = 0; i != 60; ++i) {
                runtime.SimulateSleep(TDuration::Seconds(1));
                auto description = DescribePrivatePath(runtime, TTestTxConfig::SchemeShard, tablePath);
                auto& tabletStats = description.GetPathDescription().GetTableStats();
                if (tabletStats.GetRowCount() == rowsInBatch) {
                    return true;
                }
            }
            return false;
        };

        UNIT_ASSERT(checkStat(initialTablePath));

        const auto expectedMovedTablePathId = GetNextLocalPathId(runtime, txId);

        TestMoveTable(runtime, ++txId, initialTablePath, movedTablePath);

        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, initialTablePath, false, NLs::PathNotExist);

        TestLsPathId(runtime, expectedMovedTablePathId, NLs::PathStringEqual(movedTablePath));

        UNIT_ASSERT(checkStat(movedTablePath));
    }

    Y_UNIT_TEST(MoveTableStatsQuota) {
        TTestBasicRuntime runtime;

        TTestEnvOptions opts;
        opts.DisableStatsBatching(true);
        opts.EnablePersistentPartitionStats(true);
        opts.EnableTopicDiskSubDomainQuota(false);

        TTestEnv env(runtime, opts);
        runtime.GetAppData().FeatureFlags.SetEnableMoveColumnTable(true);
        runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);
        runtime.UpdateCurrentTime(TInstant::Now() - TDuration::Seconds(600));

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMaxReadStaleness(TDuration::Seconds(1));

        auto& appData = runtime.GetAppData();
        appData.SchemeShardConfig.SetStatsBatchTimeoutMs(0);
        appData.SchemeShardConfig.SetStatsMaxBatchSize(0);

        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

        constexpr const char* databaseDescription = R"(
            DatabaseQuotas {
                data_size_hard_quota: 1000000
                data_size_soft_quota: 900000
            }
        )";

        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId,  "/MyRoot", TStringBuilder() << R"(
                Name: "SomeDatabase"
            )" << databaseDescription
        );

        const TString tableSchema = R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase/", tableSchema);
        env.TestWaitNotification(runtime, txId);

        ui64 pathId = 0;
        ui64 shardId = 0;
        NTxUT::TPlanStep planStep;
        {
            auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                auto& self = record.GetPathDescription().GetSelf();
                pathId = self.GetPathId();
                txId = self.GetCreateTxId() + 1;
                planStep = NTxUT::TPlanStep{self.GetCreateStep()};
                auto& sharding = record.GetPathDescription().GetColumnTableDescription().GetSharding();
                UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
                shardId = sharding.GetColumnShards()[0];
            };
            TestDescribeResult(DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase/ColumnTable"), {checkFn});
        }
        UNIT_ASSERT(shardId);
        UNIT_ASSERT(pathId);
        UNIT_ASSERT(planStep.Val());

        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", false, DEBUG_HINT);

        ui32 rowsInBatch = 100000;
        ui64 writeId = 0;

        {   // Write data directly into shard to exceed quota
            TActorId sender = runtime.AllocateEdgeActor();
            TString data = NTxUT::MakeTestBlob({0, rowsInBatch}, defaultYdbSchema, {}, { "timestamp" });
            TSet<ui64> txIds;
            for (ui32 i = 0; i < 100; ++i) {
                std::vector<ui64> writeIds;
                ++txId;
                if (!NTxUT::WriteData(runtime, sender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId)) {
                    break;
                }
                planStep = NTxUT::ProposeCommit(runtime, sender, shardId, txId, writeIds, txId);
                txIds.insert(txId);
            }

            NTxUT::PlanCommit(runtime, sender, shardId, planStep, txIds);

            WaitTableStats(runtime, shardId);
            CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", true, DEBUG_HINT);
        }

        ui64 totalBytesBefore = 0;
        {
            auto description = DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase");
            auto& diskSpaceUsage = description.GetPathDescription().GetDomainDescription().GetDiskSpaceUsage();
            totalBytesBefore = diskSpaceUsage.GetTables().GetTotalSize();
            UNIT_ASSERT_GT_C(totalBytesBefore, 0, DEBUG_HINT);
        }

        ++txId;
        TestMoveTable(runtime, txId, "/MyRoot/SomeDatabase/ColumnTable", "/MyRoot/SomeDatabase/MovedColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/SomeDatabase/ColumnTable", false, NLs::PathNotExist);

        WaitTableStats(runtime, shardId);

        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", true, DEBUG_HINT);

        {
            auto description = DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase");
            auto& diskSpaceUsage = description.GetPathDescription().GetDomainDescription().GetDiskSpaceUsage();
            ui64 totalBytesAfter = diskSpaceUsage.GetTables().GetTotalSize();
            UNIT_ASSERT_GT_C(totalBytesAfter, 0, DEBUG_HINT << ", DiskSpaceTablesTotalBytes should not be zero after move");
            UNIT_ASSERT_VALUES_EQUAL_C(totalBytesAfter, totalBytesBefore,
                DEBUG_HINT << ", DiskSpaceTablesTotalBytes should be preserved after move");
        }

        TestDropColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase", "MovedColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/SomeDatabase/MovedColumnTable", false, NLs::PathNotExist);

        {
            auto description = DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase");
            auto& diskSpaceUsage = description.GetPathDescription().GetDomainDescription().GetDiskSpaceUsage();
            ui64 totalBytesAfterDrop = diskSpaceUsage.GetTables().GetTotalSize();
            UNIT_ASSERT_VALUES_EQUAL_C(totalBytesAfterDrop, 0,
                DEBUG_HINT << ", DiskSpaceTablesTotalBytes should be zero after drop");
        }

        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", false, DEBUG_HINT);
    }

    Y_UNIT_TEST(ReadOnlyCopyColumnTableDiskQuota) {
        TTestBasicRuntime runtime;

        TTestEnvOptions opts;
        opts.DisableStatsBatching(true);
        opts.EnablePersistentPartitionStats(true);
        opts.EnableTopicDiskSubDomainQuota(false);

        TTestEnv env(runtime, opts);
        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);
        runtime.UpdateCurrentTime(TInstant::Now() - TDuration::Seconds(600));

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMaxReadStaleness(TDuration::Seconds(1));

        auto& appData = runtime.GetAppData();
        appData.SchemeShardConfig.SetStatsBatchTimeoutMs(0);
        appData.SchemeShardConfig.SetStatsMaxBatchSize(0);

        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

        constexpr const char* databaseDescription = R"(
            DatabaseQuotas {
                data_size_hard_quota: 1000000
                data_size_soft_quota: 900000
            }
        )";

        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
                Name: "SomeDatabase"
            )" << databaseDescription
        );

        const TString tableSchema = R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase/", tableSchema);
        env.TestWaitNotification(runtime, txId);

        ui64 pathId = 0;
        ui64 shardId = 0;
        NTxUT::TPlanStep planStep;
        {
            auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                auto& self = record.GetPathDescription().GetSelf();
                pathId = self.GetPathId();
                txId = self.GetCreateTxId() + 1;
                planStep = NTxUT::TPlanStep{self.GetCreateStep()};
                auto& sharding = record.GetPathDescription().GetColumnTableDescription().GetSharding();
                UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
                shardId = sharding.GetColumnShards()[0];
            };
            TestDescribeResult(DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase/ColumnTable"), {checkFn});
        }
        UNIT_ASSERT(shardId);
        UNIT_ASSERT(pathId);
        UNIT_ASSERT(planStep.Val());

        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", false, DEBUG_HINT);

        ui32 rowsInBatch = 100000;
        ui64 writeId = 0;

        {
            TActorId writeSender = runtime.AllocateEdgeActor();
            TString data = NTxUT::MakeTestBlob({0, rowsInBatch}, defaultYdbSchema, {}, { "timestamp" });
            TSet<ui64> txIds;
            for (ui32 i = 0; i < 100; ++i) {
                std::vector<ui64> writeIds;
                ++txId;
                if (!NTxUT::WriteData(runtime, writeSender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId)) {
                    break;
                }
                planStep = NTxUT::ProposeCommit(runtime, writeSender, shardId, txId, writeIds, txId);
                txIds.insert(txId);
            }

            NTxUT::PlanCommit(runtime, writeSender, shardId, planStep, txIds);

            WaitTableStats(runtime, shardId);
            CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", true, DEBUG_HINT);
        }

        const auto getTotalBytes = [&]() -> ui64 {
            auto description = DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase");
            return description.GetPathDescription().GetDomainDescription().GetDiskSpaceUsage().GetTables().GetTotalSize();
        };

        const ui64 totalBytesBefore = getTotalBytes();
        UNIT_ASSERT_GT_C(totalBytesBefore, 0, DEBUG_HINT);

        TestCopyColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase", "ColumnTableCopy", "/MyRoot/SomeDatabase/ColumnTable");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/SomeDatabase/ColumnTableCopy", false, NLs::PathExist);

        WaitTableStats(runtime, shardId);

        {
            const ui64 totalBytesAfterCopy = getTotalBytes();
            UNIT_ASSERT_VALUES_EQUAL_C(totalBytesAfterCopy, totalBytesBefore,
                DEBUG_HINT << ", backup copy must not change DiskSpaceTablesTotalBytes");
        }
        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", true, DEBUG_HINT);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase", "ColumnTableCopy");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/SomeDatabase/ColumnTableCopy", false, NLs::PathNotExist);

        WaitTableStats(runtime, shardId);

        {
            const ui64 totalBytesAfterDropCopy = getTotalBytes();
            UNIT_ASSERT_VALUES_EQUAL_C(totalBytesAfterDropCopy, totalBytesBefore,
                DEBUG_HINT << ", DiskSpaceTablesTotalBytes must be preserved after dropping backup copy"
                           << ", got=" << totalBytesAfterDropCopy << ", expected=" << totalBytesBefore);
        }
        // Source table still holds the data that exceeded the quota.
        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", true, DEBUG_HINT);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase", "ColumnTable");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/SomeDatabase/ColumnTable", false, NLs::PathNotExist);

        {
            const ui64 totalBytesAfterDropSource = getTotalBytes();
            UNIT_ASSERT_VALUES_EQUAL_C(totalBytesAfterDropSource, 0,
                DEBUG_HINT << ", DiskSpaceTablesTotalBytes should be zero after dropping source");
        }
        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", false, DEBUG_HINT);
    }

    Y_UNIT_TEST(ReadOnlyCopyColumnTableDiskQuotaStuckAfterDropSource) {
        TTestBasicRuntime runtime;

        TTestEnvOptions opts;
        opts.DisableStatsBatching(true);
        opts.EnablePersistentPartitionStats(true);
        opts.EnableTopicDiskSubDomainQuota(false);

        TTestEnv env(runtime, opts);
        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);
        runtime.UpdateCurrentTime(TInstant::Now() - TDuration::Seconds(600));

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMaxReadStaleness(TDuration::Seconds(1));

        auto& appData = runtime.GetAppData();
        appData.SchemeShardConfig.SetStatsBatchTimeoutMs(0);
        appData.SchemeShardConfig.SetStatsMaxBatchSize(0);

        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

        constexpr const char* databaseDescription = R"(
            DatabaseQuotas {
                data_size_hard_quota: 1000000
                data_size_soft_quota: 900000
            }
        )";

        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
                Name: "SomeDatabase"
            )" << databaseDescription
        );

        const TString tableSchema = R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )";

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase/", tableSchema);
        env.TestWaitNotification(runtime, txId);

        ui64 pathId = 0;
        ui64 shardId = 0;
        NTxUT::TPlanStep planStep;
        {
            auto checkFn = [&](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                auto& self = record.GetPathDescription().GetSelf();
                pathId = self.GetPathId();
                txId = self.GetCreateTxId() + 1;
                planStep = NTxUT::TPlanStep{self.GetCreateStep()};
                auto& sharding = record.GetPathDescription().GetColumnTableDescription().GetSharding();
                UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
                shardId = sharding.GetColumnShards()[0];
            };
            TestDescribeResult(DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase/ColumnTable"), {checkFn});
        }
        UNIT_ASSERT(shardId);
        UNIT_ASSERT(pathId);
        UNIT_ASSERT(planStep.Val());

        {
            TActorId writeSender = runtime.AllocateEdgeActor();
            TString data = NTxUT::MakeTestBlob({0, 100000}, defaultYdbSchema, {}, { "timestamp" });
            ui64 writeId = 0;
            TSet<ui64> txIds;
            for (ui32 i = 0; i < 100; ++i) {
                std::vector<ui64> writeIds;
                ++txId;
                if (!NTxUT::WriteData(runtime, writeSender, shardId, ++writeId, pathId, data, defaultYdbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId)) {
                    break;
                }
                planStep = NTxUT::ProposeCommit(runtime, writeSender, shardId, txId, writeIds, txId);
                txIds.insert(txId);
            }
            NTxUT::PlanCommit(runtime, writeSender, shardId, planStep, txIds);
            WaitTableStats(runtime, shardId);
            CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", true, DEBUG_HINT);
        }

        TestCopyColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase", "ColumnTableCopy", "/MyRoot/SomeDatabase/ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase", "ColumnTable");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/SomeDatabase/ColumnTable", false, NLs::PathNotExist);

        {
            auto description = DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase");
            const ui64 totalBytes = description.GetPathDescription().GetDomainDescription().GetDiskSpaceUsage().GetTables().GetTotalSize();
            UNIT_ASSERT_VALUES_EQUAL_C(totalBytes, 0, DEBUG_HINT << ", usage should be zero after dropping source");
        }
        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", false, DEBUG_HINT);

        // Drop leftover backup copy. Must not re-introduce bogus usage / DiskQuotaExceeded.
        TestDropColumnTable(runtime, ++txId, "/MyRoot/SomeDatabase", "ColumnTableCopy");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/SomeDatabase/ColumnTableCopy", false, NLs::PathNotExist);

        {
            auto description = DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase");
            const auto& disk = description.GetPathDescription().GetDomainDescription().GetDiskSpaceUsage().GetTables();
            UNIT_ASSERT_VALUES_EQUAL_C(disk.GetTotalSize(), 0,
                DEBUG_HINT << ", usage must stay zero after dropping backup copy"
                           << ", TotalSize=" << disk.GetTotalSize()
                           << ", DataSize=" << disk.GetDataSize());
        }
        CheckQuotaExceedance(runtime, TTestTxConfig::SchemeShard, "/MyRoot/SomeDatabase", false, DEBUG_HINT);
    }

    Y_UNIT_TEST(ColumnTableCopyCompletesOnSSBeforeColumnShardProgressScanFails) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto csControllerGuard = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);

        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        ui64 srcPathId = 0;
        ui64 shardId = 0;
        NOlap::TSnapshot lastSnapshot{0, 0};
        {
            const auto describe = DescribePath(runtime, "/MyRoot/ColumnTable");
            TestDescribeResult(describe, {NLs::PathExist});
            srcPathId = describe.GetPathId();
            const auto& sharding = describe.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
            shardId = sharding.GetColumnShards()[0];
        }

        {
            TActorId sender = runtime.AllocateEdgeActor();
            const std::vector<NArrow::NTest::TTestColumn> ydbSchema = {
                NArrow::NTest::TTestColumn("timestamp", NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp)).SetNullable(false),
                NArrow::NTest::TTestColumn("value", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8)),
            };
            const auto data = NTxUT::MakeTestBlob({0, 100}, ydbSchema, {}, {"timestamp"});
            ui64 writeId = 0;
            std::vector<ui64> writeIds;
            const ui64 writeTxId = ++txId;
            NTxUT::WriteData(runtime, sender, shardId, ++writeId, srcPathId, data, ydbSchema, &writeIds, NEvWrite::EModificationType::Upsert, writeTxId);
            const auto planStep = NTxUT::ProposeCommit(runtime, sender, shardId, writeTxId, writeIds, writeTxId);
            NTxUT::PlanCommit(runtime, sender, shardId, planStep, {writeTxId});
            lastSnapshot = NOlap::TSnapshot(planStep, writeTxId);
        }

        const ui64 copyTxId = ++txId;
        TBlockEvents<NKikimr::TEvTxProcessing::TEvPlanStep> planBlocker(runtime,
            [shardId](const NKikimr::TEvTxProcessing::TEvPlanStep::TPtr& ev) {
                return ev->Get()->Record.GetTabletID() == shardId;
            });

        AsyncConsistentCopyTables(runtime, copyTxId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/ColumnTable"
                DstPath: "/MyRoot/ColumnTableCopy"
                IsBackup: true
            }
        )");

        runtime.WaitFor("copy plan step blocked", [&]() { return !planBlocker.empty(); });
        env.SimulateSleep(runtime, TDuration::Seconds(1));

        UNIT_ASSERT_C(
            !IsSchemeTxCompleted(runtime, copyTxId),
            "read-only copy must not complete on SS while ColumnShard copy plan step is blocked");

        planBlocker.Stop().Unblock(1);
        env.TestWaitNotification(runtime, copyTxId);

        const ui64 copyPathId = DescribePath(runtime, "/MyRoot/ColumnTableCopy").GetPathId();

        NTxUT::TShardReader reader(runtime, shardId, copyPathId, lastSnapshot);
        reader.SetReplyColumnIds({1, 2});
        const auto batch = reader.ReadAll();
        UNIT_ASSERT_C(!reader.IsError(), reader.GetErrors().empty() ? "scan failed" : reader.GetErrors().front().message());
        UNIT_ASSERT(batch);
        UNIT_ASSERT_VALUES_EQUAL(batch->num_rows(), 100);
        Y_UNUSED(csControllerGuard);
    }

    // YDBBUGS-1197: ColumnShard can finish the planned tx and report completion before SchemeShard
    // has applied the same plan step. The operation is still in TPropose, which accepts an early
    // DataShard schema-changed but aborts on TEvColumnShard::TEvNotifyTxCompletionResult.
    Y_UNIT_TEST(EarlyColumnShardCompletionWhileAlterInPropose) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        ui64 shardId = 0;
        {
            const auto describe = DescribePath(runtime, "/MyRoot/ColumnTable");
            const auto& sharding = describe.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
            shardId = sharding.GetColumnShards()[0];
        }

        const ui64 alterTxId = ++txId;
        TBlockEvents<NKikimr::TEvTxProcessing::TEvPlanStep> planBlocker(runtime,
            [alterTxId](const NKikimr::TEvTxProcessing::TEvPlanStep::TPtr& ev) {
                const auto& record = ev->Get()->Record;
                if (record.GetTabletID() != TTestTxConfig::SchemeShard) {
                    return false;
                }
                for (size_t i = 0; i < record.TransactionsSize(); ++i) {
                    if (record.GetTransactions(i).GetTxId() == alterTxId) {
                        return true;
                    }
                }
                return false;
            });

        AsyncAlterColumnTable(runtime, alterTxId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema {
                AddColumns { Name: "extra" Type: "Uint64" }
            }
        )");

        runtime.WaitFor("alter plan step blocked on schemeshard", [&] { return !planBlocker.empty(); });
        UNIT_ASSERT_C(!IsSchemeTxCompleted(runtime, alterTxId),
            "alter must still be in TPropose while its plan step is held");

        // Deliver the completion before the held plan is released. Dispatching here must not
        // apply the plan: it stays in the blocker until Unblock.
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor(),
            new TEvColumnShard::TEvNotifyTxCompletionResult(shardId, alterTxId));
        env.SimulateSleep(runtime, TDuration::Seconds(1));

        UNIT_ASSERT_C(!IsSchemeTxCompleted(runtime, alterTxId),
            "early completion reply must not finish the alter before the plan step");

        planBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, alterTxId);

        bool found = false;
        const auto describe = DescribePath(runtime, "/MyRoot/ColumnTable");
        for (const auto& column : describe.GetPathDescription().GetColumnTableDescription().GetSchema().GetColumns()) {
            if (column.GetName() == "extra") {
                found = true;
            }
        }
        UNIT_ASSERT_C(found, "alter must commit after an early ColumnShard completion reply");
    }

    // YDBBUGS-1197: TEvNotifyTxCompletion stays bound to the pipe after ColumnShard has replied, so a pipe
    // reconnect resends it. A restarted ColumnShard no longer knows the finished tx and replies with
    // Success: false, which reaches the part in TWaitCopiedPathPublication before its ProgressState has run.
    Y_UNIT_TEST(LateColumnShardCompletionAfterRestartWhileCopyWaitsPublication) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        ui64 shardId = 0;
        {
            const auto describe = DescribePath(runtime, "/MyRoot/ColumnTable");
            const auto& sharding = describe.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
            shardId = sharding.GetColumnShards()[0];
        }

        const ui64 copyTxId = ++txId;
        ui32 completions = 0;
        ui32 failedCompletions = 0;
        auto completionObserver = runtime.AddObserver<TEvColumnShard::TEvNotifyTxCompletionResult>(
            [&](TEvColumnShard::TEvNotifyTxCompletionResult::TPtr& ev) {
                const auto& record = ev->Get()->Record;
                if (record.GetTxId() != copyTxId || record.GetOrigin() != shardId) {
                    return;
                }
                ++completions;
                if (record.HasOpResult() && !record.GetOpResult().GetSuccess()) {
                    ++failedCompletions;
                }
            });

        TBlockEvents<TEvPrivate::TEvProgressOperation> progressBlocker(runtime, [&](const auto& ev) {
            // Private event ids can collide with events from other actors.
            const auto* progress = dynamic_cast<const TEvPrivate::TEvProgressOperation*>(ev->GetBase());
            return completions > 0 && progress && progress->TxId == copyTxId;
        });

        AsyncCopyColumnTable(runtime, copyTxId, "/MyRoot", "Copy", "/MyRoot/ColumnTable");

        runtime.WaitFor("copy switched to TWaitCopiedPathPublication", [&] { return !progressBlocker.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(completions, 1);
        UNIT_ASSERT_VALUES_EQUAL(failedCompletions, 0);

        RebootTablet(runtime, shardId, runtime.AllocateEdgeActor());

        runtime.WaitFor("completion resent after ColumnShard restart", [&] { return failedCompletions > 0; });
        env.SimulateSleep(runtime, TDuration::Seconds(1));

        progressBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, copyTxId);

        TestLs(runtime, "/MyRoot/Copy", false, NLs::PathExist);
    }

    Y_UNIT_TEST(AlterStoreUnknownPresetRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);

        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "unknown"
                AlterSchema {
                    AddColumns { Name: "comment" Type: "Utf8" }
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusInvalidParameter, "Cannot alter unknown schema preset 'unknown'")});

        TestLs(runtime, "/MyRoot/OlapStore", false, NLs::PathExist);
    }

    Y_UNIT_TEST(CreateColumnTableInStoreUnderOperationRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);

        const ui64 storeTxId = ++txId;
        TBlockEvents<TEvColumnShard::TEvProposeTransaction> storeProposals(runtime,
            [storeTxId](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
                return ev->Get()->Record.GetTxId() == storeTxId;
            });
        TestAlterOlapStore(runtime, storeTxId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema {
                    AddColumns { Name: "comment" Type: "Utf8" }
                }
            }
        )");
        runtime.WaitFor("store ALTER proposal blocked", [&]() { return !storeProposals.empty(); });

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "TableUnderOp"
            ColumnShardCount: 1
        )", {NKikimrScheme::StatusMultipleModifications});

        storeProposals.Stop().Unblock();
        env.TestWaitNotification(runtime, storeTxId);
        TestLs(runtime, "/MyRoot/OlapStore/TableUnderOp", false, NLs::PathNotExist);
    }

    Y_UNIT_TEST(UnsupportedColumnStorageIdRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true StorageId: "garbage" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Unsupported STORAGE_ID 'garbage' for column 'timestamp'")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" StorageId: "__DEFAULT" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "MemoryTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true StorageId: "__MEMORY" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true StorageId: "__LOCAL_METADATA" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Unsupported STORAGE_ID '__LOCAL_METADATA' for column 'timestamp'")});

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema {
                AlterColumns { Name: "data" StorageId: "tier1" }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Unsupported STORAGE_ID 'tier1' for column 'data'")});
    }

    Y_UNIT_TEST(MalformedSchemaIndexesRejectedOnCreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadTable"
            ColumnShardCount: 1
            Schema {
                Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                Columns { Id: 2 Name: "data" Type: "Utf8" }
                KeyColumnNames: "id"
                Indexes {
                    Id: 3 Name: "dup" ClassName: "BLOOM_FILTER"
                    BloomFilter { ColumnIds: [2] FalsePositiveProbability: 0.01 }
                }
                Indexes {
                    Id: 4 Name: "dup" ClassName: "BLOOM_FILTER"
                    BloomFilter { ColumnIds: [2] FalsePositiveProbability: 0.01 }
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Duplicate index name: dup")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadTable"
            ColumnShardCount: 1
            Schema {
                Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                Columns { Id: 2 Name: "data" Type: "Utf8" }
                KeyColumnNames: "id"
                Indexes {
                    Name: "no_id" ClassName: "BLOOM_FILTER"
                    BloomFilter { ColumnIds: [2] FalsePositiveProbability: 0.01 }
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Incorrect index 'no_id'")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadTable"
            ColumnShardCount: 1
            Schema {
                Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                Columns { Id: 2 Name: "data" Type: "Utf8" }
                KeyColumnNames: "id"
                Indexes {
                    Id: 3 Name: "bogus" ClassName: "BOGUS" BloomFilter { ColumnIds: [2] }
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "unknown class name 'BOGUS'")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadTable"
            ColumnShardCount: 1
            Schema {
                Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                Columns { Id: 2 Name: "data" Type: "Utf8" }
                KeyColumnNames: "id"
                Indexes {
                    Id: 3 Name: "noclass"
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Incorrect index 'noclass'")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadTable"
            ColumnShardCount: 1
            Schema {
                Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                Columns { Id: 2 Name: "data" Type: "Utf8" }
                KeyColumnNames: "id"
                Indexes {
                    Id: 3 Name: "nopayload" ClassName: "BLOOM_FILTER"
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Incorrect index 'nopayload'")});
    }

    Y_UNIT_TEST(UnknownUpsertIndexClassRejectedOnAlter) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema {
                UpsertIndexes {
                    Name: "bad" ClassName: "BOGUS"
                    StorageId: "__LOCAL_METADATA" InheritPortionStorage: false
                    MinMaxIndex { ColumnName: "data" }
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Unknown or unparsed index class name 'BOGUS' for index 'bad'")});

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema {
                UpsertIndexes {
                    Name: "bad2"
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Failed to convert index 'bad2' to altering config")});
    }

    Y_UNIT_TEST(CraftedShardingInfoRejectedOnCreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadSharding"
            ColumnShardCount: 2
            Sharding {
                ShardsInfo { TabletId: 1001 SequenceIdx: 1 ShardingVersion: 1 }
                ShardsInfo { TabletId: 1002 SequenceIdx: 1 ShardingVersion: 1 }
            }
            Schema {
                Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "duplicate sequence_idx 1 in sharding shards_info")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadSharding"
            ColumnShardCount: 2
            Sharding {
                ShardsInfo { TabletId: 1001 SequenceIdx: 1 ShardingVersion: 1 }
                ShardsInfo { TabletId: 1001 SequenceIdx: 2 ShardingVersion: 1 }
            }
            Schema {
                Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "duplicate tablet id 1001 in sharding shards_info")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadSharding"
            ColumnShardCount: 1
            Sharding {
                ShardsInfo { TabletId: 1001 SequenceIdx: 1 }
            }
            Schema {
                Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "TShardInfo proto has no sharding version")});
    }

    Y_UNIT_TEST(DropColumnUsedByIndexRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Id: 1 Name: "id" Type: "Uint64" NotNull: true }
                Columns { Id: 2 Name: "data" Type: "Utf8" }
                KeyColumnNames: "id"
                Indexes {
                    Id: 3 Name: "bloom_data" ClassName: "BLOOM_FILTER"
                    BloomFilter { ColumnIds: [2] FalsePositiveProbability: 0.01 }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema {
                DropColumns { Name: "data" }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Cannot drop column 'data' because it is used by index 'bloom_data'")});

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema {
                DropColumns { Name: "data" }
                DropIndexes: "bloom_data"
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(ScanReaderPolicyNameValidated) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadPolicy"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
                Options { ScanReaderPolicyName: "BOGUS" }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Unsupported scan reader policy name 'BOGUS'")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "GoodPolicy"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
                Options { ScanReaderPolicyName: "PLAIN" }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto describe = DescribePath(runtime, "/MyRoot/GoodPolicy");
        UNIT_ASSERT_VALUES_EQUAL(
            describe.GetPathDescription().GetColumnTableDescription().GetSchema().GetOptions().GetScanReaderPolicyName(), "PLAIN");

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "GoodPolicy"
            AlterSchema {
                Options { ScanReaderPolicyName: "BOGUS" }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Unsupported scan reader policy name 'BOGUS'")});
    }

    Y_UNIT_TEST(DuplicateCompactionSelectorRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadCompaction"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
                Options {
                    CompactionPlannerConstructor {
                        ClassName: "lc-buckets"
                        LCBuckets {
                            Selectors { ClassName: "Empty" Name: "default" Empty {} }
                            Selectors { ClassName: "Empty" Name: "default" Empty {} }
                        }
                    }
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "duplicate selector name 'default' in lc-buckets compaction planner constructor")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadCompaction"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
                Options {
                    CompactionPlannerConstructor {
                        ClassName: "lc-buckets"
                        LCBuckets {
                            Selectors { Name: "default" Empty {} }
                        }
                    }
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "cannot parse interface from proto")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadCompaction"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
                Options {
                    CompactionPlannerConstructor {
                        ClassName: "lc-buckets"
                        LCBuckets {
                            Selectors { ClassName: "Empty" Name: "s1" Empty {} }
                        }
                    }
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "no selector named 'default'")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadCompaction"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
                Options {
                    CompactionPlannerConstructor {
                        ClassName: "lc-buckets"
                        LCBuckets {
                            Selectors { ClassName: "Empty" Name: "default" Empty {} }
                            Levels { ClassName: "OneLayer" }
                            Levels { ClassName: "OneLayer" }
                            Levels { ClassName: "OneLayer" }
                            Levels { ClassName: "OneLayer" }
                            Levels { ClassName: "OneLayer" }
                            Levels { ClassName: "OneLayer" }
                            Levels { ClassName: "OneLayer" }
                            Levels { ClassName: "OneLayer" }
                            Levels { ClassName: "OneLayer" }
                            Levels { ClassName: "OneLayer" }
                            Levels { ClassName: "OneLayer" }
                        }
                    }
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "too many levels in lc-buckets compaction planner constructor: 11")});
    }

    Y_UNIT_TEST(InStoreScanReaderPolicyNameValidated) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "BadPolicy"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
                Options { ScanReaderPolicyName: "BOGUS" }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Unsupported scan reader policy name 'BOGUS'")});
    }

    Y_UNIT_TEST(SparsedColumnsRejectedOnCreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        UNIT_ASSERT(!runtime.GetAppData().FeatureFlags.GetEnableSparsedColumns());
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "BadSparse"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                Columns { Name: "data" Type: "Utf8" DataAccessorConstructor { ClassName: "SPARSED" } }
                KeyColumnNames: "id"
            }
        )", {TExpectedResult(NKikimrScheme::StatusInvalidParameter, "Sparsed columns are disabled for column tables: column 'data' has a sparsed accessor")});

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "GoodSparse"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "id"
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(InStoreSparsedColumnsRejectedOnCreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        UNIT_ASSERT(!runtime.GetAppData().FeatureFlags.GetEnableSparsedColumns());
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "id" Type: "Uint64" NotNull: true }
                    Columns { Name: "data" Type: "Utf8" DataAccessorConstructor { ClassName: "SPARSED" } }
                    KeyColumnNames: "id"
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusInvalidParameter, "Sparsed columns are disabled for column tables: column 'data' has a sparsed accessor")});

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "id" Type: "Uint64" NotNull: true }
                    Columns { Name: "data" Type: "Utf8" }
                    KeyColumnNames: "id"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "TableWithSparse"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                Columns { Name: "data" Type: "Utf8" DataAccessorConstructor { ClassName: "SPARSED" } }
                KeyColumnNames: "id"
            }
        )", {TExpectedResult(NKikimrScheme::StatusInvalidParameter, "Sparsed columns are disabled for column tables: column 'data' has a sparsed accessor")});
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "TableWithSparse"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterTableLegacyAddColumnFeatureFlagChecked) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        runtime.GetAppData().FeatureFlags.SetEnableColumnshardBool(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            Columns { Name: "flag" Type: "Bool" }
        )", {TExpectedResult(NKikimrScheme::StatusInvalidParameter, "EnableColumnshardBool feature flag is off")});
        env.TestWaitNotification(runtime, txId);
        const auto describe = DescribePath(runtime, "/MyRoot/ColumnTable");
        for (const auto& column : describe.GetPathDescription().GetColumnTableDescription().GetSchema().GetColumns()) {
            UNIT_ASSERT_UNEQUAL(column.GetName(), "flag");
        }
    }

    Y_UNIT_TEST(AlterShardsWorksWhenShardingDisabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        UNIT_ASSERT(!runtime.GetAppData().FeatureFlags.GetEnableAlterShardingInColumnShard());
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);

        const auto describe = DescribePath(runtime, "/MyRoot/OlapStore/ColumnTable");
        const ui64 shardId = describe.GetPathDescription().GetColumnTableDescription().GetSharding().GetColumnShards(0);

        // Direct AlterShards is an internal-sharding API: it must stay usable with the
        // feature flag off so that in-flight sharding chains can finish.
        TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", TStringBuilder()
            << "Name: \"ColumnTable\" AlterShards { Modification { OpenReadIds: " << shardId << " } }",
            {NKikimrScheme::StatusSuccess});
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterShardsInFlightSurvivesFlagDisable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableAlterShardingInColumnShard(true);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);
        const auto describe = DescribePath(runtime, "/MyRoot/OlapStore/ColumnTable");
        const ui64 shardId = describe.GetPathDescription().GetColumnTableDescription().GetSharding().GetColumnShards(0);

        const ui64 alterTxId = ++txId;
        TBlockEvents<TEvColumnShard::TEvProposeTransaction> proposals(runtime,
            [alterTxId](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
                return ev->Get()->Record.GetTxId() == alterTxId;
            });
        TestAlterColumnTable(runtime, alterTxId, "/MyRoot/OlapStore", TStringBuilder()
            << R"(
            Name: "ColumnTable"
            AlterShards { Modification {
                OpenWriteIds: )" << shardId << R"(
                Consistency { Shards { TabletId: )" << shardId << R"( HashIntervalLeftClosed: 0 HashIntervalRightOpened: 18446744073709551615 } }
            } } )");
        runtime.WaitFor("sharding proposal blocked", [&]() { return !proposals.empty(); });
        const ui64 staleGeneration = proposals.front()->Get()->Record.GetSeqNo().GetGeneration();

        // An accepted sharding op must complete regardless of later flag flips.
        runtime.GetAppData().FeatureFlags.SetEnableAlterShardingInColumnShard(false);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        const auto isRestored = [&](const TEvColumnShard::TEvProposeTransaction::TPtr& ev) {
            return ev->Get()->Record.GetSeqNo().GetGeneration() > staleGeneration;
        };
        runtime.WaitFor("sharding proposal after reboot", [&]() {
            return std::any_of(proposals.begin(), proposals.end(), isRestored);
        });
        std::erase_if(proposals, [&](const auto& ev) { return !isRestored(ev); });

        proposals.Stop().Unblock();
        env.TestWaitNotification(runtime, alterTxId);
    }

    Y_UNIT_TEST(OpenWriteWithoutIntervalRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableAlterShardingInColumnShard(true);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);
        const auto describe = DescribePath(runtime, "/MyRoot/OlapStore/ColumnTable");
        const ui64 shardId = describe.GetPathDescription().GetColumnTableDescription().GetSharding().GetColumnShards(0);

        // Write-open on an interval-based table without reassigning the shard's
        // interval would route writes outside their interval.
        TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", TStringBuilder()
            << "Name: \"ColumnTable\" AlterShards { Modification { OpenWriteIds: " << shardId << " } }",
            {TExpectedResult(NKikimrScheme::StatusSchemeError, "open write flag for shard ")});
    }

    Y_UNIT_TEST(InStorePresetColumnFeatureFlagsChecked) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableColumnshardBool(true);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "id" Type: "Uint64" NotNull: true }
                    Columns { Name: "flag" Type: "Bool" }
                    KeyColumnNames: "id"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        runtime.GetAppData().FeatureFlags.SetEnableColumnshardBool(false);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "Table1"
            ColumnShardCount: 1
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "EnableColumnshardBool feature flag is off")});

        runtime.GetAppData().FeatureFlags.SetEnableColumnshardBool(true);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "Table1"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterShardsModificationUnknownShardRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableAlterShardingInColumnShard(true);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            AlterShards { Modification { CloseWriteIds: 999999 } }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "incorrect shard id from CloseWriteIds - not exists in full scope")});

        TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            AlterShards { Modification { DeleteShardIds: 999999 } }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "shard id from DeleteShardIds absent with current full shardIds list")});
    }

    Y_UNIT_TEST(AlterShardsTransferUnknownDestinationRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableAlterShardingInColumnShard(true);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            AlterShards { Transfer { Transfers {
                SessionId: "ut-session"
                DestinationTabletId: 999999
                SourceTabletIds: 888888
            } } }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Unknown destination tablet id for shards transfer: 999999")});
    }

    Y_UNIT_TEST(CreateColumnTableBadChannelsNoPhantomPath) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            ColumnShardCount: 1
            StorageConfig { DataChannelCount: 1000 }
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
            }
        )", {TExpectedResult(NKikimrScheme::StatusInvalidParameter)});

        // The failed propose must leave no phantom path: a retry with a valid config succeeds.
        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "id" Type: "Uint64" NotNull: true }
                KeyColumnNames: "id"
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(ConsistencyShardingUnknownTabletRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableAlterShardingInColumnShard(true);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", defaultStoreSchema);
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Sharding {
                HashSharding { Function: HASH_FUNCTION_CONSISTENCY_64 Columns: "timestamp" }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            AlterShards { Modification {
                Consistency { Shards { TabletId: 999999 HashIntervalLeftClosed: 0 HashIntervalRightOpened: 10 } }
            } }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "unknown tablet id 999999 in consistency sharding modification")});
    }

    Y_UNIT_TEST(InStoreDropColumnUsedByIndexRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalMinMaxIndex(true);
        ui64 txId = 100;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "id" Type: "Uint64" NotNull: true }
                    Columns { Name: "ts" Type: "Timestamp" }
                    KeyColumnNames: "id"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema {
                    UpsertIndexes {
                        Name: "mm" ClassName: "MIN_MAX"
                        StorageId: "__LOCAL_METADATA" InheritPortionStorage: false
                        MinMaxIndex { ColumnName: "ts" }
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema {
                    DropColumns { Name: "ts" }
                }
            }
        )", {TExpectedResult(NKikimrScheme::StatusSchemeError, "Cannot drop column 'ts' because it is used by index 'mm'")});

        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema {
                    DropColumns { Name: "ts" }
                    DropIndexes: "mm"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }
}

Y_UNIT_TEST_SUITE(TOlapNaming) {

    static TString AlterUpsertBloomFilterIndex(const TString& tableName, const TString& indexName,
            const TString& columnName, double falsePositiveProbability) {
        return TStringBuilder() << R"(
            Name: ")" << tableName << R"("
            AlterSchema {
                UpsertIndexes {
                    Name: ")" << indexName << R"("
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnNames: [")" << columnName << R"("]
                        FalsePositiveProbability: )" << falsePositiveProbability << R"(
                    }
                }
            }
        )";
    }

    static TString AlterUpsertBloomNGrammFilterIndex(const TString& tableName, const TString& indexName,
            const TString& columnName, double falsePositiveProbability) {
        return TStringBuilder() << R"(
            Name: ")" << tableName << R"("
            AlterSchema {
                UpsertIndexes {
                    Name: ")" << indexName << R"("
                    ClassName: "BLOOM_NGRAMM_FILTER"
                    BloomNGrammFilter {
                        NGrammSize: 3
                        CaseSensitive: true
                        ColumnName: ")" << columnName << R"("
                        FalsePositiveProbability: )" << falsePositiveProbability << R"(
                    }
                }
            }
        )";
    }

    static TString AlterUpsertMinMaxIndex(const TString& tableName, const TString& indexName,
            const TString& columnName) {
        return TStringBuilder() << R"(
            Name: ")" << tableName << R"("
            AlterSchema {
                UpsertIndexes {
                    Name: ")" << indexName << R"("
                    StorageId: "__LOCAL_METADATA"
                    InheritPortionStorage: false
                    ClassName: "MIN_MAX"
                    MinMaxIndex {
                        ColumnName: ")" << columnName << R"("
                    }
                }
            }
        )";
    }

    Y_UNIT_TEST(CreateColumnTableOk) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TString allowedChars = "_-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

        TString tableSchema = Sprintf(tableSchemaFormat.c_str(), allowedChars.c_str());

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", tableSchema, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CreateColumnTableExtraSymbolsOk) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().ColumnShardConfig.SetAllowExtraSymbolsForColumnTableColumns(true);
        ui64 txId = 100;

        TString allowedChars = "@_-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

        TString tableSchema = Sprintf(tableSchemaFormat.c_str(), allowedChars.c_str());

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", tableSchema, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CreateColumnTableFailed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TVector<TString> notAllowedNames = {"mess age", "~!@#$%^&*()+=asdfa"};

        for (const auto& colName: notAllowedNames) {
            TString tableSchema = Sprintf(tableSchemaFormat.c_str(), colName.c_str());

            TestCreateColumnTable(runtime, ++txId, "/MyRoot", tableSchema, {NKikimrScheme::StatusSchemeError});
            env.TestWaitNotification(runtime, txId);
        }
    }

    Y_UNIT_TEST(CreateColumnStoreOk) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const TString& storeSchema = defaultStoreSchema;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", storeSchema, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore", false, NLs::PathExist);
    }

    Y_UNIT_TEST(CreateColumnStoreFailed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const TString& storeSchema = invalidStoreSchema;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", storeSchema, {NKikimrScheme::StatusSchemeError});
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/OlapStore", false, NLs::PathNotExist);
    }

    Y_UNIT_TEST(AlterColumnTableOk) {
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        TTestEnv env(runtime, options);
        ui64 txId = 100;

        TString tableSchema = Sprintf(tableSchemaFormat.c_str(), "message");

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", tableSchema, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTable"
            AlterSchema {
                AddColumns {
                    Name: "NewColumn"
                    Type: "Int32"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterColumnTableFailed) {
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        TTestEnv env(runtime, options);
        ui64 txId = 100;

        TString tableSchema = Sprintf(tableSchemaFormat.c_str(), "message");

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", tableSchema, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTable"
            AlterSchema {
                AddColumns {
                    Name: "New Column"
                    Type: "Int32"
                }
            }
        )", {NKikimrScheme::StatusSchemeError});
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterColumnStoreOk) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const TString& olapSchema = defaultStoreSchema;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", olapSchema);
        env.TestWaitNotification(runtime, txId);

        const TString& tableSchema = defaultTableSchema;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", tableSchema);
        env.TestWaitNotification(runtime, txId);

        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema {
                    AddColumns { Name: "comment" Type: "Utf8" }
                }
            }
        )", {NKikimrScheme::StatusAccepted});

        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterColumnStoreFailed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const TString& olapSchema = defaultStoreSchema;

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", olapSchema);
        env.TestWaitNotification(runtime, txId);

        const TString& tableSchema = defaultTableSchema;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", tableSchema);
        env.TestWaitNotification(runtime, txId);

        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema {
                    AddColumns { Name: "mess age" Type: "Utf8" }
                }
            }
        )", {NKikimrScheme::StatusSchemeError});

        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(LocalIndexesLifecycle) {
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
                Indexes {
                    Id: 4
                    Name: "bloom_key"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnIds: [2]
                        FalsePositiveProbability: 0.01
                    }
                }
                Indexes {
                    Id: 5
                    Name: "ngram_data"
                    ClassName: "BLOOM_NGRAMM_FILTER"
                    BloomNGrammFilter {
                        ColumnId: 3
                        NGrammSize: 3
                        FalsePositiveProbability: 0.01
                        CaseSensitive: true
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/TestTable", false, NLs::PathExist);

        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTable");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(2)});
            const auto& children = descr.GetPathDescription().GetChildren();
            bool foundBloomKey = false;
            bool foundNgramData = false;
            for (const auto& child : children) {
                if (child.GetName() == "bloom_key") {
                    foundBloomKey = true;
                    UNIT_ASSERT_VALUES_EQUAL(child.GetPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
                }
                if (child.GetName() == "ngram_data") {
                    foundNgramData = true;
                    UNIT_ASSERT_VALUES_EQUAL(child.GetPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
                }
            }
            UNIT_ASSERT_C(foundBloomKey, "bloom_key must be visible in table children");
            UNIT_ASSERT_C(foundNgramData, "ngram_data must be visible in table children");
        }

        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/TestTable", "bloom_key",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"key"});
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/TestTable", "ngram_data",
            NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter, {"data"});

        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/TestTable", "bloom_key");
        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/TestTable", "ngram_data");

        {
            auto descr = DescribePath(runtime, "/MyRoot");
            const auto& children = descr.GetPathDescription().GetChildren();
            bool foundSys = false;
            bool foundTable = false;
            for (const auto& child : children) {
                if (child.GetName() == ".sys") {
                    foundSys = true;
                }
                if (child.GetName() == "TestTable") {
                    foundTable = true;
                }
            }
            UNIT_ASSERT_C(foundSys, ".sys must be visible at root level");
            UNIT_ASSERT_C(foundTable, "TestTable must be visible at root level");
        }

        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTable");
            const auto& children = descr.GetPathDescription().GetChildren();
            bool foundSys = false;
            for (const auto& child : children) {
                if (child.GetName() == ".sys") {
                    foundSys = true;
                    break;
                }
            }
            UNIT_ASSERT_C(!foundSys, ".sys must not be visible under column table");
        }

        // Drop one of the two indexes and verify that only one remains
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTable"
            AlterSchema {
                DropIndexes: "bloom_key"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Verify that only one index child remains
        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTable");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(1)});
            const auto& children = descr.GetPathDescription().GetChildren();
            UNIT_ASSERT_VALUES_EQUAL(children.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetName(), "ngram_data");
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
        }

        // Verify that only one index remains in the column table schema
        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/TestTable");
            const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
            bool foundBloomKey = false;
            bool foundNgramData = false;
            for (const auto& idx : schema.GetIndexes()) {
                if (idx.GetName() == "bloom_key") {
                    foundBloomKey = true;
                }
                if (idx.GetName() == "ngram_data") {
                    foundNgramData = true;
                }
            }
            UNIT_ASSERT_C(!foundBloomKey, "bloom_key index should not exist after drop");
            UNIT_ASSERT_C(foundNgramData, "ngram_data index must still exist");
        }

        // Verify that the dropped index scheme object no longer exists
        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/TestTable/bloom_key");
            TestDescribeResult(descr, {NLs::PathNotExist});
        }

        // Verify that the remaining index scheme object still exists
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/TestTable", "ngram_data",
            NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter, {"data"});

        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/TestTable", "ngram_data");

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTableLifecycle"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/TestTableLifecycle", false, NLs::PathExist);

        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/TestTableLifecycle/bloom_data");
            TestDescribeResult(descr, {NLs::PathNotExist});
        }

        TestAlterColumnTable(runtime, ++txId, "/MyRoot",
            AlterUpsertBloomFilterIndex("TestTableLifecycle", "bloom_data", "data", 0.05));
        env.TestWaitNotification(runtime, txId);

        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTableLifecycle");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(1)});
            const auto& children = descr.GetPathDescription().GetChildren();
            UNIT_ASSERT_VALUES_EQUAL(children.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetName(), "bloom_data");
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
        }

        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/TestTableLifecycle", "bloom_data",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"data"});

        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/TestTableLifecycle", "bloom_data");

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTableLifecycle"
            AlterSchema {
                DropIndexes: "bloom_data"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/TestTableLifecycle/bloom_data");
            TestDescribeResult(descr, {NLs::PathNotExist});
        }

        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTableLifecycle");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(0)});
        }

        TestAlterColumnTable(runtime, ++txId, "/MyRoot",
            AlterUpsertBloomFilterIndex("TestTableLifecycle", "bloom_data_v2", "data", 0.01));
        env.TestWaitNotification(runtime, txId);

        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTableLifecycle");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(1)});
            UNIT_ASSERT_VALUES_EQUAL(descr.GetPathDescription().GetChildren(0).GetName(), "bloom_data_v2");
        }

        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/TestTableLifecycle", "bloom_data_v2",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"data"});

        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/TestTableLifecycle", "bloom_data_v2");

        // Test dropping table with local index children - should succeed and drop indexes automatically
        TestDropColumnTable(runtime, ++txId, "/MyRoot", "TestTableLifecycle");
        env.TestWaitNotification(runtime, txId);

        // Verify both table and local index are dropped
        TestLs(runtime, "/MyRoot/TestTableLifecycle", false, NLs::PathNotExist);
        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/TestTableLifecycle/bloom_data_v2");
            TestDescribeResult(descr, {NLs::PathNotExist});
        }
    }

    Y_UNIT_TEST(AlterColumnTableAddMinMaxIndexRejectedAtPathsLimit) {
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalMinMaxIndex(true);
        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "c_int64" Type: "Int64" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const ui64 pathsBefore = DescribePath(runtime, "/MyRoot")
            .GetPathDescription().GetDomainDescription().GetPathsInside();

        TSchemeLimits limits;
        limits.MaxPaths = 1;
        SetSchemeshardSchemaLimits(runtime, limits);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot",
            AlterUpsertMinMaxIndex("Table", "idx_c_int64_minmax", "c_int64"),
            {{NKikimrScheme::StatusResourceExhausted, "paths count limit exceeded"}});
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(
            DescribePath(runtime, "/MyRoot").GetPathDescription().GetDomainDescription().GetPathsInside(),
            pathsBefore);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/idx_c_int64_minmax"), {NLs::PathNotExist});
        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/Table");
            const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
            UNIT_ASSERT_VALUES_EQUAL(schema.IndexesSize(), 0);
        }

        limits.MaxPaths = pathsBefore + 100;
        SetSchemeshardSchemaLimits(runtime, limits);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot",
            AlterUpsertMinMaxIndex("Table", "idx_c_int64_minmax", "c_int64"));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/idx_c_int64_minmax"), {NLs::PathExist});
        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/Table");
            const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
            UNIT_ASSERT_VALUES_EQUAL(schema.IndexesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(schema.GetIndexes(0).GetName(), "idx_c_int64_minmax");
        }
    }

    Y_UNIT_TEST(LocalIndexesWithoutSchemeObjects) {
        // Verify that bloom filter indexes work correctly without EnableLocalIndexAsSchemeObject.
        // Column table bloom filters should be created in the column shard schema,
        // but no scheme objects (EPathTypeTableIndex) should appear as table children.
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        ui64 txId = 100;

        // Part 1: CREATE TABLE with inline bloom filter index (flag=false)
        // Bloom filter is stored in column shard schema; no scheme object children created.
        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTableCreate"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
                Indexes {
                    Id: 4
                    Name: "bloom_key"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnIds: [2]
                        FalsePositiveProbability: 0.01
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTableCreate");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(0), NLs::ColumnTableIndexesCount(1)});
        }

        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/TestTableCreate");
            const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
            bool foundBloom = false;
            for (const auto& idx : schema.GetIndexes()) {
                if (idx.GetName() == "bloom_key" && idx.HasBloomFilter()) {
                    foundBloom = true;
                    break;
                }
            }
            UNIT_ASSERT_C(foundBloom, "bloom_key index must exist in column table schema");
        }

        // Part 2: ALTER TABLE to add bloom filter indexes (flag=false)
        // Bloom filters are stored in column shard schema; no scheme object children created.
        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTableAlter"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot",
            AlterUpsertBloomNGrammFilterIndex("TestTableAlter", "bloom_data", "data", 0.05));
        env.TestWaitNotification(runtime, txId);

        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTableAlter");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(0)});
        }

        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/TestTableAlter");
            const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
            bool foundBloom = false;
            for (const auto& idx : schema.GetIndexes()) {
                if (idx.GetName() == "bloom_data" && idx.HasBloomNGrammFilter()) {
                    foundBloom = true;
                    break;
                }
            }
            UNIT_ASSERT_C(foundBloom, "bloom_data index must exist in column table schema");
        }

        TestAlterColumnTable(runtime, ++txId, "/MyRoot",
            AlterUpsertBloomNGrammFilterIndex("TestTableAlter", "bloom_data_v2", "data", 0.01));
        env.TestWaitNotification(runtime, txId);

        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTableAlter");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(0)});
        }

        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/TestTableAlter");
            const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
            bool foundBloomData = false;
            bool foundBloomDataV2 = false;
            for (const auto& idx : schema.GetIndexes()) {
                if (idx.GetName() == "bloom_data") foundBloomData = true;
                if (idx.GetName() == "bloom_data_v2") foundBloomDataV2 = true;
            }
            UNIT_ASSERT_C(foundBloomData, "bloom_data index must exist in column table schema");
            UNIT_ASSERT_C(foundBloomDataV2, "bloom_data_v2 index must exist in column table schema");
        }
    }

    // Verify migration: when EnableLocalIndexAsSchemeObject is turned on and SchemeShard
    // restarts, existing column table local indexes get scheme objects created automatically
    // by the LocalIndexMigrator actor running standard schema operations.
    // Tests both CREATE TABLE inline indexes and ALTER TABLE added indexes.
    Y_UNIT_TEST(LocalIndexMigration) {
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        TTestEnv env(runtime, options);
        // Start with flag=false: no scheme objects created
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        ui64 txId = 100;

        // Table 1: index created via inline schema in CREATE TABLE
        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "MigrationTableCreate"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
                Indexes {
                    Id: 4
                    Name: "bloom_key"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnIds: [2]
                        FalsePositiveProbability: 0.01
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Table 2: indexes created via ALTER TABLE
        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "MigrationTableAlter"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterColumnTable(runtime, ++txId, "/MyRoot",
            AlterUpsertBloomFilterIndex("MigrationTableAlter", "bloom_data", "data", 0.05));
        env.TestWaitNotification(runtime, txId);

        // Before migration: no scheme object children on either table
        {
            auto descr = DescribePath(runtime, "/MyRoot/MigrationTableCreate");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(0)});
        }
        {
            auto descr = DescribePath(runtime, "/MyRoot/MigrationTableAlter");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(0)});
        }

        // Enable flag and restart SchemeShard to trigger migrator actor
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // The migrator runs schema operations asynchronously; allow time for
        // TEvAllocateTxId / TEvModifySchemeTransaction / TEvNotifyTxCompletion round-trips.
        runtime.SimulateSleep(TDuration::Seconds(5));

        // After migration: inline-created index appears as scheme object
        {
            auto descr = DescribePath(runtime, "/MyRoot/MigrationTableCreate");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(1)});
            const auto& children = descr.GetPathDescription().GetChildren();
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetName(), "bloom_key");
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
        }

        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/MigrationTableCreate", "bloom_key",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"key"});

        // After migration: ALTER-created index appears as scheme object
        {
            auto descr = DescribePath(runtime, "/MyRoot/MigrationTableAlter");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(1)});
            const auto& children = descr.GetPathDescription().GetChildren();
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetName(), "bloom_data");
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
        }

        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/MigrationTableAlter", "bloom_data",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"data"});

        // Restart again to verify migration is idempotent (no duplicate scheme objects)
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.SimulateSleep(TDuration::Seconds(5));

        {
            auto descr = DescribePath(runtime, "/MyRoot/MigrationTableCreate");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(1)});
        }
        {
            auto descr = DescribePath(runtime, "/MyRoot/MigrationTableAlter");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(1)});
        }

        // Drop a migrated index via ALTER, verify scheme object is removed
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "MigrationTableCreate"
            AlterSchema {
                DropIndexes: ["bloom_key"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        {
            auto descr = DescribePath(runtime, "/MyRoot/MigrationTableCreate");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(0)});
        }
    }

    // Test migration with many local indexes (more than DefaultBatchSize of 20)
    // to verify batch processing and TxId allocation works correctly.
    Y_UNIT_TEST(LocalIndexMigrationManyIndexes) {
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        TTestEnv env(runtime, options);
        // Start with flag=false: no scheme objects created
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);

        // Increase MaxTableIndices limit to allow many indexes (default is 20)
        NSchemeShard::TSchemeLimits limits;
        limits.MaxTableIndices = 200;
        SetSchemeshardSchemaLimits(runtime, limits);

        ui64 txId = 100;

        // Create multiple tables with many local indexes each
        // Total: 4 tables * 30 indexes = 120 indexes (above InitiateCachedTxIdsCount of 100)
        for (int tableNum = 0; tableNum < 4; ++tableNum) {
            TString tableName = Sprintf("ManyIndexesTable%d", tableNum);
            TString tableSchema = Sprintf(R"(
                Name: "%s"
                ColumnShardCount: 1
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "data" Type: "Utf8" }
                    KeyColumnNames: "timestamp"
            )", tableName.c_str());

            // Add 30 bloom filter indexes per table
            for (int i = 0; i < 30; ++i) {
                tableSchema += Sprintf(R"(
                    Indexes {
                        Id: %d
                        Name: "bloom_%d"
                        ClassName: "BLOOM_NGRAMM_FILTER"
                        BloomNGrammFilter {
                            ColumnId: 3
                            FalsePositiveProbability: 0.01
                            NGrammSize: 3
                            CaseSensitive: false
                        }
                    }
                )", 4 + i, i);
            }

            tableSchema += "}";

            TestCreateColumnTable(runtime, ++txId, "/MyRoot", tableSchema);
            env.TestWaitNotification(runtime, txId);

            // Before migration: no scheme object children but still have 30 indexes
            {
                auto descr = DescribePath(runtime, Sprintf("/MyRoot/%s", tableName.c_str()));
                TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(0), NLs::ColumnTableIndexesCount(30)});
            }
        }

        // Track TEvWakeup events to verify TxId exhaustion
        bool sawTxIdExhaustion = false;
        auto observer = runtime.AddObserver<TEvents::TEvWakeup>([&](const auto&) {
            sawTxIdExhaustion = true;
        });

        // Enable flag and restart SchemeShard to trigger migrator actor
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // The migrator runs schema operations asynchronously; allow time for
        // TxId allocation and schema operations to complete.
        // With 120 indexes across 4 tables, the migrator will process them as TxIds become available.
        // This will trigger TxId exhaustion (cache has 100 TxIds initially), which can be seen in logs.
        runtime.SimulateSleep(TDuration::Seconds(60));

        // Verify that we encountered TxId exhaustion (TEvWakeup events)
        UNIT_ASSERT_C(sawTxIdExhaustion, "Expected to see TxId exhaustion (TEvWakeup events) during migration");

        // After migration: all indexes should appear as scheme objects
        for (int tableNum = 0; tableNum < 4; ++tableNum) {
            TString tableName = Sprintf("ManyIndexesTable%d", tableNum);
            {
                auto descr = DescribePath(runtime, Sprintf("/MyRoot/%s", tableName.c_str()));
                TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(30)});

                const auto& children = descr.GetPathDescription().GetChildren();
                UNIT_ASSERT_VALUES_EQUAL(children.size(), 30);

                // Verify all indexes are present and have correct type
                for (int i = 0; i < 30; ++i) {
                    TString expectedName = Sprintf("bloom_%d", i);
                    bool found = false;
                    for (const auto& child : children) {
                        if (child.GetName() == expectedName) {
                            UNIT_ASSERT_VALUES_EQUAL(child.GetPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
                            found = true;
                            break;
                        }
                    }
                    UNIT_ASSERT_C(found, TStringBuilder() << "Index " << expectedName << " not found in table " << tableName);
                }
            }

            // Verify a few sample indexes are ready
            NLocalIndexes::CheckLocalIndexReady(runtime, Sprintf("/MyRoot/%s", tableName.c_str()), "bloom_0",
                NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter, {"data"});
            NLocalIndexes::CheckLocalIndexReady(runtime, Sprintf("/MyRoot/%s", tableName.c_str()), "bloom_15",
                NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter, {"data"});
            NLocalIndexes::CheckLocalIndexReady(runtime, Sprintf("/MyRoot/%s", tableName.c_str()), "bloom_29",
                NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter, {"data"});
        }

        // Restart again to verify migration is idempotent (no duplicate scheme objects)
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.SimulateSleep(TDuration::Seconds(30));

        for (int tableNum = 0; tableNum < 4; ++tableNum) {
            TString tableName = Sprintf("ManyIndexesTable%d", tableNum);
            auto descr = DescribePath(runtime, Sprintf("/MyRoot/%s", tableName.c_str()));
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(30)});
        }
    }

    // Test orphaned index scheme object cleanup: when scheme object children exist
    // but their corresponding indexes are removed from the column table schema,
    // they should be cleaned up during initialization.
    Y_UNIT_TEST(LocalIndexOrphanedCleanup) {
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        // Create column table with two bloom filter indexes
        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CleanupTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
                Indexes {
                    Id: 4
                    Name: "bloom_key"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnIds: [2]
                        FalsePositiveProbability: 0.01
                    }
                }
                Indexes {
                    Id: 5
                    Name: "bloom_data"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnIds: [3]
                        FalsePositiveProbability: 0.05
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Verify initial state: two scheme object children
        {
            auto descr = DescribePath(runtime, "/MyRoot/CleanupTable");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(2)});
        }

        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/CleanupTable", "bloom_key");
        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/CleanupTable", "bloom_data");

        // Remove one index from the schema (this removes it from column table schema
        // but the scheme object child still exists, creating an orphan)
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CleanupTable"
            AlterSchema {
                DropIndexes: ["bloom_key"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Verify: bloom_key is gone from schema but scheme object still exists (orphaned)
        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/CleanupTable");
            const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
            bool foundBloomKey = false;
            bool foundBloomData = false;
            for (const auto& idx : schema.GetIndexes()) {
                if (idx.GetName() == "bloom_key") foundBloomKey = true;
                if (idx.GetName() == "bloom_data") foundBloomData = true;
            }
            UNIT_ASSERT_C(!foundBloomKey, "bloom_key should be removed from schema");
            UNIT_ASSERT_C(foundBloomData, "bloom_data should still exist in schema");
        }

        {
            auto descr = DescribePath(runtime, "/MyRoot/CleanupTable");
            // The scheme object child was removed by the ALTER operation
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(1)});
            const auto& children = descr.GetPathDescription().GetChildren();
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetName(), "bloom_data");
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
        }

        // Verify the dropped index scheme object no longer exists
        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/CleanupTable/bloom_key");
            TestDescribeResult(descr, {NLs::PathNotExist});
        }

        // Restart SchemeShard to verify orphaned cleanup doesn't break anything
        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // After restart: state should remain consistent
        {
            auto descr = DescribePath(runtime, "/MyRoot/CleanupTable");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(1)});
            const auto& children = descr.GetPathDescription().GetChildren();
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetName(), "bloom_data");
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
        }

        // Verify the remaining index still exists and is valid
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/CleanupTable", "bloom_data",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"data"});

        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/CleanupTable", "bloom_data");

        // Test case: Re-create an index with the same name as the dropped one
        // This verifies that RemoveChild was called during orphaned cleanup,
        // allowing a new index with the same name to be created
        TestAlterColumnTable(runtime, ++txId, "/MyRoot",
            AlterUpsertBloomFilterIndex("CleanupTable", "bloom_key", "key", 0.02));
        env.TestWaitNotification(runtime, txId);

        // Verify the new index was created successfully
        {
            auto descr = DescribePath(runtime, "/MyRoot/CleanupTable");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(2)});
            const auto& children = descr.GetPathDescription().GetChildren();
            UNIT_ASSERT_VALUES_EQUAL(children[0].GetName(), "bloom_data");
            UNIT_ASSERT_VALUES_EQUAL(children[1].GetName(), "bloom_key");
        }

        // Verify the new index is valid
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/CleanupTable", "bloom_key",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"key"});

        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/CleanupTable", "bloom_key");
        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/CleanupTable", "bloom_data");
    }

    Y_UNIT_TEST(MoveColumnTableLocalIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMoveIndex(true));
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        // Create column table with two bloom filter indexes
        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
                Indexes {
                    Id: 4
                    Name: "bloom_key"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnIds: [2]
                        FalsePositiveProbability: 0.01
                    }
                }
                Indexes {
                    Id: 5
                    Name: "bloom_data"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnIds: [3]
                        FalsePositiveProbability: 0.05
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Verify initial state: two indexes
        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTable");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(2)});
        }
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/TestTable", "bloom_key",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"key"});

        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/TestTable", "bloom_key");
        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/TestTable", "bloom_data");

        // Move bloom_key -> bloom_key_renamed
        TestMoveIndex(runtime, ++txId, "/MyRoot/TestTable", "bloom_key", "bloom_key_renamed", false);
        env.TestWaitNotification(runtime, txId);

        // Verify: old path gone, new path exists
        {
            auto descr = DescribePath(runtime, "/MyRoot/TestTable");
            TestDescribeResult(descr, {NLs::PathExist, NLs::ChildrenCount(2)});
        }
        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/TestTable/bloom_key");
            TestDescribeResult(descr, {NLs::PathNotExist});
        }
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/TestTable", "bloom_key_renamed",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"key"});

        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/TestTable", "bloom_key_renamed");
        NLocalIndexes::CheckIndexVersionsConsistent(runtime, "/MyRoot/TestTable", "bloom_data");

        // Move non-existent index -> error
        TestMoveIndex(runtime, ++txId, "/MyRoot/TestTable", "non_existent", "something", false,
            {NKikimrScheme::StatusPathDoesNotExist});

        // Move to existing name without overwrite -> error
        TestMoveIndex(runtime, ++txId, "/MyRoot/TestTable", "bloom_key_renamed", "bloom_data", false,
            {NKikimrScheme::StatusSchemeError});
    }

    Y_UNIT_TEST(AlterColumnTableLocalIndexProposeAbortRollback) {
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        options.EnableTieringInColumnShard(true);
        options.RunFakeConfigDispatcher(true);
        options.EnableMoveIndex(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        TestCreateExternalDataSource(runtime, ++txId, "/MyRoot", R"(
            Name: "Tier1"
            SourceType: "ObjectStorage"
            Location: "http://fake.fake/fake"
            Auth: {
                Aws: {
                    AwsAccessKeyIdSecretName: "secret"
                    AwsSecretAccessKeySecretName: "secret"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "data" Type: "Utf8" }
                    KeyColumnNames: "timestamp"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "StoreTable"
            ColumnShardCount: 1
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
                Indexes {
                    Id: 4
                    Name: "bloom_key"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnIds: [2]
                        FalsePositiveProbability: 0.01
                    }
                }
                Indexes {
                    Id: 5
                    Name: "bloom_data"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnIds: [3]
                        FalsePositiveProbability: 0.05
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const ui64 tablePathId = GetLocalPathId(runtime, "/MyRoot/Table");
        const ui64 storePathId = GetLocalPathId(runtime, "/MyRoot/OlapStore");
        const ui64 storeTablePathId = GetLocalPathId(runtime, "/MyRoot/OlapStore/StoreTable");

        struct TSsSnapshot {
            ui64 TableLastTxId = 0;
            ui64 StoreLastTxId = 0;
            ui64 StoreTableLastTxId = 0;
            TVector<ui64> TableShardLastTxIds;
            TVector<ui64> StoreShardLastTxIds;
            ui32 TxInFlight = 0;
            ui32 ColumnTableAlters = 0;
        };

        const auto capture = [&]() -> TSsSnapshot {
            TSsSnapshot snap;
            snap.TableLastTxId = ReadPathLastTxId(runtime, tablePathId);
            snap.StoreLastTxId = ReadPathLastTxId(runtime, storePathId);
            snap.StoreTableLastTxId = ReadPathLastTxId(runtime, storeTablePathId);
            snap.TableShardLastTxIds = ReadColumnShardLastTxIds(runtime, "/MyRoot/Table");
            snap.StoreShardLastTxIds = ReadColumnShardLastTxIds(runtime, "/MyRoot/OlapStore/StoreTable");
            snap.TxInFlight = CountTxInFlightV2(runtime);
            snap.ColumnTableAlters = CountColumnTablesAlters(runtime);
            return snap;
        };

        const TSsSnapshot before = capture();
        UNIT_ASSERT_VALUES_EQUAL(before.ColumnTableAlters, 0u);

        const auto assertRolledBack = [&](const TString& caseName) {
            const TSsSnapshot after = capture();
            UNIT_ASSERT_VALUES_EQUAL_C(after.TableLastTxId, before.TableLastTxId, caseName);
            UNIT_ASSERT_VALUES_EQUAL_C(after.StoreLastTxId, before.StoreLastTxId, caseName);
            UNIT_ASSERT_VALUES_EQUAL_C(after.StoreTableLastTxId, before.StoreTableLastTxId, caseName);
            UNIT_ASSERT_VALUES_EQUAL_C(after.TableShardLastTxIds, before.TableShardLastTxIds, caseName);
            UNIT_ASSERT_VALUES_EQUAL_C(after.StoreShardLastTxIds, before.StoreShardLastTxIds, caseName);
            UNIT_ASSERT_VALUES_EQUAL_C(after.TxInFlight, before.TxInFlight, caseName);
            UNIT_ASSERT_VALUES_EQUAL_C(after.ColumnTableAlters, 0u, caseName);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
                NLs::PathExist,
                NLs::CheckPathState(),
                NLs::ChildrenCount(2),
            });
            TestDescribeResult(DescribePath(runtime, "/MyRoot/OlapStore"), {
                NLs::PathExist,
                NLs::CheckPathState(),
            });
            TestDescribeResult(DescribePath(runtime, "/MyRoot/OlapStore/StoreTable"), {
                NLs::PathExist,
                NLs::CheckPathState(),
            });

            {
                const auto descr = DescribePrivatePath(runtime, "/MyRoot/Table");
                UNIT_ASSERT_C(!ColumnTableHasColumn(descr, "extra"), caseName);
                UNIT_ASSERT_VALUES_EQUAL_C(ColumnTableIndexNames(descr),
                    (THashSet<TString>{"bloom_key", "bloom_data"}), caseName);
                TestDescribeResult(descr, {NLs::HasColumnTableSchemaVersion(1)});
            }
            {
                const auto descr = DescribePrivatePath(runtime, "/MyRoot/OlapStore/StoreTable");
                UNIT_ASSERT_C(
                    !descr.GetPathDescription().GetColumnTableDescription().HasTtlSettings()
                        || descr.GetPathDescription().GetColumnTableDescription().GetTtlSettings().HasDisabled(),
                    caseName);
            }

            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/idx bad"), {NLs::PathNotExist});
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/no_such_idx"), {NLs::PathNotExist});
            NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/Table", "bloom_key",
                NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"key"});
            NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/Table", "bloom_data",
                NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"data"});
        };

        const TString inStoreTtlEds = R"(
            Name: "StoreTable"
            AlterTtlSettings {
                Enabled: {
                    ColumnName: "timestamp"
                    ColumnUnit: UNIT_AUTO
                    Tiers: {
                        ApplyAfterSeconds: 360
                        EvictToExternalStorage {
                            Storage: "/MyRoot/Tier1"
                        }
                    }
                }
            }
        )";

        const TString standaloneAlterPrefix = R"(
            Name: "Table"
            AlterTtlSettings {
                Enabled: {
                    ColumnName: "timestamp"
                    ColumnUnit: UNIT_AUTO
                    Tiers: {
                        ApplyAfterSeconds: 360
                        EvictToExternalStorage {
                            Storage: "/MyRoot/Tier1"
                        }
                    }
                }
            }
            AlterSchema {
                AddColumns { Name: "extra" Type: "Uint64" }
        )";

        const auto runAbortingCombine = [&](const TString& standaloneAlter, const TString& reasonFragment) {
            ++txId;
            AsyncSend(runtime, TTestTxConfig::SchemeShard, CombineSchemeTransactions({
                AlterColumnTableRequest(txId, "/MyRoot/OlapStore", inStoreTtlEds),
                AlterColumnTableRequest(txId, "/MyRoot", standaloneAlter),
            }));
            TestModificationResults(runtime, txId, {{NKikimrScheme::StatusSchemeError, reasonFragment}});
        };

        runAbortingCombine(
            TStringBuilder() << standaloneAlterPrefix << R"(
                UpsertIndexes {
                    Name: "idx bad"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        ColumnNames: ["extra"]
                        FalsePositiveProbability: 0.01
                    }
                }
            }
        )",
            "is not allowed in the path part");
        assertRolledBack("create");

        runAbortingCombine(
            TStringBuilder() << standaloneAlterPrefix << R"(
                MoveIndex {
                    SourceName: "bloom_key"
                    DestinationName: "idx bad"
                }
            }
        )",
            "is not allowed in the path part");
        assertRolledBack("move");

        runAbortingCombine(
            TStringBuilder() << standaloneAlterPrefix << R"(
                DropIndexes: "no_such_idx"
            }
        )",
            "does not exist");
        assertRolledBack("drop");

        TestAlterColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            AlterSchema {
                AddColumns { Name: "after_abort" Type: "Uint64" }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto descr = DescribePrivatePath(runtime, "/MyRoot/Table");
            UNIT_ASSERT(ColumnTableHasColumn(descr, "after_abort"));
            UNIT_ASSERT(!ColumnTableHasColumn(descr, "extra"));
        }

        TestAlterColumnTable(runtime, ++txId, "/MyRoot/OlapStore", R"(
            Name: "StoreTable"
            AlterTtlSettings {
                Enabled {
                    ColumnName: "timestamp"
                    ExpireAfterSeconds: 300
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterOlapStore(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapStore"
            AlterSchemaPresets {
                Name: "default"
                AlterSchema {
                    AddColumns { Name: "comment" Type: "Utf8" }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropExternalDataSource(runtime, ++txId, "/MyRoot", "Tier1");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterOwnerAfterReadOnlyCopy) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "key1" Type: "Uint32" NotNull: true }
                Columns { Name: "key2" Type: "Utf8" NotNull: true }
                Columns { Name: "Value" Type: "Utf8" }
                KeyColumnNames: ["key1", "key2"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCopyColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy", "/MyRoot/MyDir/ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir/Copy", false, NLs::All(
            NLs::PathExist));

        TestAlterColumnTable(runtime, ++txId, "/MyRoot/MyDir", R"(
            Name: "ColumnTable"
            AlterSchema {
                AddColumns { Name: "add_1" Type: "Uint64" }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto hasColumn = [](const NKikimrScheme::TEvDescribeSchemeResult& descr, const TString& columnName) {
            const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
            for (const auto& col : schema.GetColumns()) {
                if (col.GetName() == columnName) {
                    return true;
                }
            }
            return false;
        };

        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/MyDir/ColumnTable");
            UNIT_ASSERT(hasColumn(descr, "add_1"));
            TestDescribeResult(descr, {NLs::HasColumnTableSchemaVersion(2)});
        }
        {
            auto descr = DescribePrivatePath(runtime, "/MyRoot/MyDir/Copy");
            UNIT_ASSERT(!hasColumn(descr, "add_1"));
            TestDescribeResult(descr, {NLs::HasColumnTableSchemaVersion(1)});
        }

        TestAlterColumnTable(runtime, ++txId, "/MyRoot/MyDir", R"(
            Name: "Copy"
            AlterSchema {
                AddColumns { Name: "add_2" Type: "Uint64" }
            }
        )", {{NKikimrScheme::StatusSchemeError, "path is a read-only copy column table; only Copy and Drop are allowed"}});

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy");
        env.TestWaitNotification(runtime, txId);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);
    }

    // Case 1: dropping the read-only copy (non-owner) leaves the source's
    // shard alive and only removes the copy's PathId from SharedShards.
    Y_UNIT_TEST(DropCopySharedShardCleanup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), 0u);

        const auto srcTabletIds = GetColumnShardTabletIds(runtime, "/MyRoot/MyDir/ColumnTable");
        UNIT_ASSERT_VALUES_UNEQUAL(srcTabletIds.size(), 0u);

        TestCopyColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy", "/MyRoot/MyDir/ColumnTable");
        env.TestWaitNotification(runtime, txId);

        const auto dstTabletIds = GetColumnShardTabletIds(runtime, "/MyRoot/MyDir/Copy");
        UNIT_ASSERT_VALUES_EQUAL(dstTabletIds, srcTabletIds);
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), srcTabletIds.size());

        const ui64 localShardIdx = ResolveLocalShardIdxByTabletId(runtime, srcTabletIds[0]);
        UNIT_ASSERT_VALUES_UNEQUAL(localShardIdx, 0u);
        const ui64 ownerBefore = GetShardOwnerLocalPathId(runtime, localShardIdx);

        const ui32 shardsBefore = CountShardsTableRows(runtime);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir/Copy", false, NLs::PathNotExist);
        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathExist);

        UNIT_ASSERT_VALUES_EQUAL(CountShardsTableRows(runtime), shardsBefore);
        UNIT_ASSERT_VALUES_EQUAL(GetShardOwnerLocalPathId(runtime, localShardIdx), ownerBefore);

        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), 0u);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathNotExist);
    }

    // Case 2: dropping the standalone owner with no sharers deletes the shard
    // and leaves the SharedShards table empty.
    Y_UNIT_TEST(DropOwnerNoSharersSharedShardsEmpty) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), 0u);

        // Drop the owner directly.
        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathNotExist);

        // SharedShards table must remain empty: nothing to clean up.
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), 0u);
    }

    // Case 3: dropping the owner while a copy (sharer) still exists must
    // transfer ownership to the next PathId in the shared set and remove the
    // (new owner, shardIdx) entry from SharedShards.
    Y_UNIT_TEST(DropOwnerWithSharersTransfersOwnership) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        TestCopyColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy", "/MyRoot/MyDir/ColumnTable");
        env.TestWaitNotification(runtime, txId);

        const auto srcTabletIds = GetColumnShardTabletIds(runtime, "/MyRoot/MyDir/ColumnTable");
        const auto dstTabletIds = GetColumnShardTabletIds(runtime, "/MyRoot/MyDir/Copy");
        UNIT_ASSERT_VALUES_UNEQUAL(srcTabletIds.size(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(srcTabletIds, dstTabletIds);

        const ui64 localShardIdx = ResolveLocalShardIdxByTabletId(runtime, srcTabletIds[0]);
        UNIT_ASSERT_VALUES_UNEQUAL(localShardIdx, 0u);

        const ui64 ownerBefore = GetShardOwnerLocalPathId(runtime, localShardIdx);

        // Resolve the copy's local path id via DescribePath.
        ui64 copyLocalPathId = 0;
        {
            auto copyDesc = DescribePath(runtime, "/MyRoot/MyDir/Copy");
            copyLocalPathId = copyDesc.GetPathDescription().GetSelf().GetPathId();
        }
        UNIT_ASSERT_VALUES_UNEQUAL(copyLocalPathId, 0u);
        UNIT_ASSERT_VALUES_UNEQUAL(copyLocalPathId, ownerBefore);

        // Sanity: SharedShards has one entry per shard before drop.
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), srcTabletIds.size());

        const ui32 shardsBefore = CountShardsTableRows(runtime);

        // Drop the OWNER while the copy still exists.
        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathNotExist);
        TestLs(runtime, "/MyRoot/MyDir/Copy", false, NLs::PathExist);

        // Tablet was NOT deleted: shard is still in the Shards table.
        UNIT_ASSERT_VALUES_EQUAL(CountShardsTableRows(runtime), shardsBefore);

        // Ownership has been transferred to the copy.
        UNIT_ASSERT_VALUES_EQUAL(GetShardOwnerLocalPathId(runtime, localShardIdx), copyLocalPathId);

        // The (newOwner, shardIdx) pair must have been removed from
        // SharedShards => no rows referencing this shard remain.
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime, localShardIdx), 0u);
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), 0u);

        // Final drop: now the (former-copy) is the sole owner with no sharers.
        // This must take the case-2 branch and delete the shard.
        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/MyDir/Copy", false, NLs::PathNotExist);

        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), 0u);
    }

    // Chained sharers (1 owner + 2 copies). Sequentially dropping the copies
    // must remove their entries from SharedShards but never delete shards.
    // Dropping the owner last must then delete the shards.
    Y_UNIT_TEST(DropAllSharersThenOwnerCleansAllSharedShards) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        TestCopyColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy1", "/MyRoot/MyDir/ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestCopyColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy2", "/MyRoot/MyDir/ColumnTable");
        env.TestWaitNotification(runtime, txId);

        const auto tabletIds = GetColumnShardTabletIds(runtime, "/MyRoot/MyDir/ColumnTable");
        UNIT_ASSERT_VALUES_UNEQUAL(tabletIds.size(), 0u);

        // Each shard now has two sharers (Copy1 + Copy2).
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), 2u * tabletIds.size());

        const ui64 localShardIdx = ResolveLocalShardIdxByTabletId(runtime, tabletIds[0]);
        UNIT_ASSERT_VALUES_UNEQUAL(localShardIdx, 0u);
        const ui64 ownerBefore = GetShardOwnerLocalPathId(runtime, localShardIdx);

        const ui32 shardsBefore = CountShardsTableRows(runtime);

        // Drop Copy1 -> one sharer left per shard, owner unchanged.
        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy1");
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(CountShardsTableRows(runtime), shardsBefore);
        UNIT_ASSERT_VALUES_EQUAL(GetShardOwnerLocalPathId(runtime, localShardIdx), ownerBefore);
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), tabletIds.size());

        // Drop Copy2 -> no sharers left, owner unchanged, shards still alive.
        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy2");
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(CountShardsTableRows(runtime), shardsBefore);
        UNIT_ASSERT_VALUES_EQUAL(GetShardOwnerLocalPathId(runtime, localShardIdx), ownerBefore);
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), 0u);

        // Drop owner -> shards must be deleted now.
        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathNotExist);
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), 0u);
        // Shards rows for the (now deleted) column shards must be gone.
        UNIT_ASSERT_VALUES_EQUAL(GetShardOwnerLocalPathId(runtime, localShardIdx), 0u);
    }

    // After reboot, SharedShards must be loaded back from the persisted table
    // and the drop logic must still behave correctly.
    Y_UNIT_TEST(DropCopyAfterRebootKeepsSharedShardsConsistent) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);

        TestCopyColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy", "/MyRoot/MyDir/ColumnTable");
        env.TestWaitNotification(runtime, txId);

        const auto tabletIds = GetColumnShardTabletIds(runtime, "/MyRoot/MyDir/ColumnTable");
        UNIT_ASSERT_VALUES_UNEQUAL(tabletIds.size(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), tabletIds.size());

        const ui64 localShardIdx = ResolveLocalShardIdxByTabletId(runtime, tabletIds[0]);
        UNIT_ASSERT_VALUES_UNEQUAL(localShardIdx, 0u);
        const ui64 ownerBefore = GetShardOwnerLocalPathId(runtime, localShardIdx);

        // Reboot the SchemeShard - SharedShards map must be reloaded.
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // After reboot, the persisted SharedShards entries must still be there.
        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), tabletIds.size());
        UNIT_ASSERT_VALUES_EQUAL(GetShardOwnerLocalPathId(runtime, localShardIdx), ownerBefore);

        // Drop the copy after reboot: must still correctly clean up.
        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy");
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(CountSharedShardsRows(runtime), 0u);
        UNIT_ASSERT_VALUES_EQUAL(GetShardOwnerLocalPathId(runtime, localShardIdx), ownerBefore);

        // Final drop of the owner must succeed normally.
        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathNotExist);
        UNIT_ASSERT_VALUES_EQUAL(GetShardOwnerLocalPathId(runtime, localShardIdx), 0u);
    }

    Y_UNIT_TEST(DropReadOnlyCopyColumnTableCounter) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        static constexpr auto counterName = "SchemeShard/ColumnTables";

        TestMkDir(runtime, ++txId, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        CheckSimpleCounter(runtime, counterName, 0);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot/MyDir", defaultTableSchema);
        env.TestWaitNotification(runtime, txId);
        CheckSimpleCounter(runtime, counterName, 1);

        TestCopyColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy1", "/MyRoot/MyDir/ColumnTable");
        env.TestWaitNotification(runtime, txId);

        TestCopyColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy2", "/MyRoot/MyDir/ColumnTable");
        env.TestWaitNotification(runtime, txId);

        CheckSimpleCounter(runtime, counterName, 3);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy1");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/MyDir/Copy1", false, NLs::PathNotExist);
        CheckSimpleCounter(runtime, counterName, 2);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "Copy2");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/MyDir/Copy2", false, NLs::PathNotExist);
        CheckSimpleCounter(runtime, counterName, 1);

        TestDropColumnTable(runtime, ++txId, "/MyRoot/MyDir", "ColumnTable");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/MyDir/ColumnTable", false, NLs::PathNotExist);
        CheckSimpleCounter(runtime, counterName, 0);
    }
}
