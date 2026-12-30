#include <ydb/core/formats/arrow/accessor/abstract/minmax_utils.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/columnshard/data_locks/locks/list.h>
#include <ydb/core/tx/columnshard/data_locks/manager/manager.h>
#include <ydb/core/tx/columnshard/engines/changes/actualization/construction/context.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/portions/data_accessor.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/versioned_index.h>
#include <ydb/core/tx/columnshard/engines/storage/actualizer/scheme/scheme.h>
#include <ydb/core/tx/columnshard/engines/storage/actualizer/tiering/tiering.h>
#include <ydb/core/tx/columnshard/engines/storage/data_stats/shard_data_stats.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/data.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/test_helper/portion_test_helper.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NActualizer {

namespace {

const TInternalPathId TestPathId = TInternalPathId::FromRawValue(1);
constexpr ui64 TestPortionId = 1;
constexpr ui32 PkColumnId = 1;
constexpr ui64 MemoryLimit = 512 * 1024 * 1024;

const TString Tier1 = NColumnShard::NTiers::TExternalStorageId("/Root/tier1").GetConfigPath();
const TString Tier2 = NColumnShard::NTiers::TExternalStorageId("/Root/tier2").GetConfigPath();
const TDuration Tier1EvictAfter = TDuration::Hours(1);
const TDuration Tier2EvictAfter = TDuration::Hours(2);

NKikimrSchemeOp::TColumnTableSchema MakeTestSchema(const ui64 version, const bool schemeNeedActualization, const bool tieringNeedActualization) {
    NKikimrSchemeOp::TColumnTableSchema proto;
    *proto.MutableColumns()->Add() = NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)).CreateColumn(PkColumnId);
    proto.AddKeyColumnNames("pk");
    proto.SetVersion(version);
    proto.MutableOptions()->SetSchemeNeedActualization(schemeNeedActualization);
    proto.MutableOptions()->SetTieringNeedActualization(tieringNeedActualization);
    return proto;
}

TIndexInfo MakeTestIndexInfo(const std::shared_ptr<TSchemaObjectsCache>& cache, const ui64 version, const bool schemeNeedActualization,
    const bool tieringNeedActualization = false) {
    auto result = TIndexInfo::BuildFromProto(
        version, MakeTestSchema(version, schemeNeedActualization, tieringNeedActualization), TTestStoragesManager::GetInstance(), cache);
    UNIT_ASSERT(result);
    return std::move(*result);
}

TTiering MakeTestTiering() {
    TTiering result;
    UNIT_ASSERT(result.Add(std::make_shared<TTierInfo>(NColumnShard::NTiers::TExternalStorageId(Tier1), Tier1EvictAfter, "pk", 1)));
    UNIT_ASSERT(result.Add(std::make_shared<TTierInfo>(NColumnShard::NTiers::TExternalStorageId(Tier2), Tier2EvictAfter, "pk", 1)));
    return result;
}

std::optional<TRWAddress> GetTtlTaskAddressForMinMaxPayloads(const std::vector<TString>& payloads, const bool nullable,
    const TString& tierName = {}, const bool disableTiering = false, const bool changeTtlColumn = false) {
    constexpr ui32 TtlColumnId = 2;
    constexpr ui32 IndexId = 1001;
    const auto storages = TTestStoragesManager::GetInstance();
    const auto cache = std::make_shared<TSchemaObjectsCache>();
    auto proto = MakeTestSchema(1, false, false);
    auto* ttlColumn = proto.AddColumns();
    *ttlColumn = NArrow::NTest::TTestColumn("ts", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)).CreateColumn(TtlColumnId);
    ttlColumn->SetNotNull(!nullable);
    *proto.AddIndexes() = NIndexes::TIndexMetaContainer(
        std::make_shared<NIndexes::NMinMax::TIndexMeta>(IndexId, "idx", IStoragesManager::LocalMetadataStorageId, false, TtlColumnId,
            NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>())))
                              .SerializeToProto();
    auto indexInfo = TIndexInfo::BuildFromProto(1, proto, storages, cache);
    UNIT_ASSERT(indexInfo);
    UNIT_ASSERT_VALUES_EQUAL(indexInfo->GetColumnFieldVerified(TtlColumnId)->nullable(), nullable);
    TVersionedIndex versionedIndex;
    versionedIndex.AddIndex(TSnapshot(1, 1), cache->GetOrInsertIndexInfo(std::move(*indexInfo)));

    constexpr ui32 RecordsPerChunk = 2;
    const ui32 recordsCount = RecordsPerChunk * Max<size_t>(1, payloads.size());
    auto portion =
        NTest::MakeTestCompactedPortion(TestPathId, TestPortionId, 1, recordsCount, recordsCount, TSnapshot(1, 1), std::nullopt, tierName);
    portion->AddRuntimeFeature(TPortionInfo::ERuntimeFeature::Optimized);
    THashMap<ui64, std::shared_ptr<TPortionInfo>> portions = { { TestPortionId, portion } };
    TTieringActualizer actualizer(TestPathId, versionedIndex, storages);
    const auto now = TInstant::Now();
    const auto extractTaskAddress = [&]() -> std::optional<TRWAddress> {
        TSaverContext saverContext(storages);
        const NColumnShard::TEngineLogsCounters counters;
        TTieringProcessContext context(
            MemoryLimit, saverContext, std::make_shared<NDataLocks::TManager>(), versionedIndex, counters, std::make_shared<TController>());
        TInternalTasksContext internalContext;
        const auto tooEarly = TTieringGlobalCounters::GetSkipEvictionForTooEarly();
        const auto tooEarlyBefore = tooEarly->Val();
        actualizer.ExtractTasks(context, TExternalTasksContext(portions), internalContext);
        // Expired portions and NULLs must not enter the waiting queue.
        UNIT_ASSERT_VALUES_EQUAL(tooEarly->Val(), tooEarlyBefore);
        const auto& tasks = context.GetTasks();
        if (tasks.empty()) {
            return std::nullopt;
        }
        UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->second.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->second.front().GetPortionsCount(), 1);
        return tasks.begin()->first;
    };
    if (changeTtlColumn) {
        TTiering previousTiering;
        UNIT_ASSERT(
            previousTiering.Add(std::make_shared<TTierInfo>(NColumnShard::NTiers::TExternalStorageId(Tier1), TDuration::Seconds(1), "pk", 1)));
        actualizer.Refresh(previousTiering, TAddExternalContext(now, portions));
        UNIT_ASSERT(!extractTaskAddress());
    }
    TTiering tiering;
    UNIT_ASSERT(tiering.Add(TTierInfo::MakeTtl(TDuration::Seconds(1), "ts", 1)));
    actualizer.Refresh(tiering, TAddExternalContext(now, portions));
    // Missing metadata must not be interpreted as a known NULL maximum.
    UNIT_ASSERT(!extractTaskAddress());

    std::vector<TIndexChunk> chunks;
    for (ui32 i = 0; i < payloads.size(); ++i) {
        chunks.emplace_back(IndexId, i, RecordsPerChunk, payloads[i].size(), payloads[i]);
    }
    // The actualizer only needs the inplace indexes from this accessor.
    const std::vector<TUnifiedBlobId> blobIds;
    const std::vector<TColumnRecord> records;
    const TPortionDataAccessor accessor(portion, blobIds, records, chunks, false);
    actualizer.ActualizePortionInfo(accessor, TActualizationContext(now));
    if (disableTiering) {
        actualizer.Refresh(std::nullopt, TAddExternalContext(now, portions));
    } else {
        // Refresh must also preserve the decision made from the cached maximum.
        actualizer.Refresh(tiering, TAddExternalContext(now, portions));
    }
    return extractTaskAddress();
}

class TTestEnv {
private:
    const TInstant TestStart = TInstant::Now();

    const std::shared_ptr<TSchemaObjectsCache> Cache = std::make_shared<TSchemaObjectsCache>();
    const std::shared_ptr<IStoragesManager> Storages = TTestStoragesManager::GetInstance();
    const std::shared_ptr<NDataLocks::TManager> DataLocksManager = std::make_shared<NDataLocks::TManager>();
    TVersionedIndex VersionedIndex;
    THashMap<ui64, std::shared_ptr<TPortionInfo>> Portions;
    std::optional<TTieringActualizer> Actualizer;
    const NColumnShard::TEngineLogsCounters Counters;

    YDB_READONLY_DEF(std::shared_ptr<TController>, Controller);

public:
    TTestEnv()
        : Controller(std::make_shared<TController>())
    {
        VersionedIndex.AddIndex(TSnapshot(1, 1), Cache->GetOrInsertIndexInfo(MakeTestIndexInfo(Cache, 1, false)));
        Actualizer.emplace(TestPathId, VersionedIndex, Storages);
    }

    const NColumnShard::TEngineLogsCounters& GetCounters() const {
        return Counters;
    }

    const std::shared_ptr<NDataLocks::TManager>& GetDataLocksManager() const {
        return DataLocksManager;
    }

    TRWAddress MakeAddress(const TString& targetTier) const {
        const auto& indexInfo = VersionedIndex.GetLastSchema()->GetIndexInfo();
        return TRWAddress(indexInfo.GetUsedStorageIds(IStoragesManager::DefaultStorageId), indexInfo.GetUsedStorageIds(targetTier));
    }

    // Eviction of a portion living on the default storage to targetTier, i.e. features addressed as MakeAddress(targetTier).
    TPortionEvictionFeatures MakeEvictionFeatures(const TString& targetTier) const {
        const auto schema = VersionedIndex.GetLastSchema();
        TPortionEvictionFeatures result(schema->GetVersion(), schema, schema, IStoragesManager::DefaultStorageId);
        result.SetTargetTierName(targetTier);
        return result;
    }

    // A portion on the default storage whose eviction column (the pk) holds T - dataAge.
    std::shared_ptr<TPortionInfo> MakePortion(const TDuration dataAge) const {
        const TInstant maxPk = TestStart - dataAge;
        auto result =
            NTest::MakeTestCompactedPortion(TestPathId, TestPortionId, maxPk.Seconds(), maxPk.Seconds(), 10, TSnapshot(1, 1), std::nullopt);
        result->AddRuntimeFeature(TPortionInfo::ERuntimeFeature::Optimized);
        return result;
    }

    // Builds the context the way StartTtl does: a fresh one per round, sharing the tablet-wide controller.
    TTieringProcessContext MakeProcessContext() const {
        TSaverContext saverContext(Storages);
        return TTieringProcessContext(MemoryLimit, saverContext, DataLocksManager, VersionedIndex, Counters, Controller);
    }

    // Queues a portion at T - insertedAgo, with its pk holding T - insertedAgo - ageOnInsert. The queue key is
    // decided at that instant and is never recomputed afterwards.
    void QueuePortion(const TDuration insertedAgo, const TDuration ageOnInsert) {
        Portions.emplace(TestPortionId, MakePortion(insertedAgo + ageOnInsert));
        Actualizer->Refresh(MakeTestTiering(), TAddExternalContext(TestStart - insertedAgo, Portions));
    }

    void QueueTieredPortion(const TString& storageId, const TDuration dataAge) {
        const TInstant maxPk = TestStart - dataAge;
        auto tiered = NTest::MakeTestCompactedPortion(
            TestPathId, TestPortionId, maxPk.Seconds(), maxPk.Seconds(), 10, TSnapshot(1, 1), std::nullopt, storageId);
        tiered->AddRuntimeFeature(TPortionInfo::ERuntimeFeature::Optimized);
        Portions.emplace(TestPortionId, std::move(tiered));
    }

    void RefreshTiering(const std::optional<TTiering>& tiering) {
        Actualizer->Refresh(tiering, TAddExternalContext(TestStart, Portions));
    }

    void SetTieringNeedActualization(const bool enabled) {
        const ui64 version = VersionedIndex.GetLastSchema()->GetVersion() + 1;
        VersionedIndex.AddIndex(TSnapshot(version, 1), Cache->GetOrInsertIndexInfo(MakeTestIndexInfo(Cache, version, false, enabled)));
        Actualizer->RefreshScheme(TAddExternalContext(TestStart, Portions));
    }

    THashMap<TRWAddress, std::vector<TTaskConstructor>> ExtractTasks() {
        auto context = MakeProcessContext();
        TInternalTasksContext internalContext;
        Actualizer->ExtractTasks(context, TExternalTasksContext(Portions), internalContext);
        return context.GetTasks();
    }
};

// The scheme actualizer rewrites every portion whose stored version is below the threshold with the latest schema. The
// threshold is v2 here (the version that set SchemeNeedActualization), so a portion written under v1 is a candidate.
class TSchemeTestEnv {
private:
    const std::shared_ptr<TSchemaObjectsCache> Cache = std::make_shared<TSchemaObjectsCache>();
    const std::shared_ptr<IStoragesManager> Storages = TTestStoragesManager::GetInstance();
    const std::shared_ptr<NDataLocks::TManager> DataLocksManager = std::make_shared<NDataLocks::TManager>();
    const std::shared_ptr<TController> Controller = std::make_shared<TController>();
    const NColumnShard::TEngineLogsCounters Counters;
    TVersionedIndex VersionedIndex;
    THashMap<ui64, std::shared_ptr<TPortionInfo>> Portions;
    std::optional<TSchemeActualizer> Actualizer;

public:
    TSchemeTestEnv() {
        VersionedIndex.AddIndex(TSnapshot(1, 1), Cache->GetOrInsertIndexInfo(MakeTestIndexInfo(Cache, 1, false)));
        VersionedIndex.AddIndex(TSnapshot(2, 1), Cache->GetOrInsertIndexInfo(MakeTestIndexInfo(Cache, 2, true)));
        Actualizer.emplace(TestPathId, VersionedIndex);
    }

    // Queues portions written under schema v1 (below the threshold v2).
    void QueuePortions(const ui64 count) {
        for (ui64 portionId = 1; portionId <= count; ++portionId) {
            Portions.emplace(portionId, NTest::MakeTestCompactedPortion(TestPathId, portionId, 10, 19, 10, TSnapshot(1, 1), std::nullopt));
        }
        Actualizer->Refresh(TAddExternalContext(TInstant::Now(), Portions));
    }

    // Samples in the histograms of the TTL lag of a portion that did not fit the current task. A schema rewrite has no
    // such lag.
    ui64 GetSkipLagSamples() const {
        ui64 result = 0;
        for (const TString name : { "Ttl/PortionToEvict/Skip/ProcessMemory/Lag/Duration", "Ttl/PortionToEvict/Skip/TxLimit/Lag/Duration" }) {
            const auto snapshot = Counters.GetHistogram(name, NMonitoring::ExponentialHistogram(18, 2, 5))->Snapshot();
            for (ui32 i = 0; i < snapshot->Count(); ++i) {
                result += snapshot->Value(i);
            }
        }
        return result;
    }

    // Drops schema v1 (EnableCSSchemasCollapsing): a portion written under it resolves to v2 from now on, but still
    // stores v1.
    void CollapseSchemaOntoTarget() {
        VersionedIndex.EraseVersion(1);
    }

    THashMap<TRWAddress, std::vector<TTaskConstructor>> ExtractTasks(const ui64 memoryLimit = MemoryLimit) {
        TSaverContext saverContext(Storages);
        TTieringProcessContext context(memoryLimit, saverContext, DataLocksManager, VersionedIndex, Counters, Controller);
        TInternalTasksContext internalContext;
        Actualizer->ExtractTasks(context, TExternalTasksContext(Portions), internalContext);
        return context.GetTasks();
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TActualizationTruncate) {
    bool ShouldCancelEviction(const std::optional<TSnapshot>& secondTableTruncate) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto tabletActor = runtime.AllocateEdgeActor();
        return runtime.RunCall([&] {
            const auto cache = std::make_shared<TSchemaObjectsCache>();
            const auto storages = TTestStoragesManager::GetInstance();
            TColumnEngineForLogs engine(1, cache, std::make_shared<NDataAccessorControl::TActorAccessorsManager>(tabletActor), storages,
                TSnapshot(1, 1), MakeTestIndexInfo(cache, 1, false), std::make_shared<NColumnShard::TShardDataStats>(storages, 1));
            const auto secondPathId = TInternalPathId::FromRawValue(2);
            engine.RegisterTable(TestPathId);
            engine.RegisterTable(secondPathId);

            TTestEnv env;
            TTTLColumnEngineChanges task(env.MakeAddress(Tier2), TSaverContext(storages));
            task.AddPortionToEvict(NTest::MakeTestWrittenPortion(TestPathId, 1, 10, TSnapshot(10, 1)), env.MakeEvictionFeatures(Tier2));
            task.AddPortionToEvict(
                NTest::MakeTestCompactedPortion(secondPathId, 2, 1, 10, 10, TSnapshot(10, 3), std::nullopt), env.MakeEvictionFeatures(Tier2));
            if (secondTableTruncate) {
                engine.MutableGranuleVerified(secondPathId).AddTruncate(*secondTableTruncate);
            }
            return task.ShouldCancel(engine);
        });
    }

    Y_UNIT_TEST(NoTruncateAllowsEviction) {
        UNIT_ASSERT(!ShouldCancelEviction(std::nullopt));
    }

    Y_UNIT_TEST(OlderInputFromAnotherTableDoesNotCancelEviction) {
        UNIT_ASSERT(!ShouldCancelEviction(TSnapshot(10, 2)));
    }

    Y_UNIT_TEST(InputAtTruncateCancelsWholeEviction) {
        UNIT_ASSERT(ShouldCancelEviction(TSnapshot(10, 3)));
    }
}

Y_UNIT_TEST_SUITE(TTieringProcessContextTests) {
    Y_UNIT_TEST(FirstTaskIsBuiltForFreeAddress) {
        TTestEnv env;
        auto context = env.MakeProcessContext();
        UNIT_ASSERT_EQUAL(context.AddPortion(env.MakePortion(TDuration::Zero()), env.MakeEvictionFeatures(Tier2), TDuration::Zero()),
            TTieringProcessContext::EAddPortionResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(context.GetTasks().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(context.GetTasks().begin()->first, env.MakeAddress(Tier2));
    }

    Y_UNIT_TEST(EvictionCanRecordAnInputRemovedAfterSelection) {
        TTestEnv env;
        auto portion = env.MakePortion(TDuration::Zero());
        auto context = env.MakeProcessContext();
        UNIT_ASSERT_EQUAL(
            context.AddPortion(portion, env.MakeEvictionFeatures(Tier2), TDuration::Zero()), TTieringProcessContext::EAddPortionResult::SUCCESS);
        const auto& task = context.GetTasks().begin()->second.front().GetTask();

        portion->SetRemoveSnapshot(TSnapshot(2, 1));
        task->AddPortionToRemove(portion, /*addIntoDataAccessRequest=*/false);
        UNIT_ASSERT(task->GetPortionsToRemove().GetPortions().contains(portion->GetAddress()));
    }

    Y_UNIT_TEST(RWProgressCountsDataLocksOnly) {
        TTestEnv env;
        const auto skipped = env.GetCounters().GetDeriviative("Actualization/Skip/RWProgress/Count");
        const auto before = skipped->Val();
        auto portion = env.MakePortion(TDuration::Zero());
        auto guard = env.GetDataLocksManager()->RegisterLock(std::make_shared<NDataLocks::TListPortionsLock>(
            "test_compaction", std::vector<std::shared_ptr<TPortionInfo>>{ portion }, NDataLocks::ELockCategory::Compaction));

        auto context = env.MakeProcessContext();
        UNIT_ASSERT_EQUAL(context.AddPortion(portion, env.MakeEvictionFeatures(Tier2), TDuration::Zero()),
            TTieringProcessContext::EAddPortionResult::PORTION_LOCKED);
        UNIT_ASSERT_VALUES_EQUAL(skipped->Val(), before + 1);
        UNIT_ASSERT(context.GetTasks().empty());

        // Reconsidering a portion in the same pass does not encounter the lock again.
        UNIT_ASSERT_EQUAL(context.AddPortion(portion, env.MakeEvictionFeatures(Tier2), TDuration::Zero()),
            TTieringProcessContext::EAddPortionResult::PORTION_LOCKED);
        UNIT_ASSERT_VALUES_EQUAL(skipped->Val(), before + 1);
        UNIT_ASSERT(context.GetTasks().empty());

        guard->Release(*env.GetDataLocksManager());
        auto nextContext = env.MakeProcessContext();
        UNIT_ASSERT_EQUAL(nextContext.AddPortion(portion, env.MakeEvictionFeatures(Tier2), TDuration::Zero()),
            TTieringProcessContext::EAddPortionResult::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(nextContext.GetTasks().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(skipped->Val(), before + 1);
    }

    Y_UNIT_TEST(FirstTaskIsNotBuiltForAddressAtLimit) {
        TTestEnv env;
        // tier2 already holds the single task its address is allowed to have in progress
        env.GetController()->StartActualization(env.MakeAddress(Tier2));

        auto context = env.MakeProcessContext();
        UNIT_ASSERT_EQUAL(context.AddPortion(env.MakePortion(TDuration::Zero()), env.MakeEvictionFeatures(Tier2), TDuration::Zero()),
            TTieringProcessContext::EAddPortionResult::TASK_LIMIT_EXCEEDED);
        UNIT_ASSERT(context.GetTasks().empty());
    }
}

// A portion's target tier depends on how old its data is, so the address it is queued under and the address its task
// ends up under are computed at different instants and need not match. That is why the caller's per-queue check
// cannot stand in for the check above.
Y_UNIT_TEST_SUITE(TTieringActualizerTests) {
    Y_UNIT_TEST(TtlMinMaxNullPresence) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());

        const NArrow::NAccessor::TMinMax expired(
            *arrow::StructScalar::Make({ std::make_shared<arrow::UInt64Scalar>(1), std::make_shared<arrow::UInt64Scalar>(1) }, { "min", "max" })
                 .ValueOrDie());
        const TString legacy = expired.ToBinaryString();
        const TString withoutNulls = NIndexes::NMinMax::TIndexData(expired, false, false).ToBinaryString();
        const TString withNulls = NIndexes::NMinMax::TIndexData(expired, true, false).ToBinaryString();
        const TString allNulls = "0";

        // Legacy bounds keep their old behavior, including for nullable columns.
        UNIT_ASSERT(GetTtlTaskAddressForMinMaxPayloads({ legacy }, true));
        UNIT_ASSERT(GetTtlTaskAddressForMinMaxPayloads({ legacy }, false));
        UNIT_ASSERT(GetTtlTaskAddressForMinMaxPayloads({ withoutNulls }, true));
        UNIT_ASSERT(!GetTtlTaskAddressForMinMaxPayloads({ withNulls }, true));
        UNIT_ASSERT(!GetTtlTaskAddressForMinMaxPayloads({ allNulls }, true));
        UNIT_ASSERT(!GetTtlTaskAddressForMinMaxPayloads({ TString(1, '\0') }, true));
        UNIT_ASSERT(!GetTtlTaskAddressForMinMaxPayloads({ allNulls, withoutNulls }, true));
        UNIT_ASSERT(!GetTtlTaskAddressForMinMaxPayloads({ withoutNulls, allNulls }, true));
        UNIT_ASSERT(GetTtlTaskAddressForMinMaxPayloads({ legacy, withoutNulls }, true));
        UNIT_ASSERT(GetTtlTaskAddressForMinMaxPayloads({ withoutNulls, legacy }, true));
        UNIT_ASSERT(!GetTtlTaskAddressForMinMaxPayloads({ legacy, withNulls }, true));
        UNIT_ASSERT(!GetTtlTaskAddressForMinMaxPayloads({ withNulls, legacy }, true));
        UNIT_ASSERT(GetTtlTaskAddressForMinMaxPayloads({ withoutNulls, withoutNulls }, true));
        UNIT_ASSERT(GetTtlTaskAddressForMinMaxPayloads({ legacy }, true, Tier1));
        UNIT_ASSERT(GetTtlTaskAddressForMinMaxPayloads({ withoutNulls }, true, Tier1));
        // Archived NULLs return to the default storage both with TTL enabled and after disabling it.
        for (const bool disableTiering : { false, true }) {
            for (const auto& payload : { withNulls, allNulls }) {
                const auto address = GetTtlTaskAddressForMinMaxPayloads({ payload }, true, Tier1, disableTiering);
                UNIT_ASSERT(address);
                UNIT_ASSERT_VALUES_EQUAL(*address, TRWAddress({ Tier1 }, { IStoragesManager::DefaultStorageId }));
            }
        }
    }

    Y_UNIT_TEST(ChangingTtlColumnRestoresArchivedNullPortions) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());

        const NArrow::NAccessor::TMinMax expired(
            *arrow::StructScalar::Make({ std::make_shared<arrow::UInt64Scalar>(1), std::make_shared<arrow::UInt64Scalar>(1) }, { "min", "max" })
                 .ValueOrDie());
        const TString withoutNulls = NIndexes::NMinMax::TIndexData(expired, false, false).ToBinaryString();
        const TString withNulls = NIndexes::NMinMax::TIndexData(expired, true, false).ToBinaryString();
        const TString allNulls =
            NIndexes::NMinMax::TIndexData(NArrow::NAccessor::TMinMax::MakeNull(arrow::uint64()), true, false).ToBinaryString();

        // The portion was archived by pk; the new TTL column ts contains NULLs.
        for (const auto& payloads :
            std::vector<std::vector<TString>>{ { withNulls }, { allNulls }, { withoutNulls, allNulls }, { allNulls, withoutNulls } }) {
            const auto address = GetTtlTaskAddressForMinMaxPayloads(payloads, true, Tier1, false, true);
            UNIT_ASSERT(address);
            UNIT_ASSERT_VALUES_EQUAL(*address, TRWAddress({ Tier1 }, { IStoragesManager::DefaultStorageId }));
        }

        // Unknown statistics keep the portion in place; a comparable expired maximum still deletes it.
        UNIT_ASSERT(!GetTtlTaskAddressForMinMaxPayloads({}, true, Tier1, false, true));
        const auto address = GetTtlTaskAddressForMinMaxPayloads({ withoutNulls }, true, Tier1, false, true);
        UNIT_ASSERT(address);
        UNIT_ASSERT_VALUES_EQUAL(*address, TRWAddress({ Tier1 }, { TTierInfo::GetTtlTierName() }));
    }

    Y_UNIT_TEST(DeferredBatchQueuesCompactedPortionForEviction) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        runtime.AdvanceCurrentTime(TDuration::Hours(3));
        const auto tabletActor = runtime.AllocateEdgeActor();
        const auto tasks = runtime.RunCall([&] {
            NKikimrTxColumnShard::TSchemaPresetVersionInfo version;
            version.SetId(1);
            *version.MutableSchema() = MakeTestSchema(1, false, false);
            auto* planner = version.MutableSchema()->MutableOptions()->MutableCompactionPlannerConstructor();
            planner->SetClassName("lc-buckets");
            planner->MutableLCBuckets()->AddLevels()->SetClassName("Zero");

            const auto storages = TTestStoragesManager::GetInstance();
            TColumnEngineForLogs engine(1, std::make_shared<TSchemaObjectsCache>(),
                std::make_shared<NDataAccessorControl::TActorAccessorsManager>(tabletActor), storages, TSnapshot(1, 1), 1,
                IColumnEngine::TSchemaVersionView(version), std::make_shared<NColumnShard::TShardDataStats>(storages, 1));
            engine.RegisterTableToLoad(TestPathId);
            engine.OnTieringModified(MakeTestTiering(), TestPathId);
            auto portion = NTest::MakeTestCompactedPortion(TestPathId, TestPortionId, 1, 10, 10, TSnapshot(1, 1), std::nullopt);
            engine.AddPortionsLoadedInBatch(TestPathId, { portion }, TLoadedKeyRanges::BuildEverything());
            return engine.StartTtl({}, std::make_shared<NDataLocks::TManager>(), MemoryLimit).size();
        });
        UNIT_ASSERT_VALUES_EQUAL(tasks, 1);
    }

    Y_UNIT_TEST(PrefixChangesMoveExistingPortionsWhenActualizationEnabled) {
        using NColumnShard::NTiers::TExternalStorageId;
        const std::vector<std::optional<TString>> prefixes = { std::nullopt, TString(), TString("old/data"), TString("new/data") };
        for (const auto& oldPrefix : prefixes) {
            for (const auto& newPrefix : prefixes) {
                TTestEnv env;
                const TString oldTier = TExternalStorageId(Tier1, oldPrefix).ToString();
                const TString newTier = TExternalStorageId(Tier1, newPrefix).ToString();
                env.QueueTieredPortion(oldTier, TDuration::Minutes(90));
                TTiering tiering;
                UNIT_ASSERT(tiering.Add(std::make_shared<TTierInfo>(TExternalStorageId::FromString(newTier), Tier1EvictAfter, "pk", 1)));
                env.RefreshTiering(tiering);
                UNIT_ASSERT(env.ExtractTasks().empty());

                env.SetTieringNeedActualization(true);
                const auto tasks = env.ExtractTasks();
                if (oldTier == newTier) {
                    UNIT_ASSERT(tasks.empty());
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->first, TRWAddress({ oldTier }, { newTier }));
                }
            }
        }
    }

    Y_UNIT_TEST(DisablingActualizationRemovesPendingPrefixMigration) {
        using NColumnShard::NTiers::TExternalStorageId;
        TTestEnv env;
        env.QueueTieredPortion(Tier1, TDuration::Minutes(90));
        TTiering tiering;
        const TString target = TExternalStorageId(Tier1, TString("new/data")).ToString();
        UNIT_ASSERT(tiering.Add(std::make_shared<TTierInfo>(TExternalStorageId::FromString(target), Tier1EvictAfter, "pk", 1)));
        env.RefreshTiering(tiering);
        env.SetTieringNeedActualization(true);
        env.SetTieringNeedActualization(false);
        UNIT_ASSERT(env.ExtractTasks().empty());

        env.SetTieringNeedActualization(true);
        const auto tasks = env.ExtractTasks();
        UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->first, TRWAddress({ Tier1 }, { target }));
    }

    Y_UNIT_TEST(ActualizationPreservesLaterTransitions) {
        using NColumnShard::NTiers::TExternalStorageId;
        const TString oldTier = TExternalStorageId(Tier1, TString("old/data")).ToString();
        for (const bool deleteTier : { false, true }) {
            TTestEnv env;
            env.QueueTieredPortion(oldTier, TDuration::Hours(3));
            TTiering tiering;
            UNIT_ASSERT(tiering.Add(std::make_shared<TTierInfo>(TExternalStorageId(Tier1, TString("new/data")), Tier1EvictAfter, "pk", 1)));
            UNIT_ASSERT(tiering.Add(deleteTier ? TTierInfo::MakeTtl(Tier2EvictAfter, "pk", 1)
                                               : std::make_shared<TTierInfo>(TExternalStorageId(Tier2), Tier2EvictAfter, "pk", 1)));
            env.RefreshTiering(tiering);
            env.SetTieringNeedActualization(true);
            const auto tasks = env.ExtractTasks();
            UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
            const TString target = deleteTier ? TTierInfo::GetTtlTierName() : Tier2;
            UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->first, TRWAddress({ oldTier }, { target }));
        }
    }

    Y_UNIT_TEST(PrefixChangesDoNotMoveExistingPortions) {
        using NColumnShard::NTiers::TExternalStorageId;
        const std::vector<std::optional<TString>> prefixes = { std::nullopt, TString(), TString("old/data"), TString("new/data") };
        for (auto&& oldPrefix : prefixes) {
            for (auto&& newPrefix : prefixes) {
                TTestEnv env;
                env.QueueTieredPortion(TExternalStorageId(Tier1, oldPrefix).ToString(), TDuration::Minutes(90));
                TTiering tiering;
                UNIT_ASSERT(tiering.Add(std::make_shared<TTierInfo>(TExternalStorageId(Tier1, newPrefix), Tier1EvictAfter, "pk", 1)));
                env.RefreshTiering(tiering);
                UNIT_ASSERT(env.ExtractTasks().empty());
            }
        }
    }

    Y_UNIT_TEST(NewEvictionsUseNewPrefix) {
        using NColumnShard::NTiers::TExternalStorageId;
        TTestEnv env;
        env.QueuePortion(TDuration::Zero(), TDuration::Minutes(90));
        const TString newTier = TExternalStorageId(Tier1, TString("new/data")).ToString();
        TTiering tiering;
        UNIT_ASSERT(tiering.Add(std::make_shared<TTierInfo>(TExternalStorageId::FromString(newTier), Tier1EvictAfter, "pk", 1)));
        env.RefreshTiering(tiering);
        const auto tasks = env.ExtractTasks();
        UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->first, env.MakeAddress(newTier));
    }

    Y_UNIT_TEST(PrefixChangePreservesLaterTransitions) {
        using NColumnShard::NTiers::TExternalStorageId;
        const TString oldTier = TExternalStorageId(Tier1, TString("old/data")).ToString();
        for (const bool deleteTier : { false, true }) {
            TTestEnv env;
            env.QueueTieredPortion(oldTier, TDuration::Hours(3));
            TTiering tiering;
            UNIT_ASSERT(tiering.Add(std::make_shared<TTierInfo>(TExternalStorageId(Tier1, TString("new/data")), Tier1EvictAfter, "pk", 1)));
            UNIT_ASSERT(
                tiering.Add(deleteTier ? TTierInfo::MakeTtl(Tier2EvictAfter, "pk", 1)
                                       : std::make_shared<TTierInfo>(TExternalStorageId(Tier2, TString("cold")), Tier2EvictAfter, "pk", 1)));
            env.RefreshTiering(tiering);
            const auto tasks = env.ExtractTasks();
            UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
            const TString target = deleteTier ? TTierInfo::GetTtlTierName() : TExternalStorageId(Tier2, TString("cold")).ToString();
            UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->first, TRWAddress({ oldTier }, { target }));
        }
    }

    Y_UNIT_TEST(DistinctPrefixesOfSameStorageRemainSeparateStages) {
        using NColumnShard::NTiers::TExternalStorageId;
        TTestEnv env;
        const TExternalStorageId warm(Tier1, TString("warm"));
        const TExternalStorageId cold(Tier1, TString("cold"));
        env.QueueTieredPortion(warm.ToString(), TDuration::Hours(3));
        TTiering tiering;
        UNIT_ASSERT(tiering.Add(std::make_shared<TTierInfo>(warm, Tier1EvictAfter, "pk", 1)));
        UNIT_ASSERT(tiering.Add(std::make_shared<TTierInfo>(cold, Tier2EvictAfter, "pk", 1)));
        env.RefreshTiering(tiering);
        const auto tasks = env.ExtractTasks();
        UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->first, TRWAddress({ warm.ToString() }, { cold.ToString() }));
    }

    Y_UNIT_TEST(ResetTieringReturnsOldPrefixDataToDefaultStorage) {
        TTestEnv env;
        const TString oldTier = NColumnShard::NTiers::TExternalStorageId(Tier1, TString("old/data")).ToString();
        env.QueueTieredPortion(oldTier, TDuration::Hours(3));
        env.RefreshTiering(std::nullopt);
        const auto tasks = env.ExtractTasks();
        UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->first, TRWAddress({ oldTier }, { IStoragesManager::DefaultStorageId }));
    }

    Y_UNIT_TEST(TargetTierIsRecomputedOnTaskBuild) {
        TTestEnv env;
        // at T-2h the data (T-2h30m) is 30 minutes old: due for no tier at all, tier1 being merely its next hop in
        // another 30 minutes, so tier1 is the only target the queueing could possibly settle on
        env.QueuePortion(TDuration::Hours(2), TDuration::Minutes(30));

        // at T the same data is 2h30m old, past tier2's 2h boundary. The task is addressed to tier2, so its address
        // was decided while it was being built and not while its portion was being queued.
        const auto tasks = env.ExtractTasks();
        UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->first, env.MakeAddress(Tier2));
        UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->second.size(), 1);
    }

    Y_UNIT_TEST(NoTasksOverLimitForRecomputedAddress) {
        TTestEnv env;
        // queued while headed for tier1, addressed to tier2 once built (see TargetTierIsRecomputedOnTaskBuild)
        env.QueuePortion(TDuration::Hours(2), TDuration::Minutes(30));

        // An eviction to tier2 started by an earlier round, before T. An address counts as busy from
        // StartActualization (TTTLColumnEngineChanges::DoStart) until FinishActualization (DoOnFinish), which runs
        // only when that task completes; nothing completes it here, so at T tier2 still holds its one allowed task.
        env.GetController()->StartActualization(env.MakeAddress(Tier2));

        // at T the queue key (tier1) is free, so the portion reaches the task building, but its task would belong to
        // the busy tier2 address and must not be built
        UNIT_ASSERT(env.ExtractTasks().empty());
    }
}

Y_UNIT_TEST_SUITE(TSchemeActualizerTests) {
    Y_UNIT_TEST(CollapsedSchemaPortionIsStillRewritten) {
        TSchemeTestEnv env;
        env.QueuePortions(1);
        // once v1 collapses onto v2 the lookup of the portion's version gives v2, but the version it stores is still
        // below the threshold: the portion is rewritten (an index v2 added would be built), not dropped as current
        env.CollapseSchemaOntoTarget();
        const auto tasks = env.ExtractTasks();
        UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tasks.begin()->second.size(), 1);
    }

    // The scheme actualizer has no TTL lag to pass with a portion. Opening the next task for a portion that does not fit
    // the current one must not report that lag.
    Y_UNIT_TEST(RewriteSplitByPortionsCount) {
        TSchemeTestEnv env;
        // a task takes 999 portions
        env.QueuePortions(1000);
        const auto tasks = env.ExtractTasks();
        UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
        const auto& addressTasks = tasks.begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(addressTasks.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(addressTasks[0].GetPortionsCount(), 999);
        UNIT_ASSERT_VALUES_EQUAL(addressTasks[1].GetPortionsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(env.GetSkipLagSamples(), 0);
    }

    Y_UNIT_TEST(RewriteSplitByMemoryLimit) {
        TSchemeTestEnv env;
        env.QueuePortions(2);
        // the first portion alone exceeds the limit, so the second one goes to another task
        const auto tasks = env.ExtractTasks(1);
        UNIT_ASSERT_VALUES_EQUAL(tasks.size(), 1);
        const auto& addressTasks = tasks.begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(addressTasks.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(addressTasks[0].GetPortionsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(addressTasks[1].GetPortionsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(env.GetSkipLagSamples(), 0);
    }
}

}   // namespace NKikimr::NOlap::NActualizer
