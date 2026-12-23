#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/columnshard/data_accessor/manager.h>
#include <ydb/core/tx/columnshard/data_locks/manager/manager.h>
#include <ydb/core/tx/columnshard/engines/changes/cleanup_portions.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>
#include <ydb/core/tx/columnshard/engines/storage/data_stats/shard_data_stats.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>
#include <ydb/core/tx/columnshard/test_helper/portion_test_helper.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NTest {

namespace {

class TNoDataAccessorsManager: public NDataAccessorControl::IDataAccessorsManager {
private:
    virtual void DoAskData(const std::shared_ptr<TDataAccessorsRequest>& /*request*/) override {
        YDB_LOG_VERIFY(false);
    }

    virtual void DoAddPortion(const std::shared_ptr<TPortionDataAccessor>& /*accessor*/) override {
        YDB_LOG_VERIFY(false);
    }

    virtual void DoRemovePortion(const TPortionInfo::TConstPtr& /*portion*/) override {
        YDB_LOG_VERIFY(false);
    }

public:
    TNoDataAccessorsManager()
        : IDataAccessorsManager(NActors::TActorId())
    {
    }
};

NKikimrTxColumnShard::TSchemaPresetVersionInfo MakeVersionInfo() {
    NKikimrTxColumnShard::TSchemaPresetVersionInfo info;
    info.SetId(1);
    auto& schema = *info.MutableSchema();
    *schema.AddColumns() =
        NArrow::NTest::TTestColumn("timestamp", NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp)).SetNullable(false).CreateColumn(1);
    schema.AddKeyColumnNames("timestamp");
    schema.SetVersion(1);
    return info;
}

auto WithEngine(auto test) {
    TTestBasicRuntime runtime;
    runtime.Initialize(TAppPrepare().Unwrap());
    return runtime.RunCall([&] {
        const auto versionInfo = MakeVersionInfo();
        TColumnEngineForLogs engine(0, std::make_shared<TSchemaObjectsCache>(), std::make_shared<TNoDataAccessorsManager>(),
            TTestStoragesManager::GetInstance(), TSnapshot(1, 1), 1, IColumnEngine::TSchemaVersionView(versionInfo),
            std::make_shared<NColumnShard::TShardDataStats>(TTestStoragesManager::GetInstance(), 0));
        return test(engine);
    });
}

}   // namespace

Y_UNIT_TEST_SUITE(TColumnEngineCleanupTables) {
    Y_UNIT_TEST(EmptyTableIsNotDroppedUntilEverythingIsLoaded) {
        const auto [droppedWhileLoading, droppedAfterLoading] = WithEngine([](TColumnEngineForLogs& engine) {
            const auto dataLocksManager = std::make_shared<NDataLocks::TManager>();
            const auto pathId = TInternalPathId::FromRawValue(1);
            engine.RegisterTableToLoad(pathId);
            const bool droppedWhileLoading = !!engine.StartCleanupTables({ pathId }, dataLocksManager);
            Y_ABORT_UNLESS(engine.FinishLoading());
            return std::make_pair(droppedWhileLoading, !!engine.StartCleanupTables({ pathId }, dataLocksManager));
        });
        UNIT_ASSERT(!droppedWhileLoading);
        UNIT_ASSERT(droppedAfterLoading);
    }
}

Y_UNIT_TEST_SUITE(TColumnEngineTruncateCleanup) {
    const auto PathId = TInternalPathId::FromRawValue(1);
    constexpr TSnapshot Truncate(10, 2);
    const TLegacySnapshotHolders NoReaders(TSnapshot(20, 1), {});

    auto StartCleanupForEmptyTable(const TSnapshot& lastCompletedTx, const ISnapshotHolders& holders = NoReaders) {
        return WithEngine([&](TColumnEngineForLogs& engine) {
            engine.RegisterTable(PathId);
            engine.MutableGranuleVerified(PathId).AddTruncate(Truncate);
            return engine.StartCleanupPortions(holders, lastCompletedTx, {}, std::make_shared<NDataLocks::TManager>());
        });
    }

    Y_UNIT_TEST(EmptyTableAtLastCompletedTx) {
        const auto changes = StartCleanupForEmptyTable(Truncate);
        UNIT_ASSERT(changes);
        UNIT_ASSERT_VALUES_EQUAL(changes->GetTruncateMarkersToDrop().size(), 1);
        UNIT_ASSERT(changes->GetTruncateMarkersToDrop().front() == std::make_pair(PathId, Truncate));
    }

    Y_UNIT_TEST(WaitsForTruncateComplete) {
        UNIT_ASSERT(!StartCleanupForEmptyTable(TSnapshot(10, 1)));
    }

    Y_UNIT_TEST(WaitsForTableLoading) {
        const auto changes = WithEngine([](TColumnEngineForLogs& engine) {
            engine.RegisterTableToLoad(PathId);
            engine.MutableGranuleVerified(PathId).AddTruncate(Truncate);
            return engine.StartCleanupPortions(NoReaders, Truncate, {}, std::make_shared<NDataLocks::TManager>());
        });
        UNIT_ASSERT(!changes);
    }

    Y_UNIT_TEST(HeldSnapshotKeepsTruncate) {
        const TLegacySnapshotHolders holders(TSnapshot(20, 1), { Truncate });
        UNIT_ASSERT(!StartCleanupForEmptyTable(Truncate, holders));
    }

    Y_UNIT_TEST(OccupiedPlanStepDoesNotBlockLaterTruncates) {
        constexpr TSnapshot later(11, 1);
        const auto changes = WithEngine([&](TColumnEngineForLogs& engine) {
            engine.RegisterTable(PathId);
            auto& granule = engine.MutableGranuleVerified(PathId);
            granule.AddTruncate(Truncate);
            granule.AddTruncate(later);
            engine.AddCleanupPortion(MakeTestCompactedPortion(PathId, 1, 1, 10, 10, TSnapshot(5, 1), TSnapshot(10, 1)));
            return engine.StartCleanupPortions(NoReaders, later, {}, std::make_shared<NDataLocks::TManager>());
        });
        UNIT_ASSERT(changes);
        UNIT_ASSERT_VALUES_EQUAL(changes->GetTruncateMarkersToDrop().size(), 1);
        UNIT_ASSERT(changes->GetTruncateMarkersToDrop().front() == std::make_pair(PathId, later));
    }

    Y_UNIT_TEST(LoadRemovesPortionThatAppearedAtTruncate) {
        const auto removedAt = WithEngine([](TColumnEngineForLogs& engine) {
            engine.RegisterTableToLoad(PathId);
            auto& granule = engine.MutableGranuleVerified(PathId);
            granule.AddTruncate(Truncate);
            TCompactedPortionInfoConstructor constructor(PathId, 1);
            constructor.SetSchemaVersion(1);
            constructor.SetAppearanceSnapshot(Truncate);
            constructor.MutableMeta() = MakeTestPortionMeta(1, 10, 10, TSnapshot(5, 1), {});
            const auto portion = constructor.Build();
            engine.AddPortionLoadedOnStart(granule, portion);
            return portion->GetRemoveSnapshotOptional();
        });
        UNIT_ASSERT(removedAt == Truncate);
    }

    Y_UNIT_TEST(FinalPortionBatchLeavesMarkerForNextPass) {
        const auto [portions, markers] = WithEngine([](TColumnEngineForLogs& engine) {
            engine.RegisterTableToLoad(PathId);
            engine.MutableGranuleVerified(PathId).AddTruncate(Truncate);
            auto portion = MakeTestCompactedPortion(PathId, 1, 1, 10, 10, TSnapshot(5, 1), std::nullopt);
            engine.AddPortionsLoadedInBatch(PathId, { portion }, TLoadedKeyRanges::BuildEverything());
            const auto changes = engine.StartCleanupPortions(NoReaders, Truncate, {}, std::make_shared<NDataLocks::TManager>());
            UNIT_ASSERT(changes);
            return std::make_pair(changes->GetPortionsToDrop().size(), changes->GetTruncateMarkersToDrop().size());
        });
        UNIT_ASSERT_VALUES_EQUAL(portions, 1);
        UNIT_ASSERT_VALUES_EQUAL(markers, 0);
    }

    Y_UNIT_TEST(TableCleanupWaitsForLastTruncate) {
        const auto [before, after] = WithEngine([](TColumnEngineForLogs& engine) {
            engine.RegisterTable(PathId);
            auto& granule = engine.MutableGranuleVerified(PathId);
            granule.AddTruncate(Truncate);
            auto locks = std::make_shared<NDataLocks::TManager>();
            const bool before = !!engine.StartCleanupTables({ PathId }, locks);
            granule.EraseTruncate(Truncate);
            return std::make_pair(before, !!engine.StartCleanupTables({ PathId }, locks));
        });
        UNIT_ASSERT(!before);
        UNIT_ASSERT(after);
    }

    Y_UNIT_TEST(MarkerLimitIsIndependentOfPortions) {
        const auto [portions, markers] = WithEngine([](TColumnEngineForLogs& engine) {
            engine.RegisterTableToLoad(PathId);
            auto& granule = engine.MutableGranuleVerified(PathId);
            for (ui64 txId = 1; txId <= 1001; ++txId) {
                granule.AddTruncate(TSnapshot(10, txId));
            }
            auto portion = MakeTestCompactedPortion(PathId, 1, 1, 10, 10, TSnapshot(5, 1), TSnapshot(8, 1));
            engine.AddPortionsLoadedInBatch(PathId, { portion }, TLoadedKeyRanges::BuildEverything());
            const auto changes = engine.StartCleanupPortions(NoReaders, TSnapshot(10, 1001), {}, std::make_shared<NDataLocks::TManager>());
            UNIT_ASSERT(changes);
            return std::make_pair(changes->GetPortionsToDrop().size(), changes->GetTruncateMarkersToDrop().size());
        });
        UNIT_ASSERT_VALUES_EQUAL(markers, 1000);
        UNIT_ASSERT_VALUES_EQUAL(portions, 1);
    }
}

}   // namespace NKikimr::NOlap::NTest
