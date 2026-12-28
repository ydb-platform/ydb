#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/testlib/actor_helpers.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/db_wrapper.h>
#include <ydb/core/tx/columnshard/engines/storage/data_stats/shard_data_stats.h>
#include <ydb/core/tx/columnshard/test_helper/portion_test_helper.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap {

Y_UNIT_TEST_SUITE(TShardDataStatsTests) {
    const TInternalPathId PathId = TInternalPathId::FromRawValue(1);
    const TSnapshot Committed(1, 1);
    const TSnapshot Removed(2, 1);
    const TString BlobStorage = NBlobOperations::TGlobal::DefaultStorageId;
    const TString Tier = "tier1";
    using NTest::TestPortionColumnBlobBytes;

    std::shared_ptr<TPortionInfo> MakeCompacted(const ui64 portionId, const ui32 recordsCount, const std::optional<TSnapshot>& removeSnapshot,
        const TString& tierName = {}, const ui32 blobStorageIndexBytes = 0) {
        return NTest::MakeTestCompactedPortion(
            PathId, portionId, 1, 2, recordsCount, Committed, removeSnapshot, tierName, blobStorageIndexBytes);
    }

    NKikimrTableStats::TTableStats GetTableStats(const NColumnShard::TShardDataStats& stats) {
        NKikimrTableStats::TTableStats tableStats;
        stats.FillTableEssentials(PathId, tableStats);
        return tableStats;
    }

    Y_UNIT_TEST(MetadataMemoryIncludesTheConcretePortionType) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        const auto check = [&](const std::shared_ptr<TPortionInfo>& portion, size_t objectSize) {
            const auto before = stats.GetAllShardsPortionsMetadataRamBytes();
            stats.AddPortionOnLoad(portion);
            const auto extraBytes = portion->GetMeta().GetMetadataMemorySize() - sizeof(TPortionMeta);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetAllShardsPortionsMetadataRamBytes() - before, objectSize + extraBytes);
        };
        check(NTest::MakeTestWrittenPortion(PathId, 1, 1, Committed), sizeof(TWrittenPortionInfo));
        check(MakeCompacted(2, 1, std::nullopt), sizeof(TCompactedPortionInfo));
    }

    Y_UNIT_TEST(EachPortionGoesToItsStorageAndGroup) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        stats.AddPortionOnExecute(*NTest::MakeTestWrittenPortion(PathId, 1, 1, Committed));
        stats.AddPortionOnExecute(*MakeCompacted(2, 2, std::nullopt));
        stats.AddPortionOnExecute(*NTest::MakeTestWrittenPortion(PathId, 3, 4, Committed, Tier));
        stats.AddPortionOnExecute(*MakeCompacted(4, 8, std::nullopt, Tier));
        stats.AddPortionOnExecute(*MakeCompacted(5, 16, Removed));
        stats.AddPortionOnExecute(*MakeCompacted(6, 32, Removed, Tier));

        const auto& granule = stats.GetGranuleStats(PathId);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetWritten(BlobStorage).GetRecordsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetCompacted(BlobStorage).GetRecordsCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetRemoved(BlobStorage).GetRecordsCount(), 16);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetWritten(Tier).GetRecordsCount(), 4);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetCompacted(Tier).GetRecordsCount(), 8);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetRemoved(Tier).GetRecordsCount(), 32);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetAll().GetRecordsCount(), 1 + 2 + 4 + 8 + 16 + 32);
    }

    Y_UNIT_TEST(EmptyAfterRemovingEveryPortion) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        const auto written = NTest::MakeTestWrittenPortion(PathId, 1, 1, Committed);
        const auto removed = MakeCompacted(2, 2, Removed, Tier, 50);
        stats.AddPortionOnExecute(*written);
        stats.AddPortionOnExecute(*removed);
        stats.RemovePortionOnExecute(*written);
        UNIT_ASSERT(!stats.GetGranuleStats(PathId).IsEmpty());
        stats.RemovePortionOnExecute(*removed);
        UNIT_ASSERT(stats.GetGranuleStats(PathId).IsEmpty());
    }

    Y_UNIT_TEST(PortionBelowThresholdIsSmallBlob) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        stats.AddPortionOnExecute(*MakeCompacted(1, 1, std::nullopt, {}, 50));
        UNIT_ASSERT_VALUES_EQUAL(stats.GetGranuleStats(PathId).GetSmallBlobs().VolumeBytes, TestPortionColumnBlobBytes + 50);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetGranuleStats(PathId).GetSmallBlobs().Count, 1);
    }

    Y_UNIT_TEST(PortionAboveThresholdIsNotSmallBlob) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        stats.AddPortionOnExecute(*MakeCompacted(1, 1, std::nullopt, {}, 1 << 20));
        UNIT_ASSERT_VALUES_EQUAL(stats.GetGranuleStats(PathId).GetSmallBlobs().Count, 0);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetStorageStats(BlobStorage).GetSmallBlobs().Count, 0);
    }

    Y_UNIT_TEST(EvictedPortionIndexesAreBlobStorageSmallBlobs) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        stats.AddPortionOnExecute(*MakeCompacted(1, 1, std::nullopt, Tier, 50));
        UNIT_ASSERT_VALUES_EQUAL(stats.GetGranuleStats(PathId).GetSmallBlobs(BlobStorage).VolumeBytes, 50);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetGranuleStats(PathId).GetSmallBlobs(Tier).VolumeBytes, 0);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetStorageStats(Tier).GetSmallBlobs().Count, 0);
    }

    Y_UNIT_TEST(ShardTotalsSumGranulesByStorage) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        const auto secondPathId = TInternalPathId::FromRawValue(2);
        stats.AddPortionOnExecute(*NTest::MakeTestWrittenPortion(PathId, 1, 1, Committed));
        stats.AddPortionOnExecute(*NTest::MakeTestWrittenPortion(secondPathId, 2, 2, Committed));
        stats.AddPortionOnExecute(*MakeCompacted(3, 4, std::nullopt, Tier, 50));
        stats.AddPortionOnExecute(*NTest::MakeTestCompactedPortion(secondPathId, 4, 1, 2, 8, Committed, Removed, Tier, 25));

        const auto& blobStorage = stats.GetStorageStats(BlobStorage);
        UNIT_ASSERT_VALUES_EQUAL(blobStorage.GetWritten().GetRecordsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(blobStorage.GetSmallBlobs().Count, 4);
        UNIT_ASSERT_VALUES_EQUAL(blobStorage.GetSmallBlobs().VolumeBytes, 2 * TestPortionColumnBlobBytes + 50 + 25);
        const auto& tier = stats.GetStorageStats(Tier);
        UNIT_ASSERT_VALUES_EQUAL(tier.GetCompacted().GetRecordsCount(), 4);
        UNIT_ASSERT_VALUES_EQUAL(tier.GetRemoved().GetRecordsCount(), 8);
        UNIT_ASSERT_VALUES_EQUAL(tier.GetSmallBlobs().Count, 0);
    }

    Y_UNIT_TEST(TruncateMovesOnlyActivePortionsToRemoved) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        stats.AddPortionOnExecute(*NTest::MakeTestWrittenPortion(PathId, 1, 1, Committed));
        stats.AddPortionOnExecute(*MakeCompacted(2, 2, std::nullopt, Tier, 50));
        stats.AddPortionOnExecute(*NTest::MakeTestUncommittedPortion(PathId, 3, 4));
        stats.AddPortionOnExecute(*MakeCompacted(4, 8, Removed));

        stats.TruncateTableOnExecute(PathId);

        const auto& granule = stats.GetGranuleStats(PathId);
        UNIT_ASSERT(granule.GetWritten().IsEmpty());
        UNIT_ASSERT(granule.GetCompacted().IsEmpty());
        UNIT_ASSERT_VALUES_EQUAL(granule.GetUncommitted().GetRecordsCount(), 4);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetRemoved(BlobStorage).GetRecordsCount(), 1 + 8);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetRemoved(Tier).GetRecordsCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetRemoved(Tier).GetIndexBlobBytes(), 50);
    }

    Y_UNIT_TEST(TruncateChangesShardTotalsOnlyForOneTable) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        const auto other = TInternalPathId::FromRawValue(2);
        stats.AddPortionOnExecute(*NTest::MakeTestWrittenPortion(PathId, 1, 1, Committed));
        stats.AddPortionOnExecute(*NTest::MakeTestWrittenPortion(other, 2, 2, Committed));
        stats.AddPortionOnExecute(*MakeCompacted(3, 4, std::nullopt, Tier, 50));

        stats.TruncateTableOnExecute(PathId);

        const auto& blobs = stats.GetStorageStats(BlobStorage);
        UNIT_ASSERT_VALUES_EQUAL(blobs.GetWritten().GetRecordsCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(blobs.GetRemoved().GetRecordsCount(), 1);
        const auto& tier = stats.GetStorageStats(Tier);
        UNIT_ASSERT(tier.GetCompacted().IsEmpty());
        UNIT_ASSERT_VALUES_EQUAL(tier.GetRemoved().GetRecordsCount(), 4);
        UNIT_ASSERT_VALUES_EQUAL(tier.GetRemoved().GetIndexBlobBytes(), 50);
    }

    Y_UNIT_TEST(TruncatePersistsZeroRowsBeforePortionsLoad) {
        NTable::NTest::TDbExec tx;
        auto& database = *tx.operator->();
        TDbWrapper db(database, nullptr);
        using TSchema = NColumnShard::Schema;
        tx.Begin();
        TSchema::SchemaTables<TSchema::EssentialStats>::Materialize(database);
        tx.Commit();

        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        stats.AddPortionOnExecute(*MakeCompacted(1, 10, std::nullopt, {}, 50));
        auto expected = GetTableStats(stats);
        expected.SetRowCount(0);
        tx.Begin();
        stats.PersistEssentials(db);
        tx.Commit();

        NColumnShard::TShardDataStats loading(TTestStoragesManager::GetInstance(), 1);
        tx.Begin();
        UNIT_ASSERT(loading.LoadEssentials(db));
        loading.TruncateTableOnExecute(PathId);
        loading.PersistEssentials(db);
        tx.Commit();

        tx.Begin();
        UNIT_ASSERT(loading.LoadEssentials(db));
        tx.Commit();
        UNIT_ASSERT_VALUES_EQUAL(GetTableStats(loading).ShortDebugString(), expected.ShortDebugString());
    }

    Y_UNIT_TEST(ReAddedPortionCountsOnce) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        const auto portion = MakeCompacted(1, 1, std::nullopt, Tier, 50);
        stats.AddPortionOnExecute(*portion);
        stats.RemovePortionOnExecute(*portion);
        UNIT_ASSERT(stats.GetGranuleStats(PathId).IsEmpty());
        UNIT_ASSERT_VALUES_EQUAL(stats.GetStorageStats(Tier).GetAll().GetCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetStorageStats(BlobStorage).GetSmallBlobs().Count, 0);

        stats.AddPortionOnExecute(*portion);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetStorageStats(Tier).GetAll().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetStorageStats(BlobStorage).GetSmallBlobs().Count, 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetGranuleStats(PathId).GetSmallBlobs().Count, 1);
    }

    Y_UNIT_TEST(UncommittedPortionIsCountedAsStored) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        stats.AddPortionOnExecute(*NTest::MakeTestUncommittedPortion(PathId, 1, 1));
        const auto& granule = stats.GetGranuleStats(PathId);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetUncommitted().GetRecordsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetAll().GetRecordsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetSmallBlobs().Count, 1);
    }

    Y_UNIT_TEST(TableStatsReportActiveRowsAndAllStoredBytes) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        stats.AddPortionOnExecute(*NTest::MakeTestWrittenPortion(PathId, 1, 1, Committed));
        stats.AddPortionOnExecute(*MakeCompacted(2, 2, std::nullopt));
        stats.AddPortionOnExecute(*NTest::MakeTestUncommittedPortion(PathId, 3, 4));
        stats.AddPortionOnExecute(*MakeCompacted(4, 8, Removed));

        NKikimrTableStats::TTableStats table, total;
        stats.FillTableEssentials(PathId, table);
        TActorSystemStub actorSystem;
        stats.FillTotalEssentials(total);
        for (const auto* report : { &table, &total }) {
            UNIT_ASSERT_VALUES_EQUAL(report->GetRowCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(report->GetDataSize(), 4 * TestPortionColumnBlobBytes);
            UNIT_ASSERT_VALUES_EQUAL(report->GetSmallBlobsCount(), 4);
        }
    }

    Y_UNIT_TEST(UncommittedPortionMovesToWrittenOnCommit) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        const auto portion = NTest::MakeTestUncommittedPortion(PathId, 1, 1);
        stats.AddPortionOnExecute(*portion);
        portion->Commit(Committed);
        stats.CommitInsertedPortionOnExecute(*portion);
        const auto& granule = stats.GetGranuleStats(PathId);
        UNIT_ASSERT(granule.GetUncommitted().IsEmpty());
        UNIT_ASSERT_VALUES_EQUAL(granule.GetWritten().GetRecordsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetSmallBlobs().Count, 1);
    }

    Y_UNIT_TEST(UncommittedPortionMovesToRemovedOnAbort) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        const auto portion = NTest::MakeTestUncommittedPortion(PathId, 1, 1);
        stats.AddPortionOnExecute(*portion);
        portion->Abort(Removed);
        stats.CommitInsertedPortionOnExecute(*portion);
        const auto& granule = stats.GetGranuleStats(PathId);
        UNIT_ASSERT(granule.GetUncommitted().IsEmpty());
        UNIT_ASSERT_VALUES_EQUAL(granule.GetRemoved().GetRecordsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetSmallBlobs().Count, 1);
    }

    // the recalculation replaces the essentials with the group stats, so both must count a portion the same in every group
    Y_UNIT_TEST(EssentialsEqualGroupStats) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        stats.AddPortionOnExecute(*NTest::MakeTestUncommittedPortion(PathId, 1, 1));
        stats.AddPortionOnExecute(*NTest::MakeTestWrittenPortion(PathId, 2, 2, Committed));
        stats.AddPortionOnExecute(*MakeCompacted(3, 4, std::nullopt, {}, 1 << 20));
        stats.AddPortionOnExecute(*MakeCompacted(4, 8, std::nullopt, Tier, 50));
        stats.AddPortionOnExecute(*MakeCompacted(5, 16, Removed));
        const auto& groups = stats.GetGranuleStats(PathId);
        const auto essentials = GetTableStats(stats);
        UNIT_ASSERT_VALUES_EQUAL(essentials.GetRowCount(), 2 + 4);
        UNIT_ASSERT_VALUES_EQUAL(
            essentials.GetRowCount(), groups.GetWritten(BlobStorage).GetRecordsCount() + groups.GetCompacted(BlobStorage).GetRecordsCount());
        UNIT_ASSERT_VALUES_EQUAL(essentials.GetDataSize(), groups.GetAll(BlobStorage).GetBlobBytes());
        UNIT_ASSERT_VALUES_EQUAL(essentials.GetSmallBlobsCount(), groups.GetSmallBlobs(BlobStorage).Count);
        UNIT_ASSERT_VALUES_EQUAL(essentials.GetSmallBlobsVolumeBytes(), groups.GetSmallBlobs(BlobStorage).VolumeBytes);
    }

    Y_UNIT_TEST(OnlyCommitAddsRowsToEssentials) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        const auto committed = NTest::MakeTestUncommittedPortion(PathId, 1, 1);
        const auto aborted = NTest::MakeTestUncommittedPortion(PathId, 2, 2);
        stats.AddPortionOnExecute(*committed);
        stats.AddPortionOnExecute(*aborted);
        auto expected = GetTableStats(stats);
        UNIT_ASSERT_VALUES_EQUAL(expected.GetRowCount(), 0);
        committed->Commit(Committed);
        stats.CommitInsertedPortionOnExecute(*committed);
        aborted->Abort(Removed);
        stats.CommitInsertedPortionOnExecute(*aborted);
        expected.SetRowCount(1);
        UNIT_ASSERT_VALUES_EQUAL(GetTableStats(stats).ShortDebugString(), expected.ShortDebugString());
    }

    // the portions read at the start are in the rows already
    Y_UNIT_TEST(LoadedPortionIsNotAddedToEssentials) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        stats.AddPortionOnLoad(NTest::MakeTestWrittenPortion(PathId, 1, 1, Committed));
        UNIT_ASSERT_VALUES_EQUAL(stats.GetGranuleStats(PathId).GetWritten().GetRecordsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetTableStats(stats).GetRowCount(), 0);
    }

    Y_UNIT_TEST(EssentialsEmptyAfterRemovingEveryPortion) {
        NColumnShard::TShardDataStats stats(TTestStoragesManager::GetInstance(), 1);
        const auto written = NTest::MakeTestWrittenPortion(PathId, 1, 1, Committed);
        const auto evicted = MakeCompacted(2, 2, std::nullopt, Tier, 50);
        stats.AddPortionOnExecute(*written);
        stats.AddPortionOnExecute(*evicted);
        stats.RemovePortionOnExecute(*written);
        UNIT_ASSERT_VALUES_EQUAL(GetTableStats(stats).GetSmallBlobsCount(), 1);
        stats.RemovePortionOnExecute(*evicted);
        UNIT_ASSERT_VALUES_EQUAL(GetTableStats(stats).GetSmallBlobsCount(), 0);
    }
}

}   // namespace NKikimr::NOlap
