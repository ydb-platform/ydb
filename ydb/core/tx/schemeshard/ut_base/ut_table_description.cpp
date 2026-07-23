#include <ydb/core/tx/schemeshard/schemeshard_table_description.h>

#include <ydb/core/scheme/scheme_tablecell.h>

#include <library/cpp/testing/unittest/registar.h>

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

// A fabricated table: one key column + two value columns, a single shard.
TTableInfo::TPtr MakeTable() {
    auto info = MakeIntrusive<TTableInfo>();
    info->Columns.emplace(1, TTableInfo::TColumn("key", 1, NScheme::NTypeIds::Int64, "", true));
    info->Columns[1].KeyOrder = 0;
    info->KeyColumnIds = {1};
    info->Columns.emplace(2, TTableInfo::TColumn("v0", 2, NScheme::NTypeIds::Uint64, "", false));
    info->Columns.emplace(3, TTableInfo::TColumn("v1", 3, NScheme::NTypeIds::Uint64, "", false));
    info->SetPartitioning({TTableShardInfo(TShardIdx(1, 0), TString())});
    return info;
}

Y_UNIT_TEST_SUITE(TTableDescriptionFill) {

    Y_UNIT_TEST(ProjectTierFamilies) {
        // Empty config: no-op.
        NKikimrSchemeOp::TPartitionConfig empty;
        ProjectTierFamilies(empty);
        UNIT_ASSERT_VALUES_EQUAL(empty.TiersSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(empty.ColumnFamiliesSize(), 0);

        NKikimrSchemeOp::TPartitionConfig config;
        config.AddColumnFamilies()->SetId(0); // pre-existing family
        auto* tier0 = config.AddTiers();
        tier0->MutableFamily()->SetId(7);
        tier0->MutableFamily()->SetRoom(1);
        tier0->MutableFamily()->SetName("archive");
        config.AddTiers()->MutableFamily()->SetId(8);

        ProjectTierFamilies(config);

        // Tier families appended in order, names cleared, tier list gone,
        // pre-existing families preserved.
        UNIT_ASSERT_VALUES_EQUAL(config.TiersSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(config.ColumnFamiliesSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(config.GetColumnFamilies(0).GetId(), 0);
        UNIT_ASSERT_VALUES_EQUAL(config.GetColumnFamilies(1).GetId(), 7);
        UNIT_ASSERT_VALUES_EQUAL(config.GetColumnFamilies(1).GetRoom(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetColumnFamilies(1).GetName(), "");
        UNIT_ASSERT_VALUES_EQUAL(config.GetColumnFamilies(2).GetId(), 8);
    }

    Y_UNIT_TEST(ApplyPartitionConfigStoragePatch) {
        NKikimrSchemeOp::TPartitionConfig config;
        config.AddColumnFamilies()->SetId(0);
        config.AddColumnFamilies()->SetId(1);
        config.MutableStorageRooms()->Add()->SetRoomId(10);
        config.MutableStorageRooms()->Add()->SetRoomId(11);

        NKikimrSchemeOp::TPartitionConfig patch;
        patch.AddColumnFamilies()->SetId(1);
        patch.MutableColumnFamilies(0)->SetRoom(5);
        patch.MutableStorageRooms()->Add()->SetRoomId(20);

        ApplyPartitionConfigStoragePatch(config, patch);

        // Room overridden for the patched family, cleared for the absent one.
        UNIT_ASSERT_VALUES_EQUAL(config.ColumnFamiliesSize(), 2);
        UNIT_ASSERT(!config.GetColumnFamilies(0).HasRoom());
        UNIT_ASSERT_VALUES_EQUAL(config.GetColumnFamilies(1).GetRoom(), 5);
        // Storage rooms are replaced wholesale.
        UNIT_ASSERT_VALUES_EQUAL(config.StorageRoomsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetStorageRooms(0).GetRoomId(), 20);
    }

    Y_UNIT_TEST(FillPartitionConfigFromCache) {
        auto table = MakeTable();
        auto* config = table->TableDescription.MutablePartitionConfig();
        config->AddTiers()->MutableFamily()->SetId(7);
        config->MutableTieringPolicy()->AddRules()->SetTierId(7);
        // The patch collides with the projected tier family: it must win over
        // the projection (patch is applied after it).
        auto& shardPatch = table->PerShardPartitionConfig[TShardIdx(1, 0)];
        shardPatch.AddColumnFamilies()->SetId(7);
        shardPatch.MutableColumnFamilies(0)->SetRoom(9);
        shardPatch.MutableStorageRooms()->Add()->SetRoomId(20);

        NKikimrSchemeOp::TPartitionConfig out;
        FillPartitionConfigFromCache(&out, *table, TShardIdx(1, 0));

        // CopyFrom + projection + per-shard patch, in that order.
        UNIT_ASSERT_VALUES_EQUAL(out.TiersSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(out.ColumnFamiliesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(out.GetColumnFamilies(0).GetId(), 7);
        UNIT_ASSERT_VALUES_EQUAL(out.GetColumnFamilies(0).GetRoom(), 9);
        UNIT_ASSERT_VALUES_EQUAL(out.GetTieringPolicy().GetRules(0).GetTierId(), 7);
        UNIT_ASSERT_VALUES_EQUAL(out.StorageRoomsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(out.GetStorageRooms(0).GetRoomId(), 20);

        // A shard without a patch: projection only, nothing patched.
        NKikimrSchemeOp::TPartitionConfig outNoPatch;
        FillPartitionConfigFromCache(&outNoPatch, *table, TShardIdx(1, 5));
        UNIT_ASSERT_VALUES_EQUAL(outNoPatch.TiersSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(outNoPatch.ColumnFamiliesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(outNoPatch.GetColumnFamilies(0).GetRoom(), 0);
        UNIT_ASSERT_VALUES_EQUAL(outNoPatch.StorageRoomsSize(), 0);
    }

    Y_UNIT_TEST(FillTableDescriptionForShardIdx) {
        auto table = MakeTable();
        auto* cacheConfig = table->TableDescription.MutablePartitionConfig();
        cacheConfig->AddColumnFamilies()->SetId(0);
        cacheConfig->AddTiers()->MutableFamily()->SetId(7);
        cacheConfig->MutableTieringPolicy()->AddRules()->SetTierId(7);
        table->IsBackup = true;
        table->MutableReplicationConfig().SetMode(
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);

        NKikimrSchemeOp::TTableDescription patch;
        patch.MutableLocalHnswIndex()->MutableIndexId()->SetLocalId(777);
        // The build-wait fields set by FillHnswPostingTableDescription must
        // flow through as well.
        patch.SetHnswInitialBuildId(555);
        patch.SetHnswInitialBuildDeadlineUs(999999);

        NKikimrSchemeOp::TTableDescription children;
        children.AddTableIndexes()->SetName("idx");
        children.AddCdcStreams()->SetName("stream");
        children.AddSequences()->SetName("seq");

        NKikimrSchemeOp::TTableDescription descr;
        FillTableDescriptionForShardIdx(
            {
                .TableInfo = *table,
                .ShardIdx = TShardIdx(1, 0),
                .RangeBegin = "", // null-key branch
                .RangeEnd = TString(1, '\x02'),
                .RangeBeginInclusive = true,
                .RangeEndInclusive = false,
                .DescriptionPatch = &patch,
                .ChildrenTemplate = &children,
                .Path = "/MyRoot/Table",
                .Name = "Table",
                .PathId = TPathId(1, 10),
            },
            &descr
        );

        // Cache fill and naming.
        UNIT_ASSERT_VALUES_EQUAL(descr.GetName(), "Table");
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPath(), "/MyRoot/Table");
        UNIT_ASSERT(descr.HasPathId());
        UNIT_ASSERT_VALUES_EQUAL(descr.ColumnsSize(), 3);
        // Empty range begin becomes the null-key serialization.
        TVector<TCell> nullKey(1);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPartitionRangeBegin(), TSerializedCellVec::Serialize(nullKey));
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPartitionRangeEnd(), TString(1, '\x02'));
        UNIT_ASSERT(descr.GetPartitionRangeBeginIsInclusive());
        UNIT_ASSERT(!descr.GetPartitionRangeEndIsInclusive());
        // Tier projection ran inside the pipeline.
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPartitionConfig().TiersSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPartitionConfig().ColumnFamiliesSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPartitionConfig().GetColumnFamilies(1).GetId(), 7);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPartitionConfig().GetTieringPolicy().GetRules(0).GetTierId(), 7);
        // Table flags.
        UNIT_ASSERT(descr.GetIsBackup());
        UNIT_ASSERT_VALUES_EQUAL(
            descr.GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        // HNSW identity patch: LocalHnswIndex applied, build transients cleared.
        UNIT_ASSERT(descr.HasLocalHnswIndex());
        UNIT_ASSERT_VALUES_EQUAL(descr.GetLocalHnswIndex().GetIndexId().GetLocalId(), 777);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetHnswInitialBuildId(), 555);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetHnswInitialBuildDeadlineUs(), 999999);
        // Children merged from the template: all three kinds.
        UNIT_ASSERT_VALUES_EQUAL(descr.TableIndexesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetTableIndexes(0).GetName(), "idx");
        UNIT_ASSERT_VALUES_EQUAL(descr.CdcStreamsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetCdcStreams(0).GetName(), "stream");
        UNIT_ASSERT_VALUES_EQUAL(descr.SequencesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetSequences(0).GetName(), "seq");
        // Contract: the schema version is set by the callers, not the pipeline.
        UNIT_ASSERT(!descr.HasTableSchemaVersion());
    }

    Y_UNIT_TEST(FillTableDescriptionForShardIdxIncrementalBackup) {
        // ReplicationConfig and IncrementalBackupConfig are oneof siblings in
        // TTableDescription: an incremental-backup restore table must not
        // carry a replication config.
        auto table = MakeTable();
        table->IsRestore = true;
        table->MutableIncrementalBackupConfig().SetMode(
            NKikimrSchemeOp::TTableIncrementalBackupConfig::RESTORE_MODE_INCREMENTAL_BACKUP);

        NKikimrSchemeOp::TTableDescription descr;
        FillTableDescriptionForShardIdx(
            {
                .TableInfo = *table,
                .ShardIdx = TShardIdx(1, 0),
                .RangeBegin = TString(1, '\x01'),
                .RangeEnd = TString(1, '\x02'),
                .RangeBeginInclusive = true,
                .RangeEndInclusive = false,
                .Path = "/MyRoot/Table",
                .Name = "Table",
                .PathId = TPathId(1, 10),
            },
            &descr
        );

        UNIT_ASSERT(descr.GetIsRestore());
        UNIT_ASSERT((int)descr.GetIncrementalBackupConfig().GetMode()
            == (int)NKikimrSchemeOp::TTableIncrementalBackupConfig::RESTORE_MODE_INCREMENTAL_BACKUP);
        UNIT_ASSERT(!descr.HasReplicationConfig());
    }

    Y_UNIT_TEST(FillTableDescriptionForShardIdxHnswClearsStaleCache) {
        auto table = MakeTable();
        // A stale build id left in the description cache.
        table->TableDescription.SetHnswInitialBuildId(42);

        NKikimrSchemeOp::TTableDescription emptyPatch;

        NKikimrSchemeOp::TTableDescription descr;
        FillTableDescriptionForShardIdx(
            {
                .TableInfo = *table,
                .ShardIdx = TShardIdx(1, 0),
                .RangeBegin = TString(1, '\x01'),
                .RangeEnd = TString(1, '\x02'),
                .RangeBeginInclusive = true,
                .RangeEndInclusive = false,
                .DescriptionPatch = &emptyPatch, // present but empty
                .Path = "/MyRoot/Table",
                .Name = "Table",
                .PathId = TPathId(1, 10),
            },
            &descr
        );

        // The patch being empty still clears the stale build transients.
        UNIT_ASSERT(!descr.HasLocalHnswIndex());
        UNIT_ASSERT(!descr.HasHnswInitialBuildId());
    }

    Y_UNIT_TEST(FillTableDescriptionForShardIdxCacheReuse) {
        auto table = MakeTable();

        NKikimrSchemeOp::TTableDescription descr;
        FillTableDescriptionForShardIdx(
            {
                .TableInfo = *table,
                .ShardIdx = TShardIdx(1, 0),
                .RangeBegin = TString(1, '\x01'),
                .RangeEnd = TString(1, '\x02'),
                .RangeBeginInclusive = true,
                .RangeEndInclusive = false,
                .Path = "/MyRoot/Table",
                .Name = "Table",
                .PathId = TPathId(1, 10),
            },
            &descr
        );
        UNIT_ASSERT_VALUES_EQUAL(descr.GetName(), "Table");

        // Second call with different naming: the warm cache wins, the naming
        // inputs do not overwrite it.
        FillTableDescriptionForShardIdx(
            {
                .TableInfo = *table,
                .ShardIdx = TShardIdx(1, 0),
                .RangeBegin = TString(1, '\x01'),
                .RangeEnd = TString(1, '\x02'),
                .RangeBeginInclusive = true,
                .RangeEndInclusive = false,
                .Path = "/Other/Path",
                .Name = "Other",
                .PathId = TPathId(1, 10),
            },
            &descr
        );
        UNIT_ASSERT_VALUES_EQUAL(descr.GetName(), "Table");
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPath(), "/MyRoot/Table");
    }

    Y_UNIT_TEST(FillTableDescriptionForShardIdxPatch) {
        auto table = MakeTable();
        table->TableDescription.MutablePartitionConfig()->AddColumnFamilies()->SetId(3);
        auto& patch = table->PerShardPartitionConfig[TShardIdx(1, 0)];
        patch.AddColumnFamilies()->SetId(3);
        patch.MutableColumnFamilies(0)->SetRoom(9);

        NKikimrSchemeOp::TTableDescription descr;
        FillTableDescriptionForShardIdx(
            {
                .TableInfo = *table,
                .ShardIdx = TShardIdx(1, 0),
                .RangeBegin = TString(1, '\x01'),
                .RangeEnd = TString(1, '\x02'),
                .RangeBeginInclusive = true,
                .RangeEndInclusive = false,
                .Path = "/MyRoot/Table",
                .Name = "Table",
                .PathId = TPathId(1, 10),
            },
            &descr
        );

        // The per-shard patch rewrote the family room.
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPartitionConfig().ColumnFamiliesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPartitionConfig().GetColumnFamilies(0).GetId(), 3);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPartitionConfig().GetColumnFamilies(0).GetRoom(), 9);
        // No enrichments requested: none applied.
        UNIT_ASSERT(!descr.HasLocalHnswIndex());
        UNIT_ASSERT_VALUES_EQUAL(descr.TableIndexesSize(), 0);
    }

}

}
