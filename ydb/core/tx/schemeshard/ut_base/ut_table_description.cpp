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
        config->AddColumnFamilies()->SetId(0);
        // The per-shard patch rewrites the family room and replaces the
        // storage rooms wholesale.
        auto& shardPatch = table->PerShardPartitionConfig[TShardIdx(1, 0)];
        shardPatch.AddColumnFamilies()->SetId(0);
        shardPatch.MutableColumnFamilies(0)->SetRoom(9);
        shardPatch.MutableStorageRooms()->Add()->SetRoomId(20);

        NKikimrSchemeOp::TPartitionConfig out;
        FillPartitionConfigFromCache(&out, *table, TShardIdx(1, 0));

        // CopyFrom + per-shard patch, in that order.
        UNIT_ASSERT_VALUES_EQUAL(out.ColumnFamiliesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(out.GetColumnFamilies(0).GetId(), 0);
        UNIT_ASSERT_VALUES_EQUAL(out.GetColumnFamilies(0).GetRoom(), 9);
        UNIT_ASSERT_VALUES_EQUAL(out.StorageRoomsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(out.GetStorageRooms(0).GetRoomId(), 20);

        // A shard without a patch: passthrough only, nothing patched.
        NKikimrSchemeOp::TPartitionConfig outNoPatch;
        FillPartitionConfigFromCache(&outNoPatch, *table, TShardIdx(1, 5));
        UNIT_ASSERT_VALUES_EQUAL(outNoPatch.ColumnFamiliesSize(), 1);
        UNIT_ASSERT(!outNoPatch.GetColumnFamilies(0).HasRoom());
        UNIT_ASSERT_VALUES_EQUAL(outNoPatch.StorageRoomsSize(), 0);
    }

    Y_UNIT_TEST(FillTableDescriptionForShardIdx) {
        auto table = MakeTable();
        auto* cacheConfig = table->TableDescription.MutablePartitionConfig();
        cacheConfig->AddColumnFamilies()->SetId(0);
        table->IsBackup = true;
        table->MutableReplicationConfig().SetMode(
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);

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
        UNIT_ASSERT_VALUES_EQUAL(descr.GetPartitionConfig().ColumnFamiliesSize(), 1);
        // Table flags.
        UNIT_ASSERT(descr.GetIsBackup());
        UNIT_ASSERT_VALUES_EQUAL(
            descr.GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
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
        // No children template: none applied.
        UNIT_ASSERT_VALUES_EQUAL(descr.TableIndexesSize(), 0);
    }

}

}
