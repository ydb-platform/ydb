#include "schemeshard_table_description.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/scheme_tablecell.h>

namespace NKikimr::NSchemeShard {

void ProjectTierFamilies(NKikimrSchemeOp::TPartitionConfig& config) {
    for (const auto& tier : config.GetTiers()) {
        auto* family = config.AddColumnFamilies();
        family->CopyFrom(tier.GetFamily());
        // Tier names belong to SchemeShard's tier namespace, not to the
        // namespace of column families exposed in the DataShard schema.
        family->ClearName();
    }
    config.ClearTiers();
}

void ApplyPartitionConfigStoragePatch(
    NKikimrSchemeOp::TPartitionConfig& config,
    const NKikimrSchemeOp::TPartitionConfig& patch
) {
    THashMap<ui32, ui32> familyRooms;
    for (const auto& family : patch.GetColumnFamilies()) {
        familyRooms[family.GetId()] = family.GetRoom();
    }

    for (size_t i = 0; i < config.ColumnFamiliesSize(); ++i) {
        auto& family = *config.MutableColumnFamilies(i);
        auto it = familyRooms.find(family.GetId());
        if (it != familyRooms.end()) {
            family.SetRoom(it->second);
        } else {
            family.ClearRoom();
        }
    }

    // Storage rooms are replaced wholesale
    config.ClearStorageRooms();
    if (patch.StorageRoomsSize()) {
        config.MutableStorageRooms()->CopyFrom(patch.GetStorageRooms());
    }
}

void FillPartitionConfigFromCache(
    NKikimrSchemeOp::TPartitionConfig* config,
    const TTableInfo& tableInfo,
    TShardIdx shardIdx
) {
    config->CopyFrom(tableInfo.TableDescription.GetPartitionConfig());
    ProjectTierFamilies(*config);
    if (const auto* patch = tableInfo.PerShardPartitionConfig.FindPtr(shardIdx)) {
        ApplyPartitionConfigStoragePatch(*config, *patch);
    }
}

TString SerializeNullKey(size_t keyColumnCount) {
    TVector<TCell> nullKey(keyColumnCount);
    return TSerializedCellVec::Serialize(nullKey);
}

void FillTableDescriptionForShardIdx(
    TFillDescriptionParams params,
    NKikimrSchemeOp::TTableDescription* tableDescr
) {
    auto& tableInfo = params.TableInfo;

    TVector<ui32> keyColumnIds = tableInfo.FillDescriptionCache(params.Name, params.PathId);
    if (!tableInfo.TableDescription.HasPath()) {
        tableInfo.TableDescription.SetPath(params.Path);
    }
    tableDescr->CopyFrom(tableInfo.TableDescription);
    if (tableDescr->HasPartitionConfig()) {
        ProjectTierFamilies(*tableDescr->MutablePartitionConfig());
    }

    if (params.DescriptionPatch) {
        // Destination-specific enrichment (HNSW posting-table identity): a
        // copied posting table must not retain the source graph. The patch is
        // the post-FillHnswPostingTableDescription state: take all three
        // fields from it (LocalHnswIndex plus, during an active index build
        // wait, the build id and deadline).
        tableDescr->ClearLocalHnswIndex();
        tableDescr->ClearHnswInitialBuildId();
        tableDescr->ClearHnswInitialBuildDeadlineUs();
        if (params.DescriptionPatch->HasLocalHnswIndex()) {
            tableDescr->MutableLocalHnswIndex()->CopyFrom(params.DescriptionPatch->GetLocalHnswIndex());
        }
        if (params.DescriptionPatch->HasHnswInitialBuildId()) {
            tableDescr->SetHnswInitialBuildId(params.DescriptionPatch->GetHnswInitialBuildId());
        }
        if (params.DescriptionPatch->HasHnswInitialBuildDeadlineUs()) {
            tableDescr->SetHnswInitialBuildDeadlineUs(params.DescriptionPatch->GetHnswInitialBuildDeadlineUs());
        }
    }

    if (params.RangeBegin.empty()) {
        // First partition starts with <NULL, NULL, ..., NULL> key
        params.RangeBegin = SerializeNullKey(keyColumnIds.size());
    }

    tableDescr->SetPartitionRangeBegin(std::move(params.RangeBegin));
    tableDescr->SetPartitionRangeEnd(std::move(params.RangeEnd));
    tableDescr->SetPartitionRangeBeginIsInclusive(params.RangeBeginInclusive);
    tableDescr->SetPartitionRangeEndIsInclusive(params.RangeEndInclusive);

    // Patch partition config for new-style shards
    if (const auto* patch = tableInfo.PerShardPartitionConfig.FindPtr(params.ShardIdx)) {
        ApplyPartitionConfigStoragePatch(
            *tableDescr->MutablePartitionConfig(),
            *patch
        );
    }

    if (tableInfo.IsBackup) {
        tableDescr->SetIsBackup(true);
    }

    if (tableInfo.IsRestore) {
        tableDescr->SetIsRestore(true);
    }

    if (tableInfo.HasReplicationConfig()) {
        tableDescr->MutableReplicationConfig()->CopyFrom(tableInfo.ReplicationConfig());
    }

    if (tableInfo.HasIncrementalBackupConfig()) {
        tableDescr->MutableIncrementalBackupConfig()->CopyFrom(tableInfo.IncrementalBackupConfig());
    }

    if (params.ChildrenTemplate) {
        if (params.ChildrenTemplate->TableIndexesSize()) {
            tableDescr->MutableTableIndexes()->CopyFrom(params.ChildrenTemplate->GetTableIndexes());
        }
        if (params.ChildrenTemplate->CdcStreamsSize()) {
            tableDescr->MutableCdcStreams()->CopyFrom(params.ChildrenTemplate->GetCdcStreams());
        }
        if (params.ChildrenTemplate->SequencesSize()) {
            tableDescr->MutableSequences()->CopyFrom(params.ChildrenTemplate->GetSequences());
        }
    }
}

}
