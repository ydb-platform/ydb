#include "datashard_user_table.h"

#include <ydb/core/protos/generated_column.pb.h>

#include <ydb/core/base/path.h>

#include <util/generic/algorithm.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tablet_flat/flat_tier_policy.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tablet_flat/tablet_flat_executor.h>

namespace NKikimr {

using NTabletFlatExecutor::TTransactionContext;

namespace NDataShard {

namespace {

void MergeLocalHnswIndex(NKikimrSchemeOp::TTableDescription& schema,
        const NKikimrSchemeOp::TTableDescription& delta) {
    if (delta.HasLocalHnswIndex()) {
        schema.MutableLocalHnswIndex()->CopyFrom(delta.GetLocalHnswIndex());
    }
    if (delta.HasHnswInitialBuildId()) {
        if (delta.GetHnswInitialBuildId()) {
            schema.SetHnswInitialBuildId(delta.GetHnswInitialBuildId());
            schema.SetHnswInitialBuildDeadlineUs(delta.GetHnswInitialBuildDeadlineUs());
        } else {
            schema.ClearHnswInitialBuildId();
            schema.ClearHnswInitialBuildDeadlineUs();
        }
    }
}

void ParseLocalHnswSettings(TUserTable& table, const NKikimrSchemeOp::TTableDescription& descr) {
    table.HnswIndexes.clear();
    table.HnswInitialBuildId = descr.GetHnswInitialBuildId();
    table.HnswInitialBuildDeadline = TInstant::MicroSeconds(descr.GetHnswInitialBuildDeadlineUs());
    if (!descr.HasLocalHnswIndex()) {
        return;
    }
    const auto& index = descr.GetLocalHnswIndex();
    if (!index.HasIndexId() || !index.HasHnswIndexDescription()) {
        return;
    }
    const auto& description = index.GetHnswIndexDescription();
    if (description.HasSettings() && description.GetSettings().has_settings()
            && description.HasEmbeddingColumnId()) {
        table.HnswIndexes.emplace(TPathId::FromProto(index.GetIndexId()),
            TUserTable::THnswIndexInfo{description.GetSettings().settings(),
                description.GetEmbeddingColumnId(), index.GetSchemaVersion()});
    }
}

} // namespace

TUserTable::TUserTable(ui32 localTid, NKikimrSchemeOp::TTableDescription descr, ui32 shadowTid)
    : LocalTid(localTid)
    , ShadowTid(shadowTid)
{
    Name = ExtractBase(descr.GetPath());
    Path = descr.GetPath();
    ParseProto(descr);
    if (descr.GetPartitionConfig().ColumnFamiliesSize()) {
        for (auto& family : *descr.MutablePartitionConfig()->MutableColumnFamilies()) {
            Families.at(family.GetId()).SerializeIndexPlacement(family);
        }
    }
    SetSchema(descr);
}

TUserTable::TUserTable(const TUserTable& table, const NKikimrSchemeOp::TTableDescription& descr)
    : TUserTable(table)
{
    Y_ENSURE(Name == descr.GetName(), "Name: " << Name << " descr.Name: " << descr.GetName());
    ParseProto(descr);
    AlterSchema(&descr);
}

void TUserTable::SetPath(const TString &path)
{
    Name = ExtractBase(path);
    Path = path;
    AlterSchema();
}

void TUserTable::SetTableSchemaVersion(ui64 schemaVersion)
{
    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);
    schema.SetTableSchemaVersion(schemaVersion);
    SetSchema(schema);

    TableSchemaVersion = schemaVersion;
}

bool TUserTable::ResetTableSchemaVersion()
{
    if (TableSchemaVersion) {
        NKikimrSchemeOp::TTableDescription schema;
        GetSchema(schema);

        schema.ClearTableSchemaVersion();
        TableSchemaVersion = 0;

        SetSchema(schema);
        return true;
    }

    return false;
}

bool TUserTable::CanInitiateGeneratedColumnBuild(ui32 columnId, ui64 buildIndexId) const {
    const auto* column = Columns.FindPtr(columnId);
    if (!column || !column->IsStoredGenerated || !column->IsBuildInProgress
        || (column->BuildIndexId && column->BuildIndexId != buildIndexId))
    {
        return false;
    }

    if (AnyOf(Columns, [&](const auto& entry) {
        return entry.first != columnId && entry.second.MatchesActiveBuild(buildIndexId);
    })) {
        return false;
    }

    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);
    return !AnyOf(schema.GetDroppedGeneratedColumnBuilds(), [&](const auto& entry) {
        return entry.second == buildIndexId;
    });
}

void TUserTable::InitiateGeneratedColumnBuild(ui32 columnId, ui64 buildIndexId) {
    Y_ENSURE(buildIndexId);
    auto& column = Columns.at(columnId);
    Y_ENSURE(column.IsBuildInProgress);
    Y_ENSURE(!column.BuildIndexId || column.BuildIndexId == buildIndexId);
    column.BuildIndexId = buildIndexId;

    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);
    for (auto& columnDescription : *schema.MutableColumns()) {
        if (columnDescription.GetId() == columnId) {
            columnDescription.SetBuildIndexId(buildIndexId);
        }
    }
    SetSchema(schema);
}

bool TUserTable::HasDroppedGeneratedColumnBuild(ui32 columnId, ui64 buildIndexId) const {
    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);
    const auto& dropped = schema.GetDroppedGeneratedColumnBuilds();
    const auto it = dropped.find(columnId);
    return it != dropped.end() && it->second == buildIndexId;
}

void TUserTable::FinishGeneratedColumnCancellation(ui32 columnId, ui64 buildIndexId) {
    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);
    auto& dropped = *schema.MutableDroppedGeneratedColumnBuilds();
    const auto it = dropped.find(columnId);
    Y_ENSURE(it != dropped.end() && it->second == buildIndexId);
    dropped.erase(it);
    SetSchema(schema);
}

bool TUserTable::FinishColumnBuilding() {
    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);

    bool changed = false;
    for (auto& column : *schema.MutableColumns()) {
        if (column.GetIsBuildInProgress()) {
            auto& userColumn = Columns.at(column.GetId());
            if (userColumn.IsStoredGenerated) {
                continue;
            }
            userColumn.IsBuildInProgress = false;
            userColumn.BuildIndexId = 0;
            column.SetIsBuildInProgress(false);
            column.ClearBuildIndexId();
            changed = true;
        }
    }

    if (changed) {
        SetSchema(schema);
    }
    return changed;
}

bool TUserTable::PublishGeneratedColumn(ui32 columnId, ui64 buildIndexId) {
    auto* column = Columns.FindPtr(columnId);
    if (!column || !column->IsStoredGenerated || !column->MatchesActiveBuild(buildIndexId)) {
        return false;
    }
    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);
    for (auto& description : *schema.MutableColumns()) {
        if (description.GetId() != columnId) {
            continue;
        }
        column->IsBuildInProgress = false;
        column->BuildIndexId = 0;
        description.SetIsBuildInProgress(false);
        description.ClearBuildIndexId();
        SetSchema(schema);
        return true;
    }
    return false;
}

void TUserTable::UpdateLocalHnswIndex(const NKikimrSchemeOp::TTableDescription& description) {
    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);
    MergeLocalHnswIndex(schema, description);
    ParseLocalHnswSettings(*this, schema);
    SetSchema(schema);
}

void TUserTable::AddIndex(const NKikimrSchemeOp::TIndexDescription& indexDesc) {
    Y_ENSURE(indexDesc.HasPathOwnerId() && indexDesc.HasLocalPathId());
    const auto addIndexPathId = TPathId(indexDesc.GetPathOwnerId(), indexDesc.GetLocalPathId());

    auto it = Indexes.lower_bound(addIndexPathId);
    if (it != Indexes.end() && it->first == addIndexPathId) {
        return;
    }

    Indexes.emplace_hint(it, addIndexPathId, TTableIndex(indexDesc, Columns));
    AsyncIndexCount += ui32(indexDesc.GetType() == TTableIndex::EType::EIndexTypeGlobalAsync);

    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);

    schema.MutableTableIndexes()->Add()->CopyFrom(indexDesc);
    SetSchema(schema);
}

void TUserTable::SwitchIndexState(const TPathId& indexPathId, TTableIndex::EState state) {
    auto it = Indexes.find(indexPathId);
    if (it == Indexes.end()) {
        return;
    }

    it->second.State = state;

    // CDC schema events read index state from the serialized table description.
    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);

    auto& indexes = *schema.MutableTableIndexes();
    for (auto it = indexes.begin(); it != indexes.end(); ++it) {
        if (indexPathId == TPathId(it->GetPathOwnerId(), it->GetLocalPathId())) {
            it->SetState(state);
            SetSchema(schema);
            return;
        }
    }

    Y_ENSURE(false, "unreachable");
}

void TUserTable::DropIndex(const TPathId& indexPathId) {
    auto it = Indexes.find(indexPathId);
    if (it == Indexes.end()) {
        return;
    }

    AsyncIndexCount -= ui32(it->second.Type == TTableIndex::EType::EIndexTypeGlobalAsync);
    Indexes.erase(it);

    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);

    auto& indexes = *schema.MutableTableIndexes();
    for (auto it = indexes.begin(); it != indexes.end(); ++it) {
        if (indexPathId == TPathId(it->GetPathOwnerId(), it->GetLocalPathId())) {
            indexes.erase(it);
            SetSchema(schema);
            return;
        }
    }

    Y_ENSURE(false, "unreachable");
}

bool TUserTable::HasAsyncIndexes() const {
    return AsyncIndexCount > 0;
}

static bool IsJsonCdcStream(TUserTable::TCdcStream::EFormat format) {
    switch (format) {
    case TUserTable::TCdcStream::EFormat::ECdcStreamFormatJson:
    case TUserTable::TCdcStream::EFormat::ECdcStreamFormatDynamoDBStreamsJson:
    case TUserTable::TCdcStream::EFormat::ECdcStreamFormatDebeziumJson:
        return true;
    default:
        return false;
    }
}

void TUserTable::AddCdcStream(const NKikimrSchemeOp::TCdcStreamDescription& streamDesc) {
    Y_ENSURE(streamDesc.HasPathId());
    const auto streamPathId = TPathId::FromProto(streamDesc.GetPathId());

    if (CdcStreams.contains(streamPathId)) {
        return;
    }

    CdcStreams.emplace(streamPathId, TCdcStream(streamDesc));
    JsonCdcStreamCount += ui32(IsJsonCdcStream(streamDesc.GetFormat()));
    if (streamDesc.GetSchemaChanges()) {
        SchemaChangesCdcStreams.insert(streamPathId);
    }

    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);

    schema.MutableCdcStreams()->Add()->CopyFrom(streamDesc);
    SetSchema(schema);
}

void TUserTable::SwitchCdcStreamState(const TPathId& streamPathId, TCdcStream::EState state) {
    auto it = CdcStreams.find(streamPathId);
    if (it == CdcStreams.end()) {
        return;
    }

    it->second.State = state;

    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);

    for (auto it = schema.MutableCdcStreams()->begin(); it != schema.MutableCdcStreams()->end(); ++it) {
        if (streamPathId != TPathId::FromProto(it->GetPathId())) {
            continue;
        }

        it->SetState(state);
        SetSchema(schema);

        return;
    }

    Y_ENSURE(false, "unreachable");
}

void TUserTable::DropCdcStream(const TPathId& streamPathId) {
    auto it = CdcStreams.find(streamPathId);
    if (it == CdcStreams.end()) {
        return;
    }

    JsonCdcStreamCount -= ui32(IsJsonCdcStream(it->second.Format));
    SchemaChangesCdcStreams.erase(streamPathId);
    CdcStreams.erase(it);

    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);

    for (auto it = schema.GetCdcStreams().begin(); it != schema.GetCdcStreams().end(); ++it) {
        if (streamPathId != TPathId::FromProto(it->GetPathId())) {
            continue;
        }

        schema.MutableCdcStreams()->erase(it);
        SetSchema(schema);

        return;
    }

    Y_ENSURE(false, "unreachable");
}

bool TUserTable::HasCdcStreams() const {
    return !CdcStreams.empty();
}

bool TUserTable::NeedSchemaSnapshots() const {
    return JsonCdcStreamCount > 0;
}

const TSet<TPathId>& TUserTable::GetSchemaChangesCdcStreams() const {
    return SchemaChangesCdcStreams;
}

bool TUserTable::IsReplicated() const {
    switch (ReplicationConfig.Mode) {
        case NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE:
            return false;
        default:
            return true;
    }
}

bool TUserTable::IsIncrementalRestore() const {
    return IncrementalBackupConfig.Mode == NKikimrSchemeOp::TTableIncrementalBackupConfig::RESTORE_MODE_INCREMENTAL_BACKUP;
}

void TUserTable::ParseProto(const NKikimrSchemeOp::TTableDescription& descr)
{
    const auto& config = descr.GetPartitionConfig();
    const bool hasFullRoomMap = config.StorageRoomsSize() != 0;
    if (hasFullRoomMap) {
        Rooms.clear();
    }

    for (const auto& roomDescr : config.GetStorageRooms()) {
        TStorageRoom::TPtr room = new TStorageRoom(roomDescr);
        Rooms[room->GetId()] = room;
    }

    for (const auto& family : config.GetColumnFamilies()) {
        auto [it, inserted] = Families.try_emplace(family.GetId(), family);
        if (!inserted) {
            it->second.Update(family, hasFullRoomMap);
        }
    }

    for (auto& kv : Families) {
        auto roomIt = Rooms.find(kv.second.GetRoomId());
        if (roomIt != Rooms.end()) {
            kv.second.Update(roomIt->second);
        }
    }

    for (const auto& col : descr.GetColumns()) {
        TUserColumn& column = Columns[col.GetId()];
        if (column.Name.empty()) {
            auto typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(col.GetTypeId(),
                col.HasTypeInfo() ? &col.GetTypeInfo() : nullptr);
            column = TUserColumn(typeInfoMod.TypeInfo, typeInfoMod.TypeMod, col.GetName());
        }
        column.Family = col.GetFamily();
        column.NotNull = col.GetNotNull();
        column.SetNotNullInProgress = col.GetSetNotNullInProgress();
        if (col.HasIsBuildInProgress()) {
            column.IsBuildInProgress = col.GetIsBuildInProgress();
        }
        if (!column.IsBuildInProgress) {
            column.BuildIndexId = 0;
        } else if (col.HasBuildIndexId()) {
            column.BuildIndexId = col.GetBuildIndexId();
        }
        switch (col.GetDefaultValueCase()) {
            case NKikimrSchemeOp::TColumnDescription::kDefaultFromExpression:
                column.IsStoredGenerated = col.GetDefaultFromExpression().GetStored()
                    && !col.GetDefaultFromExpression().GetWritable();
                break;
            case NKikimrSchemeOp::TColumnDescription::kDefaultFromSequence:
                column.IsStoredGenerated = false;
                column.DefaultFromSequence = col.GetDefaultFromSequence();
                break;
            case NKikimrSchemeOp::TColumnDescription::kEmptyDefault:
                column.IsStoredGenerated = false;
                column.DefaultFromSequence.clear();
                break;
            default:
                // The default is not part of this (delta) description: keep what we have.
                break;
        }
    }

    for (const auto& col : descr.GetDropColumns()) {
        ui32 colId = col.GetId();
        auto it = Columns.find(colId);
        Y_ENSURE(it != Columns.end());
        Y_ENSURE(!it->second.IsKey);
        Columns.erase(it);
    }

    if (descr.KeyColumnIdsSize()) {
        Y_ENSURE(descr.KeyColumnIdsSize() >= KeyColumnIds.size());
        for (ui32 i = 0; i < KeyColumnIds.size(); ++i) {
            Y_ENSURE(KeyColumnIds[i] == descr.GetKeyColumnIds(i));
        }

        KeyColumnIds.clear();
        KeyColumnIds.reserve(descr.KeyColumnIdsSize());
        KeyColumnTypes.resize(descr.KeyColumnIdsSize());
        for (size_t i = 0; i < descr.KeyColumnIdsSize(); ++i) {
            ui32 keyColId = descr.GetKeyColumnIds(i);
            KeyColumnIds.push_back(keyColId);

            TUserColumn * col = Columns.FindPtr(keyColId);
            Y_ENSURE(col);
            col->IsKey = true;
            KeyColumnTypes[i] = col->Type;
        }

        Y_ENSURE(KeyColumnIds.size() == KeyColumnTypes.size());
    }

    if (descr.HasPartitionRangeBegin()) {
        Y_ENSURE(descr.HasPartitionRangeEnd());
        Range = TSerializedTableRange(descr.GetPartitionRangeBegin(),
                                      descr.GetPartitionRangeEnd(),
                                      descr.GetPartitionRangeBeginIsInclusive(),
                                      descr.GetPartitionRangeEndIsInclusive());
    }

    TableSchemaVersion = descr.GetTableSchemaVersion();
    IsBackup = descr.GetIsBackup();
    // On the alter path descr is a delta, but the schemeshard always resends the
    // current detailed metrics settings in it, so an absent Configured status
    // means the override was never set or was dropped.
    DetailedMetricsLevel = descr.GetDetailedMetricsSettings().HasConfigured()
        ? descr.GetDetailedMetricsSettings().GetConfigured().GetMetricsLevel()
        : NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelUnspecified;
    ReplicationConfig = TReplicationConfig(descr.GetReplicationConfig());
    IncrementalBackupConfig = TIncrementalBackupConfig(descr.GetIncrementalBackupConfig());
    ParseLocalHnswSettings(*this, descr);
    if (descr.GetPartitionConfig().HasUniqueIndexKeySize()) {
        UniqueIndexKeySize = descr.GetPartitionConfig().GetUniqueIndexKeySize();
    }
    if (descr.GetPartitionConfig().HasSpecialTableType()) {
        SpecialTableType = descr.GetPartitionConfig().GetSpecialTableType();
    }

    CheckSpecialColumns();

    for (const auto& indexDesc : descr.GetTableIndexes()) {
        Y_ENSURE(indexDesc.HasPathOwnerId() && indexDesc.HasLocalPathId());
        Indexes.emplace(TPathId(indexDesc.GetPathOwnerId(), indexDesc.GetLocalPathId()), TTableIndex(indexDesc, Columns));
        AsyncIndexCount += ui32(indexDesc.GetType() == TTableIndex::EType::EIndexTypeGlobalAsync);
    }

    for (const auto& streamDesc : descr.GetCdcStreams()) {
        Y_ENSURE(streamDesc.HasPathId());
        const auto streamPathId = TPathId::FromProto(streamDesc.GetPathId());
        CdcStreams.emplace(streamPathId, TCdcStream(streamDesc));
        JsonCdcStreamCount += ui32(IsJsonCdcStream(streamDesc.GetFormat()));
        if (streamDesc.GetSchemaChanges()) {
            SchemaChangesCdcStreams.insert(streamPathId);
        }
    }
}

void TUserTable::CheckSpecialColumns() {
    SpecialColTablet = Max<ui32>();
    SpecialColEpoch = Max<ui32>();
    SpecialColUpdateNo = Max<ui32>();

    for (const auto &xpair : Columns) {
        const ui32 colId = xpair.first;
        const auto &column = xpair.second;

        if (column.IsKey || column.Type.GetTypeId() != NScheme::NTypeIds::Uint64)
            continue;

        if (column.Name == "__tablet")
            SpecialColTablet = colId;
        else if (column.Name == "__updateEpoch")
            SpecialColEpoch = colId;
        else if (column.Name == "__updateNo")
            SpecialColUpdateNo = colId;
    }
}

void TUserTable::AlterSchema(const NKikimrSchemeOp::TTableDescription* delta) {
    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);

    auto& partConfig = *schema.MutablePartitionConfig();
    partConfig.ClearStorageRooms();
    for (const auto& room : Rooms) {
        partConfig.AddStorageRooms()->CopyFrom(*room.second);
    }

    partConfig.ClearColumnFamilies();
    for (const auto& f : Families) {
        const TUserFamily& family = f.second;
        auto columnFamily = partConfig.AddColumnFamilies();
        columnFamily->SetId(f.first);
        columnFamily->SetName(family.GetName());
        columnFamily->SetStorage(family.Storage);
        switch (family.Codec) {
            case NTable::NPage::ECodec::Plain:
                columnFamily->SetColumnCodec(NKikimrSchemeOp::ColumnCodecPlain);
                break;
            case NTable::NPage::ECodec::LZ4:
                columnFamily->SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
                break;
            case NTable::NPage::ECodec::ZSTD:
                columnFamily->SetColumnCodec(NKikimrSchemeOp::ColumnCodecZSTD);
                break;
        }
        if (family.ColumnCodecLevel.Defined()) {
            columnFamily->SetColumnCodecLevel(*family.ColumnCodecLevel);
        }
        columnFamily->SetColumnCache(family.ColumnCache);
        columnFamily->SetColumnCacheMode(family.ColumnCacheMode);
        family.SerializeIndexPlacement(*columnFamily);
        columnFamily->MutableStorageConfig()->CopyFrom(family.StorageConfig);
        columnFamily->SetRoom(family.GetRoomId());
    }

    // Keep stored generated metadata for the upload fence across alters,
    // tablet restarts and partition movement.
    google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TColumnDescription> oldColumns;
    oldColumns.Swap(schema.MutableColumns());
    THashMap<ui32, const NKikimrSchemeOp::TDefaultExpressionColumnDescription*> expressions;
    for (const auto& column : oldColumns) {
        if (column.HasDefaultFromExpression()) {
            const auto& expression = column.GetDefaultFromExpression();
            expressions.emplace(column.GetId(), &expression);
            if (expression.GetStored() && !expression.GetWritable()
                && column.GetIsBuildInProgress() && column.GetBuildIndexId() && !Columns.contains(column.GetId()))
            {
                (*schema.MutableDroppedGeneratedColumnBuilds())[column.GetId()] = column.GetBuildIndexId();
            }
        }
    }
    if (delta) {
        for (const auto& column : delta->GetColumns()) {
            if (column.HasDefaultFromExpression()) {
                expressions[column.GetId()] = &column.GetDefaultFromExpression();
            }
        }
    }
    for (const auto& col : Columns) {
        const TUserColumn& column = col.second;

        auto descr = schema.AddColumns();
        descr->SetName(column.Name);
        descr->SetId(col.first);
        auto protoType = NScheme::ProtoColumnTypeFromTypeInfoMod(column.Type, column.TypeMod);
        descr->SetTypeId(protoType.TypeId);
        if (protoType.TypeInfo) {
            *descr->MutableTypeInfo() = *protoType.TypeInfo;
        }
        descr->SetFamily(column.Family);
        descr->SetNotNull(column.NotNull);
        descr->SetIsBuildInProgress(column.IsBuildInProgress);
        if (column.BuildIndexId) {
            descr->SetBuildIndexId(column.BuildIndexId);
        }
        if (column.IsStoredGenerated) {
            *descr->MutableDefaultFromExpression() = *expressions.at(col.first);
        } else if (column.DefaultFromSequence) {
            descr->SetDefaultFromSequence(column.DefaultFromSequence);
        }
    }

    schema.SetPartitionRangeBegin(Range.From.GetBuffer());
    schema.SetPartitionRangeBeginIsInclusive(Range.FromInclusive);
    schema.SetPartitionRangeEnd(Range.To.GetBuffer());
    schema.SetPartitionRangeEndIsInclusive(Range.ToInclusive);

    // Replication and incremental restore configs share a protobuf oneof.
    if (IsReplicated()) {
        ReplicationConfig.Serialize(*schema.MutableReplicationConfig());
    } else if (IsIncrementalRestore()) {
        IncrementalBackupConfig.Serialize(*schema.MutableIncrementalBackupConfig());
    } else {
        schema.ClearIncomingStreamConfig();
    }

    // Keep the persisted schema in sync with the parsed level, so that a restart
    // does not resurrect an override, which an alter has just dropped
    if (DetailedMetricsLevel != NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelUnspecified) {
        schema.MutableDetailedMetricsSettings()->MutableConfigured()
            ->SetMetricsLevel(DetailedMetricsLevel);
    } else {
        schema.ClearDetailedMetricsSettings();
    }

    schema.SetName(Name);
    schema.SetPath(Path);

    SetSchema(schema);
}

void TUserTable::ApplyCreate(
        TTransactionContext& txc, const TString& tableName,
        const NKikimrSchemeOp::TPartitionConfig& partConfig) const
{
    DoApplyCreate(txc, tableName, false, partConfig);
}

void TUserTable::ApplyCreateShadow(
        TTransactionContext& txc, const TString& tableName,
        const NKikimrSchemeOp::TPartitionConfig& partConfig) const
{
    DoApplyCreate(txc, tableName, true, partConfig);
}

void TUserTable::DoApplyCreate(
        TTransactionContext& txc, const TString& tableName, bool shadow,
        const NKikimrSchemeOp::TPartitionConfig& partConfig) const
{
    const ui32 tid = shadow ? ShadowTid : LocalTid;

    Y_ENSURE(tid != 0 && tid != Max<ui32>(), "Creating table " << tableName << " with bad id " << tid);

    auto &alter = txc.DB.Alter();
    alter.AddTable(tableName, tid);

    THashSet<ui32> appliedRooms;
    for (const auto& fam : Families) {
        ui32 familyId = fam.first;
        const TUserFamily& family = fam.second;

        alter.AddFamily(tid, familyId, family.GetRoomId(), family.IsNamedTier);
        alter.SetFamilyCompression(tid, familyId, family.Codec, family.GetCodecLevel());
        alter.SetFamilyCacheMode(tid, familyId, family.CacheMode);
        alter.SetFamilyCache(tid, familyId, family.Cache);
        alter.SetFamilyBlobs(tid, familyId, family.GetOuterThreshold(), family.GetExternalThreshold());
        alter.SetFamilyIndexPlacement(tid, familyId, family.KeyIndexInDescriptor, family.GroupIndexesInDescriptor);
        if (appliedRooms.insert(family.GetRoomId()).second) {
            // Call SetRoom once per room
            alter.SetRoom(tid, family.GetRoomId(), family.MainChannel(), family.ExternalChannels(), family.OuterChannel());
        }
    }

    for (const auto& col : Columns) {
        ui32 columnId = col.first;
        const TUserColumn& column = col.second;

        auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(column.Type, column.TypeMod);
        alter.AddColumnWithTypeInfo(tid, column.Name, columnId, columnType.TypeId, columnType.TypeInfo, column.NotNull, false, {}, column.SetNotNullInProgress);
        alter.AddColumnToFamily(tid, columnId, column.Family);
    }

    for (size_t i = 0; i < KeyColumnIds.size(); ++i) {
        alter.AddColumnToKey(tid, KeyColumnIds[i]);
    }

    if (partConfig.HasCompactionPolicy()) {
        NLocalDb::TCompactionPolicyPtr policy = new NLocalDb::TCompactionPolicy(partConfig.GetCompactionPolicy());
        alter.SetCompactionPolicy(tid, *policy);
    } else {
        alter.SetCompactionPolicy(tid, *NLocalDb::CreateDefaultUserTablePolicy());
    }
    if (partConfig.HasTieringPolicy()) {
        alter.SetTieringPolicy(tid, NTable::TieringPolicyFromProto(partConfig.GetTieringPolicy()));
    }

    {
        using TPrefix = NTable::TScheme::TTableInfo::TByKeyFilterPrefix;
        // Unify EnableFilterByKey and ByKeyFilterPrefixes into a single prefix list
        TMap<ui32, double> prefixMap;
        for (const auto& p : partConfig.GetByKeyFilterPrefixes()) {
            if (p.GetPrefixLength() > 0) {
                double fpp = p.HasFalsePositiveProbability() ? p.GetFalsePositiveProbability() : NTable::DefaultBloomFilterFpp;
                Y_ENSURE(fpp > 0.0 && fpp < 1.0, "Bloom filter FalsePositiveProbability " << fpp << " out of range (0, 1)");
                prefixMap[p.GetPrefixLength()] = fpp;
            }
        }
        if (partConfig.HasEnableFilterByKey() && partConfig.GetEnableFilterByKey()) {
            prefixMap.emplace(KeyColumnIds.size(), NTable::DefaultBloomFilterFpp);
        }
        if (!prefixMap.empty()) {
            TVector<TPrefix> prefixes;
            for (const auto& [len, fpp] : prefixMap) {
                prefixes.push_back(TPrefix{len, fpp});
            }
            alter.SetByKeyFilterPrefixes(tid, prefixes);
        }
    }

    if (SpecialTableType != NKikimrSchemeOp::ESpecialTableTypeNone) {
        alter.SetSpecialTableType(tid, SpecialTableType);
    }

    // N.B. some settings only apply to the main table

    if (!shadow) {
        if (partConfig.HasExecutorCacheSize()) {
            alter.SetExecutorCacheSize(partConfig.GetExecutorCacheSize());
        }

        if (partConfig.HasResourceProfile() && partConfig.GetResourceProfile()) {
            alter.SetExecutorResourceProfile(partConfig.GetResourceProfile());
        }

        if (partConfig.HasExecutorFastLogPolicy()) {
            alter.SetExecutorFastLogPolicy(partConfig.GetExecutorFastLogPolicy());
        }

        alter.SetEraseCache(tid, partConfig.GetEnableEraseCache(), partConfig.GetEraseCacheMinRows(), partConfig.GetEraseCacheMaxBytes());

        if (IsBackup) {
            alter.SetColdBorrow(tid, true);
        }
    }
}

void TUserTable::ApplyAlter(
        TTransactionContext& txc, const TUserTable& oldTable,
        const NKikimrSchemeOp::TTableDescription& delta, TString& strError)
{
    const auto& configDelta = delta.GetPartitionConfig();
    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);
    auto& config = *schema.MutablePartitionConfig();

    auto &alter = txc.DB.Alter();

    // Check if we need to drop shadow table first
    if (configDelta.HasShadowData()) {
        if (configDelta.GetShadowData()) {
            if (!ShadowTid) {
                // Alter is creating shadow data
                strError = "Alter cannot create new shadow data";
            }
        } else {
            if (ShadowTid) {
                // Alter is removing shadow data
                alter.DropTable(ShadowTid);
                ShadowTid = 0;
            }
            config.ClearShadowData();
        }
    }

    // Most settings are applied to both main and shadow table
    TStackVec<ui32> tids;
    tids.push_back(LocalTid);
    if (ShadowTid) {
        tids.push_back(ShadowTid);
    }

    THashSet<ui32> appliedRooms;
    for (const auto& f : Families) {
        ui32 familyId = f.first;
        const TUserFamily& family = f.second;

        for (ui32 tid : tids) {
            alter.AddFamily(tid, familyId, family.GetRoomId(), family.IsNamedTier);
            alter.SetFamilyCompression(tid, familyId, family.Codec, family.GetCodecLevel());
            alter.SetFamilyCacheMode(tid, familyId, family.CacheMode);
            alter.SetFamilyCache(tid, familyId, family.Cache);
            alter.SetFamilyBlobs(tid, familyId, family.GetOuterThreshold(), family.GetExternalThreshold());
            alter.SetFamilyIndexPlacement(tid, familyId, family.KeyIndexInDescriptor, family.GroupIndexesInDescriptor);
        }

        if (appliedRooms.insert(family.GetRoomId()).second) {
            // Call SetRoom once per room
            for (ui32 tid : tids) {
                alter.SetRoom(tid, family.GetRoomId(), family.MainChannel(), family.ExternalChannels(), family.OuterChannel());
            }
        }
    }

    for (const auto& col : Columns) {
        ui32 colId = col.first;
        const TUserColumn& column = col.second;

        auto it = oldTable.Columns.find(colId);
        if (it == oldTable.Columns.end() || it->second.NotNull != column.NotNull || it->second.SetNotNullInProgress != column.SetNotNullInProgress) {
            for (ui32 tid : tids) {
                auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(column.Type, column.TypeMod);
                alter.AddColumnWithTypeInfo(tid, column.Name, colId, columnType.TypeId, columnType.TypeInfo, column.NotNull, false, {}, column.SetNotNullInProgress);
            }
        }

        for (ui32 tid : tids) {
            alter.AddColumnToFamily(tid, colId, column.Family);
        }
    }

    for (size_t i = 0; i < KeyColumnIds.size(); ++i) {
        for (ui32 tid : tids) {
            alter.AddColumnToKey(tid, KeyColumnIds[i]);
        }
    }

    bool applyTieringPolicy = configDelta.HasTieringPolicy();
    if (configDelta.HasCompactionPolicy()) {
        TIntrusiveConstPtr<NLocalDb::TCompactionPolicy> oldPolicy =
                txc.DB.GetScheme().Tables.find(LocalTid)->second.CompactionPolicy;
        NLocalDb::TCompactionPolicy newPolicy(configDelta.GetCompactionPolicy());

        if (NLocalDb::ValidateCompactionPolicyChange(*oldPolicy, newPolicy, strError)) {
            for (ui32 tid : tids) {
                alter.SetCompactionPolicy(tid, newPolicy);
            }
            config.ClearCompactionPolicy();
            newPolicy.Serialize(*config.MutableCompactionPolicy());
        } else {
            strError = TString("cannot change compaction policy: ") + strError;
            applyTieringPolicy = false;
        }
    }

    if (applyTieringPolicy) {
        const auto policy = NTable::TieringPolicyFromProto(configDelta.GetTieringPolicy());
        for (ui32 tid : tids) {
            alter.SetTieringPolicy(tid, policy);
        }
        config.MutableTieringPolicy()->CopyFrom(configDelta.GetTieringPolicy());
    }

    // A column used by the old tiering policy can be dropped after updating that policy.
    for (const auto& col : delta.GetDropColumns()) {
        ui32 colId = col.GetId();
        const TUserTable::TUserColumn * oldCol = oldTable.Columns.FindPtr(colId);
        Y_ENSURE(oldCol);
        Y_ENSURE(oldCol->Name == col.GetName());
        Y_ENSURE(!Columns.contains(colId));

        for (ui32 tid : tids) {
            alter.DropColumn(tid, colId);
        }
    }

    // Rebuild the prefix bloom set from the full authoritative config the schemeshard sends. The
    // last disjunct also fires when the table had prefixes but the delta clears them all (DROP of
    // the last prefix bloom, or KEY_BLOOM_FILTER = DISABLED), which carries no explicit bloom field.
    if (configDelta.HasEnableFilterByKey() || configDelta.ByKeyFilterPrefixesSize() > 0 || config.ByKeyFilterPrefixesSize() > 0) {
        using TPrefix = NTable::TScheme::TTableInfo::TByKeyFilterPrefix;
        const ui32 keyCount = KeyColumnIds.size();

        // Full-key filter is governed by EnableFilterByKey; the delta may toggle it or leave it.
        bool enableFullKey = config.GetEnableFilterByKey();
        if (configDelta.HasEnableFilterByKey()) {
            enableFullKey = configDelta.GetEnableFilterByKey();
            config.SetEnableFilterByKey(enableFullKey);
        }

        TMap<ui32, double> prefixMap;
        for (const auto& p : configDelta.GetByKeyFilterPrefixes()) {
            if (p.GetPrefixLength() > 0) {
                double fpp = p.HasFalsePositiveProbability() ? p.GetFalsePositiveProbability() : NTable::DefaultBloomFilterFpp;
                Y_ENSURE(fpp > 0.0 && fpp < 1.0, "Bloom filter FalsePositiveProbability " << fpp << " out of range (0, 1)");
                prefixMap[p.GetPrefixLength()] = fpp;
            }
        }
        // Re-add full-key entry if EnableFilterByKey is enabled.
        if (enableFullKey) {
            prefixMap.emplace(keyCount, NTable::DefaultBloomFilterFpp);
        }

        config.ClearByKeyFilterPrefixes();
        TVector<TPrefix> prefixes;
        for (const auto& [len, fpp] : prefixMap) {
            auto* entry = config.AddByKeyFilterPrefixes();
            entry->SetPrefixLength(len);
            entry->SetFalsePositiveProbability(fpp);
            prefixes.push_back(TPrefix{len, fpp});
        }
        // An empty list emits a clear sentinel, so the engine drops any previously-set filter.
        for (ui32 tid : tids) {
            alter.SetByKeyFilterPrefixes(tid, prefixes);
        }
    }

    // N.B. some settings only apply to the main table

    if (configDelta.HasExecutorCacheSize()) {
        config.SetExecutorCacheSize(configDelta.GetExecutorCacheSize());
        alter.SetExecutorCacheSize(configDelta.GetExecutorCacheSize());
    }

    if (configDelta.HasResourceProfile() && configDelta.GetResourceProfile()) {
        config.SetResourceProfile(configDelta.GetResourceProfile());
        alter.SetExecutorResourceProfile(configDelta.GetResourceProfile());
    }

    if (configDelta.HasExecutorFastLogPolicy()) {
        config.SetExecutorFastLogPolicy(configDelta.GetExecutorFastLogPolicy());
        alter.SetExecutorFastLogPolicy(configDelta.GetExecutorFastLogPolicy());
    }

    if (configDelta.HasEnableEraseCache() || configDelta.HasEraseCacheMinRows() || configDelta.HasEraseCacheMaxBytes()) {
        if (configDelta.HasEnableEraseCache()) {
            config.SetEnableEraseCache(configDelta.GetEnableEraseCache());
        }
        if (configDelta.HasEraseCacheMinRows()) {
            config.SetEraseCacheMinRows(configDelta.GetEraseCacheMinRows());
        }
        if (configDelta.HasEraseCacheMaxBytes()) {
            config.SetEraseCacheMaxBytes(configDelta.GetEraseCacheMaxBytes());
        }
        alter.SetEraseCache(LocalTid, config.GetEnableEraseCache(), config.GetEraseCacheMinRows(), config.GetEraseCacheMaxBytes());
    }

    schema.SetTableSchemaVersion(delta.GetTableSchemaVersion());

    // Local graphs have their own metadata; TableIndexes only describes logical
    // child indexes maintained by this table (including CDC/change collection).
    MergeLocalHnswIndex(schema, delta);
    // An omitted index preserves its metadata; an explicitly empty HNSW
    // description disables the graph, including after a restart.
    ParseLocalHnswSettings(*this, schema);
    SetSchema(schema);
}

void TUserTable::ApplyDefaults(TTransactionContext& txc) const
{
    const auto* tableInfo = txc.DB.GetScheme().GetTableInfo(LocalTid);
    if (!tableInfo) {
        // Local table does not exist, no need to apply any defaults
        return;
    }

    NKikimrSchemeOp::TTableDescription schema;
    GetSchema(schema);
    const auto& config = schema.GetPartitionConfig();

    if ((!config.HasEnableEraseCache() && config.GetEnableEraseCache() != tableInfo->EraseCacheEnabled) ||
        (config.GetEnableEraseCache() && !config.HasEraseCacheMinRows() && config.GetEraseCacheMinRows() != tableInfo->EraseCacheMinRows) ||
        (config.GetEnableEraseCache() && !config.HasEraseCacheMaxBytes() && config.GetEraseCacheMaxBytes() != tableInfo->EraseCacheMaxBytes))
    {
        // Protobuf defaults for erase cache changed, apply to local database
        txc.DB.Alter().SetEraseCache(LocalTid, config.GetEnableEraseCache(), config.GetEraseCacheMinRows(), config.GetEraseCacheMaxBytes());
    }
}

void TUserTable::Fix_KIKIMR_17222(NTable::TDatabase& db) const
{
    Fix_KIKIMR_17222(db, LocalTid);
    if (ShadowTid) {
        Fix_KIKIMR_17222(db, ShadowTid);
    }
}

void TUserTable::Fix_KIKIMR_17222(NTable::TDatabase& db, ui32 tid) const
{
    const auto* tableInfo = db.GetScheme().GetTableInfo(tid);
    if (!tableInfo) {
        // Local table does not exist, nothing to fix
        return;
    }

    for (const auto& fam : Families) {
        ui32 familyId = fam.first;
        if (tableInfo->Families.contains(familyId)) {
            // Family exists, nothing to fix
            continue;
        }

        const TUserFamily& family = fam.second;

        db.Alter().AddFamily(tid, familyId, family.GetRoomId(), family.IsNamedTier);
        db.Alter().SetFamilyCompression(tid, familyId, family.Codec, family.GetCodecLevel());
        db.Alter().SetFamilyCacheMode(tid, familyId, family.CacheMode);
        db.Alter().SetFamilyCache(tid, familyId, family.Cache);
        db.Alter().SetFamilyBlobs(tid, familyId, family.GetOuterThreshold(), family.GetExternalThreshold());
        db.Alter().SetFamilyIndexPlacement(tid, familyId, family.KeyIndexInDescriptor, family.GroupIndexesInDescriptor);
    }
}

}}
