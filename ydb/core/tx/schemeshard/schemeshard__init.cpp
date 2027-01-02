#include "schemeshard__backup_collection_common.h"
#include "schemeshard__root_shred_manager.h"
#include "schemeshard__tenant_shred_manager.h"
#include "schemeshard_impl.h"
#include "schemeshard_table_scheme_snapshot.h"
#include "schemeshard_pq_helpers.h"  // for PQGroupReserve

#include <ydb/core/base/path.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/table_metrics_settings.pb.h>
#include <ydb/core/protos/fs_settings.pb.h>
#include <ydb/core/tx/schemeshard/olap/operations/local_index_helpers.h>
#include <ydb/core/protos/s3_settings.pb.h>
#include <ydb/core/protos/table_stats.pb.h>  // for TStoragePoolsStats
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tablet/tablet_exception.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/util/pb.h>

#include <ydb/library/aclib/protos/acl/acl.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr {
namespace NSchemeShard {

using namespace NTabletFlatExecutor;

struct TSchemeShard::TTxInit : public TTransactionBase<TSchemeShard> {
    TSideEffects OnComplete;
    TMemoryChanges MemChanges;
    TStorageChanges DbChanges;
    THashMap<TTxId, TDeque<TPathId>> Publications;
    TVector<TPathId> TablesToClean;
    TVector<TPathId> TablesWithShadowData;
    TVector<TPathId> TablesWithOrphanedIndexes;
    THashSet<TPathId> ParentsOfIndexesWithoutMetadata;
    TDeque<TPathId> BlockStoreVolumesToClean;
    TVector<ui64> ExportsToResume;
    TVector<ui64> ImportsToResume;
    THashMap<TPathId, TVector<TPathId>> CdcStreamScansToResume;
    TVector<TPathId> RestoreTablesToUnmark;
    TVector<ui64> IncrementalBackupsToResume;
    TVector<ui64> FullBackupsToResume;
    TVector<TPathId> StreamingQueriesOperationsToResume;
    bool Broken = false;

    explicit TTxInit(TSelf *self)
        : TBase(self)
    {}

    bool CreateScheme(TTransactionContext &txc) {
        if (!txc.DB.GetScheme().IsEmpty())
            return false;

        NIceDb::TNiceDb(txc.DB).Materialize<Schema>();

        return true;
    }

    void CollectObjectsToClean() {
        THashSet<TPathId> underOperation;
        for (auto& item : Self->TxInFlight) {
            const TTxState& txState = item.second;
            underOperation.insert(txState.TargetPathId);
            if (txState.SourcePathId) {
                underOperation.insert(txState.SourcePathId);
            }
        }

        TablesToClean.clear();
        for (auto& tItem : Self->Tables) {
            TPathId pathId = tItem.first;
            TPathElement::TPtr path = Self->PathsById.at(pathId);

            if (path->IsTable() && path->Dropped() && !underOperation.contains(pathId)
                && !ParentsOfIndexesWithoutMetadata.contains(pathId)) // cleaning erases the index placeholders
            {
                TablesToClean.push_back(pathId);
            }
        }

        BlockStoreVolumesToClean.clear();
        for (auto& xpair : Self->BlockStoreVolumes) {
            TPathId pathId = xpair.first;
            TPathElement::TPtr path = Self->PathsById.at(pathId);

            if (path->IsBlockStoreVolume() && path->Dropped() && !underOperation.contains(pathId)) {
                BlockStoreVolumesToClean.push_back(pathId);
            }
        }

        for (const auto& item : Self->PathsById) {
            if (item.second->DbRefCount == 0 && item.second->Dropped()) {
                Y_DEBUG_ABORT_UNLESS(!underOperation.contains(item.first));
                Self->CleanDroppedPathsCandidates.insert(item.first);
            }
        }

        for (const auto& item : Self->SubDomains) {
            if (!item.second->GetInternalShards().empty()) {
                continue;
            }
            auto path = Self->PathsById.at(item.first);
            if (path->DbRefCount == 1 && path->AllChildrenCount == 0 && path->Dropped()) {
                Y_DEBUG_ABORT_UNLESS(!underOperation.contains(item.first));
                Self->CleanDroppedSubDomainsCandidates.insert(item.first);
            }
        }
    }

    // Table-index paths alive in Paths without index metadata, e.g. left by an old DROP BACKUP COLLECTION
    void RecoverIndexesWithoutMetadata(NIceDb::TNiceDb& db, const TActorContext& ctx) {
        // Above any index version published before the metadata was lost
        constexpr ui64 recoveredVersion = Max<ui32>();

        struct TBroken {
            TPathElement::TPtr Index;
            TPathElement::TPtr Parent;
            bool Quarantined = false;
        };

        TVector<TBroken> broken;
        for (const auto& [pathId, path] : Self->PathsById) {
            if (!path->IsTableIndex() || path->Dropped() || Self->Indexes.contains(pathId)) {
                continue;
            }
            auto& item = broken.emplace_back();
            item.Index = path;
            item.Parent = Self->PathsById.at(path->ParentPathId);
            item.Quarantined = Self->IsUnderOrphanPlaceholder(path);
        }

        THashSet<TPathId> tablesToClean;
        ParentsOfIndexesWithoutMetadata.clear();
        for (const auto& item : broken) {
            const auto& index = item.Index;
            const auto& parent = item.Parent;
            ParentsOfIndexesWithoutMetadata.insert(parent->PathId);

            // Type, keys and state cannot be restored reliably: keep the index visible but Invalid
            Self->Indexes.Set(index->PathId, new TTableIndexInfo(recoveredVersion,
                NKikimrSchemeOp::EIndexTypeInvalid, NKikimrSchemeOp::EIndexStateInvalid, {}));

            if (!item.Quarantined && !parent->Dropped()) {
                // Supersede the cached table description that lists the index as it was
                ++parent->DirAlterVersion;
                Self->PersistPathDirAlterVersion(db, parent);
            }

            // Conflicts with operations in flight are retried by the dropper with backoff
            const bool cleanup = !item.Quarantined && parent->Dropped() && parent->IsTable();
            if (cleanup) {
                tablesToClean.insert(parent->PathId);
            }

            YDB_LOG_CRIT_CTX(ctx, "TTxInit: table index has no metadata",
                {"pathId", index->PathId},
                {"parentPathId", parent->PathId},
                {"parentDropped", parent->Dropped()},
                {"quarantined", item.Quarantined},
                {"recovered", cleanup ? "drop" : "invalid"},
                {"schemeshard", Self->TabletID()},
            );
        }

        TablesWithOrphanedIndexes.assign(tablesToClean.begin(), tablesToClean.end());
    }

    typedef std::tuple<TPathId, TPathId, TString, TString,
                       TPathElement::EPathType,
                       TStepId, TTxId, TStepId, TTxId,
                       TString, TTxId,
                       ui64, ui64, ui64,
                       TString, TActorId> TPathRec;
    typedef TDeque<TPathRec> TPathRows;

    template <typename SchemaTable, typename TRowSet>
    static TPathRec MakePathRec(const TPathId& pathId, const TPathId& parentPathId, TRowSet& rowSet) {
        return std::make_tuple(pathId, parentPathId,
            rowSet.template GetValue<typename SchemaTable::Name>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::Owner>(),
            static_cast<TPathElement::EPathType>(rowSet.template GetValue<typename SchemaTable::PathType>()),
            rowSet.template GetValueOrDefault<typename SchemaTable::StepCreated>(InvalidStepId),
            rowSet.template GetValue<typename SchemaTable::CreateTxId>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::StepDropped>(InvalidStepId),
            rowSet.template GetValueOrDefault<typename SchemaTable::DropTxId>(InvalidTxId),
            rowSet.template GetValueOrDefault<typename SchemaTable::ACL>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::LastTxId>(InvalidTxId),
            rowSet.template GetValueOrDefault<typename SchemaTable::DirAlterVersion>(1),
            rowSet.template GetValueOrDefault<typename SchemaTable::UserAttrsAlterVersion>(1),
            rowSet.template GetValueOrDefault<typename SchemaTable::ACLVersion>(0),
            rowSet.template GetValueOrDefault<typename SchemaTable::TempDirOwnerActorId_Deprecated>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::TempDirOwnerActorIdRaw>()
        );
    }

    TPathElement::TPtr MakePathElement(const TPathRec& rec) const {
        TPathId pathId = std::get<0>(rec);
        TPathId parentPathId = std::get<1>(rec);

        TString name = std::get<2>(rec);
        TString owner = std::get<3>(rec);

        TPathId domainId = Self->RootPathId();
        if (pathId != Self->RootPathId()) {
            Y_VERIFY_S(Self->PathsById.contains(parentPathId), "Parent path not found"
                           << ", pathId: " << pathId
                           << ", parentPathId: " << parentPathId);
            auto parent = Self->PathsById.at(parentPathId);
            if (parent->IsDomainRoot()) {
                domainId = parentPathId;
            } else {
                domainId = parent->DomainPathId;
            }
        }

        TPathElement::TPtr path = new TPathElement(pathId, parentPathId, domainId, name, owner);

        TString tempDirOwnerActorId_Deprecated;
        std::tie(
            std::ignore, //pathId
            std::ignore, //parentPathId
            std::ignore, //name
            std::ignore, //owner
            path->PathType,
            path->StepCreated,
            path->CreateTxId,
            path->StepDropped,
            path->DropTxId,
            path->ACL,
            path->LastTxId,
            path->DirAlterVersion,
            path->UserAttrs->AlterVersion,
            path->ACLVersion,
            tempDirOwnerActorId_Deprecated,
            path->TempDirOwnerActorId) = rec;

        path->PathState = TPathElement::EPathState::EPathStateNoChanges;
        if (path->StepDropped) {
            path->PathState = TPathElement::EPathState::EPathStateNotExist;
        }

        if (!path->TempDirOwnerActorId) {
            path->TempDirOwnerActorId.Parse(tempDirOwnerActorId_Deprecated.c_str(), tempDirOwnerActorId_Deprecated.size());
        }

        return path;
    }

    bool LoadPaths(NIceDb::TNiceDb& db, TPathRows& pathRows) const {
        {
            auto rows = db.Table<Schema::MigratedPaths>().Range().Select();
            if (!rows.IsReady()) {
                return false;
            }
            while (!rows.EndOfSet()) {
                const auto pathId = TPathId(
                    rows.GetValue<Schema::MigratedPaths::OwnerPathId>(),
                    rows.GetValue<Schema::MigratedPaths::LocalPathId>()
                );
                const auto parentPathId = TPathId(
                    rows.GetValue<Schema::MigratedPaths::ParentOwnerId>(),
                    rows.GetValue<Schema::MigratedPaths::ParentLocalId>()
                );
                pathRows.push_back(MakePathRec<Schema::MigratedPaths>(pathId, parentPathId, rows));

                if (!rows.Next()) {
                    return false;
                }
            }
        }
        {
            auto rows = db.Table<Schema::Paths>().Range().Select();
            if (!rows.IsReady()) {
                return false;
            }
            while (!rows.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rows.GetValue<Schema::Paths::Id>());
                const auto parentPathId = TPathId(
                    rows.GetValueOrDefault<Schema::Paths::ParentOwnerId>(Self->TabletID()),
                    rows.GetValue<Schema::Paths::ParentId>()
                );

                if (pathId.LocalPathId == 0) {
                    const auto name = rows.GetValue<Schema::Paths::Name>();
                    // Skip special incompatibility marker
                    Y_VERIFY_S(parentPathId.LocalPathId == 0 && name == "/incompatible/",
                        "Unexpected row PathId# " << pathId << " ParentPathId# " << parentPathId << " Name# " << name);

                    if (!rows.Next()) {
                        return false;
                    }

                    continue;
                }

                if (pathId == parentPathId) {
                    pathRows.push_front(MakePathRec<Schema::Paths>(pathId, parentPathId, rows));
                } else {
                    pathRows.push_back(MakePathRec<Schema::Paths>(pathId, parentPathId, rows));
                }

                if (!rows.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TPathId, TString, TString> TUserAttrsRec;
    typedef TDeque<TUserAttrsRec> TUserAttrsRows;

    template <typename SchemaTable, typename TRowSet>
    static TUserAttrsRec MakeUserAttrsRec(const TPathId& pathId, TRowSet& rowSet) {
        return std::make_tuple(pathId,
            rowSet.template GetValue<typename SchemaTable::AttrName>(),
            rowSet.template GetValue<typename SchemaTable::AttrValue>()
        );
    }

    bool LoadUserAttrs(NIceDb::TNiceDb& db, TUserAttrsRows& userAttrsRows) const {
        {
            auto rowSet = db.Table<Schema::UserAttributes>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::UserAttributes::PathId>());
                userAttrsRows.push_back(MakeUserAttrsRec<Schema::UserAttributes>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedUserAttributes>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedUserAttributes::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedUserAttributes::LocalPathId>()
                );
                userAttrsRows.push_back(MakeUserAttrsRec<Schema::MigratedUserAttributes>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    bool LoadUserAttrsAlterData(NIceDb::TNiceDb& db, TUserAttrsRows& userAttrsRows) const {
        {
            auto rowSet = db.Table<Schema::UserAttributesAlterData>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::UserAttributesAlterData::PathId>());
                userAttrsRows.push_back(MakeUserAttrsRec<Schema::UserAttributesAlterData>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedUserAttributesAlterData>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedUserAttributesAlterData::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedUserAttributesAlterData::LocalPathId>()
                );
                userAttrsRows.push_back(MakeUserAttrsRec<Schema::MigratedUserAttributesAlterData>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TPathId, ui32, ui64, TString, TString, TString, ui64, TString, bool, TString, bool, TString, TString, bool, TString, TString> TTableRec;
    typedef TDeque<TTableRec> TTableRows;

    template <typename SchemaTable, typename TRowSet>
    static TTableRec MakeTableRec(const TPathId& pathId, TRowSet& rowSet) {
        return std::make_tuple(pathId,
            rowSet.template GetValue<typename SchemaTable::NextColId>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::AlterVersion>(0),
            rowSet.template GetValueOrDefault<typename SchemaTable::PartitionConfig>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::AlterTableFull>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::AlterTable>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::PartitioningVersion>(0),
            rowSet.template GetValueOrDefault<typename SchemaTable::TTLSettings>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::IsBackup>(false),
            rowSet.template GetValueOrDefault<typename SchemaTable::ReplicationConfig>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::IsTemporary>(false),
            rowSet.template GetValueOrDefault<typename SchemaTable::OwnerActorId>(""),
            rowSet.template GetValueOrDefault<typename SchemaTable::IncrementalBackupConfig>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::IsRestore>(false),
            rowSet.template GetValueOrDefault<typename SchemaTable::DetailedMetricsSettings>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::MultiColumnStatistics>()
        );
    }

    bool LoadTables(NIceDb::TNiceDb& db, TTableRows& tableRows) const {
        {
            auto rowSet = db.Table<Schema::Tables>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::Tables::TabId>());
                tableRows.push_back(MakeTableRec<Schema::Tables>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedTables>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedTables::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedTables::LocalPathId>()
                );
                tableRows.push_back(MakeTableRec<Schema::MigratedTables>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TPathId, ui32, TString, NScheme::TTypeInfo, TString, ui32, ui64, ui64, ui32, ETableColumnDefaultKind, TString, bool, bool, bool> TColumnRec;
    typedef TDeque<TColumnRec> TColumnRows;

    template <typename SchemaTable, typename TRowSet>
    static TColumnRec MakeColumnRec(const TPathId& pathId, TRowSet& rowSet) {
        const auto typeId = static_cast<NScheme::TTypeId>(rowSet.template GetValue<typename SchemaTable::ColType>());
        NScheme::TTypeInfoMod typeInfoMod;

        if (const TString typeData = rowSet.template GetValueOrDefault<typename SchemaTable::ColTypeData>("")) {
            NKikimrProto::TTypeInfo protoType;
            Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(protoType, typeData));
            typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(typeId, &protoType);
        } else {
            // Decimal column was created before SchemaTable::ColTypeData was filled with decimal params
            // So, it's default
            if (typeId == NScheme::NTypeIds::Decimal) {
                typeInfoMod.TypeInfo = NScheme::TTypeInfo(NScheme::TDecimalType::Default());
            } else {
                typeInfoMod.TypeInfo = NScheme::TTypeInfo(typeId);
            }
        }

        return std::make_tuple(pathId,
            rowSet.template GetValue<typename SchemaTable::ColId>(),
            rowSet.template GetValue<typename SchemaTable::ColName>(),
            typeInfoMod.TypeInfo,
            typeInfoMod.TypeMod,
            rowSet.template GetValue<typename SchemaTable::ColKeyOrder>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::CreateVersion>(0),
            rowSet.template GetValueOrDefault<typename SchemaTable::DeleteVersion>(-1),
            rowSet.template GetValueOrDefault<typename SchemaTable::Family>(0),
            rowSet.template GetValue<typename SchemaTable::DefaultKind>(),
            rowSet.template GetValue<typename SchemaTable::DefaultValue>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::NotNull>(false),
            rowSet.template GetValueOrDefault<typename SchemaTable::IsBuildInProgress>(false),
            rowSet.template GetValueOrDefault<typename SchemaTable::SetNotNullInProgress>(false)
        );
    }

    bool LoadColumns(NIceDb::TNiceDb& db, TColumnRows& columnRows) const {
        {
            auto rowSet = db.Table<Schema::Columns>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::Columns::TabId>());
                columnRows.push_back(MakeColumnRec<Schema::Columns>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedColumns>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedColumns::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedColumns::LocalPathId>()
                );
                columnRows.push_back(MakeColumnRec<Schema::MigratedColumns>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    bool LoadColumnsAlters(NIceDb::TNiceDb& db, TColumnRows& columnRows) const {
        {
            auto rowSet = db.Table<Schema::ColumnAlters>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::ColumnAlters::TabId>());
                columnRows.push_back(MakeColumnRec<Schema::ColumnAlters>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedColumnAlters>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedColumnAlters::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedColumnAlters::LocalPathId>()
                );
                columnRows.push_back(MakeColumnRec<Schema::MigratedColumnAlters>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TPathId, ui64, TString, TShardIdx, ui64, ui64> TTablePartitionRec;
    typedef TDeque<TTablePartitionRec> TTablePartitionsRows;

    template <typename SchemaTable, typename TRowSet>
    static TTablePartitionRec MakeTablePartitionRec(const TPathId& pathId, const TShardIdx& shardIdx, TRowSet& rowSet) {
        return std::make_tuple(pathId,
            rowSet.template GetValue<typename SchemaTable::Id>(),
            rowSet.template GetValue<typename SchemaTable::RangeEnd>(),
            shardIdx,
            rowSet.template GetValueOrDefault<typename SchemaTable::LastCondErase>(0),
            rowSet.template GetValueOrDefault<typename SchemaTable::NextCondErase>(0)
        );
    }

    bool LoadTablePartitions(NIceDb::TNiceDb& db, TTablePartitionsRows& partitionsRows) const {
        {
            auto rowSet = db.Table<Schema::TablePartitions>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::TablePartitions::TabId>());
                const auto datashardIdx = Self->MakeLocalId(rowSet.GetValue<Schema::TablePartitions::DatashardIdx>());
                partitionsRows.push_back(MakeTablePartitionRec<Schema::TablePartitions>(pathId, datashardIdx, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedTablePartitions>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedTablePartitions::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedTablePartitions::LocalPathId>()
                );
                const auto datashardIdx = TShardIdx(
                    rowSet.GetValue<Schema::MigratedTablePartitions::OwnerShardIdx>(),
                    rowSet.GetValue<Schema::MigratedTablePartitions::LocalShardIdx>()
                );
                partitionsRows.push_back(MakeTablePartitionRec<Schema::MigratedTablePartitions>(pathId, datashardIdx, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        // We need to sort partitions by PathId/PartitionId due to incompatible change 1
        std::sort(partitionsRows.begin(), partitionsRows.end());

        return true;
    }

    typedef std::tuple<TShardIdx, TString> TTableShardPartitionConfigRec;
    typedef TDeque<TTableShardPartitionConfigRec> TTableShardPartitionConfigRows;

    template <typename SchemaTable, typename TRowSet>
    static TTableShardPartitionConfigRec MakeTableShardPartitionConfigRec(const TShardIdx& shardIdx, TRowSet& rowSet) {
        return std::make_tuple(shardIdx,
            rowSet.template GetValue<typename SchemaTable::PartitionConfig>()
        );
    }

    bool LoadTableShardPartitionConfigs(NIceDb::TNiceDb& db, TTableShardPartitionConfigRows& partitionsRows) const {
        {
            auto rowSet = db.Table<Schema::TableShardPartitionConfigs>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = Self->MakeLocalId(rowSet.GetValue<Schema::TableShardPartitionConfigs::ShardIdx>());
                partitionsRows.push_back(MakeTableShardPartitionConfigRec<Schema::TableShardPartitionConfigs>(shardIdx, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedTableShardPartitionConfigs>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = TShardIdx(
                    rowSet.GetValue<Schema::MigratedTableShardPartitionConfigs::OwnerShardIdx>(),
                    rowSet.GetValue<Schema::MigratedTableShardPartitionConfigs::LocalShardIdx>()
                );
                partitionsRows.push_back(MakeTableShardPartitionConfigRec<Schema::MigratedTableShardPartitionConfigs>(shardIdx, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TTxId, TPathId, ui64> TPublicationRec;
    typedef TDeque<TPublicationRec> TPublicationsRows;

    template <typename SchemaTable, typename TRowSet>
    static TPublicationRec MakePublicationRec(const TPathId& pathId, TRowSet& rowSet) {
        return std::make_tuple(
            rowSet.template GetValue<typename SchemaTable::TxId>(),
            pathId,
            rowSet.template GetValue<typename SchemaTable::Version>()
        );
    }

    bool LoadPublications(NIceDb::TNiceDb& db, TPublicationsRows& publicationsRows) const {
        {
            auto rowSet = db.Table<Schema::PublishingPaths>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::PublishingPaths::PathId>());
                publicationsRows.push_back(MakePublicationRec<Schema::PublishingPaths>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedPublishingPaths>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedPublishingPaths::PathOwnerId>(),
                    rowSet.GetValue<Schema::MigratedPublishingPaths::LocalPathId>()
                );
                publicationsRows.push_back(MakePublicationRec<Schema::MigratedPublishingPaths>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TShardIdx> TShardsToDeleteRec;
    typedef TDeque<TShardsToDeleteRec> TShardsToDeleteRows;

    bool LoadShardsToDelete(NIceDb::TNiceDb& db, TShardsToDeleteRows& shardsToDelete) const {
        {
            auto rowSet = db.Table<Schema::ShardsToDelete>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = Self->MakeLocalId(rowSet.GetValue<Schema::ShardsToDelete::ShardIdx>());
                shardsToDelete.emplace_back(shardIdx);

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedShardsToDelete>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = TShardIdx(
                    rowSet.GetValue<Schema::MigratedShardsToDelete::ShardOwnerId>(),
                    rowSet.GetValue<Schema::MigratedShardsToDelete::ShardLocalIdx>()
                );
                shardsToDelete.emplace_back(shardIdx);

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    bool LoadSystemShardsToDelete(NIceDb::TNiceDb& db, TShardsToDeleteRows& shardsToDelete) const {
        {
            auto rowSet = db.Table<Schema::SystemShardsToDelete>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = Self->MakeLocalId(rowSet.GetValue<Schema::SystemShardsToDelete::ShardIdx>());
                shardsToDelete.emplace_back(shardIdx);

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TOperationId, TShardIdx, TTxState::ETxState> TTxShardRec;
    typedef TVector<TTxShardRec> TTxShardsRows;

    template <typename SchemaTable, typename TRowSet>
    TTxShardRec MakeTxShardRec(const TOperationId& opId, TRowSet& rowSet) const {
        return MakeTxShardRec<SchemaTable>(opId,
            Self->MakeLocalId(rowSet.template GetValue<typename SchemaTable::ShardIdx>()), rowSet
        );
    }

    template <typename SchemaTable, typename TRowSet>
    static TTxShardRec MakeTxShardRec(const TOperationId& opId, const TShardIdx& shardIdx, TRowSet& rowSet) {
        return std::make_tuple(opId, shardIdx,
            static_cast<TTxState::ETxState>(rowSet.template GetValue<typename SchemaTable::Operation>())
        );
    }

    bool LoadTxShards(NIceDb::TNiceDb& db, TTxShardsRows& txShards) const {
        {
            auto rowset = db.Table<Schema::TxShards>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }
            while (!rowset.EndOfSet()) {
                const auto operationId = TOperationId(rowset.GetValue<Schema::TxShards::TxId>(), 0);
                txShards.push_back(MakeTxShardRec<Schema::TxShards>(operationId, rowset));

                if (!rowset.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowset = db.Table<Schema::TxShardsV2>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }
            while (!rowset.EndOfSet()) {
                const auto operationId = TOperationId(
                    rowset.GetValue<Schema::TxShardsV2::TxId>(),
                    rowset.GetValue<Schema::TxShardsV2::TxPartId>()
                );
                txShards.push_back(MakeTxShardRec<Schema::TxShardsV2>(operationId, rowset));

                if (!rowset.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowset = db.Table<Schema::MigratedTxShards>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }
            while (!rowset.EndOfSet()) {
                const auto operationId = TOperationId(
                    rowset.GetValue<Schema::MigratedTxShards::TxId>(),
                    rowset.GetValue<Schema::MigratedTxShards::TxPartId>()
                );
                const auto shardIdx = TShardIdx(
                    rowset.GetValue<Schema::MigratedTxShards::ShardOwnerId>(),
                    rowset.GetValue<Schema::MigratedTxShards::ShardLocalIdx>()
                );
                txShards.push_back(MakeTxShardRec<Schema::MigratedTxShards>(operationId, shardIdx, rowset));

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        Sort(txShards);
        auto last = Unique(txShards.begin(), txShards.end());
        txShards.erase(last, txShards.end());

        return true;
    }

    typedef std::tuple<TShardIdx, TTabletId, TPathId, TTxId, TTabletTypes::EType> TShardsRec;
    typedef TDeque<TShardsRec> TShardsRows;

    template <typename SchemaTable, typename TRowSet>
    static TShardsRec MakeShardsRec(const TShardIdx& shardIdx, const TPathId& pathId, TRowSet& rowSet) {
        return std::make_tuple(shardIdx,
            rowSet.template GetValue<typename SchemaTable::TabletId>(),
            pathId,
            rowSet.template GetValueOrDefault<typename SchemaTable::LastTxId>(InvalidTxId),
            rowSet.template GetValue<typename SchemaTable::TabletType>()
        );
    }

    bool LoadShards(NIceDb::TNiceDb& db, TShardsRows& shards) const {
        {
            auto rowSet = db.Table<Schema::Shards>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = Self->MakeLocalId(rowSet.GetValue<Schema::Shards::ShardIdx>());
                const auto pathId = TPathId(
                    rowSet.GetValueOrDefault<Schema::Shards::OwnerPathId>(Self->TabletID()),
                    rowSet.GetValue<Schema::Shards::PathId>()
                );
                shards.push_back(MakeShardsRec<Schema::Shards>(shardIdx, pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedShards>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = TShardIdx(
                    rowSet.GetValue<Schema::MigratedShards::OwnerShardId>(),
                    rowSet.GetValue<Schema::MigratedShards::LocalShardId>()
                );
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedShards::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedShards::LocalPathId>()
                );
                shards.push_back(MakeShardsRec<Schema::MigratedShards>(shardIdx, pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    bool LoadSharedShards(NIceDb::TNiceDb& db) const {
        auto rowSet = db.Table<Schema::SharedShards>().Range().Select();
        if (!rowSet.IsReady()) {
            return false;
        }
        while (!rowSet.EndOfSet()) {
            const auto shardIdx = Self->MakeLocalId(rowSet.GetValue<Schema::SharedShards::ShardIdx>());
            const auto pathId = TPathId(
                rowSet.GetValueOrDefault<Schema::SharedShards::OwnerPathId>(Self->TabletID()),
                rowSet.GetValue<Schema::SharedShards::LocalPathId>()
            );
            const auto currentTxId = TTxId(rowSet.GetValueOrDefault<Schema::SharedShards::LastTxId>(0));
            Self->SharedShards[shardIdx][pathId] = currentTxId;
            if (!rowSet.Next()) {
                return false;
            }
        }

        return true;
    }

    typedef std::tuple<TPathId, TString, TString, TString, TString, bool, TString, ui32, bool, bool, TString, TString, TString, TString, TMaybe<TString>> TBackupSettingsRec;
    typedef TDeque<TBackupSettingsRec> TBackupSettingsRows;

    template <typename SchemaTable, typename TRowSet>
    static TBackupSettingsRec MakeBackupSettingsRec(const TPathId& pathId, TRowSet& rowSet) {
        return std::make_tuple(pathId,
            rowSet.template GetValue<typename SchemaTable::TableName>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::YTSettings>(""),
            rowSet.template GetValueOrDefault<typename SchemaTable::S3Settings>(""),
            rowSet.template GetValueOrDefault<typename SchemaTable::ScanSettings>(""),
            rowSet.template GetValueOrDefault<typename SchemaTable::NeedToBill>(true),
            rowSet.template GetValueOrDefault<typename SchemaTable::TableDescription>(""),
            rowSet.template GetValueOrDefault<typename SchemaTable::NumberOfRetries>(0),
            rowSet.template GetValueOrDefault<typename SchemaTable::EnableChecksums>(false),
            rowSet.template GetValueOrDefault<typename SchemaTable::EnablePermissions>(false),
            rowSet.template GetValueOrDefault<typename SchemaTable::ChangefeedUnderlyingTopics>(""),
            rowSet.template GetValueOrDefault<typename SchemaTable::FSSettings>(""),
            rowSet.template GetValueOrDefault<typename SchemaTable::EncryptionSettings>(""),
            rowSet.template GetValueOrDefault<typename SchemaTable::Compression>(""),
            rowSet.template HaveValue<typename SchemaTable::IndexExportPrefixes>()
                ? TMaybe<TString>(rowSet.template GetValue<typename SchemaTable::IndexExportPrefixes>())
                : Nothing()
        );
    }

    bool LoadBackupSettings(NIceDb::TNiceDb& db, TBackupSettingsRows& settings) const {
        {
            auto rowSet = db.Table<Schema::BackupSettings>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::BackupSettings::PathId>());
                settings.push_back(MakeBackupSettingsRec<Schema::BackupSettings>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedBackupSettings>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedBackupSettings::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedBackupSettings::LocalPathId>()
                );
                settings.push_back(MakeBackupSettingsRec<Schema::MigratedBackupSettings>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    using TTableSchemeSnapshotRec = std::tuple<TPathId, TString, TString>;
    using TTableSchemeSnapshotRows = TDeque<TTableSchemeSnapshotRec>;

    bool LoadTableSchemeSnapshots(NIceDb::TNiceDb& db, TTableSchemeSnapshotRows& snapshots) const {
        auto rowSet = db.Table<Schema::TableSchemeSnapshots>().Range().Select();
        if (!rowSet.IsReady()) {
            return false;
        }

        while (!rowSet.EndOfSet()) {
            const TPathId pathId(
                rowSet.GetValue<Schema::TableSchemeSnapshots::OwnerPathId>(),
                rowSet.GetValue<Schema::TableSchemeSnapshots::LocalPathId>());

            snapshots.emplace_back(
                pathId,
                rowSet.GetValue<Schema::TableSchemeSnapshots::TableDescription>(),
                rowSet.GetValueOrDefault<Schema::TableSchemeSnapshots::ChangefeedUnderlyingTopics>(""));

            if (!rowSet.Next()) {
                return false;
            }
        }

        return true;
    }

    static bool HasValidSnapshotKeyColumns(const NKikimrSchemeOp::TTableDescription& table, bool skipBuildInProgress = false) {
        if (!table.KeyColumnNamesSize() || table.KeyColumnNamesSize() != table.KeyColumnIdsSize()) {
            return false;
        }

        THashMap<ui32, TStringBuf> keys;
        for (size_t i = 0; i < table.KeyColumnIdsSize(); ++i) {
            if (!keys.emplace(table.GetKeyColumnIds(i), table.GetKeyColumnNames(i)).second) {
                return false;
            }
        }

        for (const auto& column : table.GetColumns()) {
            const auto it = keys.find(column.GetId());
            if (it != keys.end()) {
                if (it->second != column.GetName() || (skipBuildInProgress && column.GetIsBuildInProgress())) {
                    return false;
                }
                keys.erase(it);
            }
        }
        return keys.empty();
    }

    static bool HasValidSnapshotAcl(const NKikimrSchemeOp::TDirEntry& entry) {
        NACLibProto::TACL acl;
        return acl.ParseFromString(entry.GetACL()) && acl.ParseFromString(entry.GetEffectiveACL());
    }

    static TString ValidateSnapshotRowTable(const NKikimrSchemeOp::TTableDescription& table) {
        // Split key conversion requires a type for every key column ID.
        if (!HasValidSnapshotKeyColumns(table)) {
            return "invalid primary key column IDs in row table description";
        }

        for (const auto& index : table.GetTableIndexes()) {
            if (index.GetType() == NKikimrSchemeOp::EIndexTypeInvalid) {
                return TStringBuilder() << "invalid type of index '" << index.GetName() << "'";
            }

            for (const auto& implTable : index.GetIndexImplTableDescriptions()) {
                // Global index settings convert split keys using DescribeTableResult, which skips building columns.
                if (implTable.SplitBoundarySize() && !HasValidSnapshotKeyColumns(implTable, /*skipBuildInProgress*/ true)) {
                    return TStringBuilder() << "invalid primary key column IDs in implementation table for index '" << index.GetName() << "'";
                }
            }
        }

        THashSet<TStringBuf> sequences;
        for (const auto& sequence : table.GetSequences()) {
            sequences.insert(sequence.GetName());
        }
        for (const auto& column : table.GetColumns()) {
            if (column.HasDefaultFromSequence() && !sequences.contains(column.GetDefaultFromSequence())) {
                return TStringBuilder() << "missing sequence '" << column.GetDefaultFromSequence()
                    << "' referenced by column '" << column.GetName() << "'";
            }
        }
        return {};
    }

    static TString ValidateTableSchemeSnapshot(const NKikimrSchemeOp::TPathDescription& description,
            const NKikimrSchemeOp::TChangefeedUnderlyingTopics& topics) {
        if (description.HasTable() && description.HasColumnTableDescription()) {
            return "contains both row and column table descriptions";
        }
        // ACL conversion constructs TACL with a fatal check on protobuf parsing.
        if (!HasValidSnapshotAcl(description.GetSelf())) {
            return "malformed table ACL";
        }
        for (const auto& topic : topics.GetChangefeedUnderlyingTopics()) {
            if (!HasValidSnapshotAcl(topic.GetSelf())) {
                return "malformed changefeed topic ACL";
            }
        }

        return description.HasTable() ? ValidateSnapshotRowTable(description.GetTable()) : TString{};
    }

    static TString ParseTableSchemeSnapshot(const TString& tableDesc, const TString& changefeedUnderlyingTopics,
            NKikimrSchemeOp::TPathDescription& description, NKikimrSchemeOp::TChangefeedUnderlyingTopics& topics) {
        if (!ParseTableSchemeSnapshotField(tableDesc, description)) {
            return "Cannot parse persisted table scheme snapshot";
        }
        if (changefeedUnderlyingTopics && !ParseTableSchemeSnapshotField(changefeedUnderlyingTopics, topics)) {
            return "Cannot parse changefeed topics in persisted table scheme snapshot";
        }
        if (auto error = ValidateTableSchemeSnapshot(description, topics)) {
            return TStringBuilder() << "Invalid persisted table scheme snapshot: " << error;
        }
        return {};
    }

    bool RestoreTableSchemeSnapshots(NIceDb::TNiceDb& db, const TActorContext& ctx, THashMap<TPathId, TString>& errors) {
        TTableSchemeSnapshotRows snapshots;
        if (!LoadTableSchemeSnapshots(db, snapshots)) {
            return false;
        }

        YDB_LOG_NOTICE_CTX(ctx, "TTxInit for TableSchemeSnapshots",
            {"read_records", snapshots.size()},
            {"schemeshard", Self->TabletID()},
        );

        for (const auto& [pathId, tableDesc, changefeedUnderlyingTopics] : snapshots) {
            if (!Self->Tables.contains(pathId) && !Self->ColumnTables.contains(pathId)) {
                // Old binaries may remove the private copy and leave its snapshot behind.
                Self->RemoveTableSchemeSnapshot(db, pathId);
                YDB_LOG_WARN_CTX(ctx, "Removed obsolete table scheme snapshot", {"pathId", pathId});
                continue;
            }

            NKikimrSchemeOp::TBackupTask snapshot;
            NKikimrSchemeOp::TChangefeedUnderlyingTopics topics;
            if (auto error = ParseTableSchemeSnapshot(tableDesc, changefeedUnderlyingTopics, *snapshot.MutableTable(), topics)) {
                errors.emplace(pathId, error);
                YDB_LOG_ERROR_CTX(ctx, "Cannot restore table scheme snapshot", {"pathId", pathId}, {"error", error});
                continue;
            }

            snapshot.MutableChangefeedUnderlyingTopics()->Swap(topics.MutableChangefeedUnderlyingTopics());
            Self->TableSchemeSnapshots.emplace(pathId, std::move(snapshot));

            YDB_LOG_DEBUG_CTX(ctx, "Loaded table scheme snapshot", {"pathId", pathId});
        }

        return true;
    }

    void MarkExportsWithSnapshotErrors(const THashMap<TPathId, TString>& errors) {
        if (errors.empty()) {
            return;
        }

        THashMap<TPathId, TExportInfo::TPtr> exportsByPath;
        for (const auto& [id, exportInfo] : Self->Exports) {
            if (exportInfo->IsPreparing() || (exportInfo->IsWorking() && !AllOf(exportInfo->Items, &TExportInfo::TItem::IsDone))) {
                exportsByPath.emplace(exportInfo->ExportPathId, exportInfo);
            }
        }

        for (const auto& [pathId, error] : errors) {
            auto currentPathId = pathId;
            while (currentPathId) {
                if (auto* exportInfo = exportsByPath.FindPtr(currentPathId)) {
                    (*exportInfo)->RecoveryError = TStringBuilder() << error << ": " << pathId;
                    break;
                }

                const auto* path = Self->PathsById.FindPtr(currentPathId);
                if (!path || (*path)->ParentPathId == currentPathId) {
                    break;
                }

                currentPathId = (*path)->ParentPathId;
            }
        }
    }

    typedef std::tuple<TPathId, TTxId, ui64, ui32, ui32, ui64, ui64, ui8, TString>
        TCompletedBackupRestoreRec;
    typedef TDeque<TCompletedBackupRestoreRec> TCompletedBackupRestoreRows;

    template <typename SchemaTable, typename TRowSet>
    static TCompletedBackupRestoreRec MakeCompletedBackupRestoreRec(const TPathId& pathId, TRowSet& rowSet) {
        return std::make_tuple(pathId,
            rowSet.template GetValue<typename SchemaTable::TxId>(),
            rowSet.template GetValue<typename SchemaTable::DateTimeOfCompletion>(),
            rowSet.template GetValue<typename SchemaTable::SuccessShardCount>(),
            rowSet.template GetValue<typename SchemaTable::TotalShardCount>(),
            rowSet.template GetValue<typename SchemaTable::StartTime>(),
            rowSet.template GetValue<typename SchemaTable::DataTotalSize>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::Kind>(0),
            rowSet.template GetValueOrDefault<typename SchemaTable::TableDigest>()
        );
    }

    bool LoadBackupRestoreHistory(NIceDb::TNiceDb& db, TCompletedBackupRestoreRows& history) const {
        {
            auto rowSet = db.Table<Schema::CompletedBackups>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::CompletedBackups::PathId>());
                history.push_back(MakeCompletedBackupRestoreRec<Schema::CompletedBackups>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedCompletedBackups>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedCompletedBackups::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedCompletedBackups::LocalPathId>()
                );
                history.push_back(MakeCompletedBackupRestoreRec<Schema::MigratedCompletedBackups>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TTxId, TShardIdx, bool, TString, ui64, ui64, TString> TShardBackupStatusRec;
    typedef TDeque<TShardBackupStatusRec> TShardBackupStatusRows;

    template <typename SchemaTable, typename TRowSet>
    static TShardBackupStatusRec MakeShardBackupStatusRec(const TShardIdx& shardIdx, TRowSet& rowSet) {
        return std::make_tuple(
            rowSet.template GetValue<typename SchemaTable::TxId>(),
            shardIdx, false,
            rowSet.template GetValue<typename SchemaTable::Explain>(),
            0, 0, TString()
        );
    }

    template <typename T, typename U, typename V>
    bool LoadBackupStatusesImpl(TShardBackupStatusRows& statuses,
            T& byShardBackupStatus, U& byMigratedShardBackupStatus, V& byTxShardStatus) const
    {
        {
            T& rowSet = byShardBackupStatus;
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = Self->MakeLocalId(rowSet.template GetValue<Schema::ShardBackupStatus::ShardIdx>());
                statuses.push_back(MakeShardBackupStatusRec<Schema::ShardBackupStatus>(shardIdx, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            U& rowSet = byMigratedShardBackupStatus;
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = TShardIdx(
                    rowSet.template GetValue<Schema::MigratedShardBackupStatus::OwnerShardId>(),
                    rowSet.template GetValue<Schema::MigratedShardBackupStatus::LocalShardId>()
                );
                statuses.push_back(MakeShardBackupStatusRec<Schema::MigratedShardBackupStatus>(shardIdx, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            V& rowSet = byTxShardStatus;
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                auto txId = rowSet.template GetValue<Schema::TxShardStatus::TxId>();
                auto shardIdx = TShardIdx(
                    rowSet.template GetValue<Schema::TxShardStatus::OwnerShardId>(),
                    rowSet.template GetValue<Schema::TxShardStatus::LocalShardId>()
                );
                auto success = rowSet.template GetValue<Schema::TxShardStatus::Success>();
                auto error = rowSet.template GetValue<Schema::TxShardStatus::Error>();
                auto bytes = rowSet.template GetValue<Schema::TxShardStatus::BytesProcessed>();
                auto rows = rowSet.template GetValue<Schema::TxShardStatus::RowsProcessed>();
                auto digest =
                    rowSet.template GetValueOrDefault<Schema::TxShardStatus::DataDigest>();

                statuses.emplace_back(txId, shardIdx, success, std::move(error), bytes, rows, std::move(digest));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    bool LoadBackupStatuses(NIceDb::TNiceDb& db, TShardBackupStatusRows& statuses) const {
        auto byShardBackupStatus = db.Table<Schema::ShardBackupStatus>().Range().Select();
        auto byMigratedShardBackupStatus = db.Table<Schema::MigratedShardBackupStatus>().Range().Select();
        auto byTxShardStatus = db.Table<Schema::TxShardStatus>().Range().Select();

        return LoadBackupStatusesImpl(statuses, byShardBackupStatus, byMigratedShardBackupStatus, byTxShardStatus);
    }

    typedef std::tuple<TPathId, ui64, NKikimrSchemeOp::EIndexType, NKikimrSchemeOp::EIndexState, TString> TTableIndexRec;
    typedef TDeque<TTableIndexRec> TTableIndexRows;

    bool LoadTableIndexes(NIceDb::TNiceDb& db, TTableIndexRows& tableIndexes) const {
        {
            auto rowSet = db.Table<Schema::TableIndex>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(TLocalPathId(rowSet.GetValue<Schema::TableIndex::PathId>()));
                tableIndexes.emplace_back(
                    pathId,
                    rowSet.GetValue<Schema::TableIndex::AlterVersion>(),
                    rowSet.GetValue<Schema::TableIndex::IndexType>(),
                    rowSet.GetValue<Schema::TableIndex::State>(),
                    rowSet.GetValue<Schema::TableIndex::Description>()
                );

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedTableIndex>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    TOwnerId(rowSet.GetValue<Schema::MigratedTableIndex::OwnerPathId>()),
                    TLocalPathId(rowSet.GetValue<Schema::MigratedTableIndex::LocalPathId>())
                );
                tableIndexes.emplace_back(
                    pathId,
                    rowSet.GetValue<Schema::MigratedTableIndex::AlterVersion>(),
                    rowSet.GetValue<Schema::MigratedTableIndex::IndexType>(),
                    rowSet.GetValue<Schema::MigratedTableIndex::State>(),
                    TString{}
                );

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TPathId, ui64, TString> TTableIndexColRec;
    typedef TDeque<TTableIndexColRec> TTableIndexKeyRows;
    typedef TDeque<TTableIndexColRec> TTableIndexDataRows;

    template <typename SchemaTable, typename TRowSet>
    static TTableIndexColRec MakeTableIndexColRec(const TPathId& pathId, TRowSet& rowSet) {
        return std::make_tuple(pathId,
            rowSet.template GetValue<typename SchemaTable::KeyId>(),
            rowSet.template GetValue<typename SchemaTable::KeyName>()
        );
    }

    bool LoadTableIndexKeys(NIceDb::TNiceDb& db, TTableIndexKeyRows& tableIndexKeys) const {
        {
            auto rowSet = db.Table<Schema::TableIndexKeys>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(TLocalPathId(rowSet.GetValue<Schema::TableIndexKeys::PathId>()));
                tableIndexKeys.push_back(MakeTableIndexColRec<Schema::TableIndexKeys>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedTableIndexKeys>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedTableIndexKeys::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedTableIndexKeys::LocalPathId>()
                );
                tableIndexKeys.push_back(MakeTableIndexColRec<Schema::MigratedTableIndexKeys>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    bool LoadTableIndexDataColumns(NIceDb::TNiceDb& db, TTableIndexDataRows& tableIndexData) const {
        auto rowSet = db.Table<Schema::TableIndexDataColumns>().Range().Select();
        if (!rowSet.IsReady()) {
            return false;
        }
        while (!rowSet.EndOfSet()) {
            const auto pathId = TPathId(
                rowSet.GetValue<Schema::TableIndexDataColumns::PathOwnerId>(),
                rowSet.GetValue<Schema::TableIndexDataColumns::PathLocalId>()
            );
            auto id = rowSet.GetValue<Schema::TableIndexDataColumns::DataColumnId>();
            auto name = rowSet.GetValue<Schema::TableIndexDataColumns::DataColumnName>();
            tableIndexData.emplace_back(pathId, id, name);

            if (!rowSet.Next()) {
                return false;
            }
        }

        return true;
    }

    typedef std::tuple<TShardIdx, ui32, TString, TString> TChannelBindingRec;
    typedef TDeque<TChannelBindingRec> TChannelBindingRows;

    template <typename SchemaTable, typename TRowSet>
    static TChannelBindingRec MakeChannelBindingRec(const TShardIdx& shardIdx, TRowSet& rowSet) {
        return std::make_tuple(shardIdx,
            rowSet.template GetValue<typename SchemaTable::ChannelId>(),
            rowSet.template GetValue<typename SchemaTable::Binding>(),
            rowSet.template GetValue<typename SchemaTable::PoolName>()
        );
    }

    bool LoadChannelBindings(NIceDb::TNiceDb& db, TChannelBindingRows& channeldBindings) const {
        {
            auto rowSet = db.Table<Schema::ChannelsBinding>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = Self->MakeLocalId(rowSet.GetValue<Schema::ChannelsBinding::ShardId>());
                channeldBindings.push_back(MakeChannelBindingRec<Schema::ChannelsBinding>(shardIdx, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedChannelsBinding>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto shardIdx = TShardIdx(
                    rowSet.GetValue<Schema::MigratedChannelsBinding::OwnerShardId>(),
                    rowSet.GetValue<Schema::MigratedChannelsBinding::LocalShardId>()
                );
                channeldBindings.push_back(MakeChannelBindingRec<Schema::MigratedChannelsBinding>(shardIdx, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TPathId, TString, ui64> TKesusInfosRec;
    typedef TDeque<TKesusInfosRec> TKesusInfosRows;

    template <typename SchemaTable, typename TRowSet>
    static TKesusInfosRec MakeKesusInfosRec(const TPathId& pathId, TRowSet& rowSet) {
        return std::make_tuple(pathId,
            rowSet.template GetValue<typename SchemaTable::Config>(),
            rowSet.template GetValueOrDefault<typename SchemaTable::Version>()
        );
    }

    bool LoadKesusInfos(NIceDb::TNiceDb& db, TKesusInfosRows& kesusInfosData) const {
        {
            auto rowSet = db.Table<Schema::KesusInfos>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::KesusInfos::PathId>());
                kesusInfosData.push_back(MakeKesusInfosRec<Schema::KesusInfos>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedKesusInfos>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedKesusInfos::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedKesusInfos::LocalPathId>()
                );
                kesusInfosData.push_back(MakeKesusInfosRec<Schema::MigratedKesusInfos>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    typedef std::tuple<TPathId, TString, ui64> TKesusAlterRec;
    typedef TDeque<TKesusAlterRec> TKesusAlterRows;

    bool LoadKesusAlters(NIceDb::TNiceDb& db, TKesusAlterRows& kesusAlterData) const {
        {
            auto rowSet = db.Table<Schema::KesusAlters>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = Self->MakeLocalId(rowSet.GetValue<Schema::KesusAlters::PathId>());
                kesusAlterData.push_back(MakeKesusInfosRec<Schema::KesusAlters>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowSet = db.Table<Schema::MigratedKesusAlters>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }
            while (!rowSet.EndOfSet()) {
                const auto pathId = TPathId(
                    rowSet.GetValue<Schema::MigratedKesusAlters::OwnerPathId>(),
                    rowSet.GetValue<Schema::MigratedKesusAlters::LocalPathId>()
                );
                kesusAlterData.push_back(MakeKesusInfosRec<Schema::MigratedKesusAlters>(pathId, rowSet));

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        return true;
    }

    template <typename PersistentTable, typename TRowSet>
    TSchemeLimits LoadSchemeLimitsImpl(const TSchemeLimits& defaults, TRowSet& rowSet) {
        return TSchemeLimits {
            .MaxDepth = rowSet.template GetValueOrDefault<typename PersistentTable::DepthLimit>(defaults.MaxDepth),
            .MaxPaths = rowSet.template GetValueOrDefault<typename PersistentTable::PathsLimit>(defaults.MaxPaths),
            .MaxChildrenInDir = rowSet.template GetValueOrDefault<typename PersistentTable::ChildrenLimit>(defaults.MaxChildrenInDir),
            .MaxAclBytesSize = rowSet.template GetValueOrDefault<typename PersistentTable::AclByteSizeLimit>(defaults.MaxAclBytesSize),
            .MaxPathElementLength = rowSet.template GetValueOrDefault<typename PersistentTable::PathElementLength>(defaults.MaxPathElementLength),
            .ExtraPathSymbolsAllowed = rowSet.template GetValueOrDefault<typename PersistentTable::ExtraPathSymbolsAllowed>(defaults.ExtraPathSymbolsAllowed),
            .MaxTableColumns = rowSet.template GetValueOrDefault<typename PersistentTable::TableColumnsLimit>(defaults.MaxTableColumns),
            .MaxColumnTableColumns = rowSet.template GetValueOrDefault<typename PersistentTable::ColumnTableColumnsLimit>(defaults.MaxColumnTableColumns),
            .MaxTableColumnNameLength = rowSet.template GetValueOrDefault<typename PersistentTable::TableColumnNameLengthLimit>(defaults.MaxTableColumnNameLength),
            .MaxTableKeyColumns = rowSet.template GetValueOrDefault<typename PersistentTable::TableKeyColumnsLimit>(defaults.MaxTableKeyColumns),
            .MaxTableIndices = rowSet.template GetValueOrDefault<typename PersistentTable::TableIndicesLimit>(defaults.MaxTableIndices),
            .MaxTableCdcStreams = rowSet.template GetValueOrDefault<typename PersistentTable::TableCdcStreamsLimit>(defaults.MaxTableCdcStreams),
            .MaxTiers = rowSet.template GetValueOrDefault<typename PersistentTable::TiersLimit>(defaults.MaxTiers),
            .MaxShards = rowSet.template GetValueOrDefault<typename PersistentTable::ShardsLimit>(defaults.MaxShards),
            .MaxShardsInPath = rowSet.template GetValueOrDefault<typename PersistentTable::PathShardsLimit>(defaults.MaxShardsInPath),
            .MaxConsistentCopyTargets = rowSet.template GetValueOrDefault<typename PersistentTable::ConsistentCopyingTargetsLimit>(defaults.MaxConsistentCopyTargets),
            .MaxPQPartitions = rowSet.template GetValueOrDefault<typename PersistentTable::PQPartitionsLimit>(defaults.MaxPQPartitions),
            .MaxExports = rowSet.template GetValueOrDefault<typename PersistentTable::ExportsLimit>(defaults.MaxExports),
            .MaxImports = rowSet.template GetValueOrDefault<typename PersistentTable::ImportsLimit>(defaults.MaxImports),
        };
    }

    template <typename TRowSet>
    TSchemeLimits LoadSchemeLimits(const TSchemeLimits& defaults, TRowSet& rowSet) {
        return LoadSchemeLimitsImpl<Schema::SubDomains>(defaults, rowSet);
    }

    template <typename TRowSet>
    TSchemeLimits LoadSchemeLimitsAlter(const TSchemeLimits& defaults, TRowSet& rowSet) {
        return LoadSchemeLimitsImpl<Schema::SubDomainsAlterData>(defaults, rowSet);
    }

    bool ReadEverything(TTransactionContext& txc, const TActorContext& ctx) {
        const TOwnerId selfId = Self->TabletID();

        Self->Clear();

        NIceDb::TNiceDb db(txc.DB);
        if (!db.Precharge<Schema>()) {
            return false;
        }

#define RETURN_IF_NO_PRECHARGED(readIsOk) \
        if (!readIsOk) { \
            return false;\
        }

        RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_MaxIncompatibleChange, Self->MaxIncompatibleChange));
        if (Self->MaxIncompatibleChange > Schema::MaxIncompatibleChangeSupported) {
            YDB_LOG_ERROR_CTX(ctx, "TTxInit: unsupported changes detected, restarting",
                {"MaxIncompatibleChange", Self->MaxIncompatibleChange},
                {"MaxIncompatibleChangeSupported", Schema::MaxIncompatibleChangeSupported},
            );
            Self->BreakTabletAndRestart(ctx);
            Broken = true;
            return true;
        }

        {
            ui64 initStateVal = (ui64)TTenantInitState::InvalidState;
            RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_TenantInitState, initStateVal, (ui64)TTenantInitState::InvalidState));
            Self->InitState = TTenantInitState::EInitState(initStateVal);
        }

        RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_NextPathId, Self->NextLocalPathId));
        RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_NextShardIdx, Self->NextLocalShardIdx));
        RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_DatabaseSchemaVersion, Self->DatabaseSchemaVersion));

        {
            ui64 isReadOnlyModeVal = 0;
            RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_IsReadOnlyMode, isReadOnlyModeVal));
            Self->IsReadOnlyMode = isReadOnlyModeVal;
        }

        if (!Self->IsDomainSchemeShard) {
            ui64 parentDomainSchemeShard = 0;
            RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_ParentDomainSchemeShard, parentDomainSchemeShard));

            ui64 parentDomainPathId = 0;
            RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_ParentDomainPathId, parentDomainPathId));

            Self->ParentDomainId = TPathId(parentDomainSchemeShard, parentDomainPathId);

            RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_ParentDomainOwner, Self->ParentDomainOwner));
            RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_ParentDomainEffectiveACL, Self->ParentDomainEffectiveACL));
            RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_ParentDomainEffectiveACLVersion, Self->ParentDomainEffectiveACLVersion));

            Self->ParentDomainCachedEffectiveACL.Init(Self->ParentDomainEffectiveACL);
        } else {
            Self->ParentDomainId = Self->RootPathId();
        }

        {
            ui64 secondsSinceEpoch = 0;
            RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_ServerlessStorageLastBillTime, secondsSinceEpoch));
            Self->ServerlessStorageLastBillTime = TInstant::Seconds(secondsSinceEpoch);
        }

        {
            ui64 sweepStatusVal = 0;
            RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_TablePartitionsFormatSweepStatus, sweepStatusVal));
            switch (sweepStatusVal) {
                case 1:
                    Self->TablePartitionsFormatSweep.Status = TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Running;
                    break;
                case 2:
                    Self->TablePartitionsFormatSweep.Status = TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Paused;
                    break;
                default:
                    Self->TablePartitionsFormatSweep.Status = TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Idle;
                    break;
            }
        }

        if (Self->TablePartitionsFormatSweep.Status != TSchemeShard::TTablePartitionsFormatSweepState::EStatus::Idle) {
            ui64 sweepTargetVal = 0;
            RETURN_IF_NO_PRECHARGED(Self->ReadSysValue(db, Schema::SysParam_TablePartitionsFormatSweepTarget, sweepTargetVal));
            Self->TablePartitionsFormatSweep.TargetIsShardIdx = (sweepTargetVal != 0);
        }

#undef RETURN_IF_NO_PRECHARGED

        if (!Self->IsSchemeShardConfigured()) {
            YDB_LOG_NOTICE_CTX(ctx, "TTxInit: schemeshard hasn't been configured yet",
                {"state", (ui64)Self->InitState},
                {"schemeshard", Self->TabletID()},
            );
            return true;
        }

        // Read reversed migrations
        {
            auto attrsRowset = db.Table<Schema::RevertedMigrations>().Range().Select();
            if (!attrsRowset.IsReady()) {
                return false;
            }

            while (!attrsRowset.EndOfSet()) {
                TLocalPathId localPathId = attrsRowset.GetValue<Schema::RevertedMigrations::LocalPathId>();
                TPathId pathId = Self->MakeLocalId(localPathId);
                TTabletId abandonedSchemeShardID = attrsRowset.GetValue<Schema::RevertedMigrations::SchemeShardId>();

                Self->RevertedMigrations[pathId].push_back(abandonedSchemeShardID);

                if (!attrsRowset.Next()) {
                    return false;
                }
            }
        }

        // Read paths
        {

            TPathRows pathRows;
            if (!LoadPaths(db, pathRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for Paths",
                {"read_records", pathRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            if (pathRows) {
                // read Root
                TPathElement::TPtr rootPath = MakePathElement(pathRows.front());
                Y_ABORT_UNLESS(rootPath->PathId == Self->RootPathId());
                Y_ABORT_UNLESS(rootPath->ParentPathId == Self->RootPathId());
                Y_ABORT_UNLESS(rootPath->DomainPathId == Self->RootPathId());

                Y_ABORT_UNLESS(!IsStartWithSlash(rootPath->Name));
                Self->RootPathElements = SplitPath(rootPath->Name);

                Y_ABORT_UNLESS(!rootPath->StepDropped);
                Self->PathsById[rootPath->PathId] = rootPath;

                pathRows.pop_front();
            }

            Y_DEBUG_ABORT_UNLESS(IsSorted(pathRows.begin(), pathRows.end()));

            for (auto& rec: pathRows) {
                if (Self->TolerateOrphanedPaths) {
                    const TPathId pathId = std::get<0>(rec);
                    const TPathId parentPathId = std::get<1>(rec);
                    if (pathId != Self->RootPathId() && !Self->PathsById.contains(parentPathId)) {
                        YDB_LOG_ERROR_CTX(ctx, "TTxInit: parent path row is missing from the local database, synthesizing an in-memory dropped placeholder parent",
                            {"pathId", pathId},
                            {"parentPathId", parentPathId},
                        );
                        TPathElement::TPtr placeholder = new TPathElement(
                            parentPathId, Self->RootPathId(), Self->RootPathId(),
                            TStringBuilder() << "__orphan_placeholder_"
                                << parentPathId.OwnerId << "_" << parentPathId.LocalPathId,
                            TString());
                        placeholder->PathType = TPathElement::EPathType::EPathTypeDir;
                        placeholder->StepCreated = TStepId(1);
                        placeholder->CreateTxId = TTxId(1);
                        placeholder->SetDropped(TStepId(1), TTxId(1));
                        placeholder->IsOrphanPlaceholder = true;
                        Self->PathsById[parentPathId] = placeholder;
                        Self->HasOrphanPlaceholders = true;
                    }
                }

                TPathElement::TPtr path = MakePathElement(rec);

                Y_ABORT_UNLESS(path->PathId != Self->RootPathId());

                Y_VERIFY_S(!Self->PathsById.contains(path->PathId), "Path already exists"
                               << ", pathId: " << path->PathId);

                TPathElement::TPtr parent = Self->PathsById.at(path->ParentPathId);
                Self->IncrementPathDbRefCount(path->ParentPathId, "child path row");
                path->ParentRefHeld = true;
                parent->AllChildrenCount++;

                if (path->TempDirOwnerActorId) {
                    const TActorId& tempDirOwnerActorId = path->TempDirOwnerActorId;

                    auto& TempDirsByOwner = Self->TempDirsState.TempDirsByOwner;
                    auto& nodeStates = Self->TempDirsState.NodeStates;

                    auto it = TempDirsByOwner.find(tempDirOwnerActorId);
                    const auto nodeId = tempDirOwnerActorId.NodeId();

                    auto itNodeStates = nodeStates.find(nodeId);
                    if (itNodeStates == nodeStates.end()) {
                        auto& nodeState = nodeStates[nodeId];
                        nodeState.Owners.insert(tempDirOwnerActorId);
                        nodeState.RetryState.CurrentDelay =
                            TDuration::MilliSeconds(Self->BackgroundCleaningRetrySettings.GetStartDelayMs());
                    } else {
                        itNodeStates->second.Owners.insert(tempDirOwnerActorId);
                    }

                    if (it == TempDirsByOwner.end()) {
                        auto& currentTempTables = TempDirsByOwner[tempDirOwnerActorId];
                        currentTempTables.insert(path->PathId);
                    } else {
                        it->second.insert(path->PathId);
                    }
                }

                Self->AttachChild(path);
                Self->PathsById[path->PathId] = path;
            }
        }

        // Read user attrs
        {
            TUserAttrsRows userAttrsRows;
            if (!LoadUserAttrs(db, userAttrsRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for UserAttributes",
                {"read_records", userAttrsRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (auto& rec: userAttrsRows) {
                TPathId pathId = std::get<0>(rec);
                TString name = std::get<1>(rec);
                TString value = std::get<2>(rec);

                Y_VERIFY_S(Self->PathsById.contains(pathId), "Unknown pathId: " << pathId);
                auto pathElem = Self->PathsById.at(pathId);

                Y_ABORT_UNLESS(pathElem->UserAttrs);
                Y_ABORT_UNLESS(pathElem->UserAttrs->AlterVersion > 0);
                pathElem->UserAttrs->Set(name, value);
            }
        }

        // Read user attrs alter data
        {
            TUserAttrsRows userAttrsRows;
            if (!LoadUserAttrsAlterData(db, userAttrsRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for UserAttributesAlterData",
                {"read_records", userAttrsRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (auto& rec: userAttrsRows) {
                TPathId pathId = std::get<0>(rec);
                TString name = std::get<1>(rec);
                TString value = std::get<2>(rec);

                Y_VERIFY_S(Self->PathsById.contains(pathId), "Unknown pathId: " << pathId);
                auto pathElem = Self->PathsById.at(pathId);

                Y_ABORT_UNLESS(pathElem->UserAttrs);
                if (pathElem->UserAttrs->AlterData == nullptr) {
                    pathElem->UserAttrs->AlterData = new TUserAttributes(pathElem->UserAttrs->AlterVersion + 1);
                }

                pathElem->UserAttrs->AlterData->Set(name, value);
            }
        }

        // Read SubDomains
        {
            TSchemeLimits rootLimits = TSchemeShard::DefaultLimits;

            if (Self->PathsById.contains(Self->RootPathId()) && Self->IsDomainSchemeShard) {
                auto row = db.Table<Schema::SubDomains>().Key(Self->RootPathId().LocalPathId).Select();

                if (!row.IsReady())
                    return false;

                ui64 version = 0;

                if (row.IsValid()) {
                    version = row.GetValue<Schema::SubDomains::AlterVersion>();
                    rootLimits.MaxPaths = rootLimits.MaxPathsCompat;
                    rootLimits = LoadSchemeLimits(rootLimits, row);
                }

                TSubDomainInfo::TPtr rootDomainInfo = new TSubDomainInfo(version, Self->RootPathId());
                rootDomainInfo->SetSchemeLimits(rootLimits, Self);
                rootDomainInfo->SetSecurityStateVersion(row.GetValueOrDefault<Schema::SubDomains::SecurityStateVersion>());

                if (row.IsValid()) {
                    // storage space state is reported by BS_CONTROLLER and must survive restarts, the root domain too
                    rootDomainInfo->SetDomainStateVersion(row.GetValueOrDefault<Schema::SubDomains::StateVersion>(0));
                    rootDomainInfo->SetStorageSpaceState(
                        row.GetValueOrDefault<Schema::SubDomains::StorageSpaceExhausted>(false),
                        row.GetValueOrDefault<Schema::SubDomains::SeparateStorageSpaceErrors>(false));
                    if (rootDomainInfo->GetStorageSpaceExhausted()) {
                        Self->ChangeSimpleCounter(COUNTER_STORAGE_SPACE_EXHAUSTED, +1);
                    }
                }

                rootDomainInfo->InitializeAsGlobal(Self->CreateRootProcessingParams(ctx));

                Self->SubDomains.Set(Self->RootPathId(), rootDomainInfo);
            }

            auto rowset = db.Table<Schema::SubDomains>().Range().Select();
            if (!rowset.IsReady())
                return false;
            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::SubDomains::PathId>();
                TPathId pathId(selfId, localPathId);

                Y_VERIFY_S(Self->PathsById.contains(pathId), "Path doesn't exist, pathId: " << pathId);

                TPathElement::TPtr path = Self->PathsById.at(pathId);
                Y_VERIFY_S(path->IsDomainRoot(), "Path is not a domain, pathId: " << pathId);

                if (!path->IsRoot() || !Self->IsDomainSchemeShard) {
                    Y_ABORT_UNLESS(!Self->SubDomains.contains(pathId));

                    ui64 alterVersion = rowset.GetValue<Schema::SubDomains::AlterVersion>();
                    ui64 planResolution = rowset.GetValue<Schema::SubDomains::PlanResolution>();
                    ui32 timeCastBuckets = rowset.GetValue<Schema::SubDomains::TimeCastBuckets>();
                    TPathId resourcesDomainId = TPathId(
                        rowset.GetValue<Schema::SubDomains::ResourcesDomainOwnerPathId>(),
                        rowset.GetValue<Schema::SubDomains::ResourcesDomainLocalPathId>());
                    TSubDomainInfo::TPtr domainInfo = new TSubDomainInfo(
                        alterVersion,
                        planResolution,
                        timeCastBuckets,
                        resourcesDomainId);
                    Self->SubDomains.Set(pathId, domainInfo);

                    TTabletId sharedHiveId = rowset.GetValue<Schema::SubDomains::SharedHiveId>();
                    domainInfo->SetSharedHive(sharedHiveId);

                    domainInfo->SetSchemeLimits(LoadSchemeLimits(rootLimits, rowset), !Self->IsDomainSchemeShard ? Self : nullptr);

                    if (rowset.HaveValue<Schema::SubDomains::DeclaredSchemeQuotas>()) {
                        NKikimrSubDomains::TSchemeQuotas declaredSchemeQuotas;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(declaredSchemeQuotas, rowset.GetValue<Schema::SubDomains::DeclaredSchemeQuotas>()));
                        domainInfo->SetDeclaredSchemeQuotas(declaredSchemeQuotas);
                    }

                    if (rowset.HaveValue<Schema::SubDomains::DatabaseQuotas>()) {
                        Ydb::Cms::DatabaseQuotas databaseQuotas;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(databaseQuotas, rowset.GetValue<Schema::SubDomains::DatabaseQuotas>()));
                        domainInfo->SetDatabaseQuotas(databaseQuotas, Self);
                    }

                    domainInfo->SetDomainStateVersion(rowset.GetValueOrDefault<Schema::SubDomains::StateVersion>(0));
                    domainInfo->SetSecurityStateVersion(rowset.GetValueOrDefault<Schema::SubDomains::SecurityStateVersion>());
                    domainInfo->SetDiskQuotaExceeded(rowset.GetValueOrDefault<Schema::SubDomains::DiskQuotaExceeded>(false));
                    if (domainInfo->GetDiskQuotaExceeded()) {
                        Self->ChangeSimpleCounter(COUNTER_DISK_SPACE_QUOTA_EXCEEDED, +1);
                    }
                    domainInfo->SetSmallBlobsQuotaExceeded(rowset.GetValueOrDefault<Schema::SubDomains::SmallBlobsQuotaExceeded>(false));
                    if (domainInfo->GetSmallBlobsQuotaExceeded()) {
                        Self->ChangeSimpleCounter(COUNTER_SMALL_BLOBS_QUOTA_EXCEEDED, +1);
                    }
                    domainInfo->SetStorageSpaceState(
                        rowset.GetValueOrDefault<Schema::SubDomains::StorageSpaceExhausted>(false),
                        rowset.GetValueOrDefault<Schema::SubDomains::SeparateStorageSpaceErrors>(false));
                    if (domainInfo->GetStorageSpaceExhausted()) {
                        Self->ChangeSimpleCounter(COUNTER_STORAGE_SPACE_EXHAUSTED, +1);
                    }

                    if (rowset.HaveValue<Schema::SubDomains::AuditSettings>()) {
                        NKikimrSubDomains::TAuditSettings value;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(value, rowset.GetValue<Schema::SubDomains::AuditSettings>()));
                        domainInfo->SetAuditSettings(value);
                    }

                    if (rowset.HaveValue<Schema::SubDomains::ServerlessComputeResourcesMode>()) {
                        domainInfo->SetServerlessComputeResourcesMode(
                            rowset.GetValue<Schema::SubDomains::ServerlessComputeResourcesMode>()
                        );
                    } else if (Self->IsServerlessDomain(domainInfo) || Self->IsServerlessDomainGlobal(pathId, domainInfo)) {
                        domainInfo->SetServerlessComputeResourcesMode(
                            NKikimrSubDomains::EServerlessComputeResourcesModeShared
                        );
                    }

                    domainInfo->SetTablesMetricsLevel(
                        rowset.GetValueOrDefault<Schema::SubDomains::TablesMetricsLevel>(
                            NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelUnspecified
                        )
                    );
                }

                if (!rowset.Next())
                    return false;
            }

            // Read SubDomainsAlterData
            {
                auto rowset = db.Table<Schema::SubDomainsAlterData>().Range().Select();
                if (!rowset.IsReady())
                    return false;
                while (!rowset.EndOfSet()) {
                    TLocalPathId localPathId = rowset.GetValue<Schema::SubDomainsAlterData::PathId>();
                    TPathId pathId(selfId, localPathId);

                    ui64 alterVersion = rowset.GetValue<Schema::SubDomainsAlterData::AlterVersion>();
                    ui64 planResolution = rowset.GetValue<Schema::SubDomainsAlterData::PlanResolution>();
                    ui32 timeCastBuckets = rowset.GetValue<Schema::SubDomainsAlterData::TimeCastBuckets>();

                    TPathId resourcesDomainId = TPathId(
                        rowset.GetValue<Schema::SubDomainsAlterData::ResourcesDomainOwnerPathId>(),
                        rowset.GetValue<Schema::SubDomainsAlterData::ResourcesDomainLocalPathId>());
                    if (resourcesDomainId && Self->IsDomainSchemeShard) {
                        // we cannot check that on TSS
                        Y_VERIFY_S(Self->SubDomains.contains(resourcesDomainId), "Unknown ResourcesDomainId: " << resourcesDomainId);
                    }

                    Y_VERIFY_S(Self->PathsById.contains(pathId), "Path doesn't exist, pathId: " << pathId);
                    TPathElement::TPtr path = Self->PathsById.at(pathId);
                    Y_VERIFY_S(path->IsDomainRoot(), "Path is not a subdomain, pathId: " << pathId);

                    Y_ABORT_UNLESS(Self->SubDomains.contains(pathId));
                    auto subdomainInfo = Self->SubDomains.at(pathId);
                    Y_ABORT_UNLESS(!subdomainInfo->GetAlter());

                    TSubDomainInfo::TPtr alter;
                    alter = new TSubDomainInfo(
                        alterVersion,
                        planResolution,
                        timeCastBuckets,
                        resourcesDomainId);

                    TTabletId sharedHiveId = rowset.GetValue<Schema::SubDomainsAlterData::SharedHiveId>();
                    alter->SetSharedHive(sharedHiveId);

                    if (Self->IsDomainSchemeShard && path->IsRoot()) {
                        alter->InitializeAsGlobal(Self->CreateRootProcessingParams(ctx));
                    }

                    if (rowset.HaveValue<Schema::SubDomainsAlterData::DeclaredSchemeQuotas>()) {
                        NKikimrSubDomains::TSchemeQuotas declaredSchemeQuotas;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(declaredSchemeQuotas, rowset.GetValue<Schema::SubDomainsAlterData::DeclaredSchemeQuotas>()));
                        alter->SetDeclaredSchemeQuotas(declaredSchemeQuotas);
                    }

                    if (rowset.HaveValue<Schema::SubDomainsAlterData::DatabaseQuotas>()) {
                        Ydb::Cms::DatabaseQuotas databaseQuotas;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(databaseQuotas, rowset.GetValue<Schema::SubDomainsAlterData::DatabaseQuotas>()));
                        alter->SetDatabaseQuotas(databaseQuotas);
                    }

                    alter->SetSchemeLimits(LoadSchemeLimitsAlter(subdomainInfo->GetSchemeLimits(), rowset));

                    if (rowset.HaveValue<Schema::SubDomainsAlterData::ServerlessComputeResourcesMode>()) {
                        alter->SetServerlessComputeResourcesMode(
                            rowset.GetValue<Schema::SubDomainsAlterData::ServerlessComputeResourcesMode>()
                        );
                    } else if (Self->IsServerlessDomain(alter) || Self->IsServerlessDomainGlobal(pathId, alter)) {
                        alter->SetServerlessComputeResourcesMode(
                            NKikimrSubDomains::EServerlessComputeResourcesModeShared
                        );
                    }

                    if (!path->IsRoot() || !Self->IsDomainSchemeShard) {
                        alter->SetTablesMetricsLevel(
                            rowset.GetValueOrDefault<Schema::SubDomainsAlterData::TablesMetricsLevel>(
                                subdomainInfo->GetTablesMetricsLevel()
                            )
                        );
                    }

                    subdomainInfo->SetAlter(alter);

                    if (!rowset.Next())
                        return false;
                }
            }

            // Set ResourcesDomainId for older subdomains & check validity
            for (auto [id, subDomain] : Self->SubDomains) {
                auto alter = subDomain->GetAlter();

                if (!subDomain->GetResourcesDomainId() && (!alter || !alter->GetResourcesDomainId())) {
                    if (Self->IsDomainSchemeShard) {
                        subDomain->SetResourcesDomainId(id);
                    } else {
                        subDomain->SetResourcesDomainId(Self->ParentDomainId);
                    }

                    continue;
                }

                if (!Self->IsDomainSchemeShard) {
                    // we cannot check validity on TSS
                    continue;
                }

                if (auto resourcesDomainId = subDomain->GetResourcesDomainId()) {
                    Y_VERIFY_S(Self->SubDomains.contains(resourcesDomainId), "Unknown ResourcesDomainId: " << resourcesDomainId);
                }

                if (!alter) {
                    continue;
                }

                if (auto resourcesDomainId = alter->GetResourcesDomainId()) {
                    Y_VERIFY_S(Self->SubDomains.contains(resourcesDomainId), "Unknown ResourcesDomainId: " << resourcesDomainId);
                }
            }
        }

        // Read SubDomainShards
        {
            auto rowset = db.Table<Schema::SubDomainShards>().Range().Select();
            if (!rowset.IsReady())
                return false;
            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::SubDomainShards::PathId>();
                TPathId pathId(selfId, localPathId);

                TLocalShardIdx localShardIdx = rowset.GetValue<Schema::SubDomainShards::ShardIdx>();
                TShardIdx shardIdx = Self->MakeLocalId(localShardIdx);

                Y_ABORT_UNLESS(Self->SubDomains.contains(pathId));
                Self->SubDomains.at(pathId)->AddPrivateShard(shardIdx);

                if (!rowset.Next())
                    return false;
            }

            // Read SubDomainShardsAlterData
            {
                auto rowset = db.Table<Schema::SubDomainShardsAlterData>().Range().Select();
                if (!rowset.IsReady())
                    return false;
                while (!rowset.EndOfSet()) {
                    TLocalPathId localPathId = rowset.GetValue<Schema::SubDomainShardsAlterData::PathId>();
                    TPathId pathId(selfId, localPathId);

                    TLocalShardIdx localShardIdx = rowset.GetValue<Schema::SubDomainShardsAlterData::ShardIdx>();
                    TShardIdx shardIdx = Self->MakeLocalId(localShardIdx);

                    Y_ABORT_UNLESS(Self->SubDomains.contains(pathId));
                    auto subdomainInfo = Self->SubDomains.at(pathId);
                    Y_ABORT_UNLESS(subdomainInfo->GetAlter());
                    subdomainInfo->GetAlter()->AddPrivateShard(shardIdx);

                    if (!rowset.Next())
                        return false;
                }
            }
        }

        // Read SubDomainSchemeQuotas
        {
            auto rowset = db.Table<Schema::SubDomainSchemeQuotas>().Range().Select();
            if (!rowset.IsReady())
                return false;
            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::SubDomainSchemeQuotas::PathId>();
                TPathId pathId(selfId, localPathId);

                if (Self->SubDomains.contains(pathId)) {
                    TSchemeQuota quota;
                    quota.BucketSize = rowset.GetValue<Schema::SubDomainSchemeQuotas::BucketSize>();
                    quota.BucketDuration = TDuration::MicroSeconds(rowset.GetValue<Schema::SubDomainSchemeQuotas::BucketDurationUs>());
                    quota.Available = rowset.GetValue<Schema::SubDomainSchemeQuotas::Available>();
                    quota.LastUpdate = TInstant::MicroSeconds(rowset.GetValue<Schema::SubDomainSchemeQuotas::LastUpdateUs>());
                    quota.Dirty = false;
                    Self->SubDomains.at(pathId)->AddSchemeQuota(quota);
                }

                if (!rowset.Next())
                    return false;
            }
        }

        {
            TTableRows tableRows;
            if (!LoadTables(db, tableRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for Tables",
                {"read_records", tableRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            TablesWithShadowData.clear();
            for (const auto& rec: tableRows) {
                TPathId pathId = std::get<0>(rec);

                Y_VERIFY_S(Self->PathsById.contains(pathId), "Path doesn't exist, pathId: " << pathId);
                Y_VERIFY_S(Self->PathsById.at(pathId)->IsTable(), "Path is not a table, pathId: " << pathId);
                Y_VERIFY_S(Self->Tables.FindPtr(pathId) == nullptr, "Table duplicated in DB, pathId: " << pathId);

                TTableInfo::TPtr tableInfo = new TTableInfo();
                tableInfo->NextColumnId = std::get<1>(rec);
                tableInfo->AlterVersion = std::get<2>(rec);

                TString partitionConfig = std::get<3>(rec);
                if (partitionConfig) {
                    auto& config = tableInfo->MutablePartitionConfig();
                    bool parseOk = ParseFromStringNoSizeLimit(config, partitionConfig);
                    Y_ABORT_UNLESS(parseOk);

                    if (config.ColumnFamiliesSize() > 1) {
                        // Fix any incorrect legacy config at load time
                        TPartitionConfigMerger::DeduplicateColumnFamiliesById(config);
                    }

                    if (config.HasCrossDataCenterFollowerCount()) {
                        config.ClearFollowerCount();
                    }
                    if (config.HasShadowData()) {
                        TablesWithShadowData.push_back(pathId);
                    }
                }

                tableInfo->IsExternalBlobsEnabled = PartitionConfigHasExternalBlobsEnabled(tableInfo->PartitionConfig());

                TString alterTabletFull = std::get<4>(rec);
                TString alterTabletDiff = std::get<5>(rec);
                if (alterTabletFull) {
                    tableInfo->InitAlterData();
                    tableInfo->AlterData->TableDescriptionFull = NKikimrSchemeOp::TTableDescription();
                    auto& tableDesc = tableInfo->AlterData->TableDescriptionFull.GetRef();
                    bool parseOk = ParseFromStringNoSizeLimit(tableDesc, alterTabletFull);
                    Y_ABORT_UNLESS(parseOk);

                    // Load CoordinatedSchemaVersion from proto (for crash recovery)
                    if (tableDesc.HasCoordinatedSchemaVersion()) {
                        tableInfo->AlterData->CoordinatedSchemaVersion = tableDesc.GetCoordinatedSchemaVersion();
                    }

                    if (tableDesc.GetPartitionConfig().ColumnFamiliesSize() > 1) {
                        // Fix any incorrect legacy config at load time
                        TPartitionConfigMerger::DeduplicateColumnFamiliesById(*tableDesc.MutablePartitionConfig());
                    }
                } else if (alterTabletDiff) {
                    tableInfo->InitAlterData();
                    bool parseOk = ParseFromStringNoSizeLimit(tableInfo->AlterData->TableDescriptionDiff, alterTabletDiff);
                    Y_ABORT_UNLESS(parseOk);
                }

                tableInfo->PartitioningVersion = std::get<6>(rec);

                if (const auto ttlSettings = std::get<7>(rec)) {
                    bool parseOk = ParseFromStringNoSizeLimit(tableInfo->MutableTTLSettings(), ttlSettings);
                    Y_ABORT_UNLESS(parseOk);
                }

                if (const auto detailedMetricsSettings = std::get<14>(rec)) {
                    bool parseOk = ParseFromStringNoSizeLimit(
                        tableInfo->MutableDetailedMetricsSettings(),
                        detailedMetricsSettings
                    );

                    Y_ABORT_UNLESS(parseOk);
                }

                if (const auto statistics = std::get<15>(rec)) {
                    NKikimrSchemeOp::TTableDescription statisticsHolder;
                    bool parseOk = ParseFromStringNoSizeLimit(statisticsHolder, statistics);
                    Y_ABORT_UNLESS(parseOk);
                    tableInfo->MutableMultiColumnStatistics()->Swap(statisticsHolder.MutableMultiColumnStatistics());
                }

                if (const auto replicationConfig = std::get<9>(rec)) {
                    bool parseOk = ParseFromStringNoSizeLimit(tableInfo->MutableReplicationConfig(), replicationConfig);
                    Y_ABORT_UNLESS(parseOk);

                    if (tableInfo->IsAsyncReplica()) {
                        Self->PathsById.at(pathId)->SetAsyncReplica(true);
                    }
                }

                if (const auto incrementalBackupConfig = std::get<12>(rec)) {
                    bool parseOk = ParseFromStringNoSizeLimit(tableInfo->MutableIncrementalBackupConfig(), incrementalBackupConfig);
                    Y_ABORT_UNLESS(parseOk);

                    if (tableInfo->IsIncrementalRestoreTable()) {
                        Self->PathsById.at(pathId)->SetIncrementalRestoreTable();
                    }
                }

                tableInfo->IsBackup = std::get<8>(rec);
                tableInfo->IsRestore = std::get<13>(rec);

                Self->Tables.Set(pathId, tableInfo);
                if (tableInfo->IsTTLEnabled()) {
                    Self->TTLEnabledTables[pathId] = tableInfo;
                    Self->TabletCounters->Simple()[COUNTER_TTL_ENABLED_TABLE_COUNT].Add(1);
                }
            }

        }

        // Read Running shred
        {
            if (Self->IsDomainSchemeShard) {
                if (!Self->RootShredManager->Restore(db)) {
                    return false;
                }
            }
            if (!Self->TenantShredManager->Restore(db)) {
                return false;
            }
        }

        // Read External Tables
        {
            auto rowset = db.Table<Schema::ExternalTable>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                TOwnerId ownerPathId = rowset.GetValue<Schema::ExternalTable::OwnerPathId>();
                TLocalPathId localPathId = rowset.GetValue<Schema::ExternalTable::LocalPathId>();
                TPathId pathId(ownerPathId, localPathId);

                auto& externalTable = Self->ExternalTables.Set(pathId, new TExternalTableInfo());
                externalTable->SourceType = rowset.GetValue<Schema::ExternalTable::SourceType>();
                externalTable->DataSourcePath = rowset.GetValue<Schema::ExternalTable::DataSourcePath>();
                externalTable->Location = rowset.GetValue<Schema::ExternalTable::Location>();
                externalTable->AlterVersion = rowset.GetValue<Schema::ExternalTable::AlterVersion>();
                externalTable->Content = rowset.GetValue<Schema::ExternalTable::Content>();

                if (!rowset.Next())
                    return false;
            }
        }

        // Externel Data Source
        {
            auto rowset = db.Table<Schema::ExternalDataSource>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                TOwnerId ownerPathId = rowset.GetValue<Schema::ExternalDataSource::OwnerPathId>();
                TLocalPathId localPathId = rowset.GetValue<Schema::ExternalDataSource::LocalPathId>();
                TPathId pathId(ownerPathId, localPathId);

                auto& externalDataSource = Self->ExternalDataSources.Set(pathId, new TExternalDataSourceInfo());
                externalDataSource->AlterVersion = rowset.GetValue<Schema::ExternalDataSource::AlterVersion>();
                externalDataSource->SourceType = rowset.GetValue<Schema::ExternalDataSource::SourceType>();
                externalDataSource->Location = rowset.GetValue<Schema::ExternalDataSource::Location>();
                externalDataSource->Installation = rowset.GetValue<Schema::ExternalDataSource::Installation>();
                Y_PROTOBUF_SUPPRESS_NODISCARD externalDataSource->Auth.ParseFromString(rowset.GetValue<Schema::ExternalDataSource::Auth>());
                Y_PROTOBUF_SUPPRESS_NODISCARD externalDataSource->ExternalTableReferences.ParseFromString(rowset.GetValue<Schema::ExternalDataSource::ExternalTableReferences>());
                Y_PROTOBUF_SUPPRESS_NODISCARD externalDataSource->Properties.ParseFromString(rowset.GetValue<Schema::ExternalDataSource::Properties>());

                if (!rowset.Next())
                    return false;
            }
        }

        // Read Views
        {
            auto rowset = db.Table<Schema::View>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::View::PathId>();
                TPathId pathId(selfId, localPathId);

                auto& view = Self->Views.Set(pathId, new TViewInfo());
                view->AlterVersion = rowset.GetValue<Schema::View::AlterVersion>();
                view->QueryText = rowset.GetValue<Schema::View::QueryText>();
                Y_PROTOBUF_SUPPRESS_NODISCARD view->CapturedContext.ParseFromString(
                    rowset.GetValue<Schema::View::CapturedContext>()
                );

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read SysViews
        {
            auto rowset = db.Table<Schema::SysView>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::SysView::PathId>();
                TPathId pathId(selfId, localPathId);

                auto& sysView = Self->SysViews.Set(pathId, new TSysViewInfo());
                sysView->AlterVersion = rowset.GetValue<Schema::SysView::AlterVersion>();
                sysView->Type = rowset.GetValue<Schema::SysView::SysViewType>();

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Resource Pool
        {
            auto rowset = db.Table<Schema::ResourcePool>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TOwnerId ownerPathId = rowset.GetValue<Schema::ResourcePool::OwnerPathId>();
                TLocalPathId localPathId = rowset.GetValue<Schema::ResourcePool::LocalPathId>();
                TPathId pathId(ownerPathId, localPathId);

                auto& resourcePool = Self->ResourcePools.Set(pathId, new TResourcePoolInfo());
                resourcePool->AlterVersion = rowset.GetValue<Schema::ResourcePool::AlterVersion>();
                Y_PROTOBUF_SUPPRESS_NODISCARD resourcePool->Properties.ParseFromString(rowset.GetValue<Schema::ResourcePool::Properties>());

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read backup collections
        {
            auto rowset = db.Table<Schema::BackupCollection>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TOwnerId ownerPathId = rowset.GetValue<Schema::BackupCollection::OwnerPathId>();
                TLocalPathId localPathId = rowset.GetValue<Schema::BackupCollection::LocalPathId>();
                TPathId pathId(ownerPathId, localPathId);

                auto& backupCollection = Self->BackupCollections.Set(pathId, new TBackupCollectionInfo());
                backupCollection->AlterVersion = rowset.GetValue<Schema::BackupCollection::AlterVersion>();
                Y_PROTOBUF_SUPPRESS_NODISCARD backupCollection->Description.ParseFromString(rowset.GetValue<Schema::BackupCollection::Description>());
                Self->RegisterBackupCollectionTables(backupCollection);

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read streaming queries
        {
            auto rowset = db.Table<Schema::StreamingQueryState>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                const TOwnerId ownerPathId = rowset.GetValue<Schema::StreamingQueryState::OwnerPathId>();
                const TLocalPathId localPathId = rowset.GetValue<Schema::StreamingQueryState::LocalPathId>();
                const TPathId pathId(ownerPathId, localPathId);

                auto& streamingQuery = Self->StreamingQueries.Set(pathId, new TStreamingQueryInfo());
                streamingQuery->AlterVersion = rowset.GetValue<Schema::StreamingQueryState::AlterVersion>();
                Y_PROTOBUF_SUPPRESS_NODISCARD streamingQuery->Properties.ParseFromString(rowset.GetValue<Schema::StreamingQueryState::Properties>());
                streamingQuery->OperationOwnerActorId = rowset.GetValue<Schema::StreamingQueryState::OperationOwnerActorId>();

                const auto pathIt = Self->PathsById.find(pathId);
                if (streamingQuery->OperationOwnerActorId && pathIt != Self->PathsById.end() && !pathIt->second->Dropped()) {
                    StreamingQueriesOperationsToResume.emplace_back(pathId);
                }

                if (pathIt == Self->PathsById.end() || (pathIt->second->StepCreated != InvalidStepId && !pathIt->second->Dropped())) {
                    Self->TabletCounters->Simple()[COUNTER_STREAMING_QUERY_COUNT].Add(1);
                    if (const auto& props = streamingQuery->Properties.GetProperties();
                        props.contains("run") && props.at("run") == "true") {
                        Self->TabletCounters->Simple()[COUNTER_RUNNING_STREAMING_QUERY_COUNT].Add(1);
                    }
                }

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read table columns
        {
            TColumnRows columnRows;
            if (!LoadColumns(db, columnRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for Columns",
                {"read_records", columnRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (const auto& rec: columnRows) {
                TPathId pathId = std::get<0>(rec);
                ui32 colId = std::get<1>(rec);
                TString colName = std::get<2>(rec);
                NScheme::TTypeInfo typeInfo = std::get<3>(rec);
                TString typeMod = std::get<4>(rec);
                ui32 keyOrder = std::get<5>(rec);
                ui64 createVersion = std::get<6>(rec);
                ui64 deleteVersion = std::get<7>(rec);
                ui32 family = std::get<8>(rec);
                auto defaultKind = std::get<9>(rec);
                auto defaultValue = std::get<10>(rec);
                auto notNull = std::get<11>(rec);
                auto isBuildInProgress = std::get<12>(rec);
                auto setNotNullInProgress = std::get<13>(rec);

                Y_VERIFY_S(Self->PathsById.contains(pathId), "Path doesn't exist, pathId: " << pathId);
                Y_VERIFY_S(Self->PathsById.at(pathId)->IsTable() || Self->PathsById.at(pathId)->IsExternalTable(), "Path is not a table or external table, pathId: " << pathId);
                Y_VERIFY_S(Self->Tables.FindPtr(pathId) || Self->ExternalTables.FindPtr(pathId), "Table or external table don't exist, pathId: " << pathId);

                TTableInfo::TColumn colInfo(colName, colId, typeInfo, typeMod, notNull);
                colInfo.KeyOrder = keyOrder;
                colInfo.CreateVersion = createVersion;
                colInfo.DeleteVersion = deleteVersion;
                colInfo.Family = family;
                colInfo.DefaultKind = defaultKind;
                colInfo.DefaultValue = defaultValue;
                colInfo.NotNull = notNull;
                colInfo.IsBuildInProgress = isBuildInProgress;
                colInfo.SetNotNullInProgress = setNotNullInProgress;

                if (auto it = Self->Tables.find(pathId); it != Self->Tables.end()) {
                    TTableInfo::TPtr tableInfo = it->second;
                    Y_VERIFY_S(colId < tableInfo->NextColumnId, "Column id should be less than NextColId"
                                << ", columnId: " << colId
                                << ", NextColId: " << tableInfo->NextColumnId);

                    tableInfo->Columns[colId] = colInfo;

                    if (colInfo.KeyOrder != (ui32)-1) {
                        tableInfo->KeyColumnIds.resize(Max<ui32>(tableInfo->KeyColumnIds.size(), colInfo.KeyOrder + 1));
                        tableInfo->KeyColumnIds[colInfo.KeyOrder] = colId;
                    }
                } else if (auto it = Self->ExternalTables.find(pathId); it != Self->ExternalTables.end()) {
                    TExternalTableInfo::TPtr externalTableInfo = it->second;
                    externalTableInfo->Columns[colId] = colInfo;
                }
            }
        }

        // Read table columns' alters
        {
            TColumnRows columnRows;
            if (!LoadColumnsAlters(db, columnRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for ColumnsAlters",
                {"read_records", columnRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (const auto& rec: columnRows) {
                TPathId pathId = std::get<0>(rec);
                ui32 colId = std::get<1>(rec);
                TString colName = std::get<2>(rec);
                NScheme::TTypeInfo typeInfo = std::get<3>(rec);
                TString typeMod = std::get<4>(rec);
                ui32 keyOrder = std::get<5>(rec);
                ui64 createVersion = std::get<6>(rec);
                ui64 deleteVersion = std::get<7>(rec);
                ui32 family = std::get<8>(rec);
                auto defaultKind = std::get<9>(rec);
                auto defaultValue = std::get<10>(rec);
                auto notNull = std::get<11>(rec);
                auto isBuildInProgress = std::get<12>(rec);
                auto setNotNullInProgress = std::get<13>(rec);

                Y_VERIFY_S(Self->PathsById.contains(pathId), "Path doesn't exist, pathId: " << pathId);
                Y_VERIFY_S(Self->PathsById.at(pathId)->IsTable(), "Path is not a table, pathId: " << pathId);

                Y_VERIFY_S(Self->Tables.FindPtr(pathId), "Table doesn't exist, pathId: " << pathId);

                TTableInfo::TPtr tableInfo = Self->Tables.at(pathId);
                tableInfo->InitAlterData();
                if (colId >= tableInfo->AlterData->NextColumnId) {
                    tableInfo->AlterData->NextColumnId = colId + 1; // calc next NextColumnId
                }

                TTableInfo::TColumn colInfo(colName, colId, typeInfo, typeMod, notNull);
                colInfo.KeyOrder = keyOrder;
                colInfo.CreateVersion = createVersion;
                colInfo.DeleteVersion = deleteVersion;
                colInfo.Family = family;
                colInfo.DefaultKind = defaultKind;
                colInfo.DefaultValue = defaultValue;
                colInfo.NotNull = notNull;
                colInfo.IsBuildInProgress = isBuildInProgress;
                colInfo.SetNotNullInProgress = setNotNullInProgress;
                tableInfo->AlterData->Columns[colId] = colInfo;
            }
        }

        // Read shards (any type of tablets)
        THashMap<TPathId, TShardIdx> pqBalancers; // pathId -> shardIdx
        THashMap<TPathId, TShardIdx> nbsVolumeShards; // pathId -> shardIdx
        THashMap<TPathId, TShardIdx> fileStoreShards; // pathId -> shardIdx
        THashMap<TPathId, TShardIdx> kesusShards; // pathId -> shardIdx
        THashMap<TPathId, TShardIdx> replicationControllers;
        THashMap<TPathId, TShardIdx> blobDepotShards;
        THashMap<TPathId, TVector<TShardIdx>> olapColumnShards;
        {
            TShardsRows shards;
            if (!LoadShards(db, shards)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for Shards",
                {"read_records", shards.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (auto& rec: shards) {
                TShardIdx idx = std::get<0>(rec);

                YDB_LOG_TRACE_CTX(ctx, "TTxInit for Shards",
                    {"shardIdx", idx},
                    {"tabletId", std::get<1>(rec)},
                    {"PathId", std::get<2>(rec)},
                    {"TabletType", TTabletTypes::TypeToStr(std::get<4>(rec))},
                    {"schemeshard", Self->TabletID()},
                );

                Y_ABORT_UNLESS(!Self->ShardInfos.contains(idx));
                TShardInfo& shard = Self->ShardInfos[idx];

                shard.TabletID = std::get<1>(rec);
                shard.PathId = std::get<2>(rec);
                shard.CurrentTxId = std::get<3>(rec);
                shard.TabletType = std::get<4>(rec);

                Self->IncrementPathDbRefCount(shard.PathId);

                Y_ABORT_UNLESS(shard.TabletType != ETabletType::TypeInvalid, "upgrade schema was wrong");

                switch (shard.TabletType) {
                    case ETabletType::PersQueueReadBalancer:
                        pqBalancers[shard.PathId] = idx;
                        break;
                    case ETabletType::BlockStoreVolume:
                    case ETabletType::BlockStoreVolumeDirect:
                        nbsVolumeShards[shard.PathId] = idx;
                        break;
                    case ETabletType::FileStore:
                        fileStoreShards[shard.PathId] = idx;
                        break;
                    case ETabletType::Kesus:
                        kesusShards[shard.PathId] = idx;
                        break;
                    case ETabletType::ColumnShard:
                        olapColumnShards[shard.PathId].push_back(idx);
                        break;
                    case ETabletType::ReplicationController:
                        replicationControllers.emplace(shard.PathId, idx);
                        break;
                    case ETabletType::BlobDepot:
                        blobDepotShards.emplace(shard.PathId, idx);
                        break;
                    default:
                        break;
                }
            }
        }
        {
            if (!LoadSharedShards(db)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for Shared Shards",
                {"read_records", Self->SharedShards.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (const auto& [shardIdx, paths]: Self->SharedShards) {
                Y_ABORT_UNLESS(Self->ShardInfos.contains(shardIdx));
                for (const auto& [path, lastTxId]: paths) {
                    YDB_LOG_TRACE_CTX(ctx, "TTxInit for Shared Shards",
                        {"shardIdx", shardIdx},
                        {"PathId", path},
                        {"LastTxId", lastTxId},
                        {"schemeshard", Self->TabletID()},
                    );
                }
            }
        }

        {
            auto adoptedRowset = db.Table<Schema::AdoptedShards>().Range().Select();
            if (!adoptedRowset.IsReady())
                return false;
            while (!adoptedRowset.EndOfSet()) {
                TLocalShardIdx localShardIdx = adoptedRowset.GetValue<Schema::AdoptedShards::ShardIdx>();
                TShardIdx shardIdx = Self->MakeLocalId(localShardIdx);
                TAdoptedShard& adoptedShard = Self->AdoptedShards[shardIdx];
                adoptedShard.PrevOwner = adoptedRowset.GetValue<Schema::AdoptedShards::PrevOwner>();
                adoptedShard.PrevShardIdx = adoptedRowset.GetValue<Schema::AdoptedShards::PrevShardIdx>();

                TShardInfo* shard = Self->ShardInfos.FindPtr(shardIdx);
                Y_ABORT_UNLESS(shard);

                TTabletId tabletId = adoptedRowset.GetValue<Schema::AdoptedShards::TabletId>();
                Y_ABORT_UNLESS(shard->TabletID == InvalidTabletId || shard->TabletID == tabletId);
                shard->TabletID = tabletId;

                if (!adoptedRowset.Next())
                    return false;
            }
        }

        // Read partitions
        {
            TTablePartitionsRows tablePartitions;
            if (!LoadTablePartitions(db, tablePartitions)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for TablePartitions",
                {"read_records", tablePartitions.size()},
                {"schemeshard", Self->TabletID()},
            );

            TPathId prevTableId;
            TVector<TTableShardInfo> partitions;

            const auto now = ctx.Now();
            for (auto& rec: tablePartitions) {
                TPathId tableId = std::get<0>(rec);
                ui64 id = std::get<1>(rec);
                TString rangeEnd = std::get<2>(rec);
                TShardIdx datashardIdx = std::get<3>(rec);
                ui64 lastCondErase = std::get<4>(rec);
                ui64 nextCondErase = std::get<5>(rec);

                if (tableId != prevTableId) {
                    if (prevTableId) {
                        Y_ABORT_UNLESS(!partitions.empty());
                        Y_ABORT_UNLESS(Self->Tables.contains(prevTableId));
                        TTableInfo::TPtr tableInfo = Self->Tables.at(prevTableId);
                        Self->SetPartitioning(prevTableId, tableInfo, std::move(partitions));
                        partitions.clear();
                        Self->TabletCounters->Simple()[COUNTER_FORMAT_POSITION_TABLE_COUNT].Add(1);
                    }

                    prevTableId = tableId;
                }

                // TODO: check that table exists
                if (partitions.size() <= id) {
                    partitions.resize(id+1);
                }

                partitions[id] = TTableShardInfo(datashardIdx, rangeEnd, lastCondErase, nextCondErase);

                if (Self->TTLEnabledTables.contains(tableId)) {
                    auto& lag = partitions[id].LastCondEraseLag;
                    if (now >= partitions[id].LastCondErase) {
                        lag = now - partitions[id].LastCondErase;
                    } else {
                        lag = TDuration::Zero();
                    }

                    Self->TabletCounters->Percentile()[COUNTER_NUM_SHARDS_BY_TTL_LAG].IncrementFor(lag->Seconds());
                }

                // TODO: check rangeEnd validity
                // TODO: check datashard idx existence
            }

            if (prevTableId) {
                Y_ABORT_UNLESS(!partitions.empty());
                Y_ABORT_UNLESS(Self->Tables.contains(prevTableId));
                TTableInfo::TPtr tableInfo = Self->Tables.at(prevTableId);
                Self->SetPartitioning(prevTableId, tableInfo, std::move(partitions));
                partitions.clear();
                Self->TabletCounters->Simple()[COUNTER_FORMAT_POSITION_TABLE_COUNT].Add(1);
            }
        }

        // Read partitions from ShardIdx-keyed format (new tables only, mutually exclusive with above)
        // Depends on TTableInfo::Columns filled.
        {
            auto rowSet = db.Table<Schema::TablePartitionsByShardIdx>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for TablePartitionsByShardIdx",
                {"schemeshard", Self->TabletID()},
            );

            auto flushPartitions = [this](const TPathId& tablePathId, TVector<TTableShardInfo>&& partitions) {
                if (!tablePathId) {
                    return;
                }
                Y_ABORT_UNLESS(!partitions.empty(), "tablePathId %s", ToString(tablePathId).c_str());
                Y_ABORT_UNLESS(Self->Tables.contains(tablePathId), "tablePathId %s", ToString(tablePathId).c_str());
                TTableInfo::TPtr tableInfo = Self->Tables.at(tablePathId);
                Y_ABORT_UNLESS(!tableInfo->Columns.empty(), "tablePathId %s", ToString(tablePathId).c_str());
                // tables must not have mixed format partitions
                Y_ABORT_UNLESS(tableInfo->GetPartitions().empty(), "tablePathId %s", ToString(tablePathId).c_str());

                // Build key column type list for border comparison
                TVector<NScheme::TTypeInfo> keyColTypeIds;
                for (const auto& [colId, col] : tableInfo->Columns) {
                    if (col.KeyOrder == (ui32)-1) {
                        continue;
                    }
                    if (keyColTypeIds.size() <= col.KeyOrder) {
                        keyColTypeIds.resize(col.KeyOrder + 1);
                    }
                    keyColTypeIds[col.KeyOrder] = col.PType;
                }

                // Sort by RangeEnd; empty EndOfRange = last partition, goes to the end
                std::sort(partitions.begin(), partitions.end(),
                    [&](const TTableShardInfo& a, const TTableShardInfo& b) {
                        if (a.EndOfRange.empty()) {
                            return false;
                        }
                        if (b.EndOfRange.empty()) {
                            return true;
                        }
                        TSerializedCellVec ca(a.EndOfRange);
                        TSerializedCellVec cb(b.EndOfRange);
                        return CompareBorders<true, true>(ca.GetCells(), cb.GetCells(), true, true, keyColTypeIds) < 0;
                    }
                );

                Self->SetPartitioning(tablePathId, tableInfo, std::move(partitions));
                tableInfo->PartitionsInShardIdxFormat = true;
                Self->TabletCounters->Simple()[COUNTER_FORMAT_SHARDIDX_TABLE_COUNT].Add(1);
            };

            const auto now = ctx.Now();

            TPathId prevPathId;
            TVector<TTableShardInfo> partitions;

            while (!rowSet.EndOfSet()) {
                const TPathId pathId(
                    rowSet.GetValue<Schema::TablePartitionsByShardIdx::OwnerPathId>(),
                    rowSet.GetValue<Schema::TablePartitionsByShardIdx::LocalPathId>()
                );
                const TShardIdx shardIdx(
                    rowSet.GetValue<Schema::TablePartitionsByShardIdx::OwnerShardIdx>(),
                    rowSet.GetValue<Schema::TablePartitionsByShardIdx::LocalShardIdx>()
                );

                if (pathId != prevPathId) {
                    flushPartitions(prevPathId, std::move(partitions));
                    partitions.clear();
                    prevPathId = pathId;
                }

                TString rangeEnd = rowSet.GetValue<Schema::TablePartitionsByShardIdx::RangeEnd>();
                ui64 lastCondErase = rowSet.GetValueOrDefault<Schema::TablePartitionsByShardIdx::LastCondErase>(0);
                ui64 nextCondErase = rowSet.GetValueOrDefault<Schema::TablePartitionsByShardIdx::NextCondErase>(0);

                TTableShardInfo shardInfo(shardIdx, rangeEnd, lastCondErase, nextCondErase);

                if (Self->TTLEnabledTables.contains(pathId)) {
                    auto& lag = shardInfo.LastCondEraseLag;
                    if (now >= shardInfo.LastCondErase) {
                        lag = now - shardInfo.LastCondErase;
                    } else {
                        lag = TDuration::Zero();
                    }
                    Self->TabletCounters->Percentile()[COUNTER_NUM_SHARDS_BY_TTL_LAG].IncrementFor(lag->Seconds());
                }

                partitions.push_back(std::move(shardInfo));

                if (!rowSet.Next()) {
                    return false;
                }
            }
            // for the last table
            flushPartitions(prevPathId, std::move(partitions));
            partitions.clear();
        }

        // Read partition config patches
        {
            TTableShardPartitionConfigRows tablePartitions;
            if (!LoadTableShardPartitionConfigs(db, tablePartitions)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for TableShardPartitionConfigs",
                {"read_records", tablePartitions.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (auto& rec: tablePartitions) {
                TShardIdx shardIdx = std::get<0>(rec);
                TString data = std::get<1>(rec);

                // NOTE: we ignore rows for shards we don't know
                if (auto* shardInfo = Self->ShardInfos.FindPtr(shardIdx)) {
                    // NOTE: we ignore rows for shards that don't belong to known tables
                    auto it = Self->Tables.find(shardInfo->PathId);
                    if (it != Self->Tables.end()) {
                        bool parseOk = ParseFromStringNoSizeLimit(it->second->PerShardPartitionConfig[shardIdx], data);
                        Y_ABORT_UNLESS(parseOk);
                    }
                }
            }
        }

        // Read partition stats
        {
            auto rowSet = db.Table<Schema::TablePartitionStats>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }

            TInstant now = AppData()->TimeProvider->Now();
            while (!rowSet.EndOfSet()) {
                const TPathId tableId = TPathId(
                    rowSet.GetValue<Schema::TablePartitionStats::TableOwnerId>(),
                    rowSet.GetValue<Schema::TablePartitionStats::TableLocalId>());

                Y_ABORT_UNLESS(Self->Tables.contains(tableId));
                TTableInfo::TPtr tableInfo = Self->Tables.at(tableId);

                const ui64 partitionId = rowSet.GetValue<Schema::TablePartitionStats::PartitionId>();
                Y_ABORT_UNLESS(partitionId < tableInfo->GetPartitions().size());

                const TShardIdx shardIdx = tableInfo->GetPartitions()[partitionId]->ShardIdx;
                Y_ABORT_UNLESS(shardIdx != InvalidShardIdx);

                if (Self->ShardInfos.contains(shardIdx)) {
                    const TShardInfo& shardInfo = Self->ShardInfos.at(shardIdx);
                    if (shardInfo.PathId != tableId) {
                         tableInfo->DetachShardsStats();
                    }
                }

                TPartitionStats stats;

                stats.SeqNo = TMessageSeqNo(
                    rowSet.GetValue<Schema::TablePartitionStats::SeqNoGeneration>(),
                    rowSet.GetValue<Schema::TablePartitionStats::SeqNoRound>());

                stats.RowCount = rowSet.GetValue<Schema::TablePartitionStats::RowCount>();
                stats.DataSize = rowSet.GetValue<Schema::TablePartitionStats::DataSize>();
                stats.IndexSize = rowSet.GetValue<Schema::TablePartitionStats::IndexSize>();
                stats.ByKeyFilterSize = rowSet.GetValue<Schema::TablePartitionStats::ByKeyFilterSize>();
                if (rowSet.HaveValue<Schema::TablePartitionStats::StoragePoolsStats>()) {
                    NKikimrTableStats::TStoragePoolsStats protobufRepresentation;
                    Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(
                            protobufRepresentation,
                            rowSet.GetValue<Schema::TablePartitionStats::StoragePoolsStats>()
                        )
                    );
                    for (const auto& poolUsage : protobufRepresentation.GetPoolsUsage()) {
                        stats.StoragePoolsStats.emplace(
                            poolUsage.GetPoolKind(),
                            TPartitionStats::TStoragePoolStats{poolUsage.GetDataSize(),
                                                               poolUsage.GetIndexSize()
                            }
                        );
                    }
                }

                stats.LastAccessTime = TInstant::FromValue(rowSet.GetValue<Schema::TablePartitionStats::LastAccessTime>());
                stats.LastUpdateTime = TInstant::FromValue(rowSet.GetValue<Schema::TablePartitionStats::LastUpdateTime>());

                stats.ImmediateTxCompleted = rowSet.GetValue<Schema::TablePartitionStats::ImmediateTxCompleted>();
                stats.PlannedTxCompleted = rowSet.GetValue<Schema::TablePartitionStats::PlannedTxCompleted>();
                stats.TxRejectedByOverload = rowSet.GetValue<Schema::TablePartitionStats::TxRejectedByOverload>();
                stats.TxRejectedBySpace = rowSet.GetValue<Schema::TablePartitionStats::TxRejectedBySpace>();
                stats.TxCompleteLag = TDuration::FromValue(rowSet.GetValue<Schema::TablePartitionStats::TxCompleteLag>());
                stats.InFlightTxCount = rowSet.GetValue<Schema::TablePartitionStats::InFlightTxCount>();

                stats.RowUpdates = rowSet.GetValue<Schema::TablePartitionStats::RowUpdates>();
                stats.RowDeletes = rowSet.GetValue<Schema::TablePartitionStats::RowDeletes>();
                stats.RowReads = rowSet.GetValue<Schema::TablePartitionStats::RowReads>();
                stats.RangeReads = rowSet.GetValue<Schema::TablePartitionStats::RangeReads>();
                stats.RangeReadRows = rowSet.GetValue<Schema::TablePartitionStats::RangeReadRows>();

                stats.SetCurrentRawCpuUsage(rowSet.GetValue<Schema::TablePartitionStats::CPU>(), now);
                stats.Memory = rowSet.GetValue<Schema::TablePartitionStats::Memory>();
                stats.Network = rowSet.GetValue<Schema::TablePartitionStats::Network>();
                stats.Storage = rowSet.GetValue<Schema::TablePartitionStats::Storage>();
                stats.ReadThroughput = rowSet.GetValue<Schema::TablePartitionStats::ReadThroughput>();
                stats.WriteThroughput = rowSet.GetValue<Schema::TablePartitionStats::WriteThroughput>();
                stats.ReadIops = rowSet.GetValue<Schema::TablePartitionStats::ReadIops>();
                stats.WriteIops = rowSet.GetValue<Schema::TablePartitionStats::WriteIops>();

                stats.SearchHeight = rowSet.GetValueOrDefault<Schema::TablePartitionStats::SearchHeight>();
                stats.FullCompactionTs = rowSet.GetValueOrDefault<Schema::TablePartitionStats::FullCompactionTs>();
                stats.MemDataSize = rowSet.GetValueOrDefault<Schema::TablePartitionStats::MemDataSize>();

                stats.LocksAcquired = rowSet.GetValueOrDefault<Schema::TablePartitionStats::LocksAcquired>();
                stats.LocksWholeShard = rowSet.GetValueOrDefault<Schema::TablePartitionStats::LocksWholeShard>();
                stats.LocksBroken = rowSet.GetValueOrDefault<Schema::TablePartitionStats::LocksBroken>();

                TDiskSpaceUsageDelta unusedDelta;
                tableInfo->UpdateShardStats(&unusedDelta, shardIdx, stats, now);

                // note that we don't update shard metrics here, because we will always update
                // the shard metrics in TSchemeShard::SetPartitioning

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        // Read partition stats (ShardIdx format)
        {
            using T = Schema::TablePartitionStatsByShardIdx;
            auto rowSet = db.Table<T>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }

            TInstant now = AppData()->TimeProvider->Now();
            while (!rowSet.EndOfSet()) {
                const TPathId tableId = TPathId(
                    rowSet.GetValue<T::OwnerPathId>(),
                    rowSet.GetValue<T::LocalPathId>());
                const TShardIdx shardIdx = TShardIdx(
                    rowSet.GetValue<T::OwnerShardIdx>(),
                    rowSet.GetValue<T::LocalShardIdx>());

                if (!Self->Tables.contains(tableId)) {
                    if (!rowSet.Next()) {
                        return false;
                    }
                    continue;
                }
                TTableInfo::TPtr tableInfo = Self->Tables.at(tableId);
                if (!tableInfo->GetPartitionStore().contains(shardIdx)) {
                    if (!rowSet.Next()) {
                        return false;
                    }
                    continue;
                }

                if (const auto* shardInfo = Self->ShardInfos.FindPtr(shardIdx)) {
                    if (shardInfo->PathId != tableId) {
                        tableInfo->DetachShardsStats();
                    }
                }

                TPartitionStats stats;
                stats.SeqNo = TMessageSeqNo(
                    rowSet.GetValue<T::SeqNoGeneration>(),
                    rowSet.GetValue<T::SeqNoRound>());
                stats.RowCount = rowSet.GetValue<T::RowCount>();
                stats.DataSize = rowSet.GetValue<T::DataSize>();
                stats.IndexSize = rowSet.GetValue<T::IndexSize>();
                stats.ByKeyFilterSize = rowSet.GetValue<T::ByKeyFilterSize>();
                if (rowSet.HaveValue<T::StoragePoolsStats>()) {
                    NKikimrTableStats::TStoragePoolsStats proto;
                    Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(proto, rowSet.GetValue<T::StoragePoolsStats>()));
                    for (const auto& poolUsage : proto.GetPoolsUsage()) {
                        stats.StoragePoolsStats.emplace(
                            poolUsage.GetPoolKind(),
                            TPartitionStats::TStoragePoolStats{poolUsage.GetDataSize(), poolUsage.GetIndexSize()});
                    }
                }
                stats.LastAccessTime = TInstant::FromValue(rowSet.GetValue<T::LastAccessTime>());
                stats.LastUpdateTime = TInstant::FromValue(rowSet.GetValue<T::LastUpdateTime>());
                stats.ImmediateTxCompleted = rowSet.GetValue<T::ImmediateTxCompleted>();
                stats.PlannedTxCompleted = rowSet.GetValue<T::PlannedTxCompleted>();
                stats.TxRejectedByOverload = rowSet.GetValue<T::TxRejectedByOverload>();
                stats.TxRejectedBySpace = rowSet.GetValue<T::TxRejectedBySpace>();
                stats.TxCompleteLag = TDuration::FromValue(rowSet.GetValue<T::TxCompleteLag>());
                stats.InFlightTxCount = rowSet.GetValue<T::InFlightTxCount>();
                stats.RowUpdates = rowSet.GetValue<T::RowUpdates>();
                stats.RowDeletes = rowSet.GetValue<T::RowDeletes>();
                stats.RowReads = rowSet.GetValue<T::RowReads>();
                stats.RangeReads = rowSet.GetValue<T::RangeReads>();
                stats.RangeReadRows = rowSet.GetValue<T::RangeReadRows>();
                stats.SetCurrentRawCpuUsage(rowSet.GetValue<T::CPU>(), now);
                stats.Memory = rowSet.GetValue<T::Memory>();
                stats.Network = rowSet.GetValue<T::Network>();
                stats.Storage = rowSet.GetValue<T::Storage>();
                stats.ReadThroughput = rowSet.GetValue<T::ReadThroughput>();
                stats.WriteThroughput = rowSet.GetValue<T::WriteThroughput>();
                stats.ReadIops = rowSet.GetValue<T::ReadIops>();
                stats.WriteIops = rowSet.GetValue<T::WriteIops>();
                stats.SearchHeight = rowSet.GetValueOrDefault<T::SearchHeight>();
                stats.FullCompactionTs = rowSet.GetValueOrDefault<T::FullCompactionTs>();
                stats.MemDataSize = rowSet.GetValueOrDefault<T::MemDataSize>();
                stats.LocksAcquired = rowSet.GetValueOrDefault<T::LocksAcquired>();
                stats.LocksWholeShard = rowSet.GetValueOrDefault<T::LocksWholeShard>();
                stats.LocksBroken = rowSet.GetValueOrDefault<T::LocksBroken>();

                TDiskSpaceUsageDelta unusedDelta;
                tableInfo->UpdateShardStats(&unusedDelta, shardIdx, stats, now);

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        // Both formats may contain stats for the same table. Aggregate once, after
        // loading both, so newer ShardIdx rows can replace legacy partition stats.
        // A tenant schemeshard serves a single subdomain, so one subdomain info
        // covers all its tables; a root schemeshard can serve several plain
        // subdomains, so the owning subdomain is resolved for each table.
        TSubDomainInfo* singleSubdomain = nullptr;
        if (!Self->IsDomainSchemeShard && Self->SubDomains.size() == 1) {
            singleSubdomain = Self->SubDomains.at(Self->RootPathId()).Get();
        }
        for (const auto& [tableId, tableInfo] : Self->Tables) {
            if (tableInfo->IsBackup || tableInfo->IsShardsStatsDetached()) {
                continue;
            }
            TSubDomainInfo* subdomainInfo = singleSubdomain;
            if (!subdomainInfo) {
                subdomainInfo = Self->ResolveDomainInfo(tableId).Get();
            }
            subdomainInfo->AggrDiskSpaceUsage(Self, tableInfo->GetStats().Aggregated);
        }

        // Read channels binding
        {
            TChannelBindingRows channelBindingRows;
            if (!LoadChannelBindings(db, channelBindingRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for ChannelsBinding",
                {"read_records", channelBindingRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (auto& rec: channelBindingRows) {
                TShardIdx shardIdx = std::get<0>(rec);
                ui32 channelId = std::get<1>(rec);
                TString bindingData = std::get<2>(rec);
                TString poolName = std::get<3>(rec);

                Y_ABORT_UNLESS(Self->ShardInfos.contains(shardIdx));
                TShardInfo& shardInfo = Self->ShardInfos[shardIdx];
                if (shardInfo.BindedChannels.size() <= channelId) {
                    shardInfo.BindedChannels.resize(channelId + 1);
                }
                TChannelBind& channelBind = shardInfo.BindedChannels[channelId];

                if (bindingData) {
                    bool parseOk = ParseFromStringNoSizeLimit(channelBind, bindingData);
                    Y_ABORT_UNLESS(parseOk);
                }
                if (poolName) {
                    channelBind.SetStoragePoolName(poolName);
                }
            }

        }

        // Read PersQueue groups
        {
            auto rowset = db.Table<Schema::PersQueueGroups>().Range().Select();
            if (!rowset.IsReady())
                return false;
            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::PersQueueGroups::PathId>();
                TPathId pathId(selfId, localPathId);

                TTopicInfo::TPtr pqGroup = new TTopicInfo();
                pqGroup->TabletConfig = rowset.GetValue<Schema::PersQueueGroups::TabletConfig>();
                pqGroup->MaxPartsPerTablet = rowset.GetValue<Schema::PersQueueGroups::MaxPQPerShard>();
                pqGroup->AlterVersion = rowset.GetValue<Schema::PersQueueGroups::AlterVersion>();
                pqGroup->NextPartitionId = rowset.GetValueOrDefault<Schema::PersQueueGroups::NextPartitionId>(0);
                pqGroup->TotalGroupCount = rowset.GetValueOrDefault<Schema::PersQueueGroups::TotalGroupCount>(0);

                const bool ok = pqGroup->FillKeySchema(pqGroup->TabletConfig);
                Y_ABORT_UNLESS(ok);

                Self->Topics.Set(pathId, pqGroup);

                auto it = pqBalancers.find(pathId);
                if (it != pqBalancers.end()) {
                    auto idx = it->second;
                    Y_ABORT_UNLESS(Self->ShardInfos.contains(idx));
                    const TShardInfo& shard = Self->ShardInfos.at(idx);
                    pqGroup->BalancerTabletID = shard.TabletID;
                    pqGroup->BalancerShardIdx = idx;
                }

                if (!rowset.Next())
                    return false;
            }
        }

        // Read PersQueues
        {
            auto rowset = db.Table<Schema::PersQueues>().Range().Select();
            if (!rowset.IsReady())
                return false;
            while (!rowset.EndOfSet()) {
                auto pqInfo = MakeHolder<TTopicTabletInfo::TTopicPartitionInfo>();
                TLocalPathId localPathId = rowset.GetValue<Schema::PersQueues::PathId>();
                TPathId pathId(selfId, localPathId);
                pqInfo->PqId = rowset.GetValue<Schema::PersQueues::PqId>();
                pqInfo->GroupId = rowset.GetValueOrDefault<Schema::PersQueues::GroupId>(pqInfo->PqId + 1);
                TLocalShardIdx localShardIdx = rowset.GetValue<Schema::PersQueues::ShardIdx>();
                TShardIdx shardIdx = Self->MakeLocalId(localShardIdx);
                pqInfo->AlterVersion = rowset.GetValue<Schema::PersQueues::AlterVersion>();
                pqInfo->CreateVersion =
                    rowset.GetValueOrDefault<Schema::PersQueues::CreateVersion>(pqInfo->AlterVersion);

                if (rowset.HaveValue<Schema::PersQueues::RangeBegin>()) {
                    if (!pqInfo->KeyRange) {
                         pqInfo->KeyRange.ConstructInPlace();
                    }

                    pqInfo->KeyRange->FromBound = rowset.GetValue<Schema::PersQueues::RangeBegin>();
                }

                if (rowset.HaveValue<Schema::PersQueues::RangeEnd>()) {
                    if (!pqInfo->KeyRange) {
                         pqInfo->KeyRange.ConstructInPlace();
                    }

                    pqInfo->KeyRange->ToBound = rowset.GetValue<Schema::PersQueues::RangeEnd>();
                }

                if (rowset.HaveValue<Schema::PersQueues::Status>()) {
                    pqInfo->SetStatus(ctx, rowset.GetValue<Schema::PersQueues::Status>());
                } else {
                    pqInfo->Status = NKikimrPQ::ETopicPartitionStatus::Active;
                }

                if (rowset.HaveValue<Schema::PersQueues::Parent>() &&
                    rowset.GetValue<Schema::PersQueues::Parent>() != Max<ui32>()) {
                    pqInfo->ParentPartitionIds.insert(rowset.GetValue<Schema::PersQueues::Parent>());
                }
                if (rowset.HaveValue<Schema::PersQueues::AdjacentParent>() &&
                    rowset.GetValue<Schema::PersQueues::AdjacentParent>() != Max<ui32>()) {
                    pqInfo->ParentPartitionIds.insert(rowset.GetValue<Schema::PersQueues::AdjacentParent>());
                }

                if (rowset.HaveValue<Schema::PersQueues::CreationTimestampSeconds>()) {
                    pqInfo->CreationTimestamp = TInstant::Seconds(rowset.GetValue<Schema::PersQueues::CreationTimestampSeconds>());
                }

                auto it = Self->Topics.find(pathId);
                Y_ABORT_UNLESS(it != Self->Topics.end());
                Y_ABORT_UNLESS(it->second);
                TTopicInfo::TPtr pqGroup = it->second;
                if (pqInfo->AlterVersion <= pqGroup->AlterVersion) {
                    ++pqGroup->TotalPartitionCount;
                    if (pqInfo->Status == NKikimrPQ::ETopicPartitionStatus::Active) {
                        ++pqGroup->ActivePartitionCount;
                    }
                }
                if (pqInfo->PqId >= pqGroup->NextPartitionId) {
                    pqGroup->NextPartitionId = pqInfo->PqId + 1;
                    pqGroup->TotalGroupCount = pqInfo->PqId + 1;
                }

                pqGroup->AddPartition(shardIdx, pqInfo.Release());

                if (!rowset.Next())
                    return false;
            }

            // Initializing partition split/merge graph
            for (auto& [_, topic] : Self->Topics) {
                topic->InitSplitMergeGraph();
            }
        }

        // Read PersQueue groups' alters
        {
            auto rowset = db.Table<Schema::PersQueueGroupAlters>().Range().Select();
            if (!rowset.IsReady())
                return false;
            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::PersQueueGroupAlters::PathId>();
                TPathId pathId(selfId, localPathId);

                TTopicInfo::TPtr alterData = new TTopicInfo();
                alterData->TabletConfig = rowset.GetValue<Schema::PersQueueGroupAlters::TabletConfig>();
                alterData->MaxPartsPerTablet = rowset.GetValue<Schema::PersQueueGroupAlters::MaxPQPerShard>();
                alterData->AlterVersion = rowset.GetValue<Schema::PersQueueGroupAlters::AlterVersion>();
                alterData->TotalGroupCount = rowset.GetValue<Schema::PersQueueGroupAlters::TotalGroupCount>();
                alterData->NextPartitionId = rowset.GetValueOrDefault<Schema::PersQueueGroupAlters::NextPartitionId>(alterData->TotalGroupCount);

                const bool ok = alterData->FillKeySchema(alterData->TabletConfig);
                Y_ABORT_UNLESS(ok);

                auto it = Self->Topics.find(pathId);
                Y_ABORT_UNLESS(it != Self->Topics.end());

                alterData->TotalPartitionCount = 0;
                alterData->ActivePartitionCount = 0;
                for (const auto& [_, partition] : it->second->Partitions) {
                    if (partition->AlterVersion <= alterData->AlterVersion) {
                        ++alterData->TotalPartitionCount;
                        if (partition->Status == NKikimrPQ::ETopicPartitionStatus::Active) {
                            ++alterData->ActivePartitionCount;
                        }
                    }
                }
                alterData->BalancerTabletID = it->second->BalancerTabletID;
                alterData->BalancerShardIdx = it->second->BalancerShardIdx;
                it->second->AlterData = alterData;

                if (!rowset.Next())
                    return false;
            }
        }

        // Read PersQueue groups stats
        {
            auto rowset = db.Table<Schema::PersQueueGroupStats>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }
            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::PersQueueGroupStats::PathId>();
                TPathId pathId(selfId, localPathId);

                auto it = Self->Topics.find(pathId);
                if (it != Self->Topics.end()) {
                    auto& topic = it->second;

                    auto dataSize = rowset.GetValue<Schema::PersQueueGroupStats::DataSize>();
                    auto usedReserveSize = rowset.GetValue<Schema::PersQueueGroupStats::UsedReserveSize>();
                    if (dataSize >= usedReserveSize) {
                        topic->Stats.SeqNo = TMessageSeqNo(rowset.GetValue<Schema::PersQueueGroupStats::SeqNoGeneration>(), rowset.GetValue<Schema::PersQueueGroupStats::SeqNoRound>());
                        topic->Stats.DataSize = dataSize;
                        topic->Stats.UsedReserveSize = usedReserveSize;

                        Self->ResolveDomainInfo(pathId)->AggrDiskSpaceUsage(topic->Stats, {});
                    }
                }

                if (!rowset.Next()) {
                    return false;
                }
            }
        }


        // Read RTMR volumes
        {
            auto rowset = db.Table<Schema::RtmrVolumes>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::RtmrVolumes::PathId>();
                TPathId pathId(selfId, localPathId);

                Self->RtmrVolumes.Set(pathId, new TRtmrVolumeInfo());

                if (!rowset.Next())
                    return false;
            }
        }

        // Read RTMR partitions
        {
            auto rowset = db.Table<Schema::RTMRPartitions>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::RTMRPartitions::PathId>();
                TPathId pathId(selfId, localPathId);

                auto it = Self->RtmrVolumes.find(pathId);
                Y_ABORT_UNLESS(it != Self->RtmrVolumes.end());
                Y_ABORT_UNLESS(it->second);

                auto partitionId = rowset.GetValue<Schema::RTMRPartitions::PartitionId>();
                Y_ABORT_UNLESS(partitionId.size() == sizeof(TGUID));

                TGUID guidId;
                Copy(partitionId.cbegin(), partitionId.cend(), (char*)guidId.dw);

                ui64 busKey = rowset.GetValue<Schema::RTMRPartitions::BusKey>();
                TLocalShardIdx localShardIdx = rowset.GetValue<Schema::RTMRPartitions::ShardIdx>();
                TShardIdx shardIdx = Self->MakeLocalId(localShardIdx);
                auto tabletId = Self->ShardInfos.at(shardIdx).TabletID;

                TRtmrPartitionInfo::TPtr partitionInfo = new TRtmrPartitionInfo(guidId, busKey, shardIdx, tabletId);
                it->second->Partitions[shardIdx] = partitionInfo;

                if (!rowset.Next())
                    return false;
            }
        }

        // Read Solomon volumes
        {
            auto rowset = db.Table<Schema::SolomonVolumes>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::SolomonVolumes::PathId>();
                TPathId pathId = Self->MakeLocalId(localPathId);
                ui64 version = rowset.GetValueOrDefault<Schema::SolomonVolumes::Version>(1);

                TSolomonVolumeInfo::TPtr solomon = new TSolomonVolumeInfo(version);
                solomon->Version = version;

                Self->SolomonVolumes.Set(pathId, solomon);

                if (!rowset.Next())
                    return false;
            }
        }

        // Read Solomon partitions
        {
            auto rowset = db.Table<Schema::SolomonPartitions>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::SolomonPartitions::PathId>();
                TPathId pathId = Self->MakeLocalId(localPathId);

                auto it = Self->SolomonVolumes.find(pathId);
                Y_ABORT_UNLESS(it != Self->SolomonVolumes.end());
                Y_ABORT_UNLESS(it->second);

                ui64 partitionId = rowset.GetValue<Schema::SolomonPartitions::PartitionId>();
                TLocalShardIdx localShardIdx = rowset.GetValue<Schema::SolomonPartitions::ShardId>();
                TShardIdx shardIdx = Self->MakeLocalId(localShardIdx);

                auto shardInfo = Self->ShardInfos.FindPtr(shardIdx);
                if (shardInfo) {
                    it->second->Partitions[shardIdx] = new TSolomonPartitionInfo(partitionId, shardInfo->TabletID);
                } else {
                    it->second->Partitions[shardIdx] = new TSolomonPartitionInfo(partitionId);
                }


                if (!rowset.Next())
                    return false;
            }
        }

        // Read Alter Solomon volumes
        {
            auto rowset = db.Table<Schema::AlterSolomonVolumes>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                auto pathId = TPathId(rowset.GetValue<Schema::AlterSolomonVolumes::OwnerPathId>(),
                                      rowset.GetValue<Schema::AlterSolomonVolumes::LocalPathId>());
                ui64 version = rowset.GetValue<Schema::AlterSolomonVolumes::Version>();

                Y_ABORT_UNLESS(Self->SolomonVolumes.contains(pathId));
                TSolomonVolumeInfo::TPtr solomon = Self->SolomonVolumes.at(pathId);

                Y_ABORT_UNLESS(solomon->AlterData == nullptr);
                solomon->AlterData = solomon->CreateAlter(version);

                if (!rowset.Next())
                    return false;
            }
        }

        // Read Alter Solomon partitions
        {
            auto rowset = db.Table<Schema::AlterSolomonPartitions>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                const auto pathId = TPathId(rowset.GetValue<Schema::AlterSolomonPartitions::OwnerPathId>(),
                                            rowset.GetValue<Schema::AlterSolomonPartitions::LocalPathId>());

                const auto shardIdx = TShardIdx(rowset.GetValue<Schema::AlterSolomonPartitions::ShardOwnerId>(),
                                                rowset.GetValue<Schema::AlterSolomonPartitions::ShardLocalIdx>());

                const ui64 partitionId = rowset.GetValue<Schema::AlterSolomonPartitions::PartitionId>();

                Y_ABORT_UNLESS(Self->SolomonVolumes.contains(pathId));
                TSolomonVolumeInfo::TPtr solomon = Self->SolomonVolumes.at(pathId);
                Y_ABORT_UNLESS(solomon->AlterData);

                if (solomon->Partitions.size() <= partitionId) {
                    Y_ABORT_UNLESS(!solomon->AlterData->Partitions.contains(shardIdx));

                    auto shardInfo = Self->ShardInfos.FindPtr(shardIdx);
                    if (shardInfo) {
                        solomon->AlterData->Partitions[shardIdx] = new TSolomonPartitionInfo(partitionId, shardInfo->TabletID);
                    } else {
                        solomon->AlterData->Partitions[shardIdx] = new TSolomonPartitionInfo(partitionId);
                    }

                } else {
                    //old partition
                    Y_ABORT_UNLESS(solomon->AlterData->Partitions.contains(shardIdx));
                    Y_ABORT_UNLESS(solomon->AlterData->Partitions.at(shardIdx)->PartitionId == partitionId);
                    Y_ABORT_UNLESS(Self->ShardInfos.contains(shardIdx));
                }

                if (!rowset.Next())
                    return false;
            }
        }

        // Read Table Indexes
        {
            TTableIndexRows indexes;
            if (!LoadTableIndexes(db, indexes)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for TableIndexes",
                {"read_records", indexes.size()},
                {"schemeshard", Self->TabletID()},
            );

            // See KIKIMR-25153
            TVector<std::pair<TPathId, ui64>> migratedAlteredIndexes;
            for (auto& rec: indexes) {
                TPathId pathId = std::get<0>(rec);
                ui64 alterVersion = std::get<1>(rec);
                TTableIndexInfo::EType indexType = std::get<2>(rec);
                TTableIndexInfo::EState state = std::get<3>(rec);
                auto description = std::get<4>(rec);

                if (Self->PathsById.contains(pathId)) {
                    TPathElement::TPtr path = Self->PathsById.at(pathId);
                    Y_VERIFY_S(path->IsTableIndex(), "Path is not a table index"
                                   << ", pathId: " << pathId
                                   << ", path type: " << NKikimrSchemeOp::EPathType_Name(path->PathType));

                    Y_ABORT_UNLESS(!Self->Indexes.contains(pathId));
                    Self->Indexes.Set(pathId, new TTableIndexInfo(alterVersion, indexType, state, description));
                } else {
                    migratedAlteredIndexes.emplace_back(pathId, alterVersion);
                }
            }

            // KIKIMR-25153: fixup after altering migrated indexes.
            // Move index version from Schema::TableIndex to Schema::MigratedTableIndex.
            for (const auto& [pathId, alterVersion] : migratedAlteredIndexes) {
                // proper path-id for migrated index has owner-id equal to root schemeshard tablet-id
                TPathId migratedIndexPathId = TPathId(Self->ParentDomainId.OwnerId, pathId.LocalPathId);
                if (Self->Indexes.contains(migratedIndexPathId)) {
                    // update record in Schema::MigratedTableIndex and in memory
                    db.Table<Schema::MigratedTableIndex>().Key(migratedIndexPathId.OwnerId, migratedIndexPathId.LocalPathId).Update(
                        NIceDb::TUpdate<Schema::MigratedTableIndex::AlterVersion>(alterVersion)
                    );
                    Self->Indexes.at(migratedIndexPathId)->AlterVersion = alterVersion;
                    // remove record from Schema::TableIndex
                    db.Table<Schema::TableIndex>().Key(pathId.LocalPathId).Delete();
                }
            }
            migratedAlteredIndexes.clear();

            // Read IndexesAlterData
            {
                auto rowset = db.Table<Schema::TableIndexAlterData>().Range().Select();
                if (!rowset.IsReady())
                    return false;

                while (!rowset.EndOfSet()) {
                    TLocalPathId localPathId = rowset.GetValue<Schema::TableIndexAlterData::PathId>();
                    TPathId pathId(selfId, localPathId);

                    ui64 alterVersion = rowset.GetValue<Schema::TableIndexAlterData::AlterVersion>();
                    TTableIndexInfo::EType indexType = rowset.GetValue<Schema::TableIndexAlterData::IndexType>();
                    TTableIndexInfo::EState state = rowset.GetValue<Schema::TableIndexAlterData::State>();
                    auto description = rowset.GetValue<Schema::TableIndexAlterData::Description>();

                    Y_VERIFY_S(Self->PathsById.contains(pathId), "Path doesn't exist, pathId: " << pathId);
                    TPathElement::TPtr path = Self->PathsById.at(pathId);
                    Y_VERIFY_S(path->IsTableIndex(), "Path is not a table index, pathId: " << pathId);

                    if (!Self->Indexes.contains(pathId)) {
                        Self->Indexes.Set(pathId, TTableIndexInfo::NotExistedYet(indexType));
                    }
                    auto tableIndex = Self->Indexes.at(pathId);
                    Y_ABORT_UNLESS(tableIndex->AlterData == nullptr);
                    Y_ABORT_UNLESS(tableIndex->AlterVersion < alterVersion);
                    tableIndex->AlterData = new TTableIndexInfo(alterVersion, indexType, state, description);

                    Y_VERIFY_S(Self->PathsById.contains(path->ParentPathId), "Parent path is not found"
                                   << ", index pathId: " << pathId
                                   << ", parent pathId: " << path->ParentPathId);
                    TPathElement::TPtr parent = Self->PathsById.at(path->ParentPathId);
                    Y_VERIFY_S(parent->IsTable() || parent->IsColumnTable(), "Parent path is not a table or column table"
                                   << ", index pathId: " << pathId
                                   << ", parent pathId: " << path->ParentPathId);

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }
        }

        // Read Table TableIndexKeys
        {

            TTableIndexKeyRows indexKeys;
            TTableIndexDataRows indexData;
            if (!LoadTableIndexKeys(db, indexKeys)) {
                return false;
            }

            if (!LoadTableIndexDataColumns(db, indexData)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for TableIndexKeys",
                {"read_records", indexKeys.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (const auto& rec: indexKeys) {
                TPathId pathId = std::get<0>(rec);
                ui32 keyId = std::get<1>(rec);
                TString keyName = std::get<2>(rec);

                Y_VERIFY_S(Self->PathsById.contains(pathId), "Path doesn't exist, pathId: " << pathId);
                TPathElement::TPtr path = Self->PathsById.at(pathId);
                Y_VERIFY_S(path->IsTableIndex(), "Path is not a table index, pathId: " << pathId);

                Y_ABORT_UNLESS(Self->Indexes.contains(pathId));
                auto tableIndex = Self->Indexes.at(pathId);

                Y_ABORT_UNLESS(keyId == tableIndex->IndexKeys.size());
                tableIndex->IndexKeys.emplace_back(keyName);
            }

            // See KIKIMR-13300 and restore VERIFY after at least one restart
            TVector<std::pair<TPathId, ui32>> leakedDataColumns;
            for (const auto& rec: indexData) {
                TPathId pathId = std::get<0>(rec);
                ui32 dataId = std::get<1>(rec);
                TString dataName = std::get<2>(rec);

                if (Self->PathsById.contains(pathId)) {
                    TPathElement::TPtr path = Self->PathsById.at(pathId);
                    Y_VERIFY_S(path->IsTableIndex(), "Path is not a table index, pathId: " << pathId);

                    if (Self->Indexes.contains(pathId)) {
                        auto tableIndex = Self->Indexes.at(pathId);

                        Y_ABORT_UNLESS(dataId == tableIndex->IndexDataColumns.size());
                        tableIndex->IndexDataColumns.emplace_back(dataName);
                    } else {
                        leakedDataColumns.emplace_back(pathId, dataId);
                    }
                } else {
                    leakedDataColumns.emplace_back(pathId, dataId);
                }
            }

            for (const auto& pair : leakedDataColumns) {
                db.Table<Schema::TableIndexDataColumns>().Key(pair.first.OwnerId, pair.first.LocalPathId, pair.second).Delete();
            }
            leakedDataColumns.clear();

            // Read TableIndexKeysAlterData
            {
                auto rowset = db.Table<Schema::TableIndexKeysAlterData>().Range().Select();
                if (!rowset.IsReady())
                    return false;

                while (!rowset.EndOfSet()) {
                    TLocalPathId localPathId = rowset.GetValue<Schema::TableIndexKeysAlterData::PathId>();
                    TPathId pathId(selfId, localPathId);

                    ui32 keyId = rowset.GetValue<Schema::TableIndexKeysAlterData::KeyId>();
                    TString keyName = rowset.GetValue<Schema::TableIndexKeysAlterData::KeyName>();

                    Y_VERIFY_S(Self->PathsById.contains(pathId), "Path doesn't exist, pathId: " << pathId);
                    TPathElement::TPtr path = Self->PathsById.at(pathId);
                    Y_VERIFY_S(path->IsTableIndex(), "Path is not a table index, pathId: " << pathId);

                    Y_ABORT_UNLESS(Self->Indexes.contains(pathId));
                    auto tableIndex = Self->Indexes.at(pathId);

                    Y_ABORT_UNLESS(tableIndex->AlterData != nullptr);
                    auto alterData = tableIndex->AlterData;
                    Y_ABORT_UNLESS(tableIndex->AlterVersion < alterData->AlterVersion);

                    Y_ABORT_UNLESS(keyId == alterData->IndexKeys.size());
                    alterData->IndexKeys.emplace_back(keyName);

                    if (!rowset.Next())
                        return false;
                }
            }

            // Read TableIndexDataColumnsAlterData
            {
                TVector<std::pair<TPathId, ui32>> leakedDataColumnsAlterData;
                auto rowset = db.Table<Schema::TableIndexDataColumnsAlterData>().Range().Select();
                if (!rowset.IsReady())
                    return false;

                while (!rowset.EndOfSet()) {
                    TOwnerId ownerId = rowset.GetValue<Schema::TableIndexDataColumnsAlterData::PathOwnerId>();
                    TLocalPathId localPathId = rowset.GetValue<Schema::TableIndexDataColumnsAlterData::PathLocalId>();
                    TPathId pathId(ownerId, localPathId);

                    ui32 dataColId = rowset.GetValue<Schema::TableIndexDataColumnsAlterData::DataColumnId>();
                    TString dataColName = rowset.GetValue<Schema::TableIndexDataColumnsAlterData::DataColumnName>();

                    if (Self->PathsById.contains(pathId)) {
                        TPathElement::TPtr path = Self->PathsById.at(pathId);
                        Y_VERIFY_S(path->IsTableIndex(), "Path is not a table index, pathId: " << pathId);

                        if (Self->Indexes.contains(pathId)) {
                            auto tableIndex = Self->Indexes.at(pathId);

                            Y_ABORT_UNLESS(tableIndex->AlterData != nullptr);
                            auto alterData = tableIndex->AlterData;
                            Y_ABORT_UNLESS(tableIndex->AlterVersion < alterData->AlterVersion);

                            Y_ABORT_UNLESS(dataColId == alterData->IndexDataColumns.size());
                            alterData->IndexDataColumns.emplace_back(dataColName);
                        } else {
                           leakedDataColumnsAlterData.emplace_back(pathId, dataColId);
                        }
                    } else {
                       leakedDataColumnsAlterData.emplace_back(pathId, dataColId);
                    }

                    if (!rowset.Next())
                        return false;
                }
                for (const auto& pair : leakedDataColumnsAlterData) {
                    db.Table<Schema::TableIndexDataColumnsAlterData>().Key(pair.first.OwnerId, pair.first.LocalPathId, pair.second).Delete();
                }
            }
        }

        // Read CdcStream
        {
            auto rowset = db.Table<Schema::CdcStream>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                auto pathId = TPathId(
                    TOwnerId(rowset.GetValue<Schema::CdcStream::OwnerPathId>()),
                    TLocalPathId(rowset.GetValue<Schema::CdcStream::LocalPathId>())
                );
                auto alterVersion = rowset.GetValue<Schema::CdcStream::AlterVersion>();
                auto settings = TCdcStreamSettings()
                    .WithMode(rowset.GetValue<Schema::CdcStream::Mode>())
                    .WithFormat(rowset.GetValue<Schema::CdcStream::Format>())
                    .WithVirtualTimestamps(rowset.GetValueOrDefault<Schema::CdcStream::VirtualTimestamps>(false))
                    .WithResolvedTimestamps(TDuration::MilliSeconds(rowset.GetValueOrDefault<Schema::CdcStream::ResolvedTimestampsIntervalMs>(0)))
                    .WithSchemaChanges(rowset.GetValueOrDefault<Schema::CdcStream::SchemaChanges>(false))
                    .WithAwsRegion(rowset.GetValue<Schema::CdcStream::AwsRegion>())
                    .WithState(rowset.GetValue<Schema::CdcStream::State>())
                    .WithUserSIDs(rowset.GetValueOrDefault<Schema::CdcStream::UserSIDs>(false))
                    .WithTraceIds(rowset.GetValueOrDefault<Schema::CdcStream::TraceIds>(false))
                    .WithCompression(rowset.GetValueOrDefault<Schema::CdcStream::Compression>(NKikimrSchemeOp::ECdcStreamCompressionNone))
                    .WithCompressionLevel(rowset.GetValueOrDefault<Schema::CdcStream::CompressionLevel>(0))
                    .WithPartitioningMode(rowset.GetValueOrDefault<Schema::CdcStream::PartitioningMode>(NKikimrSchemeOp::ECdcStreamPartitioningModeDirect));

                Y_VERIFY_S(Self->PathsById.contains(pathId), "Path doesn't exist, pathId: " << pathId);
                auto path = Self->PathsById.at(pathId);

                Y_VERIFY_S(path->IsCdcStream(), "Path is not a cdc stream"
                    << ", pathId: " << pathId
                    << ", path type: " << NKikimrSchemeOp::EPathType_Name(path->PathType));

                Y_ABORT_UNLESS(!Self->CdcStreams.contains(pathId));
                const auto& stream = Self->CdcStreams.Set(pathId, new TCdcStreamInfo(alterVersion, std::move(settings)));

                if (stream->State == NKikimrSchemeOp::ECdcStreamStateScan) {
                    Y_VERIFY_S(Self->PathsById.contains(path->ParentPathId), "Parent path is not found"
                        << ", cdc stream pathId: " << pathId
                        << ", parent pathId: " << path->ParentPathId);
                    CdcStreamScansToResume[path->ParentPathId].push_back(pathId);
                }

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read CdcStreamAlterData
        {
            auto rowset = db.Table<Schema::CdcStreamAlterData>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                auto pathId = TPathId(
                    TOwnerId(rowset.GetValue<Schema::CdcStreamAlterData::OwnerPathId>()),
                    TLocalPathId(rowset.GetValue<Schema::CdcStreamAlterData::LocalPathId>())
                );
                auto alterVersion = rowset.GetValue<Schema::CdcStreamAlterData::AlterVersion>();
                auto settings = TCdcStreamSettings()
                    .WithMode(rowset.GetValue<Schema::CdcStreamAlterData::Mode>())
                    .WithFormat(rowset.GetValue<Schema::CdcStreamAlterData::Format>())
                    .WithVirtualTimestamps(rowset.GetValueOrDefault<Schema::CdcStreamAlterData::VirtualTimestamps>(false))
                    .WithResolvedTimestamps(TDuration::MilliSeconds(rowset.GetValueOrDefault<Schema::CdcStreamAlterData::ResolvedTimestampsIntervalMs>(0)))
                    .WithSchemaChanges(rowset.GetValueOrDefault<Schema::CdcStreamAlterData::SchemaChanges>(false))
                    .WithAwsRegion(rowset.GetValue<Schema::CdcStreamAlterData::AwsRegion>())
                    .WithState(rowset.GetValue<Schema::CdcStreamAlterData::State>())
                    .WithUserSIDs(rowset.GetValueOrDefault<Schema::CdcStreamAlterData::UserSIDs>(false))
                    .WithTraceIds(rowset.GetValueOrDefault<Schema::CdcStreamAlterData::TraceIds>(false))
                    .WithCompression(rowset.GetValueOrDefault<Schema::CdcStreamAlterData::Compression>(NKikimrSchemeOp::ECdcStreamCompressionNone))
                    .WithCompressionLevel(rowset.GetValueOrDefault<Schema::CdcStreamAlterData::CompressionLevel>(0))
                    .WithPartitioningMode(rowset.GetValueOrDefault<Schema::CdcStreamAlterData::PartitioningMode>(NKikimrSchemeOp::ECdcStreamPartitioningModeDirect));

                Y_VERIFY_S(Self->PathsById.contains(pathId), "Path doesn't exist, pathId: " << pathId);
                auto path = Self->PathsById.at(pathId);

                Y_VERIFY_S(path->IsCdcStream(), "Path is not a cdc stream"
                    << ", pathId: " << pathId
                    << ", path type: " << NKikimrSchemeOp::EPathType_Name(path->PathType));

                if (!Self->CdcStreams.contains(pathId)) {
                    Y_ABORT_UNLESS(alterVersion == 1);
                    Self->CdcStreams.Set(pathId, TCdcStreamInfo::New(settings));
                }

                auto stream = Self->CdcStreams.at(pathId);
                Y_ABORT_UNLESS(stream->AlterData == nullptr);
                Y_ABORT_UNLESS(stream->AlterVersion < alterVersion);
                stream->AlterData = new TCdcStreamInfo(alterVersion, std::move(settings));

                Y_VERIFY_S(Self->PathsById.contains(path->ParentPathId), "Parent path is not found"
                    << ", cdc stream pathId: " << pathId
                    << ", parent pathId: " << path->ParentPathId);
                auto parent = Self->PathsById.at(path->ParentPathId);

                Y_VERIFY_S(parent->IsTable(), "Parent path is not a table"
                    << ", cdc stream pathId: " << pathId
                    << ", parent pathId: " << path->ParentPathId);
                Y_VERIFY_S(Self->Tables.contains(path->ParentPathId), "Parent path is not found in Tables map"
                    << ", cdc stream pathId: " << pathId
                    << ", parent pathId: " << path->ParentPathId);

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read CdcStreamScanShardStatus
        {
            auto rowset = db.Table<Schema::CdcStreamScanShardStatus>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                auto pathId = TPathId(
                    rowset.GetValue<Schema::CdcStreamScanShardStatus::OwnerPathId>(),
                    rowset.GetValue<Schema::CdcStreamScanShardStatus::LocalPathId>()
                );
                auto shardIdx = TShardIdx(
                    rowset.GetValue<Schema::CdcStreamScanShardStatus::OwnerShardIdx>(),
                    rowset.GetValue<Schema::CdcStreamScanShardStatus::LocalShardIdx>()
                );
                auto status = rowset.GetValue<Schema::CdcStreamScanShardStatus::Status>();

                Y_VERIFY_S(Self->CdcStreams.contains(pathId), "Cdc stream not found"
                    << ": pathId# " << pathId);

                auto stream = Self->CdcStreams.at(pathId);
                stream->ScanShards.emplace(shardIdx, status);

                if (status != NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE) {
                    stream->PendingShards.insert(shardIdx);
                } else {
                    stream->DoneShards.insert(shardIdx);
                }

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read DomainsPools
        {
            auto rowset = db.Table<Schema::StoragePools>().Range().Select();
            if (!rowset.IsReady())
                return false;
            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::StoragePools::PathId>();
                TPathId pathId(selfId, localPathId);

                TString name = rowset.GetValue<Schema::StoragePools::PoolName>();
                TString kind = rowset.GetValue<Schema::StoragePools::PoolKind>();

                Y_ABORT_UNLESS(Self->SubDomains.contains(pathId));
                Self->SubDomains.at(pathId)->AddStoragePool(TStoragePool(name, kind));

                if (!rowset.Next())
                    return false;
            }

            // Read DomainsPoolsAlterData
            {
                auto rowset = db.Table<Schema::StoragePoolsAlterData>().Range().Select();
                if (!rowset.IsReady())
                    return false;

                while (!rowset.EndOfSet()) {
                    TLocalPathId localPathId = rowset.GetValue<Schema::StoragePoolsAlterData::PathId>();
                    TPathId pathId(selfId, localPathId);

                    TString name = rowset.GetValue<Schema::StoragePoolsAlterData::PoolName>();
                    TString kind = rowset.GetValue<Schema::StoragePoolsAlterData::PoolKind>();

                    Y_ABORT_UNLESS(Self->SubDomains.contains(pathId));
                    auto subdomainInfo = Self->SubDomains.at(pathId);
                    Y_ABORT_UNLESS(subdomainInfo->GetAlter());
                    subdomainInfo->GetAlter()->AddStoragePool(TStoragePool(name, kind));

                    if (!rowset.Next())
                        return false;
                }
            }
        }

        // Initialize SubDomains
        {
            for(auto item: Self->SubDomains) {
                auto pathId = item.first;
                Y_VERIFY_S(Self->PathsById.contains(pathId), "Unknown pathId: " << pathId);
                auto pathItem = Self->PathsById.at(pathId);
                if (pathItem->Dropped()) {
                    continue;
                }
                if (pathItem->IsRoot() && Self->IsDomainSchemeShard) {
                    continue;
                }
                auto subDomainInfo = item.second;
                subDomainInfo->Initialize(Self->ShardInfos);
                if (subDomainInfo->GetAlter()) {
                    subDomainInfo->GetAlter()->Initialize(Self->ShardInfos);
                }
            }

            if (!Self->IsDomainSchemeShard && Self->SubDomains.contains(Self->RootPathId())) {
                Self->SubDomains.at(Self->RootPathId())->Initialize(Self->ShardInfos);
            }
        }

        // Read BlockStoreVolumes
        {
            auto rowset = db.Table<Schema::BlockStoreVolumes>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::BlockStoreVolumes::PathId>();
                TPathId pathId(selfId, localPathId);

                TBlockStoreVolumeInfo::TPtr volume = new TBlockStoreVolumeInfo();
                {
                    auto cfg = rowset.GetValue<Schema::BlockStoreVolumes::VolumeConfig>();
                    bool parseOk = ParseFromStringNoSizeLimit(volume->VolumeConfig, cfg);
                    Y_ABORT_UNLESS(parseOk);
                }
                volume->AlterVersion = rowset.GetValue<Schema::BlockStoreVolumes::AlterVersion>();
                volume->MountToken = rowset.GetValue<Schema::BlockStoreVolumes::MountToken>();
                volume->TokenVersion = rowset.GetValue<Schema::BlockStoreVolumes::TokenVersion>();
                Self->BlockStoreVolumes.Set(pathId, volume);

                auto it = nbsVolumeShards.find(pathId);
                if (it != nbsVolumeShards.end()) {
                    auto shardIdx = it->second;
                    const auto& shard = Self->ShardInfos[shardIdx];
                    volume->VolumeTabletId = shard.TabletID;
                    volume->VolumeShardIdx = shardIdx;
                }

                if (!rowset.Next())
                    return false;
            }
        }

        // Read BlockStorePartitions
        {
            auto rowset = db.Table<Schema::BlockStorePartitions>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::BlockStorePartitions::PathId>();
                TPathId pathId(selfId, localPathId);

                TLocalShardIdx localShardIdx = rowset.GetValue<Schema::BlockStorePartitions::ShardIdx>();
                TShardIdx shardIdx = Self->MakeLocalId(localShardIdx);

                auto it = Self->BlockStoreVolumes.find(pathId);
                Y_ABORT_UNLESS(it != Self->BlockStoreVolumes.end());
                TBlockStoreVolumeInfo::TPtr volume = it->second;
                Y_ABORT_UNLESS(volume);
                TBlockStorePartitionInfo::TPtr& part = volume->Shards[shardIdx];
                Y_ABORT_UNLESS(!part);
                part.Reset(new TBlockStorePartitionInfo());
                part->PartitionId = rowset.GetValue<Schema::BlockStorePartitions::PartitionId>();
                part->AlterVersion = rowset.GetValue<Schema::BlockStorePartitions::AlterVersion>();
                if (part->AlterVersion <= volume->AlterVersion)
                    ++volume->DefaultPartitionCount; // visible partition

                if (!rowset.Next())
                    return false;
            }
        }

        // Read BlockStoreVolumeAlters
        {
            auto rowset = db.Table<Schema::BlockStoreVolumeAlters>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::BlockStoreVolumeAlters::PathId>();
                TPathId pathId(selfId, localPathId);

                TBlockStoreVolumeInfo::TPtr alterData = new TBlockStoreVolumeInfo();
                {
                    auto cfg = rowset.GetValue<Schema::BlockStoreVolumeAlters::VolumeConfig>();
                    bool parseOk = ParseFromStringNoSizeLimit(alterData->VolumeConfig, cfg);
                    Y_ABORT_UNLESS(parseOk);
                }
                alterData->AlterVersion = rowset.GetValue<Schema::BlockStoreVolumeAlters::AlterVersion>();
                alterData->DefaultPartitionCount = rowset.GetValue<Schema::BlockStoreVolumeAlters::PartitionCount>();

                auto it = Self->BlockStoreVolumes.find(pathId);
                Y_ABORT_UNLESS(it != Self->BlockStoreVolumes.end());
                TBlockStoreVolumeInfo::TPtr volume = it->second;
                Y_ABORT_UNLESS(volume);
                alterData->VolumeTabletId = volume->VolumeTabletId;
                alterData->VolumeShardIdx = volume->VolumeShardIdx;

                Y_ABORT_UNLESS(!volume->AlterData);
                volume->AlterData = std::move(alterData);

                if (!rowset.Next())
                    return false;
            }
        }

        // Read FileStoreInfos
        {
            auto rowset = db.Table<Schema::FileStoreInfos>().Range().Select();
            if (!rowset.IsReady())
                return false;

            while (!rowset.EndOfSet()) {
                TLocalPathId localPathId = rowset.GetValue<Schema::FileStoreInfos::PathId>();
                TPathId pathId(selfId, localPathId);

                TFileStoreInfo::TPtr fs = new TFileStoreInfo();
                {
                    auto cfg = rowset.GetValue<Schema::FileStoreInfos::Config>();
                    bool parseOk = ParseFromStringNoSizeLimit(fs->Config, cfg);
                    Y_ABORT_UNLESS(parseOk);
                    fs->Version = rowset.GetValueOrDefault<Schema::FileStoreInfos::Version>();
                }
                Self->FileStoreInfos.Set(pathId, fs);

                auto it = fileStoreShards.find(pathId);
                if (it != fileStoreShards.end()) {
                    TShardIdx shardIdx = it->second;
                    const auto& shard = Self->ShardInfos[shardIdx];
                    fs->IndexShardIdx = shardIdx;
                    fs->IndexTabletId = shard.TabletID;
                }

                if (!rowset.Next())
                    return false;
            }

            // Read FileStoreAlters
            {
                auto rowset = db.Table<Schema::FileStoreAlters>().Range().Select();
                if (!rowset.IsReady())
                    return false;

                while (!rowset.EndOfSet()) {
                    TLocalPathId localPathId = rowset.GetValue<Schema::FileStoreAlters::PathId>();
                    TPathId pathId(selfId, localPathId);

                    auto it = Self->FileStoreInfos.find(pathId);
                    Y_ABORT_UNLESS(it != Self->FileStoreInfos.end());

                    TFileStoreInfo::TPtr fs = it->second;
                    Y_ABORT_UNLESS(fs);

                    {
                        fs->AlterConfig = MakeHolder<NKikimrFileStore::TConfig>();
                        auto cfg = rowset.GetValue<Schema::FileStoreAlters::Config>();
                        bool parseOk = ParseFromStringNoSizeLimit(*fs->AlterConfig, cfg);
                        Y_ABORT_UNLESS(parseOk);
                        fs->AlterVersion = rowset.GetValue<Schema::FileStoreAlters::Version>();
                    }

                    if (!rowset.Next())
                        return false;
                }
            }
        }

        // Read KesusInfos
        {
            TKesusInfosRows kesusRows;
            if (!LoadKesusInfos(db, kesusRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for KesusInfos",
                {"read_records", kesusRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (const auto& rec: kesusRows) {
                const TPathId& pathId = std::get<0>(rec);
                const TString& config = std::get<1>(rec);
                const ui64& version = std::get<2>(rec);

                TKesusInfo::TPtr kesus = new TKesusInfo();
                {
                    bool parseOk = ParseFromStringNoSizeLimit(kesus->Config, config);
                    Y_ABORT_UNLESS(parseOk);
                    kesus->Version = version;
                }
                Self->KesusInfos.Set(pathId, kesus);

                auto it = kesusShards.find(pathId);
                if (it != kesusShards.end()) {
                    const auto& shardIdx = it->second;
                    const auto& shard = Self->ShardInfos[shardIdx];
                    kesus->KesusShardIdx = shardIdx;
                    kesus->KesusTabletId = shard.TabletID;
                }
            }
        }

        // Read KesusAlters
        {
            TKesusAlterRows kesusAlterRows;
            if (!LoadKesusAlters(db, kesusAlterRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for KesusAlters",
                {"read_records", kesusAlterRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (const auto& rec: kesusAlterRows) {
                const TPathId& pathId = std::get<0>(rec);
                const TString& config = std::get<1>(rec);
                const ui64& version = std::get<2>(rec);

                auto it = Self->KesusInfos.find(pathId);
                Y_ABORT_UNLESS(it != Self->KesusInfos.end());
                TKesusInfo::TPtr kesus = it->second;
                Y_ABORT_UNLESS(kesus);
                {
                    kesus->AlterConfig.Reset(new Ydb::Coordination::Config);
                    bool parseOk = ParseFromStringNoSizeLimit(*kesus->AlterConfig, config);
                    Y_ABORT_UNLESS(parseOk);
                    kesus->AlterVersion = version;
                }
            }
        }

        TVector<TOperationId> splitOpIds;
        TVector<TOperationId> forceDropOpIds;
        THashSet<TPathId> pathsUnderOperation;
        // Orphaned in-flight txs skipped under TolerateOrphanedPaths: their
        // rows are removed so recovery converges and the control can be
        // disabled afterwards
        THashSet<TOperationId> skippedOrphanTxs;
        THashSet<TTxId> skippedOrphanTxIds;

        // Read in-flight txid
        {
            auto txInFlightRowset = db.Table<Schema::TxInFlightV2>().Range().Select();
            if (!txInFlightRowset.IsReady())
                return false;
            while (!txInFlightRowset.EndOfSet()) {
                auto operationId = TOperationId(txInFlightRowset.GetValue<Schema::TxInFlightV2::TxId>(),
                                                txInFlightRowset.GetValue<Schema::TxInFlightV2::TxPartId>());

                TTxState& txState = Self->TxInFlight[operationId];

                txState.TxType =        (TTxState::ETxType)txInFlightRowset.GetValue<Schema::TxInFlightV2::TxType>();

                txState.State =         (TTxState::ETxState)txInFlightRowset.GetValue<Schema::TxInFlightV2::State>();

                TLocalPathId ownerTarget =  txInFlightRowset.GetValue<Schema::TxInFlightV2::TargetOwnerPathId>();
                TLocalPathId localTarget =  txInFlightRowset.GetValue<Schema::TxInFlightV2::TargetPathId>();
                txState.TargetPathId = ownerTarget == InvalidOwnerId
                    ? TPathId(selfId, localTarget)
                    : TPathId(ownerTarget, localTarget);

                txState.MinStep =       txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::MinStep>(InvalidStepId);
                txState.PlanStep =      txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::PlanStep>(InvalidStepId);

                TString extraData =     txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::ExtraBytes>("");
                txState.StartTime =     TInstant::MicroSeconds(txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::StartTime>());
                txState.DataTotalSize = txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::DataTotalSize>(0);
                txState.Cancel = txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::CancelBackup>(false);
                txState.BuildIndexId =  txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::BuildIndexId>();

                txState.SourcePathId =  TPathId(txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::SourceOwnerId>(),
                                                txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::SourceLocalPathId>());
                txState.NeedUpdateObject = txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::NeedUpdateObject>(false);
                txState.NeedSyncHive = txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::NeedSyncHive>(false);
                txState.LoadSplitLineage = txInFlightRowset.GetValueOrDefault<Schema::TxInFlightV2::LoadSplitLineage>(false);

                if (Self->TolerateOrphanedPaths) {
                    const bool orphanTarget = !Self->PathsById.contains(txState.TargetPathId);
                    const bool orphanSource = bool(txState.SourcePathId) && !Self->PathsById.contains(txState.SourcePathId);
                    if (orphanTarget || orphanSource) {
                        YDB_LOG_ERROR_CTX(ctx, "TTxInit for TxInFlight: path element not found, skipping tx restore and removing its rows",
                            {"orphanType", orphanTarget ? "target" : "source"},
                            {"txId", operationId.GetTxId()},
                            {"partId", operationId.GetSubTxId()},
                            {"TxType", TTxState::TypeName(txState.TxType)},
                            {"pathId", orphanTarget ? txState.TargetPathId : txState.SourcePathId},
                        );
                        Self->PersistRemoveTx(db, operationId, txState);
                        skippedOrphanTxs.insert(operationId);
                        skippedOrphanTxIds.insert(operationId.GetTxId());
                        Self->TxInFlight.erase(operationId);
                        if (!txInFlightRowset.Next())
                            return false;
                        continue;
                    }
                }

                if ((txState.TxType == TTxState::TxCopyTable || txState.TxType == TTxState::TxReadOnlyCopyColumnTable) && txState.SourcePathId) {
                    Y_ABORT_UNLESS(txState.SourcePathId);
                    TPathElement::TPtr srcPath = Self->PathsById.at(txState.SourcePathId);
                    Y_VERIFY_S(srcPath, "Null path element, pathId: " << txState.SourcePathId);

                    // CopyTable source must not be altered or dropped while the Tx is in progress
                    if (!srcPath->Dropped()) {
                        srcPath->PathState = TPathElement::EPathState::EPathStateCopying;
                    }
                }

                if (txState.TxType == TTxState::TxMoveTable || txState.TxType == TTxState::TxMoveTableIndex || txState.TxType == TTxState::TxMoveSequence || txState.TxType == TTxState::TxMoveLocalIndex) {
                    Y_ABORT_UNLESS(txState.SourcePathId);
                    TPathElement::TPtr srcPath = Self->PathsById.at(txState.SourcePathId);
                    Y_VERIFY_S(srcPath, "Null path element, pathId: " << txState.SourcePathId);

                    // Moving source must not be altered or dropped while the Tx is in progress
                    if (!srcPath->Dropped()) {
                        srcPath->PathState = TPathElement::EPathState::EPathStateMoving;
                    }
                }

                if (txState.SourcePathId) {
                    auto srcPathIt = Self->PathsById.find(txState.SourcePathId);
                    Y_VERIFY_S(srcPathIt != Self->PathsById.end(), "Source path element not found for in-flight tx"
                        << ", txId: " << operationId.GetTxId()
                        << ", TxType: " << TTxState::TypeName(txState.TxType)
                        << ", pathId: " << txState.SourcePathId);
                    Y_VERIFY_S(srcPathIt->second, "Null path element, pathId: " << txState.SourcePathId);
                }
                txState.AcquirePathRefs(Self);

                if (txState.TxType == TTxState::TxCreateSubDomain) {
                    Y_ABORT_UNLESS(Self->SubDomains.contains(txState.TargetPathId));
                    auto subDomainInfo = Self->SubDomains.at(txState.TargetPathId);
                    if (txState.State <= TTxState::Propose) {
                        Y_ABORT_UNLESS(subDomainInfo->GetAlter());
                    }
                } else if (txState.TxType == TTxState::TxSplitTablePartition || txState.TxType == TTxState::TxMergeTablePartition) {
                    Y_ABORT_UNLESS(!extraData.empty(), "Split Tx must have non-empty split description");
                    txState.SplitDescription = std::make_shared<NKikimrTxDataShard::TSplitMergeDescription>();
                    bool deserializeRes = ParseFromStringNoSizeLimit(*txState.SplitDescription, extraData);
                    Y_ABORT_UNLESS(deserializeRes);
                    splitOpIds.push_back(operationId);
                } else if (txState.TxType == TTxState::TxFinalizeBuildIndex) {
                    if (!extraData.empty()) {
                        txState.BuildIndexOutcome = std::make_shared<NKikimrSchemeOp::TBuildIndexOutcome>();
                        bool deserializeRes = ParseFromStringNoSizeLimit(*txState.BuildIndexOutcome, extraData);
                        Y_ABORT_UNLESS(deserializeRes);
                    }
                } else if (txState.TxType == TTxState::TxAlterTable) {
                    if (txState.State <= TTxState::Propose) {
                        // If state is >=Propose then alter has already been applied to the table
                        // and AlterData should be cleared

                        TPathId tablePathId = txState.TargetPathId;

                        Y_VERIFY_S(Self->PathsById.contains(tablePathId), "Path doesn't exist, pathId: " << tablePathId);
                        Y_VERIFY_S(Self->PathsById.at(tablePathId)->IsTable(), "Path is not a table, pathId: " << tablePathId);
                        Y_VERIFY_S(Self->Tables.FindPtr(tablePathId), "Table doesn't exist, pathId: " << tablePathId);

                        // legacy, ???
                        Y_ABORT_UNLESS(Self->Tables.contains(tablePathId));
                        TTableInfo::TPtr tableInfo = Self->Tables.at(tablePathId);
                        tableInfo->InitAlterData();
                        tableInfo->DeserializeAlterExtraData(extraData);
                    }
                } else if (txState.TxType == TTxState::TxBackup || txState.TxType == TTxState::TxRestore) {
                    auto byShardBackupStatus = db.Table<Schema::ShardBackupStatus>().Range(operationId.GetTxId()).Select();
                    auto byMigratedShardBackupStatus = db.Table<Schema::MigratedShardBackupStatus>().Range(operationId.GetTxId()).Select();
                    auto byTxShardStatus = db.Table<Schema::TxShardStatus>().Range(operationId.GetTxId()).Select();

                    TShardBackupStatusRows statuses;
                    if (!LoadBackupStatusesImpl(statuses, byShardBackupStatus, byMigratedShardBackupStatus, byTxShardStatus)) {
                        return false;
                    }

                    for (auto& rec : statuses) {
                        auto shardIdx = std::get<1>(rec);
                        auto success = std::get<2>(rec);
                        auto error = std::get<3>(rec);
                        auto bytes = std::get<4>(rec);
                        auto rows = std::get<5>(rec);
                        auto digest = std::get<6>(rec);

                        txState.ShardStatuses[shardIdx] = TTxState::TShardStatus(
                            success, std::move(error), bytes, rows, std::move(digest));
                    }
                } else if (txState.TxType == TTxState::TxDropReplication || txState.TxType == TTxState::TxDropReplicationCascade) {
                    if (!extraData.empty()) {
                        NKikimrSchemeOp::TDrop drop;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(drop, extraData));
                        txState.ReplicationSourceCleanup = drop.GetReplicationSourceCleanup();
                    }
                } else if (txState.TxType == TTxState::TxForceDropSubDomain || txState.TxType == TTxState::TxForceDropExtSubDomain) {
                    forceDropOpIds.push_back(operationId);
                } else if (txState.TxType == TTxState::TxAlterUserAttributes) {
                    Y_VERIFY_S(Self->PathsById.contains(txState.TargetPathId), "Unknown pathId: " << txState.TargetPathId);
                    TPathElement::TPtr path = Self->PathsById.at(txState.TargetPathId);
                    if (!path->UserAttrs->AlterData) {
                        path->UserAttrs->AlterData = new TUserAttributes(path->UserAttrs->AlterVersion + 1);
                    }
                } else if (txState.TxType == TTxState::TxCopyTable || txState.TxType == TTxState::TxReadOnlyCopyColumnTable) {
                    if (!extraData.empty()) {
                        NKikimrSchemeOp::TGenericTxInFlyExtraData proto;
                        bool deserializeRes = ParseFromStringNoSizeLimit(proto, extraData);
                        Y_ABORT_UNLESS(deserializeRes);
                        txState.CdcPathId = TPathId::FromProto(proto.GetTxCopyTableExtraData().GetCdcPathId());
                        if (proto.GetTxCopyTableExtraData().HasTargetPathTargetState()) {
                            txState.TargetPathTargetState = proto.GetTxCopyTableExtraData().GetTargetPathTargetState();
                        }
                    }
                } else if (txState.TxType == TTxState::TxChangePathState) {
                    if (!extraData.empty()) {
                        NKikimrSchemeOp::TGenericTxInFlyExtraData proto;
                        bool deserializeRes = ParseFromStringNoSizeLimit(proto, extraData);
                        Y_ABORT_UNLESS(deserializeRes);
                        if (proto.GetTxCopyTableExtraData().HasTargetPathTargetState()) {
                            txState.TargetPathTargetState = proto.GetTxCopyTableExtraData().GetTargetPathTargetState();
                        }
                    }
                } else if (txState.TxType == TTxState::TxRotateCdcStreamAtTable) {
                    if (!extraData.empty()) {
                        NKikimrSchemeOp::TGenericTxInFlyExtraData proto;
                        bool deserializeRes = ParseFromStringNoSizeLimit(proto, extraData);
                        Y_ABORT_UNLESS(deserializeRes);
                        txState.CdcPathId = TPathId::FromProto(proto.GetTxCopyTableExtraData().GetCdcPathId());
                    }
                } else if (txState.TxType == TTxState::TxCreateCdcStreamAtTable ||
                           txState.TxType == TTxState::TxCreateCdcStreamAtTableWithInitialScan ||
                           txState.TxType == TTxState::TxAlterCdcStreamAtTable ||
                           txState.TxType == TTxState::TxAlterCdcStreamAtTableDropSnapshot ||
                           txState.TxType == TTxState::TxDropCdcStreamAtTable ||
                           txState.TxType == TTxState::TxDropCdcStreamAtTableDropSnapshot) {
                    if (!extraData.empty()) {
                        NKikimrSchemeOp::TGenericTxInFlyExtraData proto;
                        bool deserializeRes = ParseFromStringNoSizeLimit(proto, extraData);
                        Y_ABORT_UNLESS(deserializeRes);
                        txState.CdcPathId = TPathId::FromProto(proto.GetTxCopyTableExtraData().GetCdcPathId());
                    }
                }

                Y_ABORT_UNLESS(txState.TxType != TTxState::TxInvalid);
                Y_ABORT_UNLESS(txState.State != TTxState::Invalid);

                // Change path state (cause there's a transaction on it)
                // It's possible to restore Create or Alter TX on dropped PathId. Preserve 'NotExists' state.
                Y_VERIFY_S(Self->PathsById.contains(txState.TargetPathId), "No path element"
                               << ", txId: " << operationId.GetTxId()
                               << ", pathId: " << txState.TargetPathId);
                TPathElement::TPtr path = Self->PathsById.at(txState.TargetPathId);
                Y_VERIFY_S(path, "No path element for Tx: " <<  operationId.GetTxId() << ", pathId: " << txState.TargetPathId);
                path->PathState = CalcPathState(txState.TxType, path->PathState);

                if (path->PathState == TPathElement::EPathState::EPathStateDrop) {
                    path->DropTxId = operationId.GetTxId();
                }

                if (txState.TxType != TTxState::TxSplitTablePartition && txState.TxType != TTxState::TxMergeTablePartition) {
                    path->LastTxId = operationId.GetTxId();
                }

                // Remember which paths are still under operation
                pathsUnderOperation.insert(txState.TargetPathId);

                if (CdcStreamScansToResume.contains(txState.TargetPathId)) {
                    CdcStreamScansToResume.erase(txState.TargetPathId);
                }

                YDB_LOG_DEBUG_CTX(ctx, "Adjusted PathState",
                    {"pathId", txState.TargetPathId},
                    {"name", path->Name.data()},
                    {"state", NKikimrSchemeOp::EPathState_Name(path->PathState)},
                    {"txId", operationId.GetTxId()},
                    {"TxType", TTxState::TypeName(txState.TxType)},
                    {"LastTxId", path->LastTxId},
                );

                if (!Self->Operations.contains(operationId.GetTxId())) {
                    Self->Operations[operationId.GetTxId()] = new TOperation(operationId.GetTxId());
                }

                TOperation::TPtr operation = Self->Operations.at(operationId.GetTxId());
                Y_ABORT_UNLESS(operationId.GetSubTxId() == operation->Parts.size());
                TOperationContext context{Self, txc, ctx, OnComplete, DbChanges};
                ISubOperation::TPtr part = operation->RestorePart(txState.TxType, txState.State, context);
                ++(operation->PreparedParts);
                operation->AddPart(part);

                if (!txInFlightRowset.Next())
                    return false;
            }
        }

        // Read olap stores
        {
            auto rowset = db.Table<Schema::OlapStores>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::OlapStores::PathId>());
                ui64 alterVersion = rowset.GetValue<Schema::OlapStores::AlterVersion>();
                NKikimrSchemeOp::TColumnStoreDescription description;
                Y_ABORT_UNLESS(description.ParseFromString(rowset.GetValue<Schema::OlapStores::Description>()));
                NKikimrSchemeOp::TColumnStoreSharding sharding;
                Y_ABORT_UNLESS(sharding.ParseFromString(rowset.GetValue<Schema::OlapStores::Sharding>()));

                TOlapStoreInfo::TPtr storeInfo = std::make_shared<TOlapStoreInfo>(alterVersion, std::move(sharding));
                storeInfo->ParseFromLocalDB(description);
                Self->OlapStores.Set(pathId, storeInfo);
                Self->SetPartitioning(pathId, Self->OlapStores.at(pathId));

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read olap stores (alters)
        {
            auto rowset = db.Table<Schema::OlapStoresAlters>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::OlapStoresAlters::PathId>());
                ui64 alterVersion = rowset.GetValue<Schema::OlapStoresAlters::AlterVersion>();
                NKikimrSchemeOp::TColumnStoreDescription description;
                Y_ABORT_UNLESS(description.ParseFromString(rowset.GetValue<Schema::OlapStoresAlters::Description>()));
                NKikimrSchemeOp::TColumnStoreSharding sharding;
                Y_ABORT_UNLESS(sharding.ParseFromString(rowset.GetValue<Schema::OlapStoresAlters::Sharding>()));
                TMaybe<NKikimrSchemeOp::TAlterColumnStore> alterBody;
                if (rowset.HaveValue<Schema::OlapStoresAlters::AlterBody>()) {
                    Y_ABORT_UNLESS(alterBody.ConstructInPlace().ParseFromString(rowset.GetValue<Schema::OlapStoresAlters::AlterBody>()));
                }

                Y_VERIFY_S(Self->OlapStores.contains(pathId),
                    "Cannot load alter for olap store " << pathId);

                TOlapStoreInfo::TPtr storeInfo = std::make_shared<TOlapStoreInfo>(alterVersion, std::move(sharding), std::move(alterBody));
                storeInfo->ParseFromLocalDB(description);
                Self->OlapStores.at(pathId)->AlterData = storeInfo;

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read olap tables
        {
            auto rowset = db.Table<Schema::ColumnTables>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::ColumnTables::PathId>());
                ui64 alterVersion = rowset.GetValue<Schema::ColumnTables::AlterVersion>();
                NKikimrSchemeOp::TColumnTableDescription description;
                Y_ABORT_UNLESS(description.ParseFromString(rowset.GetValue<Schema::ColumnTables::Description>()));
                Y_ABORT_UNLESS(description.MutableSharding()->ParseFromString(rowset.GetValue<Schema::ColumnTables::Sharding>()));
                if (rowset.HaveValue<Schema::ColumnTables::MultiColumnStatistics>()) {
                    NKikimrSchemeOp::TColumnTableDescription statisticsHolder;
                    Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(statisticsHolder,
                        rowset.GetValue<Schema::ColumnTables::MultiColumnStatistics>()));
                    description.MutableMultiColumnStatistics()->Swap(statisticsHolder.MutableMultiColumnStatistics());
                }
                TMaybe<NKikimrSchemeOp::TColumnStoreSharding> storeSharding;
                if (rowset.HaveValue<Schema::ColumnTables::StandaloneSharding>()) {
                    Y_ABORT_UNLESS(storeSharding.ConstructInPlace().ParseFromString(
                        rowset.GetValue<Schema::ColumnTables::StandaloneSharding>()));
                }

                auto tableInfo = Self->ColumnTables.BuildNew(pathId, std::make_shared<TColumnTableInfo>(alterVersion,
                    std::move(description), std::move(storeSharding)));
                Self->AcquireOwnDbRef(pathId, "type info record");

                if (!tableInfo->IsStandalone()) {
                    auto itStore = Self->OlapStores.find(tableInfo->GetOlapStorePathIdVerified());
                    if (itStore != Self->OlapStores.end()) {
                        itStore->second->ColumnTables.insert(pathId);
                        if (pathsUnderOperation.contains(pathId)) {
                            itStore->second->ColumnTablesUnderOperation.insert(pathId);
                        }
                    }
                }

                if (rowset.HaveValue<Schema::ColumnTables::IsRestore>()) {
                    tableInfo->IsRestore = rowset.GetValue<Schema::ColumnTables::IsRestore>();
                }

                if (rowset.HaveValue<Schema::ColumnTables::IsReadOnly>()) {
                    tableInfo->IsReadOnly = rowset.GetValue<Schema::ColumnTables::IsReadOnly>();
                }

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read olap tables (alters)
        {
            auto rowset = db.Table<Schema::ColumnTablesAlters>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::ColumnTablesAlters::PathId>());
                ui64 alterVersion = rowset.GetValue<Schema::ColumnTablesAlters::AlterVersion>();
                NKikimrSchemeOp::TColumnTableDescription description;
                Y_ABORT_UNLESS(description.ParseFromString(rowset.GetValue<Schema::ColumnTablesAlters::Description>()));
                Y_ABORT_UNLESS(description.MutableSharding()->ParseFromString(rowset.GetValue<Schema::ColumnTablesAlters::Sharding>()));
                if (rowset.HaveValue<Schema::ColumnTablesAlters::MultiColumnStatistics>()) {
                    NKikimrSchemeOp::TColumnTableDescription statisticsHolder;
                    Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(statisticsHolder,
                        rowset.GetValue<Schema::ColumnTablesAlters::MultiColumnStatistics>()));
                    description.MutableMultiColumnStatistics()->Swap(statisticsHolder.MutableMultiColumnStatistics());
                }
                TMaybe<NKikimrSchemeOp::TAlterColumnTable> alterBody;
                if (rowset.HaveValue<Schema::ColumnTablesAlters::AlterBody>()) {
                    Y_ABORT_UNLESS(alterBody.ConstructInPlace().ParseFromString(rowset.GetValue<Schema::ColumnTablesAlters::AlterBody>()));
                }
                TMaybe<NKikimrSchemeOp::TColumnStoreSharding> storeSharding;
                if (rowset.HaveValue<Schema::ColumnTablesAlters::StandaloneSharding>()) {
                    Y_ABORT_UNLESS(storeSharding.ConstructInPlace().ParseFromString(
                        rowset.GetValue<Schema::ColumnTablesAlters::StandaloneSharding>()));
                }

                Y_VERIFY_S(Self->ColumnTables.contains(pathId),
                    "Cannot load alter for olap table " << pathId);

                TColumnTableInfo::TPtr alterData = std::make_shared<TColumnTableInfo>(alterVersion,
                    std::move(description), std::move(storeSharding), std::move(alterBody));
                auto ctInfo = Self->ColumnTables.TakeVerified(pathId);
                ctInfo->AlterData = alterData;

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read tx's shards
        {
            TTxShardsRows txShardsRows;
            if (!LoadTxShards(db, txShardsRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for TxShards",
                {"read_records", txShardsRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (auto& rec: txShardsRows) {
                TOperationId operationId = std::get<0>(rec);
                TShardIdx shardIdx = std::get<1>(rec);;
                TTxState::ETxState operation = std::get<2>(rec);

                TTxState* txState = Self->FindTx(operationId);
                if (!txState && skippedOrphanTxs.contains(operationId)) {
                    Self->PersistRemoveTxShard(db, operationId, shardIdx);
                    continue;
                }
                Y_VERIFY_S(txState, "There's shard for unknown Operation"
                               << ", shardIdx: " << shardIdx
                               << ", txId: " << operationId.GetTxId());

                // shard no present in ShardInfos if it is deleted, type unknown
                auto type = Self->ShardInfos.contains(shardIdx) ? Self->ShardInfos.at(shardIdx).TabletType : ETabletType::TypeInvalid;
                txState->Shards.emplace_back(TTxState::TShardOperation(shardIdx, type, operation));

                if (!Self->ShardInfos.contains(shardIdx)) {
                    if (txState->CanDeleteParts()
                        || ((txState->TxType == TTxState::TxAlterTable || txState->TxType == TTxState::TxCopyTable || txState->TxType == TTxState::TxReadOnlyCopyColumnTable) //KIKIMR-7723
                            && (txState->State == TTxState::Waiting || txState->State == TTxState::CreateParts)))
                    {
                        YDB_LOG_INFO_CTX(ctx, "Already deleted shard in operation",
                            {"shardIdx", shardIdx},
                            {"txId", operationId.GetTxId()},
                            {"TxType", TTxState::TypeName(txState->TxType)},
                            {"TxState", TTxState::StateName(txState->State)},
                        );
                    } else {
                        Y_VERIFY_S(Self->ShardInfos.contains(shardIdx), "Unknown shard"
                                       << ", shardIdx: " << shardIdx
                                       << ", txId: " << operationId.GetTxId()
                                       << ", TxType: " << TTxState::TypeName(txState->TxType)
                                       << ", TxState: " << TTxState::StateName(txState->State));
                    }
                } else { // remove that branch since we sure in persisting SourcePathId
                    // Figure out source path id for the Tx (for CopyTable)
                    if (!Self->SharedShards.contains(shardIdx) &&
                        Self->ShardInfos.at(shardIdx).PathId != txState->TargetPathId &&
                        !txState->SourcePathId &&
                        txState->TxType != TTxState::TxForceDropSubDomain &&
                        txState->TxType != TTxState::TxForceDropExtSubDomain &&
                        txState->TxType != TTxState::TxCreateColumnTable &&
                        txState->TxType != TTxState::TxAlterColumnTable &&
                        txState->TxType != TTxState::TxDropColumnTable &&
                        txState->TxType != TTxState::TxCreateSequence &&
                        txState->TxType != TTxState::TxAlterSequence &&
                        txState->TxType != TTxState::TxDropSequence &&
                        txState->TxType != TTxState::TxCreateReplication &&
                        txState->TxType != TTxState::TxAlterReplication &&
                        txState->TxType != TTxState::TxDropReplication &&
                        txState->TxType != TTxState::TxDropReplicationCascade
                    )
                    {
                        Y_VERIFY_S(txState->TxType == TTxState::TxCopyTable || txState->TxType == TTxState::TxReadOnlyCopyColumnTable, "Only CopyTable Tx can have participating shards from a different table"
                                       << ", txId: " << operationId.GetTxId()
                                       << ", targetPathId: " << txState->TargetPathId
                                       << ", shardIdx: " << shardIdx
                                       << ", shardPathId: " << Self->ShardInfos.at(shardIdx).PathId);

                        txState->SourcePathId = Self->ShardInfos.at(shardIdx).PathId;
                        Y_ABORT_UNLESS(txState->SourcePathId != InvalidPathId);
                        Y_VERIFY_S(Self->PathsById.contains(txState->SourcePathId), "No source path element for Operation"
                                     << ", txId: " << operationId.GetTxId()
                                     << ", pathId: " << txState->SourcePathId);

                        TPathElement::TPtr srcPath = Self->PathsById.at(txState->SourcePathId);
                        Y_VERIFY_S(srcPath, "Null path element, pathId: " << txState->SourcePathId);

                        // CopyTable source must not be altered or dropped while the Tx is in progress
                        if (!srcPath->Dropped()) {
                            srcPath->PathState = TPathElement::EPathState::EPathStateCopying;
                        }
                        txState->SourcePathRef.Reset(Self, txState->SourcePathId, "transaction source path");
                    }
                }
            }
        }

        // After all shard operations are loaded we can fill range ends for shards participating in split operations
        // and register shards as busy
        for (TOperationId opId : splitOpIds) {
            THashMap<TShardIdx, TString> shardIdxToRangeEnd;
            TTxState* txState = Self->FindTx(opId);
            Y_VERIFY_S(txState, "No txState for split/merge opId, txId: " << opId.GetTxId());
            Y_ABORT_UNLESS(txState->SplitDescription);

            Y_ABORT_UNLESS(Self->Tables.contains(txState->TargetPathId));
            TTableInfo::TPtr tableInfo = Self->Tables.at(txState->TargetPathId);
            tableInfo->RegisterSplitMergeOp(opId, *txState);

            for (ui32 i = 0; i < txState->SplitDescription->DestinationRangesSize(); ++i) {
                const auto& dst = txState->SplitDescription->GetDestinationRanges(i);
                auto localShardIdx = TLocalShardIdx(dst.GetShardIdx());
                auto shardIdx = Self->MakeLocalId(localShardIdx);
                shardIdxToRangeEnd[shardIdx] = dst.GetKeyRangeEnd();
            }
            for (TTxState::TShardOperation& shardOp : txState->Shards) {
                if (shardOp.Operation == TTxState::CreateParts) {
                    Y_ABORT_UNLESS(shardIdxToRangeEnd.contains(shardOp.Idx));
                    shardOp.RangeEnd = shardIdxToRangeEnd.at(shardOp.Idx);
                }
            }
        }

        //after all txs and splitTxs was loaded and processed, it is valid to initiate force drops
        for (TOperationId opId: forceDropOpIds) {
            TTxState* txState = Self->FindTx(opId);
            Y_ABORT_UNLESS(txState);
            auto paths = Self->ListSubTree(txState->TargetPathId, ctx);
            Self->MarkAsDropping(paths, opId.GetTxId(), ctx);
        }

        // Read txid dependencies
        {
            auto txDependenciesRowset = db.Table<Schema::TxDependencies>().Range().Select();
            if (!txDependenciesRowset.IsReady())
                return false;

            while (!txDependenciesRowset.EndOfSet()) {
                auto txId = txDependenciesRowset.GetValue<Schema::TxDependencies::TxId>();
                auto dependentTxId = txDependenciesRowset.GetValue<Schema::TxDependencies::DependentTxId>();

                if ((!Self->Operations.contains(txId) && skippedOrphanTxIds.contains(txId))
                    || (!Self->Operations.contains(dependentTxId) && skippedOrphanTxIds.contains(dependentTxId)))
                {
                    Self->PersistRemoveTxDependency(db, txId, dependentTxId);
                    if (!txDependenciesRowset.Next())
                        return false;
                    continue;
                }

                Y_VERIFY_S(Self->Operations.contains(txId), "Parent operation is not found"
                                                            << ", parent txId " << txId
                                                            << ", dependentTxId " << dependentTxId);

                Y_VERIFY_S(Self->Operations.contains(dependentTxId), "Dependent operation is not found"
                                                                     << ", dependent txId:" << dependentTxId
                                                                     << ", parent txId " << txId);

                Self->Operations.at(txId)->DependentOperations.insert(dependentTxId);
                Self->Operations.at(dependentTxId)->WaitOperations.insert(txId);

                if (!txDependenciesRowset.Next())
                    return false;
            }
        }

        // Read shards to delete
        {
            TShardsToDeleteRows shardsToDelete;
            if (!LoadShardsToDelete(db, shardsToDelete)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for ShardToDelete",
                {"read_records", shardsToDelete.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (auto& rec: shardsToDelete) {
                OnComplete.DeleteShard(std::get<0>(rec));
            }
        }

        // Read system shards to delete
        {
            TShardsToDeleteRows shardsToDelete;
            if (!LoadSystemShardsToDelete(db, shardsToDelete)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for SystemShardToDelete",
                {"read_records", shardsToDelete.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (auto& rec: shardsToDelete) {
                OnComplete.DeleteSystemShard(std::get<0>(rec));
            }
        }

        // Read backup settings
        {
            TBackupSettingsRows backupSettings;
            if (!LoadBackupSettings(db, backupSettings)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for BackupSettings",
                {"read_records", backupSettings.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (auto& rec: backupSettings) {
                TPathId pathId = std::get<0>(rec);
                TString tableName = std::get<1>(rec);
                TString ytSerializedSettings = std::get<2>(rec);
                TString s3SerializedSettings = std::get<3>(rec);
                TString scanSettings = std::get<4>(rec);
                bool needToBill = std::get<5>(rec);
                TString tableDesc = std::get<6>(rec);
                ui32 nRetries = std::get<7>(rec);
                bool enableChecksums = std::get<8>(rec);
                bool enablePermissions = std::get<9>(rec);
                TString changefeedUnderlyingTopics = std::get<10>(rec);
                TString fsSerializedSettings = std::get<11>(rec);
                TString encryptionSettings = std::get<12>(rec);
                TString compression = std::get<13>(rec);
                const auto& indexExportPrefixes = std::get<14>(rec);

                Y_ABORT_UNLESS(tableName.size() > 0);

                auto fillBackupSettings = [&](auto& tableInfo) {
                    tableInfo->BackupSettings.SetTableName(tableName);
                    tableInfo->BackupSettings.SetNeedToBill(needToBill);
                    tableInfo->BackupSettings.SetNumberOfRetries(nRetries);
                    tableInfo->BackupSettings.SetEnableChecksums(enableChecksums);
                    tableInfo->BackupSettings.SetEnablePermissions(enablePermissions);

                    if (ytSerializedSettings) {
                        auto settings = tableInfo->BackupSettings.MutableYTSettings();
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(*settings, ytSerializedSettings));
                    } else if (s3SerializedSettings) {
                        auto settings = tableInfo->BackupSettings.MutableS3Settings();
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(*settings, s3SerializedSettings));
                    } else if (fsSerializedSettings) {
                        auto settings = tableInfo->BackupSettings.MutableFSSettings();
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(*settings, fsSerializedSettings));
                    } else {
                        Y_ABORT("Unknown settings");
                    }

                    if (scanSettings) {
                        auto settings = tableInfo->BackupSettings.MutableScanSettings();
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(*settings, scanSettings));
                    }

                    if (tableDesc) {
                        auto desc = tableInfo->BackupSettings.MutableTable();
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(*desc, tableDesc));
                    }

                    if (changefeedUnderlyingTopics) {
                        NKikimrSchemeOp::TChangefeedUnderlyingTopics wrapperOverTopics;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(wrapperOverTopics, changefeedUnderlyingTopics));
                        for (const auto& topic : wrapperOverTopics.GetChangefeedUnderlyingTopics()) {
                            *tableInfo->BackupSettings.AddChangefeedUnderlyingTopics() = topic;
                        }
                    }

                    if (encryptionSettings) {
                        auto settings = tableInfo->BackupSettings.MutableEncryptionSettings();
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(*settings, encryptionSettings));
                    }

                    if (compression) {
                        auto settings = tableInfo->BackupSettings.MutableCompression();
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(*settings, compression));
                    }

                    if (indexExportPrefixes) {
                        auto settings = tableInfo->BackupSettings.MutableIndexExportPrefixes();
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(*settings, *indexExportPrefixes));
                    }
                };

                if (auto it = Self->Tables.find(pathId); it != Self->Tables.end()) {
                    fillBackupSettings(it->second);
                } else if (Self->ColumnTables.contains(pathId)) {
                    auto tableInfo = Self->ColumnTables.at(pathId).GetPtr();
                    fillBackupSettings(tableInfo);
                } else {
                    Y_ABORT_S("Cannot find table for backup settings"
                        << ", pathId: " << pathId);
                }

                YDB_LOG_DEBUG_CTX(ctx, "Loaded backup settings",
                    {"pathId", pathId},
                    {"tablename", tableName.data()},
                );
            }
        }

        THashMap<TPathId, TString> tableSchemeSnapshotErrors;
        if (!RestoreTableSchemeSnapshots(db, ctx, tableSchemeSnapshotErrors)) {
            return false;
        }

        // Read restore tasks
        {
            auto rowSet = db.Table<Schema::RestoreTasks>().Range().Select();
            if (!rowSet.IsReady()) {
                return false;
            }

            while (!rowSet.EndOfSet()) {
                auto pathId = TPathId(
                    rowSet.GetValue<Schema::RestoreTasks::OwnerPathId>(),
                    rowSet.GetValue<Schema::RestoreTasks::LocalPathId>());
                auto task = rowSet.GetValue<Schema::RestoreTasks::Task>();

                if (auto it = Self->Tables.find(pathId); it != Self->Tables.end()) {
                    TTableInfo::TPtr tableInfo = it->second;
                    Y_ABORT_UNLESS(tableInfo.Get() != nullptr);
                    Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(tableInfo->RestoreSettings, task));
                } else if (Self->ColumnTables.contains(pathId)) {
                    auto tableInfo = Self->ColumnTables.at(pathId).GetPtr();
                    Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(tableInfo->RestoreSettings, task));
                } else {
                    Y_ABORT_S("Cannot find table for restore task"
                        << ", pathId: " << pathId);
                }

                YDB_LOG_DEBUG_CTX(ctx, "Loaded restore task",
                    {"pathId", pathId},
                );

                if (!rowSet.Next()) {
                    return false;
                }
            }
        }

        // Read security state
        NLoginProto::TSecurityState securityState;
        {
            auto rowset = db.Table<Schema::LoginKeys>().Select();

            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                auto& key = *securityState.AddPublicKeys();
                key.SetKeyId(rowset.GetValue<Schema::LoginKeys::KeyId>());
                key.SetKeyDataPEM(rowset.GetValue<Schema::LoginKeys::KeyDataPEM>());
                key.SetExpiresAt(rowset.GetValueOrDefault<Schema::LoginKeys::ExpiresAt>());
                if (!rowset.Next()) {
                    return false;
                }
            }
        }
        std::unordered_map<TString, int> sidIndex;
        {
            auto rowset = db.Table<Schema::LoginSids>().Select();

            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                auto& sid = *securityState.AddSids();
                sid.SetName(rowset.GetValue<Schema::LoginSids::SidName>());
                sid.SetType(rowset.GetValue<Schema::LoginSids::SidType>());
                sid.SetPasswordHashes(rowset.GetValue<Schema::LoginSids::PasswordHashes>());
                sid.SetCreatedAt(rowset.GetValueOrDefault<Schema::LoginSids::CreatedAt>());
                sid.SetFailedLoginAttemptCount(rowset.GetValueOrDefault<Schema::LoginSids::FailedAttemptCount>());
                sid.SetLastFailedLogin(rowset.GetValueOrDefault<Schema::LoginSids::LastFailedAttempt>());
                sid.SetLastSuccessfulLogin(rowset.GetValueOrDefault<Schema::LoginSids::LastSuccessfulAttempt>());
                sid.SetIsEnabled(rowset.GetValueOrDefault<Schema::LoginSids::IsEnabled>());
                sidIndex[sid.name()] = securityState.SidsSize() - 1;
                if (!rowset.Next()) {
                    return false;
                }
            }
        }
        {
            auto rowset = db.Table<Schema::LoginSidMembers>().Select();

            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TString sidName = rowset.GetValue<Schema::LoginSidMembers::SidName>();
                auto itSidIndex = sidIndex.find(sidName);
                if (itSidIndex != sidIndex.end()) {
                    NLoginProto::TSid& sid = (*securityState.MutableSids())[itSidIndex->second];
                    sid.AddMembers(rowset.GetValue<Schema::LoginSidMembers::SidMember>());
                }
                if (!rowset.Next()) {
                    return false;
                }
            }
        }
        Self->LoginProvider.UpdateSecurityState(std::move(securityState));

        // Read completed backup/restore history
        {
            TShardBackupStatusRows backupStatuses;
            if (!LoadBackupStatuses(db, backupStatuses)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for ShardBackupStatus",
                {"read_records", backupStatuses.size()},
                {"schemeshard", Self->TabletID()},
            );

            THashMap<TTxId, TShardBackupStatusRows> statusesByTxId;
            for (auto& rec: backupStatuses) {
                TTxId txId = std::get<0>(rec);
                statusesByTxId[txId].push_back(std::move(rec));
            }

            TCompletedBackupRestoreRows history;
            if (!LoadBackupRestoreHistory(db, history)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for CompletedBackup",
                {"read_records", history.size()},
                {"schemeshard", Self->TabletID()},
            );

            RestoreTablesToUnmark.clear();

            for (auto& rec: history) {
                auto pathId = std::get<0>(rec);
                auto txId = std::get<1>(rec);
                auto completeTime = std::get<2>(rec);

                auto successShardsCount = std::get<3>(rec);
                auto totalShardCount = std::get<4>(rec);
                auto startTime = std::get<5>(rec);
                auto dataSize = std::get<6>(rec);
                auto kind = static_cast<TTableInfo::TBackupRestoreResult::EKind>(std::get<7>(rec));
                auto tableDigest = std::move(std::get<8>(rec));

                TTableInfo::TBackupRestoreResult info;
                info.CompletionDateTime = completeTime;
                info.TotalShardCount = totalShardCount;
                info.SuccessShardCount = successShardsCount;
                info.StartDateTime = startTime;
                info.DataTotalSize = dataSize;
                info.TableDigest = std::move(tableDigest);

                if (!Self->Tables.FindPtr(pathId) && !Self->ColumnTables.contains(pathId)) {
                    YDB_LOG_DEBUG_CTX(ctx, "Skip record in CompletedBackups",
                        {"pathId", pathId},
                        {"txid", txId},
                    );
                    continue;
                }


                if (statusesByTxId.contains(txId)) {
                    for (auto& recByTxId: statusesByTxId.at(txId)) {
                        auto shardIdx = std::get<1>(recByTxId);
                        auto success = std::get<2>(recByTxId);
                        auto error = std::get<3>(recByTxId);
                        auto bytes = std::get<4>(recByTxId);
                        auto rows = std::get<5>(recByTxId);
                        auto digest = std::get<6>(recByTxId);

                        info.ShardStatuses[shardIdx] = TTxState::TShardStatus(
                            success, std::move(error), bytes, rows, std::move(digest));
                    }
                }

                auto fillBackupInfo = [&](auto& tableInfo) {
                    switch (kind) {
                    case TTableInfo::TBackupRestoreResult::EKind::Backup:
                        tableInfo->BackupHistory[txId] = std::move(info);
                        break;
                    case TTableInfo::TBackupRestoreResult::EKind::Restore:
                        tableInfo->RestoreHistory[txId] = std::move(info);
                        if (tableInfo->IsRestore) {
                            RestoreTablesToUnmark.push_back(pathId);
                        }
                        break;
                    }
                };

                if (auto it = Self->Tables.find(pathId); it != Self->Tables.end()) {
                    fillBackupInfo(it->second);
                } else if (Self->ColumnTables.contains(pathId)) {
                    auto tableInfo = Self->ColumnTables.at(pathId).GetPtr();
                    fillBackupInfo(tableInfo);
                }

                YDB_LOG_DEBUG_CTX(ctx, "Loaded completed backup status",
                    {"pathId", pathId},
                    {"txid", txId},
                );
            }
        }

        RecoverIndexesWithoutMetadata(db, ctx);

        // Other persistent params
        for (const auto& si : Self->ShardInfos) {
            auto shardIdx = si.first;
            auto tabletId = si.second.TabletID;
            auto pathId = si.second.PathId;
            Self->TabletIdToShardIdx[tabletId] = shardIdx;

            Y_ABORT_UNLESS(Self->PathsById.contains(pathId));
            auto path = Self->PathsById.at(pathId); //path should't be dropped?
            path->IncShardsInside();

            auto domainInfo = Self->ResolveDomainInfo(pathId); //domain should't be dropped?
            domainInfo->AddInternalShard(shardIdx, Self, Self->IsBackupTable(pathId));

            switch (si.second.TabletType) {
            case ETabletType::DataShard:
                {
                    const auto table = Self->Tables.FindPtr(pathId);
                    if (tabletId != InvalidTabletId) {
                        bool active = !path->Dropped() &&
                                      !path->PlannedToDrop() &&
                                      table && (*table)->GetStats().PartitionStats.contains(shardIdx);
                        Self->TabletCounters->Simple()[active ? COUNTER_TABLE_SHARD_ACTIVE_COUNT : COUNTER_TABLE_SHARD_INACTIVE_COUNT].Add(1);
                    }
                    break;
                }
            case ETabletType::PersQueue:
                Self->TabletCounters->Simple()[COUNTER_PQ_SHARD_COUNT].Add(1);
                break;
            case ETabletType::PersQueueReadBalancer:
                Self->TabletCounters->Simple()[COUNTER_PQ_RB_SHARD_COUNT].Add(1);
                break;
            case ETabletType::BlockStoreVolume:
                Self->TabletCounters->Simple()[COUNTER_BLOCKSTORE_VOLUME_SHARD_COUNT].Add(1);
                break;
            case ETabletType::BlockStorePartition:
                Self->TabletCounters->Simple()[COUNTER_BLOCKSTORE_PARTITION_SHARD_COUNT].Add(1);
                break;
            case ETabletType::BlockStorePartition2:
                Self->TabletCounters->Simple()[COUNTER_BLOCKSTORE_PARTITION2_SHARD_COUNT].Add(1);
                break;
            case ETabletType::BlockStoreVolumeDirect:
                Self->TabletCounters->Simple()[COUNTER_BLOCKSTORE_VOLUME_DIRECT_SHARD_COUNT].Add(1);
                break;
            case ETabletType::BlockStorePartitionDirect:
                Self->TabletCounters->Simple()[COUNTER_BLOCKSTORE_PARTITION_DIRECT_SHARD_COUNT].Add(1);
                break;
            case ETabletType::FileStore:
                Self->TabletCounters->Simple()[COUNTER_FILESTORE_COUNT].Add(1);
                break;
            case ETabletType::Kesus:
                Self->TabletCounters->Simple()[COUNTER_KESUS_SHARD_COUNT].Add(1);
                break;
            case ETabletType::Coordinator:
                Self->TabletCounters->Simple()[COUNTER_SUB_DOMAIN_COORDINATOR_COUNT].Add(1);
                break;
            case ETabletType::Mediator:
                Self->TabletCounters->Simple()[COUNTER_SUB_DOMAIN_MEDIATOR_COUNT].Add(1);
                break;
            case ETabletType::RTMRPartition:
                Self->TabletCounters->Simple()[COUNTER_RTMR_PARTITIONS_COUNT].Add(1);
                break;
            case ETabletType::KeyValue:
                Self->TabletCounters->Simple()[COUNTER_SOLOMON_PARTITIONS_COUNT].Add(1);
                break;
            case ETabletType::SchemeShard:
                Self->TabletCounters->Simple()[COUNTER_SUB_DOMAIN_SCHEME_SHARD_COUNT].Add(1);
                break;
            case ETabletType::Hive:
                Self->TabletCounters->Simple()[COUNTER_SUB_DOMAIN_HIVE_COUNT].Add(1);
                break;
            case ETabletType::SysViewProcessor:
                Self->TabletCounters->Simple()[COUNTER_SYS_VIEW_PROCESSOR_COUNT].Add(1);
                break;
            case ETabletType::ColumnShard:
                Self->TabletCounters->Simple()[COUNTER_COLUMN_SHARDS].Add(1);
                break;
            case ETabletType::SequenceShard:
                Self->TabletCounters->Simple()[COUNTER_SEQUENCESHARD_COUNT].Add(1);
                domainInfo->AddSequenceShard(shardIdx);
                break;
            case ETabletType::ReplicationController:
                Self->TabletCounters->Simple()[COUNTER_REPLICATION_CONTROLLER_COUNT].Add(1);
                break;
            case ETabletType::BlobDepot:
                Self->TabletCounters->Simple()[COUNTER_BLOB_DEPOT_COUNT].Add(1);
                break;
            case ETabletType::StatisticsAggregator:
                Self->TabletCounters->Simple()[COUNTER_STATISTICS_AGGREGATOR_COUNT].Add(1);
                break;
            case ETabletType::GraphShard:
                Self->TabletCounters->Simple()[COUNTER_GRAPHSHARD_COUNT].Add(1);
                break;
            case ETabletType::BackupController:
                Self->TabletCounters->Simple()[COUNTER_BACKUP_CONTROLLER_TABLET_COUNT].Add(1);
                break;
            case ETabletType::WasmCompileController:
                Self->TabletCounters->Simple()[COUNTER_WASM_COMPILE_CONTROLLER_COUNT].Add(1);
                break;
            case ETabletType::TestShard:
                Self->TabletCounters->Simple()[COUNTER_TEST_SHARD_COUNT].Add(1);
                break;
            default:
                YDB_LOG_WARN_CTX(ctx, "Don't know how to interpret tablet type",
                    {"type_id", (ui32)si.second.TabletType},
                    {"pathId", pathId},
                    {"shardId", shardIdx},
                    {"tabletId", tabletId},
                );
                break;
            }
        }

        for (const auto& item : Self->PathsById) {
            auto& path = item.second;

            if (path->Dropped()) {
                continue;
            }

            TPathElement::TPtr parent = Self->PathsById.at(path->ParentPathId);
            TPathElement::TPtr inclusiveDomainPath = Self->PathsById.at(Self->ResolvePathIdForDomain(parent)); // take upper domain id info even when the path is domain by itself
            TSubDomainInfo::TPtr inclusiveDomainInfo = Self->ResolveDomainInfo(parent);

            if (inclusiveDomainPath->IsExternalSubDomainRoot()) {
                path->PathState = TPathElement::EPathState::EPathStateMigrated;
                continue;
            }

            if (!path->IsRoot()) {
                bool isBackupTable = Self->IsBackupTable(item.first);
                EPathCategory pathCategory;
                if (isBackupTable) {
                    pathCategory = EPathCategory::Backup;
                } else if (path->IsSystemDirectory() || path->IsSysView()) {
                    pathCategory = EPathCategory::System;
                } else {
                    pathCategory = EPathCategory::Regular;
                }

                parent->IncAliveChildrenPrivate(isBackupTable);
                inclusiveDomainInfo->IncPathsInside(Self, 1, pathCategory);
            }

            Self->TabletCounters->Simple()[COUNTER_USER_ATTRIBUTES_COUNT].Add(path->UserAttrs->Size());

            if (path->IsPQGroup()) {
                auto pqGroup = Self->Topics.at(path->PathId);
                auto partitionDelta = pqGroup->AlterData ? pqGroup->AlterData->TotalPartitionCount : pqGroup->TotalPartitionCount;
                auto activePartitionDelta = pqGroup->AlterData ? pqGroup->AlterData->ActivePartitionCount : pqGroup->ActivePartitionCount;

                auto tabletConfig = pqGroup->AlterData ? (pqGroup->AlterData->TabletConfig.empty() ? pqGroup->TabletConfig : pqGroup->AlterData->TabletConfig)
                                                       : pqGroup->TabletConfig;
                NKikimrPQ::TPQTabletConfig config;
                Y_ABORT_UNLESS(!tabletConfig.empty());
                bool parseOk = ParseFromStringNoSizeLimit(config, tabletConfig);
                Y_ABORT_UNLESS(parseOk);

                const PQGroupReserve reserve(config, activePartitionDelta);

                inclusiveDomainInfo->IncPQPartitionsInside(partitionDelta);
                inclusiveDomainInfo->IncPQGroupsInside();
                inclusiveDomainInfo->IncPQReservedStorage(reserve.Storage);

                Self->TabletCounters->Simple()[COUNTER_STREAM_SHARDS_COUNT].Add(partitionDelta);
                Self->TabletCounters->Simple()[COUNTER_STREAM_RESERVED_THROUGHPUT].Add(reserve.Throughput);
                Self->TabletCounters->Simple()[COUNTER_STREAM_RESERVED_STORAGE].Add(reserve.Storage);
            }

            if (path->PlannedToDrop()) {
                continue;
            }

            if (path->IsDirectory()) {
                Self->TabletCounters->Simple()[COUNTER_DIR_COUNT].Add(1);
            } else if (path->IsTable()) {
                Self->TabletCounters->Simple()[COUNTER_TABLE_COUNT].Add(1);
            } else if (path->IsPQGroup()) {
                Self->TabletCounters->Simple()[COUNTER_PQ_GROUP_COUNT].Add(1);
            } if (path->IsSubDomainRoot()) {
                Self->TabletCounters->Simple()[COUNTER_SUB_DOMAIN_COUNT].Add(1);
            } if (path->IsExternalSubDomainRoot()) {
                Self->TabletCounters->Simple()[COUNTER_EXTSUB_DOMAIN_COUNT].Add(1);
            } else if (path->IsBlockStoreVolume()) {
                Self->TabletCounters->Simple()[COUNTER_BLOCKSTORE_VOLUME_COUNT].Add(1);
            } else if (path->IsKesus()) {
                Self->TabletCounters->Simple()[COUNTER_KESUS_COUNT].Add(1);
            } else if (path->IsSolomon()) {
                Self->TabletCounters->Simple()[COUNTER_SOLOMON_VOLUME_COUNT].Add(1);
            } else if (path->IsOlapStore()) {
                Self->TabletCounters->Simple()[COUNTER_OLAP_STORE_COUNT].Add(1);
            } else if (path->IsColumnTable()) {
                Self->TabletCounters->Simple()[COUNTER_COLUMN_TABLE_COUNT].Add(1);
            } else if (path->IsSequence()) {
                Self->TabletCounters->Simple()[COUNTER_SEQUENCE_COUNT].Add(1);
            } else if (path->IsReplication()) {
                Self->TabletCounters->Simple()[COUNTER_REPLICATION_COUNT].Add(1);
            } else if (path->IsExternalTable()) {
                Self->TabletCounters->Simple()[COUNTER_EXTERNAL_TABLE_COUNT].Add(1);
            }

            path->ApplySpecialAttributes();
        }

        // Change allocated space for all blockstore volumes
        for (const auto& kv : Self->BlockStoreVolumes) {
            auto itPath = Self->PathsById.find(kv.first);
            if (itPath == Self->PathsById.end() || itPath->second->Dropped()) {
                continue;
            }
            auto volumeSpace = kv.second->GetVolumeSpace();
            auto domainDir = Self->PathsById.at(Self->ResolvePathIdForDomain(itPath->second));
            domainDir->ChangeVolumeSpaceBegin(volumeSpace, { });
        }

        // Change allocated space for all filestores
        for (const auto& kv : Self->FileStoreInfos) {
            auto itPath = Self->PathsById.find(kv.first);
            if (itPath == Self->PathsById.end() || itPath->second->Dropped()) {
                continue;
            }
            const auto newFileStoreSpace = kv.second->GetFileStoreSpace();
            auto domainDir = Self->PathsById.at(Self->ResolvePathIdForDomain(itPath->second));
            domainDir->ChangeFileStoreSpaceBegin(newFileStoreSpace, { });
        }

        // Find all operations that were in the process of execution
        for (auto& item : Self->TxInFlight) {
            const TTxState& txState = item.second;

            ui32 inFlightCounter = TxTypeInFlightCounter(txState.TxType);
            Self->TabletCounters->Simple()[inFlightCounter].Add(1);
        }

        // Publications
        {
            TPublicationsRows publicationRows;
            if (!LoadPublications(db, publicationRows)) {
                return false;
            }

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for Publications",
                {"read_records", publicationRows.size()},
                {"schemeshard", Self->TabletID()},
            );

            for (auto& rec: publicationRows) {
                TTxId txId = std::get<0>(rec);
                TPathId pathId = std::get<1>(rec);
                ui64 version = std::get<2>(rec);

                YDB_LOG_NOTICE_CTX(ctx, "Resume publishing for paths",
                    {"tx", txId},
                    {"path_id", pathId},
                    {"version", version},
                    {"schemeshard", Self->TabletID()},
                );

                if (Self->Operations.contains(txId)) {
                    TOperation::TPtr operation = Self->Operations.at(txId);
                    operation->AddPublishingPath(Self, pathId, version);
                } else {
                    Self->Publications[txId].Paths.emplace(
                        std::make_pair(pathId, version), TPathDbRef(Self, pathId, "publish path"));
                }

                Publications[txId].push_back(pathId);
            }
        }

        // Read exports
        {
            // read main info
            {
                auto rowset = db.Table<Schema::Exports>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    ui64 id = rowset.GetValue<Schema::Exports::Id>();
                    TString uid = rowset.GetValue<Schema::Exports::Uid>();
                    TExportInfo::EKind kind = static_cast<TExportInfo::EKind>(rowset.GetValueOrDefault<Schema::Exports::Kind>(0));
                    TString settings = rowset.GetValue<Schema::Exports::Settings>();
                    auto domainPathId = TPathId(rowset.GetValueOrDefault<Schema::Exports::DomainPathOwnerId>(selfId),
                                                rowset.GetValue<Schema::Exports::DomainPathId>());
                    TString peerName = rowset.GetValueOrDefault<Schema::Exports::PeerName>();

                    TExportInfo::TPtr exportInfo = new TExportInfo(id, uid, kind, settings, domainPathId, peerName);

                    if (rowset.HaveValue<Schema::Exports::UserSID>()) {
                        exportInfo->UserSID = rowset.GetValue<Schema::Exports::UserSID>();
                    }
                    exportInfo->SanitizedToken = rowset.GetValueOrDefault<Schema::Exports::SanitizedToken>();

                    ui32 items = rowset.GetValue<Schema::Exports::Items>();
                    exportInfo->Items.resize(items);

                    exportInfo->ExportPathId = TPathId(rowset.GetValueOrDefault<Schema::Exports::ExportOwnerPathId>(selfId),
                                                       rowset.GetValueOrDefault<Schema::Exports::ExportPathId>(InvalidLocalPathId));
                    if (exportInfo->ExportPathId.LocalPathId == InvalidLocalPathId) {
                        exportInfo->ExportPathId = InvalidPathId;
                    }
                    exportInfo->State = static_cast<TExportInfo::EState>(rowset.GetValue<Schema::Exports::State>());
                    exportInfo->WaitTxId = rowset.GetValueOrDefault<Schema::Exports::WaitTxId>(InvalidTxId);
                    exportInfo->CopyTxId = rowset.GetValueOrDefault<Schema::Exports::CopyTxId>(InvalidTxId);
                    exportInfo->Issue = rowset.GetValueOrDefault<Schema::Exports::Issue>(TString());

                    exportInfo->StartTime = TInstant::Seconds(rowset.GetValueOrDefault<Schema::Exports::StartTime>());
                    exportInfo->EndTime = TInstant::Seconds(rowset.GetValueOrDefault<Schema::Exports::EndTime>());
                    if (rowset.HaveValue<Schema::Exports::CancelRequestedBy>()) {
                        exportInfo->CancelRequestedBy = rowset.GetValue<Schema::Exports::CancelRequestedBy>();
                    }
                    exportInfo->EnableChecksums = rowset.GetValueOrDefault<Schema::Exports::EnableChecksums>(false);
                    exportInfo->EnableBackupTableChecksum =
                        rowset.GetValueOrDefault<Schema::Exports::EnableTableChecksum>(false);
                    exportInfo->EnablePermissions = rowset.GetValueOrDefault<Schema::Exports::EnablePermissions>(false);
                    exportInfo->IncludeIndexData = rowset.GetValueOrDefault<Schema::Exports::IncludeIndexData>(false);

                    if (rowset.HaveValue<Schema::Exports::ExportMetadata>()) {
                        exportInfo->ExportMetadata = rowset.GetValue<Schema::Exports::ExportMetadata>();
                    }

                    Self->AddExport(exportInfo);

                    if (exportInfo->WaitTxId != InvalidTxId) {
                        Self->TxIdToExport[exportInfo->WaitTxId] = {id, Max<ui32>()};
                    }

                    if (exportInfo->IsInProgress()) {
                        ExportsToResume.push_back(exportInfo->Id);
                    }

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }

            // read items info
            {
                auto rowset = db.Table<Schema::ExportItems>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    ui64 exportId = rowset.GetValue<Schema::ExportItems::ExportId>();
                    Y_VERIFY_S(Self->Exports.contains(exportId), "Export not found"
                               << ": exportId# " << exportId);

                    TExportInfo::TPtr exportInfo = Self->Exports.at(exportId);

                    ui32 itemIdx = rowset.GetValue<Schema::ExportItems::Index>();
                    Y_VERIFY_S(itemIdx < exportInfo->Items.size(), "Invalid item's index"
                               << ": exportId# " << exportId
                               << ", itemIdx# " << itemIdx);

                    TExportInfo::TItem& item = exportInfo->Items[itemIdx];
                    item.SourcePathName = rowset.GetValue<Schema::ExportItems::SourcePathName>();

                    item.SourcePathId.OwnerId = rowset.GetValueOrDefault<Schema::ExportItems::SourceOwnerPathId>(selfId);
                    item.SourcePathId.LocalPathId = rowset.GetValue<Schema::ExportItems::SourcePathId>();
                    item.SourcePathType = rowset.GetValue<Schema::ExportItems::SourcePathType>();
                    item.ParentIdx = rowset.GetValueOrDefault<Schema::ExportItems::ParentIndex>(Max<ui32>());

                    item.State = static_cast<TExportInfo::EState>(rowset.GetValue<Schema::ExportItems::State>());
                    item.WaitTxId = rowset.GetValueOrDefault<Schema::ExportItems::BackupTxId>(InvalidTxId);
                    item.Issue = rowset.GetValueOrDefault<Schema::ExportItems::Issue>(TString());
                    item.BackupRetryPathId = TPathId(
                        rowset.GetValueOrDefault<Schema::ExportItems::BackupRetryOwnerPathId>(InvalidOwnerId),
                        rowset.GetValueOrDefault<Schema::ExportItems::BackupRetryPathId>(InvalidLocalPathId)
                    );

                    if (item.State <= TExportInfo::EState::Transferring && item.WaitTxId == InvalidTxId) {
                        exportInfo->PendingItems.push_back(itemIdx);
                    } else if (item.WaitTxId != InvalidTxId) {
                        Self->TxIdToExport[item.WaitTxId] = {exportId, itemIdx};
                    }

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }
        }

        MarkExportsWithSnapshotErrors(tableSchemeSnapshotErrors);

        // Read imports
        {
            // read main info
            {
                auto rowset = db.Table<Schema::Imports>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    ui64 id = rowset.GetValue<Schema::Imports::Id>();
                    TString uid = rowset.GetValue<Schema::Imports::Uid>();
                    TImportInfo::EKind kind = static_cast<TImportInfo::EKind>(rowset.GetValue<Schema::Imports::Kind>());
                    auto domainPathId = TPathId(rowset.GetValue<Schema::Imports::DomainPathOwnerId>(),
                                                rowset.GetValue<Schema::Imports::DomainPathLocalId>());
                    TString peerName = rowset.GetValueOrDefault<Schema::Imports::PeerName>();

                    TString settings = rowset.GetValue<Schema::Imports::Settings>();
                    TImportInfo::TPtr importInfo = new TImportInfo(id, uid, kind, settings, domainPathId, peerName);
                    importInfo->EnableBackupTableChecksum =
                        rowset.GetValueOrDefault<Schema::Imports::EnableTableChecksum>(false);

                    if (rowset.HaveValue<Schema::Imports::UserSID>()) {
                        importInfo->UserSID = rowset.GetValue<Schema::Imports::UserSID>();
                    }
                    importInfo->SanitizedToken = rowset.GetValueOrDefault<Schema::Imports::SanitizedToken>();
                    importInfo->CanRestoreRateLimiterMetering = rowset.GetValueOrDefault<Schema::Imports::CanRestoreRateLimiterMetering>(false);

                    ui32 items = rowset.GetValue<Schema::Imports::Items>();
                    importInfo->Items.resize(items);

                    importInfo->State = static_cast<TImportInfo::EState>(rowset.GetValue<Schema::Imports::State>());
                    importInfo->Issue = rowset.GetValueOrDefault<Schema::Imports::Issue>(TString());

                    importInfo->StartTime = TInstant::Seconds(rowset.GetValueOrDefault<Schema::Imports::StartTime>());
                    importInfo->EndTime = TInstant::Seconds(rowset.GetValueOrDefault<Schema::Imports::EndTime>());

                    Self->AddImport(importInfo);

                    switch (importInfo->State) {
                    case TImportInfo::EState::DownloadExportMetadata:
                    case TImportInfo::EState::Waiting:
                    case TImportInfo::EState::Cancellation:
                        ImportsToResume.push_back(importInfo->Id);
                        break;
                    default:
                        break;
                    }

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }

            // read items info
            {
                auto rowset = db.Table<Schema::ImportItems>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    ui64 importId = rowset.GetValue<Schema::ImportItems::ImportId>();
                    Y_VERIFY_S(Self->Imports.contains(importId), "Import not found"
                               << ": importId# " << importId);

                    TImportInfo::TPtr importInfo = Self->Imports.at(importId);

                    ui32 itemIdx = rowset.GetValue<Schema::ImportItems::Index>();
                    Y_VERIFY_S(itemIdx < importInfo->Items.size(), "Invalid item's index"
                               << ": importId# " << importId
                               << ", itemIdx# " << itemIdx);

                    TImportInfo::TItem& item = importInfo->Items[itemIdx];
                    item.DstPathName = rowset.GetValue<Schema::ImportItems::DstPathName>();
                    item.DstPathId = TPathId(rowset.GetValueOrDefault<Schema::ImportItems::DstPathOwnerId>(InvalidOwnerId),
                                             rowset.GetValueOrDefault<Schema::ImportItems::DstPathLocalId>(InvalidLocalPathId));

                    if (rowset.HaveValue<Schema::ImportItems::ReplicationConfig>()) {
                        NKikimrSchemeOp::TTableReplicationConfig config;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(config, rowset.GetValue<Schema::ImportItems::ReplicationConfig>()));
                        item.ReplicationConfig = std::move(config);
                    }

                    if (rowset.HaveValue<Schema::ImportItems::Scheme>()) {
                        Ydb::Table::CreateTableRequest table;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(table, rowset.GetValue<Schema::ImportItems::Scheme>()));
                        item.Table = table;
                    }

                    if (rowset.HaveValue<Schema::ImportItems::CreationQuery>()) {
                        item.CreationQuery = rowset.GetValue<Schema::ImportItems::CreationQuery>();
                    }

                    if (rowset.HaveValue<Schema::ImportItems::PreparedCreationQuery>()) {
                        NKikimrSchemeOp::TModifyScheme preparedQuery;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(
                            preparedQuery,
                            rowset.GetValue<Schema::ImportItems::PreparedCreationQuery>()
                        ));
                        item.PreparedCreationQuery = std::move(preparedQuery);
                    }

                    if (rowset.HaveValue<Schema::ImportItems::Permissions>()) {
                        Ydb::Scheme::ModifyPermissionsRequest permissions;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(permissions, rowset.GetValue<Schema::ImportItems::Permissions>()));
                        item.Permissions = permissions;
                    }

                    if (rowset.HaveValue<Schema::ImportItems::Metadata>()) {
                        item.Metadata = ::NKikimr::NBackup::TMetadata::Deserialize(rowset.GetValue<Schema::ImportItems::Metadata>());
                    }

                    if (rowset.HaveValue<Schema::ImportItems::Changefeeds>()) {
                        item.Changefeeds = rowset.GetValue<Schema::ImportItems::Changefeeds>();
                    }

                    if (rowset.HaveValue<Schema::ImportItems::Topic>()) {
                        Ydb::Topic::CreateTopicRequest topic;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(topic, rowset.GetValue<Schema::ImportItems::Topic>()));
                        item.Topic = topic;
                    }

                    if (rowset.HaveValue<Schema::ImportItems::SysView>()) {
                        Ydb::Table::DescribeSystemViewResult sysView;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(sysView, rowset.GetValue<Schema::ImportItems::SysView>()));
                        item.SysView = sysView;
                    }

                    item.State = static_cast<TImportInfo::EState>(rowset.GetValue<Schema::ImportItems::State>());
                    if (rowset.HaveValue<Schema::ImportItems::Kesus>()) {
                        NKikimrSchemeOp::TImportKesus kesus;
                        Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(kesus, rowset.GetValue<Schema::ImportItems::Kesus>()));
                        item.Kesus = std::move(kesus);
                    }
                    item.WaitTxId = rowset.GetValueOrDefault<Schema::ImportItems::WaitTxId>(InvalidTxId);
                    item.NextIndexIdx = rowset.GetValueOrDefault<Schema::ImportItems::NextIndexIdx>(0);
                    item.NextChangefeedIdx = rowset.GetValueOrDefault<Schema::ImportItems::NextChangefeedIdx>(0);
                    item.Issue = rowset.GetValueOrDefault<Schema::ImportItems::Issue>(TString());
                    item.SrcPrefix = rowset.GetValueOrDefault<Schema::ImportItems::SrcPrefix>(TString());
                    item.SrcPath = rowset.GetValueOrDefault<Schema::ImportItems::SrcPath>(TString());

                    item.ParentIdx = rowset.GetValueOrDefault<Schema::ImportItems::ParentIndex>(Max<ui32>());
                    if (item.ParentIdx != Max<ui32>()) {
                        Y_VERIFY_S(item.ParentIdx < importInfo->Items.size(), "Invalid item's index"
                                   << ": importId# " << importId
                                   << ", itemIdx# " << item.ParentIdx);

                        TImportInfo::TItem& parentItem = importInfo->Items[item.ParentIdx];
                        parentItem.ChildItems.push_back(itemIdx);
                    }

                    if (rowset.HaveValue<Schema::ImportItems::EncryptionIV>()) {
                        item.ExportItemIV = ::NKikimr::NBackup::TEncryptionIV::FromBinaryString(rowset.GetValue<Schema::ImportItems::EncryptionIV>());
                    }
                    if (rowset.HaveValue<Schema::ImportItems::IndexIVs>()) {
                        item.ExportIndexIVs = rowset.GetValue<Schema::ImportItems::IndexIVs>();
                    }

                    if (item.WaitTxId != InvalidTxId) {
                        Self->TxIdToImport[item.WaitTxId] = {importId, itemIdx};
                    }

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }
        }

        // Read index build
        {
            auto fillBuildInfoSafe = [&](TIndexBuildInfo& buildInfo, const TString& stepName, const auto& fill) {
                try {
                    fill(buildInfo);
                } catch (const std::exception& exc) {
                    YDB_LOG_ERROR_CTX(ctx, "Init " + stepName + ": unhandled exception",
                        {"id", buildInfo.Id},
                        {"exception", TStringBuilder() << TypeName(exc) << ": " << exc.what()},
                        {"backtrace", TBackTrace::FromCurrentException().PrintToString()},
                        {"TIndexBuildInfo", buildInfo},
                    );

                    // in-memory volatile state:
                    buildInfo.IsBroken = true;
                    buildInfo.AddIssue(TStringBuilder() << "Init " << stepName << " unhandled exception " << exc.what());
                }
            };

            auto fillBuildInfoByIdSafe = [&](TIndexBuildId id, const TString& stepName, const auto& fill) {
                const auto* buildInfoPtr = Self->IndexBuilds.FindPtr(id);
                Y_ASSERT(buildInfoPtr);
                if (!buildInfoPtr) {
                    YDB_LOG_ERROR_CTX(ctx, "Init " + stepName + ": BuildInfo not found",
                        {"id", id},
                    );
                    return;
                }
                auto& buildInfo = *buildInfoPtr->get();
                if (!buildInfo.IsBroken) {
                    fillBuildInfoSafe(buildInfo, stepName, fill);
                }
            };

            // read main info
            {
                auto rowset = db.Table<Schema::IndexBuild>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    auto buildInfo = std::make_shared<TIndexBuildInfo>();
                    fillBuildInfoSafe(*buildInfo, "IndexBuild", [&](TIndexBuildInfo& buildInfo) {
                        TIndexBuildInfo::FillFromRow(rowset, &buildInfo);
                    });

                    if (buildInfo->IsBuildColumns()) {
                        if (!Self->PathsById.contains(buildInfo->TablePathId)) {
                            buildInfo->IsBroken = true;
                            buildInfo->AddIssue(TStringBuilder() << "Table path id not found: " << buildInfo->TablePathId.ToString());
                        }

                        buildInfo->TargetName = TPath::Init(buildInfo->TablePathId, Self).PathString();
                    }

                    // Note: broken build are also added to IndexBuilds
                    Self->AddIndexBuild(buildInfo);

                    OnComplete.ToProgress(buildInfo->Id);

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }

            YDB_LOG_NOTICE_CTX(ctx, "IndexBuild",
                {"records", Self->IndexBuilds.size()},
                {"schemeshard", Self->TabletID()},
            );

            // read kmeans tree state
            {
                auto rowset = db.Table<Schema::KMeansTreeProgress>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    TIndexBuildId id = rowset.GetValue<Schema::KMeansTreeProgress::Id>();
                    fillBuildInfoByIdSafe(id, "KMeansTreeProgress", [&](TIndexBuildInfo& buildInfo) {
                        buildInfo.KMeans.Set(
                            rowset.GetValue<Schema::KMeansTreeProgress::Level>(),
                            rowset.GetValue<Schema::KMeansTreeProgress::ParentBegin>(),
                            rowset.GetValue<Schema::KMeansTreeProgress::Parent>(),
                            rowset.GetValue<Schema::KMeansTreeProgress::ChildBegin>(),
                            rowset.GetValue<Schema::KMeansTreeProgress::Child>(),
                            rowset.GetValue<Schema::KMeansTreeProgress::State>(),
                            rowset.GetValue<Schema::KMeansTreeProgress::TableSize>(),
                            rowset.GetValue<Schema::KMeansTreeProgress::Round>(),
                            rowset.GetValue<Schema::KMeansTreeProgress::IsEmpty>()
                        );
                        buildInfo.Sample.Rows.reserve(buildInfo.KMeans.K * 2);
                        if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Recompute) {
                            buildInfo.Clusters->SetRound(buildInfo.KMeans.Round);
                        }
                    });

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }


            // read kmeans tree sample
            {
                auto rowset = db.Table<Schema::KMeansTreeSample>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                size_t sampleCount = 0;
                while (!rowset.EndOfSet()) {
                    TIndexBuildId id = rowset.GetValue<Schema::KMeansTreeSample::Id>();
                    fillBuildInfoByIdSafe(id, "KMeansTreeSample", [&](TIndexBuildInfo& buildInfo) {
                        if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Filter ||
                            buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::FilterBorders) {
                            buildInfo.KMeans.FilterBorderRows.push_back(rowset.GetValue<Schema::KMeansTreeSample::Data>());
                        } else {
                            buildInfo.Sample.Add(
                                rowset.GetValue<Schema::KMeansTreeSample::Probability>(),
                                rowset.GetValue<Schema::KMeansTreeSample::Data>()
                            );
                        }
                    });
                    sampleCount++;

                    if (!rowset.Next()) {
                        return false;
                    }
                }

                YDB_LOG_NOTICE_CTX(ctx, "KMeansTreeSample",
                    {"records", sampleCount},
                    {"schemeshard", Self->TabletID()},
                );
            }

            // read kmeans tree aggregated clusters
            {
                auto rowset = db.Table<Schema::KMeansTreeClusters>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                TVector<TString> clusters;
                TVector<ui32> sizes, oldSizes;
                TIndexBuildId lastId;
                size_t clusterCount = 0;
                auto fill = [&]() {
                    if (!clusters.size()) {
                        return;
                    }
                    fillBuildInfoByIdSafe(lastId, "KMeansTreeClusters", [&](TIndexBuildInfo& buildInfo) {
                        Y_ENSURE(clusters.size() <= buildInfo.KMeans.K);
                        bool ok = buildInfo.Clusters->SetClusters(std::move(clusters));
                        Y_ENSURE(ok);
                        const auto & clusters = buildInfo.Clusters->GetClusters();
                        for (size_t i = 0; i < clusters.size(); i++) {
                            buildInfo.Clusters->AggregateToCluster(i, clusters[i], sizes[i]);
                            buildInfo.Clusters->SetClusterSize(i, oldSizes[i]);
                        }
                    });
                    clusters.clear();
                    sizes.clear();
                    oldSizes.clear();
                };
                while (!rowset.EndOfSet()) {
                    TIndexBuildId id = rowset.GetValue<Schema::KMeansTreeClusters::Id>();
                    if (id != lastId) {
                        fill();
                        lastId = id;
                    }
                    auto num = rowset.GetValue<Schema::KMeansTreeClusters::Row>();
                    auto data = rowset.GetValue<Schema::KMeansTreeClusters::Data>();
                    auto size = rowset.GetValue<Schema::KMeansTreeClusters::Size>();
                    auto oldSize = rowset.GetValue<Schema::KMeansTreeClusters::OldSize>();
                    if (clusters.size() <= num) {
                        clusters.resize(num+1);
                        sizes.resize(num+1);
                        oldSizes.resize(num+1);
                    }
                    clusters[num] = data;
                    sizes[num] = size;
                    oldSizes[num] = oldSize;
                    clusterCount++;
                    if (!rowset.Next()) {
                        return false;
                    }
                }
                fill();

                YDB_LOG_NOTICE_CTX(ctx, "KMeansTreeCluster",
                    {"records", clusterCount},
                    {"schemeshard", Self->TabletID()},
                );
            }

            // read index build columns
            {
                auto rowset = db.Table<Schema::IndexBuildColumns>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    TIndexBuildId id = rowset.GetValue<Schema::IndexBuildColumns::Id>();
                    fillBuildInfoByIdSafe(id, "IndexBuildColumns", [&](TIndexBuildInfo& buildInfo) {
                        buildInfo.AddIndexColumnInfo(rowset);
                    });

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }

            {
                auto rowset = db.Table<Schema::BuildColumnOperationSettings>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    TIndexBuildId id = rowset.GetValue<Schema::BuildColumnOperationSettings::Id>();
                    fillBuildInfoByIdSafe(id, "BuildColumnOperationSettings", [&](TIndexBuildInfo& buildInfo) {
                        buildInfo.AddBuildColumnInfo(rowset);
                    });

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }

            // read index build upload progress
            {
                auto rowset = db.Table<Schema::IndexBuildShardStatus>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    TIndexBuildId id = rowset.GetValue<Schema::IndexBuildShardStatus::Id>();
                    fillBuildInfoByIdSafe(id, "IndexBuildShardStatus", [&](TIndexBuildInfo& buildInfo) {
                        buildInfo.AddShardStatus(rowset);
                    });

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }

            {
                using TBorder = Schema::KMeansFilterBorders;
                auto rowset = db.Table<TBorder>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                TString replyData;
                while (!rowset.EndOfSet()) {
                    const auto [id, level, ownerId, localId, part] = rowset.GetKey();
                    if (!Self->IndexBuilds.contains(id)) {
                        // An older SchemeShard can forget the build without knowing this table.
                        db.Table<TBorder>().Key(id, level, ownerId, localId, part).Delete();
                    } else {
                        fillBuildInfoByIdSafe(id, "KMeansFilterBorders", [&](TIndexBuildInfo& buildInfo) {
                            auto& kmeans = buildInfo.KMeans;
                            const TShardIdx shardIdx(ownerId, localId);
                            kmeans.StoredCompactFilterBorders[{level, shardIdx}] = part + 1;
                            const auto shard = buildInfo.Shards.find(shardIdx);
                            if (buildInfo.State != TIndexBuildInfo::EState::Filling ||
                                kmeans.State != TIndexBuildInfo::TKMeans::Filter || kmeans.Level != level ||
                                shard == buildInfo.Shards.end() || shard->second.Status != NKikimrIndexBuilder::ABORTED) {
                                return;
                            }
                            if (!part) {
                                replyData.clear();
                            }
                            replyData.append(rowset.GetValue<TBorder::Data>());
                            if (rowset.GetValue<TBorder::LastPart>()) {
                                NKikimrTxDataShard::TEvFilterKMeansResponse reply;
                                Y_ENSURE(reply.ParseFromString(replyData));
                                for (auto& border : *reply.MutableCompactBorders()) {
                                    kmeans.AddCompactFilterBorder(border);
                                }
                                // The legacy status permits replay by a SchemeShard that cannot
                                // read compact borders. The stored reply completes this shard.
                                shard->second.Status = NKikimrIndexBuilder::DONE;
                            }
                        });
                    }
                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }
        }

        // Read SetColumnConstraint operations
        {
            THashMap<TIndexBuildId, std::shared_ptr<TSetColumnConstraintOperationInfo>> loadedOperations;
            TVector<std::shared_ptr<TSetColumnConstraintOperationInfo>> operationsWithoutPersistedDomain;

            {
                auto rowset = db.Table<Schema::SetColumnConstraint>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    auto operationInfo = std::make_shared<TSetColumnConstraintOperationInfo>();

                    TIndexBuildId operationId = TIndexBuildId(rowset.GetValue<Schema::SetColumnConstraint::OperationId>());
                    operationInfo->Id = operationId;

                    operationInfo->TablePathId = TPathId(
                        rowset.GetValue<Schema::SetColumnConstraint::TableOwnerId>(),
                        rowset.GetValue<Schema::SetColumnConstraint::TableLocalId>()
                    );

                    const bool tableExists = Self->PathsById.contains(operationInfo->TablePathId);

                    if (rowset.HaveValue<Schema::SetColumnConstraint::DomainOwnerId>()
                        && rowset.HaveValue<Schema::SetColumnConstraint::DomainLocalId>())
                    {
                        operationInfo->DomainPathId = TPathId(
                            rowset.GetValue<Schema::SetColumnConstraint::DomainOwnerId>(),
                            rowset.GetValue<Schema::SetColumnConstraint::DomainLocalId>()
                        );
                    } else if (tableExists) {
                        // Backward compatibility: records created before DomainOwnerId/DomainLocalId were persisted
                        operationInfo->DomainPathId = TPath::Init(operationInfo->TablePathId, Self).GetPathIdForDomain();
                        operationsWithoutPersistedDomain.push_back(operationInfo);
                    } else {
                        // The domain of a dropped table is not recoverable
                        operationInfo->DomainPathId = Self->RootPathId();
                    }

                    if (!tableExists) {
                        operationInfo->IsBroken = true;
                        operationInfo->AddIssue(TStringBuilder() << "Table path id not found: " << operationInfo->TablePathId.ToString());
                    }

                    TString serializedColumns = rowset.GetValue<Schema::SetColumnConstraint::SerializedColumnNames>();
                    operationInfo->SetNotNullColumns = DeserializeSetColumnConstraintColumnNames(serializedColumns);

                    operationInfo->ValidationFailed = rowset.GetValueOrDefault<Schema::SetColumnConstraint::ValidationFailed>(false);
                    operationInfo->OperationState = TSetColumnConstraintOperationInfo::EOperationState(
                        rowset.GetValue<Schema::SetColumnConstraint::OperationState>()
                    );

                    operationInfo->StartTime = TInstant::Seconds(rowset.GetValueOrDefault<Schema::SetColumnConstraint::StartTime>(0));
                    operationInfo->EndTime = TInstant::Seconds(rowset.GetValueOrDefault<Schema::SetColumnConstraint::EndTime>(0));
                    if (rowset.HaveValue<Schema::SetColumnConstraint::UserSID>()) {
                        operationInfo->UserSID = rowset.GetValue<Schema::SetColumnConstraint::UserSID>();
                    }
                    operationInfo->IsCancelled = rowset.GetValueOrDefault<Schema::SetColumnConstraint::IsCancelled>(false);
                    if (rowset.HaveValue<Schema::SetColumnConstraint::CancellationReason>()) {
                        operationInfo->CancellationReason = rowset.GetValue<Schema::SetColumnConstraint::CancellationReason>();
                    }

                    TTxId subStateTxId = rowset.GetValueOrDefault<Schema::SetColumnConstraint::SubStateTxId>(TTxId());
                    NKikimrScheme::EStatus subStateTxStatus = rowset.GetValueOrDefault<Schema::SetColumnConstraint::SubStateTxStatus>(NKikimrScheme::StatusSuccess);
                    bool subStateTxDone = rowset.GetValueOrDefault<Schema::SetColumnConstraint::SubStateTxDone>(false);

                    // LockTxId is stored separately so it survives SubStateTxId overwrites in later phases
                    operationInfo->LockTxId = rowset.GetValueOrDefault<Schema::SetColumnConstraint::LockTxId>(TTxId());

                    switch (operationInfo->OperationState) {
                        case TSetColumnConstraintOperationInfo::EOperationState::Locking:
                            // We set the operationInfo->LockTxId value above in the code
                            operationInfo->LockTxStatus = subStateTxStatus;
                            operationInfo->LockTxDone = subStateTxDone;
                            if (subStateTxId && !subStateTxDone) {
                                Self->TxIdToSetColumnConstraintOperations[subStateTxId] = operationId;
                            }
                            break;
                        case TSetColumnConstraintOperationInfo::EOperationState::LockingNullWrites:
                            operationInfo->LockNullWritesTxId = subStateTxId;
                            operationInfo->LockNullWritesTxStatus = subStateTxStatus;
                            operationInfo->LockNullWritesTxDone = subStateTxDone;
                            if (subStateTxId && !subStateTxDone) {
                                Self->TxIdToSetColumnConstraintOperations[subStateTxId] = operationId;
                            }
                            break;
                        case TSetColumnConstraintOperationInfo::EOperationState::Validating:
                            // No active sub-state tx; shards handle validation
                            break;
                        case TSetColumnConstraintOperationInfo::EOperationState::Finishing:
                            operationInfo->UnlockNullWritesTxId = subStateTxId;
                            operationInfo->UnlockNullWritesTxStatus = subStateTxStatus;
                            operationInfo->UnlockNullWritesTxDone = subStateTxDone;
                            if (subStateTxId && !subStateTxDone) {
                                Self->TxIdToSetColumnConstraintOperations[subStateTxId] = operationId;
                            }
                            break;
                        case TSetColumnConstraintOperationInfo::EOperationState::Unlocking:
                            operationInfo->UnlockTxId = subStateTxId;
                            operationInfo->UnlockTxStatus = subStateTxStatus;
                            operationInfo->UnlockTxDone = subStateTxDone;
                            if (subStateTxId && !subStateTxDone) {
                                Self->TxIdToSetColumnConstraintOperations[subStateTxId] = operationId;
                            }
                            break;
                        case TSetColumnConstraintOperationInfo::EOperationState::Done:
                        case TSetColumnConstraintOperationInfo::EOperationState::Invalid:
                            break;
                    }

                    loadedOperations[operationId] = operationInfo;

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }

            // Read per-shard validation statuses in SetColumnConstraint
            {
                auto rowset = db.Table<Schema::SetColumnConstraintShardStatus>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    TIndexBuildId operationId = TIndexBuildId(rowset.GetValue<Schema::SetColumnConstraintShardStatus::OperationId>());
                    TShardIdx shardIdx(
                        rowset.GetValue<Schema::SetColumnConstraintShardStatus::OwnerShardIdx>(),
                        rowset.GetValue<Schema::SetColumnConstraintShardStatus::LocalShardIdx>()
                    );
                    auto validateStatus = rowset.GetValue<Schema::SetColumnConstraintShardStatus::Status>();
                    TString issue = rowset.GetValueOrDefault<Schema::SetColumnConstraintShardStatus::Issue>(TString{});

                    auto* opPtr = loadedOperations.FindPtr(operationId);
                    if (!opPtr) {
                        YDB_LOG_WARN_CTX(ctx, "SetColumnConstraint shard status: operation not found",
                            {"id", operationId},
                        );
                        if (!rowset.Next()) {
                            return false;
                        }
                        continue;
                    }
                    auto& operationInfo = **opPtr;

                    TValidateColumnConstraintShardStatus shardStatus(TSerializedTableRange{}, "");
                    shardStatus.ValidateStatus = validateStatus;
                    shardStatus.DebugMessage = issue;

                    operationInfo.ValidationShards.emplace(shardIdx, std::move(shardStatus));
                    operationInfo.DoneValidationShards.insert(shardIdx);

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }

            for (const auto& operationInfo : operationsWithoutPersistedDomain) {
                db.Table<Schema::SetColumnConstraint>().Key(ui64(operationInfo->Id)).Update(
                    NIceDb::TUpdate<Schema::SetColumnConstraint::DomainOwnerId>(operationInfo->DomainPathId.OwnerId),
                    NIceDb::TUpdate<Schema::SetColumnConstraint::DomainLocalId>(operationInfo->DomainPathId.LocalPathId)
                );
            }

            for (auto& [id, operationInfo] : loadedOperations) {
                Self->AddSetColumnConstraintOperation(operationInfo);
                OnComplete.ToProgress(id);
            }

            YDB_LOG_NOTICE_CTX(ctx, "SetColumnConstraint",
                {"records", Self->SetColumnConstraintOperations.size()},
                {"schemeshard", Self->TabletID()},
            );
        }

        // Read snapshot tables
        {
            ui64 records = 0;
            {
                auto rowset = db.Table<Schema::SnapshotTables>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    TTxId id = rowset.GetValue<Schema::SnapshotTables::Id>();

                    TPathId tableId = TPathId(
                        rowset.GetValue<Schema::SnapshotTables::TableOwnerId>(),
                        rowset.GetValue<Schema::SnapshotTables::TableLocalId>());

                    Self->TablesWithSnapshots[tableId].insert(id);
                    Self->SnapshotTables[id].insert(tableId);
                    ++records;

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }
            YDB_LOG_NOTICE_CTX(ctx, "SnapshotTables",
                {"snapshots", Self->SnapshotTables.size()},
                {"tables", records},
                {"schemeshard", Self->TabletID()},
            );


            // read snapshot steps
            {
                auto rowset = db.Table<Schema::SnapshotSteps>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    TTxId id = rowset.GetValue<Schema::SnapshotSteps::Id>();
                    Y_VERIFY_S(Self->SnapshotTables.contains(id), "Snapshot not found"
                                   << ": id# " << id);

                    TStepId stepId = rowset.GetValue<Schema::SnapshotSteps::StepId>();

                    Self->SnapshotsStepIds[id] = stepId;

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }
            YDB_LOG_NOTICE_CTX(ctx, "SnapshotSteps",
                {"snapshots", Self->SnapshotsStepIds.size()},
                {"schemeshard", Self->TabletID()},
            );
        }

        // Read long locks
        {
            auto rowset = db.Table<Schema::LongLocks>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                auto pathId = TPathId(
                    rowset.GetValue<Schema::LongLocks::PathOwnerId>(),
                    rowset.GetValue<Schema::LongLocks::PathLocalId>());

                TTxId txId = rowset.GetValue<Schema::LongLocks::LockId>();

                Self->LockedPaths[pathId] = txId;

                if (!rowset.Next()) {
                    return false;
                }
            }
        }
        YDB_LOG_NOTICE_CTX(ctx, "LongLocks",
            {"records", Self->LockedPaths.size()},
            {"schemeshard", Self->TabletID()},
        );

        // Read sequences
        {
            auto rowset = db.Table<Schema::Sequences>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::Sequences::PathId>());
                ui64 alterVersion = rowset.GetValue<Schema::Sequences::AlterVersion>();
                NKikimrSchemeOp::TSequenceDescription description;
                Y_ABORT_UNLESS(description.ParseFromString(rowset.GetValue<Schema::Sequences::Description>()));
                NKikimrSchemeOp::TSequenceSharding sharding;
                Y_ABORT_UNLESS(sharding.ParseFromString(rowset.GetValue<Schema::Sequences::Sharding>()));

                TSequenceInfo::TPtr sequenceInfo = new TSequenceInfo(alterVersion, std::move(description), std::move(sharding));
                Self->Sequences.Set(pathId, sequenceInfo);

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read sequences (alters)
        {
            auto rowset = db.Table<Schema::SequencesAlters>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::SequencesAlters::PathId>());
                ui64 alterVersion = rowset.GetValue<Schema::SequencesAlters::AlterVersion>();
                NKikimrSchemeOp::TSequenceDescription description;
                Y_ABORT_UNLESS(description.ParseFromString(rowset.GetValue<Schema::SequencesAlters::Description>()));
                NKikimrSchemeOp::TSequenceSharding sharding;
                Y_ABORT_UNLESS(sharding.ParseFromString(rowset.GetValue<Schema::SequencesAlters::Sharding>()));

                TSequenceInfo::TPtr alterData = new TSequenceInfo(alterVersion, std::move(description), std::move(sharding));
                Y_VERIFY_S(Self->Sequences.contains(pathId),
                    "Cannot load alter for sequence " << pathId);
                Self->Sequences.at(pathId)->AlterData = alterData;

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read replications
        {
            auto rowset = db.Table<Schema::Replications>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::Replications::PathId>());
                ui64 alterVersion = rowset.GetValue<Schema::Replications::AlterVersion>();
                NKikimrSchemeOp::TReplicationDescription description;
                Y_ABORT_UNLESS(description.ParseFromString(rowset.GetValue<Schema::Replications::Description>()));

                TReplicationInfo::TPtr replicationInfo = new TReplicationInfo(alterVersion, std::move(description));
                Self->Replications.Set(pathId, replicationInfo);

                if (replicationControllers.contains(pathId)) {
                    replicationInfo->ControllerShardIdx = replicationControllers.at(pathId);
                }

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read replication alters
        {
            auto rowset = db.Table<Schema::ReplicationsAlterData>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::ReplicationsAlterData::PathId>());
                ui64 alterVersion = rowset.GetValue<Schema::ReplicationsAlterData::AlterVersion>();
                NKikimrSchemeOp::TReplicationDescription description;
                Y_ABORT_UNLESS(description.ParseFromString(rowset.GetValue<Schema::ReplicationsAlterData::Description>()));

                TReplicationInfo::TPtr alterData = new TReplicationInfo(alterVersion, std::move(description));
                Y_VERIFY_S(Self->Replications.contains(pathId),
                    "Cannot load alter for replication " << pathId);
                auto replicationInfo = Self->Replications.at(pathId);

                alterData->ControllerShardIdx = replicationInfo->ControllerShardIdx;
                replicationInfo->AlterData = alterData;

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read blob depots
        {
            using T = Schema::BlobDepots;

            auto rowset = db.Table<T>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                const TPathId pathId = Self->MakeLocalId(rowset.GetValue<T::PathId>());
                const ui64 alterVersion = rowset.GetValue<T::AlterVersion>();
                NKikimrSchemeOp::TBlobDepotDescription description;
                const bool success = description.ParseFromString(rowset.GetValue<T::Description>());
                Y_ABORT_UNLESS(success);

                auto blobDepot = MakeIntrusive<TBlobDepotInfo>(alterVersion, description);
                Self->BlobDepots.Set(pathId, blobDepot);

                if (const auto it = blobDepotShards.find(pathId); it != blobDepotShards.end()) {
                    blobDepot->BlobDepotShardIdx = it->second;
                    if (const auto jt = Self->ShardInfos.find(it->second); jt != Self->ShardInfos.end()) {
                        blobDepot->BlobDepotTabletId = jt->second.TabletID;
                    }
                }

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        {
            if (!Self->BackgroundSessionsManager->LoadIdempotency(txc)) {
                return false;
            }
        }

        // Read test shard sets
        {
            auto rowset = db.Table<Schema::TestShardSet>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::TestShardSet::PathId>());
                ui64 alterVersion = rowset.GetValue<Schema::TestShardSet::AlterVersion>();
                TString serializedTestShards = rowset.GetValue<Schema::TestShardSet::TestShards>();
                TString serializedCmdInitialize = rowset.GetValue<Schema::TestShardSet::CmdInitialize>();

                TTestShardSetInfo::TPtr testShardSetInfo = new TTestShardSetInfo(alterVersion);

                if (!serializedTestShards.empty()) {
                    NKikimrSchemeOp::TTestShardSetDescription description;
                    Y_PROTOBUF_SUPPRESS_NODISCARD description.ParseFromString(serializedTestShards);
                    for (const auto& shardDesc : description.GetShards()) {
                        TLocalShardIdx localShardIdx(ui64(shardDesc.GetShardIdx()));
                        TShardIdx shardIdx(Self->TabletID(), localShardIdx);
                        TTabletId tabletId(ui64(shardDesc.GetTabletId()));
                        if (auto* shardInfo = Self->ShardInfos.FindPtr(shardIdx)) {
                            tabletId = shardInfo->TabletID;
                        }
                        testShardSetInfo->TestShards[shardIdx] = tabletId;
                    }
                }

                if (!serializedCmdInitialize.empty()) {
                    Y_PROTOBUF_SUPPRESS_NODISCARD testShardSetInfo->CmdInitialize.ParseFromString(serializedCmdInitialize);
                }

                Self->TestShardSets.Set(pathId, testShardSetInfo);
                Self->TabletCounters->Simple()[COUNTER_TEST_SHARD_SET_COUNT].Add(1);

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        for (auto& item : Self->Operations) {
            auto& operation = item.second;
            YDB_LOG_NOTICE_CTX(ctx, "TTxInit for TxInFlight: execute ProgressState for all parts",
                {"txId", operation->TxId},
                {"parts", operation->Parts.size()},
                {"await_num", operation->WaitOperations.size()},
                {"dependent_num", operation->DependentOperations.size()},
                {"schemeshard", Self->TabletID()},
            );

            if (operation->WaitOperations.size()) {
                continue;
            }

            for (auto& part: operation->Parts) {
                TOperationContext context{Self, txc, ctx, OnComplete, DbChanges};
                part->ProgressState(context);
            }
        }

        // Must load before IncrementalRestoreOperations so IncrementalRestoreStates is
        // populated when the contains() check in that block runs.
        {
            auto rowset = db.Table<Schema::IncrementalRestoreState>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                ui64 operationId = rowset.GetValue<Schema::IncrementalRestoreState::OperationId>();
                ui32 stateValue = rowset.GetValue<Schema::IncrementalRestoreState::State>();
                ui32 currentIdx = rowset.GetValue<Schema::IncrementalRestoreState::CurrentIncrementalIdx>();
                TString serializedData = rowset.GetValueOrDefault<Schema::IncrementalRestoreState::SerializedData>("");
                ui32 finalStatus = rowset.GetValueOrDefault<Schema::IncrementalRestoreState::FinalStatus>(0);
                TString finalIssues = rowset.GetValueOrDefault<Schema::IncrementalRestoreState::FinalIssues>("");
                ui64 restoreStartedAtUs = rowset.GetValueOrDefault<Schema::IncrementalRestoreState::RestoreStartedAt>(0);
                ui64 currentStageStartedAtUs = rowset.GetValueOrDefault<Schema::IncrementalRestoreState::CurrentStageStartedAt>(0);
                bool retryScheduled = rowset.GetValueOrDefault<Schema::IncrementalRestoreState::RetryScheduled>(false);
                ui64 nextRetryAttemptAtUs = rowset.GetValueOrDefault<Schema::IncrementalRestoreState::NextRetryAttemptAt>(0);
                bool retryNeeded = rowset.GetValueOrDefault<Schema::IncrementalRestoreState::RetryNeeded>(false);

                auto& state = Self->IncrementalRestoreStates[operationId];
                state.State = static_cast<TIncrementalRestoreState::EState>(stateValue);
                state.CurrentIncrementalIdx = currentIdx;
                state.FinalStatus = finalStatus;
                state.FinalIssues = finalIssues;
                state.RestoreStartedAt = TInstant::MicroSeconds(restoreStartedAtUs);
                state.CurrentStageStartedAt = TInstant::MicroSeconds(currentStageStartedAtUs);
                state.RetryScheduled = retryScheduled;
                state.NextRetryAttemptAt = TInstant::MicroSeconds(nextRetryAttemptAtUs);
                state.RetryNeeded = retryNeeded;
                state.FreshBootRetryAbsorbPending = retryNeeded;

                // Always restore CompletedOperations (late replies for already-Completed
                // sub-ops are dropped by RecordShardResult). Also restore per-shard
                // dispatch sets so TTxInit can re-issue requests for unanswered shards.
                if (!serializedData.empty()) {
                    NKikimrSchemeOp::TIncrementalRestoreOperationsList protoList;
                    if (protoList.ParseFromString(serializedData)) {
                        for (const auto& protoOp : protoList.GetSubOps()) {
                            const TOperationId subOpId(TTxId(protoOp.GetId().GetTxId()), protoOp.GetId().GetSubTxId());
                            const bool hasPerShardData =
                                protoOp.ExpectedShardLocalIdsSize() > 0
                                || protoOp.CompletedShardLocalIdsSize() > 0
                                || protoOp.FailedShardLocalIdsSize() > 0;
                            if (!hasPerShardData) {
                                state.CompletedOperations.insert(subOpId);
                                continue;
                            }
                            auto& tableOp = state.TableOperations[subOpId];
                            tableOp.OperationId = subOpId;
                            tableOp.HasNonRetriableFailure = protoOp.GetHasNonRetriableFailure();
                            tableOp.RequestsDispatched = true;
                            const ui64 ssTablet = Self->TabletID();
                            for (ui64 localId : protoOp.GetExpectedShardLocalIds()) {
                                tableOp.ExpectedShards.insert(TShardIdx(ssTablet, localId));
                            }
                            for (ui64 localId : protoOp.GetCompletedShardLocalIds()) {
                                tableOp.CompletedShards.insert(TShardIdx(ssTablet, localId));
                            }
                            for (ui64 localId : protoOp.GetFailedShardLocalIds()) {
                                tableOp.FailedShards.insert(TShardIdx(ssTablet, localId));
                            }
                            const bool isComplete = tableOp.AllShardsComplete() && !tableOp.HasFailures();
                            if (isComplete) {
                                state.CompletedOperations.insert(subOpId);
                            } else {
                                state.InProgressOperations.insert(subOpId);
                                Self->IncrementalRestoreOperationToState[subOpId] = operationId;
                                Self->TxIdToIncrementalRestore[subOpId.GetTxId()] = operationId;
                            }

                            if (protoOp.HasSrcPathLocalId() && protoOp.HasDstPathLocalId()) {
                                auto& dispatch = state.ShardDispatchByOp[subOpId];
                                dispatch.SrcPathId = TPathId(ssTablet, protoOp.GetSrcPathLocalId());
                                dispatch.DstPathId = TPathId(ssTablet, protoOp.GetDstPathLocalId());
                                dispatch.SchemeShardGeneration = Self->Generation();
                                for (ui64 localId : protoOp.GetExpectedShardLocalIds()) {
                                    TShardIdx shardIdx(ssTablet, localId);
                                    auto shardInfoIt = Self->ShardInfos.find(shardIdx);
                                    if (shardInfoIt != Self->ShardInfos.end()) {
                                        dispatch.ShardTablets[shardIdx] = shardInfoIt->second.TabletID;
                                    }
                                }
                            }
                        }
                    }
                }

                YDB_LOG_NOTICE_CTX(ctx, "TTxInit loaded IncrementalRestoreState",
                    {"operationId", operationId},
                    {"state", stateValue},
                    {"currentIdx", currentIdx},
                    {"schemeshard", Self->TabletID()},
                );

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read incremental restore operations. Reset on each init attempt:
        // a previous attempt may have rolled back deletes after a page fault.
        {
            Self->PersistedIncrementalRestoreOps.clear();
            Self->PersistedIncrementalRestoreItems.clear();
            auto rowset = db.Table<Schema::IncrementalRestoreOperations>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                TTxId txId = rowset.GetValue<Schema::IncrementalRestoreOperations::Id>();
                TString serializedOp = rowset.GetValue<Schema::IncrementalRestoreOperations::Operation>();

                NKikimrSchemeOp::TLongIncrementalRestoreOp op;
                Y_ABORT_UNLESS(op.ParseFromString(serializedOp));

                TOperationId opId(txId, 0);
                bool removed = false;
                if (!RemoveStaleIncrementalRestoreOp(db, opId, op, removed, ctx)) {
                    return false;
                }
                if (removed) {
                    if (!rowset.Next()) {
                        return false;
                    }
                    continue;
                }
                Self->LongIncrementalRestoreOps[opId] = op;
                Self->PersistedIncrementalRestoreOps[ui64(txId)] = TPathId(
                    op.GetBackupCollectionPathId().GetOwnerId(), op.GetBackupCollectionPathId().GetLocalId());

                if (op.HasBackupCollectionPathId()) {
                    // Skip path-state re-locking for terminal restores: leaving paths in
                    // EPathStateIncoming/Outgoing would block DDL until manual FORGET.
                    auto stateIt = Self->IncrementalRestoreStates.find(ui64(txId));
                    const bool isTerminal = stateIt != Self->IncrementalRestoreStates.end()
                        && (stateIt->second.State == TIncrementalRestoreState::EState::Completed
                         || stateIt->second.State == TIncrementalRestoreState::EState::Failed);
                    if (!isTerminal) {
                        RestoreIncrementalRestoreOpPathStates(op);
                    }
                }

                YDB_LOG_NOTICE_CTX(ctx, "TTxInit loaded LongIncrementalRestoreOp",
                    {"txId", txId},
                    {"operationId", opId},
                    {"schemeshard", Self->TabletID()},
                );

                if (!rowset.Next()) {
                    return false;
                }
            }

            // Check for orphaned incremental restore operations during restart
            for (const auto& [opId, op] : Self->LongIncrementalRestoreOps) {
                TTxId txId = opId.GetTxId();

                // Skip orphan recovery for ops whose state was already loaded above.
                if (Self->IncrementalRestoreStates.contains(ui64(txId))) {
                    continue;
                }

                ScheduleOrphanedIncrementalRestoreOp(opId, op, OnComplete, ctx);
            }
        }

        for (const auto& [opId, op] : Self->LongIncrementalRestoreOps) {
            ui64 operationId = opId.GetTxId().GetValue();
            if (Self->IncrementalRestoreStates.contains(operationId)) {
                auto& state = Self->IncrementalRestoreStates[operationId];

                for (const auto& backupName : op.GetIncrementalBackupTrimmedNames()) {
                    TPathId dummyPathId;
                    state.AddIncrementalBackup(dummyPathId, backupName, 0);
                }

                state.BackupCollectionPathId = TPathId(
                    op.GetBackupCollectionPathId().GetOwnerId(),
                    op.GetBackupCollectionPathId().GetLocalId());
                state.OriginalOperationId = operationId;

                YDB_LOG_NOTICE_CTX(ctx, "TTxInit reconstructed IncrementalBackups for operation",
                    {"operationId", operationId},
                    {"backups_count", state.IncrementalBackups.size()},
                    {"schemeshard", Self->TabletID()},
                );
            }
        }

        // Restore InFlightItems for sub-ops still tracked by Self->Operations.
        // Orphans are dropped; the orchestrator's re-entry re-enqueues them.
        {
            auto irow = db.Table<Schema::IncrementalRestoreItem>().Range().Select();
            if (!irow.IsReady()) {
                return false;
            }
            while (!irow.EndOfSet()) {
                ui64 originalOpId = irow.GetValue<Schema::IncrementalRestoreItem::OriginalOpId>();
                ui32 itemSeq = irow.GetValue<Schema::IncrementalRestoreItem::ItemSeq>();
                ui32 kind = irow.GetValue<Schema::IncrementalRestoreItem::ItemKind>();
                ui64 tableLocal = irow.GetValueOrDefault<Schema::IncrementalRestoreItem::TablePathId>(0);
                ui64 waitTxId = irow.GetValueOrDefault<Schema::IncrementalRestoreItem::WaitTxId>(0);
                ui64 srcTableLocal = irow.GetValueOrDefault<Schema::IncrementalRestoreItem::SrcTablePathId>(0);

                Self->PersistedIncrementalRestoreItems[originalOpId].insert(itemSeq);
                auto stateIt = Self->IncrementalRestoreStates.find(originalOpId);
                if (stateIt == Self->IncrementalRestoreStates.end()) {
                    // A legacy orphan may still have a live child. Keep its
                    // durable association so another reboot cannot mistake the
                    // parent for abandoned work after losing this evidence.
                    if (waitTxId == 0 || !Self->Operations.contains(TTxId(waitTxId))) {
                        Self->PersistRemoveIncrementalRestoreItem(db, originalOpId, itemSeq);
                    }
                    if (!irow.Next()) return false;
                    continue;
                }
                auto& state = stateIt->second;

                // Bookkeeping: track NextItemSeq so future enqueues don't collide.
                state.NextItemSeq = Max(state.NextItemSeq, itemSeq + 1);

                if (waitTxId != 0 && Self->Operations.contains(TTxId(waitTxId))) {
                    // Sub-op survived reboot. Rebuild reverse mappings.
                    TIncrementalRestoreState::TItem item;
                    item.ItemSeq = itemSeq;
                    item.Kind = static_cast<TIncrementalRestoreState::TItem::EKind>(kind);
                    item.TablePathId = TPathId(Self->TabletID(), tableLocal);
                    item.SrcTablePathId = srcTableLocal
                        ? TPathId(Self->TabletID(), srcTableLocal)
                        : TPathId{};
                    item.WaitTxId = waitTxId;
                    state.InFlightItems[itemSeq] = std::move(item);
                    state.WaitTxIdToItemSeq[waitTxId] = itemSeq;
                    Self->TxIdToIncrementalRestore[TTxId(waitTxId)] = originalOpId;
                } else {
                    // Sub-op didn't survive reboot. Drop; re-entry will re-enqueue.
                    Self->PersistRemoveIncrementalRestoreItem(db, originalOpId, itemSeq);
                }

                if (!irow.Next()) return false;
            }
        }

        for (auto& [operationId, state] : Self->IncrementalRestoreStates) {
            // Finalizing without a surviving finalize sub-op: reset to Running so the
            // orchestrator re-triggers it (SyncIndexSchemaVersions/ReleasePathState are idempotent).
            if (state.State == TIncrementalRestoreState::EState::Finalizing) {
                bool finalizeStillInFlight = false;
                for (const auto& [_, item] : state.InFlightItems) {
                    if (item.Kind == TIncrementalRestoreState::TItem::EKind::Finalize
                        && item.WaitTxId != 0
                        && Self->Operations.contains(TTxId(item.WaitTxId))) {
                        finalizeStillInFlight = true;
                        break;
                    }
                }
                if (!finalizeStillInFlight) {
                    YDB_LOG_NOTICE_CTX(ctx, "TTxInit resetting Finalizing -> Running because finalize sub-op missing",
                        {"operationId", operationId},
                        {"schemeshard", Self->TabletID()},
                    );
                    state.State = TIncrementalRestoreState::EState::Running;
                    db.Table<Schema::IncrementalRestoreState>().Key(operationId).Update(
                        NIceDb::TUpdate<Schema::IncrementalRestoreState::State>(
                            static_cast<ui32>(state.State)));
                }
            }

            if (state.State == TIncrementalRestoreState::EState::Running ||
                state.State == TIncrementalRestoreState::EState::Finalizing) {
                YDB_LOG_NOTICE_CTX(ctx, "TTxInit resuming incremental restore operation",
                    {"operationId", operationId},
                    {"state", static_cast<ui32>(state.State)},
                    {"currentIdx", state.CurrentIncrementalIdx},
                    {"schemeshard", Self->TabletID()},
                );

                Self->ReDispatchPathAIncrementalRestoreOnInit(operationId, state, ctx);

                OnComplete.Send(Self->SelfId(),
                    new TEvPrivate::TEvProgressIncrementalRestore(operationId));
            }
        }

        // Read incremental backups
        {
            {
                auto rowset = db.Table<Schema::IncrementalBackups>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    ui64 id = rowset.GetValue<Schema::IncrementalBackups::Id>();
                    auto domainPathId = TPathId(rowset.GetValueOrDefault<Schema::IncrementalBackups::DomainPathOwnerId>(selfId),
                                                rowset.GetValue<Schema::IncrementalBackups::DomainPathId>());

                    TIncrementalBackupInfo::TPtr backupInfo = new TIncrementalBackupInfo(id, domainPathId);

                    backupInfo->State = static_cast<TIncrementalBackupInfo::EState>(rowset.GetValue<Schema::IncrementalBackups::State>());

                    backupInfo->StartTime = TInstant::Seconds(rowset.GetValueOrDefault<Schema::IncrementalBackups::StartTime>());
                    backupInfo->EndTime = TInstant::Seconds(rowset.GetValueOrDefault<Schema::IncrementalBackups::EndTime>());
                    if (rowset.HaveValue<Schema::IncrementalBackups::UserSID>()) {
                        backupInfo->UserSID = rowset.GetValue<Schema::IncrementalBackups::UserSID>();
                    }

                    Self->IncrementalBackups[id] = backupInfo;

                    if (!backupInfo->IsFinished()) {
                        IncrementalBackupsToResume.push_back(backupInfo->Id);
                    }

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }

            {
                auto rowset = db.Table<Schema::IncrementalBackupItems>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    ui64 id = rowset.GetValue<Schema::IncrementalBackupItems::Id>();
                    Y_VERIFY_S(Self->IncrementalBackups.contains(id), "Incremental backup is not found"
                               << ": id# " << id);

                    TIncrementalBackupInfo::TPtr info = Self->IncrementalBackups.at(id);

                    TPathId pathId = TPathId(rowset.GetValue<Schema::IncrementalBackupItems::PathOwnerId>(),
                                             rowset.GetValue<Schema::IncrementalBackupItems::PathId>());

                    auto& item = info->Items[pathId];

                    item.State = static_cast<TIncrementalBackupInfo::TItem::EState>(rowset.GetValue<Schema::IncrementalBackupItems::State>());
                    item.PathId = pathId;

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }
        }

        {
            {
                auto rowset = db.Table<Schema::FullBackups>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    ui64 id = rowset.GetValue<Schema::FullBackups::Id>();
                    auto domainPathId = TPathId(rowset.GetValueOrDefault<Schema::FullBackups::DomainPathOwnerId>(selfId),
                                                rowset.GetValue<Schema::FullBackups::DomainPathId>());

                    TFullBackupInfo::TPtr backupInfo = new TFullBackupInfo(id, domainPathId);

                    backupInfo->State = static_cast<TFullBackupInfo::EState>(rowset.GetValue<Schema::FullBackups::State>());

                    backupInfo->StartTime = TInstant::Seconds(rowset.GetValueOrDefault<Schema::FullBackups::StartTime>());
                    backupInfo->EndTime = TInstant::Seconds(rowset.GetValueOrDefault<Schema::FullBackups::EndTime>());
                    if (rowset.HaveValue<Schema::FullBackups::UserSID>()) {
                        backupInfo->UserSID = rowset.GetValue<Schema::FullBackups::UserSID>();
                    }
                    if (rowset.HaveValue<Schema::FullBackups::FinalIssues>()) {
                        backupInfo->FinalIssues = rowset.GetValue<Schema::FullBackups::FinalIssues>();
                    }
                    backupInfo->BackupCollectionPathId = TPathId(
                        rowset.GetValueOrDefault<Schema::FullBackups::BackupCollectionPathOwnerId>(selfId),
                        rowset.GetValueOrDefault<Schema::FullBackups::BackupCollectionLocalPathId>());

                    backupInfo->ExpectedItemCount =
                        rowset.GetValueOrDefault<Schema::FullBackups::ExpectedItemCount>(0);

                    Self->FullBackups[id] = backupInfo;

                    if (!backupInfo->IsFinished()) {
                        FullBackupsToResume.push_back(backupInfo->Id);
                        // Only in-progress ops block concurrent backups on the same collection.
                        if (backupInfo->BackupCollectionPathId) {
                            Self->BCPathToFullBackup[backupInfo->BackupCollectionPathId] = backupInfo->Id;
                        }
                    }

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }

            {
                auto rowset = db.Table<Schema::FullBackupItems>().Range().Select();
                if (!rowset.IsReady()) {
                    return false;
                }

                while (!rowset.EndOfSet()) {
                    ui64 id = rowset.GetValue<Schema::FullBackupItems::Id>();
                    Y_VERIFY_S(Self->FullBackups.contains(id), "Full backup is not found"
                               << ": id# " << id);

                    TFullBackupInfo::TPtr info = Self->FullBackups.at(id);

                    TPathId pathId = TPathId(rowset.GetValue<Schema::FullBackupItems::PathOwnerId>(),
                                             rowset.GetValue<Schema::FullBackupItems::PathId>());

                    auto& item = info->Items[pathId];

                    item.State = static_cast<TFullBackupInfo::TItem::EState>(rowset.GetValue<Schema::FullBackupItems::State>());
                    item.PathId = pathId;

                    if (!rowset.Next()) {
                        return false;
                    }
                }
            }
        }

        { // Read secrets
            auto rowset = db.Table<Schema::Secrets>().Range().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                const TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::Secrets::PathId>());
                const ui64 version = rowset.GetValue<Schema::Secrets::AlterVersion>();
                NKikimrSchemeOp::TSecretDescription description;
                Y_ABORT_UNLESS(description.ParseFromString(rowset.GetValue<Schema::Secrets::Description>()));

                TSecretInfo::TPtr secretInfo = new TSecretInfo(version, std::move(description));
                Self->Secrets.Set(pathId, secretInfo);

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read secrets alters
        {
            auto rowset = db.Table<Schema::SecretsAlterData>().Select();
            if (!rowset.IsReady()) {
                return false;
            }

            while (!rowset.EndOfSet()) {
                const TPathId pathId = Self->MakeLocalId(rowset.GetValue<Schema::SecretsAlterData::PathId>());
                const ui64 version = rowset.GetValue<Schema::SecretsAlterData::AlterVersion>();
                NKikimrSchemeOp::TSecretDescription description;
                Y_ABORT_UNLESS(description.ParseFromString(rowset.GetValue<Schema::SecretsAlterData::Description>()));

                TSecretInfo::TPtr alterData = new TSecretInfo(version, std::move(description));
                Y_VERIFY_S(Self->Secrets.contains(pathId), "Cannot load alter for secret " << pathId);

                auto secretInfo = Self->Secrets.at(pathId);
                secretInfo->AlterData = alterData;

                if (!rowset.Next()) {
                    return false;
                }
            }
        }

        // Read forced compactions
        {
            auto compactionsRowset = db.Table<Schema::ForcedCompactions>().Select();
            if (!compactionsRowset.IsReady()) {
                return false;
            }

            while (!compactionsRowset.EndOfSet()) {
                auto info = MakeIntrusive<TForcedCompactionInfo>();
                info->Id = compactionsRowset.GetValue<Schema::ForcedCompactions::Id>();
                info->State = static_cast<TForcedCompactionInfo::EState>(compactionsRowset.GetValue<Schema::ForcedCompactions::State>());
                info->TablePathId = TPathId(
                        compactionsRowset.GetValue<Schema::ForcedCompactions::TableOwnerId>(),
                        compactionsRowset.GetValue<Schema::ForcedCompactions::TableLocalId>()
                );
                info->SubdomainPathId = TPathId(
                        compactionsRowset.GetValue<Schema::ForcedCompactions::SubdomainOwnerId>(),
                        compactionsRowset.GetValue<Schema::ForcedCompactions::SubdomainLocalId>()
                );
                info->Cascade = compactionsRowset.GetValue<Schema::ForcedCompactions::Cascade>();
                info->MaxShardsInFlight = compactionsRowset.GetValue<Schema::ForcedCompactions::MaxShardsInFlight>();
                if (compactionsRowset.HaveValue<Schema::ForcedCompactions::UserSID>()) {
                    info->UserSID = compactionsRowset.GetValue<Schema::ForcedCompactions::UserSID>();
                }
                info->StartTime = TInstant::Seconds(compactionsRowset.GetValueOrDefault<Schema::ForcedCompactions::StartTime>());
                info->EndTime = TInstant::Seconds(compactionsRowset.GetValueOrDefault<Schema::ForcedCompactions::EndTime>());
                info->TotalShardCount = compactionsRowset.GetValueOrDefault<Schema::ForcedCompactions::TotalShardCount>();
                info->DoneShardCount = compactionsRowset.GetValueOrDefault<Schema::ForcedCompactions::DoneShardCount>();

                if (compactionsRowset.HaveValue<Schema::ForcedCompactions::SerializedData>()) {
                    NKikimrForcedCompaction::TForcedCompactionData data;
                    if (data.ParseFromString(compactionsRowset.GetValue<Schema::ForcedCompactions::SerializedData>())) {
                        for (const auto& tablePathId : data.GetTablesToCompact()) {
                            info->TablesToCompact.insert(TPathId::FromProto(tablePathId));
                        }
                    }
                } else {
                    info->TablesToCompact.insert(info->TablePathId); // Backward compatibility
                }

                // don't add compactions with empty tables to compact
                if (!info->TablesToCompact.empty()) {
                    Self->AddForcedCompaction(info);
                } else {
                    YDB_LOG_WARN_CTX(ctx, "Empty tables to compact",
                        {"compaction", info->Id},
                        {"schemeshard", Self->TabletID()},
                    );
                }

                if (!compactionsRowset.Next()) {
                    return false;
                }
            }

            auto shardsRowset = db.Table<Schema::WaitingForcedCompactionShards>().Select();
            if (!shardsRowset.IsReady()) {
                return false;
            }

            while (!shardsRowset.EndOfSet()) {
                const auto shardIdx = TShardIdx(
                    shardsRowset.GetValue<Schema::WaitingForcedCompactionShards::OwnerShardIdx>(),
                    shardsRowset.GetValue<Schema::WaitingForcedCompactionShards::LocalShardIdx>()
                );

                auto compactionId = shardsRowset.GetValue<Schema::WaitingForcedCompactionShards::ForcedCompactionId>();

                if (auto* info = Self->ForcedCompactions.FindPtr(compactionId)) {
                    if (const auto* shardInfo = Self->ShardInfos.FindPtr(shardIdx); shardInfo && (*info)->TablesToCompact.contains(shardInfo->PathId)) {
                        Self->AddForcedCompactionShard(shardIdx, shardInfo->PathId, *info);
                    } else {
                        YDB_LOG_WARN_CTX(ctx, "Unknown shardIdx for compaction",
                            {"shardIdx", shardIdx},
                            {"compaction", compactionId},
                            {"schemeshard", Self->TabletID()},
                        );
                        Self->ForgetForcedCompactionShard(shardIdx, *info);
                    }
                } else {
                    YDB_LOG_WARN_CTX(ctx, "Unknown forced compaction id",
                        {"compaction", compactionId},
                        {"shardIdx", shardIdx},
                        {"schemeshard", Self->TabletID()},
                    );
                    Self->ForgetForcedCompactionShard(shardIdx, nullptr);
                }

                if (!shardsRowset.Next()) {
                    return false;
                }
            }
        }

        CollectObjectsToClean();

        OnComplete.ApplyOnExecute(Self, txc, ctx);
        DbChanges.Apply(Self, txc, ctx);

#ifndef NDEBUG
        // After init rebuilds all references, DbRefCounts must reconcile —
        // catches restoration drift at load time.
        Self->DebugCheckDbRefIntegrity();
#endif
        return true;
    }

    // Validate before rebuilding any path locks. Removing the obsolete header,
    // rather than just skipping a bad path, also makes the repaired database safe
    // for readers which do not have this recovery check.
    TString ValidateIncrementalRestoreOp(const NKikimrSchemeOp::TLongIncrementalRestoreOp& op,
                                        bool terminal) {
        TString issue;
        auto checkPath = [&](const TPath& path) {
            if (issue.empty() && (!path.IsResolved() || path.Base()->Dropped())) {
                issue = TStringBuilder() << "Missing or dropped path: " << path.PathString();
            }
        };

        if (!op.HasBackupCollectionPathId()) {
            issue = "Missing BackupCollectionPathId";
        }
        const TPathId collectionId(op.GetBackupCollectionPathId().GetOwnerId(),
                                   op.GetBackupCollectionPathId().GetLocalId());
        TPath collection = TPath::Init(collectionId, Self);
        checkPath(collection);
        if (issue.empty() && !Self->BackupCollections.contains(collectionId)) {
            issue = TStringBuilder() << "Missing backup collection metadata: " << collectionId;
        }

        // Completed/failed history does not require its old tables to exist.
        // Its collection still identifies the database for Get/List/FORGET.
        if (terminal && issue.empty()) {
            return {};
        }

        for (const auto& tablePath : op.GetTablePathList()) {
            const TPath table = TPath::Resolve(tablePath, Self);
            checkPath(table);
            if (!collection.IsResolved() || table.IsEmpty()) {
                continue;
            }
            std::pair<TString, TString> splitPath;
            TString error;
            if (!TrySplitPathByDb(tablePath, collection.GetDomainPathString(), splitPath, error)) {
                if (issue.empty()) {
                    issue = error;
                }
                continue;
            }
            const TString& relativeTablePath = splitPath.second;
            const TString prefix = collection.PathString() + "/";
            if (op.HasFullBackupTrimmedName()) {
                checkPath(TPath::Resolve(prefix + NBackup::FullBackupDirName(op.GetFullBackupTrimmedName())
                    + "/" + relativeTablePath, Self));
            }
            for (const auto& name : op.GetIncrementalBackupTrimmedNames()) {
                const TPath incrementalTable = TPath::Resolve(prefix + NBackup::IncrementalBackupDirName(name)
                    + "/" + relativeTablePath, Self);
                // Proposal and dispatch skip absent entries in an incremental
                // snapshot. Only an existing tombstone is evidence of stale work.
                if (incrementalTable.IsResolved()) {
                    checkPath(incrementalTable);
                }
            }
        }
        return issue;
    }

    bool RemoveStaleIncrementalRestoreOp(NIceDb::TNiceDb& db, const TOperationId& opId,
                                        const NKikimrSchemeOp::TLongIncrementalRestoreOp& op,
                                        bool& removed, const TActorContext& ctx) {
        removed = false;
        const ui64 id = ui64(opId.GetTxId());
        const auto* state = Self->IncrementalRestoreStates.FindPtr(id);
        const bool terminal = state && (state->State == TIncrementalRestoreState::EState::Completed
            || state->State == TIncrementalRestoreState::EState::Failed);
        const TString issue = ValidateIncrementalRestoreOp(op, terminal);
        if (issue.empty()) {
            return true;
        }

        // Full-copy and path-state parts share the original restore's TxId.
        // A destination name may now belong to a different restore, so resolving
        // that name (even to a restore-specific TxState) cannot prove ownership.
        if (Self->Operations.contains(opId.GetTxId())) {
            return true;
        }
        // Legacy sub-ops may have no item row. Use the persisted collection
        // identity: finalization targets it, and incremental schema sub-ops read
        // its descendants. A recreated collection has a different PathId.
        const TPathId collectionId(op.GetBackupCollectionPathId().GetOwnerId(),
                                   op.GetBackupCollectionPathId().GetLocalId());
        for (const auto& [txId, tx] : Self->TxInFlight) {
            if (txId.GetTxId() == opId.GetTxId()
                || (collectionId && tx.TxType == TTxState::TxIncrementalRestoreFinalize
                    && tx.TargetPathId == collectionId)) {
                return true;
            }
            if (tx.TxType != TTxState::TxRestoreIncrementalBackupAtTable || !collectionId) {
                continue;
            }
            auto pathId = tx.SourcePathId;
            while (pathId) {
                if (pathId == collectionId) {
                    return true;
                }
                const auto* path = Self->PathsById.FindPtr(pathId);
                if (!path || (*path)->IsRoot()) {
                    break;
                }
                pathId = (*path)->ParentPathId;
            }
        }

        // A recorded failure is a reply, not outstanding work. For terminal
        // records require an answer for every expected shard before cleanup.
        // Nonterminal restores may still retry failures and must be preserved.
        if (state) {
            for (const auto& childId : state->InProgressOperations) {
                if (!terminal || Self->Operations.contains(childId.GetTxId())) {
                    return true;
                }
                const auto* tableOp = state->TableOperations.FindPtr(childId);
                if (!tableOp || !tableOp->AllShardsComplete()) {
                    return true;
                }
            }
        }
        TVector<ui32> itemSeqs;
        auto items = db.Table<Schema::IncrementalRestoreItem>().Range(id).Select();
        if (!items.IsReady()) {
            return false;
        }
        while (!items.EndOfSet()) {
            const ui64 waitTxId = items.GetValueOrDefault<Schema::IncrementalRestoreItem::WaitTxId>(0);
            if (waitTxId && Self->Operations.contains(TTxId(waitTxId))) {
                return true;
            }
            itemSeqs.push_back(items.GetValue<Schema::IncrementalRestoreItem::ItemSeq>());
            if (!items.Next()) {
                return false;
            }
        }

        // Init has not reconstructed this operation's path states or item maps
        // yet. Dropped paths retain StepDropped/NotExist; surviving paths are not
        // re-locked. Commit all deletions together, including untracked items.
        for (ui32 seq : itemSeqs) {
            Self->PersistRemoveIncrementalRestoreItem(db, id, seq);
        }
        Self->PersistRemoveLongIncrementalRestoreOp(db, id);
        db.Table<Schema::IncrementalRestoreState>().Key(id).Delete();
        Self->CleanupIncrementalRestoreItems(id, db, Self->IncrementalRestoreStates.FindPtr(id));
        for (auto it = Self->IncrementalRestoreOperationToState.begin();
             it != Self->IncrementalRestoreOperationToState.end();) {
            if (it->second == id) {
                const auto toErase = it++;
                Self->IncrementalRestoreOperationToState.erase(toErase);
            } else {
                ++it;
            }
        }
        Self->IncrementalRestoreStates.erase(id);
        removed = true;
        YDB_LOG_WARN_CTX(ctx, "TTxInit removed stale incremental restore operation",
            {"operationId", opId},
            {"reason", issue},
            {"schemeshard", Self->TabletID()},
        );
        return true;
    }

    void RestoreIncrementalRestoreOpPathStates(const NKikimrSchemeOp::TLongIncrementalRestoreOp& op) {
        TPathId backupCollectionPathId = TPathId(
            op.GetBackupCollectionPathId().GetOwnerId(),
            op.GetBackupCollectionPathId().GetLocalId()
        );

        for (const auto& tablePath : op.GetTablePathList()) {
            TPath resolvedPath = TPath::Resolve(tablePath, Self);
            if (resolvedPath.IsResolved() && Self->PathsById.contains(resolvedPath.Base()->PathId)) {
                auto targetPathElement = Self->PathsById.at(resolvedPath.Base()->PathId);
                Y_VERIFY_S(!targetPathElement->Dropped(),
                    "RestoreIncrementalRestoreOpPathStates: path is dropped but data restore is in-flight"
                    << ", pathId: " << resolvedPath.Base()->PathId
                    << ", StepDropped: " << targetPathElement->StepDropped);
                targetPathElement->PathState = TPathElement::EPathState::EPathStateIncomingIncrementalRestore;
            }
        }

        if (Self->PathsById.contains(backupCollectionPathId)) {
            auto sourcePath = Self->PathsById.at(backupCollectionPathId);
            Y_VERIFY_S(!sourcePath->Dropped(),
                "RestoreIncrementalRestoreOpPathStates: path is dropped but data restore is in-flight"
                << ", pathId: " << backupCollectionPathId
                << ", StepDropped: " << sourcePath->StepDropped);
            sourcePath->PathState = TPathElement::EPathState::EPathStateOutgoingIncrementalRestore;

            TPath backupCollectionPath = TPath::Init(backupCollectionPathId, Self);
            if (backupCollectionPath.IsResolved()) {
                TString backupCollectionPathStr = backupCollectionPath.PathString();

                if (op.HasFullBackupTrimmedName()) {
                    TString fullBackupName = NBackup::FullBackupDirName(op.GetFullBackupTrimmedName());
                    TString fullBackupPath = backupCollectionPathStr + "/" + fullBackupName;

                    for (const auto& tablePath : op.GetTablePathList()) {
                        TPath originalTablePath = TPath::Resolve(tablePath, Self);
                        if (originalTablePath.IsResolved()) {
                            std::pair<TString, TString> splitPath;
                            TString error;
                            if (!TrySplitPathByDb(tablePath, backupCollectionPath.GetDomainPathString(), splitPath, error)) {
                                continue;
                            }
                            TString fullBackupTablePath = fullBackupPath + "/" + splitPath.second;

                            TPath fullBackupTableResolvedPath = TPath::Resolve(fullBackupTablePath, Self);
                            if (fullBackupTableResolvedPath.IsResolved() && Self->PathsById.contains(fullBackupTableResolvedPath.Base()->PathId)) {
                                auto backupTablePathElement = Self->PathsById.at(fullBackupTableResolvedPath.Base()->PathId);
                                Y_VERIFY_S(!backupTablePathElement->Dropped(),
                                    "RestoreIncrementalRestoreOpPathStates: path is dropped but data restore is in-flight"
                                    << ", pathId: " << fullBackupTableResolvedPath.Base()->PathId
                                    << ", StepDropped: " << backupTablePathElement->StepDropped);
                                backupTablePathElement->PathState = TPathElement::EPathState::EPathStateOutgoingIncrementalRestore;
                            }
                        }
                    }
                }

                for (const auto& trimmedIncrName : op.GetIncrementalBackupTrimmedNames()) {
                    TString incrBackupName = NBackup::IncrementalBackupDirName(trimmedIncrName);
                    TString incrBackupPath = backupCollectionPathStr + "/" + incrBackupName;

                    for (const auto& tablePath : op.GetTablePathList()) {
                        TPath originalTablePath = TPath::Resolve(tablePath, Self);
                        if (originalTablePath.IsResolved()) {
                            std::pair<TString, TString> splitPath;
                            TString error;
                            if (!TrySplitPathByDb(tablePath, backupCollectionPath.GetDomainPathString(), splitPath, error)) {
                                continue;
                            }
                            TString incrBackupTablePath = incrBackupPath + "/" + splitPath.second;

                            TPath incrBackupTableResolvedPath = TPath::Resolve(incrBackupTablePath, Self);
                            if (incrBackupTableResolvedPath.IsResolved() && Self->PathsById.contains(incrBackupTableResolvedPath.Base()->PathId)) {
                                auto backupTablePathElement = Self->PathsById.at(incrBackupTableResolvedPath.Base()->PathId);
                                Y_VERIFY_S(!backupTablePathElement->Dropped(),
                                    "RestoreIncrementalRestoreOpPathStates: path is dropped but data restore is in-flight"
                                    << ", pathId: " << incrBackupTableResolvedPath.Base()->PathId
                                    << ", StepDropped: " << backupTablePathElement->StepDropped);
                                backupTablePathElement->PathState = TPathElement::EPathState::EPathStateAwaitingOutgoingIncrementalRestore;
                            }
                        }
                    }
                }
            }
        }
    }

    void ScheduleOrphanedIncrementalRestoreOp(const TOperationId& opId, const NKikimrSchemeOp::TLongIncrementalRestoreOp& op, TSideEffects& onComplete, const TActorContext& ctx) {
        TTxId txId = opId.GetTxId();

        bool controlOperationExists = false;
        for (const auto& [txOpId, txState] : Self->TxInFlight) {
            if (txOpId.GetTxId() == txId) {
                controlOperationExists = true;
                break;
            }
        }

        if (!controlOperationExists) {
            TPathId backupCollectionPathId;
            backupCollectionPathId.OwnerId = op.GetBackupCollectionPathId().GetOwnerId();
            backupCollectionPathId.LocalPathId = op.GetBackupCollectionPathId().GetLocalId();

            YDB_LOG_NOTICE_CTX(ctx, "TTxInit detected orphaned incremental restore operation during recovery, scheduling TTxProgress to continue operation",
                {"operationId", opId},
                {"txId", txId},
                {"backupCollectionPathId", backupCollectionPathId},
                {"schemeshard", Self->TabletID()},
            );

            TVector<TString> backupNames;
            for (const auto& name : op.GetIncrementalBackupTrimmedNames()) {
                backupNames.push_back(name);
            }
            RestoreIncrementalRestoreOpPathStates(op);
            onComplete.Send(Self->SelfId(),
                new TEvPrivate::TEvRunIncrementalRestore(backupCollectionPathId, opId, backupNames));
        }
    }

    TTxType GetTxType() const override { return TXTYPE_INIT; }

    bool Execute(TTransactionContext &txc, const TActorContext &ctx) override {
        try {
            bool newScheme = CreateScheme(txc);
            if (newScheme)
                return true;
            return ReadEverything(txc, ctx);
        } catch (const TNotReadyTabletException &) {
            return false;
        } catch (const TSchemeErrorTabletException &ex) {
            Y_ABORT("there must be no leaked scheme error exceptions: %s", ex.what());
        } catch (const std::exception& ex) {
            Y_ABORT("there must be no leaked exceptions: %s", ex.what());
        } catch (...) {
            Y_ABORT("there must be no leaked exceptions");
        }
    }

    void Complete(const TActorContext &ctx) override {
        if (Broken) {
            return;
        }

        auto delayPublications = OnComplete.ExtractPublicationsToSchemeBoard(); //there no Populator exist jet
        for (auto& [txId, pathIds] : Publications) {
            std::move(pathIds.begin(), pathIds.end(), std::back_inserter(delayPublications[txId]));
        }

        OnComplete.ApplyOnComplete(Self, ctx);

        if (!Self->IsSchemeShardConfigured()) {
            if (Self->IsDomainSchemeShard) { // self initiation
                Self->Execute(Self->CreateTxInitRoot(), ctx);
            } else { // wait initiation msg
                Self->SignalTabletActive(ctx);
                Self->Become(&TSelf::StateConfigure);
            }
            return;
        }

        // flatten
        TVector<TPathId> cdcStreamScansToResume;
        for (auto& [_, v] : CdcStreamScansToResume) {
            std::move(v.begin(), v.end(), std::back_inserter(cdcStreamScansToResume));
        }

        Self->ActivateAfterInitialization(ctx, {
            .DelayPublications = std::move(delayPublications),
            .ExportIds = ExportsToResume,
            .ImportsIds = ImportsToResume,
            .CdcStreamScans = std::move(cdcStreamScansToResume),
            .TablesToClean = std::move(TablesToClean),
            .TablesWithShadowData = std::move(TablesWithShadowData),
            .TablesWithOrphanedIndexes = std::move(TablesWithOrphanedIndexes),
            .BlockStoreVolumesToClean = std::move(BlockStoreVolumesToClean),
            .RestoreTablesToUnmark = std::move(RestoreTablesToUnmark),
            .IncrementalBackupIds = std::move(IncrementalBackupsToResume),
            .FullBackupIds = std::move(FullBackupsToResume),
            .StreamingQueriesOperations = std::move(StreamingQueriesOperationsToResume),
        });

        Self->ScheduleForcedCompactionProgress(ctx);
    }
};

NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxInit() {
    return new TTxInit(this);
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
