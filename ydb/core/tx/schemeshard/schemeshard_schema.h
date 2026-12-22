#pragma once

#include "schemeshard_types.h"

#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/sys_view_types.pb.h>
#include <ydb/core/protos/tx.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>

#include <ydb/library/login/protos/login.pb.h>

namespace NKikimr::NSchemeShard {

inline constexpr auto ClusterIdTypeId = NScheme::NTypeIds::Uint64;

struct Schema : NIceDb::Schema {
    struct Paths : Table<1> {
        struct Id :                    Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct ParentId :              Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct Name :                  Column<3, NScheme::NTypeIds::Utf8> {};
        struct CreateFinished :        Column<4, NScheme::NTypeIds::Bool> {};  // legacy
        struct PathType :              Column<5, NScheme::NTypeIds::Uint32> {};
        struct StepCreated :           Column<6, NScheme::NTypeIds::Uint64> { using Type = TStepId; };
        struct CreateTxId :            Column<7, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct StepDropped :           Column<8, NScheme::NTypeIds::Uint64> { using Type = TStepId; };
        struct DropTxId :              Column<9, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct Owner :                 Column<10, NScheme::NTypeIds::Utf8> {};
        struct ACL :                   Column<11, NScheme::NTypeIds::String> {};
        struct LastTxId :              Column<12, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct DirAlterVersion :       Column<13, NScheme::NTypeIds::Uint64> {};
        struct UserAttrsAlterVersion : Column<14, NScheme::NTypeIds::Uint64> {};
        struct ACLVersion :            Column<15, NScheme::NTypeIds::Uint64> {};
        struct ParentOwnerId :         Column<16, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; static constexpr Type Default = InvalidOwnerId; };
        struct TempDirOwnerActorId_Deprecated : Column<17, NScheme::NTypeIds::String> {};
        struct TempDirOwnerActorIdRaw : Column<18, NScheme::NTypeIds::ActorId> {}; // Only for EPathType::EPathTypeDir.
                                                                                   // Not empty if dir must be deleted after loosing connection with TempDirOwnerActorId actor.
                                                                                   // See schemeshard__background_cleaning.cpp.

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<Id, ParentId, Name, CreateFinished, PathType, StepCreated, CreateTxId,
            StepDropped, DropTxId, Owner, ACL, LastTxId, DirAlterVersion, UserAttrsAlterVersion, ACLVersion,
            ParentOwnerId, TempDirOwnerActorId_Deprecated, TempDirOwnerActorIdRaw>;
    };

    struct MigratedPaths : Table<50> {
        struct OwnerPathId :           Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :           Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct ParentOwnerId :         Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct ParentLocalId :         Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct Name :                  Column<5, NScheme::NTypeIds::Utf8> {};
        struct PathType :              Column<6, NScheme::NTypeIds::Uint32> {};
        struct StepCreated :           Column<7, NScheme::NTypeIds::Uint64> { using Type = TStepId; };
        struct CreateTxId :            Column<8, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct StepDropped :           Column<9, NScheme::NTypeIds::Uint64> { using Type = TStepId; };
        struct DropTxId :              Column<10, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct Owner :                 Column<11, NScheme::NTypeIds::Utf8> {};
        struct ACL :                   Column<12, NScheme::NTypeIds::String> {};
        struct LastTxId :              Column<13, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct DirAlterVersion :       Column<14, NScheme::NTypeIds::Uint64> {};
        struct UserAttrsAlterVersion : Column<15, NScheme::NTypeIds::Uint64> {};
        struct ACLVersion :            Column<16, NScheme::NTypeIds::Uint64> {};
        struct TempDirOwnerActorId_Deprecated : Column<17, NScheme::NTypeIds::String> {};
        struct TempDirOwnerActorIdRaw : Column<18, NScheme::NTypeIds::ActorId> {}; // Only for EPathType::EPathTypeDir.
                                                                                   // Not empty if dir must be deleted after loosing connection with TempDirOwnerActorId actor.
                                                                                   // See schemeshard__background_cleaning.cpp.

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, ParentOwnerId, ParentLocalId, Name, PathType, StepCreated, CreateTxId,
            StepDropped, DropTxId, Owner, ACL, LastTxId, DirAlterVersion, UserAttrsAlterVersion, ACLVersion, TempDirOwnerActorId_Deprecated,
            TempDirOwnerActorIdRaw>;
    };

    struct TxInFlight : Table<2> { // not in use
        struct TxId :           Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct TxType :         Column<2, NScheme::NTypeIds::Byte> {};
        struct TargetPathId :   Column<3, NScheme::NTypeIds::Uint64> {};
        struct State :          Column<4, NScheme::NTypeIds::Byte> {};
        struct MinStep :        Column<8, NScheme::NTypeIds::Uint64> { using Type = TStepId; };
        struct ExtraBytes :     Column<10, NScheme::NTypeIds::String> {};
        struct StartTime :      Column<11, NScheme::NTypeIds::Uint64> {};
        struct DataTotalSize :  Column<12, NScheme::NTypeIds::Uint64> {};
        struct PlanStep :       Column<13, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<TxId>;
        using TColumns = TableColumns<
            TxId,
            TxType,
            TargetPathId,
            State,
            MinStep,
            ExtraBytes,
            StartTime,
            DataTotalSize,
            PlanStep
        >;
    };

    struct TxDependencies : Table<3> {
        struct TxId :               Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct DependentTxId :      Column<2, NScheme::NTypeIds::Uint64> { using Type = TTxId; };

        using TKey = TableKey<TxId, DependentTxId>;
        using TColumns = TableColumns<TxId, DependentTxId>;
    };

    struct TxShards : Table<11> {
        struct TxId :           Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct ShardIdx :       Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct Operation :      Column<3, NScheme::NTypeIds::Uint32> {};

        using TKey = TableKey<TxId, ShardIdx>;
        using TColumns = TableColumns<TxId, ShardIdx, Operation>;
    };

    struct SysParams : Table<4> {
        struct Id :             Column<1, NScheme::NTypeIds::Uint64> {};
        struct Value :          Column<2, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<Id, Value>;
    };

    /// @note (Tables|Columns).TabId = Paths.Id = Shards.PathId (correct name - PathId)
    struct Tables : Table<5> {
        struct TabId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct NextColId : Column<2, NScheme::NTypeIds::Uint32> {};
        struct PartitionConfig : Column<3, NScheme::NTypeIds::Utf8> {}; // TPartitionConfig, String?
        struct AlterVersion : Column<4, NScheme::NTypeIds::Uint64> {};
        struct AlterTable : Column<5, NScheme::NTypeIds::Utf8> {};   // TTableDescription
        struct AlterTableFull : Column<6, NScheme::NTypeIds::String> {};   // TTableDescription
        struct PartitioningVersion : Column<7, NScheme::NTypeIds::Uint64> {};
        struct TTLSettings : Column<8, NScheme::NTypeIds::String> {};
        struct IsBackup : Column<9, NScheme::NTypeIds::Bool> {};
        struct IsRestore : Column<14, NScheme::NTypeIds::Bool> {};
        struct ReplicationConfig : Column<10, NScheme::NTypeIds::String> {};
        struct IsTemporary : Column<11, NScheme::NTypeIds::Bool> {};
        struct OwnerActorId : Column<12, NScheme::NTypeIds::String> {}; // deprecated
        struct IncrementalBackupConfig : Column<13, NScheme::NTypeIds::String> {};
        struct DetailedMetricsSettings : Column<15, NScheme::NTypeIds::String> {};
        struct MultiColumnStatistics : Column<16, NScheme::NTypeIds::String> {};

        using TKey = TableKey<TabId>;
        using TColumns = TableColumns<
            TabId,
            NextColId,
            PartitionConfig,
            AlterVersion,
            AlterTable,
            AlterTableFull,
            PartitioningVersion,
            TTLSettings,
            IsBackup,
            IsRestore,
            ReplicationConfig,
            IsTemporary,
            OwnerActorId,
            IncrementalBackupConfig,
            DetailedMetricsSettings,
            MultiColumnStatistics
        >;
    };

    struct MigratedTables : Table<54> {
        struct OwnerPathId :         Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :         Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };

        struct NextColId :           Column<3, NScheme::NTypeIds::Uint32> {};
        struct PartitionConfig :     Column<4, NScheme::NTypeIds::Utf8> {}; // TPartitionConfig, String?
        struct AlterVersion :        Column<5, NScheme::NTypeIds::Uint64> {};
        struct AlterTable :          Column<6, NScheme::NTypeIds::Utf8> {};   // TTableDescription
        struct AlterTableFull :      Column<7, NScheme::NTypeIds::String> {};   // TTableDescription
        struct PartitioningVersion : Column<8, NScheme::NTypeIds::Uint64> {};
        struct TTLSettings :         Column<9, NScheme::NTypeIds::String> {};
        struct IsBackup :            Column<10, NScheme::NTypeIds::Bool> {};
        struct IsRestore :           Column<15, NScheme::NTypeIds::Bool> {};
        struct ReplicationConfig :   Column<11, NScheme::NTypeIds::String> {};
        struct IsTemporary :         Column<12, NScheme::NTypeIds::Bool> {};
        struct OwnerActorId :        Column<13, NScheme::NTypeIds::String> {}; // deprecated
        struct IncrementalBackupConfig : Column<14, NScheme::NTypeIds::String> {};
        struct DetailedMetricsSettings : Column<16, NScheme::NTypeIds::String> {};
        struct MultiColumnStatistics :          Column<17, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            NextColId,
            PartitionConfig,
            AlterVersion,
            AlterTable,
            AlterTableFull,
            PartitioningVersion,
            TTLSettings,
            IsBackup,
            IsRestore,
            ReplicationConfig,
            IsTemporary,
            OwnerActorId,
            IncrementalBackupConfig,
            DetailedMetricsSettings,
            MultiColumnStatistics
        >;
    };

    struct Columns : Table<6> {
        struct TabId :          Column<1, NScheme::NTypeIds::Uint64> {};
        struct ColId :          Column<2, NScheme::NTypeIds::Uint32> {};
        struct ColName :        Column<3, NScheme::NTypeIds::Utf8> {};
        struct ColType :        Column<4, NScheme::NTypeIds::Uint32> {};
        struct ColTypeData :    Column<12, NScheme::NTypeIds::String> {};
        struct ColKeyOrder :    Column<5, NScheme::NTypeIds::Uint32> {};
        struct CreateVersion :  Column<6, NScheme::NTypeIds::Uint64> {};
        struct DeleteVersion :  Column<7, NScheme::NTypeIds::Uint64> {};
        struct Family :         Column<8, NScheme::NTypeIds::Uint32> {};
        struct DefaultKind :    Column<9, NScheme::NTypeIds::Uint32> { using Type = ETableColumnDefaultKind; static constexpr Type Default = Type::None; };
        struct DefaultValue :   Column<10, NScheme::NTypeIds::String> {};
        struct NotNull :        Column<11, NScheme::NTypeIds::Bool> {};
        struct SetNotNullInProgress : Column<14, NScheme::NTypeIds::Bool> {};
        struct IsBuildInProgress :  Column<13, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<TabId, ColId>;
        using TColumns = TableColumns<TabId, ColId, ColName, ColType, ColKeyOrder,
            CreateVersion, DeleteVersion, Family, DefaultKind, DefaultValue, NotNull, ColTypeData, IsBuildInProgress, SetNotNullInProgress>;
    };

    struct MigratedColumns : Table<55> {
        struct OwnerPathId :    Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :    Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct ColId :          Column<3, NScheme::NTypeIds::Uint32> {};

        struct ColName :        Column<4, NScheme::NTypeIds::Utf8> {};
        struct ColType :        Column<5, NScheme::NTypeIds::Uint32> {};
        struct ColTypeData :    Column<13, NScheme::NTypeIds::String> {};
        struct ColKeyOrder :    Column<6, NScheme::NTypeIds::Uint32> {};
        struct CreateVersion :  Column<7, NScheme::NTypeIds::Uint64> {};
        struct DeleteVersion :  Column<8, NScheme::NTypeIds::Uint64> {};
        struct Family :         Column<9, NScheme::NTypeIds::Uint32> {};
        struct DefaultKind :    Column<10, NScheme::NTypeIds::Uint32> { using Type = ETableColumnDefaultKind; static constexpr Type Default = Type::None; };
        struct DefaultValue :   Column<11, NScheme::NTypeIds::String> {};
        struct NotNull :        Column<12, NScheme::NTypeIds::Bool> {};
        struct SetNotNullInProgress : Column<15, NScheme::NTypeIds::Bool> {};
        struct IsBuildInProgress :  Column<14, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<OwnerPathId, LocalPathId, ColId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, ColId, ColName, ColType, ColKeyOrder,
            CreateVersion, DeleteVersion, Family, DefaultKind, DefaultValue, NotNull, ColTypeData, IsBuildInProgress, SetNotNullInProgress>;
    };

    struct ColumnAlters : Table<13> {
        struct TabId :          Column<1, NScheme::NTypeIds::Uint64> {};
        struct ColId :          Column<2, NScheme::NTypeIds::Uint32> {};
        struct ColName :        Column<3, NScheme::NTypeIds::Utf8> {};
        struct ColType :        Column<4, NScheme::NTypeIds::Uint32> {};
        struct ColTypeData :    Column<12, NScheme::NTypeIds::String> {};
        struct ColKeyOrder :    Column<5, NScheme::NTypeIds::Uint32> {};
        struct CreateVersion :  Column<6, NScheme::NTypeIds::Uint64> {};
        struct DeleteVersion :  Column<7, NScheme::NTypeIds::Uint64> {};
        struct Family :         Column<8, NScheme::NTypeIds::Uint32> {};
        struct DefaultKind :    Column<9, NScheme::NTypeIds::Uint32> { using Type = ETableColumnDefaultKind; static constexpr Type Default = Type::None; };
        struct DefaultValue :   Column<10, NScheme::NTypeIds::String> {};
        struct NotNull :        Column<11, NScheme::NTypeIds::Bool> {};
        struct SetNotNullInProgress : Column<14, NScheme::NTypeIds::Bool> {};
        struct IsBuildInProgress :  Column<13, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<TabId, ColId>;
        using TColumns = TableColumns<TabId, ColId, ColName, ColType, ColKeyOrder,
            CreateVersion, DeleteVersion, Family, DefaultKind, DefaultValue, NotNull, ColTypeData, IsBuildInProgress, SetNotNullInProgress>;
    };

    struct MigratedColumnAlters : Table<63> {
        struct OwnerPathId :    Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :    Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct ColId :          Column<3, NScheme::NTypeIds::Uint32> {};

        struct ColName :        Column<4, NScheme::NTypeIds::Utf8> {};
        struct ColType :        Column<5, NScheme::NTypeIds::Uint32> {};
        struct ColTypeData :    Column<13, NScheme::NTypeIds::String> {};
        struct ColKeyOrder :    Column<6, NScheme::NTypeIds::Uint32> {};
        struct CreateVersion :  Column<7, NScheme::NTypeIds::Uint64> {};
        struct DeleteVersion :  Column<8, NScheme::NTypeIds::Uint64> {};
        struct Family :         Column<9, NScheme::NTypeIds::Uint32> {};
        struct DefaultKind :    Column<10, NScheme::NTypeIds::Uint32> { using Type = ETableColumnDefaultKind; static constexpr Type Default = Type::None; };
        struct DefaultValue :   Column<11, NScheme::NTypeIds::String> {};
        struct NotNull :        Column<12, NScheme::NTypeIds::Bool> {};
        struct SetNotNullInProgress : Column<15, NScheme::NTypeIds::Bool> {};
        struct IsBuildInProgress :  Column<14, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<OwnerPathId, LocalPathId, ColId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, ColId, ColName, ColType, ColKeyOrder,
            CreateVersion, DeleteVersion, Family, DefaultKind, DefaultValue, NotNull, ColTypeData, IsBuildInProgress, SetNotNullInProgress>;
    };

    struct Shards : Table<7> {
        struct ShardIdx :       Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct TabletId :       Column<2, NScheme::NTypeIds::Uint64> { using Type = TTabletId; };
        struct PathId :         Column<3, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; }; // LocalPathId
        // there can be only 1 schema Tx on a shard at any moment in time
        struct LastTxId :       Column<4, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct TabletType :     Column<5, NScheme::NTypeIds::Uint32> { using Type = TTabletTypes::EType; static constexpr Type Default = ETabletType::TypeInvalid; };
        struct OwnerPathId :    Column<6, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; static constexpr Type Default = InvalidOwnerId; };

        using TKey = TableKey<ShardIdx>;
        using TColumns = TableColumns<ShardIdx, TabletId, PathId, LastTxId, TabletType, OwnerPathId>;
    };

    struct MigratedShards : Table<52> {
        struct OwnerShardId :   Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardId :   Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        struct TabletId :       Column<3, NScheme::NTypeIds::Uint64> { using Type = TTabletId; };
        struct OwnerPathId :    Column<4, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :    Column<5, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };

        // there can be only 1 schema Tx on a shard at any moment in time
        struct LastTxId :       Column<6, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct TabletType :     Column<7, NScheme::NTypeIds::Uint32> { using Type = TTabletTypes::EType; static constexpr Type Default = ETabletType::TypeInvalid; };

        using TKey = TableKey<OwnerShardId, LocalShardId>;
        using TColumns = TableColumns<OwnerShardId, LocalShardId, TabletId, OwnerPathId, LocalPathId, LastTxId, TabletType>;
    };

    struct ChannelsBinding : Table<28> {
        struct ShardId :        Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct ChannelId :      Column<2, NScheme::NTypeIds::Uint32> {};

        struct PoolName :       Column<4, NScheme::NTypeIds::Utf8> {};
        struct Binding :        Column<5, NScheme::NTypeIds::String> {};

        using TKey = TableKey<ShardId, ChannelId>;
        using TColumns = TableColumns<ShardId, ChannelId, PoolName, Binding>;
    };

    struct MigratedChannelsBinding : Table<53> {
        struct OwnerShardId :   Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardId :   Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct ChannelId :      Column<3, NScheme::NTypeIds::Uint32> {};

        struct PoolName :       Column<4, NScheme::NTypeIds::Utf8> {};
        struct Binding :        Column<5, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OwnerShardId, LocalShardId, ChannelId>;
        using TColumns = TableColumns<OwnerShardId, LocalShardId, ChannelId, PoolName, Binding>;
    };

    // Deprecated: superseded by TablePartitionsByShardIdx. Scheduled for removal
    // once the migration to the ShardIdx-keyed format is complete.
    struct TablePartitions : Table<8> {
        struct TabId :          Column<1, NScheme::NTypeIds::Uint64> {};
        struct Id :             Column<2, NScheme::NTypeIds::Uint64> {};
        struct RangeEnd :       Column<3, NScheme::NTypeIds::String> { using Type = TString; };
        struct DatashardIdx :   Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct LastCondErase :  Column<5, NScheme::NTypeIds::Uint64> {};
        struct NextCondErase :  Column<6, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<TabId, Id>;
        using TColumns = TableColumns<TabId, Id, RangeEnd, DatashardIdx, LastCondErase, NextCondErase>;
    };

    // Deprecated: superseded by TablePartitionStatsByShardIdx. Scheduled for removal
    // once the migration to the ShardIdx-keyed format is complete.
    struct TablePartitionStats : Table<101> { // HACK: Force to use policy with multiple levels
        // key
        struct TableOwnerId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct TableLocalId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct PartitionId : Column<3, NScheme::NTypeIds::Uint64> {};

        // seqno
        struct SeqNoGeneration : Column<4, NScheme::NTypeIds::Uint64> {};
        struct SeqNoRound : Column<5, NScheme::NTypeIds::Uint64> {};

        // stats
        struct RowCount : Column<6, NScheme::NTypeIds::Uint64> {};
        struct DataSize : Column<7, NScheme::NTypeIds::Uint64> {};
        struct IndexSize : Column<8, NScheme::NTypeIds::Uint64> {};

        struct LastAccessTime : Column<9, NScheme::NTypeIds::Uint64> { using Type = TInstant::TValue; };
        struct LastUpdateTime : Column<10, NScheme::NTypeIds::Uint64> { using Type = TInstant::TValue; };

        struct ImmediateTxCompleted : Column<11, NScheme::NTypeIds::Uint64> {};
        struct PlannedTxCompleted : Column<12, NScheme::NTypeIds::Uint64> {};
        struct TxRejectedByOverload : Column<13, NScheme::NTypeIds::Uint64> {};
        struct TxRejectedBySpace : Column<14, NScheme::NTypeIds::Uint64> {};
        struct TxCompleteLag : Column<15, NScheme::NTypeIds::Uint64> { using Type = TInstant::TValue; };
        struct InFlightTxCount : Column<16, NScheme::NTypeIds::Uint64> {};

        struct RowUpdates : Column<17, NScheme::NTypeIds::Uint64> {};
        struct RowDeletes : Column<18, NScheme::NTypeIds::Uint64> {};
        struct RowReads : Column<19, NScheme::NTypeIds::Uint64> {};
        struct RangeReads : Column<20, NScheme::NTypeIds::Uint64> {};
        struct RangeReadRows : Column<21, NScheme::NTypeIds::Uint64> {};

        struct CPU : Column<22, NScheme::NTypeIds::Uint64> {};
        struct Memory : Column<23, NScheme::NTypeIds::Uint64> {};
        struct Network : Column<24, NScheme::NTypeIds::Uint64> {};
        struct Storage : Column<25, NScheme::NTypeIds::Uint64> {};
        struct ReadThroughput : Column<26, NScheme::NTypeIds::Uint64> {};
        struct WriteThroughput : Column<27, NScheme::NTypeIds::Uint64> {};
        struct ReadIops : Column<28, NScheme::NTypeIds::Uint64> {};
        struct WriteIops : Column<29, NScheme::NTypeIds::Uint64> {};

        struct SearchHeight : Column<30, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };
        struct FullCompactionTs : Column<31, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };
        struct MemDataSize : Column<32, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };

        // PartCount, PartOwners, ShardState, HasSchemaChanges are volatile data

        // Represented by NKikimrTableStats::TStoragePoolsStats.
        struct StoragePoolsStats : Column<33, NScheme::NTypeIds::String> { using Type = TString; };

        struct ByKeyFilterSize : Column<34, NScheme::NTypeIds::Uint64> {};

        struct LocksAcquired : Column<35, NScheme::NTypeIds::Uint64> {};
        struct LocksWholeShard : Column<36, NScheme::NTypeIds::Uint64> {};
        struct LocksBroken : Column<37, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<TableOwnerId, TableLocalId, PartitionId>;
        using TColumns = TableColumns<
            TableOwnerId,
            TableLocalId,
            PartitionId,
            SeqNoGeneration,
            SeqNoRound,
            RowCount,
            DataSize,
            IndexSize,
            LastAccessTime,
            LastUpdateTime,
            ImmediateTxCompleted,
            PlannedTxCompleted,
            TxRejectedByOverload,
            TxRejectedBySpace,
            TxCompleteLag,
            InFlightTxCount,
            RowUpdates,
            RowDeletes,
            RowReads,
            RangeReads,
            RangeReadRows,
            CPU,
            Memory,
            Network,
            Storage,
            ReadThroughput,
            WriteThroughput,
            ReadIops,
            WriteIops,
            SearchHeight,
            FullCompactionTs,
            MemDataSize,
            StoragePoolsStats,
            ByKeyFilterSize,
            LocksAcquired,
            LocksWholeShard,
            LocksBroken
        >;
    };

    // Deprecated: cross-tablet-migrated counterpart of TablePartitions, superseded
    // by TablePartitionsByShardIdx (whose key shape covers both local and migrated
    // tables). Scheduled for removal once the migration is complete; see also the
    // un-ported write site in schemeshard__init_root.cpp that still targets this
    // table during cross-schemeshard subdomain migration and will need to be
    // redirected to TablePartitionsByShardIdx as part of retirement.
    struct MigratedTablePartitions : Table<56> {
        struct OwnerPathId :    Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :    Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct Id :             Column<3, NScheme::NTypeIds::Uint64> {};

        struct RangeEnd :       Column<4, NScheme::NTypeIds::String> { using Type = TString; };
        struct OwnerShardIdx :  Column<5, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardIdx :  Column<6, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct LastCondErase :  Column<7, NScheme::NTypeIds::Uint64> {};
        struct NextCondErase :  Column<8, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<OwnerPathId, LocalPathId, Id>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, Id, RangeEnd, OwnerShardIdx, LocalShardIdx, LastCondErase, NextCondErase>;
    };

    struct PersQueueGroups : Table<9> {
        struct PathId :          Column<1, NScheme::NTypeIds::Uint64> {};
        struct TabletConfig :    Column<2, NScheme::NTypeIds::Utf8> {};
        struct MaxPQPerShard :   Column<3, NScheme::NTypeIds::Uint32> {};
        struct AlterVersion :    Column<4, NScheme::NTypeIds::Uint64> {};
        struct NextPartitionId : Column<5, NScheme::NTypeIds::Uint32> {};
        struct TotalGroupCount : Column<6, NScheme::NTypeIds::Uint32> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<
            PathId,
            TabletConfig,
            MaxPQPerShard,
            AlterVersion,
            NextPartitionId,
            TotalGroupCount
        >;
    };

    struct PersQueueGroupAlters : Table<12> {
        struct PathId :          Column<1, NScheme::NTypeIds::Uint64> {};
        struct TabletConfig :    Column<2, NScheme::NTypeIds::Utf8> {};
        struct MaxPQPerShard :   Column<3, NScheme::NTypeIds::Uint32> {};
        struct AlterVersion :    Column<4, NScheme::NTypeIds::Uint64> {};
        struct NextPartitionId : Column<6, NScheme::NTypeIds::Uint32> {};
        struct TotalGroupCount : Column<5, NScheme::NTypeIds::Uint32> {};
        // Deprecated: the write-only BootstrapConfig copy is no longer written
        // or read (the wire bootstrap is rebuilt from the table's partitions);
        // the column stays declared so the stored scheme layout is unchanged,
        // and the column id must never be reused.
        struct BootstrapConfig : Column<7, NScheme::NTypeIds::String> { using Type = TString; };

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<
            PathId,
            TabletConfig,
            MaxPQPerShard,
            AlterVersion,
            NextPartitionId,
            TotalGroupCount,
            BootstrapConfig
        >;
    };

    struct PersQueues : Table<10> {
        struct PathId :         Column<1, NScheme::NTypeIds::Uint64> {};
        struct PqId :           Column<2, NScheme::NTypeIds::Uint32> {};
        struct ShardIdx :       Column<3, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct AlterVersion :   Column<4, NScheme::NTypeIds::Uint64> {};
        struct GroupId :        Column<5, NScheme::NTypeIds::Uint32> {};
        struct RangeBegin :     Column<6, NScheme::NTypeIds::String> { using Type = TString; };
        struct RangeEnd :       Column<7, NScheme::NTypeIds::String> { using Type = TString; };
        struct CreateVersion:   Column<8, NScheme::NTypeIds::Uint64> {};
        struct Status:          Column<9, NScheme::NTypeIds::Uint32> {};
        // Parent partition for split and merge operations
        struct Parent:          Column<10, NScheme::NTypeIds::Uint32> {};
        // Adjacent parent partition for merge operation
        struct AdjacentParent:  Column<11, NScheme::NTypeIds::Uint32> {};
        struct CreationTimestampSeconds: Column<12, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId, PqId>;
        using TColumns = TableColumns<
            PathId,
            PqId,
            ShardIdx,
            AlterVersion,
            GroupId,
            RangeBegin,
            RangeEnd,
            CreateVersion,
            Status,
            Parent,
            AdjacentParent,
            CreationTimestampSeconds
        >;
    };

    struct RtmrVolumes : Table<20> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct PartitionsCount : Column<2, NScheme::NTypeIds::Uint32> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, PartitionsCount>;
    };

    struct RTMRPartitions : Table<25> {
        struct PathId :         Column<1, NScheme::NTypeIds::Uint64> {};
        struct PartitionId :    Column<2, NScheme::NTypeIds::String> {};
        struct BusKey :         Column<3, NScheme::NTypeIds::Uint64> {};
        struct ShardIdx :       Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        using TKey = TableKey<PathId, ShardIdx>;
        using TColumns = TableColumns<PathId, PartitionId, BusKey, ShardIdx>;
    };

    struct SolomonVolumes : Table<29> {
        struct PathId :         Column<1, NScheme::NTypeIds::Uint64> {};
        struct Version :        Column<2, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, Version>;
    };

    struct SolomonPartitions : Table<30> {
        struct PathId :         Column<1, NScheme::NTypeIds::Uint64> {};
        struct ShardId :        Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct PartitionId :    Column<3, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId, ShardId>;
        using TColumns = TableColumns<PathId, ShardId, PartitionId>;
    };

    struct AlterSolomonVolumes : Table<75> {
        struct OwnerPathId :    Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :    Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct Version :        Column<3, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, Version>;
    };

    struct AlterSolomonPartitions : Table<76> {
        struct OwnerPathId :    Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :    Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };

        struct ShardOwnerId :   Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct ShardLocalIdx :  Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        struct PartitionId :    Column<5, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<OwnerPathId, LocalPathId, ShardOwnerId, ShardLocalIdx>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, ShardOwnerId, ShardLocalIdx, PartitionId>;
    };

    struct ShardsToDelete : Table<14> {
        struct ShardIdx : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        using TKey = TableKey<ShardIdx>;
        using TColumns = TableColumns<ShardIdx>;
    };

    struct MigratedShardsToDelete : Table<60> {
        struct ShardOwnerId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct ShardLocalIdx : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        using TKey = TableKey<ShardOwnerId, ShardLocalIdx>;
        using TColumns = TableColumns<ShardOwnerId, ShardLocalIdx>;
    };

    struct BackupSettings : Table<15> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct TableName : Column<2, NScheme::NTypeIds::Utf8> {};
        struct YTSettings : Column<3, NScheme::NTypeIds::String> {};
        struct S3Settings : Column<6, NScheme::NTypeIds::String> {};
        struct FSSettings : Column<14, NScheme::NTypeIds::String> {};
        struct TableDescription : Column<7, NScheme::NTypeIds::String> {};
        struct ChangefeedUnderlyingTopics : Column<13, NScheme::NTypeIds::String> {};
        struct NumberOfRetries : Column<8, NScheme::NTypeIds::Uint32> {};
        struct ScanSettings : Column<9, NScheme::NTypeIds::String> {};
        struct NeedToBill : Column<10, NScheme::NTypeIds::Bool> {};
        struct EnableChecksums : Column<11, NScheme::NTypeIds::Bool> {};
        struct EnablePermissions : Column<12, NScheme::NTypeIds::Bool> {};
        struct EncryptionSettings : Column<15, NScheme::NTypeIds::String, false, true> {}; // Sensitive column: contains the key
        struct Compression : Column<16, NScheme::NTypeIds::String> {};
        struct IndexExportPrefixes : Column<17, NScheme::NTypeIds::String> {};
        // deprecated
        struct CreateDestinationFlag : Column<4, NScheme::NTypeIds::Bool> {};
        struct EraseOldDataFlag : Column<5, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<
            PathId,
            TableName,
            YTSettings,
            CreateDestinationFlag,
            EraseOldDataFlag,
            S3Settings,
            TableDescription,
            NumberOfRetries,
            ScanSettings,
            NeedToBill,
            EnableChecksums,
            EnablePermissions,
            ChangefeedUnderlyingTopics,
            FSSettings,
            EncryptionSettings,
            Compression,
            IndexExportPrefixes
        >;
    };

    struct MigratedBackupSettings : Table<64> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };

        struct TableName : Column<3, NScheme::NTypeIds::Utf8> {};
        struct YTSettings : Column<4, NScheme::NTypeIds::String> {};
        struct S3Settings : Column<7, NScheme::NTypeIds::String> {};
        struct FSSettings : Column<15, NScheme::NTypeIds::String> {};
        struct TableDescription : Column<8, NScheme::NTypeIds::String> {};
        struct ChangefeedUnderlyingTopics : Column<14, NScheme::NTypeIds::String> {};
        struct NumberOfRetries : Column<9, NScheme::NTypeIds::Uint32> {};
        struct ScanSettings : Column<10, NScheme::NTypeIds::String> {};
        struct NeedToBill : Column<11, NScheme::NTypeIds::Bool> {};
        struct EnableChecksums : Column<12, NScheme::NTypeIds::Bool> {};
        struct EnablePermissions : Column<13, NScheme::NTypeIds::Bool> {};
        struct EncryptionSettings : Column<16, NScheme::NTypeIds::String, false, true> {}; // Sensitive column: contains the key
        struct Compression : Column<17, NScheme::NTypeIds::String> {};
        struct IndexExportPrefixes : Column<18, NScheme::NTypeIds::String> {};
        // deprecated
        struct CreateDestinationFlag : Column<5, NScheme::NTypeIds::Bool> {};
        struct EraseOldDataFlag : Column<6, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            TableName,
            YTSettings,
            CreateDestinationFlag,
            EraseOldDataFlag,
            S3Settings,
            TableDescription,
            NumberOfRetries,
            ScanSettings,
            NeedToBill,
            EnableChecksums,
            EnablePermissions,
            ChangefeedUnderlyingTopics,
            FSSettings,
            EncryptionSettings,
            Compression,
            IndexExportPrefixes
        >;
    };

    struct CompletedBackups : Table<16> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct TxId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct DateTimeOfCompletion : Column<3, NScheme::NTypeIds::Uint64> {};
        struct SuccessShardCount : Column<4, NScheme::NTypeIds::Uint32> {};
        struct TotalShardCount : Column<5, NScheme::NTypeIds::Uint32> {};
        struct StartTime : Column<6, NScheme::NTypeIds::Uint64> {};
        struct YTSettings : Column<7, NScheme::NTypeIds::String> {};
        struct S3Settings : Column<9, NScheme::NTypeIds::String> {};
        struct DataTotalSize : Column<8, NScheme::NTypeIds::Uint64> {};
        struct Kind : Column<10, NScheme::NTypeIds::Byte> {};
        struct TableDigest : Column<11, NScheme::NTypeIds::String> {};

        using TKey = TableKey<PathId, TxId, DateTimeOfCompletion>;
        using TColumns = TableColumns<
            PathId,
            TxId,
            DateTimeOfCompletion,
            SuccessShardCount,
            TotalShardCount,
            StartTime,
            YTSettings,
            DataTotalSize,
            S3Settings,
            Kind,
            TableDigest
        >;
    };

    struct MigratedCompletedBackups : Table<65> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct TxId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct DateTimeOfCompletion : Column<5, NScheme::NTypeIds::Uint64> {};
        struct SuccessShardCount : Column<6, NScheme::NTypeIds::Uint32> {};
        struct TotalShardCount : Column<7, NScheme::NTypeIds::Uint32> {};
        struct StartTime : Column<8, NScheme::NTypeIds::Uint64> {};
        struct YTSettings : Column<9, NScheme::NTypeIds::String> {};
        struct S3Settings : Column<11, NScheme::NTypeIds::String> {};
        struct DataTotalSize : Column<10, NScheme::NTypeIds::Uint64> {};
        struct Kind : Column<12, NScheme::NTypeIds::Byte> {};
        struct TableDigest : Column<13, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OwnerPathId, LocalPathId, TxId, DateTimeOfCompletion>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            TxId,
            DateTimeOfCompletion,
            SuccessShardCount,
            TotalShardCount,
            StartTime,
            YTSettings,
            DataTotalSize,
            S3Settings,
            Kind,
            TableDigest
        >;
    };

    // *ShardBackupStatus is deprecated, use TxShardStatus instead
    struct ShardBackupStatus : Table<17> {
        struct TxId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct ShardIdx : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct Explain : Column<3, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<TxId, ShardIdx>;
        using TColumns = TableColumns<
            TxId,
            ShardIdx,
            Explain
        >;
    };

    struct MigratedShardBackupStatus : Table<66> {
        struct TxId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct OwnerShardId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct Explain : Column<4, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<TxId, OwnerShardId, LocalShardId>;
        using TColumns = TableColumns<
            TxId,
            OwnerShardId,
            LocalShardId,
            Explain
        >;
    };

    struct TxShardStatus : Table<87> {
        struct TxId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct OwnerShardId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        struct Success : Column<4, NScheme::NTypeIds::Bool> {};
        struct Error : Column<5, NScheme::NTypeIds::Utf8> {};
        struct BytesProcessed : Column<6, NScheme::NTypeIds::Uint64> {};
        struct RowsProcessed : Column<7, NScheme::NTypeIds::Uint64> {};
        struct DataDigest : Column<8, NScheme::NTypeIds::String> {};

        using TKey = TableKey<TxId, OwnerShardId, LocalShardId>;
        using TColumns = TableColumns<
            TxId,
            OwnerShardId,
            LocalShardId,
            Success,
            Error,
            BytesProcessed,
            RowsProcessed,
            DataDigest
        >;
    };

    struct SubDomains : Table<18> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct PlanResolution : Column<3, NScheme::NTypeIds::Uint64> {};
        struct TimeCastBuckets : Column<4, NScheme::NTypeIds::Uint32> {};
        struct DepthLimit : Column<5, NScheme::NTypeIds::Uint64> {};
        struct PathsLimit : Column<6, NScheme::NTypeIds::Uint64> {};
        struct ChildrenLimit : Column<7, NScheme::NTypeIds::Uint64> {};
        struct ShardsLimit : Column<8, NScheme::NTypeIds::Uint64> {};
        struct PathShardsLimit : Column<9, NScheme::NTypeIds::Uint64> {};
        struct TableColumnsLimit : Column<10, NScheme::NTypeIds::Uint64> {};
        struct TableColumnNameLengthLimit : Column<11, NScheme::NTypeIds::Uint64> {};
        struct TableKeyColumnsLimit : Column<12, NScheme::NTypeIds::Uint64> {};
        struct TableIndicesLimit : Column<13, NScheme::NTypeIds::Uint64> {};
        struct AclByteSizeLimit : Column<14, NScheme::NTypeIds::Uint64> {};
        struct ConsistentCopyingTargetsLimit : Column<15, NScheme::NTypeIds::Uint64> {};
        struct PathElementLength : Column<16, NScheme::NTypeIds::Uint64> {};
        struct ExtraPathSymbolsAllowed : Column<17, NScheme::NTypeIds::Utf8> {};
        struct ResourcesDomainOwnerPathId : Column<18, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; static constexpr Type Default = InvalidOwnerId; };
        struct ResourcesDomainLocalPathId : Column<19, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; static constexpr Type Default = InvalidLocalPathId; };
        struct SharedHiveId : Column<20, NScheme::NTypeIds::Uint64> { using Type = TTabletId; static constexpr Type Default = InvalidTabletId; };
        struct DeclaredSchemeQuotas : Column<21, NScheme::NTypeIds::String> {};
        struct PQPartitionsLimit : Column<22, NScheme::NTypeIds::Uint64> {};
        struct DatabaseQuotas : Column<23, NScheme::NTypeIds::String> {};
        struct StateVersion : Column<24, NScheme::NTypeIds::Uint64> {};
        struct DiskQuotaExceeded : Column<25, NScheme::NTypeIds::Bool> {};
        struct SecurityStateVersion : Column<26, NScheme::NTypeIds::Uint64> {};
        struct TableCdcStreamsLimit : Column<27, NScheme::NTypeIds::Uint64> {};
        struct ExportsLimit : Column<28, NScheme::NTypeIds::Uint64> {};
        struct ImportsLimit : Column<29, NScheme::NTypeIds::Uint64> {};
        struct AuditSettings : Column<30, NScheme::NTypeIds::String> {};
        struct ServerlessComputeResourcesMode : Column<31, NScheme::NTypeIds::Uint32> { using Type = EServerlessComputeResourcesMode; };
        struct ColumnTableColumnsLimit : Column<32, NScheme::NTypeIds::Uint64> {};
        struct SmallBlobsQuotaExceeded : Column<33, NScheme::NTypeIds::Bool> {};
        struct TablesMetricsLevel : Column<34, NScheme::NTypeIds::Uint32> { using Type = ETablesMetricsLevel; };
        struct StorageSpaceExhausted : Column<35, NScheme::NTypeIds::Bool> {};
        struct TiersLimit : Column<36, NScheme::NTypeIds::Uint64> {};
        struct SeparateStorageSpaceErrors : Column<37, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<
            PathId,
            AlterVersion,
            PlanResolution,
            TimeCastBuckets,
            DepthLimit,
            PathsLimit,
            ChildrenLimit,
            ShardsLimit,
            PathShardsLimit,
            TableColumnsLimit,
            TableColumnNameLengthLimit,
            TableKeyColumnsLimit,
            TableIndicesLimit,
            AclByteSizeLimit,
            ConsistentCopyingTargetsLimit,
            PathElementLength,
            ExtraPathSymbolsAllowed,
            ResourcesDomainOwnerPathId,
            ResourcesDomainLocalPathId,
            SharedHiveId,
            DeclaredSchemeQuotas,
            PQPartitionsLimit,
            DatabaseQuotas,
            StateVersion,
            DiskQuotaExceeded,
            SecurityStateVersion,
            TableCdcStreamsLimit,
            ExportsLimit,
            ImportsLimit,
            AuditSettings,
            ServerlessComputeResourcesMode,
            ColumnTableColumnsLimit,
            SmallBlobsQuotaExceeded,
            TablesMetricsLevel,
            StorageSpaceExhausted,
            TiersLimit,
            SeparateStorageSpaceErrors
        >;
    };

    struct SubDomainShards : Table<19> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct ShardIdx : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        using TKey = TableKey<PathId, ShardIdx>;
        using TColumns = TableColumns<PathId, ShardIdx>;
    };

    struct SubDomainsAlterData : Table<33> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct PlanResolution : Column<3, NScheme::NTypeIds::Uint64> {};
        struct TimeCastBuckets : Column<4, NScheme::NTypeIds::Uint32> {};
        struct ResourcesDomainOwnerPathId : Column<5, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; static constexpr Type Default = InvalidOwnerId; };
        struct ResourcesDomainLocalPathId : Column<6, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; static constexpr Type Default = InvalidLocalPathId; };
        struct SharedHiveId : Column<7, NScheme::NTypeIds::Uint64> { using Type = TTabletId; static constexpr Type Default = InvalidTabletId; };
        struct DeclaredSchemeQuotas : Column<8, NScheme::NTypeIds::String> {};
        struct DatabaseQuotas : Column<9, NScheme::NTypeIds::String> {};
        struct AuditSettings : Column<10, NScheme::NTypeIds::String> {};
        struct ServerlessComputeResourcesMode : Column<11, NScheme::NTypeIds::Uint32> { using Type = EServerlessComputeResourcesMode; };
        // Scheme limits. Must be kept in sync with the scheme limits from the SubDomains table.
        struct DepthLimit : Column<12, NScheme::NTypeIds::Uint64> {};
        struct PathsLimit : Column<13, NScheme::NTypeIds::Uint64> {};
        struct ChildrenLimit : Column<14, NScheme::NTypeIds::Uint64> {};
        struct ShardsLimit : Column<15, NScheme::NTypeIds::Uint64> {};
        struct PathShardsLimit : Column<16, NScheme::NTypeIds::Uint64> {};
        struct TableColumnsLimit : Column<17, NScheme::NTypeIds::Uint64> {};
        struct TableColumnNameLengthLimit : Column<18, NScheme::NTypeIds::Uint64> {};
        struct TableKeyColumnsLimit : Column<19, NScheme::NTypeIds::Uint64> {};
        struct TableIndicesLimit : Column<20, NScheme::NTypeIds::Uint64> {};
        struct AclByteSizeLimit : Column<21, NScheme::NTypeIds::Uint64> {};
        struct ConsistentCopyingTargetsLimit : Column<22, NScheme::NTypeIds::Uint64> {};
        struct PathElementLength : Column<23, NScheme::NTypeIds::Uint64> {};
        struct ExtraPathSymbolsAllowed : Column<24, NScheme::NTypeIds::Utf8> {};
        struct PQPartitionsLimit : Column<25, NScheme::NTypeIds::Uint64> {};
        struct TableCdcStreamsLimit : Column<26, NScheme::NTypeIds::Uint64> {};
        struct ExportsLimit : Column<27, NScheme::NTypeIds::Uint64> {};
        struct ImportsLimit : Column<28, NScheme::NTypeIds::Uint64> {};
        struct ColumnTableColumnsLimit : Column<29, NScheme::NTypeIds::Uint64> {};
        struct TablesMetricsLevel : Column<30, NScheme::NTypeIds::Uint32> { using Type = ETablesMetricsLevel; };
        struct TiersLimit : Column<31, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<
            PathId,
            AlterVersion,
            PlanResolution,
            TimeCastBuckets,
            ResourcesDomainOwnerPathId,
            ResourcesDomainLocalPathId,
            SharedHiveId,
            DeclaredSchemeQuotas,
            DatabaseQuotas,
            AuditSettings,
            ServerlessComputeResourcesMode,
            DepthLimit,
            PathsLimit,
            ChildrenLimit,
            ShardsLimit,
            PathShardsLimit,
            TableColumnsLimit,
            TableColumnNameLengthLimit,
            TableKeyColumnsLimit,
            TableIndicesLimit,
            AclByteSizeLimit,
            ConsistentCopyingTargetsLimit,
            PathElementLength,
            ExtraPathSymbolsAllowed,
            PQPartitionsLimit,
            TableCdcStreamsLimit,
            ExportsLimit,
            ImportsLimit,
            ColumnTableColumnsLimit,
            TablesMetricsLevel,
            TiersLimit
        >;
    };

    struct SubDomainShardsAlterData : Table<34> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct ShardIdx : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        using TKey = TableKey<PathId, ShardIdx>;
        using TColumns = TableColumns<PathId, ShardIdx>;
    };

    struct SubDomainSchemeQuotas : Table<77> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct QuotaIdx : Column<2, NScheme::NTypeIds::Uint64> {};
        struct BucketSize : Column<3, NScheme::NTypeIds::Double> {};
        struct BucketDurationUs : Column<4, NScheme::NTypeIds::Uint64> {};
        struct Available : Column<5, NScheme::NTypeIds::Double> {};
        struct LastUpdateUs : Column<6, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId, QuotaIdx>;
        using TColumns = TableColumns<PathId, QuotaIdx, BucketSize, BucketDurationUs, Available, LastUpdateUs>;
    };

    struct StoragePools : Table<27> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct PoolName : Column<4, NScheme::NTypeIds::Utf8> {};
        struct PoolKind : Column<5, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<PathId, PoolName, PoolKind>;
        using TColumns = TableColumns<PathId, PoolName, PoolKind>;
    };

    struct StoragePoolsAlterData : Table<35> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct PoolName : Column<4, NScheme::NTypeIds::Utf8> {};
        struct PoolKind : Column<5, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<PathId, PoolName, PoolKind>;
        using TColumns = TableColumns<PathId, PoolName, PoolKind>;
    };

    struct BlockStorePartitions : Table<22> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct PartitionId : Column<2, NScheme::NTypeIds::Uint32> {};
        struct ShardIdx : Column<3, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct AlterVersion : Column<4, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId, PartitionId>;
        using TColumns = TableColumns<PathId, PartitionId, ShardIdx, AlterVersion>;
    };

    struct BlockStoreVolumes : Table<23> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct VolumeConfig : Column<2, NScheme::NTypeIds::String> {};
        struct AlterVersion : Column<3, NScheme::NTypeIds::Uint64> {};
        struct MountToken : Column<4, NScheme::NTypeIds::Utf8> {};
        struct TokenVersion : Column<5, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, VolumeConfig, AlterVersion, MountToken, TokenVersion>;
    };

    struct BlockStoreVolumeAlters : Table<24> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct VolumeConfig : Column<2, NScheme::NTypeIds::String> {};
        struct AlterVersion : Column<3, NScheme::NTypeIds::Uint64> {};
        struct PartitionCount : Column<4, NScheme::NTypeIds::Uint32> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, VolumeConfig, AlterVersion, PartitionCount>;
    };

    struct FileStoreInfos : Table<78> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Config : Column<2, NScheme::NTypeIds::String> {};
        struct Version : Column<3, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, Config, Version>;
    };

    struct FileStoreAlters : Table<79> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Config : Column<2, NScheme::NTypeIds::String> {};
        struct Version : Column<3, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, Config, Version>;
    };

    struct KesusInfos : Table<26> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Config : Column<2, NScheme::NTypeIds::String> {};
        struct Version : Column<3, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 1; };

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, Config, Version>;
    };

    struct MigratedKesusInfos : Table<83> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct Config : Column<3, NScheme::NTypeIds::String> {};
        struct Version : Column<4, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 1; };

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, Config, Version>;
    };

    struct KesusAlters : Table<32> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Config : Column<2, NScheme::NTypeIds::String> {};
        struct Version : Column<3, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, Config, Version>;
    };

    struct MigratedKesusAlters : Table<84> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct Config : Column<3, NScheme::NTypeIds::String> {};
        struct Version : Column<4, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, Config, Version>;
    };

    struct AdoptedShards : Table<31> {
        struct ShardIdx : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct PrevOwner : Column<2, NScheme::NTypeIds::Uint64> {};
        struct PrevShardIdx : Column<3, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct TabletId : Column<4, NScheme::NTypeIds::Uint64> { using Type = TTabletId; };

        using TKey = TableKey<ShardIdx>;
        using TColumns = TableColumns<ShardIdx, PrevOwner, PrevShardIdx, TabletId>;
    };

    struct UserAttributes : Table<36> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct AttrName : Column<2, NScheme::NTypeIds::Utf8> {};
        struct AttrValue : Column<3, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<PathId, AttrName>;
        using TColumns = TableColumns<PathId, AttrName, AttrValue>;
    };

    struct MigratedUserAttributes : Table<51> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AttrName : Column<3, NScheme::NTypeIds::Utf8> {};
        struct AttrValue : Column<4, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<OwnerPathId, LocalPathId, AttrName>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, AttrName, AttrValue>;
    };

    struct UserAttributesAlterData : Table<37> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct AttrName : Column<2, NScheme::NTypeIds::Utf8> {};
        struct AttrValue : Column<3, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<PathId, AttrName>;
        using TColumns = TableColumns<PathId, AttrName, AttrValue>;
    };

    struct MigratedUserAttributesAlterData : Table<62> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AttrName : Column<3, NScheme::NTypeIds::Utf8> {};
        struct AttrValue : Column<4, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<OwnerPathId, LocalPathId, AttrName>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, AttrName, AttrValue>;
    };

    struct TableIndex : Table<38> {
        struct PathId :         Column<1, NScheme::NTypeIds::Uint64> {};
        struct AlterVersion :   Column<3, NScheme::NTypeIds::Uint64> {};
        struct IndexType :      Column<4, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::EIndexType; static constexpr Type Default = NKikimrSchemeOp::EIndexTypeInvalid; };
        struct State :          Column<5, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::EIndexState; static constexpr Type Default = NKikimrSchemeOp::EIndexStateInvalid; };
        // One of the SpecializedIndexDescription protobufs serialized as a string.
        struct Description :    Column<6, NScheme::NTypeIds::String> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, IndexType, State, Description>;
    };

    struct MigratedTableIndex : Table<67> {
        struct OwnerPathId :    Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :    Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion :   Column<3, NScheme::NTypeIds::Uint64> {};
        struct IndexType :      Column<4, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::EIndexType; static constexpr Type Default = NKikimrSchemeOp::EIndexTypeInvalid; };
        struct State :          Column<5, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::EIndexState; static constexpr Type Default = NKikimrSchemeOp::EIndexStateInvalid; };

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, AlterVersion, IndexType, State>;
    };

    struct TableIndexAlterData : Table<39> {
        struct PathId :         Column<1, NScheme::NTypeIds::Uint64> {};
        struct AlterVersion :   Column<3, NScheme::NTypeIds::Uint64> {};
        struct IndexType :      Column<4, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::EIndexType; static constexpr Type Default = NKikimrSchemeOp::EIndexTypeInvalid; };
        struct State :          Column<5, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::EIndexState; static constexpr Type Default = NKikimrSchemeOp::EIndexStateInvalid; };
        // One of the SpecializedIndexDescription protobufs serialized as a string.
        struct Description :    Column<6, NScheme::NTypeIds::String> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, IndexType, State, Description>;
    };

    struct TableIndexKeys : Table<40> {
        struct PathId :         Column<1, NScheme::NTypeIds::Uint64> {};
        struct KeyId :          Column<2, NScheme::NTypeIds::Uint32> {};
        struct KeyName :        Column<3, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<PathId, KeyId>;
        using TColumns = TableColumns<PathId, KeyId, KeyName>;
    };

    struct MigratedTableIndexKeys : Table<68> {
        struct OwnerPathId :  Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :  Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct KeyId :        Column<3, NScheme::NTypeIds::Uint32> {};
        struct KeyName :      Column<4, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<OwnerPathId, LocalPathId, KeyId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, KeyId, KeyName>;
    };

    struct TableIndexKeysAlterData : Table<41> {
        struct PathId :         Column<1, NScheme::NTypeIds::Uint64> {};
        struct KeyId :          Column<2, NScheme::NTypeIds::Uint32> {};
        struct KeyName :        Column<3, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<PathId, KeyId>;
        using TColumns = TableColumns<PathId, KeyId, KeyName>;
    };

    struct TxInFlightV2 : Table<42> {
        struct TxId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct TxPartId : Column<2, NScheme::NTypeIds::Uint32> { using Type = TSubTxId; };

        struct TxType : Column<3, NScheme::NTypeIds::Byte>   {};
        struct TargetPathId : Column<4, NScheme::NTypeIds::Uint64> {};
        struct State : Column<5, NScheme::NTypeIds::Byte>   {};
        struct MinStep : Column<6, NScheme::NTypeIds::Uint64> { using Type = TStepId; };
        struct ExtraBytes : Column<7, NScheme::NTypeIds::String> {};
        struct StartTime : Column<8, NScheme::NTypeIds::Uint64> {};
        struct DataTotalSize : Column<9, NScheme::NTypeIds::Uint64> {};
        struct CancelBackup : Column<10, NScheme::NTypeIds::Bool>  {};
        struct TargetOwnerPathId : Column<11, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; static constexpr Type Default = InvalidOwnerId; };
        struct BuildIndexId : Column<12, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct SourceOwnerId : Column<13, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; static constexpr Type Default = InvalidOwnerId; };
        struct SourceLocalPathId : Column<14, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; static constexpr Type Default = InvalidLocalPathId; };
        struct PlanStep : Column<15, NScheme::NTypeIds::Uint64> { using Type = TStepId; };
        struct NeedUpdateObject : Column<16, NScheme::NTypeIds::Bool> {};
        struct NeedSyncHive : Column<17, NScheme::NTypeIds::Bool> {};
        // Split/merge ops only: whether this op deepens the by-load split lineage
        // (propagates LoadSplitLineageDepth at op completion). Absent (pre-upgrade
        // rows) = false = does not deepen.
        struct LoadSplitLineage : Column<18, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<TxId, TxPartId>;
        using TColumns = TableColumns<
            TxId,
            TxPartId,
            TxType,
            TargetPathId,
            State,
            MinStep,
            ExtraBytes,
            StartTime,
            DataTotalSize,
            CancelBackup,
            TargetOwnerPathId,
            BuildIndexId,
            SourceOwnerId,
            SourceLocalPathId,
            PlanStep,
            NeedUpdateObject,
            NeedSyncHive,
            LoadSplitLineage
        >;
    };

    struct TxDependenciesV2 : Table<43> { // has died before release
        struct TxId :               Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct TxPartId :           Column<2, NScheme::NTypeIds::Uint32> { using Type = TSubTxId; };
        struct DependentTxId :      Column<3, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct DependentTxPartId :  Column<4, NScheme::NTypeIds::Uint32> { using Type = TSubTxId; };

        using TKey = TableKey<TxId, TxPartId, DependentTxId, DependentTxPartId>;
        using TColumns = TableColumns<TxId, DependentTxId, TxPartId, DependentTxPartId>;
    };

    struct TxShardsV2 : Table<44> {
        struct TxId :           Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct TxPartId :       Column<2, NScheme::NTypeIds::Uint32> { using Type = TSubTxId; };
        struct ShardIdx :       Column<3, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        struct Operation :      Column<4, NScheme::NTypeIds::Uint32> {};

        using TKey = TableKey<TxId, TxPartId, ShardIdx>;
        using TColumns = TableColumns<TxId, ShardIdx, Operation, TxPartId>;
    };

    struct MigratedTxShards : Table<61> {
        struct TxId :           Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct TxPartId :       Column<2, NScheme::NTypeIds::Uint32> { using Type = TSubTxId; };
        struct ShardOwnerId :   Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct ShardLocalIdx :  Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        struct Operation :      Column<5, NScheme::NTypeIds::Uint32> {};

        using TKey = TableKey<TxId, TxPartId, ShardOwnerId, ShardLocalIdx>;
        using TColumns = TableColumns<TxId, ShardOwnerId, ShardLocalIdx, Operation, TxPartId>;
    };

    struct Exports : Table<45> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Uid : Column<2, NScheme::NTypeIds::Utf8> {};
        struct Kind : Column<12, NScheme::NTypeIds::Byte> {};
        struct Settings : Column<3, NScheme::NTypeIds::String> {};
        struct DomainPathId : Column<4, NScheme::NTypeIds::Uint64> {};
        struct UserSID : Column<13, NScheme::NTypeIds::Utf8> {};
        struct Items : Column<5, NScheme::NTypeIds::Uint32> {};

        struct ExportPathId : Column<6, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct State : Column<7, NScheme::NTypeIds::Byte> {};
        struct WaitTxId : Column<8, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct Issue : Column<9, NScheme::NTypeIds::Utf8> {};
        struct ExportOwnerPathId : Column<10, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct DomainPathOwnerId : Column<11, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };

        struct StartTime : Column<14, NScheme::NTypeIds::Uint64> {};
        struct EndTime : Column<15, NScheme::NTypeIds::Uint64> {};
        struct PeerName : Column<16, NScheme::NTypeIds::Utf8> {};
        struct SanitizedToken : Column<20, NScheme::NTypeIds::Utf8> {};

        struct EnableChecksums : Column<17, NScheme::NTypeIds::Bool> {};
        struct EnablePermissions : Column<18, NScheme::NTypeIds::Bool> {};
        struct IncludeIndexData : Column<21, NScheme::NTypeIds::Bool> {};
        struct CancelRequestedBy : Column<22, NScheme::NTypeIds::Utf8> {};
        struct EnableTableChecksum : Column<23, NScheme::NTypeIds::Bool> {};
        struct CopyTxId : Column<24, NScheme::NTypeIds::Uint64> { using Type = TTxId; };

        struct ExportMetadata : Column<19, NScheme::NTypeIds::String> { using Type = NKikimrSchemeOp::TExportMetadata; };

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<
            Id,
            Uid,
            Settings,
            DomainPathId,
            Items,
            ExportPathId,
            State,
            WaitTxId,
            Issue,
            ExportOwnerPathId,
            DomainPathOwnerId,
            Kind,
            UserSID,
            StartTime,
            EndTime,
            PeerName,
            EnableChecksums,
            EnablePermissions,
            ExportMetadata,
            SanitizedToken,
            IncludeIndexData,
            CancelRequestedBy,
            EnableTableChecksum,
            CopyTxId
        >;
    };

    struct ExportItems : Table<46> {
        struct ExportId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Index : Column<2, NScheme::NTypeIds::Uint32> {};
        struct SourcePathName : Column<3, NScheme::NTypeIds::Utf8> {};
        struct SourcePathId : Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };

        struct State : Column<5, NScheme::NTypeIds::Byte> {};
        struct BackupTxId : Column<6, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct Issue : Column<7, NScheme::NTypeIds::Utf8> {};
        struct SourceOwnerPathId : Column<8, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct SourcePathType : Column<9, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::EPathType; static constexpr Type Default = NKikimrSchemeOp::EPathTypeTable; };
        struct ParentIndex : Column<10, NScheme::NTypeIds::Uint32> {};
        struct BackupRetryOwnerPathId : Column<11, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct BackupRetryPathId : Column<12, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };

        using TKey = TableKey<ExportId, Index>;
        using TColumns = TableColumns<
            ExportId,
            Index,
            SourcePathName,
            SourcePathId,
            State,
            BackupTxId,
            Issue,
            SourceOwnerPathId,
            SourcePathType,
            ParentIndex,
            BackupRetryOwnerPathId,
            BackupRetryPathId
        >;
    };

    struct TableShardPartitionConfigs : Table<47> {
        struct ShardIdx : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct PartitionConfig : Column<2, NScheme::NTypeIds::String> {};

        using TKey = TableKey<ShardIdx>;
        using TColumns = TableColumns<
            ShardIdx,
            PartitionConfig
        >;
    };

    struct MigratedTableShardPartitionConfigs : Table<57> {
        struct OwnerShardIdx : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardIdx : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct PartitionConfig : Column<3, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OwnerShardIdx, LocalShardIdx>;
        using TColumns = TableColumns<
            OwnerShardIdx,
            LocalShardIdx,
            PartitionConfig
        >;
    };

    struct PublishingPaths : Table<48> {
        struct TxId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct PathId : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Version : Column<3, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<TxId, PathId, Version>;
        using TColumns = TableColumns<TxId, PathId, Version>;
    };

    struct MigratedPublishingPaths : Table<59> {
        struct TxId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct PathOwnerId : Column<2, NScheme::NTypeIds::Uint64> {};
        struct LocalPathId : Column<3, NScheme::NTypeIds::Uint64> {};
        struct Version : Column<4, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<TxId, PathOwnerId, LocalPathId, Version>;
        using TColumns = TableColumns<TxId, PathOwnerId, LocalPathId, Version>;
    };

    struct FillIndexDesc : Table<49> { // DEPRECATED, left only for forbidding reuse table Id 49
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Body : Column<2,  NScheme::NTypeIds::String> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, Body>;
    };

    // TODO: Snapshot {PlanStep, PathId, AlterVersion}

    struct RevertedMigrations : Table<58> {
        // it is only because we need to manage undo of upgrade subdomain, finally remove it
        struct LocalPathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct SchemeShardId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TTabletId; };

        using TKey = TableKey<LocalPathId, SchemeShardId>;
        using TColumns = TableColumns<LocalPathId, SchemeShardId>;
    };

    struct IndexBuild : Table<69> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        struct Uid : Column<2, NScheme::NTypeIds::Utf8> {};

        struct DomainOwnerId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct DomainLocalId : Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct TableOwnerId : Column<5, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct TableLocalId : Column<6, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct IndexName : Column<7, NScheme::NTypeIds::Utf8> {};
        struct IndexType : Column<8, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::EIndexType; };

        struct State : Column<9, NScheme::NTypeIds::Uint32> {};
        struct SubState : Column<49, NScheme::NTypeIds::Uint32> {};
        struct Issue : Column<10, NScheme::NTypeIds::Utf8> {};

        struct InitiateTxId : Column<11, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct InitiateTxStatus : Column<12, NScheme::NTypeIds::Uint32> { using Type = NKikimrScheme::EStatus; };
        struct InitiateTxDone : Column<13, NScheme::NTypeIds::Bool> {};

        struct LockTxId : Column<14, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct LockTxStatus : Column<15, NScheme::NTypeIds::Uint32> { using Type = NKikimrScheme::EStatus; };
        struct LockTxDone : Column<16, NScheme::NTypeIds::Bool> {};

        struct MaxBatchRows : Column<17, NScheme::NTypeIds::Uint32> {};
        struct MaxBatchBytes : Column<18, NScheme::NTypeIds::Uint64> {};
        struct MaxShards : Column<19, NScheme::NTypeIds::Uint32> {};

        struct ApplyTxId : Column<20, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct ApplyTxStatus : Column<21, NScheme::NTypeIds::Uint32> { using Type = NKikimrScheme::EStatus; };
        struct ApplyTxDone : Column<22, NScheme::NTypeIds::Bool> {};

        struct UnlockTxId : Column<23, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct UnlockTxStatus : Column<24, NScheme::NTypeIds::Uint32> { using Type = NKikimrScheme::EStatus; };
        struct UnlockTxDone : Column<25, NScheme::NTypeIds::Bool> {};

        struct CancelRequest : Column<26, NScheme::NTypeIds::Bool> {};

        struct MaxRetries : Column<27, NScheme::NTypeIds::Uint32> {};

        struct /*Upload*/ RowsBilled : Column<28, NScheme::NTypeIds::Uint64> {};
        struct /*Upload*/ BytesBilled : Column<29, NScheme::NTypeIds::Uint64> {};
        using UploadRowsBilled = RowsBilled;
        using UploadBytesBilled = BytesBilled;

        struct BuildKind : Column<30, NScheme::NTypeIds::Uint32> {};

        struct AlterMainTableTxId : Column<31, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct AlterMainTableTxStatus : Column<32, NScheme::NTypeIds::Uint32> { using Type = NKikimrScheme::EStatus; };
        struct AlterMainTableTxDone : Column<33, NScheme::NTypeIds::Bool> {};

        // Serialized as string NKikimrSchemeOp::TIndexCreationConfig protobuf.
        struct CreationConfig : Column<34, NScheme::NTypeIds::String> {};

        struct ReadRowsBilled : Column<35, NScheme::NTypeIds::Uint64> {};
        struct ReadBytesBilled : Column<36, NScheme::NTypeIds::Uint64> {};

        struct UploadRowsProcessed : Column<37, NScheme::NTypeIds::Uint64> {};
        struct UploadBytesProcessed : Column<38, NScheme::NTypeIds::Uint64> {};

        struct ReadRowsProcessed : Column<39, NScheme::NTypeIds::Uint64> {};
        struct ReadBytesProcessed : Column<40, NScheme::NTypeIds::Uint64> {};

        struct StartTime : Column<41, NScheme::NTypeIds::Uint64> {};
        struct EndTime : Column<42, NScheme::NTypeIds::Uint64> {};
        struct UserSID : Column<43, NScheme::NTypeIds::Utf8> {};

        struct CpuTimeUsBilled : Column<44, NScheme::NTypeIds::Uint64> {};
        struct CpuTimeUsProcessed : Column<45, NScheme::NTypeIds::Uint64> {};

        struct DropColumnsTxId : Column<46, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct DropColumnsTxStatus : Column<47, NScheme::NTypeIds::Uint32> { using Type = NKikimrScheme::EStatus; };
        struct DropColumnsTxDone : Column<48, NScheme::NTypeIds::Bool> {};

        struct CreateBuildSequenceTxId : Column<50, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct CreateBuildSequenceTxStatus : Column<51, NScheme::NTypeIds::Uint32> { using Type = NKikimrScheme::EStatus; };
        struct CreateBuildSequenceTxDone : Column<52, NScheme::NTypeIds::Bool> {};

        // Fulltext rowid auto-provisioning. Parent fulltext build: intent flags, the auto unique-index
        // name, and the ids of the spawned child builds. Child build: link to the parent and the
        // shared-lock marker.
        struct FulltextNeedsRowIdColumn : Column<53, NScheme::NTypeIds::Bool> {};
        struct FulltextNeedsUniqueIndex : Column<54, NScheme::NTypeIds::Bool> {};
        struct AutoUniqueIndexName : Column<55, NScheme::NTypeIds::Utf8> {};
        struct RowIdColumnBuildId : Column<56, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        struct RowIdUniqueBuildId : Column<57, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        struct ParentBuildId : Column<58, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        struct IsRebuild : Column<59, NScheme::NTypeIds::Bool> {};
        struct RebuildIndexName : Column<60, NScheme::NTypeIds::Utf8> {};
        struct HnswWaitStartedAt : Column<61, NScheme::NTypeIds::Uint64> {};
        struct HnswPhase : Column<62, NScheme::NTypeIds::Uint32> {};
        struct HnswProbeRound : Column<63, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<
            Id,
            Uid,
            DomainOwnerId,
            DomainLocalId,
            TableOwnerId,
            TableLocalId,
            IndexName,
            IndexType,
            State,
            Issue,
            InitiateTxId,
            InitiateTxStatus,
            InitiateTxDone,
            LockTxId,
            LockTxStatus,
            LockTxDone,
            MaxBatchRows,
            MaxBatchBytes,
            MaxShards,
            ApplyTxId,
            ApplyTxStatus,
            ApplyTxDone,
            UnlockTxId,
            UnlockTxStatus,
            UnlockTxDone,
            CancelRequest,
            MaxRetries,
            RowsBilled,
            BytesBilled,
            BuildKind,
            AlterMainTableTxId,
            AlterMainTableTxStatus,
            AlterMainTableTxDone,
            CreationConfig,
            ReadRowsBilled,
            ReadBytesBilled,
            UploadRowsProcessed,
            UploadBytesProcessed,
            ReadRowsProcessed,
            ReadBytesProcessed,
            StartTime,
            EndTime,
            UserSID,
            CpuTimeUsBilled,
            CpuTimeUsProcessed,
            DropColumnsTxId,
            DropColumnsTxStatus,
            DropColumnsTxDone,
            SubState,
            CreateBuildSequenceTxId,
            CreateBuildSequenceTxStatus,
            CreateBuildSequenceTxDone,
            FulltextNeedsRowIdColumn,
            FulltextNeedsUniqueIndex,
            AutoUniqueIndexName,
            RowIdColumnBuildId,
            RowIdUniqueBuildId,
            ParentBuildId,
            IsRebuild,
            RebuildIndexName,
            HnswWaitStartedAt,
            HnswPhase,
            HnswProbeRound
        >;
    };

    struct IndexBuildColumns : Table<70> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        struct ColumnNo : Column<2, NScheme::NTypeIds::Uint32> {};
        struct ColumnName : Column<3, NScheme::NTypeIds::Utf8> {};
        struct ColumnKind : Column<4, NScheme::NTypeIds::Uint8> { using Type = EIndexColumnKind; };

        using TKey = TableKey<Id, ColumnNo>;
        using TColumns = TableColumns<
            Id,
            ColumnNo,
            ColumnName,
            ColumnKind
        >;
    };

    struct SnapshotTables : Table<71> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct TableOwnerId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct TableLocalId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };

        using TKey = TableKey<Id, TableOwnerId, TableLocalId>;
        using TColumns = TableColumns<
            Id,
            TableOwnerId,
            TableLocalId
        >;
    };

    struct SnapshotSteps : Table<72> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct StepId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TStepId; };

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<
            Id,
            StepId
        >;
    };

    struct LongLocks : Table<73> {
        struct PathOwnerId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct PathLocalId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct LockId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TTxId; };

        using TKey = TableKey<PathOwnerId, PathLocalId>;
        using TColumns = TableColumns<
            PathOwnerId,
            PathLocalId,
            LockId
        >;
    };

    struct IndexBuildShardStatus : Table<74> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        struct OwnerShardIdx : Column<2, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardIdx : Column<3, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        struct Range : Column<4, NScheme::NTypeIds::String> { using Type = NKikimrTx::TKeyRange; };
        struct LastKeyAck : Column<5, NScheme::NTypeIds::String> {};

        struct Status : Column<6, NScheme::NTypeIds::Uint32> { using Type = NKikimrIndexBuilder::EBuildStatus; };
        struct Message : Column<7, NScheme::NTypeIds::Utf8> {};
        struct UploadStatus : Column<8, NScheme::NTypeIds::Uint32> { using Type = Ydb::StatusIds::StatusCode; };

        struct /*Upload*/ RowsProcessed : Column<9, NScheme::NTypeIds::Uint64> {};
        struct /*Upload*/ BytesProcessed : Column<10, NScheme::NTypeIds::Uint64> {};
        using UploadRowsProcessed = RowsProcessed;
        using UploadBytesProcessed = BytesProcessed;

        struct ReadRowsProcessed : Column<11, NScheme::NTypeIds::Uint64> {};
        struct ReadBytesProcessed : Column<12, NScheme::NTypeIds::Uint64> {};

        struct CpuTimeUsProcessed : Column<13, NScheme::NTypeIds::Uint64> {};

        // For fulltext indexes
        struct DocCount : Column<14, NScheme::NTypeIds::Uint64> {};
        struct TotalDocLength : Column<15, NScheme::NTypeIds::Uint64> {};
        struct FirstToken : Column<16, NScheme::NTypeIds::String> {};
        struct LastToken : Column<17, NScheme::NTypeIds::String> {};
        struct FirstTokenRows : Column<18, NScheme::NTypeIds::Uint64> {};
        struct LastTokenRows : Column<19, NScheme::NTypeIds::Uint64> {};

        // For prefixed fulltext_relevance indexes
        struct FirstPrefix : Column<20, NScheme::NTypeIds::String> {};
        struct FirstPrefixDocCount : Column<21, NScheme::NTypeIds::Uint64> {};
        struct FirstPrefixSumDocLength : Column<22, NScheme::NTypeIds::Uint64> {};
        struct LastPrefix : Column<23, NScheme::NTypeIds::String> {};
        struct LastPrefixDocCount : Column<24, NScheme::NTypeIds::Uint64> {};
        struct LastPrefixSumDocLength : Column<25, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<Id, OwnerShardIdx, LocalShardIdx>;
        using TColumns = TableColumns<
            Id,
            OwnerShardIdx,
            LocalShardIdx,
            Range,
            LastKeyAck,
            Status,
            Message,
            UploadStatus,
            RowsProcessed,
            BytesProcessed,
            ReadRowsProcessed,
            ReadBytesProcessed,
            CpuTimeUsProcessed,
            DocCount,
            TotalDocLength,
            FirstToken,
            LastToken,
            FirstTokenRows,
            LastTokenRows,
            FirstPrefix,
            FirstPrefixDocCount,
            FirstPrefixSumDocLength,
            LastPrefix,
            LastPrefixDocCount,
            LastPrefixSumDocLength
        >;
    };

    struct TableIndexDataColumns : Table<80> {
        struct PathOwnerId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct PathLocalId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct DataColumnId : Column<3, NScheme::NTypeIds::Uint32> {};
        struct DataColumnName : Column<4, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<PathOwnerId, PathLocalId, DataColumnId>;
        using TColumns = TableColumns<PathOwnerId, PathLocalId, DataColumnId, DataColumnName>;
    };

    struct TableIndexDataColumnsAlterData : Table<81> {
        struct PathOwnerId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct PathLocalId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct DataColumnId : Column<3, NScheme::NTypeIds::Uint32> {};
        struct DataColumnName : Column<4, NScheme::NTypeIds::Utf8> {};

        using TKey = TableKey<PathOwnerId, PathLocalId, DataColumnId>;
        using TColumns = TableColumns<PathOwnerId, PathLocalId, DataColumnId, DataColumnName>;
    };

    struct RestoreTasks : Table<82> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct Task : Column<3, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            Task
        >;
    };

    struct Imports : Table<85> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Uid : Column<2, NScheme::NTypeIds::Utf8> {};
        struct Kind : Column<3, NScheme::NTypeIds::Byte> {};
        struct Settings : Column<4, NScheme::NTypeIds::String> {};
        struct DomainPathOwnerId : Column<5, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct DomainPathLocalId : Column<6, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct UserSID : Column<10, NScheme::NTypeIds::Utf8> {};
        struct Items : Column<7, NScheme::NTypeIds::Uint32> {};

        struct State : Column<8, NScheme::NTypeIds::Byte> {};
        struct Issue : Column<9, NScheme::NTypeIds::Utf8> {};

        struct StartTime : Column<11, NScheme::NTypeIds::Uint64> {};
        struct EndTime : Column<12, NScheme::NTypeIds::Uint64> {};
        struct PeerName : Column<13, NScheme::NTypeIds::Utf8> {};
        struct SanitizedToken : Column<14, NScheme::NTypeIds::Utf8> {};
        struct CanRestoreRateLimiterMetering : Column<15, NScheme::NTypeIds::Bool> {};
        struct EnableTableChecksum : Column<16, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<
            Id,
            Uid,
            Kind,
            Settings,
            DomainPathOwnerId,
            DomainPathLocalId,
            Items,
            State,
            Issue,
            UserSID,
            StartTime,
            EndTime,
            PeerName,
            SanitizedToken,
            CanRestoreRateLimiterMetering,
            EnableTableChecksum
        >;
    };

    struct ImportItems : Table<86> {
        struct ImportId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Index : Column<2, NScheme::NTypeIds::Uint32> {};
        struct DstPathName : Column<3, NScheme::NTypeIds::Utf8> {};
        struct DstPathOwnerId : Column<4, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct DstPathLocalId : Column<5, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        // Table scheme
        struct Scheme : Column<6, NScheme::NTypeIds::String> {};
        struct CreationQuery : Column<13, NScheme::NTypeIds::Utf8> {};
        // NKikimrSchemeOp::TModifyScheme serialized as string
        struct PreparedCreationQuery : Column<14, NScheme::NTypeIds::String> {};
        struct Permissions : Column<11, NScheme::NTypeIds::String> {};
        struct Metadata : Column<12, NScheme::NTypeIds::String> {};
        struct Changefeeds : Column<15, NScheme::NTypeIds::String> { using Type = NKikimrSchemeOp::TImportTableChangefeeds; };
        struct Topic : Column<20, NScheme::NTypeIds::String> {};
        struct SysView : Column<22, NScheme::NTypeIds::String> {};
        struct ReplicationConfig : Column<23, NScheme::NTypeIds::String> {};
        struct Kesus : Column<24, NScheme::NTypeIds::String> {};

        struct State : Column<7, NScheme::NTypeIds::Byte> {};
        struct WaitTxId : Column<8, NScheme::NTypeIds::Uint64> { using Type = TTxId; };
        struct NextIndexIdx : Column<9, NScheme::NTypeIds::Uint32> {};
        struct NextChangefeedIdx : Column<16, NScheme::NTypeIds::Uint32> {};
        struct Issue : Column<10, NScheme::NTypeIds::Utf8> {};
        struct SrcPrefix : Column<17, NScheme::NTypeIds::Utf8> {};
        struct EncryptionIV : Column<18, NScheme::NTypeIds::String> {};
        struct SrcPath : Column<19, NScheme::NTypeIds::Utf8> {};
        struct ParentIndex : Column<21, NScheme::NTypeIds::Uint32> {};
        struct IndexIVs : Column<25, NScheme::NTypeIds::String> { using Type = NKikimrSchemeOp::TExportIndexIVs; };

        using TKey = TableKey<ImportId, Index>;
        using TColumns = TableColumns<
            ImportId,
            Index,
            DstPathName,
            DstPathOwnerId,
            DstPathLocalId,
            Scheme,
            CreationQuery,
            PreparedCreationQuery,
            Permissions,
            Metadata,
            Changefeeds,
            State,
            WaitTxId,
            NextIndexIdx,
            NextChangefeedIdx,
            Issue,
            SrcPrefix,
            EncryptionIV,
            SrcPath,
            Topic,
            ParentIndex,
            SysView,
            ReplicationConfig,
            Kesus,
            IndexIVs
        >;
    };

    struct OlapStores : Table<88> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String> {}; // TColumnStoreDescription
        struct Sharding : Column<4, NScheme::NTypeIds::String> {}; // TColumnStoreSharding

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description, Sharding>;
    };

    struct OlapStoresAlters : Table<89> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String> {}; // TOlapStoreDescription
        struct Sharding : Column<4, NScheme::NTypeIds::String> {}; // TColumnStoreSharding
        struct AlterBody : Column<5, NScheme::NTypeIds::String> {}; // TAlterOlapStore

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description, Sharding, AlterBody>;
    };

    struct ColumnTables : Table<90> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String> {}; // TColumnTableDescription
        struct Sharding : Column<4, NScheme::NTypeIds::String> {}; // TColumnTableSharding
        struct StandaloneSharding : Column<5, NScheme::NTypeIds::String> {}; // TColumnStoreSharding
        struct IsRestore : Column<6, NScheme::NTypeIds::Bool> {};
        struct IsReadOnly : Column<7, NScheme::NTypeIds::Bool> {};
        struct MultiColumnStatistics : Column<8, NScheme::NTypeIds::String> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description, Sharding, StandaloneSharding, IsRestore, IsReadOnly, MultiColumnStatistics>;
    };

    struct ColumnTablesAlters : Table<91> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String> {}; // TColumnTableDescription
        struct Sharding : Column<4, NScheme::NTypeIds::String> {}; // TColumnTableSharding
        struct AlterBody : Column<5, NScheme::NTypeIds::String> {}; // TAlterColumnTable
        struct StandaloneSharding : Column<6, NScheme::NTypeIds::String> {}; // TColumnStoreSharding
        struct MultiColumnStatistics : Column<7, NScheme::NTypeIds::String> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description, Sharding, AlterBody, StandaloneSharding, MultiColumnStatistics>;
    };

    struct LoginKeys : Table<92> {
        struct KeyId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct KeyDataPEM : Column<2, NScheme::NTypeIds::String> {};
        struct ExpiresAt : Column<3, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<KeyId>;
        using TColumns = TableColumns<KeyId, KeyDataPEM, ExpiresAt>;
    };

    struct LoginSids : Table<93> {
        struct SidName : Column<1, NScheme::NTypeIds::String> {};
        struct SidType : Column<2, NScheme::NTypeIds::Uint64> { using Type = NLoginProto::ESidType::SidType; };
        struct SidHash : Column<3, NScheme::NTypeIds::String> {}; // deprecated
        struct LastSuccessfulAttempt : Column<4, NScheme::NTypeIds::Timestamp> {};
        struct LastFailedAttempt : Column<5, NScheme::NTypeIds::Timestamp> {};
        struct FailedAttemptCount : Column<6, NScheme::NTypeIds::Uint32> {using Type = ui32; static constexpr Type Default = 0;};
        struct CreatedAt : Column<7, NScheme::NTypeIds::Timestamp> {};
        struct IsEnabled : Column<8, NScheme::NTypeIds::Bool> { using Type = bool; static constexpr Type Default = true; };
        struct PasswordHashes : Column<9, NScheme::NTypeIds::Utf8> {}; // Base64 encoded JSON map with hash type and hash secrets

        using TKey = TableKey<SidName>;
        using TColumns = TableColumns<
            SidName,
            SidType,
            SidHash,
            LastSuccessfulAttempt,
            LastFailedAttempt,
            FailedAttemptCount,
            CreatedAt,
            IsEnabled,
            PasswordHashes
        >;
    };

    struct LoginSidMembers : Table<94> {
        struct SidName : Column<1, NScheme::NTypeIds::String> {};
        struct SidMember : Column<2, NScheme::NTypeIds::String> {};

        using TKey = TableKey<SidName, SidMember>;
        using TColumns = TableColumns<SidName, SidMember>;
    };

    struct CdcStream : Table<95> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<3, NScheme::NTypeIds::Uint64> {};
        struct State : Column<4, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::ECdcStreamState; static constexpr Type Default = NKikimrSchemeOp::ECdcStreamStateInvalid; };
        struct Mode : Column<5, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::ECdcStreamMode; static constexpr Type Default = NKikimrSchemeOp::ECdcStreamModeInvalid; };
        struct Format : Column<6, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::ECdcStreamFormat; static constexpr Type Default = NKikimrSchemeOp::ECdcStreamFormatInvalid; };
        struct VirtualTimestamps : Column<7, NScheme::NTypeIds::Bool> {};
        struct AwsRegion : Column<8, NScheme::NTypeIds::Utf8> {};
        struct ResolvedTimestampsIntervalMs : Column<9, NScheme::NTypeIds::Uint64> {};
        struct SchemaChanges: Column<10, NScheme::NTypeIds::Bool> {};
        struct UserSIDs: Column<11, NScheme::NTypeIds::Bool> {};
        struct TraceIds: Column<12, NScheme::NTypeIds::Bool> {};
        struct Compression: Column<13, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::ECdcStreamCompression; static constexpr Type Default = NKikimrSchemeOp::ECdcStreamCompressionNone; };
        struct CompressionLevel: Column<14, NScheme::NTypeIds::Int32> {};
        struct PartitioningMode: Column<15, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::ECdcStreamPartitioningMode; static constexpr Type Default = NKikimrSchemeOp::ECdcStreamPartitioningModeDirect; };

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            AlterVersion,
            State,
            Mode,
            Format,
            VirtualTimestamps,
            AwsRegion,
            ResolvedTimestampsIntervalMs,
            SchemaChanges,
            UserSIDs,
            TraceIds,
            Compression,
            CompressionLevel,
            PartitioningMode
        >;
    };

    struct CdcStreamAlterData : Table<96> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<3, NScheme::NTypeIds::Uint64> {};
        struct State : Column<4, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::ECdcStreamState; static constexpr Type Default = NKikimrSchemeOp::ECdcStreamStateInvalid; };
        struct Mode : Column<5, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::ECdcStreamMode; static constexpr Type Default = NKikimrSchemeOp::ECdcStreamModeInvalid; };
        struct Format : Column<6, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::ECdcStreamFormat; static constexpr Type Default = NKikimrSchemeOp::ECdcStreamFormatInvalid; };
        struct VirtualTimestamps : Column<7, NScheme::NTypeIds::Bool> {};
        struct AwsRegion : Column<8, NScheme::NTypeIds::Utf8> {};
        struct ResolvedTimestampsIntervalMs : Column<9, NScheme::NTypeIds::Uint64> {};
        struct SchemaChanges: Column<10, NScheme::NTypeIds::Bool> {};
        struct UserSIDs: Column<11, NScheme::NTypeIds::Bool> {};
        struct TraceIds: Column<12, NScheme::NTypeIds::Bool> {};
        struct Compression: Column<13, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::ECdcStreamCompression; static constexpr Type Default = NKikimrSchemeOp::ECdcStreamCompressionNone; };
        struct CompressionLevel: Column<14, NScheme::NTypeIds::Int32> {};
        struct PartitioningMode: Column<15, NScheme::NTypeIds::Uint32> { using Type = NKikimrSchemeOp::ECdcStreamPartitioningMode; static constexpr Type Default = NKikimrSchemeOp::ECdcStreamPartitioningModeDirect; };

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            AlterVersion,
            State,
            Mode,
            Format,
            VirtualTimestamps,
            AwsRegion,
            ResolvedTimestampsIntervalMs,
            SchemaChanges,
            UserSIDs,
            TraceIds,
            Compression,
            CompressionLevel,
            PartitioningMode
        >;
    };

    struct CdcStreamScanShardStatus : Table<103> {
        // path id of cdc stream
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        // shard idx of datashard
        struct OwnerShardIdx : Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardIdx : Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        struct Status : Column<5, NScheme::NTypeIds::Uint32> { using Type = NKikimrTxDataShard::TEvCdcStreamScanResponse::EStatus; };

        using TKey = TableKey<OwnerPathId, LocalPathId, OwnerShardIdx, LocalShardIdx>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            OwnerShardIdx,
            LocalShardIdx,
            Status
        >;
    };

    struct Sequences : Table<97> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String> {}; // TSequenceDescription
        struct Sharding : Column<4, NScheme::NTypeIds::String> {}; // TSequenceSharding

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description, Sharding>;
    };

    struct SequencesAlters : Table<98> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String> {}; // TSequenceDescription
        struct Sharding : Column<4, NScheme::NTypeIds::String> {}; // TSequenceSharding

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description, Sharding>;
    };

    struct Replications : Table<99> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description>;
    };

    struct ReplicationsAlterData : Table<100> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description>;
    };

    struct BlobDepots : Table<102> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description>;
    };

    struct ExternalTable : Table<104> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<3, NScheme::NTypeIds::Uint64> {};
        struct SourceType : Column<4, NScheme::NTypeIds::Utf8> {};
        struct DataSourcePath : Column<5, NScheme::NTypeIds::Utf8> {};
        struct Location : Column<6, NScheme::NTypeIds::Utf8> {};
        struct Content : Column<7, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, SourceType, DataSourcePath, Location, AlterVersion, Content>;
    };

    struct ExternalDataSource : Table<105> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<3, NScheme::NTypeIds::Uint64> {};
        struct SourceType : Column<4, NScheme::NTypeIds::Utf8> {};
        struct Location : Column<5, NScheme::NTypeIds::Utf8> {};
        struct Installation : Column<6, NScheme::NTypeIds::Utf8> {};
        struct Auth : Column<7, NScheme::NTypeIds::String> {};
        struct ExternalTableReferences : Column<8, NScheme::NTypeIds::String> {};  // references from any scheme objects
        struct Properties : Column<9, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, AlterVersion, SourceType, Location, Installation, Auth, ExternalTableReferences, Properties>;
    };

    struct PersQueueGroupStats : Table<106> {
        struct PathId :          Column<1, NScheme::NTypeIds::Uint64> {};

        struct SeqNoGeneration : Column<2, NScheme::NTypeIds::Uint64> {};
        struct SeqNoRound :      Column<3, NScheme::NTypeIds::Uint64> {};

        struct DataSize :        Column<4, NScheme::NTypeIds::Uint64> {};
        struct UsedReserveSize : Column<5, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, SeqNoGeneration, SeqNoRound, DataSize, UsedReserveSize>;
    };

    struct BuildColumnOperationSettings : Table<107> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        struct ColumnNo : Column<2, NScheme::NTypeIds::Uint64> {};
        struct ColumnName : Column<3, NScheme::NTypeIds::Utf8> {};
        struct DefaultFromLiteral : Column<4, NScheme::NTypeIds::String> {};
        struct NotNull : Column<5, NScheme::NTypeIds::Bool> {};
        struct FamilyName : Column<6, NScheme::NTypeIds::String> {};
        struct DefaultFromSequence : Column<7, NScheme::NTypeIds::Utf8> {};
        struct BitReverseSequenceValue : Column<8, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<Id, ColumnNo>;
        using TColumns = TableColumns<
            Id,
            ColumnNo,
            ColumnName,
            DefaultFromLiteral,
            NotNull,
            FamilyName,
            DefaultFromSequence,
            BitReverseSequenceValue
        >;
    };

    struct View: Table<108> {
        struct PathId: Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion: Column<2, NScheme::NTypeIds::Uint64> {};
        struct QueryText: Column<3, NScheme::NTypeIds::String> {};
        // CapturedContext is a serialized NYql::NProto::TTranslationSettings.
        struct CapturedContext: Column<4, NScheme::NTypeIds::String> {};

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, QueryText, CapturedContext>;
    };

    struct BackgroundSessions: Table<109> {
        struct ClassName: Column<1, NScheme::NTypeIds::String> {};
        struct Identifier: Column<2, NScheme::NTypeIds::String> {};
        struct StatusChannel: Column<3, NScheme::NTypeIds::String> {};
        struct LogicDescription: Column<4, NScheme::NTypeIds::String> {};
        struct Progress: Column<5, NScheme::NTypeIds::String> {};
        struct State: Column<6, NScheme::NTypeIds::String> {};

        using TKey = TableKey<ClassName, Identifier>;
        using TColumns = TableColumns<ClassName, Identifier, StatusChannel, LogicDescription, Progress, State>;
    };

    struct ResourcePool : Table<110> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<3, NScheme::NTypeIds::Uint64> {};
        struct Properties : Column<4, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, AlterVersion, Properties>;
    };

    struct BackupCollection : Table<111> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<3, NScheme::NTypeIds::Uint64> {};
        struct Description: Column<4, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, AlterVersion, Description>;
    };

    // struct KMeansTreeState : Table<112> -- already was in trunk some time ago,
    // it was replaced with KMeansTreeProgress, before anyone really used it
    struct KMeansTreeProgress : Table<114> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        struct Level : Column<2, NScheme::NTypeIds::Uint32> {};
        struct State : Column<3, NScheme::NTypeIds::Uint32> {};
        struct Parent : Column<4, ClusterIdTypeId> {};
        struct ParentBegin : Column<5, ClusterIdTypeId> {};
        struct Child : Column<6, ClusterIdTypeId> {};
        struct ChildBegin : Column<7, ClusterIdTypeId> {};
        // TableSize required for prefixed kmeans tree
        // But can be filled and used for other kmeans tree for "auto" settings choice
        struct TableSize : Column<8, NScheme::NTypeIds::Uint64> {};
        // Also for "auto" settings will needs to save K
        struct Round : Column<9, NScheme::NTypeIds::Uint32> {};
        struct IsEmpty : Column<10, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<
            Id,
            Level,
            State,
            Parent,
            ParentBegin,
            Child,
            ChildBegin,
            TableSize,
            Round,
            IsEmpty
        >;
    };

    struct KMeansTreeSample : Table<113> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        struct Row : Column<2, NScheme::NTypeIds::Uint32> {};
        struct Probability : Column<3, NScheme::NTypeIds::Uint64> {};
        struct Data : Column<4, NScheme::NTypeIds::String> {};

        using TKey = TableKey<Id, Row>;
        using TColumns = TableColumns<
            Id,
            Row,
            Probability,
            Data
        >;
    };

    struct DataErasureGenerations : Table<115> {
        struct Generation : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Status : Column<2, NScheme::NTypeIds::Uint32> { using Type = EShredStatus; };
        struct StartTime : Column<3, NScheme::NTypeIds::Timestamp> {};

        using TKey = TableKey<Generation>;
        using TColumns = TableColumns<
            Generation,
            Status,
            StartTime
        >;
    };
    using ShredGenerations = DataErasureGenerations;

    struct WaitingDataErasureTenants : Table<116> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct Status : Column<3, NScheme::NTypeIds::Uint32> { using Type = EShredStatus; };

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            Status
        >;
    };
    using WaitingShredTenants = WaitingDataErasureTenants;

    struct TenantDataErasureGenerations : Table<117> {
        struct Generation : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Status : Column<2, NScheme::NTypeIds::Uint32> { using Type = EShredStatus; };

        using TKey = TableKey<Generation>;
        using TColumns = TableColumns<
            Generation,
            Status
        >;
    };
    using TenantShredGenerations = TenantDataErasureGenerations;

    struct WaitingDataErasureShards : Table<118> {
        struct OwnerShardIdx :  Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardIdx :  Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct Status : Column<3, NScheme::NTypeIds::Uint32> { using Type = EShredStatus; };

        using TKey = TableKey<OwnerShardIdx, LocalShardIdx>;
        using TColumns = TableColumns<
            OwnerShardIdx,
            LocalShardIdx,
            Status
        >;
    };
    using WaitingShredShards = WaitingDataErasureShards;

    struct SysView : Table<119> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct SysViewType : Column<3, NScheme::NTypeIds::Uint32> { using Type = NKikimrSysView::ESysViewType; };

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, SysViewType>;
    };

    // Header table for the overall incremental restore operation
    struct IncrementalRestoreOperations : Table<120> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TTxId; };

        struct Operation : Column<2, NScheme::NTypeIds::String> {};

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<
            Id,
            Operation
        >;
    };

    struct KMeansTreeClusters : Table<121> {
        // Index build ID
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        // Child cluster number (0..K-1)
        struct Row : Column<2, NScheme::NTypeIds::Uint32> {};
        // Current new cluster size (number of rows)
        struct Size : Column<3, NScheme::NTypeIds::Uint64> {};
        // Current aggregated child cluster centroid
        struct Data : Column<4, NScheme::NTypeIds::String> {};
        // Old cluster size (number of rows)
        struct OldSize : Column<5, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<Id, Row>;
        using TColumns = TableColumns<
            Id,
            Row,
            Size,
            Data,
            OldSize
        >;
    };

    // Incremental restore state tracking
    struct IncrementalRestoreState : Table<122> {
        struct OperationId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct State : Column<2, NScheme::NTypeIds::Uint32> {};
        struct CurrentIncrementalIdx : Column<3, NScheme::NTypeIds::Uint32> {};
        struct SerializedData : Column<4, NScheme::NTypeIds::String> {};
        struct FinalStatus : Column<5, NScheme::NTypeIds::Uint32> {};
        struct FinalIssues : Column<6, NScheme::NTypeIds::String> {};
        struct RestoreStartedAt : Column<7, NScheme::NTypeIds::Uint64> {};
        struct CurrentStageStartedAt : Column<8, NScheme::NTypeIds::Uint64> {};
        struct RetryScheduled : Column<9, NScheme::NTypeIds::Bool> {};
        struct NextRetryAttemptAt : Column<10, NScheme::NTypeIds::Uint64> {};
        // Persisted so post-reboot entry routes to HandleRetryPath.
        struct RetryNeeded : Column<11, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<OperationId>;
        using TColumns = TableColumns<
            OperationId,
            State,
            CurrentIncrementalIdx,
            SerializedData,
            FinalStatus,
            FinalIssues,
            RestoreStartedAt,
            CurrentStageStartedAt,
            RetryScheduled,
            NextRetryAttemptAt,
            RetryNeeded>;
    };

    // Deprecated: kept for compatibility
    struct IncrementalRestoreShardProgress : Table<123> {
        struct OperationId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct ShardIdx : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Status : Column<3, NScheme::NTypeIds::Uint32> {};
        struct LastKey : Column<4, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OperationId, ShardIdx>;
        using TColumns = TableColumns<OperationId, ShardIdx, Status, LastKey>;
    };

    struct SystemShardsToDelete : Table<124> {
        struct ShardIdx : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        using TKey = TableKey<ShardIdx>;
        using TColumns = TableColumns<ShardIdx>;
    };

    struct IncrementalBackups : Table<125> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> {};
        struct State : Column<2, NScheme::NTypeIds::Uint8> {};

        struct DomainPathOwnerId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct DomainPathId : Column<4, NScheme::NTypeIds::Uint64> {};

        struct UserSID : Column<5, NScheme::NTypeIds::Utf8> {};
        struct StartTime : Column<6, NScheme::NTypeIds::Uint64> {};
        struct EndTime : Column<7, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<
            Id,
            State,
            DomainPathOwnerId,
            DomainPathId,
            UserSID,
            StartTime,
            EndTime
        >;
    };

    struct IncrementalBackupItems : Table<126> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> {};
        struct PathOwnerId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct PathId : Column<3, NScheme::NTypeIds::Uint64> {};

        struct State : Column<4, NScheme::NTypeIds::Uint8> {};

        using TKey = TableKey<Id, PathOwnerId, PathId>;
        using TColumns = TableColumns<
            Id,
            PathOwnerId,
            PathId,
            State
        >;
    };

    struct Secrets : Table<127> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String, false, true> {}; // Sensitive column

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description>;
    };

    struct SecretsAlterData : Table<128> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Description : Column<3, NScheme::NTypeIds::String, false, true> {}; // Sensitive column

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, Description>;
    };

    struct StreamingQueryState : Table<129> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<3, NScheme::NTypeIds::Uint64> {};
        struct Properties : Column<4, NScheme::NTypeIds::String> {};
        struct OperationOwnerActorId : Column<5, NScheme::NTypeIds::ActorId> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<OwnerPathId, LocalPathId, AlterVersion, Properties, OperationOwnerActorId>;
    };

    struct ForcedCompactions : Table<130> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> {};
        struct State : Column<2, NScheme::NTypeIds::Uint8> {};
        struct TableOwnerId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct TableLocalId : Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct Cascade : Column<5, NScheme::NTypeIds::Bool> {};
        struct MaxShardsInFlight : Column<6, NScheme::NTypeIds::Uint32> {};
        struct UserSID : Column<7, NScheme::NTypeIds::Utf8> {};
        struct StartTime : Column<8, NScheme::NTypeIds::Uint64> {};
        struct EndTime : Column<9, NScheme::NTypeIds::Uint64> {};
        struct TotalShardCount : Column<10, NScheme::NTypeIds::Uint32> {};
        struct DoneShardCount : Column<11, NScheme::NTypeIds::Uint32> {};
        struct SubdomainOwnerId : Column<12, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct SubdomainLocalId : Column<13, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct SerializedData : Column<14, NScheme::NTypeIds::String> {}; // TForcedCompactionData

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<
            Id,
            State,
            TableOwnerId,
            TableLocalId,
            Cascade,
            MaxShardsInFlight,
            UserSID,
            StartTime,
            EndTime,
            TotalShardCount,
            DoneShardCount,
            SubdomainOwnerId,
            SubdomainLocalId,
            SerializedData
        >;
    };

    struct WaitingForcedCompactionShards : Table<131> {
        struct OwnerShardIdx : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardIdx : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct ForcedCompactionId : Column<3, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<OwnerShardIdx, LocalShardIdx>;
        using TColumns = TableColumns<OwnerShardIdx, LocalShardIdx, ForcedCompactionId>;
    };

    struct SharedShards : Table<132> {
        struct ShardIdx : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct OwnerPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct LastTxId : Column<4, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<ShardIdx, OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<ShardIdx, OwnerPathId, LocalPathId, LastTxId>;
    };

    // Per-sub-op tracking for incremental restore. Each row is created when a
    // sub-op is enqueued and walked on reboot to rebuild in-flight state.
    struct IncrementalRestoreItem : Table<133> {
        struct OriginalOpId   : Column<1, NScheme::NTypeIds::Uint64> {};
        struct ItemSeq        : Column<2, NScheme::NTypeIds::Uint32> {};
        struct ItemKind       : Column<3, NScheme::NTypeIds::Uint32> {};
        struct TablePathId    : Column<4, NScheme::NTypeIds::Uint64> {};
        struct WaitTxId       : Column<5, NScheme::NTypeIds::Uint64> {};
        // Src backup table PathId (LocalPathId only); 0 for Finalize items.
        struct SrcTablePathId : Column<6, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<OriginalOpId, ItemSeq>;
        using TColumns = TableColumns<OriginalOpId, ItemSeq, ItemKind, TablePathId, WaitTxId, SrcTablePathId>;
    };

    // Alternative to TablePartitions/MigratedTablePartitions: keyed by path+shard identity so
    // that split/merge writes only O(k) rows (src+dst shards) instead of O(N) positional rows.
    // Guarded by EnableTablePartitionsFormatShardIdx feature flag.
    // Rows are not ordered by key range; schemeshard sorts them by RangeEnd on load.
    struct TablePartitionsByShardIdx : Table<134> {
        struct OwnerPathId :    Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :    Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct OwnerShardIdx :  Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardIdx :  Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct RangeEnd :       Column<5, NScheme::NTypeIds::String> { using Type = TString; };
        struct LastCondErase :  Column<6, NScheme::NTypeIds::Uint64> {};
        struct NextCondErase :  Column<7, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<OwnerPathId, LocalPathId, OwnerShardIdx, LocalShardIdx>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            OwnerShardIdx,
            LocalShardIdx,
            RangeEnd,
            LastCondErase,
            NextCondErase
        >;
    };

    // Guarded by EnableTablePartitionsFormatShardIdx feature flag.
    // ShardIdx-keyed counterpart of TablePartitionStats; eliminates O(N) position lookup.
    struct TablePartitionStatsByShardIdx : Table<135> {
        struct OwnerPathId :  Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId :  Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct OwnerShardIdx : Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalShardIdx : Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };

        struct SeqNoGeneration : Column<5, NScheme::NTypeIds::Uint64> {};
        struct SeqNoRound :      Column<6, NScheme::NTypeIds::Uint64> {};

        struct RowCount :  Column<7,  NScheme::NTypeIds::Uint64> {};
        struct DataSize :  Column<8,  NScheme::NTypeIds::Uint64> {};
        struct IndexSize : Column<9,  NScheme::NTypeIds::Uint64> {};

        struct LastAccessTime : Column<10, NScheme::NTypeIds::Uint64> { using Type = TInstant::TValue; };
        struct LastUpdateTime : Column<11, NScheme::NTypeIds::Uint64> { using Type = TInstant::TValue; };

        struct ImmediateTxCompleted : Column<12, NScheme::NTypeIds::Uint64> {};
        struct PlannedTxCompleted :   Column<13, NScheme::NTypeIds::Uint64> {};
        struct TxRejectedByOverload : Column<14, NScheme::NTypeIds::Uint64> {};
        struct TxRejectedBySpace :    Column<15, NScheme::NTypeIds::Uint64> {};
        struct TxCompleteLag :        Column<16, NScheme::NTypeIds::Uint64> { using Type = TInstant::TValue; };
        struct InFlightTxCount :      Column<17, NScheme::NTypeIds::Uint64> {};

        struct RowUpdates :    Column<18, NScheme::NTypeIds::Uint64> {};
        struct RowDeletes :    Column<19, NScheme::NTypeIds::Uint64> {};
        struct RowReads :      Column<20, NScheme::NTypeIds::Uint64> {};
        struct RangeReads :    Column<21, NScheme::NTypeIds::Uint64> {};
        struct RangeReadRows : Column<22, NScheme::NTypeIds::Uint64> {};

        struct CPU :            Column<23, NScheme::NTypeIds::Uint64> {};
        struct Memory :         Column<24, NScheme::NTypeIds::Uint64> {};
        struct Network :        Column<25, NScheme::NTypeIds::Uint64> {};
        struct Storage :        Column<26, NScheme::NTypeIds::Uint64> {};
        struct ReadThroughput : Column<27, NScheme::NTypeIds::Uint64> {};
        struct WriteThroughput : Column<28, NScheme::NTypeIds::Uint64> {};
        struct ReadIops :       Column<29, NScheme::NTypeIds::Uint64> {};
        struct WriteIops :      Column<30, NScheme::NTypeIds::Uint64> {};

        struct SearchHeight :   Column<31, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };
        struct FullCompactionTs : Column<32, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };
        struct MemDataSize :    Column<33, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };

        struct StoragePoolsStats : Column<34, NScheme::NTypeIds::String> { using Type = TString; };

        struct ByKeyFilterSize : Column<35, NScheme::NTypeIds::Uint64> {};

        struct LocksAcquired :  Column<36, NScheme::NTypeIds::Uint64> {};
        struct LocksWholeShard : Column<37, NScheme::NTypeIds::Uint64> {};
        struct LocksBroken :    Column<38, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<OwnerPathId, LocalPathId, OwnerShardIdx, LocalShardIdx>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            OwnerShardIdx,
            LocalShardIdx,
            SeqNoGeneration,
            SeqNoRound,
            RowCount,
            DataSize,
            IndexSize,
            LastAccessTime,
            LastUpdateTime,
            ImmediateTxCompleted,
            PlannedTxCompleted,
            TxRejectedByOverload,
            TxRejectedBySpace,
            TxCompleteLag,
            InFlightTxCount,
            RowUpdates,
            RowDeletes,
            RowReads,
            RangeReads,
            RangeReadRows,
            CPU,
            Memory,
            Network,
            Storage,
            ReadThroughput,
            WriteThroughput,
            ReadIops,
            WriteIops,
            SearchHeight,
            FullCompactionTs,
            MemDataSize,
            StoragePoolsStats,
            ByKeyFilterSize,
            LocksAcquired,
            LocksWholeShard,
            LocksBroken
        >;
    };

    // Control op row for a trackable full backup. BackupCollectionPathId pair
    // lets reboot rebuild BCPathToFullBackup from non-terminal rows.
    struct FullBackups : Table<136> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> {};
        struct State : Column<2, NScheme::NTypeIds::Uint8> {};

        struct DomainPathOwnerId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct DomainPathId : Column<4, NScheme::NTypeIds::Uint64> {};

        struct UserSID : Column<5, NScheme::NTypeIds::Utf8> {};
        struct StartTime : Column<6, NScheme::NTypeIds::Uint64> {};
        struct EndTime : Column<7, NScheme::NTypeIds::Uint64> {};
        struct FinalIssues : Column<8, NScheme::NTypeIds::Utf8> {};

        struct BackupCollectionPathOwnerId : Column<9, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct BackupCollectionLocalPathId : Column<10, NScheme::NTypeIds::Uint64> {};

        // Total expected items (base tables + non-omitted index impl tables).
        // Source-of-truth for item count after reboot; item rows are written lazily.
        struct ExpectedItemCount : Column<11, NScheme::NTypeIds::Uint32> {};

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<
            Id,
            State,
            DomainPathOwnerId,
            DomainPathId,
            UserSID,
            StartTime,
            EndTime,
            FinalIssues,
            BackupCollectionPathOwnerId,
            BackupCollectionLocalPathId,
            ExpectedItemCount
        >;
    };

    // Per-item row of a full backup. Key includes destination TPathId, not sub-op TxId.
    struct FullBackupItems : Table<137> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> {};
        struct PathOwnerId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct PathId : Column<3, NScheme::NTypeIds::Uint64> {};

        struct State : Column<4, NScheme::NTypeIds::Uint8> {};

        using TKey = TableKey<Id, PathOwnerId, PathId>;
        using TColumns = TableColumns<
            Id,
            PathOwnerId,
            PathId,
            State
        >;
    };

    struct SetColumnConstraint : Table<138> {
        struct OperationId :            Column<1, NScheme::NTypeIds::Uint64>  { using Type = TIndexBuildId; };
        struct TableOwnerId :           Column<2, NScheme::NTypeIds::Uint64>  { using Type = TOwnerId; };
        struct TableLocalId :           Column<3, NScheme::NTypeIds::Uint64>  { using Type = TLocalPathId; };
        // ColumnNames in protobuf format
        struct SerializedColumnNames :  Column<4, NScheme::NTypeIds::String>  {};

        struct ValidationFailed :       Column<5, NScheme::NTypeIds::Bool>    { static constexpr bool Default = false; };
        struct OperationState :         Column<6, NScheme::NTypeIds::Uint32>  {};

        // We dont want keep LockingNullWritesTxId/FinishingTxId/UnlockingTxId separately (look at struct IndexBuild : Table<69> for an explanation)
        struct SubStateTxId :           Column<7, NScheme::NTypeIds::Uint64>  { using Type = TTxId; };
        struct SubStateTxStatus :       Column<8, NScheme::NTypeIds::Uint32>  { using Type = NKikimrScheme::EStatus; };
        struct SubStateTxDone :         Column<9, NScheme::NTypeIds::Bool>    {};

        // LockTxId is persisted separately because it's needed in Unlocking phase
        // to identify which lock to drop (LockGuard.OwnerTxId), even after SubStateTxId
        // has been overwritten by subsequent phases.
        struct LockTxId :               Column<10, NScheme::NTypeIds::Uint64> { using Type = TTxId; };

        struct UserSID :                Column<11, NScheme::NTypeIds::Utf8>   {};
        struct StartTime :              Column<12, NScheme::NTypeIds::Uint64> {};
        struct EndTime :                Column<13, NScheme::NTypeIds::Uint64> {};

        struct IsCancelled :            Column<14, NScheme::NTypeIds::Bool>   { static constexpr bool Default = false; };
        struct CancellationReason :     Column<15, NScheme::NTypeIds::Utf8>   {};

        struct DomainOwnerId :          Column<16, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct DomainLocalId :          Column<17, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };

        using TKey = TableKey<OperationId>;
        using TColumns = TableColumns<
            OperationId,
            TableOwnerId,
            TableLocalId,
            SerializedColumnNames,
            ValidationFailed,
            OperationState,
            SubStateTxId,
            SubStateTxStatus,
            SubStateTxDone,
            LockTxId,
            UserSID,
            StartTime,
            EndTime,
            IsCancelled,
            CancellationReason,
            DomainOwnerId,
            DomainLocalId
        >;
    };

    struct SetColumnConstraintShardStatus : Table<139> {
        struct OperationId :            Column<1, NScheme::NTypeIds::Uint64>  { using Type = TIndexBuildId; };
        struct OwnerShardIdx :          Column<2, NScheme::NTypeIds::Uint64>  { using Type = TOwnerId; };
        struct LocalShardIdx :          Column<3, NScheme::NTypeIds::Uint64>  { using Type = TLocalShardIdx; };
        struct Status :                 Column<4, NScheme::NTypeIds::Uint32>  { using Type = NKikimrSetColumnConstraint::EValidateStatus; };
        struct Issue :                  Column<5, NScheme::NTypeIds::Utf8>    { using Type = TString; };

        using TKey = TableKey<OperationId, OwnerShardIdx, LocalShardIdx>;
        using TColumns = TableColumns<
            OperationId,
            OwnerShardIdx,
            LocalShardIdx,
            Status,
            Issue
        >;
    };

    struct TestShardSet : Table<140> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct AlterVersion : Column<2, NScheme::NTypeIds::Uint64> {};
        struct TestShards : Column<3, NScheme::NTypeIds::String> { using Type = TString; };
        struct CmdInitialize : Column<4, NScheme::NTypeIds::String> { using Type = TString; };

        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, AlterVersion, TestShards, CmdInitialize>;
    };

    struct DatabaseFreezes : Table<141> {
        struct PathId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct State : Column<2, NScheme::NTypeIds::String> {};
        using TKey = TableKey<PathId>;
        using TColumns = TableColumns<PathId, State>;
    };

    struct KMeansFilterBorders : Table<142> {
        struct Id : Column<1, NScheme::NTypeIds::Uint64> { using Type = TIndexBuildId; };
        struct Level : Column<2, NScheme::NTypeIds::Uint32> {};
        struct ShardOwnerId : Column<3, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct ShardLocalId : Column<4, NScheme::NTypeIds::Uint64> { using Type = TLocalShardIdx; };
        struct Part : Column<5, NScheme::NTypeIds::Uint32> {};
        struct Data : Column<6, NScheme::NTypeIds::String> {};
        struct LastPart : Column<7, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<Id, Level, ShardOwnerId, ShardLocalId, Part>;
        using TColumns = TableColumns<Id, Level, ShardOwnerId, ShardLocalId, Part, Data, LastPart>;
    };

    struct TableSchemeSnapshots : Table<143> {
        struct OwnerPathId : Column<1, NScheme::NTypeIds::Uint64> { using Type = TOwnerId; };
        struct LocalPathId : Column<2, NScheme::NTypeIds::Uint64> { using Type = TLocalPathId; };
        struct TableDescription : Column<3, NScheme::NTypeIds::String> {};
        struct ChangefeedUnderlyingTopics : Column<4, NScheme::NTypeIds::String> {};

        using TKey = TableKey<OwnerPathId, LocalPathId>;
        using TColumns = TableColumns<
            OwnerPathId,
            LocalPathId,
            TableDescription,
            ChangefeedUnderlyingTopics
        >;
    };

    using TTables = SchemaTables<
        DatabaseFreezes,
        Paths,
        TxInFlight,
        TxDependencies,
        SysParams,
        Tables,
        Columns,
        Shards,
        TablePartitions,
        PersQueueGroups,
        PersQueues,
        RtmrVolumes,
        RTMRPartitions,
        TxShards,
        PersQueueGroupAlters,
        ColumnAlters,
        ShardsToDelete,
        BackupSettings,
        CompletedBackups,
        ShardBackupStatus,
        SubDomains,
        SubDomainShards,
        BlockStorePartitions,
        BlockStoreVolumes,
        BlockStoreVolumeAlters,
        KesusInfos,
        KesusAlters,
        StoragePools,
        ChannelsBinding,
        SolomonVolumes,
        SolomonPartitions,
        AdoptedShards,
        SubDomainsAlterData,
        SubDomainShardsAlterData,
        StoragePoolsAlterData,
        UserAttributes,
        UserAttributesAlterData,
        TableIndex,
        TableIndexAlterData,
        TableIndexKeys,
        TableIndexKeysAlterData,
        TxInFlightV2,
        TxDependenciesV2,
        TxShardsV2,
        Exports,
        ExportItems,
        TableShardPartitionConfigs,
        PublishingPaths,
        FillIndexDesc,
        MigratedPaths,
        MigratedUserAttributes,
        MigratedShards,
        MigratedChannelsBinding,
        MigratedTables,
        MigratedColumns,
        MigratedTablePartitions,
        MigratedTableShardPartitionConfigs,
        RevertedMigrations,
        MigratedPublishingPaths,
        MigratedShardsToDelete,
        MigratedTxShards,
        MigratedUserAttributesAlterData,
        MigratedColumnAlters,
        MigratedBackupSettings,
        MigratedCompletedBackups,
        MigratedShardBackupStatus,
        MigratedTableIndex,
        MigratedTableIndexKeys,
        IndexBuild,
        IndexBuildColumns,
        SnapshotTables,
        SnapshotSteps,
        LongLocks,
        IndexBuildShardStatus,
        AlterSolomonVolumes,
        AlterSolomonPartitions,
        TablePartitionStats,
        SubDomainSchemeQuotas,
        FileStoreInfos,
        FileStoreAlters,
        TableIndexDataColumns,
        TableIndexDataColumnsAlterData,
        RestoreTasks,
        MigratedKesusInfos,
        MigratedKesusAlters,
        Imports,
        ImportItems,
        TxShardStatus,
        OlapStores,
        OlapStoresAlters,
        ColumnTables,
        ColumnTablesAlters,
        LoginKeys,
        LoginSids,
        LoginSidMembers,
        CdcStream,
        CdcStreamAlterData,
        Sequences,
        SequencesAlters,
        Replications,
        ReplicationsAlterData,
        BlobDepots,
        CdcStreamScanShardStatus,
        ExternalTable,
        ExternalDataSource,
        PersQueueGroupStats,
        BuildColumnOperationSettings,
        View,
        BackgroundSessions,
        ResourcePool,
        BackupCollection,
        KMeansTreeProgress,
        KMeansTreeSample,
        KMeansFilterBorders,
        DataErasureGenerations,
        WaitingDataErasureTenants,
        TenantDataErasureGenerations,
        WaitingDataErasureShards,
        SysView,
        IncrementalRestoreOperations,
        KMeansTreeClusters,
        IncrementalRestoreState,
        IncrementalRestoreShardProgress,
        SystemShardsToDelete,
        IncrementalBackups,
        IncrementalBackupItems,
        Secrets,
        SecretsAlterData,
        StreamingQueryState,
        ForcedCompactions,
        WaitingForcedCompactionShards,
        SharedShards,
        IncrementalRestoreItem,
        TablePartitionsByShardIdx,
        TablePartitionStatsByShardIdx,
        FullBackups,
        FullBackupItems,
        SetColumnConstraint,
        SetColumnConstraintShardStatus,
        TestShardSet,
        TableSchemeSnapshots
    >;

    static constexpr ui64 SysParam_NextPathId = 1;
    static constexpr ui64 SysParam_NextShardIdx = 2;
    static constexpr ui64 SysParam_IsReadOnlyMode = 3;
    static constexpr ui64 SysParam_ParentDomainSchemeShard = 4;
    static constexpr ui64 SysParam_ParentDomainPathId = 5;
    static constexpr ui64 SysParam_ParentDomainOwner = 6;
    static constexpr ui64 SysParam_ParentDomainEffectiveACL = 7;
    static constexpr ui64 SysParam_ParentDomainEffectiveACLVersion = 8;
    static constexpr ui64 SysParam_TenantInitState = 9;
    static constexpr ui64 SysParam_ServerlessStorageLastBillTime = 10;
    static constexpr ui64 SysParam_MaxIncompatibleChange = 11;
    // static constexpr ui64 SysParam_IsOldArgonHashFormatMigrationCompleted = 12; deprecated
    static constexpr ui64 SysParam_TablePartitionsFormatSweepStatus = 13;
    static constexpr ui64 SysParam_TablePartitionsFormatSweepTarget = 14;
    static constexpr ui64 SysParam_DatabaseSchemaVersion = 15;

    // List of incompatible changes:
    // * Change 1: store migrated shards of local tables (e.g. after a rename) as a migrated record
    static constexpr ui64 MaxIncompatibleChangeSupported = 1;
};

}
