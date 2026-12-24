#pragma once

#include "replication.h"
#include "schema_sync.h"

#include <ydb/core/tablet_flat/flat_cxx_database.h>

namespace NKikimr::NReplication::NController {

struct TControllerSchema: NIceDb::Schema {
    struct SysParams: Table<1> {
        struct Id: Column<1, NScheme::NTypeIds::Uint32> {};
        struct IntValue: Column<2, NScheme::NTypeIds::Uint64> {};
        struct TextValue: Column<3, NScheme::NTypeIds::Utf8> {};
        struct BinaryValue: Column<4, NScheme::NTypeIds::String> {};

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<Id, IntValue, TextValue, BinaryValue>;
    };

    struct Replications: Table<2> {
        struct Id: Column<1, NScheme::NTypeIds::Uint64> {};
        struct PathOwnerId: Column<2, NScheme::NTypeIds::Uint64> {};
        struct PathLocalId: Column<3, NScheme::NTypeIds::Uint64> {};
        struct Config: Column<4, NScheme::NTypeIds::String> {};
        struct State: Column<5, NScheme::NTypeIds::Uint8> { using Type = TReplication::EState; };
        struct Issue: Column<6, NScheme::NTypeIds::Utf8> {};
        struct NextTargetId: Column<7, NScheme::NTypeIds::Uint64> { static constexpr Type Default = 1; };
        struct DesiredState: Column<8, NScheme::NTypeIds::Uint8> { using Type = TReplication::EState; };
        struct Database: Column<9, NScheme::NTypeIds::Utf8> {};
        struct DeferredAlter: Column<10, NScheme::NTypeIds::Bool> {
            static constexpr bool Default = false;
        };

        struct CommittedStep: Column<11, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };
        struct CommittedTxId: Column<12, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };

        struct SourceOffsetMismatch: Column<15, NScheme::NTypeIds::Bool> { static constexpr bool Default = false; };
        struct FirstCommitProposed: Column<16, NScheme::NTypeIds::Bool> { static constexpr bool Default = true; };

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<
            Id,
            PathOwnerId,
            PathLocalId,
            Config,
            State,
            Issue,
            NextTargetId,
            DesiredState,
            Database,
            DeferredAlter,
            CommittedStep,
            CommittedTxId,
            SourceOffsetMismatch,
            FirstCommitProposed
        >;
    };

    struct Targets: Table<3> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct Id: Column<2, NScheme::NTypeIds::Uint64> {};
        struct Kind: Column<3, NScheme::NTypeIds::Uint8> { using Type = TReplication::ETargetKind; };
        struct SrcPath: Column<4, NScheme::NTypeIds::Utf8> {};
        struct DstPath: Column<5, NScheme::NTypeIds::Utf8> {};
        struct DstState: Column<6, NScheme::NTypeIds::Uint8> { using Type = TReplication::EDstState; };
        struct DstPathOwnerId: Column<7, NScheme::NTypeIds::Uint64> {
            using Type = TOwnerId;
            static constexpr Type Default = InvalidOwnerId;
        };
        struct DstPathLocalId: Column<8, NScheme::NTypeIds::Uint64> {
            using Type = TLocalPathId;
            static constexpr Type Default = InvalidLocalPathId;
        };
        struct Issue: Column<9, NScheme::NTypeIds::Utf8> {};
        struct TransformLambda: Column<10, NScheme::NTypeIds::Utf8> {}; // Deprecated. Remove in next major release (27-1).
        struct RunAsUser: Column<11, NScheme::NTypeIds::Utf8> {}; // Deprecated. Remove in next major release (27-1).
        struct DirectoryPath: Column<12, NScheme::NTypeIds::Utf8> {}; // Deprecated. Remove in next major release (27-1).
        // Marks that registration has completed for the target, so Workers is
        // a complete partition-membership set rather than a partial stream of
        // asynchronous registrations.
        struct WorkerSetComplete: Column<13, NScheme::NTypeIds::Bool> {
            static constexpr bool Default = false;
        };
        struct SchemaBarrierPhase: Column<14, NScheme::NTypeIds::Uint8> {
            static constexpr ui8 Default = 0; // No schema barrier.
        };
        struct SchemaBarrierChange: Column<15, NScheme::NTypeIds::String> {};
        // Only the DDL transaction for the active schema barrier is tracked
        // here; ordinary destination alters do not use this column.
        struct DstAlterTxId: Column<16, NScheme::NTypeIds::Uint64> {
            static constexpr ui64 Default = 0;
        };
        // Write transaction IDs open before a column or family DDL;
        // retain them until ordinary global commits retire them.
        struct SchemaBarrierFlushTxIds: Column<17, NScheme::NTypeIds::String> {};
        struct PendingDstPathOwnerId: Column<18, NScheme::NTypeIds::Uint64> { // Deprecated.
            using Type = TOwnerId;
            static constexpr Type Default = InvalidOwnerId;
        };
        struct PendingDstPathLocalId: Column<19, NScheme::NTypeIds::Uint64> { // Deprecated.
            using Type = TLocalPathId;
            static constexpr Type Default = InvalidLocalPathId;
        };
        struct IndexBuild: Column<20, NScheme::NTypeIds::String> {};
        struct SrcIsImpl: Column<21, NScheme::NTypeIds::Bool> {};
<<<<<<< HEAD
        struct NotReplicatedIndexes: Column<26, NScheme::NTypeIds::Utf8> {};
=======
        // Set while a schema-sync round has to decide on this worker error.
        struct HeldError: Column<22, NScheme::NTypeIds::Utf8> {};
<<<<<<< HEAD
<<<<<<< HEAD
>>>>>>> 7c5ddc215ae (feat: follow the row tables under a directory in async replication schema sync (#61977))
=======
=======
        // A schema-sync round saw the source changefeed finish its initial scan.
        struct InitialSyncDone: Column<25, NScheme::NTypeIds::Bool> {};
>>>>>>> a5e3c63ade0 (fix: keep unjoined schema-sync objects in describe after DONE (#63127))
        struct NotReplicatedIndexes: Column<26, NScheme::NTypeIds::Utf8> {};
<<<<<<< HEAD
>>>>>>> 0b89e5f954d (fix replication : warn about source indexes the destination does not replicate (#63001))
=======
        struct DstAlterBuildIndex: Column<27, NScheme::NTypeIds::Utf8> {}; // sync index DstAlterTxId was saved for
>>>>>>> 5e69c48cc3d (fix: scope schema-sync object failures to the object, with a strict policy (#63122))

        using TKey = TableKey<ReplicationId, Id>;
        using TColumns = TableColumns<
            ReplicationId,
            Id,
            Kind,
            SrcPath,
            DstPath,
            DstState,
            DstPathOwnerId,
            DstPathLocalId,
            Issue,
            TransformLambda,
            RunAsUser,
            DirectoryPath,
            WorkerSetComplete,
            SchemaBarrierPhase,
            SchemaBarrierChange,
            DstAlterTxId,
            SchemaBarrierFlushTxIds,
            PendingDstPathOwnerId,
            PendingDstPathLocalId,
            IndexBuild,
            SrcIsImpl,
<<<<<<< HEAD
<<<<<<< HEAD
            NotReplicatedIndexes
=======
            HeldError
>>>>>>> 7c5ddc215ae (feat: follow the row tables under a directory in async replication schema sync (#61977))
=======
            HeldError,
<<<<<<< HEAD
<<<<<<< HEAD
            NotReplicatedIndexes
>>>>>>> 0b89e5f954d (fix replication : warn about source indexes the destination does not replicate (#63001))
=======
=======
            InitialSyncDone,
>>>>>>> a5e3c63ade0 (fix: keep unjoined schema-sync objects in describe after DONE (#63127))
            NotReplicatedIndexes,
            DstAlterBuildIndex
>>>>>>> 5e69c48cc3d (fix: scope schema-sync object failures to the object, with a strict policy (#63122))
        >;
    };

    struct SrcStreams: Table<4> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct TargetId: Column<2, NScheme::NTypeIds::Uint64> {};
        struct Name: Column<3, NScheme::NTypeIds::Utf8> {};
        struct State: Column<4, NScheme::NTypeIds::Uint8> { using Type = TReplication::EStreamState; };
        struct ConsumerName: Column<5, NScheme::NTypeIds::Utf8> {};
        struct SchemaChanges: Column<6, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<ReplicationId, TargetId>;
        using TColumns = TableColumns<ReplicationId, TargetId, Name, State, ConsumerName, SchemaChanges>;
    };

    struct TxIds: Table<5> {
        struct VersionStep: Column<1, NScheme::NTypeIds::Uint64> {};
        struct VersionTxId: Column<2, NScheme::NTypeIds::Uint64> {};
        struct WriteTxId: Column<3, NScheme::NTypeIds::Uint64> {};
        struct FromVersionStep: Column<4, NScheme::NTypeIds::Uint64> {};
        struct FromVersionTxId: Column<5, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<VersionStep, VersionTxId>;
        using TColumns = TableColumns<VersionStep, VersionTxId, WriteTxId, FromVersionStep, FromVersionTxId>;
    };

    struct Workers: Table<6> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct TargetId: Column<2, NScheme::NTypeIds::Uint64> {};
        struct WorkerId: Column<3, NScheme::NTypeIds::Uint64> {};
        struct HeartbeatVersionStep: Column<4, NScheme::NTypeIds::Uint64> {};
        struct HeartbeatVersionTxId: Column<5, NScheme::NTypeIds::Uint64> {};

        using TKey = TableKey<ReplicationId, TargetId, WorkerId>;
        using TColumns = TableColumns<ReplicationId, TargetId, WorkerId, HeartbeatVersionStep, HeartbeatVersionTxId>;
    };

    // Take membership at the first schema report and follow partition splits
    // until every partition has crossed the same record. These rows outlive
    // the live Workers rows.
    struct SchemaBarrierWorkers: Table<8> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct TargetId: Column<2, NScheme::NTypeIds::Uint64> {};
        struct WorkerId: Column<3, NScheme::NTypeIds::Uint64> {};
        struct Reported: Column<4, NScheme::NTypeIds::Bool> {};
        struct Applied: Column<5, NScheme::NTypeIds::Bool> {};
        struct Completed: Column<6, NScheme::NTypeIds::Bool> {};
        struct Offset: Column<7, NScheme::NTypeIds::Uint64> {};
        struct IndexMetadata: Column<8, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<ReplicationId, TargetId, WorkerId>;
        using TColumns = TableColumns<ReplicationId, TargetId, WorkerId, Reported, Applied, Completed, Offset, IndexMetadata>;
    };

    // Checkpoints outlive live Workers rows: re-registration must retain the
    // write mode, and retired partitions' scan maxima must still bound the join.
    struct IndexBuildWorkers: Table<9> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct TargetId: Column<2, NScheme::NTypeIds::Uint64> {};
        struct WorkerId: Column<3, NScheme::NTypeIds::Uint64> {};
        struct Progress: Column<4, NScheme::NTypeIds::String> {};
        using TKey = TableKey<ReplicationId, TargetId, WorkerId>;
        using TColumns = TableColumns<ReplicationId, TargetId, WorkerId, Progress>;
    };

    // Unlike Workers, these positions survive pause/resume.
    // An absent row means progress is unknown.
    struct ProcessedSourceOffsets: Table<10> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct TargetId: Column<2, NScheme::NTypeIds::Uint64> {};
        struct WorkerId: Column<3, NScheme::NTypeIds::Uint64> {};
        struct NextOffset: Column<4, NScheme::NTypeIds::Uint64> {};
        using TKey = TableKey<ReplicationId, TargetId, WorkerId>;
        using TColumns = TableColumns<ReplicationId, TargetId, WorkerId, NextOffset>;
    };

    struct CompletedSplitMergeWorkers: Table<11> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct TargetId: Column<2, NScheme::NTypeIds::Uint64> {};
        struct WorkerId: Column<3, NScheme::NTypeIds::Uint64> {};
        using TKey = TableKey<ReplicationId, TargetId, WorkerId>;
        using TColumns = TableColumns<ReplicationId, TargetId, WorkerId>;
    };

<<<<<<< HEAD
    struct ChecksumResults: Table<14> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct TargetId: Column<2, NScheme::NTypeIds::Uint64> {};
        struct SourceStep: Column<3, NScheme::NTypeIds::Uint64> {};
        struct SourceTxId: Column<4, NScheme::NTypeIds::Uint64> {};
        // The attempt and the retained result expire independently.
        struct Result: Column<5, NScheme::NTypeIds::String> {};
        struct ReplicaChecksumTable: Column<6, NScheme::NTypeIds::String> {};

        using TKey = TableKey<ReplicationId, TargetId, SourceStep, SourceTxId>;
        using TColumns = TableColumns<ReplicationId, TargetId, SourceStep, SourceTxId, Result, ReplicaChecksumTable>;
=======
    struct SchemaObjects: Table<12> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct Id: Column<2, NScheme::NTypeIds::Uint64> {};
        struct SrcPath: Column<3, NScheme::NTypeIds::Utf8> {};
        struct DstPath: Column<4, NScheme::NTypeIds::Utf8> {};
        struct SrcIdentity: Column<5, NScheme::NTypeIds::String> {};
        struct State: Column<6, NScheme::NTypeIds::Uint8> { using Type = ESchemaObjectState; };
        struct TargetId: Column<7, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };
        struct MissingCount: Column<8, NScheme::NTypeIds::Uint32> { static constexpr ui32 Default = 0; };
        struct Issue: Column<9, NScheme::NTypeIds::Utf8> {};
        struct NotReplicatedIndexes: Column<10, NScheme::NTypeIds::Utf8> { // index names joined by '/'
            using Type = TVector<TNotReplicatedObject>;
            static TString Encode(const Type& entries);
            static Type Decode(TStringBuf data); // reasons are left empty
        };
        struct Kind: Column<11, NScheme::NTypeIds::Uint8> {
            using Type = TReplication::ETargetKind;
            static constexpr Type Default = TReplication::ETargetKind::Table;
        };
        struct PartitionCount: Column<12, NScheme::NTypeIds::Uint32> { static constexpr ui32 Default = 0; };
        struct RetryAfter: Column<13, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; }; // wall clock, us
        struct RetryDelay: Column<14, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; }; // us
        struct NotReplicatedReasons: Column<15, NScheme::NTypeIds::Utf8> { // joined by '\n', aligned with the names
            using Type = TVector<TNotReplicatedObject>;
            static TString Encode(const Type& entries);
            static Type Decode(TStringBuf data); // names are left empty
        };
        struct RemovalRetryAfter: Column<16, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; }; // wall clock, us
        struct RemovalRetryDelay: Column<17, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; }; // us
        struct RemovalAttemptDelayed: Column<18, NScheme::NTypeIds::Bool> { static constexpr bool Default = false; };

        using TKey = TableKey<ReplicationId, Id>;
        using TColumns = TableColumns<ReplicationId, Id, SrcPath, DstPath, SrcIdentity, State, TargetId, MissingCount, Issue,
            NotReplicatedIndexes, Kind, PartitionCount, RetryAfter, RetryDelay, RemovalRetryAfter, RemovalRetryDelay,
            RemovalAttemptDelayed, NotReplicatedReasons>;
    };

    struct SchemaSync: Table<13> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct Version: Column<2, NScheme::NTypeIds::Uint64> {}; // absent = unknown
        struct LastRoundTime: Column<3, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };
        struct LastWalkTime: Column<4, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; };
        struct InitialRoundDone: Column<5, NScheme::NTypeIds::Bool> { static constexpr bool Default = false; };
        struct RoundIssue: Column<6, NScheme::NTypeIds::Utf8> {};
        struct NextObjectId: Column<7, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 1; };
        struct SourceDatabaseIdentity: Column<8, NScheme::NTypeIds::Utf8> {}; // absent = not seen yet
        struct SourceRootIdentities: Column<9, NScheme::NTypeIds::Utf8> {}; // "<root>=<identity>" lines; absent = none
        struct NotReplicated: Column<10, NScheme::NTypeIds::String> {}; // the last walk's, a serialized TSchemaSyncState
        struct NotReplicatedCount: Column<11, NScheme::NTypeIds::Uint64> { static constexpr ui64 Default = 0; }; // size of NotReplicated, kept for rollback

        using TKey = TableKey<ReplicationId>;
<<<<<<< HEAD
        using TColumns = TableColumns<ReplicationId, Version, LastRoundTime, LastWalkTime, InitialRoundDone, RoundIssue, NextObjectId>;
>>>>>>> 7c5ddc215ae (feat: follow the row tables under a directory in async replication schema sync (#61977))
=======
        using TColumns = TableColumns<ReplicationId, Version, LastRoundTime, LastWalkTime, InitialRoundDone, RoundIssue, NextObjectId,
            SourceDatabaseIdentity, SourceRootIdentities, NotReplicated, NotReplicatedCount>;
    };

    struct ChecksumResults: Table<14> {
        struct ReplicationId: Column<1, NScheme::NTypeIds::Uint64> {};
        struct TargetId: Column<2, NScheme::NTypeIds::Uint64> {};
        struct SourceStep: Column<3, NScheme::NTypeIds::Uint64> {};
        struct SourceTxId: Column<4, NScheme::NTypeIds::Uint64> {};
        // The attempt and the retained result expire independently.
        struct Result: Column<5, NScheme::NTypeIds::String> {};
        struct ReplicaChecksumTable: Column<6, NScheme::NTypeIds::String> {};

        using TKey = TableKey<ReplicationId, TargetId, SourceStep, SourceTxId>;
        using TColumns = TableColumns<ReplicationId, TargetId, SourceStep, SourceTxId, Result, ReplicaChecksumTable>;
>>>>>>> bee8a9dda46 (feat: schema sync degradation counters and describe warning (#63169))
    };

    using TTables = SchemaTables<
        SysParams,
        Replications,
        Targets,
        SrcStreams,
        TxIds,
        Workers,
        SchemaBarrierWorkers,
        IndexBuildWorkers,
        ProcessedSourceOffsets,
        CompletedSplitMergeWorkers,
<<<<<<< HEAD
        ChecksumResults
=======
        SchemaObjects,
        SchemaSync
>>>>>>> 7c5ddc215ae (feat: follow the row tables under a directory in async replication schema sync (#61977))
    >;

}; // TControllerSchema

// Fills the reasons of the decoded names from the aligned reasons column; an older row has none.
TVector<TNotReplicatedObject> MergeNotReplicatedReasons(
    TVector<TNotReplicatedObject> names, const TVector<TNotReplicatedObject>& reasons);

}

namespace NKikimr::NIceDb {

template <typename TColumn>
struct TConvertValue<TColumn, TRawTypeValue, TVector<NReplication::NController::TNotReplicatedObject>> {
    TString Storage;
    TTypeValue Value;

    TConvertValue(const TVector<NReplication::NController::TNotReplicatedObject>& entries)
        : Storage(TColumn::Encode(entries))
        , Value(Storage, TColumn::ColumnType)
    {}

    operator const TRawTypeValue&() const {
        return Value;
    }
};

template <typename TColumn>
struct TConvertValue<TColumn, TVector<NReplication::NController::TNotReplicatedObject>, TRawTypeValue> {
    TVector<NReplication::NController::TNotReplicatedObject> Value;

    TConvertValue(const TRawTypeValue& value)
        : Value(TColumn::Decode(TStringBuf(static_cast<const char*>(value.Data()), value.Size())))
    {}

    operator const TVector<NReplication::NController::TNotReplicatedObject>&() const {
        return Value;
    }
};

}
