#pragma once

#include "bootstrap_storage.h"
#include "replication.h"
#include "schema_sync.h"

#include <ydb/core/base/defs.h>
#include <ydb/core/base/events.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/replication/common/worker_id.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>

#include <memory>
#include <optional>
#include <variant>
#include <vector>

namespace NKikimrReplicationController {
    class TCdcTarget;
}

namespace NKikimr::NReplication::NController {

struct TEvPrivate {
    enum EEv {
        EvDiscoveryTargetsResult = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
        EvAssignStreamName,
        EvCreateStreamResult,
        EvCreateDstResult,
        EvDropStreamResult,
        EvDropDstResult,
        EvDropReplication,
        EvUpdateTenantNodes,
        EvProcessQueues,
        EvResolveSecretResult,
        EvResolveResourceIdResult,
        EvAlterDstResult,
        EvSchemaChangeDstAlterResult,
        EvSchemaChangeDstAlterTxId,
        EvSchemaChangeDstAlterTxIdSaved,
        EvRemoveWorker,
        EvCompleteWorkerSet,
        EvResumeDeferredAlter,
        EvDescribeTargetsResult,
        EvRequestCreateStream,
        EvAllowCreateStream,
        EvRequestDropStream,
        EvAllowDropStream,
        EvRestoreSession,
        EvBootPersistedWorkers,
        EvUpdateYdbProxy,
        EvCancelCreateStream,
        EvCancelDropStream,
        EvExpireWorkerLag,
        EvRetryCommit,
        EvSchemaRoundResult,
        EvRunSchemaSyncRound,
        EvJoinTargetDescriber,
        EvResolveSecretsResult,
        EvResolveBootstrapStorageResult,
        EvBootstrapMarkerVerified,
        EvBootstrapProgress,
        EvStopBootstrap,
        EvBootstrapReleased,

        EvEnd,
    };

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE)");

    struct TEvDiscoveryTargetsResult: public TEventLocal<TEvDiscoveryTargetsResult, EvDiscoveryTargetsResult> {
        struct TAddEntry {
            TReplication::ETargetKind Kind;
            TReplication::ITarget::IConfig::TPtr Config;
            std::vector<NYdb::NTable::TChangefeedDescription> CdcStreams;

            explicit TAddEntry(TReplication::ETargetKind kind, const TReplication::ITarget::IConfig::TPtr& config);
        };

        struct TFailedEntry {
            TString SrcPath;
            NYdb::TStatus Error;

            explicit TFailedEntry(const TString& srcPath, const NYdb::TStatus& error);
        };

        const ui64 ReplicationId;
        TVector<TAddEntry> ToAdd;
        TVector<ui64> ToDelete;
        TVector<TFailedEntry> Failed;

        explicit TEvDiscoveryTargetsResult(ui64 rid, TVector<TAddEntry>&& toAdd, TVector<ui64>&& toDel);
        explicit TEvDiscoveryTargetsResult(ui64 rid, TVector<TFailedEntry>&& failed);
        TString ToString() const override;

        bool IsSuccess() const;
    };

    struct TEvAssignStreamName: public TEventLocal<TEvAssignStreamName, EvAssignStreamName> {
        const ui64 ReplicationId;
        const ui64 TargetId;

        explicit TEvAssignStreamName(ui64 rid, ui64 tid);
        TString ToString() const override;
    };

    template <typename TDerived, ui32 EventType>
    struct TGenericYdbProxyResult: public TEventLocal<TDerived, EventType> {
        using TBase = TGenericYdbProxyResult<TDerived, EventType>;

        const ui64 ReplicationId;
        const ui64 TargetId;
        const NYdb::TStatus Status;

        explicit TGenericYdbProxyResult(ui64 rid, ui64 tid, NYdb::TStatus&& status)
            : ReplicationId(rid)
            , TargetId(tid)
            , Status(std::move(status))
        {
        }

        TString ToString() const override {
            return TStringBuilder() << this->ToStringHeader() << " {"
                << " ReplicationId: " << ReplicationId
                << " TargetId: " << TargetId
                << " Status: " << Status.GetStatus()
                << " Issues: " << Status.GetIssues().ToOneLineString()
            << " }";
        }

        bool IsSuccess() const {
            return Status.IsSuccess();
        }
    };

    struct TEvCreateStreamResult: public TGenericYdbProxyResult<TEvCreateStreamResult, EvCreateStreamResult> {
        using TBase::TBase;
        bool SchemaChanges = false;
    };

    struct TEvDropStreamResult: public TGenericYdbProxyResult<TEvDropStreamResult, EvDropStreamResult> {
        using TBase::TBase;
    };

    template <typename TDerived, ui32 EventType>
    struct TGenericSchemeResult: public TEventLocal<TDerived, EventType> {
        using TBase = TGenericSchemeResult<TDerived, EventType>;

        const ui64 ReplicationId;
        const ui64 TargetId;
        const NKikimrScheme::EStatus Status;
        const TString Error;

        explicit TGenericSchemeResult(ui64 rid, ui64 tid, NKikimrScheme::EStatus status, const TString& error = {})
            : ReplicationId(rid)
            , TargetId(tid)
            , Status(status)
            , Error(error)
        {
        }

        TString ToStringBody() const {
            return TStringBuilder()
                << " ReplicationId: " << ReplicationId
                << " TargetId: " << TargetId
                << " Status: " << NKikimrScheme::EStatus_Name(Status)
                << " Error: " << Error;
        }

        bool IsSuccess() const {
            return Status == NKikimrScheme::StatusSuccess;
        }
    };

    struct TEvCreateDstResult: public TGenericSchemeResult<TEvCreateDstResult, EvCreateDstResult> {
        const TPathId DstPathId;
        const bool WaitingImport = false;
        TVector<TNotReplicatedObject> NotReplicatedIndexes; // source indexes left out of the destination

        bool PreparingCdc = false;
        const std::unique_ptr<NKikimrReplicationController::TCdcTarget> CdcPrepared;
        const TPathId CdcStreamPathId;

        ~TEvCreateDstResult() override;

        explicit TEvCreateDstResult(ui64 rid, ui64 tid, const TPathId& dstPathId, bool waitingImport);
        explicit TEvCreateDstResult(ui64 rid, ui64 tid, std::unique_ptr<NKikimrReplicationController::TCdcTarget> prepared);
        explicit TEvCreateDstResult(ui64 rid, ui64 tid, const TPathId& topicPathId, const TPathId& streamPathId);
        explicit TEvCreateDstResult(ui64 rid, ui64 tid, NKikimrScheme::EStatus status, const TString& error,
            const TPathId& dstPathId = {}); // on error: a destination of this replication found at the path
        TString ToString() const override;
    };

    struct TEvUpdateYdbProxy: public TEventLocal<TEvUpdateYdbProxy, EvUpdateYdbProxy> {
        const TActorId YdbProxy;

        explicit TEvUpdateYdbProxy(const TActorId& ydbProxy)
            : YdbProxy(ydbProxy)
        {}
    };

    struct TEvDropDstResult: public TGenericSchemeResult<TEvDropDstResult, EvDropDstResult> {
        explicit TEvDropDstResult(ui64 rid, ui64 tid,
            NKikimrScheme::EStatus status = NKikimrScheme::StatusSuccess, const TString& error = {});
        TString ToString() const override;
    };

    struct TEvDropReplication: public TEventLocal<TEvDropReplication, EvDropReplication> {
        const ui64 ReplicationId;

        explicit TEvDropReplication(ui64 rid);
        TString ToString() const override;
    };

    struct TEvUpdateTenantNodes: public TEventLocal<TEvUpdateTenantNodes, EvUpdateTenantNodes> {
        const TString Tenant;

        explicit TEvUpdateTenantNodes(const TString& tenant);
        TString ToString() const override;
    };

    struct TEvExpireWorkerLag: public TEventLocal<TEvExpireWorkerLag, EvExpireWorkerLag> {};

    struct TEvRetryCommit: public TEventLocal<TEvRetryCommit, EvRetryCommit> {
        enum class EKind {
            Index,
            Global,
        };

        const EKind Kind;
        TEvTxUserProxy::TEvProposeTransactionStatus::TPtr Status;

        explicit TEvRetryCommit(EKind kind, TEvTxUserProxy::TEvProposeTransactionStatus::TPtr status)
            : Kind(kind)
            , Status(std::move(status))
        {
        }
    };

    struct TEvProcessQueues: public TEventLocal<TEvProcessQueues, EvProcessQueues> {
    };

    struct TResolveValueResult {
        const ui64 ReplicationId;
        const TString Value;
        const bool Success;
        const TString Error;

        explicit TResolveValueResult(ui64 rid, const TString& value);
        explicit TResolveValueResult(ui64 rid, bool success, const TString& error);
        TString ToString() const;

        bool IsSuccess() const;
    };

    struct TEvResolveSecretResult
        : public TEventLocal<TEvResolveSecretResult, EvResolveSecretResult>
        , public TResolveValueResult
    {
        using TResolveValueResult::TResolveValueResult;
        TString ToString() const override;
    };

    // Values[i] belongs to the i-th requested secret name.
    struct TEvResolveSecretsResult: public TEventLocal<TEvResolveSecretsResult, EvResolveSecretsResult> {
        const ui64 ReplicationId;
        const TVector<TString> Values;
        const bool Success;
        const TString Error;

        explicit TEvResolveSecretsResult(ui64 rid, TVector<TString>&& values);
        explicit TEvResolveSecretsResult(ui64 rid, bool success, const TString& error);
        TString ToString() const override;
        bool IsSuccess() const;
    };

    struct TEvResolveBootstrapStorageResult
        : public TEventLocal<TEvResolveBootstrapStorageResult, EvResolveBootstrapStorageResult>
    {
        const ui64 ReplicationId;
        const TBootstrapStorage Storage;
        const TString AccessKeyIdSecretName;
        const TString SecretAccessKeySecretName;
        const bool Success;
        const TString Error;
        const bool LocationResolved; // Storage holds the location, possibly with an error

        explicit TEvResolveBootstrapStorageResult(ui64 rid, TBootstrapStorage&& storage,
            const TString& accessKeyIdSecretName, const TString& secretAccessKeySecretName);
        explicit TEvResolveBootstrapStorageResult(ui64 rid, const TString& error,
            const std::optional<TBootstrapStorage>& location = std::nullopt);
        TString ToString() const override;
        bool IsSuccess() const;
    };

    struct TEvBootstrapMarkerVerified
        : public TEventLocal<TEvBootstrapMarkerVerified, EvBootstrapMarkerVerified>
    {
        const ui64 ReplicationId;
        const TString Error;

        explicit TEvBootstrapMarkerVerified(ui64 rid, const TString& error = {});
        TString ToString() const override;
        bool IsSuccess() const;
    };

    // A bootstrapper reports exactly one of these when it exits.
    struct TEvBootstrapProgress: public TEventLocal<TEvBootstrapProgress, EvBootstrapProgress> {
        const ui64 ReplicationId;
        const TReplication::EBootstrapPhase Phase;
        const TString Prefix;
        const ui64 ExportId;
        const ui64 ImportId;
        const TString Error;
        const bool Released; // the operations the bootstrapper knows of are cancelled and forgotten
        const TVector<std::pair<ui64, TPathId>> Destinations; // what a failed import left at the destination paths
        const std::optional<TString> ImportOwner; // persisted before the import create is sent

        explicit TEvBootstrapProgress(ui64 rid, TReplication::EBootstrapPhase phase,
            const TString& prefix = {}, ui64 exportId = 0, ui64 importId = 0, bool released = false,
            const std::optional<TString>& importOwner = std::nullopt);
        static TEvBootstrapProgress* Failure(ui64 rid, const TString& error, bool released,
            TVector<std::pair<ui64, TPathId>>&& destinations = {});
        TString ToString() const override;

    private:
        explicit TEvBootstrapProgress(ui64 rid, const TString& error, bool released,
            TVector<std::pair<ui64, TPathId>>&& destinations);
    };

    // Asks a bootstrapper to exit once no create request is in flight.
    struct TEvStopBootstrap: public TEventLocal<TEvStopBootstrap, EvStopBootstrap> {
    };

    struct TEvBootstrapReleased: public TEventLocal<TEvBootstrapReleased, EvBootstrapReleased> {
        const ui64 ReplicationId;
        const ui64 ExportId;
        const ui64 ImportId;
        const TString Error;
        const TVector<std::pair<ui64, TPathId>> Destinations;

        explicit TEvBootstrapReleased(ui64 rid, ui64 exportId, ui64 importId, const TString& error,
            TVector<std::pair<ui64, TPathId>>&& destinations = {});
        TString ToString() const override;
    };

    struct TEvResolveResourceIdResult
        : public TEventLocal<TEvResolveResourceIdResult, EvResolveResourceIdResult>
        , public TResolveValueResult
    {
        using TResolveValueResult::TResolveValueResult;
        TString ToString() const override;
    };

    struct TEvAlterDstResult: public TGenericSchemeResult<TEvAlterDstResult, EvAlterDstResult> {
        explicit TEvAlterDstResult(ui64 rid, ui64 tid,
            NKikimrScheme::EStatus status = NKikimrScheme::StatusSuccess, const TString& error = {});
        TString ToString() const override;
    };

    struct TEvSchemaChangeDstAlterResult
        : public TGenericSchemeResult<TEvSchemaChangeDstAlterResult, EvSchemaChangeDstAlterResult>
    {
        const ui64 DstAlterTxId;
        bool StoppedBeforeTableChange = false;
        TVector<TNotReplicatedObject> NotReplicatedIndexes; // source indexes of kinds that are not followed

        explicit TEvSchemaChangeDstAlterResult(ui64 rid, ui64 tid, ui64 dstAlterTxId,
            NKikimrScheme::EStatus status = NKikimrScheme::StatusSuccess, const TString& error = {});
        TString ToString() const override;
    };

    struct TEvSchemaChangeDstAlterTxId
        : public TEventLocal<TEvSchemaChangeDstAlterTxId, EvSchemaChangeDstAlterTxId>
    {
        const ui64 ReplicationId;
        const ui64 TargetId;
        const ui64 TxId;
        ui64 ReplacedTxId = 0; // a recovered id this one supersedes
        TString BuildIndex; // sync index this id builds

        TEvSchemaChangeDstAlterTxId(ui64 rid, ui64 tid, ui64 txId);
        TString ToString() const override;
    };

    struct TEvSchemaChangeDstAlterTxIdSaved
        : public TEventLocal<TEvSchemaChangeDstAlterTxIdSaved, EvSchemaChangeDstAlterTxIdSaved>
    {
        const ui64 TxId;

        explicit TEvSchemaChangeDstAlterTxIdSaved(ui64 txId);
        TString ToString() const override;
    };

    struct TEvResumeDeferredAlter: public TEventLocal<TEvResumeDeferredAlter, EvResumeDeferredAlter> {
        const ui64 ReplicationId;

        explicit TEvResumeDeferredAlter(ui64 rid);
        TString ToString() const override;
    };

    struct TEvRunSchemaSyncRound: public TEventLocal<TEvRunSchemaSyncRound, EvRunSchemaSyncRound> {
        const ui64 ReplicationId;
        const bool Request;
        const bool HeldRecheck; // requests a round only while targets are held

        explicit TEvRunSchemaSyncRound(ui64 rid, bool request = false, bool heldRecheck = false);
        TString ToString() const override;
    };

    struct TEvRemoveWorker: public TEventLocal<TEvRemoveWorker, EvRemoveWorker> {
        const TWorkerId Id;

        explicit TEvRemoveWorker(ui64 rid, ui64 tid, ui64 wid);
        TString ToString() const override;
    };

    struct TEvCompleteWorkerSet: public TEventLocal<TEvCompleteWorkerSet, EvCompleteWorkerSet> {
        ui64 ReplicationId;
        ui64 TargetId;

        TEvCompleteWorkerSet(ui64 rid, ui64 tid);
        TString ToString() const override;
    };

    struct TEvDescribeTargetsResult: public TEventLocal<TEvDescribeTargetsResult, EvDescribeTargetsResult> {
        using TTableResult = std::optional<NYdb::NTable::TDescribeTableResult>;
        using TTopicLagMs = std::optional<ui64>;
        using TTargetResult = std::variant<TTableResult, TTopicLagMs>;
        using TResult = THashMap<ui64, TTargetResult>;

        const TActorId Sender;
        const ui64 ReplicationId;
        // Source connection revision the describer started with.
        const ui64 Revision;
        // Target the next round starts from, if it should move.
        const std::optional<ui64> Cursor;
        // Shared: expiring waiters of one describer reuse a snapshot until new stats arrive.
        const std::shared_ptr<const TResult> Result;
        // Stats collected so far for a waiter out of time; the describer keeps running.
        const bool Partial;

        explicit TEvDescribeTargetsResult(const TActorId& sender, ui64 rid, ui64 revision,
            std::optional<ui64> cursor, std::shared_ptr<const TResult> result, bool partial = false);
        TString ToString() const override;
    };

    struct TEvJoinTargetDescriber: public TEventLocal<TEvJoinTargetDescriber, EvJoinTargetDescriber> {
        const TActorId Waiter;
        const TInstant Deadline;

        explicit TEvJoinTargetDescriber(const TActorId& waiter, TInstant deadline);
    };

    struct TEvRequestCreateStream: public TEventLocal<TEvRequestCreateStream, EvRequestCreateStream> {
    };

    struct TEvAllowCreateStream: public TEventLocal<TEvAllowCreateStream, EvAllowCreateStream> {
    };

    struct TEvRequestDropStream: public TEventLocal<TEvRequestDropStream, EvRequestDropStream> {
    };

    struct TEvAllowDropStream: public TEventLocal<TEvAllowDropStream, EvAllowDropStream> {
    };

    struct TEvCancelCreateStream: public TEventLocal<TEvCancelCreateStream, EvCancelCreateStream> {
    };

    struct TEvCancelDropStream: public TEventLocal<TEvCancelDropStream, EvCancelDropStream> {
    };

    struct TEvBootPersistedWorkers: public TEventLocal<TEvBootPersistedWorkers, EvBootPersistedWorkers> {
    };

    struct TEvRestoreSession: public TEventLocal<TEvRestoreSession, EvRestoreSession> {
        const ui32 NodeId;

        explicit TEvRestoreSession(ui32 nodeId)
            : NodeId(nodeId)
        {
        }
    };

    struct TEvSchemaRoundResult: public TEventLocal<TEvSchemaRoundResult, EvSchemaRoundResult> {
        using TAddEntry = TEvDiscoveryTargetsResult::TAddEntry;

        struct TSeenObject {
            TReplication::ETargetKind Kind = TReplication::ETargetKind::Table;
            TString SrcPath;
            TString DstPath;
            TString Identity;
            bool Finished = false;
            TVector<TAddEntry> Targets; // filled only when described
            TVector<TString> Streams; // filled only when described: table changefeeds or topic consumers
            TVector<TString> Indexes; // filled only when described
            std::optional<TVector<TString>> DstIndexes; // a legacy target's destination, when described
            ui32 PartitionCount = 0; // topics only
            TString ReplicationConsumer; // topics only: the consumer marked by _ydb_replication_consumer
            TString Issue; // a known topic that can no longer be followed, or why a new object waits
            bool Undescribed = false; // Issue and PartitionCount were not checked this round
        };

        struct TGoneCheck {
            TString SrcPath;
            bool Gone = false;
        };

        const ui64 ReplicationId;
        const ui64 RoundId;
        bool Success = true;
        TString Error;
        TVector<TSeenObject> Objects;
        THashSet<TString> ListedDirs;
        TVector<TGoneCheck> Absent;
        TVector<TNotReplicatedObject> NotReplicatedObjects;
        std::optional<ui64> Version;
        bool Walked = true;
        bool RootNotDirectory = false;
        bool SourceMismatch = false; // a failure that shows another source answers: verification is revoked
        // Whether the source database's version moves for every change in the walked scope.
        bool VersionCoversScope = false;
        THashSet<ui64> LegacyReadyStreams; // unlinked targets whose stream was Ready before the round
        THashSet<TString> Indeterminate; // listed but left out undescribed: the walk says nothing about them
        TVector<ui64> ScanDone; // targets whose source changefeed finished its initial scan
        ui64 LastScanCheck = 0; // the last target checked: the next round starts after it
        TString SourceDatabaseIdentity; // empty: unknown
        TMap<TString, TString> SourceRootIdentities; // by source root, known ones only

        explicit TEvSchemaRoundResult(ui64 rid, ui64 roundId);
        explicit TEvSchemaRoundResult(ui64 rid, ui64 roundId, const TString& error);
        TString ToString() const override;
    };

}; // TEvPrivate

}
