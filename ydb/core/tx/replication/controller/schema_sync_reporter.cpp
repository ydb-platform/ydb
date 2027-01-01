#include "logging.h"
#include "schema_sync_reporter.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

class TReplicationSettingsReporter: public TActorBootstrapped<TReplicationSettingsReporter> {
    void AllocateTxId() {
        TxId = 0;
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateAllocateTxId);
    }

    STATEFN(StateAllocateTxId) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateAllocateTxId"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        TxId = ev->Get()->TxId;
        PipeCache = ev->Get()->Services.LeaderPipeCache;
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvDescribeScheme(PathId), SchemeShardId, true));
        Become(&TThis::StateDescribe);
    }

    STATEFN(StateDescribe) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribe"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& record = ev->Get()->GetRecord();
        if (record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist) {
            return Finish();
        } else if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return Retry();
        }

        const auto& desc = record.GetPathDescription();
        const auto& replication = desc.GetReplicationDescription();
        if (ChangefeedRevision) {
            if (!replication.GetManagesChangefeeds()
                || replication.GetState().HasDone()
                || replication.GetChangefeedDiscoveryRevision() >= ChangefeedRevision)
            {
                return Finish();
            }
        } else if (!replication.GetConfig().GetSchemaSync().GetEnabled()) {
            return Finish();
        }

        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, SchemeShardId);
        auto& tx = *request->Record.AddTransaction();
        tx.SetInternal(true);
        tx.SetWorkingDir(TString(ExtractParent(record.GetPath())));
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterReplication);
        auto& alter = *tx.MutableAlterReplication();
        alter.SetName(desc.GetSelf().GetName());
        PathId.ToProto(alter.MutablePathId());
        if (ChangefeedRevision) {
            alter.SetManagesChangefeeds(false);
            alter.SetChangefeedDiscoveryRevision(ChangefeedRevision);
        } else {
            alter.MutableConfig()->MutableSchemaSync()->SetEnabled(false);
        }

        auto& condition = *tx.AddApplyIf();
        condition.SetPathId(PathId.LocalPathId);
        condition.SetPathVersion(desc.GetSelf().GetPathVersion());

        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SchemeShardId, true));
        Become(&TThis::StateAlter);
    }

    STATEFN(StateAlter) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateAlter"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        const auto& record = ev->Get()->Record;
        if (record.GetTxId() != TxId) {
            return;
        }

        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
        case NKikimrScheme::StatusSuccess:
        case NKikimrScheme::StatusPathDoesNotExist:
            return Finish();
        case NKikimrScheme::StatusPreconditionFailed:
        case NKikimrScheme::StatusMultipleModifications:
        case NKikimrScheme::StatusResourceExhausted:
        case NKikimrScheme::StatusNotAvailable:
            return Retry();
        default:
            YDB_LOG_ERROR("Error",
                {"status", record.GetStatus()},
                {"reason", record.GetReason()});
            return PassAway();
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        if (SchemeShardId == ev->Get()->TabletId) {
            Retry();
        }
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(SchemeShardId));
        }
        TActorBootstrapped<TReplicationSettingsReporter>::PassAway();
    }

    void Finish() {
        YDB_LOG_INFO("Replication settings synchronized");
        PassAway();
    }

    void Retry() {
        YDB_LOG_DEBUG("Retry");
        Schedule(RetryInterval, NActors::NewEvent<TEvents::TEvWakeup>());
        Become(&TThis::StateRetry);
    }

    STATEFN(StateRetry) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvWakeup, AllocateTxId);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_ALTERER;
    }

    explicit TReplicationSettingsReporter(ui64 rid, ui64 schemeShardId, const TPathId& pathId, ui64 changefeedRevision)
        : SchemeShardId(schemeShardId)
        , PathId(pathId)
        , ChangefeedRevision(changefeedRevision)
        , LogPrefix(CreateActorLogPrefix("ReplicationSettingsReporter", rid))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        AllocateTxId();
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const ui64 SchemeShardId;
    const TPathId PathId;
    const ui64 ChangefeedRevision;
    NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 TxId = 0;
    TActorId PipeCache;
    static constexpr auto RetryInterval = TDuration::Seconds(10);

}; // TReplicationSettingsReporter

IActor* CreateSchemaSyncFallbackReporter(ui64 rid, ui64 schemeShardId, const TPathId& pathId) {
    return new TReplicationSettingsReporter(rid, schemeShardId, pathId, 0);
}

IActor* CreateChangefeedCleanupReporter(ui64 rid, const TPathId& pathId, ui64 revision) {
    return new TReplicationSettingsReporter(rid, pathId.OwnerId, pathId, revision);
}

}
