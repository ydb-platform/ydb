#include "shard_writer.h"
#include "common/error_codes.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tablet/tablet_pipe_client_cache.h>
#include <ydb/core/tx/columnshard/flow_control_manager/flow_control_manager_events.h>
#include <ydb/core/tx/columnshard/flow_control_manager/flow_control_manager_service.h>

#include <ydb/library/aclib/user_context.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::LONG_TX_SERVICE

namespace NKikimr::NEvWrite {

namespace {

using NColumnShard::NFlowControl::EWriteOutcome;
using NColumnShard::NFlowControl::TFlowControlManagerServiceOperator;

// A shard that never answered tells us nothing: reporting that as a clean write would let a shard
// which has stopped responding complete FCM cohorts and push the drain rate up.
EWriteOutcome ClassifyWriteOutcome(bool wasEverOverloaded, ui32 lastResultNodeId) {
    if (wasEverOverloaded) {
        return EWriteOutcome::Overloaded;
    }
    // LastResultNodeId is set on every TEvWriteResult before its status is looked at, so zero here
    // means no reply ever arrived: a timeout or a broken pipe.
    return lastResultNodeId ? EWriteOutcome::Ok : EWriteOutcome::Unknown;
}

}   // namespace

    TWritersController::TWritersController(const ui32 writesCount, const NActors::TActorIdentity& longTxActorId, const NLongTxService::TLongTxId& longTxId,
                                          std::shared_ptr<TCSUploadCounters> counters)
        : WritesCount(writesCount)
        , LongTxActorId(longTxActorId)
        , LongTxId(longTxId)
        , Counters(counters)
    {
        Y_ABORT_UNLESS(writesCount);
        Y_ABORT_UNLESS(counters);
        WriteIds.resize(WritesCount.Val());
    }

    void TWritersController::OnSuccess(const ui64 shardId, const ui64 writeId, const ui32 writePartId) {
        WriteIds[WritesIndex.Inc() - 1] = TWriteIdForShard(shardId, writeId, writePartId);
        Counters->OnCSReply(TMonotonic::Now() - StartInstant);
        if (!WritesCount.Dec()) {
            SendReply();
        }
    }

    void TWritersController::OnFail(const Ydb::StatusIds::StatusCode code, const TString& message) {
        OnFail(code, NYql::TIssue(message));
    }

    NO_SANITIZE_THREAD
    void TWritersController::OnFail(const Ydb::StatusIds::StatusCode code, NYql::TIssue issue) {
        Counters->OnCSFailed(code);
        FailsCount.Inc();
        if (AtomicCas(&HasCodeFail, 1, 0)) {
            YDB_LOG_VERIFY(!Code);
            Issues.AddIssue(std::move(issue));
            Code = code;
        }
        if (!WritesCount.Dec()) {
            SendReply();
        }
    }

    TDuration TShardWriter::OverloadTimeout() noexcept {
        ui32 overloadedDelayMs = std::min(AppData() ? AppData()->ColumnShardConfig.GetProxyOverloadedDelayMs() : OverloadedDelayMs, ui32(TDuration::Hours(1).MilliSeconds()));
        return TDuration::MilliSeconds(overloadedDelayMs + RandomNumber<ui32>(overloadedDelayMs));
    }

    TShardWriter::TShardWriter(const ui64 shardId, const ui64 tableId, const ui64 schemaVersion, const TString& dedupId, const IShardInfo::TPtr& data,
        const NWilson::TProfileSpan& parentSpan, TWritersController::TPtr externalController, const ui32 writePartIdx,
        const std::optional<TDuration> timeout, TIntrusivePtr<NACLib::TUserContext> userCtx, const TWorkloadManagerContext& workloadManagerContext)
        : ShardId(shardId)
        , WritePartIdx(writePartIdx)
        , TableId(tableId)
        , SchemaVersion(schemaVersion)
        , DedupId(dedupId)
        , DataForShard(data)
        , ExternalController(externalController)
        , LeaderPipeCache(MakePipePerNodeCacheID(false))
        , ActorSpan(parentSpan.BuildChildrenSpan("ShardWriter"))
        , Timeout(timeout)
        , RetryBySubscription(AppData()->FeatureFlags.GetEnableCsOverloadsSubscriptionRetries())
        , UserCtx(userCtx)
        , WorkloadManagerContext(workloadManagerContext) {
    }

    void TShardWriter::SendWriteRequest() {
        auto ev = MakeHolder<NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        if (UserCtx != nullptr) {
            UserCtx->SerializeToEvent(ev->Record);
        }

        WorkloadManagerContext.ApplyToShardRequest(ev->Record);
        DataForShard->Serialize(*ev, TableId, SchemaVersion);
        if (Timeout) {
            ev->Record.SetTimeoutSeconds(Timeout->Seconds());
        }
        if (RetryBySubscription) {
            ev->Record.SetOverloadSubscribe(++LastOverloadSeqNo);
        }
        YDB_LOG_DEBUG("Send shard write", {"shardId", ShardId}, {"longTxId", ExternalController->GetLongTxId().ToString()},
            {"numRetries", NumRetries}, {"timeoutSeconds", Timeout ? Timeout->Seconds() : 0},
            {"elapsedMs", (TMonotonic::Now() - StartInstant).MilliSeconds()}, {"overloadSeqNo", LastOverloadSeqNo});
        SendToTablet(std::move(ev));
    }

    void TShardWriter::Bootstrap() {
        SendWriteRequest();
        if (Timeout) {
            Schedule(*Timeout, new TEvents::TEvWakeup(1));
        }
        Become(&TShardWriter::StateMain);
    }

    void TShardWriter::Handle(NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
        const auto* msg = ev->Get();
        Y_ABORT_UNLESS(msg->Record.GetOrigin() == ShardId);

        ReportTabletLocationToFlowControl(ShardId, ev->Sender.NodeId());
        LastResultNodeId = ev->Sender.NodeId();

        const auto ydbStatus = msg->GetStatus();
        YDB_LOG_DEBUG("Shard write result", {"shardId", ShardId}, {"longTxId", ExternalController->GetLongTxId().ToString()},
            {"status", static_cast<ui32>(ydbStatus)}, {"resultNodeId", ev->Sender.NodeId()}, {"numRetries", NumRetries},
            {"elapsedMs", (TMonotonic::Now() - StartInstant).MilliSeconds()});
        if (ydbStatus == NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED) {
            // Sticky, even when a retry later succeeds: FCM must see that the shard pushed back.
            WasEverOverloaded = true;
            if (RetryBySubscription) {
                if (msg->Record.HasOverloadSubscribed() && msg->Record.GetOverloadSubscribed() == LastOverloadSeqNo && !IsMaxRetriesReached()) {
                    return;
                }
            } else if (RetryWriteRequest(true)) {
                return;
            }
        }

        LastOverloadSeqNo = 0;

        auto gPassAway = PassAwayGuard();
        if (ydbStatus != NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED) {
            const auto statusInfo = NErrorCodes::TOperator::GetStatusInfo(ydbStatus).DetachResult();
            if (ydbStatus == NKikimrDataEvents::TEvWriteResult::STATUS_DATABASE_DISK_SPACE_QUOTA_EXCEEDED ||
                ydbStatus == NKikimrDataEvents::TEvWriteResult::STATUS_DATABASE_STORAGE_SPACE_EXHAUSTED) {
                NYql::TIssue issue(TStringBuilder() << "Cannot write data into shard " << ShardId << " in longTx "
                    << ExternalController->GetLongTxId().ToString() << ". " << statusInfo.GetIssueGeneralText());
                NYql::SetIssueCode(statusInfo.GetIssueCode(), issue);
                for (const auto& detail : msg->Record.GetIssues()) {
                    issue.AddSubIssue(MakeIntrusive<NYql::TIssue>(NYql::IssueFromMessage(detail)));
                }
                ExternalController->OnFail(statusInfo.GetYdbStatusCode(), std::move(issue));
                return;
            }
            const auto issues = msg->Record.GetIssues();
            const TString issueString = issues.empty() ? "unspecified error" : issues[0].message();
            ExternalController->OnFail(statusInfo.GetYdbStatusCode(),
                TStringBuilder() << "Cannot write data into shard(" << statusInfo.GetIssueGeneralText() << ": " << issueString << ") " << ShardId
                                 << " in longTx " << ExternalController->GetLongTxId().ToString());
            return;
        }

        ExternalController->OnSuccess(ShardId, 0, WritePartIdx);
    }

    void TShardWriter::Handle(TEvColumnShard::TEvOverloadReady::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG("Shard overload ready", {"shardId", ShardId}, {"longTxId", ExternalController->GetLongTxId().ToString()},
            {"seqNo", record.GetSeqNo()}, {"numRetries", NumRetries}, {"elapsedMs", (TMonotonic::Now() - StartInstant).MilliSeconds()});

        YDB_LOG_VERIFY(RetryBySubscription);
        YDB_LOG_VERIFY(record.GetSeqNo() <= LastOverloadSeqNo,
            {"eventSeqNo", record.GetSeqNo()},
            {"lastOverloadSeqNo", LastOverloadSeqNo});
        YDB_LOG_VERIFY(record.GetTabletID() == ShardId,
            {"evTabletId", record.GetTabletID()},
            {"shardId", ShardId});
        if (record.GetSeqNo() != LastOverloadSeqNo) {
            return;
        }

        if (!RetryWriteRequest(false)) {
            auto gPassAway = PassAwayGuard();
            const TString errMsg = TStringBuilder() << "Shard " << ShardId << " is still overloaded after " << NumRetries << " retries";
            ExternalController->OnFail(Ydb::StatusIds::OVERLOADED, errMsg);
            ExternalController->GetCounters()->OnRetryBySubscribeOnOverloadLimitExceeded();
            LastOverloadSeqNo = 0;
        } else {
            ExternalController->GetCounters()->OnRetryBySubscribeOnOverload();
        }
    }

    void TShardWriter::Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        NWilson::TProfileSpan pSpan(0, ActorSpan.GetTraceId(), "DeliveryProblem");
        const auto* msg = ev->Get();
        Y_ABORT_UNLESS(msg->TabletId == ShardId);
        YDB_LOG_NOTICE("Shard write delivery problem", {"shardId", ShardId}, {"longTxId", ExternalController->GetLongTxId().ToString()},
            {"notDelivered", msg->NotDelivered}, {"numRetries", NumRetries}, {"elapsedMs", (TMonotonic::Now() - StartInstant).MilliSeconds()});

        ReportTabletLocationInvalidatedToFlowControl(ShardId);

        if (RetryWriteRequest(true)) {
            return;
        }

        auto gPassAway = PassAwayGuard();

        const TString errMsg = TStringBuilder() << "Shard " << ShardId << " is not available after " << NumRetries << " retries";
        if (msg->NotDelivered) {
            ExternalController->OnFail(Ydb::StatusIds::UNAVAILABLE, errMsg);
        } else {
            ExternalController->OnFail(Ydb::StatusIds::UNDETERMINED, errMsg);
        }

        LastOverloadSeqNo = 0;
    }

    void TShardWriter::Handle(NActors::TEvents::TEvWakeup::TPtr& ev) {
        YDB_LOG_NOTICE("Shard writer wakeup", {"shardId", ShardId}, {"longTxId", ExternalController->GetLongTxId().ToString()},
            {"tag", ev->Get()->Tag}, {"numRetries", NumRetries}, {"elapsedMs", (TMonotonic::Now() - StartInstant).MilliSeconds()});
        if (ev->Get()->Tag) {
            auto gPassAway = PassAwayGuard();
            ExternalController->OnFail(Ydb::StatusIds::TIMEOUT, TStringBuilder()
                                                                    << "Cannot write data (TIMEOUT) into shard " << ShardId << " in longTx "
                                                                    << ExternalController->GetLongTxId().ToString());
            ExternalController->GetCounters()->OnGlobalTimeout();
        } else {
            ExternalController->GetCounters()->OnRetryTimeout();
            RetryWriteRequest(false);
        }
    }

    bool TShardWriter::RetryWriteRequest(const bool delayed) {
        YDB_LOG_DEBUG("Retry shard write", {"shardId", ShardId}, {"longTxId", ExternalController->GetLongTxId().ToString()},
            {"delayed", delayed}, {"numRetries", NumRetries}, {"elapsedMs", (TMonotonic::Now() - StartInstant).MilliSeconds()});
        if (IsMaxRetriesReached()) {
            return false;
        }
        if (delayed) {
            Schedule(OverloadTimeout(), new TEvents::TEvWakeup(0));
        } else {
            ++NumRetries;
            SendWriteRequest();
        }
        return true;
    }

    bool TShardWriter::IsMaxRetriesReached() const {
        return NumRetries >= GetMaxRetriesPerShard();
    }

    ui32 TShardWriter::GetMaxRetriesPerShard() const {
        return AppData() ? AppData()->ColumnShardConfig.GetProxyMaxRetriesPerShard() : MaxRetriesPerShard;
    }

    void TShardWriter::PassAway() {
        // Single terminal point for every path (success, fail, timeout, delivery problem),
        // so the FCM outcome is reported exactly once per shard write.
        ReportWriteOutcomeToFlowControl();

        if (RetryBySubscription && LastOverloadSeqNo) {
            SendToTablet(MakeHolder<TEvColumnShard::TEvOverloadUnsubscribe>(LastOverloadSeqNo));
            LastOverloadSeqNo = 0;
        }

        Send(LeaderPipeCache, new TEvPipeCache::TEvUnlink(0));

        TBase::PassAway();
    }

    void TShardWriter::ReportTabletLocationToFlowControl(ui64 tabletId, ui32 nodeId) {
        if (!TFlowControlManagerServiceOperator::IsEnabled()) {
            return;
        }
        Send(TFlowControlManagerServiceOperator::MakeServiceId(SelfId().NodeId()),
            new NColumnShard::NFlowControl::TEvTabletLocationUpdated(tabletId, nodeId));
    }

    void TShardWriter::ReportTabletLocationInvalidatedToFlowControl(ui64 tabletId) {
        if (!TFlowControlManagerServiceOperator::IsEnabled()) {
            return;
        }
        Send(TFlowControlManagerServiceOperator::MakeServiceId(SelfId().NodeId()),
            new NColumnShard::NFlowControl::TEvTabletLocationInvalidated(tabletId));
    }

    void TShardWriter::ReportWriteOutcomeToFlowControl() {
        if (!TFlowControlManagerServiceOperator::IsEnabled() || WriteOutcomeReported) {
            return;
        }
        WriteOutcomeReported = true;
        Send(TFlowControlManagerServiceOperator::MakeServiceId(SelfId().NodeId()),
            new NColumnShard::NFlowControl::TEvWriteOutcome(
                ShardId, LastResultNodeId, ClassifyWriteOutcome(WasEverOverloaded, LastResultNodeId), NumRetries));
    }
}
