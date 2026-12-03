#include "columnshard_impl.h"

#include "subscriber/wait_txs.h"

#include <ydb/core/base/path.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_events.h>
#include <ydb/core/protos/set_column_constraint.pb.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/scheme_cache/helpers.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>

namespace NKikimr::NColumnShard {
namespace {

class TColumnConstraintValidator: public TActorBootstrapped<TColumnConstraintValidator> {
    const TActorId Shard;
    const TActorId ReplyTo;
    const ui64 Cookie;
    const ui64 OperationId;
    const ui64 TabletId;
    const TTableId TableId;
    NKqp::TSnapshotHandle SnapshotHandle;
    std::unique_ptr<TEvDataShard::TEvKqpScan> Request;
    TActorId Scanner;

    void Finish(bool valid, NKikimrSetColumnConstraint::EValidateStatus status = NKikimrSetColumnConstraint::DONE, const TString& error = {}) {
        auto response = std::make_unique<TEvColumnShard::TEvValidateRowConditionResponse>();
        auto& record = response->Record;
        record.SetId(OperationId);
        record.SetTabletId(TabletId);
        record.SetStatus(status);
        record.SetIsValid(valid);
        if (error) {
            record.AddIssues()->set_message(error);
        } else if (!valid) {
            record.AddIssues()->set_message("Constraint violation: NULL value found.");
        }

        Send(ReplyTo, response.release(), 0, Cookie);
        PassAway();
    }

    void Ack() {
        Send(Scanner, new NKqp::TEvKqpCompute::TEvScanDataAck(1024 * 1024, 0, 1));
    }

    void Navigate(const TTableId& id) {
        using namespace NSchemeCache;
        auto request = MakeHolder<TSchemeCacheNavigate>();
        auto& entry = request->ResultSet.emplace_back(TSchemeCacheHelpers::MakeNavigateEntry(id, TSchemeCacheNavigate::OpPath));
        entry.RedirectRequired = false;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()), IEventHandle::FlagTrackDelivery);
    }

    void Start() {
        Navigate(TableId);
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& entry = ev->Get()->Request->ResultSet.at(0);
        if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
            Finish(false, NKikimrSetColumnConstraint::UNAVAILABLE,
                TStringBuilder() << "Cannot resolve the database for column constraint validation: " << entry.ToString());
            return;
        }

        if (entry.TableId.PathId == TableId.PathId) {
            if (!entry.DomainInfo) {
                Finish(false, NKikimrSetColumnConstraint::BAD_REQUEST, "Column table has no domain information");
                return;
            }

            Navigate(entry.DomainInfo->DomainKey);
            return;
        }

        Send(NLongTxService::MakeLongTxServiceID(SelfId().NodeId()),
            new NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot(CanonizePath(entry.Path), { TableId }),
            IEventHandle::FlagTrackDelivery);
    }

    void Handle(NLongTxService::TEvLongTxService::TEvAcquireReadSnapshotResult::TPtr& ev) {
        auto& result = *ev->Get();
        if (result.Status != Ydb::StatusIds::SUCCESS) {
            const auto status =
                result.Status == Ydb::StatusIds::UNAVAILABLE ? NKikimrSetColumnConstraint::UNAVAILABLE : NKikimrSetColumnConstraint::BAD_REQUEST;
            Finish(
                false, status, TStringBuilder() << "Cannot acquire column constraint validation snapshot: " << result.Issues.ToOneLineString());
            return;
        }

        SnapshotHandle = std::move(result.SnapshotHandle);
        auto* snapshot = Request->Record.MutableSnapshot();
        snapshot->SetStep(result.Snapshot.Step);
        snapshot->SetTxId(result.Snapshot.TxId);
        Send(Shard, Request.release());
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot::EventType) {
            Finish(false, NKikimrSetColumnConstraint::UNAVAILABLE, "Cannot acquire column constraint validation snapshot: service unavailable");
        } else if (ev->Get()->SourceType == TEvTxProxySchemeCache::TEvNavigateKeySet::EventType) {
            Finish(false, NKikimrSetColumnConstraint::UNAVAILABLE, "Cannot resolve the database: scheme cache unavailable");
        }
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanInitActor::TPtr& ev) {
        Scanner = ActorIdFromProto(ev->Get()->Record.GetScanActorId());
        Ack();
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanData::TPtr& ev) {
        if (const auto& batch = ev->Get()->ArrowBatch) {
            for (const auto& column : batch->columns()) {
                if (column->null_count()) {
                    Finish(false);
                    return;
                }
            }
        }

        if (ev->Get()->Finished) {
            Scanner = {};
            Finish(true);
        } else {
            Ack();
        }
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanError::TPtr& ev) {
        Finish(false, NKikimrSetColumnConstraint::BAD_REQUEST,
            TStringBuilder() << "Column constraint scan failed: " << ev->Get()->Record.ShortDebugString());
    }

    void PassAway() override {
        if (Scanner) {
            Send(Scanner, new TEvents::TEvPoison);
        }

        Send(Shard, new TEvPrivate::TEvColumnConstraintValidationFinished(OperationId));
        TActorBootstrapped::PassAway();
    }

public:
    TColumnConstraintValidator(TActorId shard, TActorId replyTo, ui64 cookie, ui64 operationId, ui64 tabletId, TTableId tableId,
        std::unique_ptr<TEvDataShard::TEvKqpScan> request)
        : Shard(shard)
        , ReplyTo(replyTo)
        , Cookie(cookie)
        , OperationId(operationId)
        , TabletId(tabletId)
        , TableId(tableId)
        , Request(std::move(request))
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvWakeup::EventType, Start);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(NLongTxService::TEvLongTxService::TEvAcquireReadSnapshotResult, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(NKqp::TEvKqpCompute::TEvScanInitActor, Handle);
            hFunc(NKqp::TEvKqpCompute::TEvScanData, Handle);
            hFunc(NKqp::TEvKqpCompute::TEvScanError, Handle);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }
};

}   // namespace

void TColumnShard::TColumnConstraintValidation::Stop(TColumnShard& shard) const {
    if (auto waiter = WriteWaiter.lock()) {
        shard.Subscribers->UnregisterSubscriber(waiter);
    }

    if (ActorId) {
        shard.Send(ActorId, new TEvents::TEvPoisonPill);
    }
}

void TColumnShard::Handle(TEvColumnShard::TEvValidateRowConditionRequest::TPtr& ev, const TActorContext& ctx) {
    const auto& request = ev->Get()->Record;
    const auto pathId = TSchemeShardLocalPathId::FromRawValue(request.GetPathId());
    const auto internalPathId = TablesManager.ResolveInternalPathId(pathId, false);
    const auto fail = [&](const TString& error) {
        auto response = std::make_unique<TEvColumnShard::TEvValidateRowConditionResponse>();
        response->Record.SetId(request.GetId());
        response->Record.SetTabletId(TabletID());
        response->Record.SetStatus(NKikimrSetColumnConstraint::BAD_REQUEST);
        response->Record.AddIssues()->set_message(error);
        ctx.Send(ev->Sender, response.release(), 0, ev->Cookie);
    };

    if (request.GetOwnerId() != CurrentSchemeShardId || request.GetTabletId() != TabletID() || !internalPathId ||
        !TablesManager.GetPrimaryIndex() || !request.NotNullColumnsSize()) {
        fail("Invalid column constraint validation request");
        return;
    }

    const auto schema = TablesManager.GetPrimaryIndex()->GetVersionedIndex().GetLastSchema();
    auto scan = std::make_unique<TEvDataShard::TEvKqpScan>();
    for (const auto& name : request.GetNotNullColumns()) {
        const auto columnIndex = schema->GetIndexInfo().GetColumnIndexOptional(name);
        if (!columnIndex || !schema->GetIndexInfo().GetColumnFeaturesVerifiedByIndex(*columnIndex).GetIsSetNotNullInProgress()) {
            fail("Column constraint write barrier is not installed");
            return;
        }

        scan->Record.AddColumnTags(schema->GetIndexInfo().GetColumnIdByIndexVerified(*columnIndex));
    }

    const auto seqNo = std::make_pair(request.GetSeqNoGeneration(), request.GetSeqNoRound());
    auto [it, inserted] = ColumnConstraintValidators.try_emplace(request.GetId(), TColumnConstraintValidation{ pathId, seqNo, {}, {} });
    auto& validation = it->second;
    if (!inserted) {
        if (seqNo <= validation.SeqNo) {
            return;
        }

        validation.Stop(*this);
        validation = { pathId, seqNo, {}, {} };
    }

    // The scan must apply MVCC and deletions before checking NULL values.
    scan->Record.SetLocalPathId(request.GetPathId());
    scan->Record.SetTxId(request.GetId());
    scan->Record.SetDataFormat(NKikimrDataEvents::FORMAT_ARROW);

    validation.ActorId = ctx.Register(new TColumnConstraintValidator(
        SelfId(), ev->Sender, ev->Cookie, request.GetId(), TabletID(), TTableId(request.GetOwnerId(), request.GetPathId()), std::move(scan)));
    const auto startScan = [actorId = validation.ActorId](TColumnShard& shard) {
        shard.Send(actorId, new TEvents::TEvWakeup);
    };

    auto writes = OperationsManager->GetWriteOperationIdsBeforeSchema(*internalPathId, schema->GetVersion());
    if (writes.empty()) {
        startScan(*this);
    } else {
        auto waiter = std::make_shared<NSubscriber::TWaitTxs<NSubscriber::TEventWriteOperationCompleted>>(std::move(writes), startScan);
        validation.WriteWaiter = waiter;
        Subscribers->RegisterSubscriber(waiter);
    }
}

void TColumnShard::Handle(TEvPrivate::TEvColumnConstraintValidationFinished::TPtr& ev, const TActorContext&) {
    const auto it = ColumnConstraintValidators.find(ev->Get()->OperationId);
    if (it != ColumnConstraintValidators.end() && it->second.ActorId == ev->Sender) {
        it->second.ActorId = {};
        // Keep the attempt fence until the final ALTER removes the write barrier.
    }
}

}   // namespace NKikimr::NColumnShard
