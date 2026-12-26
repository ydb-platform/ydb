#include "columnshard_impl.h"

#include <ydb/core/base/path.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_events.h>
#include <ydb/core/protos/set_column_constraint.pb.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/scheme_cache/helpers.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/formats/arrow/protos/ssa.pb.h>

#include <algorithm>
#include <initializer_list>

namespace NKikimr::NColumnShard {
namespace {

using NKikimrSetColumnConstraint::EValidateStatus;

std::unique_ptr<TEvColumnShard::TEvValidateRowConditionResponse> MakeValidationResponse(
    ui64 operationId, ui64 tabletId, EValidateStatus status, const TString& issue) {
    auto response = std::make_unique<TEvColumnShard::TEvValidateRowConditionResponse>();
    auto& record = response->Record;
    record.SetId(operationId);
    record.SetTabletId(tabletId);
    record.SetStatus(status);
    if (issue) {
        record.AddIssues()->set_message(issue);
    }

    return response;
}

std::unique_ptr<TEvDataShard::TEvKqpScan> MakeValidationScan(
    const NKikimrTxColumnShard::TEvValidateRowConditionRequest& request, const NOlap::TIndexInfo& indexInfo) {
    using TAssignment = NKikimrSSA::TProgram::TAssignment;
    NKikimrSSA::TProgram program;
    const auto columnIds = indexInfo.GetColumnIds(false);
    ui32 lastColumnId = columnIds[columnIds.size() - 1];
    const auto addFunction = [&](TAssignment::EFunction op, std::initializer_list<ui32> inputs) {
        auto* assign = program.AddCommand()->MutableAssign();
        assign->MutableColumn()->SetId(++lastColumnId);
        auto* function = assign->MutableFunction();
        function->SetId(op);
        for (ui32 input : inputs) {
            function->AddArguments()->SetId(input);
        }

        return lastColumnId;
    };

    auto scan = std::make_unique<TEvDataShard::TEvKqpScan>();
    ui32 predicate = 0;
    for (const auto& name : request.GetNotNullColumns()) {
        const auto index = indexInfo.GetColumnIndexOptional(name);
        if (!index || !indexInfo.GetColumnFeaturesVerifiedByIndex(*index).GetIsSetNotNullInProgress()) {
            return {};
        }

        const ui32 columnId = indexInfo.GetColumnIdByIndexVerified(*index);
        scan->Record.AddColumnTags(columnId);
        const ui32 isNull = addFunction(TAssignment::FUNC_IS_NULL, { columnId });
        predicate = predicate ? addFunction(TAssignment::FUNC_BINARY_OR, { predicate, isNull }) : isNull;
    }

    // The reader can combine this predicate with its Uint8 deduplication mask.
    const ui32 filterId = addFunction(TAssignment::FUNC_CAST_TO_UINT8, { predicate });
    program.AddCommand()->MutableFilter()->MutablePredicate()->SetId(filterId);
    program.AddCommand()->MutableProjection()->AddColumns()->SetId(filterId);
    NKikimrSSA::TOlapProgram olapProgram;
    olapProgram.SetProgram(program.SerializeAsString());
    scan->Record.SetOlapProgram(olapProgram.SerializeAsString());
    scan->Record.SetOlapProgramType(NKikimrSchemeOp::OLAP_PROGRAM_SSA_PROGRAM_WITH_PARAMETERS);
    scan->Record.SetItemsLimit(1);
    scan->Record.SetLocalPathId(request.GetPathId());
    scan->Record.SetTxId(request.GetId());
    scan->Record.SetDataFormat(NKikimrDataEvents::FORMAT_ARROW);
    return scan;
}

class TColumnConstraintValidator: public TActorBootstrapped<TColumnConstraintValidator> {
    static constexpr TDuration ScanPingInterval = TDuration::Seconds(15);

    const TActorId Shard;
    const TActorId ReplyTo;
    const ui64 Cookie;
    const ui64 OperationId;
    const ui64 TabletId;
    const TTableId TableId;
    NOlap::TSnapshot MaxCommittedNoTxSnapshot = NOlap::TSnapshot::Zero();
    NKqp::TSnapshotHandle SnapshotHandle;
    std::unique_ptr<TEvDataShard::TEvKqpScan> Request;
    TActorId Scanner;

    void Finish(bool valid, EValidateStatus status = NKikimrSetColumnConstraint::DONE, const TString& error = {}) {
        auto response = MakeValidationResponse(OperationId, TabletId, status, error);
        response->Record.SetIsValid(valid);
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

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& entry = ev->Get()->Request->ResultSet.at(0);
        if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
            Finish(false, NKikimrSetColumnConstraint::UNAVAILABLE,
                TStringBuilder() << "Cannot resolve the validation database: " << entry.ToString());
            return;
        }

        if (entry.TableId.HasSamePath(TableId)) {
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
        // An immediate NoTx write can finish locally before the coordinator observes its commit step.
        const auto readVersion = std::max(NOlap::TSnapshot(result.Snapshot.Step, result.Snapshot.TxId), MaxCommittedNoTxSnapshot);
        auto* snapshot = Request->Record.MutableSnapshot();
        snapshot->SetStep(readVersion.GetPlanStep());
        snapshot->SetTxId(readVersion.GetTxId());
        Send(Shard, Request.release());
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot::EventType) {
            Finish(false, NKikimrSetColumnConstraint::UNAVAILABLE, "Cannot acquire column constraint validation snapshot: service unavailable");
        } else if (ev->Get()->SourceType == TEvTxProxySchemeCache::TEvNavigateKeySet::EventType) {
            Finish(false, NKikimrSetColumnConstraint::UNAVAILABLE, "Cannot resolve the validation database: scheme cache unavailable");
        }
    }

    void ScheduleScanPing() {
        Schedule(ScanPingInterval, new TEvents::TEvWakeup());
    }

    void PingScanner() {
        Send(Scanner, new NKqp::TEvKqpCompute::TEvScanPing());
        ScheduleScanPing();
    }

    void Handle(TEvPrivate::TEvColumnConstraintWritesDrained::TPtr& ev) {
        MaxCommittedNoTxSnapshot = ev->Get()->MaxCommittedNoTxSnapshot;
        Navigate(TableId);
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanInitActor::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        Scanner = ActorIdFromProto(record.GetScanActorId());
        Ack();
        if (record.GetAllowPings()) {
            ScheduleScanPing();
        }
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanData::TPtr& ev) {
        if (!ev->Get()->IsEmpty()) {
            Finish(false, NKikimrSetColumnConstraint::DONE, "Constraint violation: NULL value found.");
            return;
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
            cFunc(TEvents::TEvWakeup::EventType, PingScanner);
            hFunc(TEvPrivate::TEvColumnConstraintWritesDrained, Handle);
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
    if (ActorId) {
        shard.OperationsManager->UnsubscribeFromWriteCompletion(ActorId);
        shard.Send(ActorId, new TEvents::TEvPoisonPill);
    }
}

void TColumnShard::Handle(TEvColumnShard::TEvValidateRowConditionRequest::TPtr& ev, const TActorContext& ctx) {
    const auto& request = ev->Get()->Record;
    const auto pathId = TSchemeShardLocalPathId::FromRawValue(request.GetPathId());
    const auto internalPathId = TablesManager.ResolveInternalPathId(pathId, false);
    const auto fail = [&](const TString& error) {
        auto response = MakeValidationResponse(request.GetId(), TabletID(), NKikimrSetColumnConstraint::BAD_REQUEST, error);
        ctx.Send(ev->Sender, response.release(), 0, ev->Cookie);
    };

    const auto* index = GetIndexOptional();
    if (request.GetOwnerId() != CurrentSchemeShardId || request.GetTabletId() != TabletID() || !internalPathId || !index ||
        !request.NotNullColumnsSize()) {
        fail("Invalid column constraint validation request");
        return;
    }

    const auto schema = index->GetVersionedIndex().GetLastSchema();
    auto scan = MakeValidationScan(request, schema->GetIndexInfo());
    if (!scan) {
        fail("Column constraint write barrier is not installed");
        return;
    }

    const TMessageSeqNo seqNo(request.GetSeqNoGeneration(), request.GetSeqNoRound());
    auto [it, inserted] = ColumnConstraintValidators.try_emplace(request.GetId(), TColumnConstraintValidation{ pathId, seqNo, {} });
    auto& validation = it->second;
    if (!inserted) {
        if (seqNo <= validation.SeqNo) {
            return;
        }

        validation.Stop(*this);
        validation = { pathId, seqNo, {} };
    }

    validation.ActorId = ctx.Register(new TColumnConstraintValidator(
        SelfId(), ev->Sender, ev->Cookie, request.GetId(), TabletID(), TTableId(request.GetOwnerId(), request.GetPathId()), std::move(scan)));
    OperationsManager->NotifyWhenWritesBeforeSchemaFinish(*this, validation.ActorId, *internalPathId, schema->GetVersion());
}

void TColumnShard::Handle(TEvPrivate::TEvColumnConstraintValidationFinished::TPtr& ev, const TActorContext&) {
    const auto it = ColumnConstraintValidators.find(ev->Get()->OperationId);
    if (it != ColumnConstraintValidators.end() && it->second.ActorId == ev->Sender) {
        it->second.ActorId = {};
        // Keep the attempt fence until the final ALTER removes the write barrier.
    }
}

}   // namespace NKikimr::NColumnShard
