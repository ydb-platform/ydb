#pragma once

#include "datashard_ut_common.h"
#include <ydb/core/tx/datashard/datashard_impl.h>

namespace NKikimr::NDataShard::NTest {

inline THolder<TEvTxProcessing::TEvPlanStep> MakeReadOnlyTestPlanStep(
        TTestActorRuntime& runtime, ui64 shard, ui64 step)
{
    const auto actor = ResolveTablet(runtime, shard);
    auto* tablet = dynamic_cast<TDataShard*>(runtime.FindActor(actor));
    UNIT_ASSERT(tablet);
    const auto* params = tablet->GetProcessingParams();
    const ui64 mediator = params && params->MediatorsSize() ? params->GetMediators(0) : 0;
    return MakeHolder<TEvTxProcessing::TEvPlanStep>(step, mediator, shard);
}

inline NKikimrTxDataShard::TEvDatabaseReadOnlyResult SendDatabaseReadOnly(
        TTestActorRuntime& runtime, ui64 shard, ui64 schemeShard, const TPathId& domain,
        ui64 version, NKikimrTxDataShard::TDatabaseReadOnlyState::EStage stage)
{
    const auto sender = runtime.AllocateEdgeActor();
    const auto actor = ResolveTablet(runtime, shard);
    auto* tablet = dynamic_cast<TDataShard*>(runtime.FindActor(actor));
    UNIT_ASSERT(tablet);
    using TStage = NKikimrTxDataShard::TDatabaseReadOnlyState;
    if (version > tablet->GetDatabaseReadOnlyState().GetVersion()
        && (stage == TStage::OPEN || stage == TStage::FENCE_WRITES)
        && tablet->GetCurrentSchemeShardId() == schemeShard
        && tablet->GetDatabaseDomainPathId() && *tablet->GetDatabaseDomainPathId() == domain
        && tablet->GetState() != TShardState::SplitDstReceivingSnapshot)
    {
        const ui64 txId = (ui64(1) << 60) + version;
        NKikimrTxDataShard::TFlatSchemeTransaction body;
        const auto seq = tablet->GetLastSchemeOpSeqNo();
        body.MutableSeqNo()->SetGeneration(seq.Generation);
        body.MutableSeqNo()->SetRound(seq.Round);
        auto& mode = *body.MutableSetDatabaseReadOnly();
        mode.SetVersion(version);
        mode.SetSchemeShardId(schemeShard);
        mode.SetDomainOwnerId(domain.OwnerId);
        mode.SetDomainLocalPathId(domain.LocalPathId);
        mode.SetStage(stage);
        auto proposal = MakeHolder<TEvDataShard::TEvProposeTransaction>(NKikimrTxDataShard::TX_KIND_SCHEME,
            schemeShard, sender, txId, body.SerializeAsString(), NKikimrSubDomains::TProcessingParams());
        runtime.SendToPipe(shard, sender, proposal.Release(), 0, GetPipeConfigWithRetries());
        auto prepared = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvProposeTransactionResult>(sender);
        if (prepared->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED) {
            auto plan = MakeReadOnlyTestPlanStep(runtime, shard, prepared->Get()->Record.GetMinStep());
            auto* planned = plan->Record.AddTransactions();
            planned->SetTxId(txId);
            ActorIdToProto(sender, planned->MutableAckTo());
            runtime.SendToPipe(shard, sender, plan.Release(), 0, GetPipeConfigWithRetries());
            auto complete = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvProposeTransactionResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(complete->Get()->Record.GetStatus(),
                NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE, complete->Get()->Record.ShortDebugString());
        }
        // A rejected prepare leaves the mode unchanged; report the normal
        // status below so negative ownership/topology tests remain meaningful.
    }
    auto request = MakeHolder<TEvDataShard::TEvDatabaseReadOnly>();
    request->Record.SetVersion(version);
    request->Record.SetSchemeShardId(schemeShard);
    request->Record.SetDomainOwnerId(domain.OwnerId);
    request->Record.SetDomainLocalPathId(domain.LocalPathId);
    request->Record.SetStage(stage);
    runtime.SendToPipe(shard, sender, request.Release(), 0, GetPipeConfigWithRetries());
    return runtime.GrabEdgeEventRethrow<TEvDataShard::TEvDatabaseReadOnlyResult>(sender)->Get()->Record;
}

inline void WaitDatabaseReadOnlyStage(TTestActorRuntime& runtime, ui64 shard,
        ui64 schemeShard, const TPathId& domain, ui64 version,
        NKikimrTxDataShard::TDatabaseReadOnlyState::EStage stage)
{
    for (ui32 attempt = 0; attempt < 300; ++attempt) {
        const auto result = SendDatabaseReadOnly(runtime, shard, schemeShard, domain, version, stage);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), ui32(Ydb::StatusIds::SUCCESS), result.ShortDebugString());
        if (result.GetReady()) {
            return;
        }
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
    }
    UNIT_FAIL("Timed out waiting for database freeze stage " << ui32(stage) << " on shard " << shard);
}

inline void FreezeDatabaseShard(TTestActorRuntime& runtime, ui64 shard,
        ui64 schemeShard, const TPathId& domain, ui64 version)
{
    using TStage = NKikimrTxDataShard::TDatabaseReadOnlyState;
    for (const auto stage : {TStage::FENCE_WRITES, TStage::DRAIN_CDC}) {
        WaitDatabaseReadOnlyStage(runtime, shard, schemeShard, domain, version, stage);
    }
}

} // namespace NKikimr::NDataShard::NTest
