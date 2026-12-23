#pragma once

#include "logging.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

namespace NKikimr::NReplication::NController {

template <typename TDerived>
class TDstSchemeTxActor: public TActorBootstrapped<TDerived> {
    static constexpr auto LogComponent = NKikimrServices::REPLICATION_CONTROLLER;

    TDerived& Self() {
        return static_cast<TDerived&>(*this);
    }

protected:
    void AllocateTxId() {
        WaitingTxId = 0;
        this->Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        this->Become(&TDstSchemeTxActor::StateAllocateTxId);
    }

    STATEFN(StateAllocateTxId) {
        YDB_LOG_CREATE_CONTEXT(Self().LogPrefix,
            {"actorState", "StateAllocateTxId"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        default:
            return Self().StateBase(ev);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        YDB_LOG_TRACE_COMP(LogComponent, "Handle", {"ev", ev->Get()->ToString()});
        TxId = ev->Get()->TxId;
        PipeCache = ev->Get()->Services.LeaderPipeCache;
        Self().OnTxIdAllocated();
    }

    void ExecuteSchemeTx(NKikimrSchemeOp::TModifyScheme tx, const TString& owner = {}) {
        auto ev = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(TxId, Self().SchemeShardId);
        ev->Record.AddTransaction()->Swap(&tx);
        if (owner) {
            ev->Record.SetOwner(owner);
        }

        this->Send(PipeCache, new TEvPipeCache::TEvForward(ev.Release(), Self().SchemeShardId, true));
        this->Become(&TDstSchemeTxActor::StateExecuteSchemeTx);
    }

    STATEFN(StateExecuteSchemeTx) {
        YDB_LOG_CREATE_CONTEXT(Self().LogPrefix,
            {"actorState", "StateExecuteSchemeTx"});
        switch (ev->GetTypeRewrite()) {
            hFunc(NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
            hFunc(TEvents::TEvWakeup, Self().Handle);
        default:
            return Self().StateBase(ev);
        }
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        YDB_LOG_TRACE_COMP(LogComponent, "Handle", {"ev", ev->Get()->ToString()});
        const auto& record = ev->Get()->Record;
        if (record.GetTxId() == TxId) {
            Self().OnSchemeTxResult(record);
        }
    }

    void SubscribeTx(ui64 txId) {
        YDB_LOG_DEBUG_COMP(LogComponent, "Subscribe tx", {"txId", txId});
        WaitingTxId = txId;
        this->Send(PipeCache, new TEvPipeCache::TEvForward(
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(txId), Self().SchemeShardId));
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        YDB_LOG_TRACE_COMP(LogComponent, "Handle", {"ev", ev->Get()->ToString()});
        if (WaitingTxId && ev->Get()->Record.GetTxId() == WaitingTxId) {
            Self().OnSchemeTxComplete();
        }
    }

protected:
    ui64 TxId = 0;
    TActorId PipeCache;

private:
    ui64 WaitingTxId = 0;
};

}
