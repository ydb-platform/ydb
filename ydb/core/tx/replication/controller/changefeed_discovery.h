#pragma once

#include "dst_scheme_tx_actor.h"

#include <ydb/core/scheme/scheme_pathid.h>

#include <utility>

namespace NKikimr::NReplication::NController {

NKikimrSchemeOp::TModifyScheme MakeChangefeedRegistration(const TPathId& owner, ui64 revision, bool enabled);

// Register the handoff requirement before the controller persists the discovered targets.
template <typename TDerived>
class TChangefeedDiscovery: public TDstSchemeTxActor<TDerived> {
    friend class TDstSchemeTxActor<TDerived>;

protected:
    TChangefeedDiscovery(const TPathId& owner, ui64 revision)
        : CdcOwner(owner)
        , SchemeShardId(owner.OwnerId)
        , DiscoveryRevision(revision)
    {}

    void RegisterChangefeeds(bool enabled) {
        ManagesChangefeeds = enabled;
        this->AllocateTxId();
    }

    void OnTxIdAllocated() {
        this->ExecuteSchemeTx(MakeChangefeedRegistration(CdcOwner, DiscoveryRevision, ManagesChangefeeds));
    }

    void OnSchemeTxResult(const NKikimrScheme::TEvModifySchemeTransactionResult& record) {
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
            return OnSchemeTxComplete();
        case NKikimrScheme::StatusAccepted:
            return this->SubscribeTx(this->TxId);
        case NKikimrScheme::StatusMultipleModifications:
        case NKikimrScheme::StatusNotAvailable:
        case NKikimrScheme::StatusResourceExhausted:
            return RetryRegistration();
        default:
            static_cast<TDerived*>(this)->RegistrationFailed(record.GetReason());
        }
    }

    void OnSchemeTxComplete() {
        static_cast<TDerived*>(this)->Reply();
    }

    void RetryRegistration() {
        if (std::exchange(this->TxId, 0)) {
            this->Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr&) {
        if (this->CurrentStateFunc() == &TChangefeedDiscovery::StateExecuteSchemeTx) {
            this->AllocateTxId();
        }
    }

    STATEFN(StateBase) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvents::TEvWakeup, Handle);
            sFunc(TEvPipeCache::TEvDeliveryProblem, RetryRegistration);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void PassAway() override {
        if (this->PipeCache) {
            this->Send(this->PipeCache, new TEvPipeCache::TEvUnlink(CdcOwner.OwnerId));
        }
        TActorBootstrapped<TDerived>::PassAway();
    }

protected:
    const TPathId CdcOwner;

private:
    const ui64 SchemeShardId;
    const ui64 DiscoveryRevision;
    bool ManagesChangefeeds = false;
};

}
