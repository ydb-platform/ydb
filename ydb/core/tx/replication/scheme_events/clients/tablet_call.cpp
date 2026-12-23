#include "tablet_call.h"

#include <ydb/core/base/events.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/scope.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

struct TEvTabletCall {
    enum EEv {
        EvFinished = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
    };

    struct TEvFinished : public NActors::TEventLocal<TEvFinished, EvFinished> {
        explicit TEvFinished(TAutoPtr<NActors::IEventHandle> reply)
            : Reply(std::move(reply))
        {
        }

        TAutoPtr<NActors::IEventHandle> Reply;
    };
};

class TTabletCallActor final : public NActors::TActorBootstrapped<TTabletCallActor> {
public:
    static constexpr char ActorName[] = "REPLICATION_SCHEME_EVENTS_TABLET_CALL";

    TTabletCallActor(
        NActors::TActorId caller,
        ui64 callCookie,
        ui64 tabletId,
        ui32 replyEventType,
        THolder<NActors::IEventBase> request)
        : Caller(caller)
        , CallCookie(callCookie)
        , TabletId(tabletId)
        , ReplyEventType(replyEventType)
        , Request(std::move(request))
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        PipeClient = RegisterWithSameMailbox(NTabletPipe::CreateClient(SelfId(), TabletId));
        NTabletPipe::SendData(SelfId(), PipeClient, Request.Release());
    }

private:
    STFUNC(StateWork) {
        if (ev->GetTypeRewrite() == ReplyEventType) {
            return FinishCall(ev.Release());
        }
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            sFunc(TEvTabletPipe::TEvClientDestroyed, HandlePipeDestroyed);
            sFunc(NActors::TEvents::TEvPoison, PassAway);
        }
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            FinishCall(nullptr);
        }
    }

    void HandlePipeDestroyed() {
        FinishCall(nullptr);
    }

    void FinishCall(TAutoPtr<NActors::IEventHandle> reply) {
        Send(Caller, new TEvTabletCall::TEvFinished(std::move(reply)), 0, CallCookie);
        PassAway();
    }

    void PassAway() override {
        NTabletPipe::CloseClient(SelfId(), PipeClient);
        TActorBootstrapped::PassAway();
    }

    const NActors::TActorId Caller;
    const ui64 CallCookie;
    const ui64 TabletId;
    const ui32 ReplyEventType;
    THolder<NActors::IEventBase> Request;
    NActors::TActorId PipeClient;
};

void StopTabletCall(NActors::TActorId tabletCall) {
    if (NActors::TlsActivationContext) {
        NActors::TActivationContext::Send(tabletCall, std::make_unique<NActors::TEvents::TEvPoison>());
    }
}

}

NActors::async<TAutoPtr<NActors::IEventHandle>> SendTabletRequest(
    ui64 tabletId,
    ui32 replyEventType,
    THolder<NActors::IEventBase> request)
{
    const auto caller = NActors::TActivationContext::AsActorContext().SelfID;
    const ui64 callCookie = NActors::AllocateWaitCookie();
    const auto tabletCall = NActors::TActivationContext::Register(
        new TTabletCallActor(caller, callCookie, tabletId, replyEventType, std::move(request)),
        caller);
    Y_DEFER {
        StopTabletCall(tabletCall);
    };

    auto finished = co_await NActors::ActorWaitForEvent<TEvTabletCall::TEvFinished>(callCookie);
    co_return std::move(finished->Get()->Reply);
}

}
