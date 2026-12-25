#pragma once

#include <ydb/core/fq/libs/checkpoint_storage/events/events.h>
#include <ydb/core/fq/libs/checkpointing_common/defs.h>
#include <ydb/core/testlib/actors/test_runtime.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/yql/dq/actors/compute/dq_checkpoints.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <util/generic/hash.h>
#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/generic/vector.h>

#include <atomic>
#include <memory>
#include <utility>

namespace NKikimr::NKqp {

class TPendingCommitCheckpointProxy final: public TActorBootstrapped<TPendingCommitCheckpointProxy> {
public:
    struct TState {
        std::atomic<ui64> Generation = 0;
        std::atomic<ui64> SeqNo = 0;
        std::atomic<ui32> Stored = 0;
        std::atomic<ui32> Restored = 0;
        std::atomic<bool> Recommitted = false;
        std::atomic<bool> Failed = false;
    };

    TPendingCommitCheckpointProxy(const TActorId& storage, std::shared_ptr<TState> state)
        : Storage(storage)
        , State(std::move(state))
    {
    }

    void Bootstrap() {
        Become(&TPendingCommitCheckpointProxy::StateWork);
    }

private:
    STFUNC(StateWork) {
        using TEvents = NFq::TEvCheckpointStorage;
        if (ev->GetTypeRewrite() == NActors::TEvents::TEvPoison::EventType) {
            PassAway();
            return;
        }

        if (ev->GetTypeRewrite() == NActors::TEvents::TEvWakeup::EventType) {
            if (ev->Get<NActors::TEvents::TEvWakeup>()->Tag == 0) {
                BlockCreation = false;

                for (auto& pending : PendingCreation) {
                    Send(pending->Forward(Storage));
                }

                PendingCreation.clear();
            } else {
                BlockCommit = false;

                for (auto& pending : PendingCommit) {
                    Send(pending.Release());
                }

                PendingCommit.clear();
            }
            return;
        }

        if (ev->GetTypeRewrite() == TEvents::TEvCreateCheckpointRequest::EventType && Target && BlockCreation) {
            PendingCreation.emplace_back(ev.Release());
            return;
        }

        if (ev->GetTypeRewrite() == TEvents::TEvSetCheckpointPendingCommitStatusRequest::EventType && BlockCommit) {
            const auto& request = *ev->Get<TEvents::TEvSetCheckpointPendingCommitStatusRequest>();
            // Let the initial empty checkpoint finish so the query can start.
            if (request.CheckpointId.SeqNo > 1) {
                if (!Target) {
                    Target = request.CheckpointId;
                    State->Generation.store(Target->CoordinatorGeneration);
                    State->SeqNo.store(Target->SeqNo);
                }

                const auto cookie = ++NextCookie;
                Replies.emplace(cookie, std::pair(ev->Sender, ev->Cookie));
                // Store PendingCommit durably, but hold the reply which enables commit notifications.
                Send(Storage, NActors::NewEvent<TEvents::TEvSetCheckpointPendingCommitStatusRequest>(request.CoordinatorId, request.CheckpointId,
                                  request.StateSizeBytes), /* flags */ 0, cookie);
                return;
            }
        }

        if (ev->GetTypeRewrite() == TEvents::TEvSetCheckpointPendingCommitStatusResponse::EventType) {
            const auto& response = *ev->Get<TEvents::TEvSetCheckpointPendingCommitStatusResponse>();
            if (response.Issues) {
                State->Failed.store(true);
            }

            const auto [recipient, cookie] = Replies.at(ev->Cookie);
            Replies.erase(ev->Cookie);
            auto reply = MakeHolder<IEventHandle>(recipient, ev->Sender, ev->ReleaseBase().Release(), /* flags */ 0, cookie);
            if (BlockCommit) {
                PendingCommit.emplace_back(std::move(reply));
            } else {
                Send(reply.Release());
            }

            State->Stored.fetch_add(1);
            return;
        }

        if (ev->GetTypeRewrite() == NYql::NDq::TEvDqCompute::TEvGetTaskState::EventType && Target) {
            const auto& request = *ev->Get<NYql::NDq::TEvDqCompute::TEvGetTaskState>();
            if (NFq::TCheckpointId(request.Checkpoint.GetGeneration(), request.Checkpoint.GetId()) == *Target) {
                State->Restored.fetch_add(1);
            }
        }

        if (ev->GetTypeRewrite() == TEvents::TEvCompleteCheckpointRequest::EventType && Target) {
            const auto& request = *ev->Get<TEvents::TEvCompleteCheckpointRequest>();
            if (request.CheckpointId == *Target && request.CoordinatorId.Generation > Target->CoordinatorGeneration) {
                State->Recommitted.store(true);
            }
        }

        Send(ev->Forward(Storage));
    }

    const TActorId Storage;
    const std::shared_ptr<TState> State;
    TMaybe<NFq::TCheckpointId> Target;
    bool BlockCreation = true;
    bool BlockCommit = true;
    ui64 NextCookie = 0;
    THashMap<ui64, std::pair<TActorId, ui64>> Replies;
    TVector<THolder<IEventHandle>> PendingCreation;
    TVector<THolder<IEventHandle>> PendingCommit;
};

class TScopedPendingCommitCheckpointProxy {
public:
    explicit TScopedPendingCommitCheckpointProxy(TTestActorRuntime& runtime)
        : ActorSystem(*runtime.GetActorSystem(/* nodeIndex */ 0))
        , ServiceId(NYql::NDq::MakeCheckpointStorageID())
        , OriginalStorage(ActorSystem.LookupLocalService(ServiceId))
        , Proxy(ActorSystem.Register(new TPendingCommitCheckpointProxy(OriginalStorage, State)))
    {
        ActorSystem.RegisterLocalService(ServiceId, Proxy);
    }

    ~TScopedPendingCommitCheckpointProxy() {
        ActorSystem.RegisterLocalService(ServiceId, OriginalStorage);
        ActorSystem.Send(Proxy, new TEvents::TEvPoison());
    }

    void ResumeCreation() {
        ActorSystem.Send(Proxy, NActors::NewEvent<TEvents::TEvWakeup>(/* tag */ 0));
    }

    void ResumeCommit() {
        ActorSystem.Send(Proxy, NActors::NewEvent<TEvents::TEvWakeup>(/* tag */ 1));
    }

    const std::shared_ptr<TPendingCommitCheckpointProxy::TState> State = std::make_shared<TPendingCommitCheckpointProxy::TState>();

private:
    TActorSystem& ActorSystem;
    const TActorId ServiceId;
    const TActorId OriginalStorage;
    const TActorId Proxy;
};

}   // namespace NKikimr::NKqp
