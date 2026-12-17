#pragma once
#include "catch_up.h"

#include <ydb/core/protos/subdomains.pb.h>
#include <ydb/core/tx/time_cast/time_cast.h>

#include <ydb/library/actors/core/actor.h>

#include <util/generic/set.h>

#include <optional>

namespace NKikimr::NColumnShard {

class IMediatorTime {
public:
    virtual ~IMediatorTime() = default;

    virtual bool Ready() const = 0;
    virtual ui64 GetStepVerified() const = 0;
};

class TMediatorTime: public IMediatorTime {
private:
    enum class EState {
        Unregistered,
        WaitingForReadiness,
        Ready
    };

    const ui64 TabletId;
    EState State = EState::Unregistered;
    TMediatorTimecastEntry::TCPtr Entry;
    TSet<ui64> WaitingSteps;
    std::optional<TMediatorTimeCatchUp> CatchUp;

    void StopCatchUp(const NActors::TActorContext& ctx);

public:
    explicit TMediatorTime(const ui64 tabletId)
        : TabletId(tabletId)
    {
    }

    void Register(const NKikimrSubDomains::TProcessingParams& processingParams, const NActors::TActorContext& ctx);
    void RegisterAndStartCatchUp(
        const NKikimrSubDomains::TProcessingParams& processingParams, ui64 lastPlannedStep, const NActors::TActorContext& ctx);
    void Unregister(const NActors::TActorContext& ctx);

    bool Ready() const override {
        return State == EState::Ready;
    }

    ui64 GetStepVerified() const override;
    void WaitStep(const ui64 step, const NActors::TActorContext& ctx);

    void OnRegistered(const TMediatorTimecastEntry::TCPtr& entry);
    void OnNotifyPlanStep();
    void OnNextReadStep(const ui64 coordinatorId, const ui64 nextReadStep, const NActors::TActorContext& ctx);

    bool TryBecomeReady(const NActors::TActorContext& ctx);
};

}   // namespace NKikimr::NColumnShard
