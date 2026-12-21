#include "overload_manager_service.h"

#include <ydb/core/kqp/query_data/kqp_predictor.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/columnshard/overload_manager/overload_manager_actor.h>
#include <ydb/core/tx/columnshard/overload_manager/overload_manager_events.h>

namespace NKikimr::NColumnShard::NOverload {

namespace {

std::atomic_uint64_t DEFAULT_WRITES_IN_FLY_LIMIT{ 0 };
std::atomic_uint64_t DEFAULT_WRITES_SIZE_IN_FLY_LIMIT{ 0 };

<<<<<<< HEAD
}   // namespace

TPositiveControlInteger TOverloadManagerServiceOperator::WritesInFlight;
TPositiveControlInteger TOverloadManagerServiceOperator::WritesSizeInFlight;
std::atomic<EResourcesStatus> TOverloadManagerServiceOperator::ResourcesStatus{ EResourcesStatus::Ok };
=======
struct alignas(16) TWriteResources {
    ui64 Bytes = 0;
    ui32 Count = 0;
    EResourcesStatus Status = EResourcesStatus::Ok;

    bool BelowSoftLimits() const {
        constexpr double softLimit = 0.9;
        return Count <= TOverloadManagerServiceOperator::GetShardWritesInFlyLimit() * softLimit &&
               Bytes <= TOverloadManagerServiceOperator::GetShardWritesSizeInFlyLimit() * softLimit;
    }
};

static_assert(sizeof(TWriteResources) == 16);
std::atomic<TWriteResources> WriteResources{ TWriteResources{} };

using NFlowControl::TFlowControlManagerServiceOperator;

// TActivationContext::ActorSystem() dereferences TlsActivationContext. Mailbox cleanup during
// TActorSystem::Stop runs on the stop thread, which has no activation context (YDBCORES-20).
NActors::TActorSystem* ActorSystemIfActivated() {
    if (!NActors::TlsActivationContext) {
        return nullptr;
    }
    return NActors::TActivationContext::ActorSystem();
}

void SendToOverloadManager(NActors::IEventBase* event) {
    auto* actorSystem = ActorSystemIfActivated();
    if (!actorSystem) {
        delete event;
        return;
    }
    actorSystem->Send(new NActors::IEventHandle(TOverloadManagerServiceOperator::MakeServiceId(), NActors::TActorId(), event));
}

bool TrySendToOverloadManager(NActors::IEventBase* event) {
    auto* actorSystem = ActorSystemIfActivated();
    if (!actorSystem) {
        delete event;
        return false;
    }
    actorSystem->Send(new NActors::IEventHandle(TOverloadManagerServiceOperator::MakeServiceId(), NActors::TActorId(), event));
    return true;
}

template <class TUpdate>
EResourcesStatus UpdateWriteResources(TUpdate update, bool forceNotification = false) {
    auto current = WriteResources.load();
    while (true) {
        auto next = current;
        const auto result = update(next);
        // If the write is rejected, leave the shared state unchanged.
        if (result != EResourcesStatus::Ok) {
            return result;
        }
        if (!WriteResources.compare_exchange_weak(current, next)) {
            continue;
        }

        const bool statusChanged = current.Status != next.Status;
        const bool recovered = statusChanged && next.Status == EResourcesStatus::Ok;
        if (recovered || (forceNotification && next.BelowSoftLimits())) {
            SendToOverloadManager(new NOverload::TEvOverloadResourcesReleased());
        }
        if (statusChanged) {
            TOverloadManagerServiceOperator::SyncNodeOverloadPublication();
        }
        return EResourcesStatus::Ok;
    }
}

}   // namespace

std::atomic<bool> TOverloadManagerServiceOperator::CompactionOverloaded{ false };
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))

ui64 TOverloadManagerServiceOperator::GetShardWritesInFlyLimit() {
    if (DEFAULT_WRITES_IN_FLY_LIMIT.load() == 0) {
        uint64_t oldValue = 0;
        const uint64_t newValue = std::max(NKqp::TStagePredictor::GetPossibleMaxLimitThreads() * 10000, ui32(100000));
        DEFAULT_WRITES_IN_FLY_LIMIT.compare_exchange_strong(oldValue, newValue);
    }
    if (HasAppData() && AppDataVerified().ColumnShardConfig.HasWritingInFlightRequestsCountLimit()) {
        return Min<ui64>(AppDataVerified().ColumnShardConfig.GetWritingInFlightRequestsCountLimit(), Max<ui32>());
    }
    return DEFAULT_WRITES_IN_FLY_LIMIT.load();
}

ui64 TOverloadManagerServiceOperator::GetShardWritesSizeInFlyLimit() {
    if (DEFAULT_WRITES_SIZE_IN_FLY_LIMIT.load() == 0) {
        uint64_t oldValue = 0;
        const uint64_t newValue = NKqp::TStagePredictor::GetPossibleMaxLimitThreads() * 20_MB;
        DEFAULT_WRITES_SIZE_IN_FLY_LIMIT.compare_exchange_strong(oldValue, newValue);
    }
    return (HasAppData() && AppDataVerified().ColumnShardConfig.HasWritingInFlightRequestBytesLimit())
               ? AppDataVerified().ColumnShardConfig.GetWritingInFlightRequestBytesLimit()
               : DEFAULT_WRITES_SIZE_IN_FLY_LIMIT.load();
}

<<<<<<< HEAD
=======
ui64 TOverloadManagerServiceOperator::GetShardWritesInFly() {
    return WriteResources.load().Count;
}

ui64 TOverloadManagerServiceOperator::GetShardWritesSizeInFly() {
    return WriteResources.load().Bytes;
}

bool TOverloadManagerServiceOperator::IsWriteSideOverloaded() {
    return WriteResources.load().Status != EResourcesStatus::Ok;
}

>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
NActors::TActorId TOverloadManagerServiceOperator::MakeServiceId() {
    return NActors::TActorId(0, "OverloadMng");
}

std::unique_ptr<NActors::IActor> TOverloadManagerServiceOperator::CreateService(TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup) {
    return std::make_unique<TOverloadManager>(countersGroup);
}

<<<<<<< HEAD
void TOverloadManagerServiceOperator::NotifyIfResourcesAvailable(bool force) {
    if ((force || ResourcesStatus.load() != EResourcesStatus::Ok) &&
        WritesInFlight.Val() <= GetShardWritesInFlyLimit() * WritesInFlightSoftLimitCoefficient &&
        WritesSizeInFlight.Val() <= GetShardWritesSizeInFlyLimit() * WritesInFlightSizeSoftLimitCoefficient) {
        ResourcesStatus = EResourcesStatus::Ok;
        auto& context = NActors::TActorContext::AsActorContext();
        context.Send(MakeServiceId(), new NOverload::TEvOverloadResourcesReleased());
    }
=======
void TOverloadManagerServiceOperator::SetCompactionOverloaded(bool overloaded) {
    CompactionOverloaded.store(overloaded);
}

void TOverloadManagerServiceOperator::SyncNodeOverloadPublication() {
    if (!TFlowControlManagerServiceOperator::IsEnabled()) {
        return;
    }
    SendToOverloadManager(new TEvSyncNodeOverloadPublication());
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
}

EResourcesStatus TOverloadManagerServiceOperator::RequestResources(ui64 writesCount, ui64 writesSize) {
    const auto countLimit = GetShardWritesInFlyLimit();
    const auto bytesLimit = GetShardWritesSizeInFlyLimit();
    return UpdateWriteResources([&](TWriteResources& resources) {
        if (resources.Status != EResourcesStatus::Ok) {
            return resources.Status;
        }

<<<<<<< HEAD
    auto resWritesInFlight = WritesInFlight.Add(writesCount);
    auto resWriteSizeInFlight = WritesSizeInFlight.Add(writesSize);
    if (resWritesInFlight >= GetShardWritesInFlyLimit()) {
        ResourcesStatus = EResourcesStatus::WritesInFlyLimitReached;
    } else if (resWriteSizeInFlight >= GetShardWritesSizeInFlyLimit()) {
        ResourcesStatus = EResourcesStatus::WritesSizeInFlyLimitReached;
    }

    return EResourcesStatus::Ok;
=======
        Y_ABORT_UNLESS(writesCount <= Max<ui32>() - resources.Count);
        Y_ABORT_UNLESS(writesSize <= Max<ui64>() - resources.Bytes);
        resources.Count += writesCount;
        resources.Bytes += writesSize;
        if (resources.Count >= countLimit) {
            resources.Status = EResourcesStatus::WritesInFlyLimitReached;
        } else if (resources.Bytes >= bytesLimit) {
            resources.Status = EResourcesStatus::WritesSizeInFlyLimitReached;
        }
        return EResourcesStatus::Ok;
    });
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
}

void TOverloadManagerServiceOperator::ReleaseResources(ui64 writesCount, ui64 writesSize) {
    ReleaseResourcesAndNotify(writesCount, writesSize, /*forceNotification=*/false);
}

void TOverloadManagerServiceOperator::NotifyIfResourcesAvailable() {
    ReleaseResourcesAndNotify(0, 0, /*forceNotification=*/true);
}

void TOverloadManagerServiceOperator::ReleaseResourcesAndNotify(ui64 writesCount, ui64 writesSize, bool forceNotification) {
    UpdateWriteResources([&](TWriteResources& resources) {
        Y_ABORT_UNLESS(writesCount <= resources.Count);
        Y_ABORT_UNLESS(writesSize <= resources.Bytes);
        resources.Count -= writesCount;
        resources.Bytes -= writesSize;
        if (resources.Status != EResourcesStatus::Ok && resources.BelowSoftLimits()) {
            resources.Status = EResourcesStatus::Ok;
        }
        return EResourcesStatus::Ok;
    }, forceNotification);
}

}   // namespace NKikimr::NColumnShard::NOverload
