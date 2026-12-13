#include "overload_manager_service.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/kqp/predictor/kqp_predictor.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/columnshard/flow_control_manager/flow_control_manager_service.h>
#include <ydb/core/tx/columnshard/overload_manager/overload_manager_actor.h>
#include <ydb/core/tx/columnshard/overload_manager/overload_manager_events.h>

namespace NKikimr::NColumnShard::NOverload {

namespace {

std::atomic_uint64_t DEFAULT_WRITES_IN_FLY_LIMIT{ 0 };
std::atomic_uint64_t DEFAULT_WRITES_SIZE_IN_FLY_LIMIT{ 0 };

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
static_assert(std::atomic<TWriteResources>::is_always_lock_free);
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

ui64 TOverloadManagerServiceOperator::GetShardWritesInFly() {
    return WriteResources.load().Count;
}

ui64 TOverloadManagerServiceOperator::GetShardWritesSizeInFly() {
    return WriteResources.load().Bytes;
}

bool TOverloadManagerServiceOperator::IsWriteSideOverloaded() {
    return WriteResources.load().Status != EResourcesStatus::Ok;
}

NActors::TActorId TOverloadManagerServiceOperator::MakeServiceId() {
    return NActors::TActorId(0, "OverloadMng");
}

std::unique_ptr<NActors::IActor> TOverloadManagerServiceOperator::CreateService(TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup) {
    return std::make_unique<TOverloadManager>(countersGroup);
}

void TOverloadManagerServiceOperator::SetCompactionOverloaded(bool overloaded) {
    CompactionOverloaded.store(overloaded);
}

void TOverloadManagerServiceOperator::SyncNodeOverloadPublication() {
    if (!TFlowControlManagerServiceOperator::IsEnabled()) {
        return;
    }
    SendToOverloadManager(new TEvSyncNodeOverloadPublication());
}

EResourcesStatus TOverloadManagerServiceOperator::RequestResources(ui64 writesCount, ui64 writesSize) {
    return ReserveResources(writesCount, writesSize, /*rejectIfOverloaded=*/true);
}

void TOverloadManagerServiceOperator::AdjustWriteSize(ui64 previousBytes, ui64 currentBytes) {
    if (currentBytes < previousBytes) {
        ReleaseResources(0, previousBytes - currentBytes);
    } else if (currentBytes > previousBytes) {
        // Even under overload, we must count memory already in use. A queued write's uncompressed keys and portion metadata can exceed its serialized payload.
        ReserveResources(0, currentBytes - previousBytes, /*rejectIfOverloaded=*/false);
    }
}

EResourcesStatus TOverloadManagerServiceOperator::ReserveResources(ui64 writesCount, ui64 writesSize, bool rejectIfOverloaded) {
    const auto countLimit = GetShardWritesInFlyLimit();
    const auto bytesLimit = GetShardWritesSizeInFlyLimit();
    return UpdateWriteResources([&](TWriteResources& resources) {
        if (rejectIfOverloaded && resources.Status != EResourcesStatus::Ok) {
            return resources.Status;
        }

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

bool TOverloadManagerServiceOperator::ReportCompactionOverload(ui64 tabletId, bool overloaded) {
    if (!TFlowControlManagerServiceOperator::IsEnabled()) {
        return false;
    }
    return TrySendToOverloadManager(new TEvCompactionOverloadState(tabletId, overloaded));
}

}   // namespace NKikimr::NColumnShard::NOverload
