#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

void THive::RetryPendingCreates(const TOwnerIdxType::TValueType& owner, TCompleteNotifications& notifications) {
    auto pending = PendingCreateTablets.extract(owner);
    if (!pending.empty()) {
        for (auto& event : pending.mapped()) {
            notifications.Send(std::move(event));
        }
    }
}

void THive::RejectPendingCreates(const TOwnerIdxType::TValueType& owner, NKikimrProto::EReplyStatus status, TCompleteNotifications& notifications) {
    auto pending = PendingCreateTablets.extract(owner);
    if (!pending.empty()) {
        for (const auto& event : pending.mapped()) {
            const auto* retry = event->Get<TEvPrivate::TEvRetryCreateTablet>();
            const auto tabletId = retry->ExpectedTabletId ? retry->ExpectedTabletId : retry->Record.GetTabletID();
            auto* reply = new TEvHive::TEvCreateTabletReply(status, owner.first, owner.second, tabletId, TabletID());
            notifications.Send(event->Sender, reply, 0, event->Cookie);
        }
    }
}

class TTxProcessPendingOperations : public TTransactionBase<THive> {
    TCompleteNotifications Notifications;

public:
    TTxProcessPendingOperations(THive *hive)
        : TBase(hive)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_PROCESS_PENDING_OPERATIONS; }

    bool Execute(TTransactionContext&, const TActorContext&) override {
        YDB_LOG_DEBUG("THive::TTxProcessPendingOperations::Execute processing pending operations",
            {"logPrefix", GetLogPrefix()});
        for (auto it = Self->PendingCreateTablets.begin(); it != Self->PendingCreateTablets.end();) {
            const auto current = it++;
            auto owner = Self->OwnerToTablet.find(current->first);
            if (owner != Self->OwnerToTablet.end()) {
                auto* tablet = Self->FindTablet(owner->second);
                if (tablet && (tablet->SeizedByChild || tablet->IsWaitingForParentRelease())) {
                    continue;
                }
            }
            Self->RetryPendingCreates(current->first, Notifications);
        }
        for (auto& handle : Self->PendingOperations) {
            Notifications.Send(std::move(handle));
        }
        Self->PendingOperations.clear();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Notifications.Send(ctx);
        YDB_LOG_DEBUG("THive::TTxProcessPendingOperations::Complete",
            {"logPrefix", GetLogPrefix()});
    }
};

ITransaction* THive::CreateProcessPendingOperations() {
    return new TTxProcessPendingOperations(this);
}

} // NHive
} // NKikimr
