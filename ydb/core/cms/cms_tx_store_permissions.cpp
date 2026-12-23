#include "cms_impl.h"
#include "scheme.h"

#include <google/protobuf/text_format.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS

namespace NKikimr::NCms {

class TCms::TTxStorePermissions : public TTransactionBase<TCms> {
public:
    TTxStorePermissions(TCms *self, THolder<IEventBase> req, TAutoPtr<IEventHandle> resp,
            const TString &owner, const TString &requestId, i32 priority, TAutoPtr<TRequestInfo> scheduled, const TMaybe<TString> &maintenanceTaskId)
        : TBase(self)
        , Request(std::move(req))
        , Response(std::move(resp))
        , Owner(owner)
        , RequestId(requestId)
        , Priority(priority)
        , Scheduled(scheduled)
        , MaintenanceTaskId(maintenanceTaskId)
        , NextPermissionId(self->State->NextPermissionId)
        , NextRequestId(self->State->NextRequestId)
    {
    }

    TTxType GetTxType() const override { return TXTYPE_STORE_PERMISSIONS ; }

    bool Execute(TTransactionContext &txc, const TActorContext &ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "TTxStorePermissions Execute");

        NIceDb::TNiceDb db(txc.DB);
        db.Table<Schema::Param>().Key(Schema::Param::Key).Update(
            NIceDb::TUpdate<Schema::Param::NextPermissionID>(NextPermissionId),
            NIceDb::TUpdate<Schema::Param::NextRequestID>(NextRequestId)
        );

        auto &rec = Response->Get<TEvCms::TEvPermissionResponse>()->Record;

        auto now = ctx.Now();
        if (MaintenanceTaskId) {
            Y_ABORT_UNLESS(Scheduled);
            auto it = Self->State->ScheduledRequests.find(RequestId);
            if (it != Self->State->ScheduledRequests.end() && it->second.State == TRequestInfo::EState::Creating) {
                it->second.State = TRequestInfo::EState::Active;
            }

            const ui32 maxInflightActions = Scheduled->Request.GetMaxPermissionCount();

            Self->State->MaintenanceRequests.emplace(Scheduled->RequestId, *MaintenanceTaskId);
            Self->State->MaintenanceTasks.emplace(*MaintenanceTaskId, TTaskInfo{
                .TaskId = *MaintenanceTaskId,
                .RequestId = Scheduled->RequestId,
                .Owner = Scheduled->Owner,
                .HasSingleCompositeActionGroup = !Scheduled->Request.GetPartialPermissionAllowed(),
                .CreateTime = now,
                .LastRefreshTime = now,
                .MaxInflightActions = maxInflightActions
            });

            db.Table<Schema::MaintenanceTasks>().Key(*MaintenanceTaskId).Update(
                NIceDb::TUpdate<Schema::MaintenanceTasks::RequestID>(Scheduled->RequestId),
                NIceDb::TUpdate<Schema::MaintenanceTasks::Owner>(Scheduled->Owner),
                NIceDb::TUpdate<Schema::MaintenanceTasks::HasSingleCompositeActionGroup>(!Scheduled->Request.GetPartialPermissionAllowed()),
                NIceDb::TUpdate<Schema::MaintenanceTasks::CreateTime>(now.MicroSeconds()),
                NIceDb::TUpdate<Schema::MaintenanceTasks::LastRefreshTime>(now.MicroSeconds()),
                NIceDb::TUpdate<Schema::MaintenanceTasks::MaxInflightActions>(maxInflightActions)
            );
        } else if (Scheduled != nullptr && Self->State->MaintenanceRequests.contains(Scheduled->RequestId)) {
            const auto& taskId = Self->State->MaintenanceRequests[Scheduled->RequestId];
            auto& task = Self->State->MaintenanceTasks.at(taskId);

            task.LastRefreshTime = now;
            db.Table<Schema::MaintenanceTasks>().Key(taskId).Update(
                NIceDb::TUpdate<Schema::MaintenanceTasks::LastRefreshTime>(now.MicroSeconds())
            );
        }

        if (Scheduled && Scheduled->Request.GetEvictVDisks() && Self->State->MaintenanceRequests.contains(RequestId)) {
            rec.SetMaintenanceLastRefreshTime(now.MicroSeconds());
        }

        for (const auto &permission : rec.GetPermissions()) {
            const auto &id = permission.GetId();
            ui64 deadline = permission.GetDeadline();
            TString actionStr;
            google::protobuf::TextFormat::PrintToString(permission.GetAction(), &actionStr);

            auto row = db.Table<Schema::Permission>().Key(id);
            row.Update(NIceDb::TUpdate<Schema::Permission::Owner>(Owner),
                       NIceDb::TUpdate<Schema::Permission::Action>(actionStr),
                       NIceDb::TUpdate<Schema::Permission::Deadline>(deadline),
                       NIceDb::TUpdate<Schema::Permission::RequestID>(RequestId),
                       NIceDb::TUpdate<Schema::Permission::Priority>(Priority));

            if (MaintenanceTaskId) {
                Y_ABORT_UNLESS(Self->State->MaintenanceTasks.contains(*MaintenanceTaskId));
                Self->State->MaintenanceTasks.at(*MaintenanceTaskId).Permissions.insert(id);
            }

            Self->AuditLog(ctx, TStringBuilder() << "Store permission"
                << ": id# " << id
                << ", validity# " << TInstant::MicroSeconds(deadline)
                << ", action# " << actionStr);

            if (Scheduled && Scheduled->Request.GetEvictVDisks()) {
                auto ret = Self->SetHostMarker(permission.GetAction().GetHost(), NKikimrCms::MARKER_DISK_FAULTY, txc, ctx);
                std::move(ret.begin(), ret.end(), std::back_inserter(UpdateMarkers));
            }
        }

        if (Scheduled) {
            auto &id = Scheduled->RequestId;
            auto &owner = Scheduled->Owner;

            if (Scheduled->Request.ActionsSize() || Scheduled->Request.GetEvictVDisks()) {
                ui64 order = Scheduled->Order;
                i32 priority = Scheduled->Priority;
                TString requestStr;
                google::protobuf::TextFormat::PrintToString(Scheduled->Request, &requestStr);

                auto row = db.Table<Schema::Request>().Key(id);
                row.Update(NIceDb::TUpdate<Schema::Request::Owner>(owner),
                           NIceDb::TUpdate<Schema::Request::Order>(order),
                           NIceDb::TUpdate<Schema::Request::Priority>(priority),
                           NIceDb::TUpdate<Schema::Request::Content>(requestStr));

                Self->AuditLog(ctx, TStringBuilder() << "Store request"
                    << ": id# " << id
                    << ", owner# " << owner
                    << ", order# " << order
                    << ", priority# " << priority
                    << ", body# " << requestStr);

                if (Scheduled->Request.GetEvictVDisks()) {
                    for (const auto &action : Scheduled->Request.GetActions()) {
                        auto ret = Self->SetHostMarker(action.GetHost(), NKikimrCms::MARKER_DISK_FAULTY, txc, ctx);
                        std::move(ret.begin(), ret.end(), std::back_inserter(UpdateMarkers));
                    }
                }
            } else {
                db.Table<Schema::Request>().Key(id).Delete();

                Self->AuditLog(ctx, TStringBuilder() << "Remove request"
                    << ": id# " << id
                    << ", owner# " << owner);
            }
        }

        Self->PersistNodeTenants(txc, ctx);
        return true;
    }

    void Complete(const TActorContext &ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "TTxStorePermissions complete");

        Self->Reply(Request.Get(), Response, ctx);
        Self->SchedulePermissionsCleanup(ctx);
        Self->SentinelUpdateHostMarkers(std::move(UpdateMarkers), ctx);
    }

private:
    THolder<IEventBase> Request;
    TAutoPtr<IEventHandle> Response;
    TString Owner;
    TString RequestId;
    i32 Priority;
    TAutoPtr<TRequestInfo> Scheduled;
    const TMaybe<TString> MaintenanceTaskId;
    ui64 NextPermissionId;
    ui64 NextRequestId;
    TVector<TEvSentinel::TEvUpdateHostMarkers::THostMarkers> UpdateMarkers;
};

ITransaction *TCms::CreateTxStorePermissions(THolder<IEventBase> req, TAutoPtr<IEventHandle> resp,
        const TString &owner, const TString &requestId, i32 priority, TAutoPtr<TRequestInfo> scheduled,
        const TMaybe<TString> &maintenanceTaskId)
{
    return new TTxStorePermissions(this, std::move(req), std::move(resp), owner, requestId, priority, std::move(scheduled), maintenanceTaskId);
}

} // namespace NKikimr::NCms
