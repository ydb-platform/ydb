#include "cms_impl.h"
#include "scheme.h"

#include <google/protobuf/text_format.h>

#include <library/cpp/svnversion/svnversion.h>

#include <util/system/hostname.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS

namespace NKikimr::NCms {

namespace {

template<typename T>
bool ParseFromStringSafe(const TString& input, T* output) {
    google::protobuf::TextFormat::Parser parser;
    parser.AllowUnknownField(true);
    return parser.ParseFromString(input, output);
}

} // anonymous namespace

class TCms::TTxLoadState : public TTransactionBase<TCms> {
public:
    TTxLoadState(TCms *self)
        : TBase(self)
    {
    }

     TTxType GetTxType() const override { return TXTYPE_LOAD_STATE; }

    bool Execute(TTransactionContext &txc, const TActorContext &ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "TTxLoadState Execute");

        auto state = Self->State;
        NIceDb::TNiceDb db(txc.DB);

        if (!db.Precharge<Schema>())
            return false;

        auto paramRow = db.Table<Schema::Param>().Key(Schema::Param::Key).Select<Schema::Param::TColumns>();
        auto permissionRowset = db.Table<Schema::Permission>().Range().Select<Schema::Permission::TColumns>();
        auto requestRowset = db.Table<Schema::Request>().Range().Select<Schema::Request::TColumns>();
        auto walleTaskRowset = db.Table<Schema::WalleTask>().Range().Select<Schema::WalleTask::TColumns>();
        auto maintenanceTasksRowset = db.Table<Schema::MaintenanceTasks>().Range().Select<Schema::MaintenanceTasks::TColumns>();
        auto notificationRowset = db.Table<Schema::Notification>().Range().Select<Schema::Notification::TColumns>();
        auto nodeTenantRowset = db.Table<Schema::NodeTenant>().Range().Select<Schema::NodeTenant::TColumns>();
        auto hostMarkersRowset = db.Table<Schema::HostMarkers>().Range().Select<Schema::HostMarkers::TColumns>();
        auto logRowset = db.Table<Schema::LogRecords>().Range().Select<Schema::LogRecords::Timestamp>();
        auto ddiskInfoRowset = db.Table<Schema::DDiskInfo>().Range().Select<Schema::DDiskInfo::TColumns>();

        if (!paramRow.IsReady()
            || !permissionRowset.IsReady()
            || !requestRowset.IsReady()
            || !walleTaskRowset.IsReady()
            || !maintenanceTasksRowset.IsReady()
            || !notificationRowset.IsReady()
            || !hostMarkersRowset.IsReady()
            || !logRowset.IsReady()
            || !ddiskInfoRowset.IsReady())
            return false;

        NKikimrCms::TCmsConfig config;
        if (paramRow.IsValid()) {
            FirstBoot = false;

            state->NextPermissionId = paramRow.GetValueOrDefault<Schema::Param::NextPermissionID>(1);
            state->NextRequestId = paramRow.GetValueOrDefault<Schema::Param::NextRequestID>(1);
            state->NextNotificationId = paramRow.GetValueOrDefault<Schema::Param::NextNotificationID>(1);
            state->FirstBootTimestamp = TInstant::MicroSeconds(paramRow.GetValueOrDefault<Schema::Param::FirstBootTimestamp>(0));
            config = paramRow.GetValueOrDefault<Schema::Param::Config>(NKikimrCms::TCmsConfig());

            YDB_LOG_DEBUG_CTX(ctx, "Loaded config",
                {"config", config.ShortDebugString()});
        } else {
            FirstBoot = true;

            state->NextPermissionId = 1;
            state->NextRequestId = 1;
            state->NextNotificationId = 1;
            state->FirstBootTimestamp = ctx.Now();

            YDB_LOG_DEBUG_CTX(ctx, "Using default config");
        }
        state->ConfigProto = config;
        state->Config.Deserialize(config);

        if (!logRowset.EndOfSet())
            state->LastLogRecordTimestamp
                = Max<ui64>() - logRowset.GetValue<Schema::LogRecords::Timestamp>();

        state->WalleTasks.clear();
        state->WalleRequests.clear();
        state->MaintenanceTasks.clear();
        state->MaintenanceRequests.clear();
        state->Permissions.clear();
        state->ScheduledRequests.clear();
        state->Notifications.clear();
        state->DDiskInfo.clear();

        while (!ddiskInfoRowset.EndOfSet()) {
            const ui64 tabletId = ddiskInfoRowset.GetValue<Schema::DDiskInfo::TabletId>();
            state->DDiskInfo.emplace(tabletId, TCmsDDiskInfo{
                .Revision = ddiskInfoRowset.GetValueOrDefault<Schema::DDiskInfo::Revision>(0),
                .LastChangedAt = TInstant::MicroSeconds(ddiskInfoRowset.GetValueOrDefault<Schema::DDiskInfo::LastChangedAt>(0)),
                .State = ddiskInfoRowset.GetValueOrDefault<Schema::DDiskInfo::State>()
            });

            if (!ddiskInfoRowset.Next())
                return false;
        }

        while (!requestRowset.EndOfSet()) {
            TString id = requestRowset.GetValue<Schema::Request::ID>();
            TString owner = requestRowset.GetValue<Schema::Request::Owner>();
            ui64 order = requestRowset.GetValue<Schema::Request::Order>();
            i32 priority = requestRowset.GetValueOrDefault<Schema::Request::Priority>();
            TString requestStr = requestRowset.GetValue<Schema::Request::Content>();

            TRequestInfo request;
            request.RequestId = id;
            request.Owner = owner;
            request.Order = order;
            request.Priority = priority;
            ParseFromStringSafe(requestStr, &request.Request);

            YDB_LOG_DEBUG_CTX(ctx, "Loaded request",
                {"requestId", id},
                {"owner", owner},
                {"request", requestStr});

            state->ScheduledRequests.emplace(id, request);

            if (!requestRowset.Next())
                return false;
        }

        while (!walleTaskRowset.EndOfSet()) {
            TString taskId = walleTaskRowset.GetValue<Schema::WalleTask::TaskID>();
            TString requestId = walleTaskRowset.GetValue<Schema::WalleTask::RequestID>();

            TTaskInfo task;
            task.TaskId = taskId;
            task.RequestId = requestId;
            state->WalleRequests.emplace(requestId, taskId);
            state->WalleTasks.emplace(taskId, task);

            YDB_LOG_DEBUG_CTX(ctx, "Loaded Wall-E task",
                {"taskId", taskId},
                {"requestId", requestId});

            if (!walleTaskRowset.Next())
                return false;
        }

        while (!maintenanceTasksRowset.EndOfSet()) {
            TString taskId = maintenanceTasksRowset.GetValue<Schema::MaintenanceTasks::TaskID>();
            TString requestId = maintenanceTasksRowset.GetValue<Schema::MaintenanceTasks::RequestID>();
            TString owner = maintenanceTasksRowset.GetValue<Schema::MaintenanceTasks::Owner>();
            bool hasSingleCompositeActionGroup = maintenanceTasksRowset.GetValue<Schema::MaintenanceTasks::HasSingleCompositeActionGroup>();
            ui64 createTime = maintenanceTasksRowset.GetValue<Schema::MaintenanceTasks::CreateTime>();
            ui64 lastRefreshTime = maintenanceTasksRowset.GetValue<Schema::MaintenanceTasks::LastRefreshTime>();
            ui32 maxInflightActions =
                maintenanceTasksRowset.GetValueOrDefault<Schema::MaintenanceTasks::MaxInflightActions>(0);

            state->MaintenanceRequests.emplace(requestId, taskId);
            state->MaintenanceTasks.emplace(taskId, TTaskInfo{
                .TaskId = taskId,
                .RequestId = requestId,
                .Owner = owner,
                .HasSingleCompositeActionGroup = hasSingleCompositeActionGroup,
                .CreateTime = TInstant::MicroSeconds(createTime),
                .LastRefreshTime = TInstant::MicroSeconds(lastRefreshTime),
                .MaxInflightActions = maxInflightActions
            });

            YDB_LOG_DEBUG_CTX(ctx, "Loaded maintenance task",
                {"taskId", taskId},
                {"requestId", requestId});

            if (!maintenanceTasksRowset.Next())
                return false;
        }

        while (!permissionRowset.EndOfSet()) {
            TString id = permissionRowset.GetValue<Schema::Permission::ID>();
            TString requestId = permissionRowset.GetValue<Schema::Permission::RequestID>();
            TString owner = permissionRowset.GetValue<Schema::Permission::Owner>();
            TString actionStr = permissionRowset.GetValue<Schema::Permission::Action>();
            ui64 deadline = permissionRowset.GetValue<Schema::Permission::Deadline>();
            i32 priority = permissionRowset.GetValue<Schema::Permission::Priority>();

            TPermissionInfo permission;
            permission.PermissionId = id;
            permission.RequestId = requestId;
            permission.Owner = owner;
            ParseFromStringSafe(actionStr, &permission.Action);
            permission.Deadline = TInstant::MicroSeconds(deadline);
            permission.Priority = priority;
            permission.EvictVDisks = permissionRowset.GetValueOrDefault<Schema::Permission::EvictVDisks>();
            if (!permissionRowset.HaveValue<Schema::Permission::EvictVDisks>()) {
                auto request = state->ScheduledRequests.find(requestId);
                if (request != state->ScheduledRequests.end() && request->second.Request.GetEvictVDisks()) {
                    // Preserve marker ownership even if a later CHECK removes the old empty request.
                    permission.EvictVDisks = true;
                    db.Table<Schema::Permission>().Key(id).Update(
                        NIceDb::TUpdate<Schema::Permission::EvictVDisks>(true));
                }
            }

            YDB_LOG_DEBUG_CTX(ctx, "Loaded permission",
                {"permissionId", id},
                {"owner", owner},
                {"deadline", TInstant::MicroSeconds(deadline).ToStringLocalUpToSeconds()},
                {"action", actionStr});

            state->Permissions.emplace(id, permission);

            if (state->WalleRequests.contains(requestId)) {
                const auto &taskId = state->WalleRequests[requestId];
                state->WalleTasks[taskId].Permissions.insert(id);

                YDB_LOG_DEBUG_CTX(ctx, "Added permission to Wall-E task",
                    {"permissionId", id},
                    {"taskId", taskId});
            }

            if (state->MaintenanceRequests.contains(requestId)) {
                const auto &taskId = state->MaintenanceRequests[requestId];
                state->MaintenanceTasks[taskId].Permissions.insert(id);

                YDB_LOG_DEBUG_CTX(ctx, "Added permission to maintenance task",
                    {"permissionId", id},
                    {"taskId", taskId});
            }

            if (!permissionRowset.Next())
                return false;
        }

        while (!notificationRowset.EndOfSet()) {
            TString id = notificationRowset.GetValue<Schema::Notification::ID>();
            TString owner = notificationRowset.GetValue<Schema::Notification::Owner>();
            TString notificationStr = notificationRowset.GetValue<Schema::Notification::NotificationProto>();

            TNotificationInfo notification;
            notification.NotificationId = id;
            notification.Owner = owner;
            ParseFromStringSafe(notificationStr, &notification.Notification);

            YDB_LOG_DEBUG_CTX(ctx, "Loaded notification",
                {"notificationId", id},
                {"owner", owner},
                {"notification", notificationStr});

            state->Notifications.emplace(id, notification);

            if (!notificationRowset.Next())
                return false;
        }

        while (!nodeTenantRowset.EndOfSet()) {
            ui32 nodeId = nodeTenantRowset.GetValue<Schema::NodeTenant::NodeId>();
            TString tenant = nodeTenantRowset.GetValue<Schema::NodeTenant::Tenant>();

            YDB_LOG_DEBUG_CTX(ctx, "Loaded tenant node",
                {"tenant", tenant},
                {"nodeId", nodeId});
            state->InitialNodeTenants[nodeId] = tenant;

            if (!nodeTenantRowset.Next())
                return false;
        }

        while (!hostMarkersRowset.EndOfSet()) {
            TString host = hostMarkersRowset.GetValue<Schema::HostMarkers::Host>();
            TVector<NKikimrCms::EMarker> markers = hostMarkersRowset.GetValue<Schema::HostMarkers::Markers>();

            state->HostMarkers[host].insert(markers.begin(), markers.end());

            if (!hostMarkersRowset.Next())
                return false;
        }

        if (!state->Downtimes.DbLoadState(txc, ctx))
            return false;

        Self->CleanupWalleTasks(ctx);

        NKikimrCms::TLogRecordData data;
        data.SetRecordType(NKikimrCms::TLogRecordData::CMS_LOADED);
        auto &rec = *data.MutableCmsLoaded();
        rec.SetHost(FQDNHostName());
        rec.SetNodeId(Self->SelfId().NodeId());
        rec.SetVersion(Sprintf("%s:%s", GetArcadiaSourceUrl(), GetArcadiaLastChange()));
        Self->Logger.DbLogData(data, txc, ctx);

        return true;
    }

    void Complete(const TActorContext &ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "TTxLoadState Complete");
        Self->Become(&TCms::StateWork);
        NKikimrCms::TVersionInfo versionInfo;
        versionInfo.SetSupportWalleDrainData(true);
        versionInfo.SetSupportDDiskDiagnostics(true);
        Self->SignalTabletActive(ctx, versionInfo.SerializeAsString());
        Self->SchedulePermissionsCleanup(ctx);
        Self->ScheduleNotificationsCleanup(ctx);
        Self->ScheduleLogCleanup(ctx);
        Self->ScheduleUpdateClusterInfo(ctx, true);
        Self->ProcessInitQueue(ctx);
        Self->StartDDiskSync(ctx);

        if (FirstBoot) {
            Self->Execute(Self->CreateTxStoreFirstBootTimestamp(), ctx);
        }
    }
private:
    bool FirstBoot = false;
};

ITransaction *TCms::CreateTxLoadState() {
    return new TTxLoadState(this);
}

} // namespace NKikimr::NCms
