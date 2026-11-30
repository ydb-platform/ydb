#include "walle.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/cms/cms.h>
#include <ydb/core/mon/mon.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/mon.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS

namespace NKikimr::NCms {

using namespace NKikimrCms;

class TWalleCrateTaskHandler : public TActorBootstrapped<TWalleCrateTaskHandler> {
public:
    using TBase = TActorBootstrapped<TWalleCrateTaskHandler>;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::CMS_SERVICE_PROXY;
    }

    TWalleCrateTaskHandler(NMon::TEvHttpInfo::TPtr &event)
        : RequestEvent(event)
    {
    }

    void Bootstrap(const TActorContext &ctx) {
        NMon::TEvHttpInfo *msg = RequestEvent->Get();

        TString path {msg->Request.GetPathInfo().substr(strlen(WALLE_API_URL_PREFIX))};

        if (path == "tasks") {
            if (msg->Request.GetMethod() == HTTP_METHOD_GET)
                ProcessListTasksRequest(ctx);
            else if (msg->Request.GetMethod() == HTTP_METHOD_POST)
                ProcessCreateTasksRequest(msg->Request, ctx);
            else
                ReplyWithError("HTTP/1.1 405 Method Not Allowed\r\n\r\n", ctx);
        } else if (path.StartsWith("tasks/")) {
            TString id = path.substr(strlen("tasks/"));
            if (msg->Request.GetMethod() == HTTP_METHOD_GET)
                ProcessCheckTaskRequest(id, ctx);
            else if (msg->Request.GetMethod() == HTTP_METHOD_DELETE)
                ProcessRemoveTaskRequest(id, ctx);
            else
                ReplyWithError("HTTP/1.1 405 Method Not Allowed\r\n\r\n", ctx);
        } else {
            ReplyWithError(NMonitoring::HTTPNOTFOUND, ctx);
        }
    }

private:
    //////////////////////////////////////////////
    // Create task
    //////////////////////////////////////////////
    void ProcessCreateTasksRequest(const NMonitoring::IMonHttpRequest &http, const TActorContext &ctx) {
        NJson::TJsonValue json;

        try {
            ReadJsonTree(http.GetPostContent(), &json, true);
        } catch (yexception e) {
            ReplyWithError(TString("HTTP/1.1 400 Bad Request\r\n\r\nCan't parse provided JSON: ") + e.what(), ctx);
            return;
        }

        TAutoPtr<TEvCms::TEvWalleCreateTaskRequest> request = new TEvCms::TEvWalleCreateTaskRequest;
        auto map = json.GetMap();

        request->Record.SetTaskId(map["id"].GetString());
        request->Record.SetType(map["type"].GetString());
        request->Record.SetIssuer(map["issuer"].GetString());
        request->Record.SetAction(map["action"].GetString());

        if (map.contains("drain_data")) {
            if (!map["drain_data"].IsBoolean()) {
                ReplyWithError("HTTP/1.1 400 Bad Request\r\n\r\ndrain_data must be a boolean", ctx);
                return;
            }
            request->Record.SetDrainData(map["drain_data"].GetBoolean());
        }

        if (map.contains("drain_policy")) {
            if (!map["drain_policy"].IsMap()) {
                ReplyWithError("HTTP/1.1 400 Bad Request\r\n\r\ndrain_policy must be an object", ctx);
                return;
            }
            if (!request->Record.GetDrainData()) {
                ReplyWithError("HTTP/1.1 400 Bad Request\r\n\r\ndrain_policy requires drain_data=true", ctx);
                return;
            }
            auto *policy = request->Record.MutableDrainPolicy();
            for (const auto &[name, value] : map["drain_policy"].GetMap()) {
                if (name != "allow_static_vdisks_to_remain" && name != "wait_for_donor_vdisks_release") {
                    ReplyWithError(TString("HTTP/1.1 400 Bad Request\r\n\r\nUnknown drain_policy field: ") + name, ctx);
                    return;
                }
                if (!value.IsBoolean()) {
                    ReplyWithError(TString("HTTP/1.1 400 Bad Request\r\n\r\ndrain_policy.") + name + " must be a boolean", ctx);
                    return;
                }
                if (name == "allow_static_vdisks_to_remain") {
                    policy->SetAllowStaticVDisksToRemain(value.GetBoolean());
                } else {
                    policy->SetWaitForDonorVDisksRelease(value.GetBoolean());
                }
            }
        }

        auto &hosts = map["hosts"].GetArray();
        for (auto &host : hosts)
            *request->Record.AddHosts() = host.GetString();

        const auto &params = http.GetParams();
        if (params.contains("dry_run"))
            request->Record.SetDryRun(params.find("dry_run")->second == "true");

        CreateCmsPipe(ctx);
        if (request->Record.GetDrainData()) {
            CreateTaskRequest = request.Release();
        } else {
            NTabletPipe::SendData(ctx, CmsPipe, request.Release());
        }
        Become(&TThis::StateCreateTask, ctx, TDuration::Seconds(60), new TEvents::TEvWakeup());
    }

    STFUNC(StateCreateTask) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvCms::TEvWalleCreateTaskResponse, Handle);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);
            HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            CFunc(TEvents::TSystem::Wakeup, Timeout);
        default:
            YDB_LOG_DEBUG_CTX(*TlsActivationContext, "TWalleApiHandler::StateCreateTask ignored event",
                {"type", ev->GetTypeRewrite()},
                {"ev", ev->ToString()});
        }
    }

    void Reply(const TWalleCreateTaskResponse &resp, const TActorContext &ctx) {
        TString status;
        if (!CheckStatus(resp.GetStatus(), status, false, ctx))
            return;

        NJson::TJsonValue hosts(NJson::JSON_ARRAY);
        for (auto &host : resp.GetHosts())
            hosts.AppendValue(host);
        NJson::TJsonValue map;
        map.InsertValue("id", resp.GetTaskId());
        map.InsertValue("hosts", hosts);
        map.InsertValue("status", status);
        map.InsertValue("message", resp.GetStatus().GetReason());

        Reply(WriteJson(map), ctx);
    }

    void Handle(TEvCms::TEvWalleCreateTaskResponse::TPtr &ev, const TActorContext &ctx) {
        Reply(ev->Get()->Record, ctx);
    }

    //////////////////////////////////////////////
    // List tasks
    //////////////////////////////////////////////
    void ProcessListTasksRequest(const TActorContext &ctx) {
        TAutoPtr<TEvCms::TEvWalleListTasksRequest> request = new TEvCms::TEvWalleListTasksRequest;

        CreateCmsPipe(ctx);
        NTabletPipe::SendData(ctx, CmsPipe, request.Release());
        Become(&TThis::StateListTasks, ctx, TDuration::Seconds(60), new TEvents::TEvWakeup());
    }

    STFUNC(StateListTasks) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvCms::TEvWalleListTasksResponse, Handle);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);
            HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            CFunc(TEvents::TSystem::Wakeup, Timeout);
        default:
            YDB_LOG_DEBUG_CTX(*TlsActivationContext, "TWalleApiHandler::StateListTasks ignored event",
                {"type", ev->GetTypeRewrite()},
                {"ev", ev->ToString()});
        }
    }

    void Reply(const TWalleListTasksResponse &resp, const TActorContext &ctx) {
        NJson::TJsonValue tasks(NJson::JSON_ARRAY);
        for (auto &task : resp.GetTasks()) {
            NJson::TJsonValue hosts(NJson::JSON_ARRAY);
            for (auto &host : task.GetHosts())
                hosts.AppendValue(host);
            NJson::TJsonValue map;
            map.InsertValue("id", task.GetTaskId());
            map.InsertValue("hosts", hosts);
            map.InsertValue("status", task.GetStatus());

            tasks.AppendValue(map);
        }

        NJson::TJsonValue res;
        res.InsertValue("result", tasks);

        Reply(WriteJson(res), ctx);
    }

    void Handle(TEvCms::TEvWalleListTasksResponse::TPtr &ev, const TActorContext &ctx) {
        Reply(ev->Get()->Record, ctx);
    }

    //////////////////////////////////////////////
    // Check task
    //////////////////////////////////////////////
    void ProcessCheckTaskRequest(const TString &id, const TActorContext &ctx) {
        TAutoPtr<TEvCms::TEvWalleCheckTaskRequest> request = new TEvCms::TEvWalleCheckTaskRequest;
        request->Record.SetTaskId(id);

        CreateCmsPipe(ctx);
        NTabletPipe::SendData(ctx, CmsPipe, request.Release());
        Become(&TThis::StateCheckTask, ctx, TDuration::Seconds(60), new TEvents::TEvWakeup());
    }

    STFUNC(StateCheckTask) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvCms::TEvWalleCheckTaskResponse, Handle);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);
            HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            CFunc(TEvents::TSystem::Wakeup, Timeout);
        default:
            YDB_LOG_DEBUG_CTX(*TlsActivationContext, "TWalleApiHandler::StateCheckTask ignored event",
                {"type", ev->GetTypeRewrite()},
                {"ev", ev->ToString()});
        }
    }

    void Reply(const TWalleCheckTaskResponse &resp, const TActorContext &ctx) {
        TString status;
        if (!CheckStatus(resp.GetStatus(), status, true, ctx))
            return;

        NJson::TJsonValue hosts(NJson::JSON_ARRAY);
        for (auto &host : resp.GetTask().GetHosts())
            hosts.AppendValue(host);
        NJson::TJsonValue map;
        map.InsertValue("id", resp.GetTask().GetTaskId());
        map.InsertValue("hosts", hosts);
        map.InsertValue("status", status);
        map.InsertValue("message", resp.GetStatus().GetReason());

        Reply(WriteJson(map), ctx);
    }

    void Handle(TEvCms::TEvWalleCheckTaskResponse::TPtr &ev, const TActorContext &ctx) {
        Reply(ev->Get()->Record, ctx);
    }

    //////////////////////////////////////////////
    // Remove task
    //////////////////////////////////////////////
    void ProcessRemoveTaskRequest(const TString &id, const TActorContext &ctx) {
        TAutoPtr<TEvCms::TEvWalleRemoveTaskRequest> request = new TEvCms::TEvWalleRemoveTaskRequest;
        request->Record.SetTaskId(id);

        CreateCmsPipe(ctx);
        NTabletPipe::SendData(ctx, CmsPipe, request.Release());
        Become(&TThis::StateRemoveTask, ctx, TDuration::Seconds(60), new TEvents::TEvWakeup());
    }

    STFUNC(StateRemoveTask) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvCms::TEvWalleRemoveTaskResponse, Handle);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);
            HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            CFunc(TEvents::TSystem::Wakeup, Timeout);
        default:
            YDB_LOG_DEBUG_CTX(*TlsActivationContext, "TWalleApiHandler::StateRemoveTask ignored event",
                {"type", ev->GetTypeRewrite()},
                {"ev", ev->ToString()});
        }
    }

    void Reply(const TWalleRemoveTaskResponse &resp, const TActorContext &ctx) {
        TString status;
        if (!CheckStatus(resp.GetStatus(), status, true, ctx))
            return;

        Reply("", ctx);
    }

    void Handle(TEvCms::TEvWalleRemoveTaskResponse::TPtr &ev, const TActorContext &ctx) {
        Reply(ev->Get()->Record, ctx);
    }

    //////////////////////////////////////////////
    // Common section
    //////////////////////////////////////////////
    bool CheckStatus(const TStatus &status, TString &out, bool use404, const TActorContext &ctx) {
        if (status.GetCode() == TStatus::OK
            || status.GetCode() == TStatus::ALLOW) {
            out = "ok";
            return true;
        }

        if (status.GetCode() == TStatus::DISALLOW_TEMP) {
            out = "in-process";
            return true;
        }

        if (status.GetCode() == TStatus::DISALLOW) {
            out = "rejected";
            return true;
        }

        if (status.GetCode() == TStatus::WRONG_REQUEST) {
            TString err;
            if (use404)
                err = NMonitoring::HTTPNOTFOUND;
            else
                err = Sprintf("HTTP/1.1 400 Bad Request\r\n\r\n%s", status.GetReason().data());
            ReplyWithError(err, ctx);
            return false;
        }

        if (status.GetCode() == TStatus::ERROR_TEMP) {
            auto err = Sprintf("HTTP/1.1 503 Service Unavailable\r\n\r\n%s", status.GetReason().data());
            ReplyWithError(err, ctx);
            return false;
        }

        auto err = Sprintf("HTTP/1.1 500 Internal Server Error\r\n\r\n%s", status.GetReason().data());
        ReplyWithError(err, ctx);
        return false;
    }

    void ReplyWithError(const TString &err, const TActorContext &ctx) {
        return ReplyAndDie(err, ctx);
    }

    void Reply(const TString &json, const TActorContext &ctx) {
        const TString header = json ? NMonitoring::HTTPOKJSON : NMonitoring::HTTPNOCONTENT;
        return ReplyAndDie(header + json, ctx);
    }

    void ReplyAndDie(const TString &data, const TActorContext &ctx) {
        AuditLog("Wall-E handler", RequestEvent, data, ctx);
        ctx.Send(RequestEvent->Sender, new NMon::TEvHttpInfoRes(data, 0, NMon::IEvHttpInfoRes::EContentType::Custom));
        Die(ctx);
    }

    void Die(const TActorContext &ctx) override {
        NTabletPipe::CloseClient(ctx, CmsPipe);
        TBase::Die(ctx);
    }

    void Timeout(const TActorContext &ctx) {
        ReplyWithError(TString("HTTP/1.1 408 Request Timeout\r\n\r\nCMS request timeout"), ctx);
    }

    void CreateCmsPipe(const TActorContext &ctx) {
        Y_ABORT_UNLESS(!CmsPipe);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = {
            .MinRetryTime = TDuration::MilliSeconds(10),
            .MaxRetryTime = TDuration::Seconds(10),
        };
        CmsPipe = ctx.RegisterWithSameMailbox(NTabletPipe::CreateClient(ctx.SelfID, MakeCmsID(), pipeConfig));
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev, const TActorContext &ctx) {
        TEvTabletPipe::TEvClientConnected *msg = ev->Get();

        if (msg->ClientId != CmsPipe) {
            return;
        }

        if (msg->Status != NKikimrProto::OK) {
            HandlePipeDestroyed(ctx);
            return;
        }

        if (CreateTaskRequest) {
            NKikimrCms::TVersionInfo versionInfo;
            if (!versionInfo.ParseFromString(msg->VersionInfo) || !versionInfo.GetSupportWalleDrainData()) {
                ReplyWithError("HTTP/1.1 400 Bad Request\r\n\r\nCMS does not support drain_data", ctx);
                return;
            }
            if (CreateTaskRequest->Record.HasDrainPolicy() && !versionInfo.GetSupportWalleDrainPolicy()) {
                ReplyWithError("HTTP/1.1 400 Bad Request\r\n\r\nCMS does not support drain_policy", ctx);
                return;
            }
            if (CreateTaskRequest->Record.GetDrainPolicy().GetWaitForDonorVDisksRelease()
                && !versionInfo.GetSupportWalleDonorVDisksRelease()) {
                ReplyWithError("HTTP/1.1 400 Bad Request\r\n\r\nCMS does not support drain_policy.wait_for_donor_vdisks_release", ctx);
                return;
            }
            NTabletPipe::SendData(ctx, CmsPipe, CreateTaskRequest.Release());
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr &ev, const TActorContext &ctx) {
        TEvTabletPipe::TEvClientDestroyed *msg = ev->Get();

        if (msg->ClientId != CmsPipe) {
            return;
        }

        HandlePipeDestroyed(ctx);
    }

    void HandlePipeDestroyed(const TActorContext &ctx) {
        YDB_LOG_WARN_CTX(ctx, "TWalleApiHandler::HandlePipeDestroyed");

        NTabletPipe::CloseAndForgetClient(SelfId(), CmsPipe);
        Bootstrap(ctx);
    }

    NMon::TEvHttpInfo::TPtr RequestEvent;
    TAutoPtr<TEvCms::TEvWalleCreateTaskRequest> CreateTaskRequest;
    TActorId CmsPipe;
};

IActor *CreateWalleApiHandler(NMon::TEvHttpInfo::TPtr &event) {
    return new TWalleCrateTaskHandler(event);
}

} // namespace NKikimr::NCms
