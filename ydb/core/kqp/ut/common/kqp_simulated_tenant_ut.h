#pragma once

#include <ydb/core/base/tabletid.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/testlib/basics/core/helpers.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/public/api/protos/ydb_cms.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

// Tests::TTenants::CreateTenant blocks the test thread on futures that only the
// dispatching test thread itself can complete when the runtime is simulated, so the
// same steps are driven through the runtime here.
inline void CreateTenantInSimulatedRuntime(NActors::TTestActorRuntime& runtime, Tests::TTenants& tenants,
    const TString& path, const TString& poolKind)
{
    using TEvCreateDatabaseRequest = NGRpcService::TGrpcRequestOperationCall<
        Ydb::Cms::CreateDatabaseRequest, Ydb::Cms::CreateDatabaseResponse>;

    Ydb::Cms::CreateDatabaseRequest request;
    request.set_path(path);
    auto* storage = request.mutable_resources()->add_storage_units();
    storage->set_unit_kind(poolKind);
    storage->set_count(1);

    auto response = runtime.WaitFuture(NRpcService::DoLocalRpc<TEvCreateDatabaseRequest>(
        std::move(request), "", "", runtime.GetActorSystem(0)));
    UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.DebugString());

    tenants.Run(path, 1);

    const auto sender = runtime.AllocateEdgeActor();
    Ydb::Cms::GetDatabaseStatusResult status;
    for (ui32 attempt = 0; attempt < 300; ++attempt) {
        auto statusRequest = std::make_unique<NConsole::TEvConsole::TEvGetTenantStatusRequest>();
        statusRequest->Record.MutableRequest()->set_path(path);
        runtime.SendToPipe(MakeConsoleID(), sender, statusRequest.release(), 0, GetPipeConfigWithRetries());

        auto reply = runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvGetTenantStatusResponse>(sender, TDuration::Seconds(30));
        UNIT_ASSERT_C(reply, "No status of the database " << path);
        reply->Get()->Record.GetResponse().operation().result().UnpackTo(&status);
        if (status.state() == Ydb::Cms::GetDatabaseStatusResult::RUNNING) {
            return;
        }

        runtime.SimulateSleep(TDuration::MilliSeconds(100));
    }

    UNIT_FAIL("The database " << path << " is not running: " << status.DebugString());
}

} // namespace NKikimr::NKqp
