#include <ydb/core/nbs/cloud/blockstore/libs/icv2/service/config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/service/service.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/scheduler.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/timer.h>
#include <ydb/core/nbs/cloud/storage/core/libs/diagnostics/logging.h>

#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service/service_test.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/network/socket.h>

#include <arpa/inet.h>

namespace NYdb::NBS::NBlockStore::NIcV2 {

namespace {

ui32 PickFreePort()
{
    SOCKET sock = socket(AF_INET6, SOCK_STREAM, 0);
    UNIT_ASSERT(sock != INVALID_SOCKET);
    sockaddr_in6 addr{};
    addr.sin6_family = AF_INET6;
    addr.sin6_addr = in6addr_any;
    UNIT_ASSERT_VALUES_EQUAL(
        bind(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)),
        0);
    socklen_t size = sizeof(addr);
    UNIT_ASSERT_VALUES_EQUAL(
        getsockname(sock, reinterpret_cast<sockaddr*>(&addr), &size),
        0);
    const ui32 port = ntohs(addr.sin6_port);
    close(sock);
    UNIT_ASSERT(port);
    return port;
}

Y_UNIT_TEST_SUITE(TNbsIcv2ServiceTest)
{
    Y_UNIT_TEST(ShouldRejectInvalidConfiguration)
    {
        auto logging = CreateLoggingService("console");
        auto timer = CreateWallClockTimer();
        auto scheduler = CreateScheduler(timer);
        auto service =
            std::make_shared<NNbs1CompatApi::NBlockStore::TTestService>();
        NKikimrConfig::TNbsIcv2Config proto;
        proto.SetEnabled(true);
        proto.SetPort(0);
        auto [created, error] = CreateService(
            TNbsIcv2Config(proto),
            service,
            timer,
            scheduler,
            logging,
            {});
        UNIT_ASSERT(!created);
        UNIT_ASSERT_VALUES_EQUAL(error.GetCode(), E_ARGUMENT);
    }

    Y_UNIT_TEST(ShouldStartAndStopTheListener)
    {
        auto logging = CreateLoggingService("console");
        auto timer = CreateWallClockTimer();
        auto scheduler = CreateScheduler(timer);
        scheduler->Start();
        auto service =
            std::make_shared<NNbs1CompatApi::NBlockStore::TTestService>();
        NKikimrConfig::TNbsIcv2Config proto;
        proto.SetEnabled(true);
        proto.SetListenAddress("::");
        proto.SetPort(PickFreePort());
        auto [created, error] = CreateService(
            TNbsIcv2Config(proto),
            service,
            timer,
            scheduler,
            logging,
            {});
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        created->Start();
        UNIT_ASSERT(!HasError(created->GetError()));
        UNIT_ASSERT_VALUES_EQUAL(
            created->GetAddress().GetPort(),
            proto.GetPort());
        created->Stop();
        created->Stop();
        scheduler->Stop();
    }
}

}   // namespace

}   // namespace NYdb::NBS::NBlockStore::NIcV2
