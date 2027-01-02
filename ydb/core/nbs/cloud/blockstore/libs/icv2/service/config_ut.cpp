#include <ydb/core/nbs/cloud/blockstore/libs/icv2/service/config.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

namespace NYdb::NBS::NBlockStore::NIcV2 {

namespace {

Y_UNIT_TEST_SUITE(TNbsIcv2ConfigTest)
{
    Y_UNIT_TEST(ShouldUseNbs1IncomingDefaults)
    {
        NKikimrConfig::TNbsIcv2Config proto;
        proto.SetEnabled(true);
        proto.SetPort(29766);
        const TNbsIcv2Config config(proto);

        UNIT_ASSERT(config.GetEnabled());
        UNIT_ASSERT_VALUES_EQUAL(config.GetListenAddress(), "::");
        UNIT_ASSERT_VALUES_EQUAL(config.GetPort(), 29766);
        UNIT_ASSERT(!config.GetEnableXdc());
        UNIT_ASSERT_VALUES_EQUAL(
            config.GetHandshakeTimeout(),
            TDuration::Seconds(5));
        UNIT_ASSERT(!config.GetChecksumEvents());
        UNIT_ASSERT_VALUES_EQUAL(config.GetMaxIncomingConnections(), 128);
        UNIT_ASSERT_VALUES_EQUAL(config.GetMaxIncomingInflightRequests(), 1024);
        UNIT_ASSERT_VALUES_EQUAL(config.GetMaxIncomingInflightBytes(), 1_GB);
        UNIT_ASSERT_VALUES_EQUAL(config.GetMaxTotalOutputQueueBytes(), 1_GB);
        UNIT_ASSERT_VALUES_EQUAL(config.GetNetworkIoThreads(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetIncomingRequestThreads(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            config.GetWorkerSpinTimeout(),
            TDuration::MicroSeconds(100));
    }

    Y_UNIT_TEST(ShouldKeepExplicitValues)
    {
        NKikimrConfig::TNbsIcv2Config proto;
        proto.SetEnabled(true);
        proto.SetListenAddress("127.0.0.1");
        proto.SetPort(1234);
        proto.SetEnableXdc(true);
        proto.SetHandshakeTimeout(2500);
        proto.SetChecksumEvents(true);
        proto.SetMaxIncomingConnections(8);
        proto.SetMaxIncomingInflightRequests(16);
        proto.SetMaxIncomingInflightBytes(32_MB);
        proto.SetMaxTotalOutputQueueBytes(64_MB);
        proto.SetNetworkIoThreads(2);
        proto.SetIncomingRequestThreads(0);
        proto.SetWorkerSpinTimeoutUs(50);
        const TNbsIcv2Config config(proto);

        UNIT_ASSERT_VALUES_EQUAL(config.GetListenAddress(), "127.0.0.1");
        UNIT_ASSERT_VALUES_EQUAL(config.GetPort(), 1234);
        UNIT_ASSERT(config.GetEnableXdc());
        UNIT_ASSERT_VALUES_EQUAL(
            config.GetHandshakeTimeout(),
            TDuration::MilliSeconds(2500));
        UNIT_ASSERT(config.GetChecksumEvents());
        UNIT_ASSERT_VALUES_EQUAL(config.GetMaxIncomingConnections(), 8);
        UNIT_ASSERT_VALUES_EQUAL(config.GetMaxIncomingInflightRequests(), 16);
        UNIT_ASSERT_VALUES_EQUAL(config.GetMaxIncomingInflightBytes(), 32_MB);
        UNIT_ASSERT_VALUES_EQUAL(config.GetMaxTotalOutputQueueBytes(), 64_MB);
        UNIT_ASSERT_VALUES_EQUAL(config.GetNetworkIoThreads(), 2);
        UNIT_ASSERT_VALUES_EQUAL(config.GetIncomingRequestThreads(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            config.GetWorkerSpinTimeout(),
            TDuration::MicroSeconds(50));
    }
}

}   // namespace

}   // namespace NYdb::NBS::NBlockStore::NIcV2
