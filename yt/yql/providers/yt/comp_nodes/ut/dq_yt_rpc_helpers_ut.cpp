#include <yt/yql/providers/yt/comp_nodes/dq/dq_yt_rpc_helpers.h>

#include <yt/cpp/mapreduce/interface/format.h>

#include <library/cpp/testing/common/scope.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYql::NDqs {

Y_UNIT_TEST_SUITE(TDqRpcReadRequests) {
    Y_UNIT_TEST(RowAndBlockRequestTimeouts) {
        ::NTesting::TScopedEnvironment flag("YQL_YT_USE_LOCAL_JOB_PROXY_FOR_TABLE_READS", "true");
        ::NTesting::TScopedEnvironment address("YQL_YT_JOB_PROXY_ADDRESS", "test-cluster");
        ::NTesting::TScopedEnvironment socket("YT_JOB_PROXY_SOCKET_PATH", "/unused/rpc.sock");

        const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>> tables{
            {NYT::TRichYPath("//tmp/input"), NYT::TFormat::YsonBinary()},
        };
        using NYT::NApi::NRpcProxy::NProto::ERowsetFormat;
        for (bool isArrow : {false, true}) {
            for (auto timeout : {TDuration::Zero(), TDuration::MilliSeconds(1250), TDuration::Seconds(120), TDuration::Seconds(600)}) {
                const auto settings = CreateInputStreams(
                    isArrow,
                    /*token*/ "",
                    "test-cluster",
                    timeout.MilliSeconds(),
                    /*unordered*/ false,
                    tables,
                    NYT::TNode());
                UNIT_ASSERT_VALUES_EQUAL(settings->Requests.size(), 1);
                const auto& request = settings->Requests.front();
                UNIT_ASSERT(request->desired_rowset_format() == (isArrow ? ERowsetFormat::RF_ARROW : ERowsetFormat::RF_FORMAT));
                UNIT_ASSERT_VALUES_EQUAL(request->GetTimeout().value(), TDuration::Hours(24));
                UNIT_ASSERT_VALUES_EQUAL(request->ClientAttachmentsStreamingParameters().ReadTimeout.value(), timeout);
                UNIT_ASSERT_VALUES_EQUAL(request->ClientAttachmentsStreamingParameters().WriteTimeout.value(), timeout);
                UNIT_ASSERT_VALUES_EQUAL(request->ServerAttachmentsStreamingParameters().ReadTimeout.value(), TDuration::Seconds(300));
                UNIT_ASSERT_VALUES_EQUAL(request->ServerAttachmentsStreamingParameters().WriteTimeout.value(), timeout);
            }
        }
    }
}

} // namespace NYql::NDqs
