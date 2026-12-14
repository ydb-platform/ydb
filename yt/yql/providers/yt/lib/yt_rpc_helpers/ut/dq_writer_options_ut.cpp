#include <yt/yql/providers/yt/lib/yt_rpc_helpers/dq_writer_options.h>
#include <yt/yql/providers/yt/lib/yt_rpc_helpers/yt_rpc_writer.h>

#include <library/cpp/testing/common/scope.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/yson/node/node_io.h>

#include <util/generic/yexception.h>

namespace NYql::NDqs {

    Y_UNIT_TEST_SUITE(TDqWriterQueryOptions) {
        Y_UNIT_TEST(RoundTripBothTransports) {
            for (bool useRpcWriter : {false, true}) {
                const auto serialized = SerializeDqWriterOptions(useRpcWriter);
                const auto document = NYT::NodeFromYsonString(serialized);
                UNIT_ASSERT(document.IsMap());
                UNIT_ASSERT_VALUES_EQUAL(document.AsMap().size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(document["use_rpc_writer"].AsBool(), useRpcWriter);
                const auto parsed = ParseDqWriterOptions(serialized);
                UNIT_ASSERT_VALUES_EQUAL(parsed, useRpcWriter);
            }
        }

        Y_UNIT_TEST(RejectsMissingOrMistypedFields) {
            for (const TStringBuf options : {
                     "[]",
                     "{}",
                     "{unknown=%true;}",
                     "{use_rpc_writer=\"true\";}",
                     "{use_rpc_writer=1;}",
                     "{use_rpc_writer=%true;unknown=%true;}"}) {
                UNIT_ASSERT_EXCEPTION(ParseDqWriterOptions(options), yexception);
            }
        }

        Y_UNIT_TEST(LocalRouteAvailabilityDoesNotForceRpcTransport) {
            ::NTesting::TScopedEnvironment local("YQL_YT_USE_LOCAL_JOB_PROXY_FOR_TABLE_WRITES", "true");
            UNIT_ASSERT(GetLocalRpcWriterSetting());
            UNIT_ASSERT(!ResolveRpcWriterSetting(Nothing()));
            UNIT_ASSERT(!ResolveRpcWriterSetting(false));
            UNIT_ASSERT(ResolveRpcWriterSetting(true));
        }

        Y_UNIT_TEST(SelectsRpcOnlyWhenRequestedAndAvailable) {
            UNIT_ASSERT(ShouldUseRpcWriter(/*rpcRequested=*/true, /*rpcAvailable=*/true));
            UNIT_ASSERT(!ShouldUseRpcWriter(/*rpcRequested=*/true, /*rpcAvailable=*/false));
            UNIT_ASSERT(!ShouldUseRpcWriter(/*rpcRequested=*/false, /*rpcAvailable=*/true));
            UNIT_ASSERT_VALUES_EQUAL(ShouldUseRpcWriter(/*rpcRequested=*/true), IsRpcWriterAvailable());
        }

        Y_UNIT_TEST(LocalRpcRouteRequiresFlagAndMatchingSocketContext) {
            const struct {
                const char* Flag;
                const char* ProxyAddress;
                const char* SocketPath;
                const char* ExpectedSocketPath;
            } cases[] = {
                {"false", "cluster", "/job/rpc.sock", ""},
                {"true", "cluster", "/job/rpc.sock", "/job/rpc.sock"},
                {"true", "other-cluster", "/job/rpc.sock", ""},
                {"true", "", "/job/rpc.sock", ""},
                {"true", "cluster", "", ""},
            };
            for (const auto& test : cases) {
                ::NTesting::TScopedEnvironment flag("YQL_YT_USE_LOCAL_JOB_PROXY_FOR_TABLE_WRITES", test.Flag);
                ::NTesting::TScopedEnvironment address("YQL_YT_JOB_PROXY_ADDRESS", test.ProxyAddress);
                ::NTesting::TScopedEnvironment socket("YT_JOB_PROXY_SOCKET_PATH", test.SocketPath);
                UNIT_ASSERT_VALUES_EQUAL(GetLocalRpcWriterSocketPath("cluster"), test.ExpectedSocketPath);
            }
        }

    } // Y_UNIT_TEST_SUITE(TDqWriterQueryOptions)

} // namespace NYql::NDqs
