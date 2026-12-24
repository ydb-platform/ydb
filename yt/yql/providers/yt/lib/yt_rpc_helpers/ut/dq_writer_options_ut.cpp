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
                const auto document = MakeDqWriterOptions(useRpcWriter);
                UNIT_ASSERT(document.IsMap());
                UNIT_ASSERT_VALUES_EQUAL(document.AsMap().size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(document["use_rpc_writer"].AsBool(), useRpcWriter);
                const auto parsed = ParseDqWriterOptions(NYT::NodeToYsonString(document));
                UNIT_ASSERT_VALUES_EQUAL(parsed["use_rpc_writer"].AsBool(), useRpcWriter);
                UNIT_ASSERT(!parsed.HasKey("writer_timeout_ms"));
            }
        }

        Y_UNIT_TEST(ParsesLegacyOptions) {
            const auto rpc = ParseDqWriterOptions("{use_rpc_writer=%true;}");
            const auto http = ParseDqWriterOptions("{use_rpc_writer=%false;}");
            UNIT_ASSERT(rpc["use_rpc_writer"].AsBool());
            UNIT_ASSERT(!http["use_rpc_writer"].AsBool());
            UNIT_ASSERT(!rpc.HasKey("writer_timeout_ms"));
            UNIT_ASSERT(!http.HasKey("writer_timeout_ms"));
        }

        Y_UNIT_TEST(RoundTripExplicitWriterTimeout) {
            for (bool useRpcWriter : {false, true}) {
                for (auto timeout : {TDuration::Zero(), TDuration::MicroSeconds(500), TDuration::MicroSeconds(1500), TDuration::Seconds(600)}) {
                    const auto document = MakeDqWriterOptions(useRpcWriter, timeout);
                    const auto parsed = ParseDqWriterOptions(NYT::NodeToYsonString(document));
                    UNIT_ASSERT_VALUES_EQUAL(parsed["use_rpc_writer"].AsBool(), useRpcWriter);
                    UNIT_ASSERT_VALUES_EQUAL(parsed["writer_timeout_ms"].AsUint64(), timeout.MilliSeconds());
                }
            }
        }

        Y_UNIT_TEST(AcceptsAdditionalOptionsAndSignedMilliseconds) {
            const auto options = ParseDqWriterOptions("{use_rpc_writer=%false;writer_timeout_ms=1250;unknown=%true;}");
            UNIT_ASSERT(!options["use_rpc_writer"].AsBool());
            UNIT_ASSERT_VALUES_EQUAL(options["writer_timeout_ms"].AsUint64(), 1250u);
            UNIT_ASSERT(options["unknown"].AsBool());
        }

        Y_UNIT_TEST(RejectsMissingOrMistypedFields) {
            for (const TStringBuf options : {
                     "[]",
                     "{}",
                     "{unknown=%true;}",
                     "{use_rpc_writer=\"true\";}",
                     "{use_rpc_writer=1;}",
                     "{writer_timeout_ms=1u;}"}) {
                UNIT_ASSERT_EXCEPTION(ParseDqWriterOptions(options), yexception);
            }
        }

        Y_UNIT_TEST(InvalidWriterTimeoutReportsFieldName) {
            for (const TStringBuf options : {
                     "{use_rpc_writer=%true;writer_timeout_ms=-1;}",
                     "{use_rpc_writer=%true;writer_timeout_ms=1.5;}",
                     "{use_rpc_writer=%true;writer_timeout_ms=%true;}",
                     "{use_rpc_writer=%true;writer_timeout_ms=\"1\";}",
                     "{use_rpc_writer=%true;writer_timeout_ms=#;}",
                     "{use_rpc_writer=%true;writer_timeout_ms=18446744073709552u;}",
                     "{use_rpc_writer=%false;writer_timeout_ms=-1;unknown=%true;}"}) {
                UNIT_ASSERT_EXCEPTION_CONTAINS(ParseDqWriterOptions(options), yexception, "writer_timeout_ms");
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
