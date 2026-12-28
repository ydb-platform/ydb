#include <yt/cpp/mapreduce/http_client/raw_client.h>

#include <yt/cpp/mapreduce/http/context.h>
#include <yt/cpp/mapreduce/http/http_client.h>
#include <yt/cpp/mapreduce/interface/config.h>
#include <yt/cpp/mapreduce/tests/native/test_helpers/simple_server.h>

#include <library/cpp/http/io/stream.h>
#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/gtest/gtest.h>
#include <library/cpp/yson/node/node_io.h>

#include <util/generic/size_literals.h>
#include <util/string/builder.h>

#include <tuple>

namespace NYT::NDetail {
namespace {

class TFinishDistributedWriteTest
    : public testing::TestWithParam<std::tuple<bool, bool>>
{ };

TEST_P(TFinishDistributedWriteTest, LargeParametersInBody)
{
    TString firstLine;
    THttpHeaders headers;
    TString body;
    auto port = NTesting::GetFreePort();
    TSimpleServer server(port, [&] (IInputStream* input, IOutputStream* output) {
        THttpInput request(input);
        firstLine = request.FirstLine();
        headers = request.Headers();
        body = request.ReadAll();
        *output << "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        output->Flush();
    });

    auto config = MakeIntrusive<TConfig>();
    config->UseHosts = false;
    config->SocketTimeout = TDuration::Seconds(5);
    TClientContext context;
    // TSimpleServer binds an IPv4 socket; localhost may resolve to ::1.
    context.ServerName = TStringBuilder() << "127.0.0.1:" << server.GetPort();
    context.Config = config;
    context.HttpClient = std::get<0>(GetParam())
        ? NHttpClient::CreateCoreHttpClient(/*useTLS*/ false, config)
        : NHttpClient::CreateDefaultHttpClient();
    THttpRawClient client(context);

    TNode session;
    session["payload"] = TString(256_KB, 's');
    TNode result;
    result["payload"] = TString(64_KB, 'r');
    TMutationId mutationId;
    const bool isFile = std::get<1>(GetParam());
    if (isFile) {
        client.FinishDistributedWriteFileSession(
            mutationId,
            TDistributedWriteFileSession(session),
            {TWriteFileFragmentResult(result)},
            {});
    } else {
        client.FinishDistributedWriteTableSession(
            mutationId,
            TDistributedWriteTableSession(session),
            {TWriteTableFragmentResult(result)},
            {});
    }
    // Join the handler before inspecting its captured request.
    server.Stop();

    const TString command = isFile
        ? "finish_distributed_write_file_session"
        : "finish_distributed_write_session";
    const TString requestPrefix = TStringBuilder() << "POST /api/v4/" << command;
    // The core HTTP client preserves an empty query delimiter.
    EXPECT_TRUE(
        firstLine == requestPrefix + " HTTP/1.1" ||
        firstLine == requestPrefix + "? HTTP/1.1")
        << firstLine;
    size_t headerSize = 0;
    for (const auto& header : headers) {
        EXPECT_FALSE(TStringBuf(header.Name()).StartsWith("X-YT-Parameters"));
        headerSize += header.ToString().size();
    }
    EXPECT_LT(headerSize, 16_KB);
    ASSERT_GT(body.size(), 256_KB);
    auto parameters = NodeFromYsonString(body);
    EXPECT_EQ(parameters["session"], session);
    ASSERT_EQ(parameters["results"].AsList().size(), 1u);
    EXPECT_EQ(parameters["results"][0], result);
    EXPECT_EQ(parameters["mutation_id"].AsString(), GetGuidAsString(mutationId));
}

INSTANTIATE_TEST_SUITE_P(HttpClients, TFinishDistributedWriteTest, testing::Combine(testing::Bool(), testing::Bool()));

} // namespace
} // namespace NYT::NDetail
