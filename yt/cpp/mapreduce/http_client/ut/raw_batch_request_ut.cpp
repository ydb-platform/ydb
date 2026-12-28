#include <yt/cpp/mapreduce/http_client/raw_batch_request.h>

#include <yt/cpp/mapreduce/http/context.h>
#include <yt/cpp/mapreduce/http/http_client.h>
#include <yt/cpp/mapreduce/interface/client_method_options.h>
#include <yt/cpp/mapreduce/interface/errors.h>
#include <yt/cpp/mapreduce/common/retry_lib.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <util/generic/yexception.h>

#include <stdexcept>

using namespace NYT;
using namespace NYT::NDetail;
using namespace NYT::NDetail::NRawClient;


class TTestRetryPolicy
    : public IRequestRetryPolicy
{
private:
    static constexpr int RetriableCode = 904;

public:
    void NotifyNewAttempt() override
    { }

    void DiscountLastAttempt() override
    { }

    TMaybe<TDuration> OnGenericError(const std::exception& /*e*/) override
    {
        return TDuration::Seconds(42);
    }

    void OnIgnoredError(const TErrorResponse& /*e*/) override
    { }

    TMaybe<TDuration> OnRetriableError(const TErrorResponse& e) override
    {
        if (e.GetError().GetCode() == RetriableCode) {
            return TDuration::Seconds(e.GetError().GetAttributes().at("retry_interval").AsUint64());
        } else {
            return Nothing();
        }
    }

    TString GetAttemptDescription() const override
    {
        return "attempt";
    }

    static TNode GenerateRetriableError(TDuration retryDuration)
    {
        Y_ABORT_UNLESS(retryDuration - TDuration::Seconds(retryDuration.Seconds()) == TDuration::Zero());

        return TNode()
            ("code", RetriableCode)
            ("attributes",
                TNode()
                    ("retry_interval", retryDuration.Seconds()));
    }
};


TString GetPathFromRequest(const TNode& params)
{
    return params.AsMap().at("parameters").AsMap().at("path").AsString();
}

TVector<TString> GetAllPathsFromRequestList(const TNode& requestList)
{
    TVector<TString> result;
    for (const auto& request : requestList.AsList()) {
        result.push_back(GetPathFromRequest(request)); }
    return result;
}


TEST(TBatchRequestImplTest, LockResponseV3)
{
    TClientContext context;
    THttpRawBatchRequest batchRequest(context, /*retryPolicy*/ nullptr);
    auto lockIdOnly = batchRequest.Lock(/*transaction*/ {}, "//first", LM_SHARED);

    bool hasRetriableErrors = true;
    batchRequest.ParseResponse(
        TNode::CreateList().Add(TNode()("output", "1-2-3-4")),
        "<no-request-id>",
        /*retryPolicy*/ nullptr,
        hasRetriableErrors);

    EXPECT_FALSE(hasRetriableErrors);
    EXPECT_EQ(lockIdOnly.GetValue().LockId, GetGuid("1-2-3-4"));
    EXPECT_TRUE(lockIdOnly.GetValue().NodeId.IsEmpty());
}

TEST(TBatchRequestImplTest, LockResponseV4)
{
    TClientContext context;
    THttpRawBatchRequest batchRequest(context, /*retryPolicy*/ nullptr);
    auto fullLock = batchRequest.Lock(/*transaction*/ {}, "//second", LM_SHARED);
    auto emptyNodeId = batchRequest.Lock(/*transaction*/ {}, "//third", LM_SHARED);

    auto results = TNode::CreateList()
        .Add(TNode()("output", TNode()("lock_id", "2-3-4-5")("node_id", "3-4-5-6")))
        .Add(TNode()("output", TNode()("lock_id", "4-5-6-7")("node_id", "0-0-0-0")));
    bool hasRetriableErrors = true;
    batchRequest.ParseResponse(TNode()("results", std::move(results)), "<no-request-id>", /*retryPolicy*/ nullptr, hasRetriableErrors);

    EXPECT_FALSE(hasRetriableErrors);
    EXPECT_EQ(fullLock.GetValue().LockId, GetGuid("2-3-4-5"));
    EXPECT_EQ(fullLock.GetValue().NodeId, GetGuid("3-4-5-6"));
    EXPECT_EQ(emptyNodeId.GetValue().LockId, GetGuid("4-5-6-7"));
    EXPECT_TRUE(emptyNodeId.GetValue().NodeId.IsEmpty());
}

TEST(TBatchRequestImplTest, ParseResponse) {
    TClientContext context;
    THttpRawBatchRequest batchRequest(context, /*retryPolicy*/ nullptr);

    EXPECT_EQ(batchRequest.BatchSize(), 0u);

    auto get1 = batchRequest.Get(
        TTransactionId(),
        "//getOk",
        TGetOptions());

    auto get2 = batchRequest.Get(
        TTransactionId(),
        "//getError-3",
        TGetOptions());

    auto get3 = batchRequest.Get(
        TTransactionId(),
        "//getError-5",
        TGetOptions());

    EXPECT_EQ(batchRequest.BatchSize(), 3u);

    auto testRetryPolicy = MakeIntrusive<TTestRetryPolicy>();
    const TInstant now = TInstant::Seconds(100500);

    bool hasRetriableErrors = false;
    batchRequest.ParseResponse(
        TNode()
            .Add(TNode()("output", 5))
            .Add(TNode()("error",
                    TTestRetryPolicy::GenerateRetriableError(TDuration::Seconds(3))))
            .Add(TNode()("error",
                    TTestRetryPolicy::GenerateRetriableError(TDuration::Seconds(5)))),
            "<no-request-id>",
            testRetryPolicy,
            hasRetriableErrors,
            now);

    EXPECT_TRUE(hasRetriableErrors);
    EXPECT_EQ(batchRequest.BatchSize(), 2u);

    TNode retryParameterList;
    TInstant nextTry;
    batchRequest.FillParameterList(3, &retryParameterList, &nextTry);
    EXPECT_EQ(
        GetAllPathsFromRequestList(retryParameterList),
        TVector<TString>({"//getError-3", "//getError-5"}));

    EXPECT_EQ(nextTry, now + TDuration::Seconds(5));
}

namespace {

using namespace NYT::NHttpClient;

class TMockHttpClient : public IHttpClient
{
public:
    MOCK_METHOD(IHttpResponsePtr, Request, (const TString&, const TString&, const THttpConfig&, const THttpHeader&, TMaybe<TStringBuf>), (override));
    MOCK_METHOD(IHttpRequestPtr, StartRequest, (const TString&, const TString&, const THttpConfig&, const THttpHeader&), (override));
};

class TMockHttpResponse : public IHttpResponse
{
public:
    MOCK_METHOD(int, GetStatusCode, (), (override));
    MOCK_METHOD(IAbortableInputStream*, GetResponseStream, (), (override));
    MOCK_METHOD(TString, GetResponse, (), (override));
    MOCK_METHOD(TString, GetRequestId, (), (const, override));
};

IHttpResponsePtr BatchResponse(TString body)
{
    auto response = std::make_unique<testing::NiceMock<TMockHttpResponse>>();
    ON_CALL(*response, GetStatusCode()).WillByDefault(testing::Return(200));
    ON_CALL(*response, GetResponse()).WillByDefault(testing::Return(body));
    return response;
}

TClientContext BatchContext(IHttpClientPtr client, int retryCount)
{
    TClientContext context;
    context.ServerName = "localhost";
    context.HttpClient = std::move(client);
    context.Config = MakeIntrusive<TConfig>();
    context.Config->RetryCount = retryCount;
    context.Config->RetryInterval = TDuration::Zero();
    return context;
}

TEST(TAttemptLimitedRetryPolicyTest, DiscountRequiresAnOutstandingAttempt)
{
    TAttemptLimitedRetryPolicy policy(1, TConfig::Get());
    EXPECT_THROW(policy.DiscountLastAttempt(), yexception);
    EXPECT_FALSE(policy.IsAttemptLimitExceeded());

    policy.NotifyNewAttempt();
    EXPECT_TRUE(policy.IsAttemptLimitExceeded());
    policy.DiscountLastAttempt();
    EXPECT_FALSE(policy.IsAttemptLimitExceeded());
    EXPECT_THROW(policy.DiscountLastAttempt(), yexception);
}

TEST(TBatchRequestImplTest, SuccessfulPartsPreserveTransportRetries)
{
    auto client = std::make_shared<TMockHttpClient>();
    THttpRawBatchRequest batch(BatchContext(client, 2), nullptr);
    auto first = batch.Get({}, "//first", {});
    auto second = batch.Get({}, "//second", {});
    auto third = batch.Get({}, "//third", {});

    EXPECT_CALL(*client, Request)
        .WillOnce(testing::Return(BatchResponse("[{output=1}]")))
        .WillOnce(testing::Return(BatchResponse("[{output=2}]")))
        .WillOnce(testing::Throw(std::runtime_error("connection lost")))
        .WillOnce(testing::Return(BatchResponse("[{output=3}]")));

    batch.ExecuteBatch(TExecuteBatchOptions().BatchPartMaxSize(1));
    EXPECT_EQ(first.GetValue().AsInt64(), 1);
    EXPECT_EQ(second.GetValue().AsInt64(), 2);
    EXPECT_EQ(third.GetValue().AsInt64(), 3);
}

TEST(TBatchRequestImplTest, OneChargePerPartAcrossTransportAndSubrequestErrors)
{
    auto client = std::make_shared<TMockHttpClient>();
    THttpRawBatchRequest batch(BatchContext(client, 3), nullptr);
    auto first = batch.Get({}, "//first", {});
    auto second = batch.Get({}, "//second", {});
    auto third = batch.Get({}, "//third", {});
    auto fourth = batch.Get({}, "//fourth", {});
    auto fifth = batch.Get({}, "//fifth", {});
    auto sixth = batch.Get({}, "//sixth", {});

    // The permanent error costs nothing. Both retriable errors share one
    // charge and the lost connection consumes the second. A successful part
    // must not erase either charge.
    const TString errors = "[{error={code=100}};{error={code=100}}]";
    ON_CALL(*client, Request).WillByDefault(testing::Throw(std::runtime_error("unexpected retry")));
    EXPECT_CALL(*client, Request)
        .WillOnce(testing::Return(BatchResponse("[{output=1};{error={code=500}}]")))
        .WillOnce(testing::Return(BatchResponse(errors)))
        .WillOnce(testing::Throw(std::runtime_error("connection lost")))
        .WillOnce(testing::Return(BatchResponse("[{output=5};{output=6}]")))
        .WillOnce(testing::Return(BatchResponse(errors)));

    batch.ExecuteBatch(TExecuteBatchOptions().BatchPartMaxSize(2));
    EXPECT_EQ(first.GetValue().AsInt64(), 1);
    EXPECT_THROW(second.GetValue(), TErrorResponse);
    EXPECT_THROW(third.GetValue(), TErrorResponse);
    EXPECT_THROW(fourth.GetValue(), TErrorResponse);
    EXPECT_EQ(fifth.GetValue().AsInt64(), 5);
    EXPECT_EQ(sixth.GetValue().AsInt64(), 6);
}

TEST(TBatchRequestImplTest, SingleAttemptDoesNotRetryMixedResponse)
{
    auto client = std::make_shared<TMockHttpClient>();
    THttpRawBatchRequest batch(BatchContext(client, 1), nullptr);
    auto first = batch.Get({}, "//first", {});
    auto second = batch.Get({}, "//second", {});

    ON_CALL(*client, Request).WillByDefault(testing::Throw(std::runtime_error("unexpected retry")));
    EXPECT_CALL(*client, Request)
        .WillOnce(testing::Return(BatchResponse("[{output=1};{error={code=100}}]")));

    batch.ExecuteBatch();
    EXPECT_EQ(first.GetValue().AsInt64(), 1);
    EXPECT_THROW(second.GetValue(), TErrorResponse);
}

} // namespace
