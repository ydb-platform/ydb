#include <ydb/core/fq/libs/events/events.h>

#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/yql/providers/s3/actors/yql_s3_applicator_actor.h>
#include <ydb/library/yql/providers/s3/proto/credentials.pb.h>
#include <ydb/library/yql/providers/s3/proto/sink.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/providers/common/structured_token/yql_token_builder.h>

namespace NYql::NDq {
namespace {

const TString CompleteXml = "<CompleteMultipartUploadResult><ETag>test-etag</ETag></CompleteMultipartUploadResult>";
const TString NoSuchUploadXml = "<Error><Code>NoSuchUpload</Code><Message>Upload does not exist</Message></Error>";

class TCompletionGateway final: public IHTTPGateway {
public:
    std::function<TResult()> Response;
    std::vector<TOnResult> Pending;
    size_t Uploads = 0;
    bool RetriedRewind = false;
    bool Retried503 = true;
    bool UsedPut = false;

    void Upload(TString, THeaders, TString, TOnResult callback, bool put, TRetryPolicy::TPtr policy, IHttpRequestContext::TPtr) override {
        ++Uploads;
        UsedPut |= put;
        RetriedRewind |= policy->CreateRetryState()->GetNextRetryDelay(CURLE_SEND_FAIL_REWIND, 0).Defined();
        Retried503 &= policy->CreateRetryState()->GetNextRetryDelay(CURLE_OK, 503).Defined();
        if (Response) {
            callback(Response());
        } else {
            Pending.push_back(std::move(callback));
        }
    }

    void Delete(TString, THeaders, TOnResult, TRetryPolicy::TPtr, IHttpRequestContext::TPtr) override {
        UNIT_FAIL("Unexpected DELETE");
    }

    void Download(TString, THeaders, size_t, size_t, TOnResult, TString, TRetryPolicy::TPtr, IHttpRequestContext::TPtr) override {
        UNIT_FAIL("Unexpected GET");
    }

    TCancelHook Download(TString, THeaders, size_t, size_t, TOnDownloadStart, TOnNewDataPart, TOnDownloadFinish,
        const NMonitoring::TDynamicCounters::TCounterPtr&, IHttpRequestContext::TPtr) override {
        UNIT_FAIL("Unexpected streaming GET");
        return {};
    }

    ui64 GetBuffersSizePerStream() override {
        return 0;
    }

    void UpdatePoolCaps(THashMap<TWorkScope, size_t>) override {
    }
};

struct TCompletionFixture: NUnitTest::TBaseFixture {
    NActors::TTestActorRuntimeBase Runtime;
    std::shared_ptr<TCompletionGateway> Gateway = std::make_shared<TCompletionGateway>();
    NActors::TActorId Parent;

    TCompletionFixture() {
        Runtime.Initialize();
        Runtime.SetScheduledEventFilter([](auto&, auto&, auto, auto&) {
            return false;   // Deliver the applicator's retry timers.
        });
        Runtime.GetLogSettings(0)->Append(
            NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX, NKikimrServices::EServiceKikimr_Name);
        Parent = Runtime.AllocateEdgeActor();
    }

    void Start(size_t count) {
        NS3::TAwsParams aws;
        aws.SetAwsAccessKey("test-access-key");
        aws.SetAwsRegion("us-east-1");
        const auto token = TStructuredTokenBuilder().SetBasicAuth(aws.SerializeAsString(), "test-secret").ToJson();
        NS3::TEffect sink;
        sink.SetToken("s3");
        sink.MutableCommit()->SetUrl("http://s3.invalid/bucket/object");
        sink.MutableCommit()->AddETag("test-etag");
        NDqProto::TExternalEffect effect;
        for (size_t i = 0; i < count; ++i) {
            sink.MutableCommit()->SetUploadId("test-upload-" + ToString(i));
            effect.AddEffects()->SetData(sink.SerializeAsString());
        }
        Runtime.RunCall([&] {
            return Runtime.Register(
                MakeS3ApplicatorActor(Parent, Gateway, "test-query", "test-job", 0, true, { { "s3", token } }, nullptr, effect).Release());
        });
    }

    NFq::TEvents::TEvEffectApplicationResult::TPtr GetResult() {
        auto response = Runtime.GrabEdgeEvent<NFq::TEvents::TEvEffectApplicationResult>(Parent, TDuration::Seconds(2));
        UNIT_ASSERT(response);
        UNIT_ASSERT(!Runtime.FindActor(response->Sender));
        UNIT_ASSERT(!Gateway->UsedPut);
        // Check the policy actually passed to the inner gateway retry layer.
        UNIT_ASSERT(!Gateway->RetriedRewind);
        UNIT_ASSERT(Gateway->Retried503);
        return response;
    }

    NFq::TEvents::TEvEffectApplicationResult::TPtr Run() {
        Start(1);
        return GetResult();
    }

    void CheckNoMoreResults() {
        Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(Runtime.CaptureMailboxEvents(Parent.Hint(), Parent.NodeId()).empty());
    }

    void CheckLostResponse(bool uploadCompleted) {
        bool objectExists = false;
        Gateway->Response = [&] {
            if (Gateway->Uploads == 1) {
                // The server either completed the upload or aborted it, but the
                // response was lost. Both outcomes would yield 404 on replay.
                objectExists = uploadCompleted;
                return IHTTPGateway::TResult(CURLE_SEND_FAIL_REWIND, TIssues{ TIssue("Lost completion response") });
            }
            return IHTTPGateway::TResult(IHTTPGateway::TContent(NoSuchUploadXml, 404));
        };
        auto response = Run();
        UNIT_ASSERT_VALUES_EQUAL(objectExists, uploadCompleted);
        UNIT_ASSERT(response->Get()->FatalError);
        UNIT_ASSERT(!response->Get()->Issues.Empty());
        // Also check the outer applicator retry layer, not only gateway policy.
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Uploads, 1);
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TS3ApplicatorRetryTest) {
    Y_UNIT_TEST_F(ThrowingGatewayStopsDispatch, TCompletionFixture) {
        Gateway->Response = [&] {
            if (Gateway->Uploads == 1) {
                ythrow yexception() << "Upload setup failed";
            }
            return IHTTPGateway::TResult(IHTTPGateway::TContent(CompleteXml, 200));
        };
        Start(2);
        auto response = GetResult();
        UNIT_ASSERT(response->Get()->FatalError);
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Issues.ToString(), "Upload setup failed");
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Uploads, 1);
        CheckNoMoreResults();
    }

    Y_UNIT_TEST_F(FatalCompletionDoesNotStartQueuedUpload, TCompletionFixture) {
        Start(101);
        Runtime.WaitFor("first 100 uploads", [&] {
            return Gateway->Uploads >= 100;
        }, TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Pending.size(), 100);
        Gateway->Pending.front()(IHTTPGateway::TResult(IHTTPGateway::TContent(NoSuchUploadXml, 200)));
        auto response = GetResult();
        UNIT_ASSERT(response->Get()->FatalError);
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Issues.ToString(), "NoSuchUpload");
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Uploads, 100);

        for (size_t i = 1; i < Gateway->Pending.size(); ++i) {
            Gateway->Pending[i](IHTTPGateway::TResult(IHTTPGateway::TContent(CompleteXml, 200)));
        }
        CheckNoMoreResults();
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Uploads, 100);
    }

    Y_UNIT_TEST_F(AbortedUploadWithLostResponseFails, TCompletionFixture) {
        CheckLostResponse(false);
    }

    Y_UNIT_TEST_F(CompletedUploadWithLostResponseRemainsUncertain, TCompletionFixture) {
        CheckLostResponse(true);
    }

    Y_UNIT_TEST_F(TransientHttpFailureIsStillRetried, TCompletionFixture) {
        Gateway->Response = [&] {
            return IHTTPGateway::TResult(
                IHTTPGateway::TContent(Gateway->Uploads == 1 ? "<Error><Code>SlowDown</Code><Message>Please retry</Message></Error>"
                                                             : CompleteXml, Gateway->Uploads == 1 ? 503 : 200));
        };
        const auto start = Runtime.GetCurrentTime();
        auto response = Run();
        UNIT_ASSERT(Runtime.GetCurrentTime() > start);
        UNIT_ASSERT(!response->Get()->FatalError);
        UNIT_ASSERT(response->Get()->Issues.Empty());
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Uploads, 2);
    }
}   // Y_UNIT_TEST_SUITE(TS3ApplicatorRetryTest)

}   // namespace NYql::NDq
