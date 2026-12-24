#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/ymq/actor/action.h>
#include <ydb/core/ymq/actor/actor.h>
#include <ydb/core/ymq/actor/serviceid.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSQS {
    namespace {

        class TCaptureReplyCallback final: public IReplyCallback {
        public:
            TCaptureReplyCallback(NKikimrClient::TSqsResponse* response, bool* replied)
                : Response_(response)
                , Replied_(replied)
            {
            }

        private:
            void DoSendReply(const NKikimrClient::TSqsResponse& response) override {
                *Response_ = response;
                *Replied_ = true;
            }

            NKikimrClient::TSqsResponse* Response_;
            bool* Replied_;
        };

    } // namespace

    Y_UNIT_TEST_SUITE(TopicCreatedBeforeConfiguration) {
        Y_UNIT_TEST(SendMessageRepliesWhenFolderIdIsMissing) {
            NActors::TTestBasicRuntime runtime;
            runtime.Initialize(NKikimr::TAppPrepare().Unwrap());
            runtime.SetDispatchTimeout(TDuration::Seconds(10));
            auto& sqsConfig = runtime.GetAppData().SqsConfig;
            sqsConfig.SetYandexCloudMode(true);
            sqsConfig.SetRequestTimeoutMs(0);
            runtime.RegisterService(MakeSqsServiceID(runtime.GetNodeId()), runtime.AllocateEdgeActor());

            NKikimrClient::TSqsRequest request;
            request.SetRequestId("missing-folder");
            auto& send = *request.MutableSendMessage();
            send.MutableAuth()->SetUserName("cloud-user");
            send.SetQueueName("queue");
            send.SetMessageBody("body");

            bool replied = false;
            NKikimrClient::TSqsResponse response;
            runtime.Register(CreateActionActor(request, MakeHolder<TCaptureReplyCallback>(&response, &replied)));

            NActors::TDispatchOptions options;
            options.CustomFinalCondition = [&] {
                return replied;
            };
            UNIT_ASSERT(runtime.DispatchEvents(options, TDuration::Seconds(5)));
            UNIT_ASSERT_VALUES_EQUAL(response.GetSendMessage().GetRequestId(), "missing-folder");
            UNIT_ASSERT_VALUES_EQUAL(response.GetSendMessage().GetError().GetErrorCode(), "InvalidClientTokenId");
        }
    } // Y_UNIT_TEST_SUITE(TopicCreatedBeforeConfiguration)

} // namespace NKikimr::NSQS
