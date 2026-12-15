#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/ymq/actor/action.h>
#include <ydb/core/ymq/actor/actor.h>
#include <ydb/core/ymq/actor/events.h>
#include <ydb/core/ymq/actor/serviceid.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSQS {
    namespace {

        const TString QueueName = "topic-created-queue";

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

        template <bool CreateAccount>
        class TEarlyReplyProbeActor: public TActionActor<TEarlyReplyProbeActor<CreateAccount>> {
            using TBase = TActionActor<TEarlyReplyProbeActor<CreateAccount>>;

        public:
            static constexpr bool CreateMissingAccount() {
                return CreateAccount;
            }

            static constexpr bool NeedExistingQueue() {
                return false;
            }

            TEarlyReplyProbeActor(const NKikimrClient::TSqsRequest& request, THolder<IReplyCallback> cb, EAction action, TActorId* selfId, bool* migrationFlagsOn)
                : TBase(request, action, std::move(cb))
                , SelfId_(selfId)
                , MigrationFlagsOn_(migrationFlagsOn)
            {
            }

            void Bootstrap(const NActors::TActorContext& ctx) {
                if (SelfId_) {
                    *SelfId_ = this->SelfId();
                }
                TBase::Bootstrap(ctx);
            }

        private:
            void DoAction() override {
                Y_ABORT("action started without configuration");
            }

            TError* MutableErrorDesc() override {
                if (this->Action_ == EAction::SendMessage) {
                    return this->Response_.MutableSendMessage()->MutableError();
                }
                return this->Response_.MutableCreateQueue()->MutableError();
            }

            TString DoGetQueueName() const override {
                if (MigrationFlagsOn_) {
                    *MigrationFlagsOn_ = this->FeatureFlags_.EnableSQSMigrationCompatibility_ && this->FeatureFlags_.EnableSQSMigrationFinished_;
                }
                return QueueName;
            }

            TActorId* SelfId_ = nullptr;
            bool* MigrationFlagsOn_ = nullptr;
        };

        class TRegisterEarlyReplyProbeActor: public TActorBootstrapped<TRegisterEarlyReplyProbeActor> {
        public:
            static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
                return NKikimrServices::TActivity::SQS_ACTOR;
            }

            TRegisterEarlyReplyProbeActor(TActorId* probe, bool* migrationFlagsOn, NKikimrClient::TSqsRequest request, THolder<IReplyCallback> cb, bool createAccount, EAction action)
                : Probe_(probe)
                , MigrationFlagsOn_(migrationFlagsOn)
                , Request_(std::move(request))
                , Cb_(std::move(cb))
                , CreateAccount_(createAccount)
                , Action_(action)
            {
            }

            void Bootstrap() {
                // Construct the probe inside an actor: TMigrationFeatureFlags reads AppData only when TlsActivationContext is set.
                if (CreateAccount_) {
                    Register(new TEarlyReplyProbeActor<true>(Request_, std::move(Cb_), Action_, Probe_, MigrationFlagsOn_));
                } else {
                    Register(new TEarlyReplyProbeActor<false>(Request_, std::move(Cb_), Action_, Probe_, MigrationFlagsOn_));
                }
                PassAway();
            }

        private:
            TActorId* Probe_;
            bool* MigrationFlagsOn_;
            NKikimrClient::TSqsRequest Request_;
            THolder<IReplyCallback> Cb_;
            bool CreateAccount_ = false;
            EAction Action_ = EAction::Unknown;
        };

        class TEarlyReplyRuntime {
        public:
            TEarlyReplyRuntime() {
                Runtime_.Initialize(NKikimr::TAppPrepare().Unwrap());
                Runtime_.SetLogPriority(NKikimrServices::SQS, NLog::PRI_ERROR);
                Runtime_.SetDispatchTimeout(TDuration::Seconds(10));
                auto& appData = Runtime_.GetAppData();
                appData.SqsConfig.SetYandexCloudMode(true);
                appData.SqsConfig.SetRequestTimeoutMs(0);
                appData.FeatureFlags.SetEnableSQSMigrationCompatibility(true);
                appData.FeatureFlags.SetEnableSQSMigrationFinished(true);
                EdgeActor_ = Runtime_.AllocateEdgeActor();
                Runtime_.RegisterService(MakeSqsServiceID(Runtime_.GetNodeId()), EdgeActor_);
                Runtime_.SetObserverFunc([this](TAutoPtr<IEventHandle>& ev) {
                    return Observe(ev);
                });
            }

            NKikimrClient::TSqsResponse Run(NKikimrClient::TSqsRequest request, EAction action, bool createAccount) {
                Replied_ = false;
                MigrationFlagsOn_ = false;
                Response_.Clear();
                Probe_ = {};
                CreateAccount_ = createAccount;

                Runtime_.Register(new TRegisterEarlyReplyProbeActor(&Probe_, &MigrationFlagsOn_, std::move(request), MakeHolder<TCaptureReplyCallback>(&Response_, &Replied_), createAccount, action));

                if (createAccount) {
                    // Bootstrap has already switched to InitialState by the time the probe id is published.
                    // Deliver the account-creation failure before TCreateUserSchemaActor proposes a transaction.
                    NActors::TDispatchOptions bootstrapped;
                    bootstrapped.CustomFinalCondition = [this] {
                        return Probe_ != TActorId();
                    };
                    const bool started = Runtime_.DispatchEvents(bootstrapped, TDuration::Seconds(5));
                    UNIT_ASSERT_C(started && Probe_, "probe actor did not start");
                    Runtime_.Send(new IEventHandle(Probe_, EdgeActor_, new TSqsEvents::TEvUserCreated(false)));
                }

                NActors::TDispatchOptions options;
                options.CustomFinalCondition = [this] {
                    return Replied_;
                };
                const bool done = Runtime_.DispatchEvents(options, TDuration::Seconds(5));
                UNIT_ASSERT_C(done && Replied_, "action actor did not reply");
                UNIT_ASSERT_C(MigrationFlagsOn_, "migration flags were not captured from AppData");
                return Response_;
            }

        private:
            NActors::TTestActorRuntimeBase::EEventAction Observe(TAutoPtr<IEventHandle>& ev) {
                // The schema actor is registered from CreateAccountOnTheFly. Drop its transaction so the test does not wait on scheme shard.
                if (CreateAccount_ && ev->GetTypeRewrite() == TEvTxUserProxy::EvProposeTransaction) {
                    return NActors::TTestActorRuntimeBase::EEventAction::DROP;
                }
                return NActors::TTestActorRuntimeBase::EEventAction::PROCESS;
            }

            NActors::TTestBasicRuntime Runtime_;
            TActorId EdgeActor_;
            TActorId Probe_;
            NKikimrClient::TSqsResponse Response_;
            bool Replied_ = false;
            bool MigrationFlagsOn_ = false;
            bool CreateAccount_ = false;
        };

        NKikimrClient::TSqsRequest MakeCreateQueueRequest() {
            NKikimrClient::TSqsRequest request;
            request.SetRequestId("account-failed");
            auto& action = *request.MutableCreateQueue();
            action.MutableAuth()->SetUserName("cloud-user");
            action.MutableAuth()->SetFolderId("folder");
            action.SetQueueName(QueueName);
            return request;
        }

        NKikimrClient::TSqsRequest MakeSendMessageRequest() {
            NKikimrClient::TSqsRequest request;
            request.SetRequestId("missing-folder");
            auto& action = *request.MutableSendMessage();
            action.MutableAuth()->SetUserName("cloud-user");
            action.SetQueueName(QueueName);
            action.SetMessageBody("body");
            return request;
        }

    } // namespace

    Y_UNIT_TEST_SUITE(TopicCreatedBeforeConfiguration) {
        Y_UNIT_TEST(CreateQueueRepliesWhenAccountCreationFails) {
            TEarlyReplyRuntime runtime;
            const auto response = runtime.Run(MakeCreateQueueRequest(), EAction::CreateQueue, true);
            UNIT_ASSERT_VALUES_EQUAL(response.GetCreateQueue().GetRequestId(), "account-failed");
            UNIT_ASSERT_VALUES_EQUAL(response.GetCreateQueue().GetError().GetErrorCode(), "InternalFailure");
        }

        Y_UNIT_TEST(SendMessageRepliesWhenFolderIdIsMissing) {
            TEarlyReplyRuntime runtime;
            const auto response = runtime.Run(MakeSendMessageRequest(), EAction::SendMessage, false);
            UNIT_ASSERT_VALUES_EQUAL(response.GetSendMessage().GetRequestId(), "missing-folder");
            UNIT_ASSERT_VALUES_EQUAL(response.GetSendMessage().GetError().GetErrorCode(), "InvalidClientTokenId");
        }
    } // Y_UNIT_TEST_SUITE(TopicCreatedBeforeConfiguration)

} // namespace NKikimr::NSQS
