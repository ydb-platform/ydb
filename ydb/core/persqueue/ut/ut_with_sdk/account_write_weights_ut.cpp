#include <ydb/core/client/server/msgbus_server_pq_metacache.h>
#include <ydb/core/persqueue/public/cluster_tracker/cluster_tracker.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/grpc/draft/ydb_persqueue_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils/test_server.h>
#include <ydb/services/deprecated/persqueue_v0/api/grpc/persqueue.grpc.pb.h>
#include <ydb/services/deprecated/persqueue_v0/persqueue.h>

#include <library/cpp/testing/unittest/registar.h>

#include <chrono>
#include <type_traits>

namespace NKikimr::NPersQueueTests {
namespace {

enum class EWriteProtocol { PQv0, PQv1, Topic };

class TAccountWeightsEnv {
public:
    ::NPersQueue::TTestServer Server{false};
    TPortManager PortManager;
    const ui16 PqV0Port = PortManager.GetPort();
    NYdbGrpc::TGRpcServer PqV0Server{NYdbGrpc::TServerOptions().SetHost("localhost").SetPort(PqV0Port)};

    explicit TAccountWeightsEnv(bool pqv0, const TString& blockedAccount = "blocked", bool checkClusterTracker = true) {
        Server.ServerSettings.PQConfig.SetClustersUpdateTimeoutSec(1);
        Server.ServerSettings.PQConfig.SetRemoteClusterEnabledDelaySec(0);
        Server.ServerSettings.PQConfig.SetCloseClientSessionWithEnabledRemotePreferredClusterDelaySec(0);
        Server.ServerSettings.FeatureFlags.SetEnablePQWriteSessionClusterTrackerCheck(checkClusterTracker);
        Server.StartServer();
        if (pqv0) {
            PqV0Server.AddService(new NGRpcService::TGRpcPersQueueService(
                Server.CleverServer->GetRuntime()->GetActorSystem(0),
                MakeIntrusive<::NMonitoring::TDynamicCounters>(),
                NMsgBusProxy::CreatePersQueueMetaCacheV2Id()));
            PqV0Server.Start();
        }
        for (const auto& account : {blockedAccount, TString("allowed"), TString("missing")}) {
            Server.AnnoyingClient->CreateTopic(TStringBuilder() << "rt3.dc1--" << account << "--topic", 1);
            Server.WaitInit(TStringBuilder() << account << "/topic");
        }
        Server.AnnoyingClient->RunYqlSchemeQuery(
            "CREATE TABLE `/Root/PQ/Config/V2/Account` ("
            "name Utf8, readClusters Utf8, writeClusters Utf8, writeWeights Utf8, version Int64, PRIMARY KEY (name));");
        auto& runtime = *Server.CleverServer->GetRuntime();
        Edge = runtime.AllocateEdgeActor();
        runtime.Send(NActors::IEventHandle::Create(NPQ::NClusterTracker::MakeClusterTrackerID(), Edge,
            NActors::NewEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvSubscribe>()));
    }

    ~TAccountWeightsEnv() {
        PqV0Server.Stop();
    }

    void SetWeights(const TString& account, const TString& weights, i64 version) {
        Server.AnnoyingClient->RunYqlDataQuery(TStringBuilder()
            << "UPSERT INTO `/Root/PQ/Config/V2/Account` (name, readClusters, writeClusters, writeWeights, version) "
            << "VALUES (\"" << account << "\", \"dc1,dc2\", \"dc1,dc2\", \"" << weights << "\", " << version << ");");
    }

    void WaitForVersion(const TString& account, i64 version) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        auto& runtime = *Server.CleverServer->GetRuntime();
        while (TInstant::Now() < deadline) {
            auto ev = runtime.GrabEdgeEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvClustersUpdate>(
                Edge, deadline - TInstant::Now());
            UNIT_ASSERT_C(ev, "Timed out waiting for account weights");
            const auto& accounts = ev->Get()->ClustersList->Accounts;
            const auto it = accounts.find(account);
            if (it != accounts.end() && it->second.Version == version) {
                UNIT_ASSERT(ev->Get()->ClustersList->LocalCluster);
                UNIT_ASSERT(ev->Get()->ClustersList->LocalCluster->IsEnabled);
                return;
            }
        }
        UNIT_FAIL("Account weights were not refreshed");
    }

    std::shared_ptr<grpc::Channel> Channel(EWriteProtocol protocol) const {
        const auto port = protocol == EWriteProtocol::PQv0 ? PqV0Port : Server.GrpcPort;
        return grpc::CreateChannel("localhost:" + ToString(port), grpc::InsecureChannelCredentials());
    }

private:
    NActors::TActorId Edge;
};

template <EWriteProtocol Protocol>
class TAccountWriteSession {
    using TRequest = std::conditional_t<Protocol == EWriteProtocol::PQv0, ::NPersQueue::WriteRequest,
        std::conditional_t<Protocol == EWriteProtocol::PQv1, Ydb::PersQueue::V1::StreamingWriteClientMessage,
            Ydb::Topic::StreamWriteMessage::FromClient>>;
    using TResponse = std::conditional_t<Protocol == EWriteProtocol::PQv0, ::NPersQueue::WriteResponse,
        std::conditional_t<Protocol == EWriteProtocol::PQv1, Ydb::PersQueue::V1::StreamingWriteServerMessage,
            Ydb::Topic::StreamWriteMessage::FromServer>>;

public:
    TAccountWriteSession(TAccountWeightsEnv& env, const TString& account, const TString& producer,
            const TString& preferredCluster = {}, bool expectDisabled = false,
            TStringBuf disabledReason = "account disabled") {
        Context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(60));
        const auto channel = env.Channel(Protocol);
        if constexpr (Protocol == EWriteProtocol::PQv0) {
            Stream = ::NPersQueue::PersQueueService::NewStub(channel)->WriteSession(&Context);
        } else if constexpr (Protocol == EWriteProtocol::PQv1) {
            Stream = Ydb::PersQueue::V1::PersQueueService::NewStub(channel)->StreamingWrite(&Context);
        } else {
            Stream = Ydb::Topic::V1::TopicService::NewStub(channel)->StreamWrite(&Context);
        }
        TRequest request;
        if constexpr (Protocol == EWriteProtocol::PQv0) {
            auto* init = request.mutable_init();
            init->set_topic(account + "/topic");
            init->set_source_id(producer);
            // NGRpcProxy::MAGIC_COOKIE_VALUE: bypass ChooseProxy in this test.
            init->set_proxy_cookie(123456789);
        } else {
            auto* init = request.mutable_init_request();
            init->set_message_group_id(producer);
            if constexpr (Protocol == EWriteProtocol::Topic) {
                init->set_path(account + "/topic");
                init->set_producer_id(producer);
            } else {
                init->set_topic(account + "/topic");
                init->set_preferred_cluster(preferredCluster);
            }
        }
        UNIT_ASSERT(Stream->Write(request));
        if (expectDisabled) {
            ExpectDisabled(disabledReason);
            return;
        }
        TResponse response;
        UNIT_ASSERT(Stream->Read(&response));
        if constexpr (Protocol == EWriteProtocol::PQv0) {
            UNIT_ASSERT_C(response.has_init(), response.ShortDebugString());
        } else {
            UNIT_ASSERT_C(response.has_init_response(), response.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.status(), Ydb::StatusIds::SUCCESS);
        }
    }

    ~TAccountWriteSession() {
        Context.TryCancel();
    }

    void Write() {
        TRequest request;
        const TString data = "account weight test";
        const ui64 seqNo = ++SeqNo;
        if constexpr (Protocol == EWriteProtocol::PQv0) {
            auto* message = request.mutable_data();
            message->set_seq_no(seqNo);
            message->set_data(data);
            message->set_uncompressed_size(data.size());
            message->set_create_time_ms(TInstant::Now().MilliSeconds());
        } else if constexpr (Protocol == EWriteProtocol::Topic) {
            auto* write = request.mutable_write_request();
            write->set_codec(Ydb::Topic::CODEC_RAW);
            auto* message = write->add_messages();
            message->set_seq_no(seqNo);
            message->set_data(data);
            message->set_uncompressed_size(data.size());
        } else {
            auto* write = request.mutable_write_request();
            write->add_sequence_numbers(seqNo);
            write->add_message_sizes(data.size());
            write->add_created_at_ms(TInstant::Now().MilliSeconds());
            write->add_sent_at_ms(TInstant::Now().MilliSeconds());
            write->add_blocks_offsets(0);
            write->add_blocks_part_numbers(0);
            write->add_blocks_message_counts(1);
            write->add_blocks_uncompressed_sizes(data.size());
            write->add_blocks_headers(TString(1, '\0'));
            write->add_blocks_data(data);
        }
        UNIT_ASSERT(Stream->Write(request));
        TResponse response;
        UNIT_ASSERT(Stream->Read(&response));
        if constexpr (Protocol == EWriteProtocol::PQv0) {
            UNIT_ASSERT_C(response.has_ack(), response.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.ack().seq_no(), seqNo);
        } else if constexpr (Protocol == EWriteProtocol::PQv1) {
            UNIT_ASSERT_C(response.has_batch_write_response(), response.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(response.batch_write_response().sequence_numbers(0), seqNo);
        } else {
            UNIT_ASSERT_C(response.has_write_response(), response.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(response.write_response().acks(0).seq_no(), seqNo);
        }
    }

    void ExpectDisabled(TStringBuf reason = "account disabled") {
        TResponse response;
        UNIT_ASSERT_C(Stream->Read(&response), "Session did not report account disabling");
        if constexpr (Protocol == EWriteProtocol::PQv0) {
            UNIT_ASSERT_C(response.has_error(), response.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(response.error().code()),
                static_cast<int>(::NPersQueue::NErrorCode::CLUSTER_DISABLED));
            UNIT_ASSERT_STRING_CONTAINS(response.error().description(), reason);
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::UNAVAILABLE, response.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.issues_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(response.issues(0).issue_code(),
                static_cast<ui32>(Ydb::PersQueue::ErrorCode::CLUSTER_DISABLED));
            UNIT_ASSERT_STRING_CONTAINS(response.issues(0).message(), reason);
        }
        UNIT_ASSERT(!Stream->Read(&response));
        UNIT_ASSERT(Stream->Finish().ok());
    }

    void ExpectPreferredClusterMismatch() {
        static_assert(Protocol == EWriteProtocol::PQv1);
        TResponse response;
        UNIT_ASSERT_C(Stream->Read(&response), "Session did not report preferred cluster mismatch");
        UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::ABORTED, response.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(response.issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response.issues(0).issue_code(),
            static_cast<ui32>(Ydb::PersQueue::ErrorCode::PREFERRED_CLUSTER_MISMATCHED));
        UNIT_ASSERT(!Stream->Read(&response));
        UNIT_ASSERT(Stream->Finish().ok());
    }

private:
    grpc::ClientContext Context;
    std::unique_ptr<grpc::ClientReaderWriter<TRequest, TResponse>> Stream;
    ui64 SeqNo = 0;
};

template <EWriteProtocol Protocol>
void CheckAccountWritePolicy(bool explicitEnable,
        const TString& topicAccount = "blocked", const TString& tableAccount = "blocked") {
    TAccountWeightsEnv env(Protocol == EWriteProtocol::PQv0, topicAccount);
    // A numeric zero does not disable writes.
    env.SetWeights(tableAccount, "dc1:0", 1);
    env.SetWeights("allowed", "dc1:0,dc2:-", 1);
    // Missing local policy must not disable writes, even when the remote cluster is disabled.
    env.SetWeights("missing", "dc2:-", 1);
    env.WaitForVersion("missing", 1);

    TAccountWriteSession<Protocol> blocked(env, topicAccount, "blocked-producer");
    TAccountWriteSession<Protocol> allowed(env, "allowed", "allowed-producer");
    TAccountWriteSession<Protocol> missing(env, "missing", "missing-producer");
    blocked.Write();
    allowed.Write();
    missing.Write();

    env.SetWeights(tableAccount, "dc1:10,dc1:-,dc2:10", 2);
    blocked.ExpectDisabled();
    TAccountWriteSession<Protocol> reconnect(env, topicAccount, "reconnect-producer", {}, true);
    allowed.Write();
    missing.Write();

    // Re-enable one account and disable another. The latter's closure ensures that
    // the write service processed an update before we check the recovered session.
    env.SetWeights(tableAccount, explicitEnable ? "dc1:0,dc1:+" : "dc1:0", 3);
    env.SetWeights("allowed", "dc1:-", 2);
    allowed.ExpectDisabled();
    TAccountWriteSession<Protocol> recovered(env, topicAccount, "recovered-producer");
    recovered.Write();
    missing.Write();

    // Re-enabling clears the notification cache, so a later disabling must
    // notify the account's sessions again.
    env.SetWeights(tableAccount, "dc1:0,dc1:-", 4);
    recovered.ExpectDisabled();
    missing.Write();
}

template <EWriteProtocol Protocol>
void CheckInitiallyDisabledAccount(bool positiveWeight) {
    TAccountWeightsEnv env(Protocol == EWriteProtocol::PQv0, "Prod");
    // The local cluster is globally enabled; only this account is disabled.
    env.SetWeights("prod", positiveWeight ? "dc1:10,dc1:-,dc2:10" : "dc1:-,dc2:10", 1);
    env.WaitForVersion("prod", 1);

    TAccountWriteSession<Protocol> rejected(env, "Prod", "rejected", {}, true);
    TAccountWriteSession<Protocol> retry(env, "Prod", "retry", {}, true);
    TAccountWriteSession<Protocol> allowed(env, "allowed", "allowed");
    allowed.Write();

    env.SetWeights("prod", "dc1:0,dc1:+,dc2:10", 2);
    env.WaitForVersion("prod", 2);
    TAccountWriteSession<Protocol> recovered(env, "Prod", "recovered");
    recovered.Write();
}

template <EWriteProtocol Protocol>
void CheckWriteOverrideOnDisabledCluster(bool removeOverride) {
    TAccountWeightsEnv env(Protocol == EWriteProtocol::PQv0, "Prod");
    env.SetWeights("prod", "dc1:+", 1);
    env.SetWeights("missing", "dc1:0", 1);
    env.WaitForVersion("prod", 1);

    TAccountWriteSession<Protocol> allowed(env, "Prod", "allowed");
    TAccountWriteSession<Protocol> missing(env, "missing", "missing");
    allowed.Write();
    missing.Write();

    env.Server.AnnoyingClient->DisableDC();
    // The closure confirms that the write service processed global disabling.
    missing.ExpectDisabled("cluster disabled");
    allowed.Write();

    TAccountWriteSession<Protocol> reconnect(env, "Prod", "reconnect");
    reconnect.Write();
    TAccountWriteSession<Protocol> rejected(env, "missing", "rejected", {}, true, "disabled");

    // Both removing the permission and explicitly denying writes revoke access.
    env.SetWeights("prod", removeOverride ? "dc1:10" : "dc1:-", 2);
    allowed.ExpectDisabled("disabled");
    reconnect.ExpectDisabled("disabled");
    TAccountWriteSession<Protocol> revoked(env, "Prod", "revoked", {}, true, "disabled");
}

template <EWriteProtocol Protocol>
void CheckInitClusterTrackerFeatureFlag(bool enabled) {
    TAccountWeightsEnv env(Protocol == EWriteProtocol::PQv0, "blocked", enabled);
    TAccountWriteSession<Protocol> existing(env, "blocked", "existing");
    env.SetWeights("blocked", "dc1:-", 1);
    // Wait until the write service has sent the account-disable notification.
    existing.ExpectDisabled();

    TAccountWriteSession<Protocol> session(env, "blocked", "flag-check", {}, enabled);
    if (!enabled) {
        session.Write();
    }
}

} // namespace

Y_UNIT_TEST_SUITE(TAccountWriteWeights) {
    Y_UNIT_TEST_TWIN(PQv0InitClusterTrackerCheck, enabled) {
        CheckInitClusterTrackerFeatureFlag<EWriteProtocol::PQv0>(enabled);
    }

    Y_UNIT_TEST_TWIN(PQv1InitClusterTrackerCheck, enabled) {
        CheckInitClusterTrackerFeatureFlag<EWriteProtocol::PQv1>(enabled);
    }

    Y_UNIT_TEST_TWIN(TopicInitClusterTrackerCheck, enabled) {
        CheckInitClusterTrackerFeatureFlag<EWriteProtocol::Topic>(enabled);
    }

    Y_UNIT_TEST_TWIN(PQv0WriteOverrideOnDisabledCluster, removeOverride) {
        CheckWriteOverrideOnDisabledCluster<EWriteProtocol::PQv0>(removeOverride);
    }

    Y_UNIT_TEST_TWIN(PQv1WriteOverrideOnDisabledCluster, removeOverride) {
        CheckWriteOverrideOnDisabledCluster<EWriteProtocol::PQv1>(removeOverride);
    }

    Y_UNIT_TEST_TWIN(TopicWriteOverrideOnDisabledCluster, removeOverride) {
        CheckWriteOverrideOnDisabledCluster<EWriteProtocol::Topic>(removeOverride);
    }

    Y_UNIT_TEST_TWIN(PQv0InitiallyDisabled, positiveWeight) {
        CheckInitiallyDisabledAccount<EWriteProtocol::PQv0>(positiveWeight);
    }

    Y_UNIT_TEST_TWIN(PQv1InitiallyDisabled, positiveWeight) {
        CheckInitiallyDisabledAccount<EWriteProtocol::PQv1>(positiveWeight);
    }

    Y_UNIT_TEST_TWIN(TopicInitiallyDisabled, positiveWeight) {
        CheckInitiallyDisabledAccount<EWriteProtocol::Topic>(positiveWeight);
    }

    Y_UNIT_TEST(PreferredAndLocalClustersDisabled) {
        TAccountWeightsEnv env(false, "Prod");
        TAccountWriteSession<EWriteProtocol::PQv1> beforePolicy(env, "allowed", "before-policy");
        env.SetWeights("prod", "dc1:10,dc2:-", 1);
        env.SetWeights("allowed", "dc1:-", 1);
        beforePolicy.ExpectDisabled();

        TAccountWriteSession<EWriteProtocol::PQv1> preferred(env, "Prod", "preferred", "dc2");
        preferred.Write();
        env.SetWeights("prod", "dc1:-,dc2:-", 2);
        // Ignoring a rebalance must not suppress disabling writes in the local cluster.
        preferred.ExpectDisabled();
    }

    Y_UNIT_TEST_QUAD(PreferredClusterAccountPolicy, positiveWeight, explicitEnable) {
        TAccountWeightsEnv env(false, "Prod");
        TAccountWriteSession<EWriteProtocol::PQv1> beforePolicy(env, "allowed", "before-policy");
        env.SetWeights("prod", positiveWeight ? "dc1:10,dc2:10,dc2:-" : "dc1:10,dc2:-", 1);
        env.SetWeights("allowed", "dc1:-", 1);
        // Wait until the write service has processed the account policy.
        beforePolicy.ExpectDisabled();

        TAccountWriteSession<EWriteProtocol::PQv1> preferred(env, "Prod", "preferred", "dc2");
        TAccountWriteSession<EWriteProtocol::PQv1> afterInit(env, "missing", "after-init");
        env.SetWeights("missing", "dc1:-", 1);
        // Force a refresh after registration of the preference.
        afterInit.ExpectDisabled();
        preferred.Write();

        // A zero weight permits rebalancing, with or without an explicit '+' marker.
        env.SetWeights("prod", explicitEnable ? "dc1:10,dc2:0,dc2:+" : "dc1:10,dc2:0", 2);
        preferred.ExpectPreferredClusterMismatch();
    }

    Y_UNIT_TEST_TWIN(PQv0, explicitEnable) {
        CheckAccountWritePolicy<EWriteProtocol::PQv0>(explicitEnable);
    }

    Y_UNIT_TEST_TWIN(PQv1, explicitEnable) {
        CheckAccountWritePolicy<EWriteProtocol::PQv1>(explicitEnable);
    }

    Y_UNIT_TEST_TWIN(Topic, explicitEnable) {
        CheckAccountWritePolicy<EWriteProtocol::Topic>(explicitEnable);
    }

    Y_UNIT_TEST_TWIN(PQv0MixedCaseAccount, mixedCaseRow) {
        CheckAccountWritePolicy<EWriteProtocol::PQv0>(true, "Prod", mixedCaseRow ? "Prod" : "prod");
    }

    Y_UNIT_TEST_TWIN(PQv1MixedCaseAccount, mixedCaseRow) {
        CheckAccountWritePolicy<EWriteProtocol::PQv1>(true, "Prod", mixedCaseRow ? "Prod" : "prod");
    }

    Y_UNIT_TEST_TWIN(TopicMixedCaseAccount, mixedCaseRow) {
        CheckAccountWritePolicy<EWriteProtocol::Topic>(true, "Prod", mixedCaseRow ? "Prod" : "prod");
    }
}

} // namespace NKikimr::NPersQueueTests
