#include "table_writer.h"
#include "topic_reader_ut.h"
#include "worker.h"
#include "service.h"

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/replication/common/schema_change.h>

#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/replication/ut_helpers/write_topic.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/services/persqueue_v1/actors/events.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>

#include <util/string/builder.h>

#include <optional>

namespace NKikimr::NReplication::NService {

Y_UNIT_TEST_SUITE(ServiceCredentials) {
    using namespace NTestHelpers;

    // Reader creation stays blocked: these tests exercise cache identity and
    // ownership without creating SDK sessions or contacting IAM services.
    class TCredentialCacheEnv {
    public:
        TEnv<> Env{true, ERuntimeMode::Simulated};
        TTestActorRuntime& Runtime = Env.GetRuntime();
        const TActorId Edge = Env.GetSender();
        const TActorId Service = Runtime.Register(CreateReplicationService());
        NActors::TBlockEvents<TEvYdbProxy::TEvCreateTopicReaderRequest> Blocked{Runtime};
        THashSet<TActorId> Poisoned;

        NKikimrReplication::TEvWorkerStatus WaitStopped(ui64 id) {
            auto record = RequireStatus(id, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED);
            Workers.erase(id);
            return record;
        }

        TCredentialCacheEnv()
            : PoisonObserver(Runtime.AddObserver<TEvents::TEvPoison>([this](TEvents::TEvPoison::TPtr& ev) {
                Poisoned.insert(ev->GetRecipientRewrite());
            }))
        {
            Runtime.SetFastSimulatedTime(false);
            Env.CreateTable("/Root", *MakeTableDescription(TTestTableDescription{
                .Name = "Table",
                .KeyColumns = {"key"},
                .Columns = {{.Name = "key", .Type = "Uint32"}, {.Name = "value", .Type = "Utf8"}},
            }));
            Handshake(42, 1);
        }

        NKikimrReplication::TEvStatus Handshake(ui64 tabletId, ui64 generation) {
            Runtime.Send(new IEventHandle(Service, Edge, new TEvService::TEvHandshake(tabletId, generation)));
            auto status = Runtime.GrabEdgeEvent<TEvService::TEvStatus>(Edge, TDuration::Seconds(30));
            UNIT_ASSERT(status);
            ControllerGenerations[tabletId] = generation;
            return status->Get()->Record;
        }

        TActorId Start(ui64 id, const NKikimrReplication::TConnectionParams& credentials, ui64 tabletId = 42) {
            auto run = MakeHolder<TEvService::TEvRunWorker>();
            run->Record.MutableController()->SetTabletId(tabletId);
            run->Record.MutableController()->SetGeneration(ControllerGenerations.at(tabletId));
            auto* worker = run->Record.MutableWorker();
            worker->SetReplicationId(1);
            worker->SetTargetId(1);
            worker->SetWorkerId(id);
            auto* command = run->Record.MutableCommand();
            command->SetDatabase("/Root");
            auto* reader = command->MutableRemoteTopicReader();
            auto* connection = reader->MutableConnectionParams();
            connection->CopyFrom(credentials);
            connection->SetEndpoint(Env.GetEndpoint());
            connection->SetDatabase(Env.GetDatabase());
            reader->SetTopicPath("/Root/topic");
            reader->SetConsumerName("consumer");
            reader->SetTopicPartitionId(0);
            Env.GetPathId("/Root/Table").ToProto(command->MutableLocalTableWriter()->MutablePathId());
            const auto requestCount = Blocked.size();
            Runtime.Send(new IEventHandle(Service, Edge, run.Release()));
            RequireStatus(id, NKikimrReplication::TEvWorkerStatus::STATUS_RUNNING);
            Runtime.WaitFor("remote reader request", [&] { return Blocked.size() == requestCount + 1; }, TDuration::Seconds(30));
            Workers.emplace(id, std::make_pair(Blocked.back()->Sender, tabletId));
            return Blocked.back()->GetRecipientRewrite();
        }

        void SendStop(ui64 id, ui64 generation) {
            auto stop = MakeHolder<TEvService::TEvStopWorker>();
            stop->Record.MutableController()->SetTabletId(Workers.at(id).second);
            stop->Record.MutableController()->SetGeneration(generation);
            stop->Record.MutableWorker()->SetReplicationId(1);
            stop->Record.MutableWorker()->SetTargetId(1);
            stop->Record.MutableWorker()->SetWorkerId(id);
            Runtime.Send(new IEventHandle(Service, Edge, stop.Release()));
        }

        TActorId Stop(ui64 id) {
            const auto [reader, tabletId] = Workers.at(id);
            SendStop(id, ControllerGenerations.at(tabletId));
            RequireStatus(id, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED);
            Workers.erase(id);
            Runtime.WaitFor("worker stopped its reader", [&] { return Poisoned.contains(reader); }, TDuration::Seconds(30));
            return reader;
        }

        void CompleteStoppedReader(const TActorId& reader) {
            for (const auto& request : Blocked) {
                if (request->Sender == reader) {
                    Runtime.Send(new IEventHandle(reader, request->GetRecipientRewrite(),
                        new TEvYdbProxy::TEvCreateTopicReaderResponse(TActorId{})));
                    Runtime.WaitFor("stopped reader completed creation", [&] {
                        return !Runtime.FindActor(reader);
                    }, TDuration::Seconds(30));
                    return;
                }
            }
            UNIT_FAIL("missing held reader creation");
        }

        void RequireReclaimed(const TActorId& proxy) {
            Runtime.WaitFor("unused remote proxy reclaimed while service survives", [&] {
                UNIT_ASSERT(Runtime.FindActor(Service));
                return !Runtime.FindActor(proxy);
            }, TDuration::Seconds(90));
        }

        void Finish() {
            while (!Workers.empty()) {
                Stop(Workers.begin()->first);
            }
            THashSet<TActorId> readers;
            THashSet<TActorId> proxies;
            for (const auto& request : Blocked) {
                const auto reader = request->Sender;
                const auto proxy = request->GetRecipientRewrite();
                readers.insert(reader);
                proxies.insert(proxy);
                // A stopped reader awaits its pending create response. Complete
                // teardown only, without delivering the held SDK request.
                Runtime.Send(new IEventHandle(reader, Edge, new TEvents::TEvPoison()));
                Runtime.Send(IEventHandle::Create(reader, proxy, NActors::NewEvent<TEvYdbProxy::TEvCreateTopicReaderResponse>(TActorId{})));
            }
            Blocked.clear();
            Blocked.Stop();
            Runtime.WaitFor("stopped pending readers", [&] {
                for (const auto& reader : readers) {
                    if (Runtime.FindActor(reader)) {
                        return false;
                    }
                }
                return true;
            }, TDuration::Seconds(30));
            Runtime.Send(new IEventHandle(Service, Edge, new TEvents::TEvPoison()));
            Runtime.Send(new IEventHandle(Env.GetYdbProxy(), Edge, new TEvents::TEvPoison()));
            Runtime.WaitFor("cached proxies stopped", [&] {
                for (const auto& proxy : proxies) {
                    if (Runtime.FindActor(proxy)) {
                        return false;
                    }
                }
                return !Runtime.FindActor(Service) && !Runtime.FindActor(Env.GetYdbProxy());
            }, TDuration::Seconds(30));
            PoisonObserver.Remove();
        }

    private:
        NKikimrReplication::TEvWorkerStatus RequireStatus(ui64 id, NKikimrReplication::TEvWorkerStatus::EStatus expected) {
            auto status = Runtime.GrabEdgeEventIf<TEvService::TEvWorkerStatus>(Edge, [](const auto& ev) {
                // Ignore periodic reports while waiting for a worker lifecycle event.
                const auto reason = ev->Get()->Record.GetReason();
                return reason != NKikimrReplication::TEvWorkerStatus::REASON_INFO
                    && reason != NKikimrReplication::TEvWorkerStatus::REASON_STATS;
            }, TDuration::Seconds(30));
            UNIT_ASSERT(status);
            const auto& record = status->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetWorker().GetReplicationId(), 1);
            UNIT_ASSERT_VALUES_EQUAL(record.GetWorker().GetTargetId(), 1);
            UNIT_ASSERT_VALUES_EQUAL(record.GetWorker().GetWorkerId(), id);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(record.GetStatus()), static_cast<int>(expected));
            return record;
        }

        THashMap<ui64, std::pair<TActorId, ui64>> Workers;
        THashMap<ui64, ui64> ControllerGenerations;
        TTestActorRuntime::TEventObserverHolder PoisonObserver;
    };

    Y_UNIT_TEST(StaticCredentialsReuseProxyAndPreserveExistingUsers) {
        TCredentialCacheEnv env;
        NKikimrReplication::TConnectionParams first;
        first.MutableStaticCredentials()->SetUser("user");
        first.MutableStaticCredentials()->SetPassword("password1");
        const auto original = env.Start(1, first);
        NKikimrReplication::TConnectionParams same;
        same.CopyFrom(first);
        UNIT_ASSERT_VALUES_EQUAL(env.Start(2, same), original);
        auto changed = first;
        changed.MutableStaticCredentials()->SetPassword("password2");
        const auto replacement = env.Start(3, changed);
        UNIT_ASSERT(replacement != original);
        UNIT_ASSERT(env.Runtime.FindActor(original));
        UNIT_ASSERT(!env.Poisoned.contains(original));
        env.Stop(3);
        UNIT_ASSERT(env.Runtime.FindActor(original));
        UNIT_ASSERT(!env.Poisoned.contains(original));
        env.Finish();
    }

    Y_UNIT_TEST(IdleProxiesRetireAfterTheLastReaderStops) {
        TCredentialCacheEnv env;
        size_t wakeups = 0;
        auto observer = env.Runtime.AddObserver<TEvents::TEvWakeup>([&](TEvents::TEvWakeup::TPtr& ev) {
            if (ev->GetRecipientRewrite() == env.Service) {
                ++wakeups;
            }
        });
        env.Runtime.SimulateSleep(TDuration::Seconds(35));
        UNIT_ASSERT_VALUES_EQUAL(wakeups, 0);

        NKikimrReplication::TConnectionParams credentials;
        credentials.MutableStaticCredentials()->SetUser("user");
        credentials.MutableStaticCredentials()->SetPassword("first");
        const auto originalCredentials = credentials;
        const auto original = env.Start(1, credentials);
        env.Handshake(43, 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Start(2, credentials, 43), original);
        credentials.MutableStaticCredentials()->SetPassword("second");
        const auto refreshed = env.Start(3, credentials);
        UNIT_ASSERT(refreshed != original);
        UNIT_ASSERT_VALUES_EQUAL(env.Start(4, credentials), refreshed);
        credentials.MutableStaticCredentials()->SetPassword("third");
        const auto third = env.Start(5, credentials);
        UNIT_ASSERT(third != original && third != refreshed);

        env.CompleteStoppedReader(env.Stop(1));
        env.Runtime.SimulateSleep(TDuration::Seconds(35));
        UNIT_ASSERT_VALUES_EQUAL(wakeups, 1);
        UNIT_ASSERT(env.Runtime.FindActor(original)); // Another session still uses it.
        UNIT_ASSERT_VALUES_EQUAL(env.Start(6, originalCredentials), original);
        env.CompleteStoppedReader(env.Stop(3));
        env.CompleteStoppedReader(env.Stop(4));
        env.RequireReclaimed(refreshed);
        UNIT_ASSERT(env.Runtime.FindActor(original));
        UNIT_ASSERT(env.Runtime.FindActor(third));
        env.CompleteStoppedReader(env.Stop(2));
        env.Runtime.SimulateSleep(TDuration::Seconds(35));
        UNIT_ASSERT(env.Runtime.FindActor(original)); // Its other session still uses it.
        env.CompleteStoppedReader(env.Stop(6));
        env.RequireReclaimed(original);
        // The stopped worker's pending reader is the last user of this proxy.
        const auto reader = env.Stop(5);
        env.Runtime.SimulateSleep(TDuration::Seconds(35));
        UNIT_ASSERT(env.Runtime.FindActor(reader));
        UNIT_ASSERT(env.Runtime.FindActor(third));
        env.CompleteStoppedReader(reader);
        env.RequireReclaimed(third);
        const auto lastWakeup = wakeups;
        env.Runtime.SimulateSleep(TDuration::Seconds(35));
        UNIT_ASSERT_VALUES_EQUAL(wakeups, lastWakeup);

        const auto restarted = env.Start(7, credentials);
        env.CompleteStoppedReader(env.Stop(7));
        env.RequireReclaimed(restarted);
        observer.Remove();
        env.Finish();
    }

    Y_UNIT_TEST(ControllerHandshakeAdoptsLiveProxyUsers) {
        TCredentialCacheEnv env;
        NKikimrReplication::TConnectionParams credentials;
        credentials.MutableStaticCredentials()->SetUser("user");
        credentials.MutableStaticCredentials()->SetPassword("password");
        const auto proxy = env.Start(1, credentials);
        const auto reader = env.Blocked.back()->Sender;
        const auto adopted = env.Handshake(42, 2);
        UNIT_ASSERT_VALUES_EQUAL(adopted.GetWorkers().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(adopted.GetWorkers(0).GetWorkerId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Start(2, credentials), proxy);
        env.SendStop(1, 1); // The old controller cannot stop its adopted worker.
        env.Runtime.SimulateSleep(TDuration::Seconds(35));
        UNIT_ASSERT(env.Runtime.FindActor(reader));
        UNIT_ASSERT(!env.Poisoned.contains(reader));
        UNIT_ASSERT(env.Runtime.FindActor(proxy));
        env.CompleteStoppedReader(env.Stop(1));
        env.Runtime.SimulateSleep(TDuration::Seconds(35));
        UNIT_ASSERT(env.Runtime.FindActor(proxy));
        env.CompleteStoppedReader(env.Stop(2));
        env.RequireReclaimed(proxy);
        env.Finish();
    }

    Y_UNIT_TEST(IamCredentialsReuseProxyByAccountAndResource) {
        TCredentialCacheEnv env;
        NKikimrReplication::TConnectionParams credentials;
        credentials.MutableIamCredentials()->SetServiceAccountId("account1");
        credentials.MutableIamCredentials()->SetResourceId("resource1");
        const auto original = env.Start(1, credentials);
        UNIT_ASSERT_VALUES_EQUAL(env.Start(2, credentials), original);
        credentials.MutableIamCredentials()->SetServiceAccountId("account2");
        UNIT_ASSERT(env.Start(3, credentials) != original);
        credentials.MutableIamCredentials()->SetServiceAccountId("account1");
        credentials.MutableIamCredentials()->SetResourceId("resource2");
        UNIT_ASSERT(env.Start(4, credentials) != original);
        env.Finish();
    }

    Y_UNIT_TEST_TWIN(StaticInitializationStopsWhileOAuthRetries, StaticLogin) {
        TCredentialCacheEnv env;
        auto& runtime = env.Runtime;
        NKikimrReplication::TConnectionParams credentials;
        if (StaticLogin) {
            credentials.MutableStaticCredentials()->SetUser("user");
            credentials.MutableStaticCredentials()->SetPassword("password");
        } else {
            credentials.MutableOAuthToken()->SetToken("root@builtin");
        }
        credentials.SetCredentialInstanceId("current");
        const auto proxy = env.Start(1, credentials);
        const auto firstReader = env.Blocked.front()->Sender;
        const auto session = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(firstReader, proxy, new TEvYdbProxy::TEvCreateTopicReaderResponse(session)));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvYdbProxy::TEvReadTopicRequest>(session, TDuration::Seconds(5)));

        // A retry must reuse the provider while the worker handles the failed reader.
        NActors::TBlockEvents<TEvWorker::TEvGone> gone(runtime,
            [&](const TEvWorker::TEvGone::TPtr& ev) { return ev->Sender == firstReader; });
        runtime.Send(new IEventHandle(firstReader, session, new TEvYdbProxy::TEvTopicReaderGone(
            NYdb::TStatus(NYdb::EStatus::CLIENT_UNAUTHENTICATED, {}))));
        runtime.WaitFor("old reader stopped", [&] { return gone.size() == 1 && !runtime.FindActor(firstReader); },
            TDuration::Seconds(5));
        runtime.SimulateSleep(TDuration::Seconds(35));
        UNIT_ASSERT(runtime.FindActor(proxy));
        gone.Stop().Unblock();

        if (StaticLogin) {
            const auto stopped = env.WaitStopped(1);
            UNIT_ASSERT(stopped.GetReason() == NKikimrReplication::TEvWorkerStatus::REASON_ERROR);
            UNIT_ASSERT(stopped.GetErrorKind() == NKikimrReplication::TEvWorkerStatus::ERROR_KIND_SOURCE_AUTHENTICATION);
            UNIT_ASSERT_VALUES_EQUAL(stopped.GetCredentialInstanceId(), "current");
            UNIT_ASSERT_STRING_CONTAINS(stopped.GetErrorDescription(), "authentication");
            UNIT_ASSERT_VALUES_EQUAL(env.Blocked.size(), 1);
        } else {
            runtime.WaitFor("replacement reader", [&] { return env.Blocked.size() == 2; }, TDuration::Seconds(5));
            const auto replacement = env.Blocked.back()->Sender;
            UNIT_ASSERT_UNEQUAL(firstReader, replacement);
            UNIT_ASSERT_VALUES_EQUAL(env.Blocked.back()->GetRecipientRewrite(), proxy);
            const auto replacementSession = runtime.AllocateEdgeActor();
            runtime.Send(new IEventHandle(replacement, proxy, new TEvYdbProxy::TEvCreateTopicReaderResponse(replacementSession)));
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvYdbProxy::TEvReadTopicRequest>(replacementSession, TDuration::Seconds(5)));
            auto stop = MakeHolder<TEvService::TEvStopWorker>();
            stop->Record.MutableController()->SetTabletId(42);
            stop->Record.MutableController()->SetGeneration(1);
            stop->Record.MutableWorker()->SetReplicationId(1);
            stop->Record.MutableWorker()->SetTargetId(1);
            stop->Record.MutableWorker()->SetWorkerId(1);
            runtime.Send(new IEventHandle(env.Service, env.Edge, stop.Release()));
            env.WaitStopped(1);
            const auto poison = runtime.GrabEdgeEvent<TEvents::TEvPoison>(replacementSession, TDuration::Seconds(5));
            UNIT_ASSERT(poison);
            UNIT_ASSERT_VALUES_EQUAL(poison->Sender, replacement);
        }
        env.Finish();
    }

    Y_UNIT_TEST(NewCredentialIncarnationNeverReusesFailedProvider) {
        TCredentialCacheEnv env;
        NKikimrReplication::TConnectionParams credentials;
        credentials.MutableStaticCredentials()->SetUser("user");
        credentials.MutableStaticCredentials()->SetPassword("same-password");
        credentials.SetCredentialInstanceId("first-resolve");
        const auto original = env.Start(1, credentials);
        credentials.SetCredentialInstanceId("new-secret-version");
        const auto refreshed = env.Start(2, credentials);
        UNIT_ASSERT_UNEQUAL(refreshed, original);
        UNIT_ASSERT_VALUES_EQUAL(env.Start(3, credentials), refreshed);
        credentials.SetCredentialInstanceId("reused-value-new-resolve");
        const auto reused = env.Start(4, credentials);
        UNIT_ASSERT(reused != original && reused != refreshed);
        env.Finish();
    }

    Y_UNIT_TEST(OAuthCredentialsReuseProxyByToken) {
        TCredentialCacheEnv env;
        NKikimrReplication::TConnectionParams credentials;
        credentials.MutableOAuthToken()->SetToken("token1");
        const auto original = env.Start(1, credentials);
        UNIT_ASSERT_VALUES_EQUAL(env.Start(2, credentials), original);
        credentials.MutableOAuthToken()->SetToken("token2");
        UNIT_ASSERT(env.Start(3, credentials) != original);
        env.Finish();
    }

    Y_UNIT_TEST(CredentialKindsUseSeparateProxies) {
        TCredentialCacheEnv env;
        NKikimrReplication::TConnectionParams credentials;
        // Static and OAuth have equal identity/fingerprint payloads in the old
        // key representation, so their separation requires the credential kind.
        credentials.MutableStaticCredentials()->SetUser("");
        credentials.MutableStaticCredentials()->SetPassword("");
        const auto staticProxy = env.Start(1, credentials);
        credentials.MutableOAuthToken()->SetToken("");
        const auto oauthProxy = env.Start(2, credentials);
        credentials.MutableIamCredentials()->SetServiceAccountId("same-identity");
        credentials.MutableIamCredentials()->SetResourceId("test-resource");
        const auto iamProxy = env.Start(3, credentials);
        UNIT_ASSERT(staticProxy != oauthProxy);
        UNIT_ASSERT(staticProxy != iamProxy);
        UNIT_ASSERT(oauthProxy != iamProxy);
        env.Finish();
    }

    Y_UNIT_TEST(ChangedStaticPasswordStartsSourceReadOnSameService) {
        TEnv<true> env("user1", "password1", ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.SetFastSimulatedTime(false);
        const auto edge = env.GetSender();

        auto topic = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(env.GetYdbProxy(),
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic",
                NYdb::NTopic::TCreateTopicSettings()
                    .BeginAddConsumer().ConsumerName("consumer").EndAddConsumer()));
        UNIT_ASSERT_C(topic->Get()->Result.IsSuccess(), topic->Get()->Result.GetIssues().ToString());
        env.CreateTable("/Root", *MakeTableDescription(TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}, {.Name = "value", .Type = "Utf8"}},
        }));

        const auto service = runtime.Register(CreateReplicationService());
        runtime.Send(new IEventHandle(service, edge, new TEvService::TEvHandshake(42, 1)), 0, true);
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvStatus>(edge, TDuration::Seconds(30)));

        THashSet<TActorId> serverReadSessions;
        TTestActorRuntimeBase::TRegistrationObserver previousRegistrationObserver;
        previousRegistrationObserver = runtime.SetRegistrationObserverFunc(
            [&](TTestActorRuntimeBase& actorRuntime, const TActorId& parent, const TActorId& actorId) {
                previousRegistrationObserver(actorRuntime, parent, actorId);
                if (actorRuntime.FindActor(actorId)->GetActivityType() == NKikimrServices::TActivity::FRONT_PQ_READ) {
                    serverReadSessions.insert(actorId);
                }
            });
        Y_DEFER {
            runtime.SetRegistrationObserverFunc(std::move(previousRegistrationObserver));
        };

        auto oldRun = MakeHolder<TEvService::TEvRunWorker>();
        oldRun->Record.MutableController()->SetTabletId(42);
        oldRun->Record.MutableController()->SetGeneration(1);
        oldRun->Record.MutableWorker()->SetReplicationId(1);
        oldRun->Record.MutableWorker()->SetTargetId(1);
        oldRun->Record.MutableWorker()->SetWorkerId(0);
        auto* command = oldRun->Record.MutableCommand();
        command->SetDatabase("/Root");
        auto* reader = command->MutableRemoteTopicReader();
        auto* connection = reader->MutableConnectionParams();
        connection->SetEndpoint(env.GetEndpoint());
        connection->SetDatabase(env.GetDatabase());
        connection->MutableStaticCredentials()->SetUser("user1");
        connection->MutableStaticCredentials()->SetPassword("password1");
        reader->SetTopicPath("/Root/topic");
        reader->SetConsumerName("consumer");
        reader->SetTopicPartitionId(0);
        env.GetPathId("/Root/Table").ToProto(command->MutableLocalTableWriter()->MutablePathId());

        auto newRun = MakeHolder<TEvService::TEvRunWorker>();
        newRun->Record.CopyFrom(oldRun->Record);
        newRun->Record.MutableCommand()->MutableRemoteTopicReader()->MutableConnectionParams()
            ->MutableStaticCredentials()->SetPassword("password2");
        const auto workerId = oldRun->Record.GetWorker();

        auto requireStatus = [&](NKikimrReplication::TEvWorkerStatus::EStatus expected) {
            auto status = runtime.GrabEdgeEvent<TEvService::TEvWorkerStatus>(edge, TDuration::Seconds(30));
            UNIT_ASSERT(status);
            UNIT_ASSERT_VALUES_EQUAL(status->Get()->Record.GetWorker().SerializeAsString(), workerId.SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(status->Get()->Record.GetStatus()), static_cast<int>(expected));
        };

        NActors::TBlockEvents<TEvYdbProxy::TEvCreateTopicReaderRequest> blocked(runtime);
        runtime.Send(new IEventHandle(service, edge, oldRun.Release()));
        requireStatus(NKikimrReplication::TEvWorkerStatus::STATUS_RUNNING);
        runtime.WaitFor("first remote reader request", [&] { return blocked.size() == 1; }, TDuration::Seconds(30));
        const auto oldReader = blocked.front()->Sender;
        const auto oldProxy = blocked.front()->GetRecipientRewrite();

        auto stop = MakeHolder<TEvService::TEvStopWorker>();
        stop->Record.MutableController()->SetTabletId(42);
        stop->Record.MutableController()->SetGeneration(1);
        stop->Record.MutableWorker()->CopyFrom(workerId);
        runtime.Send(new IEventHandle(service, edge, stop.Release()));
        requireStatus(NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED);

        constexpr auto data = R"({"key":[7], "update":{"value":"after-rotation"}})";
        UNIT_ASSERT(env.RunCall([&] { return WriteTopic(env, "/Root/topic", data); }));

        env.RotatePassword("user1", "password2", "password1");

        TActorId oldSession;
        bool oldSessionPoisoned = false;
        auto observeResponse = runtime.AddObserver<TEvYdbProxy::TEvCreateTopicReaderResponse>(
            [&](TEvYdbProxy::TEvCreateTopicReaderResponse::TPtr& ev) {
                if (ev->Sender == oldProxy && ev->GetRecipientRewrite() == oldReader) {
                    oldSession = ev->Get()->Result;
                }
            });
        auto observePoison = runtime.AddObserver<TEvents::TEvPoison>([&](TEvents::TEvPoison::TPtr& ev) {
            if (oldSession && ev->GetRecipientRewrite() == oldSession) {
                oldSessionPoisoned = true;
            }
        });
        blocked.Stop().Unblock(1);
        runtime.WaitFor("old reader cleanup", [&] { return oldSessionPoisoned; }, TDuration::Seconds(30));
        UNIT_ASSERT(oldSession);
        observeResponse.Remove();
        observePoison.Remove();

        struct TReadProof {
            ui32 Partition;
            ui64 Offset;
            TString Data;
        };
        TVector<TReadProof> reads;
        auto observeData = runtime.AddObserver<TEvWorker::TEvData>([&](TEvWorker::TEvData::TPtr& ev) {
            for (const auto& record : ev->Get()->Records) {
                reads.push_back({ev->Get()->PartitionId, record.GetOffset(), record.GetData()});
            }
        });
        TActorId newSession;
        TActorId newProxy;
        auto observeNewReader = runtime.AddObserver<TEvYdbProxy::TEvCreateTopicReaderResponse>(
            [&](TEvYdbProxy::TEvCreateTopicReaderResponse::TPtr& ev) {
                newSession = ev->Get()->Result;
                newProxy = ev->Sender;
            });

        runtime.Send(new IEventHandle(service, edge, newRun.Release()));
        requireStatus(NKikimrReplication::TEvWorkerStatus::STATUS_RUNNING);
        TDispatchOptions readOptions;
        readOptions.CustomFinalCondition = [&] { return !reads.empty(); };
        readOptions.FinalEvents.emplace_back([](IEventHandle&) { return false; });
        runtime.DispatchEvents(readOptions, TDuration::Seconds(30));
        UNIT_ASSERT_C(!reads.empty(), "replacement worker did not read source after password rotation");
        UNIT_ASSERT_VALUES_EQUAL(reads.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(reads[0].Partition, 0);
        UNIT_ASSERT_VALUES_EQUAL(reads[0].Offset, 0);
        UNIT_ASSERT_VALUES_EQUAL(reads[0].Data, data);
        observeData.Remove();
        observeNewReader.Remove();
        UNIT_ASSERT(newSession);
        UNIT_ASSERT(newProxy);
        UNIT_ASSERT(newProxy != oldProxy);

        THashSet<TActorId> cleanupActors{service, env.GetYdbProxy(), oldReader, oldSession, oldProxy, newSession, newProxy};
        auto observeShutdown = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->HasEvent() && ev->GetTypeRewrite() == TEvents::TEvPoison::EventType
                && cleanupActors.contains(ev->Sender))
            {
                cleanupActors.insert(ev->GetRecipientRewrite());
            }
        });

        auto stopNew = MakeHolder<TEvService::TEvStopWorker>();
        stopNew->Record.MutableController()->SetTabletId(42);
        stopNew->Record.MutableController()->SetGeneration(1);
        stopNew->Record.MutableWorker()->CopyFrom(workerId);
        runtime.Send(new IEventHandle(service, edge, stopNew.Release()));
        requireStatus(NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED);
        runtime.WaitFor("source readers stopped", [&] {
            return !runtime.FindActor(oldReader) && !runtime.FindActor(oldSession) && !runtime.FindActor(newSession);
        }, TDuration::Seconds(30));
        runtime.Send(new IEventHandle(service, edge, new TEvents::TEvPoison()));
        runtime.Send(new IEventHandle(env.GetYdbProxy(), edge, new TEvents::TEvPoison()));
        runtime.WaitFor("owned replication actors stopped", [&] {
            for (const auto& actor : cleanupActors) {
                if (runtime.FindActor(actor)) {
                    return false;
                }
            }
            return true;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_C(!serverReadSessions.empty(), "source read session was not registered on the server");
        for (const auto& actor : serverReadSessions) {
            if (runtime.FindActor(actor)) {
                runtime.Send(IEventHandle::Create(actor, edge, NActors::NewEvent<NGRpcProxy::V1::TEvPQProxy::TEvDone>()));
            }
        }
        runtime.WaitFor("server read sessions stopped", [&] {
            for (const auto& actor : serverReadSessions) {
                if (runtime.FindActor(actor)) {
                    return false;
                }
            }
            return true;
        }, TDuration::Seconds(30));
        observeShutdown.Remove();
    }
}

Y_UNIT_TEST_SUITE(ServiceSchemaProtocol) {
    using namespace NTestHelpers;

    Y_UNIT_TEST(ReportsMatchControllerIndexMetadataSupport) {
        for (const bool supportsIndexes : {false, true}) {
            TEnv env;
            auto& runtime = env.GetRuntime();
            const auto edge = env.GetSender();
            auto topic = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(env.GetYdbProxy(),
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic",
                    NYdb::NTopic::TCreateTopicSettings()
                        .BeginAddConsumer().ConsumerName("consumer").EndAddConsumer()));
            UNIT_ASSERT_C(topic->Get()->Result.IsSuccess(), topic->Get()->Result.GetIssues().ToString());
            env.CreateTable("/Root", *MakeTableDescription(TTestTableDescription{
                .Name = "Table",
                .KeyColumns = {"key"},
                .Columns = {{.Name = "key", .Type = "Uint32"}, {.Name = "value", .Type = "Utf8"}},
            }));

            const auto service = runtime.Register(CreateReplicationService());
            auto handshake = MakeHolder<TEvService::TEvHandshake>(42, 1);
            handshake->Record.SetSupportsIndexMetadata(supportsIndexes);
            runtime.Send(new IEventHandle(service, edge, handshake.Release()));
            runtime.GrabEdgeEvent<TEvService::TEvStatus>(edge);
            auto run = MakeHolder<TEvService::TEvRunWorker>();
            run->Record.MutableController()->SetTabletId(42);
            run->Record.MutableController()->SetGeneration(1);
            run->Record.MutableWorker()->SetReplicationId(1);
            run->Record.MutableWorker()->SetTargetId(1);
            run->Record.MutableWorker()->SetWorkerId(0);
            auto* command = run->Record.MutableCommand();
            command->SetDatabase("/Root");
            auto* reader = command->MutableRemoteTopicReader();
            auto* connection = reader->MutableConnectionParams();
            connection->SetEndpoint(env.GetEndpoint());
            connection->SetDatabase(env.GetDatabase());
            connection->MutableOAuthToken()->SetToken("root@builtin");
            reader->SetTopicPath("/Root/topic");
            reader->SetConsumerName("consumer");
            reader->SetTopicPartitionId(0);
            env.GetPathId("/Root/Table").ToProto(command->MutableLocalTableWriter()->MutablePathId());
            runtime.Send(new IEventHandle(service, edge, run.Release()));
            runtime.GrabEdgeEvent<TEvService::TEvWorkerStatus>(edge);
            UNIT_ASSERT(WriteTopic(env, "/Root/topic", R"json({
                "tableChanges": [{"table": {
                    "schemaVersion": 2,
                    "indexes": {},
                    "columns": {"key": {"type": "Uint32"}, "value": {"type": "Utf8"}},
                    "primaryKeyColumnNames": ["key"]
                }}],
                "ts": [1, 1]
            })json"));
            const auto first = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeReport>(edge);
            UNIT_ASSERT_VALUES_EQUAL(first->Get()->Record.GetSchema().HasIndexes(), supportsIndexes);
            auto next = MakeHolder<TEvService::TEvHandshake>(42, 2);
            next->Record.SetSupportsIndexMetadata(!supportsIndexes);
            runtime.Send(new IEventHandle(service, edge, next.Release()));
            runtime.GrabEdgeEvent<TEvService::TEvStatus>(edge);
            const auto replay = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeReport>(edge);
            UNIT_ASSERT_VALUES_EQUAL(replay->Get()->Record.GetSchema().HasIndexes(), !supportsIndexes);
        }
    }
}

Y_UNIT_TEST_SUITE(Worker) {
    using namespace NTestHelpers;

    Y_UNIT_TEST(SchemaEqualityAcceptsMissingIndexMetadata) {
        NKikimrReplication::TSchemaChange legacy;
        legacy.SetSourceSchemaVersion(1);
        auto empty = legacy;
        empty.MutableIndexes();
        auto indexed = empty;
        indexed.MutableIndexes()->AddItems()->SetName("by_value");
        UNIT_ASSERT(IsSameSchemaChange(legacy, empty));
        UNIT_ASSERT(IsSameSchemaChange(empty, legacy));
        UNIT_ASSERT(IsSameSchemaChange(legacy, indexed));
        UNIT_ASSERT(!IsSameSchemaChange(empty, indexed));
        auto conflicting = indexed;
        conflicting.MutableIndexes()->MutableItems(0)->SetName("other");
        UNIT_ASSERT(!IsSameSchemaChange(indexed, conflicting));
        conflicting.ClearIndexes();
        conflicting.SetSourceSchemaVersion(2);
        UNIT_ASSERT(!IsSameSchemaChange(indexed, conflicting));
    }

    Y_UNIT_TEST(ReaderRestartBeforeSchemaCheckpointSkipsBufferedReplay) {
        class TWriter final : public TActor<TWriter> {
        public:
            TWriter(const TActorId& edge, const NKikimrReplication::TSchemaChange& schema)
                : TActor(&TThis::StateWork)
                , Edge(edge)
                , Schema(schema)
            {}

        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
            }

            void Handle(TEvWorker::TEvData::TPtr& ev) {
                Send(Edge, NActors::NewEvent<TEvWorker::TEvData>(
                    ev->Get()->PartitionId, ev->Get()->Source, ev->Get()->Records));
                if (!BarrierReported) {
                    BarrierReported = true;
                    Send(Worker, NActors::NewEvent<TEvWorker::TEvSchemaChange>(Schema, 1));
                } else {
                    Send(Worker, NActors::NewEvent<TEvWorker::TEvPoll>());
                }
            }

            void Handle(TEvService::TEvSchemaChangeResult::TPtr&) {
                Send(Worker, NActors::NewEvent<TEvWorker::TEvSchemaChangeApplied>(Schema));
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvData, Handle);
                    hFunc(TEvService::TEvSchemaChangeResult, Handle);
                }
            }

            const TActorId Edge;
            const NKikimrReplication::TSchemaChange Schema;
            TActorId Worker;
            bool BarrierReported = false;
        };

        TEnv env;
        auto& runtime = env.GetRuntime();
        const auto edge = env.GetSender();
        const auto ydbProxy = runtime.AllocateEdgeActor();
        const auto firstReadSession = runtime.AllocateEdgeActor();
        const auto replacementReadSession = runtime.AllocateEdgeActor();

        NKikimrReplication::TSchemaChange schema;
        schema.MutableVersion()->SetStep(1);
        schema.MutableVersion()->SetTxId(1);
        schema.SetSourceSchemaVersion(1);

        const auto settings = TEvYdbProxy::TTopicReaderSettings()
            .ConsumerName("consumer")
            .AppendTopics(NYdb::NTopic::TTopicReadSettings()
                .Path("/Root/topic")
                .AppendPartitionIds(0));

        const auto worker = runtime.Register(CreateWorker(edge,
            [ydbProxy, settings] { return CreateRemoteTopicReader(ydbProxy, settings); },
            [edge, schema] { return new TWriter(edge, schema); }));

        auto create = runtime.GrabEdgeEventRethrow<TEvYdbProxy::TEvCreateTopicReaderRequest>(ydbProxy);
        const auto firstReader = create->Sender;
        runtime.Send(IEventHandle::Create(firstReader, ydbProxy,
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicReaderResponse>(firstReadSession)));
        runtime.Send(IEventHandle::Create(firstReader, firstReadSession,
            NActors::NewEvent<TEvYdbProxy::TEvStartTopicReadingSession>("first", 0, std::nullopt)));
        runtime.GrabEdgeEventRethrow<TEvYdbProxy::TEvReadTopicRequest>(firstReadSession);

        runtime.Send(IEventHandle::Create(firstReader, firstReadSession,
            NActors::NewEvent<TEvYdbProxy::TEvReadTopicResponse>(0, TVector<TTopicMessage>{
                TTopicMessage(0, "old-schema"),
                TTopicMessage(1, "schema"),
                TTopicMessage(2, "retained-suffix"),
            })));
        auto data = runtime.GrabEdgeEventRethrow<TEvWorker::TEvData>(edge);
        UNIT_ASSERT_VALUES_EQUAL(data->Get()->Records.size(), 3);

        auto commit = runtime.GrabEdgeEventRethrow<TEvYdbProxy::TEvCommitOffsetRequest>(ydbProxy);
        UNIT_ASSERT_VALUES_EQUAL(std::get<3>(commit->Get()->GetArgs()), 1);

        runtime.Send(IEventHandle::Create(firstReader, firstReadSession,
            NActors::NewEvent<TEvYdbProxy::TEvTopicReaderGone>(
                NYdb::TStatus(NYdb::EStatus::UNAVAILABLE, {}))));

        create = runtime.GrabEdgeEventRethrow<TEvYdbProxy::TEvCreateTopicReaderRequest>(ydbProxy);
        const auto replacementReader = create->Sender;
        UNIT_ASSERT_VALUES_UNEQUAL(replacementReader, firstReader);
        runtime.Send(IEventHandle::Create(replacementReader, ydbProxy,
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicReaderResponse>(replacementReadSession)));
        runtime.Send(IEventHandle::Create(replacementReader, replacementReadSession,
            NActors::NewEvent<TEvYdbProxy::TEvStartTopicReadingSession>("replacement", 0, std::nullopt)));

        commit = runtime.GrabEdgeEventRethrow<TEvYdbProxy::TEvCommitOffsetRequest>(ydbProxy);
        UNIT_ASSERT_VALUES_EQUAL(std::get<3>(commit->Get()->GetArgs()), 1);
        runtime.Send(IEventHandle::Create(replacementReader, ydbProxy,
            NActors::NewEvent<TEvYdbProxy::TEvCommitOffsetResponse>(
                NYdb::TStatus(NYdb::EStatus::SUCCESS, {}))));
        runtime.GrabEdgeEventRethrow<TEvYdbProxy::TEvCommitOffsetRequest>(replacementReadSession);
        runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);

        auto release = MakeHolder<TEvService::TEvSchemaChangeResult>();
        release->Record.MutableSchema()->CopyFrom(schema);
        release->Record.SetOffset(1);
        runtime.Send(new IEventHandle(worker, edge, release.Release()));
        auto report = runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);
        UNIT_ASSERT(report->Get()->Record.GetApplied());

        auto applied = MakeHolder<TEvService::TEvSchemaChangeResult>();
        applied->Record.MutableSchema()->CopyFrom(schema);
        applied->Record.SetOffset(1);
        applied->Record.SetApplied(true);
        runtime.Send(new IEventHandle(worker, edge, applied.Release()));

        commit = runtime.GrabEdgeEventRethrow<TEvYdbProxy::TEvCommitOffsetRequest>(ydbProxy);
        UNIT_ASSERT_VALUES_EQUAL(std::get<3>(commit->Get()->GetArgs()), 2);
        runtime.Send(IEventHandle::Create(replacementReader, ydbProxy,
            NActors::NewEvent<TEvYdbProxy::TEvCommitOffsetResponse>(
                NYdb::TStatus(NYdb::EStatus::SUCCESS, {}))));
        runtime.GrabEdgeEventRethrow<TEvYdbProxy::TEvCommitOffsetRequest>(replacementReadSession);
        report = runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);
        UNIT_ASSERT(report->Get()->Record.GetCompleted());

        auto completed = MakeHolder<TEvService::TEvSchemaChangeResult>();
        completed->Record.MutableSchema()->CopyFrom(schema);
        completed->Record.SetOffset(1);
        completed->Record.SetApplied(true);
        completed->Record.SetCompleted(true);
        runtime.Send(new IEventHandle(worker, edge, completed.Release()));

        data = runtime.GrabEdgeEventRethrow<TEvWorker::TEvData>(edge);
        UNIT_ASSERT_VALUES_EQUAL(data->Get()->Records.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(data->Get()->Records.front().GetOffset(), 2);
        runtime.GrabEdgeEventRethrow<TEvYdbProxy::TEvReadTopicRequest>(replacementReadSession);

        runtime.Send(IEventHandle::Create(replacementReader, replacementReadSession,
            NActors::NewEvent<TEvYdbProxy::TEvReadTopicResponse>(0, TVector<TTopicMessage>{
                TTopicMessage(0, "old-schema"),
                TTopicMessage(1, "schema"),
                TTopicMessage(2, "retained-suffix"),
                TTopicMessage(3, "new-data"),
            })));
        data = runtime.GrabEdgeEventRethrow<TEvWorker::TEvData>(edge);
        UNIT_ASSERT_VALUES_EQUAL(data->Get()->Records.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(data->Get()->Records.front().GetOffset(), 3);
    }

    Y_UNIT_TEST(ReaderRestartRetriesTransferWriterCheckpoint) {
        class TReader final : public TActor<TReader> {
        public:
            TReader(const TActorId& edge, ui32& generation, TActorId& latestReader)
                : TActor(&TThis::StateWork)
                , Edge(edge)
                , Generation(++generation)
                , LatestReader(latestReader)
            {}

        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                LatestReader = SelfId();
                if (Generation == 2) {
                    Send(Edge, NActors::NewEvent<TEvents::TEvWakeup>());
                } else {
                    Start();
                }
            }

            void Handle(TEvents::TEvWakeup::TPtr&) {
                Start();
            }

            void Start() {
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
                Send(Worker, NActors::NewEvent<TEvWorker::TEvReaderStarted>(0));
            }

            void Handle(TEvWorker::TEvPoll::TPtr& ev) {
                Send(Edge, NActors::NewEvent<TEvWorker::TEvPoll>(ev->Get()->SkipCommit));
            }

            void Handle(TEvWorker::TEvCommit::TPtr& ev) {
                Send(Edge, NActors::NewEvent<TEvWorker::TEvCommit>(ev->Get()->Offset));
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvents::TEvWakeup, Handle);
                    hFunc(TEvWorker::TEvPoll, Handle);
                    hFunc(TEvWorker::TEvCommit, Handle);
                }
            }

            const TActorId Edge;
            const ui32 Generation;
            TActorId& LatestReader;
            TActorId Worker;
        };

        class TWriter final : public TActor<TWriter> {
        public:
            TWriter(const TActorId& edge, TActorId& latestWriter)
                : TActor(&TThis::StateWork)
                , Edge(edge)
                , LatestWriter(latestWriter)
            {}

        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                LatestWriter = SelfId();
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
            }

            void Handle(TEvWorker::TEvData::TPtr& ev) {
                Send(Edge, NActors::NewEvent<TEvWorker::TEvData>(
                    ev->Get()->PartitionId, ev->Get()->Source, ev->Get()->Records));
            }

            void Handle(TEvents::TEvWakeup::TPtr&) {
                Send(Worker, NActors::NewEvent<TEvWorker::TEvCommit>(3));
                Send(Worker, NActors::NewEvent<TEvWorker::TEvPoll>());
                Send(Worker, TEvWorker::TEvStatus::FromOperation(EWorkerOperation::NONE));
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvData, Handle);
                    hFunc(TEvents::TEvWakeup, Handle);
                }
            }

            const TActorId Edge;
            TActorId& LatestWriter;
            TActorId Worker;
        };

        TEnv env;
        auto& runtime = env.GetRuntime();
        const auto edge = env.GetSender();

        ui32 readerGeneration = 0;
        TActorId latestReader;
        TActorId latestWriter;
        const auto worker = runtime.Register(CreateWorker(edge,
            [edge, &readerGeneration, &latestReader] {
                return new TReader(edge, readerGeneration, latestReader);
            },
            [edge, &latestWriter] { return new TWriter(edge, latestWriter); }));

        runtime.GrabEdgeEventRethrow<TEvWorker::TEvPoll>(edge);
        const auto reader = latestReader;
        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvData>(0, "source", TVector<NKikimr::NReplication::TTopicMessage>{
            TTopicMessage(0, "first"),
            TTopicMessage(1, "second"),
            TTopicMessage(2, "third"),
        })));
        runtime.GrabEdgeEventRethrow<TEvWorker::TEvData>(edge);

        runtime.Send(IEventHandle::Create(worker, reader,
            NActors::NewEvent<TEvWorker::TEvGone>(TEvWorker::TEvGone::UNAVAILABLE)));
        auto replacementHandshake = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);
        const auto replacementReader = latestReader;
        UNIT_ASSERT_VALUES_EQUAL(readerGeneration, 2);
        UNIT_ASSERT_VALUES_EQUAL(replacementHandshake->Sender, replacementReader);

        runtime.Send(IEventHandle::Create(latestWriter, edge, NActors::NewEvent<TEvents::TEvWakeup>()));
        runtime.GrabEdgeEventRethrow<TEvWorker::TEvStatus>(edge);

        runtime.Send(IEventHandle::Create(replacementReader, edge, NActors::NewEvent<TEvents::TEvWakeup>()));
        auto checkpoint = runtime.GrabEdgeEventRethrow<TEvWorker::TEvCommit>(edge);
        UNIT_ASSERT_VALUES_EQUAL(checkpoint->Sender, replacementReader);
        UNIT_ASSERT_VALUES_EQUAL(checkpoint->Get()->Offset, 3);
        runtime.Send(IEventHandle::Create(worker, replacementReader,
            NActors::NewEvent<TEvWorker::TEvCommitResult>(3)));

        runtime.Send(IEventHandle::Create(worker, replacementReader, NActors::NewEvent<TEvWorker::TEvData>(0, "source", TVector<NKikimr::NReplication::TTopicMessage>{
            TTopicMessage(0, "first"),
            TTopicMessage(1, "second"),
            TTopicMessage(2, "third"),
        })));
        auto poll = runtime.GrabEdgeEventRethrow<TEvWorker::TEvPoll>(edge);
        UNIT_ASSERT_VALUES_EQUAL(poll->Sender, replacementReader);
    }

    Y_UNIT_TEST(RecoversCompletionFromDurableConsumerOffset) {
        class TReader final : public TActor<TReader> {
        public:
            explicit TReader(const TActorId& edge)
                : TActor(&TThis::StateWork)
                , Edge(edge)
            {}

        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
                Send(Edge, NActors::NewEvent<TEvents::TEvWakeup>());
            }
            void Handle(TEvents::TEvWakeup::TPtr&) {
                Started = true;
                Send(Worker, NActors::NewEvent<TEvWorker::TEvReaderStarted>(43));
                Send(Edge, NActors::NewEvent<TEvents::TEvWakeup>(1));
            }
            void Handle(TEvWorker::TEvPoll::TPtr& ev) { Send(ev->Forward(Edge)); }
            void Handle(TEvWorker::TEvCommit::TPtr& ev) {
                UNIT_ASSERT(Started);
                Send(ev->Forward(Edge));
            }
            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvPoll, Handle);
                    hFunc(TEvWorker::TEvCommit, Handle);
                    hFunc(TEvents::TEvWakeup, Handle);
                }
            }
            const TActorId Edge;
            TActorId Worker;
            bool Started = false;
        };

        class TWriter final : public TActor<TWriter> {
        public:
            explicit TWriter(const NKikimrReplication::TSchemaChange& schema)
                : TActor(&TThis::StateWork)
                , Schema(schema)
            {}
        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
            }
            void Handle(TEvWorker::TEvData::TPtr& ev) {
                Send(Worker, NActors::NewEvent<TEvWorker::TEvSchemaChange>(Schema, ev->Get()->Records.front().GetOffset()));
            }
            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvData, Handle);
                }
            }
            const NKikimrReplication::TSchemaChange Schema;
            TActorId Worker;
        };

        TEnv env;
        auto& runtime = env.GetRuntime();
        const auto edge = env.GetSender();
        NKikimrReplication::TSchemaChange schema;
        schema.MutableVersion()->SetStep(1);
        schema.MutableVersion()->SetTxId(1);
        schema.SetSourceSchemaVersion(1);

        auto nextSchema = schema;
        nextSchema.MutableVersion()->SetStep(2);
        nextSchema.MutableVersion()->SetTxId(2);

        const auto worker = runtime.Register(CreateWorker(edge,
            [edge] { return new TReader(edge); },
            [nextSchema] { return new TWriter(nextSchema); }));
        auto readerReady = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);
        const auto reader = readerReady->Sender;
        runtime.GrabEdgeEventRethrow<TEvWorker::TEvPoll>(edge);
        runtime.Send(IEventHandle::Create(reader, edge, NActors::NewEvent<TEvents::TEvWakeup>()));
        runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);

        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvData>(0, "source", TVector<NKikimr::NReplication::TTopicMessage>{
            TTopicMessage(100, R"({})")
        })));
        runtime.GrabEdgeEventRethrow<TEvWorker::TEvCommit>(edge);
        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvGone>(TEvWorker::TEvGone::UNAVAILABLE)));
        auto replacementReady = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);
        const auto replacementReader = replacementReady->Sender;
        runtime.Send(IEventHandle::Create(replacementReader, edge, NActors::NewEvent<TEvents::TEvWakeup>()));
        runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);
        auto retriedCheckpoint = runtime.GrabEdgeEventRethrow<TEvWorker::TEvCommit>(edge);
        UNIT_ASSERT_VALUES_EQUAL(retriedCheckpoint->Get()->Offset, 100);
        runtime.Send(IEventHandle::Create(worker, replacementReader, NActors::NewEvent<TEvWorker::TEvCommitResult>(100)));
        runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);

        auto applied = MakeHolder<TEvService::TEvSchemaChangeResult>();
        applied->Record.MutableSchema()->CopyFrom(schema);
        applied->Record.SetOffset(42);
        applied->Record.SetApplied(true);
        runtime.Send(new IEventHandle(worker, edge, applied.Release()));

        auto completed = runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);
        UNIT_ASSERT(completed->Get()->Record.GetCompleted());
        UNIT_ASSERT_VALUES_EQUAL(completed->Get()->Record.GetOffset(), 42);
        UNIT_ASSERT_VALUES_EQUAL(completed->Get()->Record.GetSchema().SerializeAsString(), schema.SerializeAsString());
    }

    Y_UNIT_TEST(WriterRestartAfterAppliedReplaysRelease) {
        class TReader final : public TActor<TReader> {
        public:
            TReader(const TActorId& edge, ui64 committedOffset)
                : TActor(&TThis::StateWork)
                , Edge(edge)
                , CommittedOffset(committedOffset)
            {}

        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
                Send(Worker, NActors::NewEvent<TEvWorker::TEvReaderStarted>(CommittedOffset));
                Send(Edge, NActors::NewEvent<TEvents::TEvWakeup>());
            }

            void Handle(TEvWorker::TEvCommit::TPtr& ev) {
                Send(ev->Forward(Edge));
            }

            void Handle(TEvWorker::TEvPoll::TPtr&) {
                Send(Edge, NActors::NewEvent<TEvWorker::TEvPoll>());
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvCommit, Handle);
                    hFunc(TEvWorker::TEvPoll, Handle);
                }
            }

            const TActorId Edge;
            const ui64 CommittedOffset;
            TActorId Worker;
        };

        class TWriter final : public TActor<TWriter> {
        public:
            TWriter(const NKikimrReplication::TSchemaChange& schema, ui32 generation)
                : TActor(&TThis::StateWork)
                , Schema(schema)
                , Generation(generation)
            {}

        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
            }

            void Handle(TEvWorker::TEvData::TPtr& ev) {
                Send(Worker, NActors::NewEvent<TEvWorker::TEvSchemaChange>(Schema, ev->Get()->Records.front().GetOffset()));
            }

            void Handle(TEvService::TEvSchemaChangeResult::TPtr&) {
                Send(Worker, NActors::NewEvent<TEvWorker::TEvSchemaChangeApplied>(Schema));
                if (Generation == 1) {
                    Send(Worker, NActors::NewEvent<TEvWorker::TEvGone>(TEvWorker::TEvGone::UNAVAILABLE));
                }
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvData, Handle);
                    hFunc(TEvService::TEvSchemaChangeResult, Handle);
                }
            }

            const NKikimrReplication::TSchemaChange Schema;
            const ui32 Generation;
            TActorId Worker;
        };

        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto edge = env.GetSender();

        NKikimrReplication::TSchemaChange schema;
        schema.MutableVersion()->SetStep(1);
        schema.MutableVersion()->SetTxId(1);
        schema.SetSourceSchemaVersion(1);
        schema.AddColumns()->SetName("key");
        schema.MutableColumns(0)->SetType("Uint64");
        schema.AddPrimaryKeyColumnNames("key");

        ui32 readerGeneration = 0;
        ui32 writerGeneration = 0;
        auto worker = runtime.Register(CreateWorker(edge,
            [edge, &readerGeneration] { return new TReader(edge, readerGeneration++ ? 43 : 0); },
            [schema, &writerGeneration] { return new TWriter(schema, ++writerGeneration); }));

        auto ready = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);
        const auto reader = ready->Sender;
        auto poll = runtime.GrabEdgeEventRethrow<TEvWorker::TEvPoll>(edge);
        UNIT_ASSERT_VALUES_EQUAL(poll->Sender, reader);
        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvData>(0, "source", TVector<NKikimr::NReplication::TTopicMessage>{
            TTopicMessage(42, R"({\"tableChanges\":[]})")
        })));

        auto checkpoint = runtime.GrabEdgeEventRethrow<TEvWorker::TEvCommit>(edge);
        UNIT_ASSERT_VALUES_EQUAL(checkpoint->Get()->Offset, 42);
        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvCommitResult>(42)));

        auto report = runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);
        UNIT_ASSERT(!report->Get()->Record.GetApplied());
        NActors::TBlockEvents<TEvWorker::TEvSchemaChangeApplied> replacementApplied(runtime,
            [&](const auto&) { return writerGeneration == 2; });
        auto release = MakeHolder<TEvService::TEvSchemaChangeResult>();
        release->Record.MutableSchema()->CopyFrom(schema);
        release->Record.SetOffset(42);
        runtime.Send(new IEventHandle(worker, edge, release.Release()));

        report = runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);
        UNIT_ASSERT(report->Get()->Record.GetApplied());
        runtime.WaitFor("replacement writer to apply the replayed release",
            [&] { return !replacementApplied.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(writerGeneration, 2);

        auto applied = MakeHolder<TEvService::TEvSchemaChangeResult>();
        applied->Record.MutableSchema()->CopyFrom(schema);
        applied->Record.SetOffset(42);
        applied->Record.SetApplied(true);
        runtime.Send(new IEventHandle(worker, edge, applied.Release()));

        UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvWorker::TEvCommit>(edge, TDuration::Seconds(1)));
        replacementApplied.Stop().Unblock();
        checkpoint = runtime.GrabEdgeEventRethrow<TEvWorker::TEvCommit>(edge, TDuration::Seconds(30));
        UNIT_ASSERT(checkpoint);
        UNIT_ASSERT_VALUES_EQUAL(checkpoint->Get()->Offset, 43);
        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvCommitResult>(43)));

        report = runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);
        UNIT_ASSERT(report->Get()->Record.GetCompleted());

        // Recreate only the reader after the post-schema checkpoint is
        // durable. The controller completion acknowledgement still belongs
        // to PendingSchemaChange and must finish that active barrier rather
        // than enter historical completion recovery.
        runtime.Send(IEventHandle::Create(worker, reader,
            NActors::NewEvent<TEvWorker::TEvGone>(TEvWorker::TEvGone::UNAVAILABLE)));
        ready = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);
        const auto replacementReader = ready->Sender;
        UNIT_ASSERT_VALUES_UNEQUAL(replacementReader, reader);

        auto completion = MakeHolder<TEvService::TEvSchemaChangeResult>();
        completion->Record.MutableSchema()->CopyFrom(schema);
        completion->Record.SetOffset(42);
        completion->Record.SetApplied(true);
        completion->Record.SetCompleted(true);
        runtime.Send(new IEventHandle(worker, edge, completion.Release()));
        poll = runtime.GrabEdgeEventRethrow<TEvWorker::TEvPoll>(edge);
        UNIT_ASSERT_VALUES_EQUAL(poll->Sender, replacementReader);
        UNIT_ASSERT_VALUES_EQUAL(writerGeneration, 2);
    }

    Y_UNIT_TEST(CompletionWaitsForReplacementWriterRefresh) {
        class TReader final : public TActor<TReader> {
        public:
            TReader(const TActorId& edge, TActorId& latestReader, bool& pollReceived)
                : TActor(&TThis::StateWork)
                , Edge(edge)
                , LatestReader(latestReader)
                , PollReceived(pollReceived)
            {}

        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                LatestReader = SelfId();
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
                Send(Worker, NActors::NewEvent<TEvWorker::TEvReaderStarted>(0));
            }

            void Handle(TEvWorker::TEvPoll::TPtr& ev) {
                PollReceived = true;
                Send(Edge, NActors::NewEvent<TEvWorker::TEvPoll>(ev->Get()->SkipCommit));
            }

            void Handle(TEvWorker::TEvCommit::TPtr& ev) {
                Send(Edge, NActors::NewEvent<TEvWorker::TEvCommit>(ev->Get()->Offset));
            }

            void Handle(TEvents::TEvWakeup::TPtr&) {
                Send(Edge, NActors::NewEvent<TEvents::TEvWakeup>());
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvPoll, Handle);
                    hFunc(TEvWorker::TEvCommit, Handle);
                    hFunc(TEvents::TEvWakeup, Handle);
                }
            }

            const TActorId Edge;
            TActorId& LatestReader;
            bool& PollReceived;
            TActorId Worker;
        };

        class TWriter final : public TActor<TWriter> {
        public:
            TWriter(const TActorId& edge,
                    const NKikimrReplication::TSchemaChange& schema,
                    ui32& generation, TActorId& latestWriter)
                : TActor(&TThis::StateWork)
                , Edge(edge)
                , Schema(schema)
                , Generation(++generation)
                , LatestWriter(latestWriter)
            {}

        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                LatestWriter = SelfId();
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
            }

            void Handle(TEvWorker::TEvData::TPtr& ev) {
                Send(Worker, NActors::NewEvent<TEvWorker::TEvSchemaChange>(
                    Schema, ev->Get()->Records.front().GetOffset()));
            }

            void Handle(TEvService::TEvSchemaChangeResult::TPtr&) {
                if (Generation == 2) {
                    Send(Edge, NActors::NewEvent<TEvents::TEvWakeup>());
                    return;
                }
                Send(Worker, NActors::NewEvent<TEvWorker::TEvSchemaChangeApplied>(Schema));
            }

            void Handle(TEvents::TEvWakeup::TPtr&) {
                Send(Worker, NActors::NewEvent<TEvWorker::TEvSchemaChangeApplied>(Schema));
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvData, Handle);
                    hFunc(TEvService::TEvSchemaChangeResult, Handle);
                    hFunc(TEvents::TEvWakeup, Handle);
                }
            }

            const TActorId Edge;
            const NKikimrReplication::TSchemaChange Schema;
            const ui32 Generation;
            TActorId& LatestWriter;
            TActorId Worker;
        };

        TEnv env;
        auto& runtime = env.GetRuntime();
        const auto edge = env.GetSender();

        NKikimrReplication::TSchemaChange schema;
        schema.MutableVersion()->SetStep(1);
        schema.MutableVersion()->SetTxId(1);
        schema.SetSourceSchemaVersion(1);

        ui32 writerGeneration = 0;
        TActorId latestReader;
        TActorId latestWriter;
        bool pollReceived = false;
        const auto worker = runtime.Register(CreateWorker(edge,
            [edge, &latestReader, &pollReceived] {
                return new TReader(edge, latestReader, pollReceived);
            },
            [edge, schema, &writerGeneration, &latestWriter] {
                return new TWriter(edge, schema, writerGeneration, latestWriter);
            }));

        auto poll = runtime.GrabEdgeEventRethrow<TEvWorker::TEvPoll>(edge);
        pollReceived = false;
        const auto reader = latestReader;
        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvData>(0, "source", TVector<NKikimr::NReplication::TTopicMessage>{
            TTopicMessage(42, "schema")
        })));

        auto checkpoint = runtime.GrabEdgeEventRethrow<TEvWorker::TEvCommit>(edge);
        UNIT_ASSERT_VALUES_EQUAL(checkpoint->Get()->Offset, 42);
        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvCommitResult>(42)));
        runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);

        auto release = MakeHolder<TEvService::TEvSchemaChangeResult>();
        release->Record.MutableSchema()->CopyFrom(schema);
        release->Record.SetOffset(42);
        runtime.Send(new IEventHandle(worker, edge, release.Release()));
        auto report = runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);
        UNIT_ASSERT(report->Get()->Record.GetApplied());

        auto applied = MakeHolder<TEvService::TEvSchemaChangeResult>();
        applied->Record.MutableSchema()->CopyFrom(schema);
        applied->Record.SetOffset(42);
        applied->Record.SetApplied(true);
        runtime.Send(new IEventHandle(worker, edge, applied.Release()));
        checkpoint = runtime.GrabEdgeEventRethrow<TEvWorker::TEvCommit>(edge);
        UNIT_ASSERT_VALUES_EQUAL(checkpoint->Get()->Offset, 43);
        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvCommitResult>(43)));
        report = runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);
        UNIT_ASSERT(report->Get()->Record.GetCompleted());

        runtime.Send(IEventHandle::Create(worker, latestWriter,
            NActors::NewEvent<TEvWorker::TEvGone>(TEvWorker::TEvGone::UNAVAILABLE)));
        auto replacementRefresh = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);
        UNIT_ASSERT_VALUES_EQUAL(writerGeneration, 2);
        UNIT_ASSERT_VALUES_EQUAL(replacementRefresh->Sender, latestWriter);

        auto completed = MakeHolder<TEvService::TEvSchemaChangeResult>();
        completed->Record.MutableSchema()->CopyFrom(schema);
        completed->Record.SetOffset(42);
        completed->Record.SetApplied(true);
        completed->Record.SetCompleted(true);
        runtime.Send(new IEventHandle(worker, edge, completed.Release()));
        runtime.Send(new IEventHandle(worker, edge,
            TEvWorker::TEvStatus::FromOperation(EWorkerOperation::NONE)));
        runtime.GrabEdgeEventRethrow<TEvWorker::TEvStatus>(edge);
        runtime.Send(IEventHandle::Create(reader, edge, NActors::NewEvent<TEvents::TEvWakeup>()));
        runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);
        UNIT_ASSERT(!pollReceived);

        runtime.Send(IEventHandle::Create(latestWriter, edge, NActors::NewEvent<TEvents::TEvWakeup>()));
        poll = runtime.GrabEdgeEventRethrow<TEvWorker::TEvPoll>(edge);
        UNIT_ASSERT_VALUES_EQUAL(poll->Sender, reader);
    }

    Y_UNIT_TEST(SchemaReleaseWaitsForReplacementWriterBarrier) {
        class TReader final : public TActor<TReader> {
        public:
            TReader(const TActorId& edge, TActorId& latestReader)
                : TActor(&TThis::StateWork)
                , Edge(edge)
                , LatestReader(latestReader)
            {}

        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                LatestReader = SelfId();
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
                Send(Worker, NActors::NewEvent<TEvWorker::TEvReaderStarted>(0));
            }

            void Handle(TEvWorker::TEvPoll::TPtr& ev) {
                Send(Edge, NActors::NewEvent<TEvWorker::TEvPoll>(ev->Get()->SkipCommit));
            }

            void Handle(TEvWorker::TEvCommit::TPtr& ev) {
                Send(Edge, NActors::NewEvent<TEvWorker::TEvCommit>(ev->Get()->Offset));
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvPoll, Handle);
                    hFunc(TEvWorker::TEvCommit, Handle);
                }
            }

            const TActorId Edge;
            TActorId& LatestReader;
            TActorId Worker;
        };

        class TWriter final : public TActor<TWriter> {
        public:
            TWriter(const TActorId& edge,
                    const NKikimrReplication::TSchemaChange& schema,
                    ui32& generation, TActorId& latestWriter)
                : TActor(&TThis::StateWork)
                , Edge(edge)
                , Schema(schema)
                , Generation(++generation)
                , LatestWriter(latestWriter)
            {}

        private:
            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                LatestWriter = SelfId();
                if (Generation == 2) {
                    Send(Edge, NActors::NewEvent<TEvents::TEvWakeup>());
                } else {
                    Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
                }
            }

            void Handle(TEvWorker::TEvData::TPtr& ev) {
                Send(Worker, NActors::NewEvent<TEvWorker::TEvSchemaChange>(
                    Schema, ev->Get()->Records.front().GetOffset()));
            }

            void Handle(TEvService::TEvSchemaChangeResult::TPtr&) {
                Send(Edge, NActors::NewEvent<TEvents::TEvWakeup>());
            }

            void Handle(TEvents::TEvWakeup::TPtr&) {
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvData, Handle);
                    hFunc(TEvService::TEvSchemaChangeResult, Handle);
                    hFunc(TEvents::TEvWakeup, Handle);
                }
            }

            const TActorId Edge;
            const NKikimrReplication::TSchemaChange Schema;
            const ui32 Generation;
            TActorId& LatestWriter;
            TActorId Worker;
        };

        TEnv env;
        auto& runtime = env.GetRuntime();
        const auto edge = env.GetSender();

        NKikimrReplication::TSchemaChange schema;
        schema.MutableVersion()->SetStep(1);
        schema.MutableVersion()->SetTxId(1);
        schema.SetSourceSchemaVersion(1);
        schema.MutableIndexes();

        ui32 writerGeneration = 0;
        TActorId latestReader;
        TActorId latestWriter;
        const auto worker = runtime.Register(CreateWorker(edge,
            [edge, &latestReader] { return new TReader(edge, latestReader); },
            [edge, schema, &writerGeneration, &latestWriter] {
                return new TWriter(edge, schema, writerGeneration, latestWriter);
            }));

        runtime.GrabEdgeEventRethrow<TEvWorker::TEvPoll>(edge);
        const auto reader = latestReader;
        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvData>(0, "source", TVector<NKikimr::NReplication::TTopicMessage>{
            TTopicMessage(42, "schema")
        })));

        auto checkpoint = runtime.GrabEdgeEventRethrow<TEvWorker::TEvCommit>(edge);
        UNIT_ASSERT_VALUES_EQUAL(checkpoint->Get()->Offset, 42);
        runtime.Send(IEventHandle::Create(worker, reader, NActors::NewEvent<TEvWorker::TEvCommitResult>(42)));
        runtime.GrabEdgeEventRethrow<TEvService::TEvSchemaChangeReport>(edge);

        runtime.Send(IEventHandle::Create(worker, latestWriter,
            NActors::NewEvent<TEvWorker::TEvGone>(TEvWorker::TEvGone::UNAVAILABLE)));
        auto replacementHandshake = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);
        UNIT_ASSERT_VALUES_EQUAL(writerGeneration, 2);
        UNIT_ASSERT_VALUES_EQUAL(replacementHandshake->Sender, latestWriter);

        auto release = MakeHolder<TEvService::TEvSchemaChangeResult>();
        release->Record.MutableSchema()->CopyFrom(schema);
        release->Record.MutableSchema()->ClearIndexes();
        release->Record.SetOffset(42);
        runtime.Send(new IEventHandle(worker, edge, release.Release()));
        runtime.Send(new IEventHandle(worker, edge,
            TEvWorker::TEvStatus::FromOperation(EWorkerOperation::NONE)));
        runtime.GrabEdgeEventRethrow<TEvWorker::TEvStatus>(edge);
        UNIT_ASSERT(runtime.CaptureMailboxEvents(latestWriter.Hint(), latestWriter.NodeId()).empty());

        runtime.Send(IEventHandle::Create(latestWriter, edge, NActors::NewEvent<TEvents::TEvWakeup>()));
        auto released = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);
        UNIT_ASSERT_VALUES_EQUAL(released->Sender, latestWriter);
    }

    // Model receiver rollback using a table with old rows and deduplication offsets.
    void CheckReceiverRollbackState(bool restoreSnapshot) {
        TEnv env;
        auto& runtime = env.GetRuntime();
        const TString topicPath = "/Root/topic";
        const TString consumer = "consumer";
        const TString baseline = R"({"key":[1],"update":{"value":"before-snapshot"}})";

        NYdb::NTopic::TTopicClient topicClient(env.GetDriver());
        const auto created = topicClient.CreateTopic(topicPath, NYdb::NTopic::TCreateTopicSettings()
            .BeginAddConsumer().ConsumerName(consumer).EndAddConsumer()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        for (const TString& name : {TString("Live"), TString("Snapshot")}) {
            UNIT_ASSERT_VALUES_EQUAL(env.CreateTable("/Root", *MakeTableDescription(TTestTableDescription{
                .Name = name,
                .KeyColumns = {"key"},
                .Columns = {{.Name = "key", .Type = "Uint32"}, {.Name = "value", .Type = "Utf8"}},
            })), NMsgBusProxy::MSTATUS_OK);
        }

        auto waitCommitted = [&](ui64 offset, bool sessionClosed = false) {
            const auto deadline = TInstant::Now() + TDuration::Seconds(30);
            while (TInstant::Now() < deadline) {
                const auto result = topicClient.DescribeConsumer(topicPath, consumer,
                    NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true)
                        .ClientTimeout(TDuration::Seconds(5))).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                const auto& partitions = result.GetConsumerDescription().GetPartitions();
                UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
                const auto& stats = partitions.front().GetPartitionConsumerStats();
                UNIT_ASSERT(stats);
                if (stats->GetCommittedOffset() == offset && (!sessionClosed || stats->GetReadSessionId().empty())) {
                    return;
                }
            }
            UNIT_FAIL("Timed out waiting for offset " << offset << ", sessionClosed=" << sessionClosed);
        };

        NYdb::NTable::TTableClient tableClient(env.GetDriver());
        const auto sessionResult = tableClient.CreateSession().GetValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        auto readKeys = [&](const TString& tablePath) {
            const auto result = session.ExecuteDataQuery(
                TStringBuilder() << "SELECT key FROM `" << tablePath << "` ORDER BY key",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            auto parser = result.GetResultSetParser(0);
            TVector<ui32> keys;
            while (parser.TryNextRow()) {
                keys.push_back(parser.ColumnParser(0).GetOptionalUint32().value());
            }
            return keys;
        };

        auto startWorker = [&](const TString& tablePath) {
            return runtime.Register(CreateWorker(env.GetSender(),
                [ydbProxy = env.GetYdbProxy(), topicPath, consumer] {
                    return CreateRemoteTopicReader(ydbProxy, TEvYdbProxy::TTopicReaderSettings()
                        .ConsumerName(consumer)
                        .AppendTopics(NYdb::NTopic::TTopicReadSettings().Path(topicPath).AppendPartitionIds(0)));
                },
                [tablePathId = env.GetPathId(tablePath)] {
                    return CreateLocalTableWriter("/Root", tablePathId);
                }));
        };

        // Seed both the old row and its durable offset using the reader's source identity.
        const auto snapshotWriter = runtime.Register(CreateLocalTableWriter("/Root", env.GetPathId("/Root/Snapshot")));
        env.Send<TEvWorker::TEvHandshake>(snapshotWriter, NActors::NewEvent<TEvWorker::TEvHandshake>());
        env.Send<TEvWorker::TEvPoll>(snapshotWriter, NActors::NewEvent<TEvWorker::TEvData>(0, "0", TVector<NKikimr::NReplication::TTopicMessage>{TTopicMessage(0, baseline)}));
        env.SendAsync(snapshotWriter, new TEvents::TEvPoison());

        auto worker = startWorker("/Root/Live");
        UNIT_ASSERT(WriteTopic(env, topicPath, baseline));
        TVector<ui32> allKeys{1};
        for (ui32 key = 2; key <= 31; ++key) {
            UNIT_ASSERT(WriteTopic(env, topicPath,
                TStringBuilder() << R"({"key":[)" << key << R"(],"update":{"value":"after-snapshot"}})"));
            allKeys.push_back(key);
        }
        waitCommitted(31);
        UNIT_ASSERT_VALUES_EQUAL(readKeys("/Root/Live"), allKeys);
        UNIT_ASSERT_VALUES_EQUAL(readKeys("/Root/Snapshot"), (TVector<ui32>{1}));

        env.SendAsync(worker, new TEvents::TEvPoison());
        // Close the old SDK read session before assigning the partition again.
        waitCommitted(31, true);
        const TString resumedTable = restoreSnapshot ? "/Root/Snapshot" : "/Root/Live";
        worker = startWorker(resumedTable);
        UNIT_ASSERT(WriteTopic(env, topicPath, R"({"key":[32],"update":{"value":"after-restart"}})"));
        waitCommitted(32);
        const auto keys = readKeys(resumedTable);
        env.SendAsync(worker, new TEvents::TEvPoison());
        waitCommitted(32, true);

        // Characterize the existing bug: rollback loses the 30 acknowledged rows.
        allKeys.push_back(32);
        if (restoreSnapshot) {
            UNIT_ASSERT_VALUES_EQUAL(keys, (TVector<ui32>{1, 32}));
            UNIT_ASSERT_VALUES_UNEQUAL(keys, allKeys);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(keys, allKeys);
        }
    }

    Y_UNIT_TEST(ReceiverRollbackStateSkipsCommittedRows) {
        CheckReceiverRollbackState(true);
    }

    Y_UNIT_TEST(OrdinaryWorkerRestartPreservesCommittedRows) {
        CheckReceiverRollbackState(false);
    }

    Y_UNIT_TEST(Basic) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_SERVICE, NLog::PRI_DEBUG);

        {
            auto ev = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(env.GetYdbProxy(),
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic",
                    NYdb::NTopic::TCreateTopicSettings()
                        .BeginAddConsumer()
                            .ConsumerName("consumer")
                        .EndAddConsumer()
            ));

            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }

        env.CreateTable("/Root", *MakeTableDescription(TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
        }));

        auto createReaderFn = [ydbProxy = env.GetYdbProxy()]() {
            return CreateRemoteTopicReader(ydbProxy,
                TEvYdbProxy::TTopicReaderSettings()
                    .ConsumerName("consumer")
                    .AppendTopics(NYdb::NTopic::TTopicReadSettings()
                        .Path("/Root/topic")
                        .AppendPartitionIds(0)
                    )
            );
        };

        auto createWriterFn = [tablePathId = env.GetPathId("/Root/Table")]() {
            return CreateLocalTableWriter("/Root", tablePathId);
        };

        auto worker = env.GetRuntime().Register(CreateWorker(env.GetSender(), std::move(createReaderFn), std::move(createWriterFn)));
        Y_UNUSED(worker);

        UNIT_ASSERT(WriteTopic(env, "/Root/topic", R"({"key":[1], "update":{"value":"10"}})"));
        UNIT_ASSERT(WriteTopic(env, "/Root/topic", R"({"key":[2], "update":{"value":"20"}})"));
        UNIT_ASSERT(WriteTopic(env, "/Root/topic", R"({"key":[3], "update":{"value":"30"}})"));
    }

    void CheckReaderRetryLimit(ui32 successfulBatches) {
        class TWriter: public TActorBootstrapped<TWriter> {
        public:
            explicit TWriter(TActorId edge)
                : Edge(edge)
            {
            }

            void Bootstrap() {
                Become(&TThis::StateWork);
            }

            void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
                Worker = ev->Sender;
                Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
            }

            void Handle(TEvWorker::TEvData::TPtr& ev) {
                Send(Edge, NActors::NewEvent<TEvWorker::TEvData>(
                    ev->Get()->PartitionId, ev->Get()->Source, ev->Get()->Records));
                Send(Worker, NActors::NewEvent<TEvWorker::TEvPoll>());
            }

            STATEFN(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvWorker::TEvHandshake, Handle);
                    hFunc(TEvWorker::TEvData, Handle);
                    cFunc(TEvents::TEvPoison::EventType, PassAway);
                }
            }

        private:
            const TActorId Edge;
            TActorId Worker;
        };

        TEnv env;
        auto& runtime = env.GetRuntime();
        const auto edge = env.GetSender();
        const auto topicSession = runtime.AllocateEdgeActor();
        const auto settings = TEvYdbProxy::TTopicReaderSettings()
            .ConsumerName("replicationConsumer")
            .AppendTopics(NYdb::NTopic::TTopicReadSettings()
                .Path("/Root/topic")
                .AppendPartitionIds(0));

        const auto worker = runtime.Register(CreateWorker(edge,
            [edge, settings] { return CreateRemoteTopicReader(edge, settings); },
            [edge] { return new TWriter(edge); }));

        TActorId previousReader;
        auto createReader = [&] {
            TAutoPtr<IEventHandle> ev;
            runtime.GrabEdgeEvents<TEvYdbProxy::TEvCreateTopicReaderRequest, TEvWorker::TEvGone>(ev);
            UNIT_ASSERT_VALUES_EQUAL(ev->GetTypeRewrite(), TEvYdbProxy::TEvCreateTopicReaderRequest::EventType);
            const auto reader = ev->Sender;
            UNIT_ASSERT(reader != previousReader);
            previousReader = reader;

            runtime.Send(IEventHandle::Create(reader, edge,
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicReaderResponse>(topicSession)));
            const auto read = runtime.GrabEdgeEvent<TEvYdbProxy::TEvReadTopicRequest>(topicSession);
            UNIT_ASSERT_VALUES_EQUAL(read->Sender, reader);
            return reader;
        };

        const TString issue = "Injected session failure after reader handshake";
        auto failReader = [&](TActorId reader) {
            runtime.Send(IEventHandle::Create(reader, topicSession,
                NActors::NewEvent<TEvYdbProxy::TEvTopicReaderGone>(NYdb::TStatus(NYdb::EStatus::UNAVAILABLE,
                    NYdb::NIssue::TIssues{NYdb::NIssue::TIssue(issue)}))));
        };

        for (ui32 batch = 0; batch < successfulBatches; ++batch) {
            // Use almost all of the retry budget before making progress. Each
            // successful batch must allow another series of transient failures.
            for (ui32 attempt = 0; attempt < 2; ++attempt) {
                failReader(createReader());
            }

            const auto reader = createReader();
            runtime.Send(IEventHandle::Create(reader, topicSession,
                NActors::NewEvent<TEvYdbProxy::TEvReadTopicResponse>(0, TVector<TTopicMessage>{
                    TTopicMessage(batch, "data"),
                })));
            const auto data = runtime.GrabEdgeEvent<TEvWorker::TEvData>(edge);
            UNIT_ASSERT_VALUES_EQUAL(data->Get()->Records.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(data->Get()->Records.front().GetOffset(), batch);
            const auto read = runtime.GrabEdgeEvent<TEvYdbProxy::TEvReadTopicRequest>(topicSession);
            UNIT_ASSERT_VALUES_EQUAL(read->Sender, reader);
            failReader(reader);
        }

        for (ui32 attempt = 0; attempt < 3; ++attempt) {
            failReader(createReader());
        }

        TAutoPtr<IEventHandle> ev;
        runtime.GrabEdgeEvents<TEvYdbProxy::TEvCreateTopicReaderRequest, TEvWorker::TEvGone>(ev);
        UNIT_ASSERT_VALUES_EQUAL(ev->GetTypeRewrite(), TEvWorker::TEvGone::EventType);
        UNIT_ASSERT_VALUES_EQUAL(ev->Sender, worker);
        UNIT_ASSERT_VALUES_EQUAL(ev->Get<TEvWorker::TEvGone>()->Status, TEvWorker::TEvGone::UNAVAILABLE);
        UNIT_ASSERT_C(ev->Get<TEvWorker::TEvGone>()->ErrorDescription.Contains(issue),
            ev->Get<TEvWorker::TEvGone>()->ErrorDescription);
    }

    Y_UNIT_TEST(ReaderRetryLimitAfterHandshake) {
        CheckReaderRetryLimit(0);
    }

    Y_UNIT_TEST(ReaderRetryBudgetResetsAfterData) {
        CheckReaderRetryLimit(3);
    }

    class TDataEndReader final : public TActor<TDataEndReader> {
    public:
        TDataEndReader(const TActorId& edge, TActorId& self)
            : TActor(&TThis::StateWork)
            , Edge(edge)
            , Self(self)
        {}

    private:
        void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
            Self = SelfId();
            Send(ev->Sender, NActors::NewEvent<TEvWorker::TEvHandshake>());
            Send(ev->Sender, NActors::NewEvent<TEvWorker::TEvReaderStarted>(0));
        }

        void Handle(TEvWorker::TEvPoll::TPtr& ev) {
            Send(Edge, NActors::NewEvent<TEvWorker::TEvPoll>(ev->Get()->SkipCommit));
        }

        STATEFN(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvWorker::TEvHandshake, Handle);
                hFunc(TEvWorker::TEvPoll, Handle);
                IgnoreFunc(TEvWorker::TEvCommit);
            }
        }

        const TActorId Edge;
        TActorId& Self;
    };

    class TDataEndWriter final : public TActor<TDataEndWriter> {
    public:
        TDataEndWriter(const TActorId& edge, TActorId& self)
            : TActor(&TThis::StateWork)
            , Edge(edge)
            , Self(self)
        {}

    private:
        void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
            Self = SelfId();
            Worker = ev->Sender;
            Send(Worker, NActors::NewEvent<TEvWorker::TEvHandshake>());
        }

        void Handle(TEvWorker::TEvData::TPtr& ev) {
            Send(Edge, NActors::NewEvent<TEvWorker::TEvData>(ev->Get()->PartitionId, ev->Get()->Source, ev->Get()->Records));
        }

        void Handle(TEvents::TEvWakeup::TPtr&) {
            Send(Worker, NActors::NewEvent<TEvWorker::TEvPoll>());
        }

        STATEFN(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvWorker::TEvHandshake, Handle);
                hFunc(TEvWorker::TEvData, Handle);
                hFunc(TEvents::TEvWakeup, Handle);
            }
        }

        const TActorId Edge;
        TActorId& Self;
        TActorId Worker;
    };

    struct TDataEndSetup {
        TEnv<> Env{true, ERuntimeMode::Simulated};
        TActorId Edge;
        TActorId Reader;
        TActorId Writer;
        TActorId Worker;

        TDataEndSetup() {
            auto& runtime = Env.GetRuntime();
            Edge = Env.GetSender();
            Worker = runtime.Register(CreateWorker(Edge,
                [this] { return new TDataEndReader(Edge, Reader); },
                [this] { return new TDataEndWriter(Edge, Writer); }));
            UNIT_ASSERT_C(runtime.GrabEdgeEventRethrow<TEvWorker::TEvPoll>(Edge, TDuration::Seconds(5)),
                "Reader did not receive the first poll");

            runtime.Send(IEventHandle::Create(Worker, Reader, NActors::NewEvent<TEvWorker::TEvData>(0, "source", TVector<NKikimr::NReplication::TTopicMessage>{
                TTopicMessage(0, "first"),
            })));
            UNIT_ASSERT_C(runtime.GrabEdgeEventRethrow<TEvWorker::TEvData>(Edge, TDuration::Seconds(5)),
                "Writer did not receive the data batch");
        }

        void SendDataEnd() {
            Env.GetRuntime().Send(IEventHandle::Create(Worker, Reader, NActors::NewEvent<TEvWorker::TEvDataEnd>(0, TVector<ui64>{}, TVector<ui64>{1, 2})));
        }
    };

    Y_UNIT_TEST(ShouldDelayDataEndWhileWriterAppliesInFlightData) {
        // given
        TDataEndSetup s;

        // when
        s.SendDataEnd();

        // then
        UNIT_ASSERT(!s.Env.GetRuntime().GrabEdgeEvent<TEvWorker::TEvDataEnd>(s.Edge, TDuration::Seconds(1)));
    }

    Y_UNIT_TEST(ShouldForwardDataEndWhenWriterPollsAfterInFlightData) {
        // given
        TDataEndSetup s;
        s.SendDataEnd();

        // when
        s.Env.GetRuntime().Send(IEventHandle::Create(s.Writer, s.Edge, NActors::NewEvent<TEvents::TEvWakeup>()));

        // then
        const auto dataEnd = s.Env.GetRuntime().GrabEdgeEventRethrow<TEvWorker::TEvDataEnd>(s.Edge, TDuration::Seconds(5));
        UNIT_ASSERT(dataEnd);
        UNIT_ASSERT_VALUES_EQUAL(dataEnd->Get()->PartitionId, 0);
        UNIT_ASSERT_VALUES_EQUAL(dataEnd->Get()->ChildPartitionsIds.size(), 2);
    }
}


namespace {

// Hold the child handshakes so lifecycle and tx-id tests do not start SDK
// sessions or table writes. The worker itself is created by the service.
class TServiceFixture {
    NTestHelpers::TEnv<> Env{true, NTestHelpers::ERuntimeMode::Simulated};
    TTestActorRuntime& Runtime = Env.GetRuntime();
    const TActorId Controller = Env.GetSender();
    const TActorId Service = Runtime.Register(CreateReplicationService());
    NActors::TBlockEvents<TEvWorker::TEvHandshake> Handshakes{Runtime};
    NActors::TBlockEvents<TEvService::TEvGetTxId> TxIdRequests{Runtime,
        [this](const auto& ev) { return ev->Sender == Service && ev->GetRecipientRewrite() == Controller; }};
    NActors::TBlockEvents<TEvService::TEvTxIdResult> TxIdResults{Runtime,
        [this](const auto& ev) { return ev->Sender == Service; }};

    struct TWorkerActors {
        TActorId Worker;
        TActorId Child;
    };
    THashMap<ui64, TWorkerActors> Workers;

    void RequireStatus(ui64 id, NKikimrReplication::TEvWorkerStatus::EStatus expected,
            NKikimrReplication::TEvWorkerStatus::EReason reason = NKikimrReplication::TEvWorkerStatus::REASON_ACK) {
        const auto ev = Runtime.GrabEdgeEvent<TEvService::TEvWorkerStatus>(Controller, TDuration::Seconds(30));
        UNIT_ASSERT(ev);
        UNIT_ASSERT_VALUES_EQUAL(ev->Sender, Service);
        const auto& record = ev->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetWorker().GetReplicationId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(record.GetWorker().GetTargetId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(record.GetWorker().GetWorkerId(), id);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(record.GetStatus()), static_cast<int>(expected));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(record.GetReason()), static_cast<int>(reason));
    }

public:
    TServiceFixture() {
        Runtime.SetFastSimulatedTime(false);
        Runtime.Send(new IEventHandle(Service, Controller, new TEvService::TEvHandshake(42, 1)), 0, true);
        UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvService::TEvStatus>(Controller, TDuration::Seconds(30)));
    }

    TActorId Add(ui64 id) {
        auto run = MakeHolder<TEvService::TEvRunWorker>();
        run->Record.MutableController()->SetTabletId(42);
        run->Record.MutableController()->SetGeneration(1);
        run->Record.MutableWorker()->SetReplicationId(1);
        run->Record.MutableWorker()->SetTargetId(1);
        run->Record.MutableWorker()->SetWorkerId(id);
        auto* command = run->Record.MutableCommand();
        command->SetDatabase(Env.GetDatabase());
        auto* reader = command->MutableRemoteTopicReader();
        auto* connection = reader->MutableConnectionParams();
        connection->SetEndpoint(Env.GetEndpoint());
        connection->SetDatabase(Env.GetDatabase());
        connection->MutableOAuthToken()->SetToken("root@builtin");
        reader->SetTopicPath("/Root/topic");
        reader->SetConsumerName("consumer");
        reader->SetTopicPartitionId(0);
        TPathId(1, 1).ToProto(command->MutableLocalTableWriter()->MutablePathId());
        Runtime.Send(new IEventHandle(Service, Controller, run.Release()), 0, true);
        RequireStatus(id, NKikimrReplication::TEvWorkerStatus::STATUS_RUNNING);
        Runtime.WaitFor("worker child handshakes", [&] { return Handshakes.size() == 2; }, TDuration::Seconds(30));
        const auto actor = Handshakes.front()->Sender;
        UNIT_ASSERT_VALUES_EQUAL(Handshakes.back()->Sender, actor);
        UNIT_ASSERT(Workers.emplace(id, TWorkerActors{actor, Handshakes.front()->GetRecipientRewrite()}).second);
        Handshakes.clear();
        return actor;
    }

    void Stop(ui64 id, bool gone = false) {
        const auto actors = Workers.at(id);
        if (gone) {
            // A fatal child error makes the worker send Gone and terminate.
            Runtime.Send(IEventHandle::Create(actors.Worker, actors.Child,
                NActors::NewEvent<TEvWorker::TEvGone>(TEvWorker::TEvGone::SCHEME_ERROR, "test reader failure")), 0, true);
        } else {
            auto stop = MakeHolder<TEvService::TEvStopWorker>();
            stop->Record.MutableController()->SetTabletId(42);
            stop->Record.MutableController()->SetGeneration(1);
            stop->Record.MutableWorker()->SetReplicationId(1);
            stop->Record.MutableWorker()->SetTargetId(1);
            stop->Record.MutableWorker()->SetWorkerId(id);
            Runtime.Send(new IEventHandle(Service, Controller, stop.Release()), 0, true);
        }
        RequireStatus(id, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            gone ? NKikimrReplication::TEvWorkerStatus::REASON_ERROR : NKikimrReplication::TEvWorkerStatus::REASON_ACK);
        Runtime.WaitFor("worker terminated", [&] { return !Runtime.FindActor(actors.Worker); }, TDuration::Seconds(30));
        Workers.erase(id);
    }

    void Heartbeat(const TActorId& actor, ui64 step) {
        Runtime.Send(new IEventHandle(Service, actor, new TEvService::TEvHeartbeat(TRowVersion(step, 0))), 0, true);
        const auto ev = Runtime.GrabEdgeEvent<TEvService::TEvHeartbeat>(Controller, TDuration::Seconds(30));
        UNIT_ASSERT(ev);
        UNIT_ASSERT_VALUES_EQUAL(ev->Sender, Service);
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(ev->Get()->Record.GetVersion()), TRowVersion(step, 0));
    }

    void CheckIgnoredHeartbeat(const TActorId& actor, ui64 step) {
        NActors::TBlockEvents<TEvService::TEvHeartbeat> reports{Runtime,
            [this](const auto& ev) { return ev->Sender == Service; }};
        Runtime.Send(new IEventHandle(Service, actor, new TEvService::TEvHeartbeat(TRowVersion(step, 0))), 0, true);
        // The status response is a barrier: the preceding heartbeat has been
        // processed by the same service mailbox before we check its output.
        Runtime.Send(new IEventHandle(Service, Controller, new TEvService::TEvHandshake(42, 1)), 0, true);
        UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvService::TEvStatus>(Controller, TDuration::Seconds(30)));
        UNIT_ASSERT_C(reports.empty(), "Repeated or older heartbeat must not be forwarded");
    }

    void AssignTxId(ui64 step, std::optional<ui64> beginStep = std::nullopt) {
        auto result = MakeHolder<TEvService::TEvTxIdResult>(42, 1);
        auto* assignment = result->Record.AddVersionTxIds();
        TRowVersion(step, 0).ToProto(assignment->MutableVersion());
        if (beginStep) {
            TRowVersion(*beginStep, 0).ToProto(assignment->MutableBegin());
        }
        assignment->SetTxId(step + 1000);
        Runtime.Send(new IEventHandle(Service, Controller, result.Release()), 0, true);
    }

    void RequestTxId(const TActorId& actor, ui64 step) {
        Runtime.Send(new IEventHandle(Service, actor,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(step, 0)})), 0, true);
    }

    void CheckTxId(const TActorId& actor, ui64 step, ui64 assignedStep, bool cached, TStringBuf reason) {
        UNIT_ASSERT(TxIdRequests.empty());
        UNIT_ASSERT(TxIdResults.empty());
        RequestTxId(actor, step);
        Runtime.WaitFor("tx-id response or controller request", [&] {
            return !TxIdRequests.empty() || !TxIdResults.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL_C(TxIdResults.size(), cached ? 1 : 0, reason);
        UNIT_ASSERT_VALUES_EQUAL_C(TxIdRequests.size(), cached ? 0 : 1, reason);
        if (cached) {
            const auto& ev = TxIdResults.front();
            UNIT_ASSERT_VALUES_EQUAL(ev->GetRecipientRewrite(), actor);
            const auto& record = ev->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.VersionTxIdsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(record.GetVersionTxIds(0).GetVersion()), TRowVersion(assignedStep, 0));
            UNIT_ASSERT_VALUES_EQUAL(record.GetVersionTxIds(0).GetTxId(), assignedStep + 1000);
        } else {
            const auto& record = TxIdRequests.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.VersionsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(record.GetVersions(0)), TRowVersion(step, 0));
        }
        TxIdResults.clear();
        TxIdRequests.clear();
    }

    void CheckTxIdResults(const THashMap<TActorId, ui64>& assignedSteps) {
        Runtime.WaitFor("tx-id results", [&] {
            return TxIdResults.size() == assignedSteps.size();
        }, TDuration::Seconds(30));
        for (const auto& ev : TxIdResults) {
            const auto& record = ev->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.VersionTxIdsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(record.GetVersionTxIds(0).GetVersion()),
                TRowVersion(assignedSteps.at(ev->GetRecipientRewrite()), 0));
        }
        TxIdResults.clear();
    }

    void CheckTxIdRequest(ui64 step) {
        Runtime.WaitFor("tx-id response or controller request", [&] {
            return !TxIdRequests.empty() || !TxIdResults.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(TxIdResults.size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TxIdRequests.size(), 1);
        const auto& record = TxIdRequests.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.VersionsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(record.GetVersions(0)), TRowVersion(step, 0));
        TxIdRequests.clear();
    }
};

void CheckStoppedWorker(bool gone) {
    TServiceFixture fixture;
    const auto first = fixture.Add(1);
    const auto second = fixture.Add(2);
    fixture.Heartbeat(first, 100);
    fixture.Heartbeat(second, 100);
    fixture.Stop(1, gone);
    fixture.AssignTxId(150, 100);
    fixture.Heartbeat(second, 150);
    // The remaining worker supplies the whole heartbeat quorum, allowing the
    // service to evict this assignment and ask the controller for it again.
    fixture.CheckTxId(second, 140, 150, false,
        "Stopped worker still participates in heartbeat quorum: expected a controller request");
}

void CheckRecreatedWorkerWaitsForHeartbeat(bool gone) {
    TServiceFixture fixture;
    const auto first = fixture.Add(1);
    const auto second = fixture.Add(2);
    fixture.Heartbeat(first, 200);
    fixture.Heartbeat(second, 100);
    fixture.Stop(1, gone);
    UNIT_ASSERT_VALUES_UNEQUAL(fixture.Add(1), first);
    fixture.AssignTxId(150, 100);
    fixture.Heartbeat(second, 160);
    // The replacement has not sent a heartbeat yet. Its predecessor must not
    // satisfy the quorum and enable eviction on the other worker's heartbeat.
    fixture.CheckTxId(second, 140, 150, true,
        "Recreated worker inherited heartbeat membership before its first heartbeat");
}

void CheckRecreatedWorker(bool gone) {
    TServiceFixture fixture;
    const auto first = fixture.Add(1);
    fixture.Heartbeat(first, 100);
    fixture.Stop(1, gone);
    const auto replacement = fixture.Add(1);
    UNIT_ASSERT_VALUES_UNEQUAL(replacement, first);
    fixture.AssignTxId(150, 100);
    fixture.Heartbeat(replacement, 200);
    // Only the replacement's heartbeat may affect eviction. A newly added
    // worker probes the assignment without having reported any progress yet.
    const auto probe = fixture.Add(2);
    fixture.CheckTxId(probe, 140, 150, false,
        "Previous incarnation's heartbeat kept a passed tx-id assignment cached");
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(ReplicationServiceSession) {
    Y_UNIT_TEST(StopRemovesHeartbeatMembership) {
        CheckStoppedWorker(false);
    }

    Y_UNIT_TEST(GoneRemovesHeartbeatMembership) {
        CheckStoppedWorker(true);
    }

    Y_UNIT_TEST(StopAndRecreateWaitsForNewHeartbeat) {
        CheckRecreatedWorkerWaitsForHeartbeat(false);
    }

    Y_UNIT_TEST(GoneAndRecreateWaitsForNewHeartbeat) {
        CheckRecreatedWorkerWaitsForHeartbeat(true);
    }

    Y_UNIT_TEST(StopAndRecreateDoesNotKeepOldHeartbeat) {
        CheckRecreatedWorker(false);
    }

    Y_UNIT_TEST(GoneAndRecreateDoesNotKeepOldHeartbeat) {
        CheckRecreatedWorker(true);
    }

    Y_UNIT_TEST(RepeatedRecreateDoesNotKeepOldHeartbeat) {
        TServiceFixture fixture;
        auto actor = fixture.Add(1);
        fixture.Heartbeat(actor, 100);
        for (ui64 i = 1; i <= 16; ++i) {
            fixture.Stop(1, i % 2);
            const auto replacement = fixture.Add(1);
            UNIT_ASSERT_VALUES_UNEQUAL(replacement, actor);
            actor = replacement;
            const ui64 boundary = 100 * i + 50;
            fixture.AssignTxId(boundary, boundary - 50);
            fixture.Heartbeat(actor, 100 * (i + 1));
            const auto probe = fixture.Add(2);
            fixture.CheckTxId(probe, boundary - 10, boundary, false,
                "Repeated worker replacement retains an old heartbeat");
            fixture.Stop(2);
        }
    }

    Y_UNIT_TEST(HeartbeatUpdateIgnoresNonIncreasingVersions) {
        TServiceFixture fixture;
        const auto actor = fixture.Add(1);
        fixture.Heartbeat(actor, 100);
        fixture.Heartbeat(actor, 200);
        fixture.CheckIgnoredHeartbeat(actor, 200);
        fixture.CheckIgnoredHeartbeat(actor, 150);
        fixture.AssignTxId(150, 100);
        fixture.Heartbeat(actor, 210);
        const auto probe = fixture.Add(2);
        fixture.CheckTxId(probe, 140, 150, false,
            "A repeated or older heartbeat changed tx-id cache eviction");
    }

    Y_UNIT_TEST(StopBeforeFirstHeartbeat) {
        TServiceFixture fixture;
        const auto first = fixture.Add(1);
        fixture.Stop(1);
        const auto second = fixture.Add(1);
        UNIT_ASSERT_VALUES_UNEQUAL(first, second);
        fixture.Stop(1, true);
        const auto third = fixture.Add(1);
        fixture.AssignTxId(150, 100);
        fixture.Heartbeat(third, 150);
        fixture.CheckTxId(third, 140, 150, false,
            "Stopping before the first heartbeat corrupted subsequent heartbeat quorum");
    }

    Y_UNIT_TEST(ShouldKeepEarlierVersionWaitingWhenLaterIntervalIsAssignedFirst) {
        // given
        TServiceFixture fixture;
        const auto ahead = fixture.Add(1);
        const auto behind = fixture.Add(2);
        fixture.CheckTxId(ahead, 75, 80, false, "The later interval must be requested from the controller");
        fixture.CheckTxId(behind, 25, 30, false, "The earlier interval must be requested from the controller");
        fixture.AssignTxId(80, 70);

        // when
        fixture.AssignTxId(30, 20);

        // then
        fixture.CheckTxIdResults({{ahead, 80}, {behind, 30}});
    }

    Y_UNIT_TEST(ShouldRequestControllerWhenCachedIntervalStartsAfterVersion) {
        // given
        TServiceFixture fixture;
        const auto worker = fixture.Add(1);
        fixture.CheckTxId(worker, 75, 80, false, "The interval must be requested from the controller");
        fixture.AssignTxId(80, 70);
        fixture.CheckTxIdResults({{worker, 80}});

        // when
        fixture.RequestTxId(worker, 65);

        // then
        fixture.CheckTxIdRequest(65);
    }

    Y_UNIT_TEST(ShouldEvictIntervalWhenHeartbeatReachesItsEnd) {
        // given
        TServiceFixture fixture;
        const auto worker = fixture.Add(1);
        fixture.AssignTxId(100, 0);

        // when
        fixture.Heartbeat(worker, 100);

        // then
        fixture.CheckTxId(worker, 90, 100, false, "A passed interval must be evicted from the tx-id cache");
    }

    Y_UNIT_TEST(ShouldKeepIntervalWhenHeartbeatIsInsideIt) {
        // given
        TServiceFixture fixture;
        const auto worker = fixture.Add(1);
        fixture.AssignTxId(200, 100);

        // when
        fixture.Heartbeat(worker, 150);

        // then
        fixture.CheckTxId(worker, 160, 200, true, "An interval ahead of the heartbeat must stay in the tx-id cache");
    }

    Y_UNIT_TEST(ShouldRequestControllerWhenCachedIntervalHasNoBegin) {
        // given
        TServiceFixture fixture;
        const auto worker = fixture.Add(1);
        fixture.AssignTxId(200);

        // when
        fixture.RequestTxId(worker, 160);

        // then
        fixture.CheckTxIdRequest(160);
    }

    Y_UNIT_TEST(ShouldEvictOldestIntervalWhenHeartbeatStallsAndTxIdCacheIsFull) {
        // given
        TServiceFixture fixture;
        const auto worker = fixture.Add(1);
        fixture.Heartbeat(worker, 100);
        const ui64 lastStep = 100 * (MaxCachedTxIdsPerSession + 2);

        // when
        for (ui64 step = 200; step <= lastStep; step += 100) {
            fixture.AssignTxId(step, step - 100);
        }

        // then
        fixture.CheckTxId(worker, 150, 200, false, "The oldest interval must leave a full tx-id cache");
        fixture.CheckTxId(worker, lastStep - 50, lastStep, true, "The newest interval must stay in the tx-id cache");
    }
}

}
