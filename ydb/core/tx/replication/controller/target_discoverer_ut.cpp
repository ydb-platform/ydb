#include "private_events.h"
#include "target_discoverer.h"
#include "target_table.h"
#include "target_transfer.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/metrics_config.pb.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/testlib/helpers.h>

#include <ydb/public/api/protos/ydb_table.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

#include <tuple>

namespace NKikimr::NReplication::NController {

NKikimrReplication::TReplicationConfig CreateConfig(const TVector<std::pair<TString, TString>>& paths) {
    NKikimrReplication::TReplicationConfig config;

    config.MutableSrcConnectionParams()->SetEndpoint("localhost:2135");
    config.MutableSrcConnectionParams()->SetDatabase("/Root");
    auto& specific = *config.MutableSpecific();
    for (const auto& [src, dst] : paths) {
        auto& t = *specific.AddTargets();
        t.SetSrcPath(src);
        t.SetDstPath(dst);
    }

    return config;
}

NKikimrReplication::TReplicationConfig CreateTransferConfig(const std::tuple<TString, TString, TString>& path) {
    NKikimrReplication::TReplicationConfig config;

    const auto& [src, dst, lambda] = path;
    auto& specific = *config.MutableTransferSpecific();
    auto& t = *specific.MutableTarget();
    t.SetSrcPath(src);
    t.SetDstPath(dst);
    t.SetTransformLambda(lambda);

    return config;
}

Y_UNIT_TEST_SUITE(TargetDiscoverer) {
    using namespace NTestHelpers;

    TTestTableDescription DummyTable() {
        return TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Uint32"},
            },
            .ReplicationConfig = Nothing(),
        };
    }

    TTestTopicDescription DummyTopic() {
        return TTestTopicDescription{
            .Name = "Topic",
        };
    }

    ui64 GrabDescribeTableRequest(TTestActorRuntime& runtime, const TActorId& proxy) {
        const auto path = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribePathRequest>(proxy);
        NYdb::NScheme::TSchemeEntry entry;
        entry.Type = NYdb::NScheme::ESchemeEntryType::Table;
        runtime.Send(new IEventHandle(path->Sender, proxy, new TEvYdbProxy::TEvDescribePathResponse(
            NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(entry)), 0, path->Cookie));

        const auto request = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTableRequest>(proxy);
        return request->Cookie;
    }

    Y_UNIT_TEST(Basic) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.CreateTable("/Root", *MakeTableDescription(DummyTable()));

        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(),
            CreateConfig(TVector<std::pair<TString, TString>>{
                {"/Root", "/Root/Replicated"},
            })
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(ev->Get()->IsSuccess());

        const auto& toAdd = ev->Get()->ToAdd;
        UNIT_ASSERT_VALUES_EQUAL(toAdd.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(0).Config->GetSrcPath(), "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(0).Config->GetDstPath(), "/Root/Replicated/Table");
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(0).Kind, TReplication::ETargetKind::Table);
    }

    void RegisterChangefeeds(TTestActorRuntime& runtime, const TActorId& parent, const TActorId& actor, const TPathId& owner) {
        namespace TEvSS = NSchemeShard::TEvSchemeShard;
        runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(parent);
        NTxProxy::TTxProxyServices services;
        services.LeaderPipeCache = parent;
        runtime.EnableScheduleForActor(actor);
        runtime.Send(actor, parent, new TEvTxUserProxy::TEvAllocateTxIdResult(99, services, {}));
        runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(parent);
        runtime.Send(actor, parent, new TEvSS::TEvModifySchemeTransactionResult(
            NKikimrScheme::StatusMultipleModifications, 99, owner.OwnerId));

        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(parent, TDuration::Seconds(5)));
        runtime.Send(actor, parent, new TEvTxUserProxy::TEvAllocateTxIdResult(100, services, {}));

        const auto proposal = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(parent);
        UNIT_ASSERT_VALUES_EQUAL(proposal->Get()->Ev->Type(), TEvSS::TEvModifySchemeTransaction::EventType);
        const auto* request = static_cast<const TEvSS::TEvModifySchemeTransaction*>(proposal->Get()->Ev.Get());
        const auto& alter = request->Record.GetTransaction(0).GetAlterReplication();
        UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(alter.GetPathId()), owner);
        UNIT_ASSERT(alter.GetManagesChangefeeds());

        runtime.Send(actor, parent, new TEvSS::TEvModifySchemeTransactionResult(
            NKikimrScheme::StatusAccepted, 100, owner.OwnerId));
        const auto notify = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(parent);
        UNIT_ASSERT_VALUES_EQUAL(notify->Get()->Ev->Type(), TEvSS::TEvNotifyTxCompletion::EventType);
        runtime.Send(actor, parent, new TEvSS::TEvNotifyTxCompletionResult(100));
    }

    TEvPrivate::TEvDiscoveryTargetsResult::TPtr DiscoverTable(Ydb::Table::DescribeTableResult table,
            const NKikimrReplication::TReplicationConfig& config, bool expectRegistration, bool scanFirst = false) {
        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto parent = runtime.AllocateEdgeActor();
        const auto proxy = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeTxProxyID(), parent);
        const TPathId owner{1, 2};

        auto observer = runtime.AddObserver<TEvYdbProxy::TEvAlterTopicRequest>([](auto&) {
            UNIT_FAIL("Discovery must not create source consumers");
        });
        const auto actor = runtime.Register(CreateTargetDiscoverer(parent, 1, proxy, config, owner));
        auto describe = [&](Ydb::Table::DescribeTableResult result, NYdb::EStatus status = NYdb::EStatus::SUCCESS) {
            const auto cookie = GrabDescribeTableRequest(runtime, proxy);
            runtime.Send(new IEventHandle(actor, proxy, new TEvYdbProxy::TEvDescribeTableResponse(
                NYdb::TStatus(status, {}), std::move(result), NYdb::NTable::TDescribeTableSettings()), 0, cookie));
        };
        if (scanFirst) {
            runtime.EnableScheduleForActor(actor);
            auto scanning = table;
            scanning.mutable_changefeeds(0)->set_state(Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
            // Waiting for the scan must not exhaust the server error retry budget.
            for (ui32 i = 0; i < 5; ++i) {
                describe(scanning);
            }
            describe({}, NYdb::EStatus::OVERLOADED);
        }
        describe(std::move(table));
        if (expectRegistration) {
            RegisterChangefeeds(runtime, parent, actor, owner);
        }
        return runtime.GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(parent);
    }

    Y_UNIT_TEST_TWIN(UserCdcDescriptionsStayWithParentTable, Import) {
        Ydb::Table::DescribeTableResult table;
        const auto addFeed = [&](const TString& name, Ydb::Table::ChangefeedDescription::State state) {
            auto* stream = table.add_changefeeds();
            stream->set_name(name);
            stream->set_state(state);
            stream->set_mode(Ydb::Table::ChangefeedMode::MODE_UPDATES);
            stream->set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
            return stream;
        };
        auto* ready = addFeed("Ready", Ydb::Table::ChangefeedDescription::STATE_ENABLED);
        (*ready->mutable_attributes())["user"] = "value";
        addFeed("Disabled", Ydb::Table::ChangefeedDescription::STATE_DISABLED);
        auto* omitted = addFeed("Omitted", Ydb::Table::ChangefeedDescription::STATE_ENABLED);
        (*omitted->mutable_attributes())["__omit_backup"] = "true";
        addFeed("Virtual", Ydb::Table::ChangefeedDescription::STATE_ENABLED)->set_virtual_timestamps(true);
        addFeed("Schema", Ydb::Table::ChangefeedDescription::STATE_ENABLED)->set_schema_changes(true);
        addFeed("Resolved", Ydb::Table::ChangefeedDescription::STATE_ENABLED)
            ->mutable_resolved_timestamps_interval()->set_seconds(1);
        auto* service = addFeed("Service", Ydb::Table::ChangefeedDescription::STATE_ENABLED);
        (*service->mutable_attributes())["__async_replication"] = "";
        addFeed("Internal", Ydb::Table::ChangefeedDescription::STATE_ENABLED)
            ->set_format(Ydb::Table::ChangefeedFormat::FORMAT_UNSPECIFIED);

        auto config = CreateConfig({{"/Root/Table", "/Root/Replica"}});
        config.MutableConsistencySettings()->MutableRow();

        if (Import) {
            config.SetBootstrap(NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_IMPORT);
        }

        const auto result = DiscoverTable(std::move(table), config, true, /* scanFirst */ true);
        UNIT_ASSERT(result->Get()->IsSuccess());
        const auto& targets = result->Get()->ToAdd;
        UNIT_ASSERT_VALUES_EQUAL(targets.size(), 1);
        UNIT_ASSERT(targets.front().Kind == TReplication::ETargetKind::Table);
        const auto& streams = targets.front().CdcStreams;
        UNIT_ASSERT_VALUES_EQUAL(streams.size(), Import ? 2u : 3u);
        UNIT_ASSERT_VALUES_EQUAL(streams[0].GetName(), "Ready");
        UNIT_ASSERT(streams[0].GetState() == NYdb::NTable::EChangefeedState::Enabled);
        UNIT_ASSERT_VALUES_EQUAL(streams[0].GetAttributes().at("user"), "value");
        UNIT_ASSERT_VALUES_EQUAL(streams[1].GetName(), "Disabled");
        UNIT_ASSERT(streams[1].GetState() == NYdb::NTable::EChangefeedState::Disabled);
        if (!Import) {
            UNIT_ASSERT_VALUES_EQUAL(streams[2].GetName(), "Omitted");
        }
    }

    Ydb::Table::DescribeTableResult TableWithChangefeed() {
        Ydb::Table::DescribeTableResult table;
        auto& feed = *table.add_changefeeds();
        feed.set_name("Feed");
        feed.set_state(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
        feed.set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
        feed.set_mode(Ydb::Table::ChangefeedMode::MODE_UPDATES);
        return table;
    }

    Y_UNIT_TEST(RejectsStaticCredentialsForCdc) {
        auto config = CreateConfig({{"/Root/Table", "/Root/Replica"}});
        config.MutableConsistencySettings()->MutableRow();
        config.MutableSrcConnectionParams()->MutableStaticCredentials()->SetUser("user");

        const auto result = DiscoverTable(TableWithChangefeed(), config, false);
        UNIT_ASSERT(!result->Get()->IsSuccess());
        UNIT_ASSERT(result->Get()->ToAdd.empty());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Failed.size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Failed.front().Error.GetIssues().ToOneLineString(), "OAuth");
    }

    Y_UNIT_TEST(ScanDoesNotExtendServerRetries) {
        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto parent = runtime.AllocateEdgeActor();
        const auto proxy = runtime.AllocateEdgeActor();
        auto config = CreateConfig({{"/Root/Scanning", "/Root/A"}, {"/Root/Busy", "/Root/B"}});
        config.MutableConsistencySettings()->MutableRow();
        const auto actor = runtime.Register(CreateTargetDiscoverer(parent, 1, proxy, config, TPathId(1, 2)));
        runtime.EnableScheduleForActor(actor);

        for (ui32 attempt = 0; attempt <= 5; ++attempt) {
            const auto first = GrabDescribeTableRequest(runtime, proxy);
            const auto second = GrabDescribeTableRequest(runtime, proxy);
            UNIT_ASSERT(first != second);

            // The scan always schedules its retry before the server error arrives.
            auto scanning = TableWithChangefeed();
            scanning.mutable_changefeeds(0)->set_state(Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
            runtime.Send(new IEventHandle(actor, proxy, new TEvYdbProxy::TEvDescribeTableResponse(
                NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(scanning),
                NYdb::NTable::TDescribeTableSettings()), 0, 0));
            runtime.Send(new IEventHandle(actor, proxy, new TEvYdbProxy::TEvDescribeTableResponse(
                NYdb::TStatus(NYdb::EStatus::OVERLOADED, {}), Ydb::Table::DescribeTableResult(),
                NYdb::NTable::TDescribeTableSettings()), 0, 1));
        }

        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(parent, TDuration::Seconds(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Get()->ToAdd.empty());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Failed.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Failed.front().SrcPath, "/Root/Busy");
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Failed.front().Error.GetStatus(), NYdb::EStatus::OVERLOADED);
    }

    Y_UNIT_TEST(LocalTableSkipsChangefeeds) {
        auto config = CreateConfig({{"/Root/Table", "/Root/Replica"}});
        config.MutableSrcConnectionParams()->ClearEndpoint();
        config.MutableConsistencySettings()->MutableRow();

        const auto result = DiscoverTable(TableWithChangefeed(), config, false);
        UNIT_ASSERT(result->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ToAdd.size(), 1);
        const auto& target = result->Get()->ToAdd.front();
        UNIT_ASSERT(target.Kind == TReplication::ETargetKind::Table);
        UNIT_ASSERT(target.CdcStreams.empty());
    }

    Y_UNIT_TEST_TWIN(GlobalReplicationChecksUserChangefeeds, Internal) {
        auto config = CreateConfig({{"/Root/Table", "/Root/Replica"}});
        config.MutableConsistencySettings()->MutableGlobal();

        auto table = TableWithChangefeed();
        if (Internal) {
            (*table.mutable_changefeeds(0)->mutable_attributes())["__async_replication"] = "";
        }

        const auto result = DiscoverTable(std::move(table), config, /* expectRegistration */ false);
        if (Internal) {
            UNIT_ASSERT(result->Get()->IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->ToAdd.size(), 1);
            UNIT_ASSERT(result->Get()->ToAdd.front().CdcStreams.empty());
        } else {
            UNIT_ASSERT(!result->Get()->IsSuccess());
            UNIT_ASSERT(result->Get()->ToAdd.empty());
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Failed.size(), 1);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Failed.front().Error.GetIssues().ToOneLineString(),
                "CDC replication supports row consistency only");
        }
    }

    Y_UNIT_TEST(IndexedTable) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.CreateTableWithIndex("/Root", *MakeTableDescription(DummyTable()),
             "Index", TVector<TString>{"value"}, NKikimrSchemeOp::EIndexTypeGlobal);

        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(),
            CreateConfig(TVector<std::pair<TString, TString>>{
                {"/Root", "/Root/Replicated"},
            })
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(ev->Get()->IsSuccess());

        const auto& toAdd = ev->Get()->ToAdd;
        UNIT_ASSERT_VALUES_EQUAL(toAdd.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(1).Config->GetSrcPath(), "/Root/Table/Index");
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(1).Config->GetDstPath(), "/Root/Replicated/Table/Index/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(1).Kind, TReplication::ETargetKind::IndexTable);
    }

    Y_UNIT_TEST(Transfer) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.CreateTopic("/Root", *MakeTopicDescription(DummyTopic()));

        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(),
            CreateTransferConfig(std::tuple<TString, TString, TString>{
                "/Root/Topic", "/Root/Replicated/Table", "lambda body"
            })
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(ev->Get()->IsSuccess());

        const auto& toAdd = ev->Get()->ToAdd;
        UNIT_ASSERT_VALUES_EQUAL(toAdd.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(0).Config->GetSrcPath(), "/Root/Topic");
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(0).Config->GetDstPath(), "/Root/Replicated/Table");
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(0).Kind, TReplication::ETargetKind::Transfer);

        auto p = std::dynamic_pointer_cast<const TTargetTransfer::TTransferConfig>(toAdd.at(0).Config);
        UNIT_ASSERT(p);
        UNIT_ASSERT_VALUES_EQUAL(p->GetTransformLambda(), "lambda body");
    }

    Y_UNIT_TEST(MissingTransferSourceDnsNameRecoversAfterRetryBudget) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto created = env.RunCall([&] {
            return env.CreateTopic("/Root", *MakeTopicDescription(DummyTopic()));
        });
        UNIT_ASSERT_VALUES_EQUAL(created, NMsgBusProxy::MSTATUS_OK);

        TActorId discoverer;
        TVector<TInstant> attempts;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribePathRequest>(
            [&](TEvYdbProxy::TEvDescribePathRequest::TPtr& ev) {
                if (ev->Sender != discoverer || ev->GetRecipientRewrite() != env.GetYdbProxy()
                    || std::get<0>(ev->Get()->GetArgs()) != "/Root/Topic")
                {
                    return;
                }

                attempts.push_back(runtime.GetCurrentTime());
                if (attempts.size() > 8) {
                    return;
                }

                NYdb::NIssue::TIssues issues;
                issues.AddIssue("GRpc error: (14): DNS resolution failed: Domain name not found");
                runtime.Send(IEventHandle::New(ev->Sender, env.GetYdbProxy(),
                    NActors::NewEvent<TEvYdbProxy::TEvDescribePathResponse>(
                        NYdb::TStatus(NYdb::EStatus::TRANSPORT_UNAVAILABLE, std::move(issues)),
                        NYdb::NScheme::TSchemeEntry()),
                    0, ev->Cookie));
                ev.Reset();
            });

        discoverer = runtime.Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(),
            CreateTransferConfig(std::tuple<TString, TString, TString>{
                "/Root/Topic", "/Root/Replicated/Table", "lambda body"
            })));
        runtime.EnableScheduleForActor(discoverer);

        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(
            env.GetSender(), TDuration::Minutes(3));
        UNIT_ASSERT(result);
        UNIT_ASSERT_C(result->Get()->IsSuccess(),
            "Recoverable transfer source DNS failure must not exhaust the discovery retry budget");
        UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 9);
        for (size_t i = 1; i < attempts.size(); ++i) {
            UNIT_ASSERT(attempts[i] > attempts[i - 1]);
        }

        const auto& targets = result->Get()->ToAdd;
        UNIT_ASSERT_VALUES_EQUAL(targets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(targets.at(0).Kind, TReplication::ETargetKind::Transfer);
        UNIT_ASSERT_VALUES_EQUAL(targets.at(0).Config->GetSrcPath(), "/Root/Topic");
        UNIT_ASSERT_VALUES_EQUAL(targets.at(0).Config->GetDstPath(), "/Root/Replicated/Table");
        const auto config = std::dynamic_pointer_cast<const TTargetTransfer::TTransferConfig>(targets.at(0).Config);
        UNIT_ASSERT(config);
        UNIT_ASSERT_VALUES_EQUAL(config->GetTransformLambda(), "lambda body");
    }

    Y_UNIT_TEST_TWIN(ConsumerNameAllowsTableSource, directory) {
        TEnv env;
        env.CreateTable("/Root", *MakeTableDescription(DummyTable()));
        const TString source = directory ? "/Root" : "/Root/Table";
        auto config = CreateConfig({{source, "/Root/Replica"}});
        config.SetConsumerName("replication-reader");
        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(), config));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT_C(ev->Get()->IsSuccess(), ev->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->ToAdd.size(), 1);
        UNIT_ASSERT(ev->Get()->ToAdd.front().Kind == TReplication::ETargetKind::Table);
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->ToAdd.front().Config->GetSrcPath(), "/Root/Table");
    }

    Y_UNIT_TEST(Negative) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(),
            CreateConfig(TVector<std::pair<TString, TString>>{
                {"/Root/Table", "/Root/ReplicatedTable"},
            })
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(!ev->Get()->IsSuccess());

        const auto& failed = ev->Get()->Failed;
        UNIT_ASSERT_VALUES_EQUAL(failed.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(failed.at(0).SrcPath, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(failed.at(0).Error.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST(Dirs) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.MkDir("/Root", "Dir");
        env.CreateTable("/Root/Dir", *MakeTableDescription(DummyTable()));

        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(),
            CreateConfig(TVector<std::pair<TString, TString>>{
                {"/Root", "/Root/Replicated"},
            })
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(ev->Get()->IsSuccess());

        const auto& toAdd = ev->Get()->ToAdd;
        UNIT_ASSERT_VALUES_EQUAL(toAdd.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(0).Config->GetSrcPath(), "/Root/Dir/Table");
        UNIT_ASSERT_VALUES_EQUAL(toAdd.at(0).Config->GetDstPath(), "/Root/Replicated/Dir/Table");
    }

    Y_UNIT_TEST(InternalObjects) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.CreateTable("/Root", *MakeTableDescription(DummyTable()));
        for (const auto& directory : {
                 "~my_directory", "~backup", "user~backup", "~backup_12345",
                 ".sys_health", ".sys_user", ".metadata", ".metadata_user", ".tmp", ".tmp_user",
                 ".backups", ".backups_user", "export-100500", "export-user"}) {
            env.MkDir("/Root", directory);
            UNIT_ASSERT_VALUES_EQUAL_C(
                env.CreateTable(TStringBuilder() << "/Root/" << directory, *MakeTableDescription(DummyTable())),
                NMsgBusProxy::EResponseStatus::MSTATUS_OK, directory);
        }

        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(),
            CreateConfig(TVector<std::pair<TString, TString>>{
                {"/Root", "/Root/Replicated"},
            })
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(ev->Get()->IsSuccess());

        const auto& toAdd = ev->Get()->ToAdd;
        const TVector<std::pair<TString, TString>> expectedPaths = {
            {"/Root/Table", "/Root/Replicated/Table"},
            {"/Root/~my_directory/Table", "/Root/Replicated/~my_directory/Table"},
            {"/Root/~backup/Table", "/Root/Replicated/~backup/Table"},
            {"/Root/user~backup/Table", "/Root/Replicated/user~backup/Table"},
        };
        UNIT_ASSERT_VALUES_EQUAL(toAdd.size(), expectedPaths.size());
        for (const auto& [src, dst] : expectedPaths) {
            UNIT_ASSERT_C(AnyOf(toAdd, [&](const auto& target) {
                return target.Config->GetSrcPath() == src && target.Config->GetDstPath() == dst;
            }), "Missing target: " << src << " -> " << dst);
        }
    }

    Y_UNIT_TEST(InvalidCredentials) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.CreateTable("/Root", *MakeTableDescription(DummyTable()));

        // create aux proxy
        NKikimrReplication::TStaticCredentials staticCreds;
        staticCreds.SetUser("user");
        staticCreds.SetPassword("password");
        const auto ydbProxy = env.GetRuntime().Register(CreateYdbProxy(
            env.GetEndpoint(), env.GetDatabase(), false /* ssl */, "" /* cert */, staticCreds));

        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, ydbProxy,
            CreateConfig(TVector<std::pair<TString, TString>>{
                {"/Root", "/Root/Replicated"},
            })
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(!ev->Get()->IsSuccess());

        const auto& failed = ev->Get()->Failed;
        UNIT_ASSERT_VALUES_EQUAL(failed.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(failed.at(0).Error.GetStatus(), NYdb::EStatus::CLIENT_UNAUTHENTICATED);
    }

    Y_UNIT_TEST(MissingSourceDnsNameRecoversAfterRetryBudget) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        env.CreateTable("/Root", *MakeTableDescription(DummyTable()));
        auto otherTable = DummyTable();
        otherTable.Name = "OtherTable";
        env.CreateTable("/Root", *MakeTableDescription(otherTable));

        TActorId discoverer;
        TVector<TInstant> attempts;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribePathRequest>(
            [&](TEvYdbProxy::TEvDescribePathRequest::TPtr& ev) {
                if (ev->Sender != discoverer || ev->GetRecipientRewrite() != env.GetYdbProxy()
                    || std::get<0>(ev->Get()->GetArgs()) != "/Root/Table")
                {
                    return;
                }

                // Keep the nonzero cookie so the other source can finish while
                // this source endpoint is temporarily absent from DNS.
                UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 1);
                attempts.push_back(runtime.GetCurrentTime());
                if (attempts.size() > 8) {
                    return;
                }

                NYdb::NIssue::TIssues issues;
                issues.AddIssue("GRpc error: (14): DNS resolution failed: C-ares status is not ARES_SUCCESS qtype=AAAA: Domain name not found");
                runtime.Send(IEventHandle::New(ev->Sender, env.GetYdbProxy(),
                    NActors::NewEvent<TEvYdbProxy::TEvDescribePathResponse>(
                        NYdb::TStatus(NYdb::EStatus::TRANSPORT_UNAVAILABLE, std::move(issues)),
                        NYdb::NScheme::TSchemeEntry()),
                    0, ev->Cookie));
                ev.Reset();
            });

        discoverer = runtime.Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(),
            CreateConfig(TVector<std::pair<TString, TString>>{
                {"/Root/OtherTable", "/Root/OtherReplica"},
                {"/Root/Table", "/Root/Replica"},
            })));
        runtime.EnableScheduleForActor(discoverer);

        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(
            env.GetSender(), TDuration::Minutes(3));
        UNIT_ASSERT(result);
        UNIT_ASSERT_C(result->Get()->IsSuccess(),
            "Recoverable source DNS failure must not exhaust the discovery retry budget");
        UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 9);
        for (size_t i = 1; i < attempts.size(); ++i) {
            UNIT_ASSERT(attempts[i] > attempts[i - 1]);
        }

        const auto& targets = result->Get()->ToAdd;
        UNIT_ASSERT_VALUES_EQUAL(targets.size(), 2);
        UNIT_ASSERT(AnyOf(targets, [](const auto& target) {
            return target.Config->GetSrcPath() == "/Root/OtherTable"
                && target.Config->GetDstPath() == "/Root/OtherReplica";
        }));
        UNIT_ASSERT(AnyOf(targets, [](const auto& target) {
            return target.Config->GetSrcPath() == "/Root/Table"
                && target.Config->GetDstPath() == "/Root/Replica";
        }));
    }

    Y_UNIT_TEST(DropCancelsEndpointRetriesBeforeTargetDiscovery) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        env.CreateTable("/Root", *MakeTableDescription(DummyTable()));
        NYdb::NTable::TTableClient client(env.GetDriver(), NYdb::NTable::TClientSettings()
            .DiscoveryEndpoint(env.GetEndpoint()).DiscoveryMode(NYdb::EDiscoveryMode::Async).Database(env.GetDatabase()));
        const auto sessionResult = env.RunCall([&] { return client.CreateSession().GetValueSync(); });
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();

        ui64 requests = 0;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribePathRequest>(
            [&](TEvYdbProxy::TEvDescribePathRequest::TPtr& ev) {
                if (std::get<0>(ev->Get()->GetArgs()) != "/Root/Table") {
                    return;
                }
                ++requests;
                runtime.EnableScheduleForActor(ev->Sender);
                NYdb::NIssue::TIssues issues;
                issues.AddIssue("Domain name not found");
                runtime.Send(IEventHandle::New(ev->Sender, ev->Recipient,
                    NActors::NewEvent<TEvYdbProxy::TEvDescribePathResponse>(
                        NYdb::TStatus(NYdb::EStatus::TRANSPORT_UNAVAILABLE, std::move(issues)),
                        NYdb::NScheme::TSchemeEntry()), 0, ev->Cookie));
                ev.Reset();
            });
        const auto created = env.RunCall([&] {
            return session.ExecuteSchemeQuery(Sprintf(R"(
                CREATE ASYNC REPLICATION `/Root/replication`
                FOR `/Root/Table` AS `/Root/Replica`
                WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin");
            )", env.GetEndpoint().c_str())).GetValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        runtime.WaitFor("source discovery waiting for endpoint recovery", [&] { return requests > 0; }, TDuration::Seconds(30));

        const auto dropped = env.RunCall([&] {
            return session.ExecuteSchemeQuery("DROP ASYNC REPLICATION `/Root/replication` CASCADE;").GetValueSync();
        });
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        const auto requestsAfterDrop = requests;
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Schedule(IEventHandle::New(edge, env.GetSender(), NActors::NewEvent<TEvents::TEvWakeup>()), TDuration::Minutes(3));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge, TDuration::Minutes(4)));
        UNIT_ASSERT_VALUES_EQUAL(requests, requestsAfterDrop);

        const auto description = env.Send<TEvYdbProxy::TEvDescribePathResponse>(env.GetYdbProxy(),
            NActors::NewEvent<TEvYdbProxy::TEvDescribePathRequest>("/Root/replication", NYdb::NScheme::TDescribePathSettings{}));
        UNIT_ASSERT_VALUES_EQUAL(description->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
    }

    void TerminalSourceDiscoveryError(NYdb::EStatus statusCode, const TString& message) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TActorId discoverer;
        size_t attempts = 0;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribePathRequest>(
            [&](TEvYdbProxy::TEvDescribePathRequest::TPtr& ev) {
                if (ev->Sender != discoverer || ev->GetRecipientRewrite() != env.GetYdbProxy()) {
                    return;
                }

                ++attempts;
                NYdb::NIssue::TIssues issues;
                issues.AddIssue(message);
                runtime.Send(IEventHandle::New(ev->Sender, env.GetYdbProxy(),
                    NActors::NewEvent<TEvYdbProxy::TEvDescribePathResponse>(
                        NYdb::TStatus(statusCode, std::move(issues)), NYdb::NScheme::TSchemeEntry()),
                    0, ev->Cookie));
                ev.Reset();
            });

        discoverer = runtime.Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(),
            CreateConfig(TVector<std::pair<TString, TString>>{
                {"/Root/Table", "/Root/Replica"},
            })));
        runtime.EnableScheduleForActor(discoverer);

        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(
            env.GetSender(), TDuration::Minutes(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT(!result->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(attempts, 1);
        const auto& failed = result->Get()->Failed;
        UNIT_ASSERT_VALUES_EQUAL(failed.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(failed[0].SrcPath, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(failed[0].Error.GetStatus(), statusCode);
        UNIT_ASSERT_VALUES_EQUAL(failed[0].Error.GetIssues().Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(failed[0].Error.GetIssues().begin()->GetMessage(), message);
    }

    Y_UNIT_TEST(MalformedSourceDomainRemainsTerminal) {
        TerminalSourceDiscoveryError(NYdb::EStatus::TRANSPORT_UNAVAILABLE,
            "GRpc error: (14): DNS resolution failed: Misformatted domain name");
    }

    Y_UNIT_TEST(SourceAuthenticationFailureRemainsTerminal) {
        TerminalSourceDiscoveryError(NYdb::EStatus::CLIENT_UNAUTHENTICATED, "Invalid source credentials");
    }

    Y_UNIT_TEST(SourceAuthorizationFailureRemainsTerminal) {
        TerminalSourceDiscoveryError(NYdb::EStatus::UNAUTHORIZED, "Source access denied");
    }

    Y_UNIT_TEST(InvalidSourceSettingsRemainTerminal) {
        TerminalSourceDiscoveryError(NYdb::EStatus::BAD_REQUEST, "Invalid source settings");
    }

    Y_UNIT_TEST(DiscoversTopicsUnderDatabaseRoot) {
        const auto discover = [](bool enableTopics, bool globalConsistency) {
            TFeatureFlags flags;
            flags.FeatureFlags.SetEnableTopicReplication(enableTopics);
            TEnv env(flags);
            env.MkDir("/Root", "Nested");
            env.CreateTable("/Root", *MakeTableDescription(DummyTable()));
            env.CreateTopic("/Root/Nested", *MakeTopicDescription(DummyTopic()));

            NYdb::NTopic::TAlterTopicSettings settings;
            settings.BeginAlterPartitioningSettings()
                .MinActivePartitions(1)
                .MaxActivePartitions(8)
                .BeginAlterAutoPartitioningSettings()
                    .Strategy(NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp)
                .EndAlterAutoPartitioningSettings()
            .EndAlterTopicPartitioningSettings();
            const auto altered = env.Send<TEvYdbProxy::TEvAlterTopicResponse>(env.GetYdbProxy(),
                NActors::NewEvent<TEvYdbProxy::TEvAlterTopicRequest>("/Root/Nested/Topic", settings));
            UNIT_ASSERT_C(altered->Get()->Result.IsSuccess(), altered->Get()->Result.GetIssues().ToString());

            auto config = CreateConfig({{"/Root", "/Root/Replicated"}});
            if (globalConsistency) {
                config.MutableConsistencySettings()->MutableGlobal();
            } else {
                config.MutableConsistencySettings()->MutableRow();
            }
            env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(), config));

            return env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        };

        const auto result = discover(true, false);
        UNIT_ASSERT(result->Get()->IsSuccess());
        const auto& targets = result->Get()->ToAdd;
        UNIT_ASSERT_VALUES_EQUAL(targets.size(), 2);
        const auto topic = FindIf(targets, [](const auto& target) {
            return target.Kind == TReplication::ETargetKind::Topic;
        });
        UNIT_ASSERT(topic != targets.end());
        UNIT_ASSERT_VALUES_EQUAL(topic->Config->GetSrcPath(), "/Root/Nested/Topic");
        UNIT_ASSERT_VALUES_EQUAL(topic->Config->GetDstPath(), "/Root/Replicated/Nested/Topic");

        const auto disabled = discover(false, false);
        UNIT_ASSERT(disabled->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(disabled->Get()->ToAdd.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(disabled->Get()->ToAdd.front().Kind, TReplication::ETargetKind::Table);

        const auto global = discover(true, true);
        UNIT_ASSERT(!global->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(global->Get()->Failed.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(global->Get()->Failed.front().SrcPath, "/Root/Nested/Topic");
        UNIT_ASSERT_STRING_CONTAINS(global->Get()->Failed.front().Error.GetIssues().ToOneLineString(),
            "Topic replication supports row consistency only");
    }

    Y_UNIT_TEST(DeduplicatesOverlappingTableAndTopicMappings) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableTopicReplication(true);
        TEnv env(flags);
        env.MkDir("/Root", "Nested");
        env.CreateTable("/Root/Nested", *MakeTableDescription(DummyTable()));
        env.CreateTopic("/Root/Nested", *MakeTopicDescription(DummyTopic()));

        auto config = CreateConfig({
            {"/Root", "/Root/Replicated"},
            {"/Root/Nested", "/Root/Replicated/Nested"},
            {"/Root/Nested/Table", "/Root/Replicated/Nested/Table"},
            {"/Root/Nested/Topic", "/Root/Replicated/Nested/Topic"},
            {"/Root/Nested/Table", "/Root/Replicated/Nested/TopicArchive/Table"},
        });
        config.MutableConsistencySettings()->MutableRow();
        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(), config));

        const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(result->Get()->IsSuccess());
        const auto& targets = result->Get()->ToAdd;
        using ETargetKind = TReplication::ETargetKind;
        const TVector<std::tuple<ETargetKind, TString, TString>> expected = {
            {ETargetKind::Table, "/Root/Nested/Table", "/Root/Replicated/Nested/Table"},
            {ETargetKind::Topic, "/Root/Nested/Topic", "/Root/Replicated/Nested/Topic"},
            {ETargetKind::Table, "/Root/Nested/Table", "/Root/Replicated/Nested/TopicArchive/Table"},
        };
        UNIT_ASSERT_VALUES_EQUAL(targets.size(), expected.size());
        for (const auto& [kind, source, destination] : expected) {
            UNIT_ASSERT_C(AnyOf(targets, [&](const auto& target) {
                return target.Kind == kind
                    && target.Config->GetSrcPath() == source
                    && target.Config->GetDstPath() == destination;
            }), "Missing target: " << source << " -> " << destination);
        }
    }

    void CreateTableWithFeed(TEnv<>& env) {
        env.CreateTable("/Root", *MakeTableDescription(DummyTable()));
        const auto created = env.Send<TEvYdbProxy::TEvAlterTableResponse>(env.GetYdbProxy(),
            NActors::NewEvent<TEvYdbProxy::TEvAlterTableRequest>("/Root/Table",
                NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(
                    NYdb::NTable::TChangefeedDescription("Feed", NYdb::NTable::EChangefeedMode::Updates,
                        NYdb::NTable::EChangefeedFormat::Json))));
        UNIT_ASSERT_C(created->Get()->Result.IsSuccess(), created->Get()->Result.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(RejectsConflictingTopicDestinations, Cdc) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableTopicReplication(true);
        TEnv env(flags);
        if (Cdc) {
            CreateTableWithFeed(env);
        } else {
            env.CreateTopic("/Root", *MakeTopicDescription(DummyTopic()));
        }

        const auto* src = Cdc ? "/Root/Table" : "/Root/Topic";
        auto config = CreateConfig({{"/Root", "/Root/Replicated"}, {src, "/Root/Renamed"}});
        config.MutableConsistencySettings()->MutableRow();
        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(), config, TPathId{1, 2}));

        const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(!result->Get()->IsSuccess());
        UNIT_ASSERT(result->Get()->ToAdd.empty());
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Failed.front().Error.GetIssues().ToOneLineString(), "multiple destinations");
    }

    Y_UNIT_TEST(RejectsConflictingDestinations) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableTopicReplication(true);
        TEnv env(flags);
        env.MkDir("/Root", "Nested");
        env.CreateTopic("/Root/Nested", *MakeTopicDescription(DummyTopic()));
        env.CreateTopic("/Root", *MakeTopicDescription(DummyTopic()));
        env.CreateTable("/Root", *MakeTableDescription(DummyTable()));
        env.CreateTableWithIndex("/Root/Nested", *MakeTableDescription(DummyTable()),
            "Index", TVector<TString>{"value"}, NKikimrSchemeOp::EIndexTypeGlobal);

        const auto checkConflict = [&](const TString& src, const TString& dst) {
            auto config = CreateConfig({{"/Root/Nested", "/Root/Replicated"}, {src, dst}});
            config.MutableConsistencySettings()->MutableRow();
            env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(), config));

            const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
            UNIT_ASSERT(!result->Get()->IsSuccess());
            UNIT_ASSERT(result->Get()->ToAdd.empty());
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Failed.size(), 1);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Failed.front().Error.GetIssues().ToOneLineString(),
                "Conflicting replication targets for destination");
        };

        checkConflict("/Root/Topic", "/Root/Replicated//Topic");
        checkConflict("/Root/Table", "/Root/Replicated//Topic");
        checkConflict("/Root/Topic", "/Root/Replicated/Table");
        checkConflict("/Root/Table", "/Root/Replicated/Table");
        checkConflict("/Root/Topic", "/Root/Replicated/Table/Index/indexImplTable");

        checkConflict("/Root/Topic", "/Root/Replicated/Topic/archive");
        checkConflict("/Root/Table", "/Root/Replicated//Topic/logs/archive");
        checkConflict("/Root/Topic", "/Root/Replicated/Table/archive");
        checkConflict("/Root/Table", "/Root/Replicated/Table/archive");
        checkConflict("/Root/Topic", "/Root/Replicated");
    }

    Y_UNIT_TEST(RejectsStaticCredentialsOnlyWhenDirectoryContainsTopics) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableTopicReplication(true);
        TEnv env(flags);
        env.CreateTable("/Root", *MakeTableDescription(DummyTable()));

        auto config = CreateConfig({{"/Root", "/Root/Replicated"}});
        config.MutableConsistencySettings()->MutableRow();
        config.MutableSrcConnectionParams()->MutableStaticCredentials()->SetUser("user");
        const auto discover = [&] {
            env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(), config));
            return env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        };
        UNIT_ASSERT(discover()->Get()->IsSuccess());

        env.CreateTopic("/Root", *MakeTopicDescription(DummyTopic()));
        const auto result = discover();
        UNIT_ASSERT(!result->Get()->IsSuccess());
        UNIT_ASSERT(result->Get()->ToAdd.empty());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Failed.front().SrcPath, "/Root/Topic");
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Failed.front().Error.GetIssues().ToOneLineString(), "OAuth");
    }

    Y_UNIT_TEST(RetriesListedPqGroupAsTopic) {
        using namespace NYdb::NScheme;
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableTopicReplication(true);
        TEnv env(flags);
        auto& runtime = env.GetRuntime();
        const auto proxy = runtime.AllocateEdgeActor();
        auto config = CreateConfig({{"/Root", "/Root/Replicated"}});
        config.MutableConsistencySettings()->MutableRow();
        const auto actor = runtime.Register(CreateTargetDiscoverer(env.GetSender(), 1, proxy, config));
        const auto success = [] { return NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()); };
        const auto reply = [&](const auto& request, auto* response) {
            runtime.Send(IEventHandle::New(actor, proxy, response, 0, request->Cookie));
        };

        TSchemeEntry root;
        root.Type = ESchemeEntryType::SubDomain;
        TSchemeEntry topic;
        topic.Name = "Topic";
        topic.Type = ESchemeEntryType::PqGroup;
        reply(runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribePathRequest>(proxy),
            NActors::NewEvent<TEvYdbProxy::TEvDescribePathResponse>(success(), root));
        reply(runtime.GrabEdgeEvent<TEvYdbProxy::TEvListDirectoryRequest>(proxy),
            NActors::NewEvent<TEvYdbProxy::TEvListDirectoryResponse>(success(), root, std::vector<TSchemeEntry>{topic}));
        reply(runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(proxy),
            NActors::NewEvent<TEvYdbProxy::TEvDescribeTopicResponse>(NYdb::TStatus(NYdb::EStatus::UNAVAILABLE, NYdb::NIssue::TIssues()),
                Ydb::Topic::DescribeTopicResult()));
        env.SendAsync(actor, NActors::NewEvent<TEvents::TEvWakeup>());
        reply(runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribePathRequest>(proxy),
            NActors::NewEvent<TEvYdbProxy::TEvDescribePathResponse>(success(), topic));
        reply(runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribePathRequest>(proxy),
            NActors::NewEvent<TEvYdbProxy::TEvDescribePathResponse>(success(), root));
        Ydb::Topic::DescribeTopicResult description;
        description.add_partitions()->set_active(true);
        reply(runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(proxy),
            NActors::NewEvent<TEvYdbProxy::TEvDescribeTopicResponse>(success(), std::move(description)));

        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(result->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ToAdd.size(), 1);
        const auto& target = result->Get()->ToAdd.front();
        UNIT_ASSERT_VALUES_EQUAL(target.Kind, TReplication::ETargetKind::Topic);
        UNIT_ASSERT_VALUES_EQUAL(target.Config->GetSrcPath(), "/Root/Topic");
        UNIT_ASSERT_VALUES_EQUAL(target.Config->GetDstPath(), "/Root/Replicated/Topic");
    }

    Y_UNIT_TEST(TopicAdmissionRequiresFlagAndRowConsistency) {
        const auto discover = [](TEnv<>& env, bool global, bool secret = false, const TString& source = "/Root/Topic") {
            auto config = CreateConfig({{source, "/Root/Replica"}});
            if (global) {
                config.MutableConsistencySettings()->MutableGlobal();
            } else {
                config.MutableConsistencySettings()->MutableRow();
            }
            if (secret) {
                config.MutableSrcConnectionParams()->MutableOAuthToken()->SetTokenSecretName("/Root/token");
            }
            env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(), config));
            return env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        };

        TEnv disabled;
        disabled.CreateTopic("/Root", *MakeTopicDescription(DummyTopic()));
        auto result = discover(disabled, false);
        UNIT_ASSERT(!result->Get()->IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Failed.front().Error.GetIssues().ToOneLineString(),
            "EnableTopicReplication");

        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableTopicReplication(true);
        TEnv enabled(flags);
        enabled.CreateTopic("/Root", *MakeTopicDescription(DummyTopic()));
        result = discover(enabled, false);
        UNIT_ASSERT(result->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ToAdd.front().Kind, TReplication::ETargetKind::Topic);
        result = discover(enabled, true);
        UNIT_ASSERT(!result->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Failed.size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Failed.front().Error.GetIssues().ToOneLineString(),
            "Topic replication supports row consistency only");
        result = discover(enabled, false, true);
        UNIT_ASSERT(result->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ToAdd.front().Kind, TReplication::ETargetKind::Topic);

        CreateTableWithFeed(enabled);
        result = discover(enabled, false, false, "/Root/Table/Feed");
        UNIT_ASSERT(!result->Get()->IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Failed.front().Error.GetIssues().ToOneLineString(),
            "CDC topics cannot be replication sources");
        result = discover(enabled, false, false, "/Root/Table/Feed/streamImpl");
        UNIT_ASSERT(!result->Get()->IsSuccess());
    }

    Y_UNIT_TEST(RetryableError) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        // create aux proxy
        const auto ydbProxy = env.GetRuntime().AllocateEdgeActor();

        auto discoveryActorId = env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, ydbProxy,
            CreateConfig(TVector<std::pair<TString, TString>>{
                {"/Root", "/Root/Replicated"},
            })
        ));

        for (size_t i = 0; i <= 5; ++i) {
            NYdb::NIssue::TIssues issues;
            issues.AddIssue(TStringBuilder() << "iteration-" << i);
            NYdb::TStatus status(NYdb::EStatus::UNAVAILABLE, std::move(issues));
            env.SendAsync(discoveryActorId, NActors::NewEvent<TEvYdbProxy::TEvDescribePathResponse>(std::move(status), NYdb::NScheme::TSchemeEntry()));

            env.SendAsync(discoveryActorId, NActors::NewEvent<TEvents::TEvWakeup>());
        }

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(!ev->Get()->IsSuccess());

        const auto& failed = ev->Get()->Failed;
        UNIT_ASSERT_VALUES_EQUAL(failed.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(failed.at(0).Error.GetStatus(), NYdb::EStatus::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(failed.at(0).Error.GetIssues().ToOneLineString(), "{ <main>: Error: iteration-5 }");
    }
}

}
