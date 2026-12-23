#include "replication.h"
#include "target_cdc.h"
#include "target_table.h"
#include "target_topic.h"
#include "util.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/charset/utf8.h>
#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(Replication) {
    Y_UNIT_TEST(TruncatedIssueKeepsUtf8) {
        for (size_t pad = 0; pad < 4; ++pad) {
            TString issue = TString(2_KB - 6 + pad, 'x') + "\xE2\x82\xAC\xE2\x82\xAC\xE2\x82\xAC";
            TruncatedIssue(issue);
            UNIT_ASSERT_LE(issue.size(), 2_KB);
            UNIT_ASSERT_C(IsUtf(issue), pad);
            UNIT_ASSERT(issue.EndsWith("..."));
        }

        TString shortIssue = "\xE2\x82\xAC";
        UNIT_ASSERT_VALUES_EQUAL(TruncatedIssue(shortIssue), "\xE2\x82\xAC");
        TString ascii(3_KB, 'x');
        UNIT_ASSERT_VALUES_EQUAL(TruncatedIssue(ascii).size(), 2_KB);
    }

    Y_UNIT_TEST(SourceRetryClassification) {
        struct TCase {
            NYdb::EStatus Status;
            TString Issue;
            bool Retry;
        };
        for (const auto& test : TVector<TCase>{
            {NYdb::EStatus::TRANSPORT_UNAVAILABLE, "Domain name not found", true},
            {NYdb::EStatus::TRANSPORT_UNAVAILABLE, "connection refused", true},
            {NYdb::EStatus::TRANSPORT_UNAVAILABLE, "Misformatted domain name", false},
            {NYdb::EStatus::TRANSPORT_UNAVAILABLE, "Client TLS credentials validation failed", false},
            {NYdb::EStatus::CLIENT_UNAUTHENTICATED, "expired credentials", false},
            {NYdb::EStatus::UNAUTHORIZED, "permission denied", false},
            {NYdb::EStatus::BAD_REQUEST, "invalid endpoint settings", false},
            {NYdb::EStatus::SCHEME_ERROR, "incompatible object", false},
        }) {
            NYdb::NIssue::TIssues issues;
            issues.AddIssue(test.Issue);
            UNIT_ASSERT_VALUES_EQUAL_C(IsRetryableError(NYdb::TStatus(test.Status, std::move(issues))),
                test.Retry, test.Issue);
        }
    }

    Y_UNIT_TEST(CredentialReadiness) {
        const auto ready = [](const NKikimrReplication::TConnectionParams& params) {
            NKikimrReplication::TReplicationConfig config;
            config.MutableSrcConnectionParams()->CopyFrom(params);
            return MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), config, "/Root")->IsCredentialsReady();
        };

        NKikimrReplication::TConnectionParams params;
        UNIT_ASSERT(ready(params)); // Local source does not need credentials.
        params.SetEndpoint("localhost:2135");
        UNIT_ASSERT(!ready(params));

        auto* token = params.MutableOAuthToken();
        token->SetTokenSecretName("token");
        UNIT_ASSERT(!ready(params));
        token->SetToken(""); // Explicit anonymous access is already resolved.
        UNIT_ASSERT(ready(params));
        token->SetToken("resolved-token");
        UNIT_ASSERT(ready(params));

        auto* password = params.MutableStaticCredentials();
        password->SetUser("user");
        password->SetPasswordSecretName("password");
        UNIT_ASSERT(!ready(params));
        password->SetPassword("");
        UNIT_ASSERT(ready(params));
        password->SetPassword("resolved-password");
        UNIT_ASSERT(ready(params));

        auto* iam = params.MutableIamCredentials();
        iam->MutableInitialToken()->SetTokenSecretName("initial-token");
        UNIT_ASSERT(!ready(params));
        iam->MutableInitialToken()->SetToken("resolved-initial-token");
        UNIT_ASSERT(!ready(params)); // Resource discovery must finish too.
        iam->SetResourceId("resource-id");
        UNIT_ASSERT(ready(params));

        params.ClearEndpoint();
        iam->ClearResourceId();
        UNIT_ASSERT(ready(params));
    }

    Y_UNIT_TEST(ResourceId) {
        const ui64 id = 1;
        const auto pathId = TPathId(1, 2);
        const auto resourceId = "resource-id";
        NKikimrReplication::TReplicationConfig config;

        // init with resource id
        config.MutableSrcConnectionParams()->MutableIamCredentials()->SetResourceId(resourceId);
        auto replication = MakeIntrusive<TReplication>(id, pathId, std::move(config), "/Root/db");
        UNIT_ASSERT_VALUES_EQUAL(replication->GetConfig().GetSrcConnectionParams().GetIamCredentials().GetResourceId(), resourceId);

        // try to change resource id
        config.MutableSrcConnectionParams()->MutableIamCredentials()->SetResourceId("");
        replication->SetConfig(std::move(config));
        UNIT_ASSERT_VALUES_EQUAL(replication->GetConfig().GetSrcConnectionParams().GetIamCredentials().GetResourceId(), resourceId);

        // clear iam credentials
        config.MutableSrcConnectionParams()->ClearIamCredentials();
        replication->SetConfig(std::move(config));
        UNIT_ASSERT_VALUES_EQUAL(replication->GetConfig().GetSrcConnectionParams().GetIamCredentials().GetResourceId(), "");

        // set resource id back
        config.MutableSrcConnectionParams()->MutableIamCredentials()->SetResourceId(resourceId);
        replication->SetConfig(std::move(config));
        UNIT_ASSERT_VALUES_EQUAL(replication->GetConfig().GetSrcConnectionParams().GetIamCredentials().GetResourceId(), resourceId);

        // clear entire connection params
        config.ClearSrcConnectionParams();
        replication->SetConfig(std::move(config));
        UNIT_ASSERT_VALUES_EQUAL(replication->GetConfig().GetSrcConnectionParams().GetIamCredentials().GetResourceId(), "");
    }

    Y_UNIT_TEST(RemovingCdcTargetsUpdatesTheirParent) {
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2),
            NKikimrReplication::TReplicationConfig(), "/Root");
        auto addFeed = [&](ui64 id, ui64 parentId) {
            NKikimrReplicationController::TCdcTarget cdc;
            cdc.SetParentTargetId(parentId);
            replication->AddTarget(id, TReplication::ETargetKind::CdcTopic,
                TTargetCdcTopic::MakeConfig("source", "destination", cdc));
        };
        addFeed(3, 1);
        addFeed(4, 1);
        addFeed(5, 2);

        replication->RemoveTarget(3);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetCdcChildren(1).size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetCdcChildren(1).front()->GetId(), 4);

        replication->RemoveTarget(4);
        UNIT_ASSERT(replication->GetCdcChildren(1).empty());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetCdcChildren(2).front()->GetId(), 5);
    }

    Y_UNIT_TEST(IamResourceIdAfterAlter) {
        NKikimrReplication::TReplicationConfig config;
        auto& params = *config.MutableSrcConnectionParams();
        params.SetEndpoint("source:2135");
        params.SetDatabase("/Source");
        auto& iam = *params.MutableIamCredentials();
        iam.SetServiceAccountId("account");
        iam.MutableInitialToken()->SetTokenSecretName("/Root/initial");

        const auto check = [&](auto change, const TString& expectedId) {
            auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), config, "/Root");
            // A resolved secret has both the reference and its runtime value.
            replication->UpdateSecret("resolved");
            replication->UpdateResourceId("cloud");
            auto next = config;
            change(*next.MutableSrcConnectionParams());
            replication->SetConfig(std::move(next));
            const auto& updated = replication->GetConfig().GetSrcConnectionParams().GetIamCredentials();
            UNIT_ASSERT_VALUES_EQUAL(updated.HasResourceId(), !expectedId.empty());
            UNIT_ASSERT_VALUES_EQUAL(replication->IsCredentialsReady(), !expectedId.empty());
            UNIT_ASSERT_VALUES_EQUAL(updated.GetResourceId(), expectedId);
        };
        check([](auto&) {}, "cloud");
        check([](auto& p) { p.SetEndpoint("other:2135"); }, "");
        check([](auto& p) { p.SetDatabase("/Other"); }, "");
        check([](auto& p) { p.SetEnableSsl(true); }, "");
        check([](auto& p) { p.SetCaCert("other"); }, "");
        check([](auto& p) { p.MutableIamCredentials()->SetServiceAccountId("other"); }, "");
        check([](auto& p) { p.MutableIamCredentials()->MutableInitialToken()->SetTokenSecretName("/Root/other"); }, "");

        iam.MutableInitialToken()->ClearTokenSecretName();
        iam.MutableInitialToken()->SetToken("resolved");
        check([](auto&) {}, "cloud");
        check([](auto& p) { p.MutableIamCredentials()->MutableInitialToken()->SetToken("other"); }, "");
    }

    Y_UNIT_TEST(IamResourceIdStaysUnresolvedAcrossAlters) {
        NKikimrReplication::TReplicationConfig config;
        auto& params = *config.MutableSrcConnectionParams();
        params.SetEndpoint("source:2135");
        params.SetDatabase("/Source");
        auto& iam = *params.MutableIamCredentials();
        iam.SetServiceAccountId("account");
        iam.MutableInitialToken()->SetTokenSecretName("/Root/initial");
        iam.SetResourceId("original-cloud");
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), config, "/Root");

        // Older SchemeShards send the original ID on both the source change and resume.
        params.SetEndpoint("other:2135");
        const auto apply = [&] {
            auto next = config;
            replication->SetConfig(std::move(next));
        };
        apply();
        UNIT_ASSERT(!replication->IsCredentialsReady());
        apply();
        UNIT_ASSERT(!replication->GetConfig().GetSrcConnectionParams().GetIamCredentials().HasResourceId());
        UNIT_ASSERT(!replication->IsCredentialsReady());

        replication->UpdateResourceId("new-cloud");
        apply();
        UNIT_ASSERT(replication->IsCredentialsReady());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetConfig().GetSrcConnectionParams().GetIamCredentials().GetResourceId(), "new-cloud");
    }

    Y_UNIT_TEST(InitialScanIsImmutable) {
        NKikimrReplication::TReplicationConfig config;
        config.SetInitialScan(false);
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), config, "/Root/db");

        config.ClearInitialScan();
        replication->SetConfig(std::move(config));
        UNIT_ASSERT(!replication->GetConfig().GetInitialScan());
    }

    Y_UNIT_TEST(SchemaSyncModeIsImmutable) {
        NKikimrReplication::TReplicationConfig config;
        config.MutableSchemaSync()->SetEnabled(true);
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), config, "/Root/db");
        UNIT_ASSERT(IsSchemaSync(replication->GetConfig()));

        config.ClearSchemaSync();
        replication->SetConfig(std::move(config));
        UNIT_ASSERT(IsSchemaSync(replication->GetConfig()));

        NKikimrReplication::TReplicationConfig plain;
        auto other = MakeIntrusive<TReplication>(ui64(2), TPathId(1, 3), plain, "/Root/db");
        plain.MutableSchemaSync()->SetEnabled(true);
        other->SetConfig(std::move(plain));
        UNIT_ASSERT(!IsSchemaSync(other->GetConfig()));
    }

    Y_UNIT_TEST_TWIN(SchemaSyncFallbackRestart, Named) {
        NKikimrReplication::TReplicationConfig config;
        auto& source = *config.MutableSrcConnectionParams();
        source.SetEndpoint("source:2135");
        if (Named) {
            source.MutableStaticCredentials()->SetPasswordSecretName("/Root/password");
        } else {
            source.MutableStaticCredentials()->SetPassword("literal");
        }
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), config, "/Root");
        if (Named) {
            replication->UpdateSecret("resolved", "schema:1:2:3", "instance");
        }
        replication->DisableSchemaSync();

        // Older controllers stored the live config while awaiting the fallback ALTER.
        const auto stored = replication->SerializeConfig();
        config.MutableSchemaSync()->SetEnabled(false);
        UNIT_ASSERT(stored == config.SerializeAsString());
        UNIT_ASSERT(replication->IsCredentialsReady());
        for (const auto& row : {stored, replication->GetConfig().SerializeAsString()}) {
            auto restored = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), row, "/Root");
            UNIT_ASSERT_VALUES_EQUAL(restored->IsCredentialsReady(), !Named);
            UNIT_ASSERT(!restored->GetConfig().GetSrcConnectionParams().HasCredentialInstanceId());
        }
    }

    Y_UNIT_TEST(DelayedSchemaSyncFallbackPreservesAuthenticationRecovery) {
        NKikimrReplication::TReplicationConfig config;
        config.MutableSchemaSync()->SetEnabled(true);
        auto& params = *config.MutableSrcConnectionParams();
        params.SetEndpoint("source:2135");
        params.MutableStaticCredentials()->SetPasswordSecretName("/Root/password");
        const auto check = [&](auto change, ui64 expectedTarget) {
            auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), config, "/Root");
            replication->DisableSchemaSync();
            replication->UpdateSecret("resolved", "schema:1:2:3", "instance");
            replication->SetState(TReplication::EState::Error);
            replication->SetAuthenticationError(replication->GetSecretRevision(), 7);

            auto next = config;
            next.MutableSchemaSync()->SetEnabled(false);
            change(*next.MutableSrcConnectionParams());
            replication->SetConfig(std::move(next));
            UNIT_ASSERT_VALUES_EQUAL(replication->GetAuthenticationErrorTargetId(), expectedTarget);
            UNIT_ASSERT_VALUES_EQUAL(replication->GetAuthenticationErrorRevision(), expectedTarget ? "schema:1:2:3" : "");
            UNIT_ASSERT(!replication->IsCredentialsReady());
        };
        check([](auto&) {}, 7);
        check([](auto& p) { p.SetEndpoint("other:2135"); }, 0);
        check([](auto& p) { p.MutableStaticCredentials()->SetUser("other"); }, 0);
        check([](auto& p) { p.MutableStaticCredentials()->SetPasswordSecretName("/Root/other"); }, 0);
    }

    Y_UNIT_TEST(SchemaSyncDefaults) {
        const NKikimrReplication::TReplicationDefaults defaults;
        UNIT_ASSERT_VALUES_EQUAL(defaults.GetSchemaSyncPollIntervalSeconds(), 60);
        UNIT_ASSERT_VALUES_EQUAL(defaults.GetSchemaSyncWalkIntervalSeconds(), 600);
        UNIT_ASSERT_EQUAL(defaults.GetSchemaSyncErrorPolicy(),
            NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_OBJECT);
    }

    Y_UNIT_TEST_TWIN(ConsumerNameIsImmutable, configured) {
        NKikimrReplication::TReplicationConfig config;
        if (configured) {
            config.SetConsumerName("account/replication-reader");
        }
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), config, "/Root");
        for (const TString& replacement : {TString(), TString("another-reader")}) {
            NKikimrReplication::TReplicationConfig update;
            if (!replacement.empty()) {
                update.SetConsumerName(replacement);
            }
            replication->SetConfig(std::move(update));
            UNIT_ASSERT_VALUES_EQUAL(replication->GetConfig().HasConsumerName(), configured);
            if (configured) {
                UNIT_ASSERT_VALUES_EQUAL(replication->GetConfig().GetConsumerName(), "account/replication-reader");
            }
        }
    }

    Y_UNIT_TEST(InitialStateFollowsInitialScanAndSwitchover) {
        // A replication that takes over its destination tables must start working, not wait paused
        // for an import that will never come: the tables already hold the data. Getting this wrong
        // creates the targets and then never starts a worker.
        NKikimrReplication::TReplicationConfig config;
        config.SetInitialScan(false);
        UNIT_ASSERT_VALUES_EQUAL(InitialReplicationState(config), TReplication::EState::Paused);

        config.SetBootstrap(NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER);
        UNIT_ASSERT_VALUES_EQUAL(InitialReplicationState(config), TReplication::EState::Ready);

        config.SetBootstrap(NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_IMPORT);
        UNIT_ASSERT_VALUES_EQUAL(InitialReplicationState(config), TReplication::EState::Paused);

        config.SetBootstrap(NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SCAN);
        config.SetInitialScan(true);
        UNIT_ASSERT_VALUES_EQUAL(InitialReplicationState(config), TReplication::EState::Ready);
    }

    Y_UNIT_TEST(FinalScanProgressClearedWhenStreamLeavesReady) {
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2),
            NKikimrReplication::TReplicationConfig(), "/Root/db");
        auto* target = replication->FindTarget(replication->AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/Root/table", "/Root/replica")));
        target->SetStreamState(TReplication::EStreamState::Ready);
        target->SetFinalScanProgress(0, std::make_pair(4u, 4u));
        target->SetStreamState(TReplication::EStreamState::Ready);
        UNIT_ASSERT(target->GetFinalScanProgress(0));
        // Another source connection revision never sees it.
        UNIT_ASSERT(!target->GetFinalScanProgress(1));
        for (const auto state : {TReplication::EStreamState::Error, TReplication::EStreamState::Creating}) {
            target->SetStreamState(state);
            UNIT_ASSERT(!target->GetFinalScanProgress(0));
        }
        target->SetStreamState(TReplication::EStreamState::Ready);
        UNIT_ASSERT(!target->GetFinalScanProgress(0));
        target->SetFinalScanProgress(0, std::nullopt);
        UNIT_ASSERT(target->GetFinalScanProgress(0));
        target->SetStreamState(TReplication::EStreamState::Removing);
        UNIT_ASSERT(!target->GetFinalScanProgress(0));
    }

    struct TLagSetup {
        TReplication::TPtr Replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2),
            NKikimrReplication::TReplicationConfig(), "/Root/db");
        TReplication::ITarget* Target;
        TReplication::ITarget* Other;

        TLagSetup() {
            const auto add = [&](const TString& path) {
                const auto id = Replication->AddTarget(TReplication::ETargetKind::Table,
                    std::make_shared<TTargetTable::TTableConfig>(path, path + "_replica"));
                return Replication->FindTarget(id);
            };
            Target = add("/Root/table");
            Other = add("/Root/other");
            Target->AddWorker(1);
            Target->AddWorker(2);
            Other->AddWorker(1);
            Target->UpdateLag(1, TDuration::Seconds(5));
            Target->UpdateLag(2, TDuration::Seconds(5));
            Other->UpdateLag(1, TDuration::Seconds(2));
        }
    };

    Y_UNIT_TEST(MirroredTopicsDoNotMaskWorkerLag) {
        for (const auto kind : {TReplication::ETargetKind::Topic, TReplication::ETargetKind::CdcTopic}) {
            TLagSetup s;
            TReplication::ITarget::IConfig::TPtr config;
            if (kind == TReplication::ETargetKind::CdcTopic) {
                NKikimrReplicationController::TCdcTarget cdc;
                cdc.SetParentTargetId(s.Target->GetId());
                config = TTargetCdcTopic::MakeConfig("source", "destination", cdc);
            } else {
                config = std::make_shared<TTargetTopic::TTopicConfig>("source", "destination");
            }
            const auto child = s.Replication->AddTarget(kind, config);
            UNIT_ASSERT(!s.Replication->FindTarget(child)->GetLag());
            UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(5));
            s.Target->InvalidateLag(1);
            UNIT_ASSERT(!s.Replication->GetLag());
            s.Target->UpdateLag(1, TDuration::Seconds(7));
            UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(7));
            s.Replication->RemoveTarget(child);
            UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(7));
        }
    }

    Y_UNIT_TEST(WorkerLagPropagatesMaximumChanges) {
        TLagSetup s;
        UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(5));
        s.Target->UpdateLag(1, TDuration::Seconds(10));
        UNIT_ASSERT(s.Target->GetLag() == TDuration::Seconds(10));
        UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(10));
        s.Target->UpdateLag(1, TDuration::Seconds(1));
        UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(5));
    }

    Y_UNIT_TEST(LagCallbackTracksAggregateChanges) {
        TLagSetup s;
        TVector<std::optional<TDuration>> changes;
        s.Replication->SetLagChangedCallback([&] {
            changes.push_back(s.Replication->GetLag());
        });

        s.Target->UpdateLag(1, TDuration::Seconds(1)); // Maximum stays at five.
        s.Target->AddWorker(3);
        s.Target->InvalidateLag(3); // Already unavailable.
        s.Target->RemoveWorker(3);
        s.Target->RemoveWorker(2); // Maximum drops to the other target's two.
        s.Other->RemoveWorker(1);
        s.Replication->RemoveTarget(s.Other->GetId());
        const auto added = s.Replication->AddTarget(ui64(100), TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/Root/new", "/Root/new_replica"));
        s.Replication->RemoveTarget(added->GetId());
        const auto next = s.Replication->AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/Root/next", "/Root/next_replica"));
        s.Replication->RemoveTarget(next);

        const TVector<std::optional<TDuration>> expected{
            std::nullopt, TDuration::Seconds(5), TDuration::Seconds(2),
            std::nullopt, TDuration::Seconds(1), std::nullopt, TDuration::Seconds(1),
            std::nullopt, TDuration::Seconds(1)};
        UNIT_ASSERT_VALUES_EQUAL(changes.size(), expected.size());
        for (size_t i = 0; i < changes.size(); ++i) {
            UNIT_ASSERT_C(changes[i] == expected[i], "lag callback " << i);
        }

        s.Replication->SetLagChangedCallback({});
        s.Target->InvalidateLag(1);
        UNIT_ASSERT_VALUES_EQUAL(changes.size(), expected.size());
    }

    Y_UNIT_TEST(IndexTargetsAreGroupedByTable) {
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2),
            NKikimrReplication::TReplicationConfig(), "/Root/db");
        const auto addTable = [&](const TString& path) {
            return replication->AddTarget(TReplication::ETargetKind::Table,
                std::make_shared<TTargetTable::TTableConfig>(path, path + "_replica"));
        };
        const auto addIndex = [&](const TString& src, bool srcIsImpl) {
            return replication->AddTarget(TReplication::ETargetKind::IndexTable,
                std::make_shared<TTargetIndexTable::TIndexTableConfig>(src, src + "_replica", srcIsImpl));
        };
        const auto ids = [&](const TString& table) {
            TVector<ui64> result;
            for (const auto* target : replication->GetIndexTargets(table)) {
                result.push_back(target->GetId());
            }
            Sort(result);
            return result;
        };

        addTable("/Root/a");
        addTable("/Root/b");
        const auto byValue = addIndex("/Root/a/by_value", false);
        const auto level = addIndex("/Root/a/idx/indexImplLevelTable", true);
        const auto posting = addIndex("/Root/a/idx/indexImplPostingTable", true);
        const auto other = addIndex("/Root/b/by_value", false);

        UNIT_ASSERT_VALUES_EQUAL(ids("/Root/a"), (TVector<ui64>{byValue, level, posting}));
        UNIT_ASSERT_VALUES_EQUAL(ids("/Root/a/"), (TVector<ui64>{byValue, level, posting}));
        UNIT_ASSERT_VALUES_EQUAL(ids("/Root/b"), (TVector<ui64>{other}));
        UNIT_ASSERT(ids("/Root/c").empty());

        replication->RemoveTarget(level);
        UNIT_ASSERT_VALUES_EQUAL(ids("/Root/a"), (TVector<ui64>{byValue, posting}));
        replication->RemoveTarget(other);
        UNIT_ASSERT(ids("/Root/b").empty());
        replication->AddTarget(level, TReplication::ETargetKind::IndexTable,
            std::make_shared<TTargetIndexTable::TIndexTableConfig>("/Root/a/idx/indexImplLevelTable", "/x", true));
        UNIT_ASSERT_VALUES_EQUAL(ids("/Root/a"), (TVector<ui64>{byValue, level, posting}));
    }

    Y_UNIT_TEST(InvalidWorkerLagCannotBeMasked) {
        TLagSetup s;
        s.Target->InvalidateLag(1);
        s.Target->InvalidateLag(1); // Repeated invalidation is harmless.
        UNIT_ASSERT(!s.Target->GetLag());
        UNIT_ASSERT(!s.Replication->GetLag());
        UNIT_ASSERT(s.Other->GetLag() == TDuration::Seconds(2));
        s.Target->UpdateLag(2, TDuration::Seconds(20));
        UNIT_ASSERT(!s.Replication->GetLag());
        s.Target->UpdateLag(1, TDuration::Seconds(1));
        UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(20));
    }

    Y_UNIT_TEST(AddingWorkerInvalidatesLagUntilReportOrRemoval) {
        TLagSetup s;
        s.Target->AddWorker(1); // Existing workers keep their state.
        UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(5));
        s.Target->AddWorker(3);
        UNIT_ASSERT(!s.Replication->GetLag());
        s.Target->RemoveWorker(3);
        UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(5));
        s.Target->AddWorker(3);
        s.Target->UpdateLag(3, TDuration::Seconds(9));
        UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(9));
    }

    Y_UNIT_TEST(RemovingWorkerClearsLagAndInvalidState) {
        TLagSetup s;
        s.Target->UpdateLag(1, TDuration::Seconds(20));
        s.Target->RemoveWorker(1);
        UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(5));
        s.Target->AddWorker(1);
        s.Target->UpdateLag(1, TDuration::Seconds(20));
        s.Target->InvalidateLag(1);
        s.Target->RemoveWorker(1);
        UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(5));
        s.Target->RemoveWorker(1);
        s.Target->RemoveWorker(2);
        UNIT_ASSERT(!s.Target->GetLag());
        UNIT_ASSERT(!s.Replication->GetLag());
        s.Replication->RemoveTarget(s.Target->GetId());
        UNIT_ASSERT(s.Replication->GetLag() == TDuration::Seconds(2));
    }

    Y_UNIT_TEST(RemoveTargetClearsReportedLag) {
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2),
            NKikimrReplication::TReplicationConfig(), "/Root/db");
        const auto base = replication->AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/Root/table", "/Root/replica"));
        const auto index = replication->AddTarget(TReplication::ETargetKind::IndexTable,
            std::make_shared<TTargetIndexTable::TIndexTableConfig>("/Root/table/by_value", "/Root/replica/by_value", false));
        const auto otherIndex = replication->AddTarget(TReplication::ETargetKind::IndexTable,
            std::make_shared<TTargetIndexTable::TIndexTableConfig>("/Root/table/other", "/Root/replica/other", false));
        replication->UpdateLag(base, TDuration::Seconds(1));
        replication->UpdateLag(index, TDuration::Seconds(20));
        replication->UpdateLag(otherIndex, TDuration::Seconds(20));
        UNIT_ASSERT(replication->GetLag());
        UNIT_ASSERT_VALUES_EQUAL(*replication->GetLag(), TDuration::Seconds(20));

        replication->RemoveTarget(index);
        UNIT_ASSERT(replication->GetLag());
        UNIT_ASSERT_VALUES_EQUAL(*replication->GetLag(), TDuration::Seconds(20));
        replication->RemoveTarget(otherIndex);
        UNIT_ASSERT(replication->GetLag());
        UNIT_ASSERT_VALUES_EQUAL(*replication->GetLag(), TDuration::Seconds(1));

        replication->UpdateLag(index, TDuration::Seconds(30));
        replication->RemoveTarget(index);
        UNIT_ASSERT(replication->GetLag());
        UNIT_ASSERT_VALUES_EQUAL(*replication->GetLag(), TDuration::Seconds(1));
        replication->RemoveTarget(base);
        UNIT_ASSERT(!replication->GetLag());
    }

    Y_UNIT_TEST(LateTargetDoesNotHideLag) {
        NKikimrReplication::TReplicationConfig config;
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), config, "/Root/db");
        const auto first = replication->AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/src/a", "/dst/a"));
        auto* target = replication->FindTarget(first);
        target->AddWorker(1);
        target->UpdateLag(1, TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(replication->GetLag().value_or(TDuration::Max()), TDuration::Seconds(3));

        const auto late = replication->AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/src/b", "/dst/b"));
        replication->MarkLateTarget(late);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetLag().value_or(TDuration::Max()), TDuration::Seconds(3));

        replication->FindTarget(late)->AddWorker(1);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetLag().value_or(TDuration::Max()), TDuration::Seconds(3));

        replication->FindTarget(late)->UpdateLag(1, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(replication->GetLag().value_or(TDuration::Max()), TDuration::Seconds(5));

        // Once reported, a silent worker makes the lag unknown again, as for any target.
        replication->FindTarget(late)->InvalidateLag(1);
        UNIT_ASSERT(!replication->GetLag());
    }

    Y_UNIT_TEST(RemoveTargetClearsPendingLag) {
        auto replication = MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2),
            NKikimrReplication::TReplicationConfig(), "/Root/db");
        const auto base = replication->AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/Root/table", "/Root/replica"));
        const auto index = replication->AddTarget(TReplication::ETargetKind::IndexTable,
            std::make_shared<TTargetIndexTable::TIndexTableConfig>("/Root/table/by_value", "/Root/replica/by_value", false));
        replication->UpdateLag(base, TDuration::Seconds(1));
        UNIT_ASSERT(!replication->GetLag());

        replication->RemoveTarget(index);
        UNIT_ASSERT(replication->GetLag());
        UNIT_ASSERT_VALUES_EQUAL(*replication->GetLag(), TDuration::Seconds(1));
        replication->UpdateLag(base, TDuration::Seconds(2));
        UNIT_ASSERT(replication->GetLag());
        UNIT_ASSERT_VALUES_EQUAL(*replication->GetLag(), TDuration::Seconds(2));
    }
}

}
