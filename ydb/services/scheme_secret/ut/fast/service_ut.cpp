#include <ydb/core/kqp/common/events/script_executions.h>
#include <ydb/services/scheme_secret/service.h>

#include <ydb/services/scheme_secret/ut/common/helpers.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/testlib/actors/block_events.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSecret {

using NKqp::TKikimrRunner;
using NKqp::TKikimrSettings;
using TDescriptionPromise = NThreading::TPromise<NKqp::TEvDescribeSecretsResponse::TDescription>;

Y_UNIT_TEST_SUITE(DescribeSchemaSecretsService) {
    Y_UNIT_TEST(DescriptionRequiresMatchingRevisions) {
        using TDescription = NKqp::TEvDescribeSecretsResponse::TDescription;
        const std::vector<TString> values = {"first", "second"};
        const TDescription legacy(values);
        UNIT_ASSERT_VALUES_EQUAL(legacy.Status, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(legacy.SecretValues, values);
        UNIT_ASSERT(!legacy.SecretRevisions);

        const std::vector<NKqp::TSecretRevision> incomplete = {{1, 2, 0}};
        UNIT_ASSERT_EXCEPTION(TDescription(values, incomplete), yexception);
        UNIT_ASSERT_EXCEPTION(TDescription(values, {}), yexception);
    }

    Y_UNIT_TEST(GetNewValue) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString secretName = "/Root/secret-name";
        TString secretValue = "secret-value";
        CreateSchemaSecret(secretName, secretValue, session);

        for (int i = 0; i < 3; ++i) {
            auto promise = ResolveSecret("/Root/secret-name", kikimr);
            AssertSecretValue(secretValue, promise);
        }
    }

    Y_UNIT_TEST(GetUpdatedValue) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString secretName = "/Root/secret-name";
        TString secretValue = "secret-value";
        CreateSchemaSecret(secretName, secretValue, session);

        auto promise = ResolveSecret("/Root/secret-name", kikimr);
        AssertSecretValue(secretValue, promise);

        for (int i = 0; i < 3; ++i) {
            TString newSecretValue = secretValue + "-" + ToString(i);
            AlterSchemaSecret(secretName, newSecretValue, session);

            auto promise = ResolveSecret("/Root/secret-name", kikimr);
            AssertSecretValue(newSecretValue, promise);
        }
    }

    Y_UNIT_TEST(RevisionIsCoherentWithValueIncludingEqualValueAlter) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString name = "/Root/revision-secret";
        CreateSchemaSecret(name, "first", session);
        const auto first = ResolveSecret(name, kikimr).GetFuture().GetValueSync();
        UNIT_ASSERT(first.SecretRevisions);
        UNIT_ASSERT_VALUES_EQUAL(first.SecretRevisions->size(), 1);
        const auto& firstRevision = first.SecretRevisions->front();
        UNIT_ASSERT(firstRevision.PathOwnerId && firstRevision.LocalPathId);
        UNIT_ASSERT_VALUES_EQUAL(firstRevision.Version, 0);
        ui64 previousVersion = firstRevision.Version;
        for (const auto& value : {TString("first"), TString("second")}) {
            AlterSchemaSecret(name, value, session);
            const auto next = ResolveSecret(name, kikimr).GetFuture().GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(next.SecretValues[0], value);
            UNIT_ASSERT(next.SecretRevisions);
            UNIT_ASSERT_VALUES_EQUAL(next.SecretRevisions->size(), 1);
            const auto& nextRevision = next.SecretRevisions->front();
            UNIT_ASSERT_VALUES_EQUAL(nextRevision.PathOwnerId, firstRevision.PathOwnerId);
            UNIT_ASSERT_VALUES_EQUAL(nextRevision.LocalPathId, firstRevision.LocalPathId);
            UNIT_ASSERT_GT(nextRevision.Version, previousVersion);
            previousVersion = nextRevision.Version;
        }
    }

    Y_UNIT_TEST(GetUnexistingValue) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto promise = ResolveSecret("/Root/secret-not-exist", kikimr);

        AssertBadRequest(promise, "<main>: Error: secret `/Root/secret-not-exist` not found\n");
    }

    Y_UNIT_TEST(GetDroppedValue) {
        class TTestSecretUpdateListener : public TDescribeSchemaSecretsService::ISecretUpdateListener {
        public:
            NThreading::TPromise<TString> DeletionPromise = NThreading::NewPromise<TString>();

        public:
            void HandleNotifyDelete(const TString& secretName) override {
                Y_ENSURE(!DeletionPromise.HasValue()); // only one call of HandleNotifyDelete is expected
                DeletionPromise.SetValue(secretName);
            }
        };

        TKikimrSettings settings;
        auto secretUpdateListener = MakeHolder<TTestSecretUpdateListener>();
        auto factory = std::make_shared<TTestDescribeSchemaSecretsServiceFactory>(
            secretUpdateListener.Get(),
            /* schemeCacheStatusGetter */ nullptr,
            /* schemeShardStatusGetter */ nullptr);
        settings.SetDescribeSchemaSecretsServiceFactory(factory);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString secretName = "/Root/secret-name";
        TString secretValue = "secret-value";
        CreateSchemaSecret(secretName, secretValue, session);

        auto promise = ResolveSecret("/Root/secret-name", kikimr);
        AssertSecretValue(secretValue, promise);

        DropSchemaSecret(secretName, session);
        UNIT_ASSERT_VALUES_EQUAL("/Root/secret-name", secretUpdateListener->DeletionPromise.GetFuture().GetValueSync());

        promise = ResolveSecret("/Root/secret-name", kikimr);
        AssertBadRequest(promise, "<main>: Error: secret `/Root/secret-name` not found\n");

        secretValue += "-updated";
        CreateSchemaSecret(secretName, secretValue, session);

        promise = ResolveSecret("/Root/secret-name", kikimr);
        AssertSecretValue(secretValue, promise);
    }

    Y_UNIT_TEST(GetInParallel) {
        static const int SECRETS_CNT = 5;
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // new values
        std::vector<std::pair<TString, TString>> secrets;
        for (int i = 0; i < SECRETS_CNT; ++i) {
            secrets.push_back({"/Root/secret-name-" + ToString(i), "secret-value-" + ToString(i)});
            CreateSchemaSecret(secrets.back().first, secrets.back().second, session);
        }
        std::vector<TDescriptionPromise> promises;
        for (const auto& [secretName, secretValue] : secrets) {
            promises.push_back(ResolveSecret(secretName, kikimr));
        }

        for (int i = 0; i < SECRETS_CNT; ++i) {
            AssertSecretValue(secrets[i].second, promises[i]);
        }

        // altered values
        promises.clear();
        for (int i = 0; i < SECRETS_CNT; ++i) {
            secrets[i].second += "-new";
            AlterSchemaSecret(secrets[i].first, secrets[i].second, session);
        }
        for (const auto& [secretName, secretValue] : secrets) {
            promises.push_back(ResolveSecret(secretName, kikimr));
        }

        for (int i = 0; i < SECRETS_CNT; ++i) {
            AssertSecretValue(secrets[i].second, promises[i]);
        }
    }

    Y_UNIT_TEST(GetSameValueMultipleTimes) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const TString secretName = "/Root/secret-name";
        const TString secretValue = "secret-value";
        CreateSchemaSecret(secretName, secretValue, session);

        auto promise = ResolveSecrets({secretName, secretName}, kikimr);
        AssertSecretValues({secretValue, secretValue}, promise);
    }

    Y_UNIT_TEST(FailWithoutGrants) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);

        const TString secretName = "/Root/secret-name";
        const TString secretValue = "secret-value";
        auto adminSession = kikimr.GetTableClient(NYdb::NTable::TClientSettings().AuthToken("root@builtin"))
            .CreateSession().GetValueSync().GetSession();

        CreateSchemaSecret(secretName, secretValue, adminSession);

        auto promise = ResolveSecret(secretName, kikimr, GetUserToken("root@builtin"));
        AssertSecretValue(secretValue, promise);

        const auto userToken = GetUserToken("user@builtin");
        { // assert no grants by default
            auto promise = ResolveSecret("/Root/secret-name", kikimr, userToken);
            AssertBadRequest(promise, "<main>: Error: secret `/Root/secret-name` not found\n");
        }

        // provide grants
        const auto grantResult = adminSession.ExecuteSchemeQuery(
            Sprintf("GRANT 'ydb.granular.select_row' ON `%s` TO `%s`;", secretName.data(), "user@builtin")
        ).GetValueSync();
        UNIT_ASSERT_C(grantResult.GetStatus() == NYdb::EStatus::SUCCESS, grantResult.GetIssues().ToString());

        { // assert grants are ok
            auto promise = ResolveSecret("/Root/secret-name", kikimr, userToken);
            AssertSecretValue(secretValue, promise);
        }

        // revoke grants
        const auto revokeResult = adminSession.ExecuteSchemeQuery(
            Sprintf("REVOKE 'ydb.granular.select_row' ON `%s` FROM `%s`;", secretName.data(), "user@builtin")
        ).GetValueSync();
        UNIT_ASSERT_C(revokeResult.GetStatus() == NYdb::EStatus::SUCCESS, grantResult.GetIssues().ToString());

        { // assert no grants after revoking
            auto promise = ResolveSecret("/Root/secret-name", kikimr, userToken);
            AssertBadRequest(promise, "<main>: Error: secret `/Root/secret-name` not found\n");
        }
    }

    Y_UNIT_TEST(GroupGrants) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);

        const TString secretName = "/Root/secret-name";
        const TString secretValue = "secret-value";
        auto adminSession = kikimr.GetTableClient(NYdb::NTable::TClientSettings().AuthToken("root@builtin"))
            .CreateSession().GetValueSync().GetSession();

        CreateSchemaSecret(secretName, secretValue, adminSession);

        auto promise = ResolveSecret(secretName, kikimr, GetUserToken("root@builtin"));
        AssertSecretValue(secretValue, promise);

        const auto userToken = GetUserToken("user@builtin", {"group"});
        { // assert no grants by default
            auto promise = ResolveSecret("/Root/secret-name", kikimr, userToken);
            AssertBadRequest(promise, "<main>: Error: secret `/Root/secret-name` not found\n");
        }

        const auto createGroupResult = adminSession.ExecuteSchemeQuery(
            Sprintf("CREATE GROUP `group` WITH USER `user@builtin`;")
        ).GetValueSync();
        UNIT_ASSERT_C(createGroupResult.GetStatus() == NYdb::EStatus::SUCCESS, createGroupResult.GetIssues().ToString());

        const auto grantResult = adminSession.ExecuteSchemeQuery(
            Sprintf("GRANT 'ydb.granular.select_row' ON `%s` TO `%s`;", secretName.data(), "group")
        ).GetValueSync();
        UNIT_ASSERT_C(grantResult.GetStatus() == NYdb::EStatus::SUCCESS, grantResult.GetIssues().ToString());

        { // assert group grants are ok
            auto promise = ResolveSecret("/Root/secret-name", kikimr, userToken);
            AssertSecretValue(secretValue, promise);
        }

        // revoke grants
        const auto revokeResult = adminSession.ExecuteSchemeQuery(
            Sprintf("REVOKE 'ydb.granular.select_row' ON `%s` FROM `%s`;", secretName.data(), "group")
        ).GetValueSync();
        UNIT_ASSERT_C(revokeResult.GetStatus() == NYdb::EStatus::SUCCESS, grantResult.GetIssues().ToString());

        { // assert no grants after revoking
            auto promise = ResolveSecret("/Root/secret-name", kikimr, userToken);
            AssertBadRequest(promise, "<main>: Error: secret `/Root/secret-name` not found\n");
        }
    }

    Y_UNIT_TEST(BatchRequest) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);

        const TString secretName1 = "/Root/secret-name-1";
        const TString secretValue1 = "secret-value-1";
        const TString secretName2 = "/Root/secret-name-2";
        const TString secretValue2 = "secret-value-2";
        const TString secretName3 = "/Root/secret-name-3";
        const TString secretValue3 = "secret-value-3";

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        CreateSchemaSecret(secretName1, secretValue1, session);
        CreateSchemaSecret(secretName2, secretValue2, session);
        CreateSchemaSecret(secretName3, secretValue3, session);

        { // nothing from cache
            auto promise = ResolveSecrets({secretName1, secretName2}, kikimr);
            AssertSecretValues({secretValue1, secretValue2}, promise);
        }

        { // something from cache
            auto promise = ResolveSecrets({secretName2, secretName3}, kikimr);
            AssertSecretValues({secretValue2, secretValue3}, promise);
        }

        { // all from cache
            auto promise = ResolveSecrets({secretName1, secretName2, secretName3}, kikimr);
            AssertSecretValues({secretValue1, secretValue2, secretValue3}, promise);
        }
    }

    Y_UNIT_TEST_TWIN(WeakDeleteDuringBatch, WithRetries) {
        TKikimrSettings settings;
        settings.SetUseRealThreads(false).SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableSchemaSecrets(true);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        TActorId service = runtime.GetLocalServiceId(MakeDescribeSchemaSecretServiceId(runtime.GetNodeId(0)));
        runtime.EnableScheduleForActor(service);

        TString first = "/Root/secret-a";
        TString second = "/Root/secret-b";
        auto session = kikimr.RunCall([&] {
            auto dbSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            CreateSchemaSecret(first, "old", dbSession);
            CreateSchemaSecret(second, "other", dbSession);
            return dbSession;
        });

        TActorId subscriber;
        auto updates = runtime.AddObserver<TSchemeBoardEvents::TEvNotifyUpdate>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == service && ev->Get()->Path == first) {
                subscriber = ev->Sender;
            }
        });
        auto initial = runtime.WaitFuture(ResolveSecret(first, kikimr).GetFuture());
        UNIT_ASSERT_VALUES_EQUAL(initial.Status, Ydb::StatusIds::SUCCESS);
        runtime.WaitFor("first secret subscription", [&] { return bool(subscriber); }, TDuration::Seconds(10));
        updates.Remove();

        using TDescribeResult = NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult;
        NActors::TBlockEvents<TDescribeResult> blocked(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == service && ev->Get()->GetRecord().GetPath() == second;
        });
        TDescribeSecretSettings request;
        request.RetryPolicy = WithRetries ? ERetryPolicy::ShortRetries : ERetryPolicy::NoRetries;
        auto batch = ResolveSecrets({first, second, first}, kikimr, nullptr, request);
        runtime.WaitFor("second secret response", [&] { return !blocked.empty(); }, TDuration::Seconds(10));

        runtime.Send(new IEventHandle(service, subscriber, new TSchemeBoardEvents::TEvNotifyDelete(first, false)));
        if (WithRetries) {
            kikimr.RunCall([&] { AlterSchemaSecret(first, "new", session); });
            UNIT_ASSERT(runtime.FindActor(subscriber));
        } else {
            NActors::TBlockEvents<TDescribeResult> oldValue(runtime, [&](const auto& ev) {
                return ev->GetRecipientRewrite() == service && ev->Get()->GetRecord().GetPath() == first;
            });
            auto pending = ResolveSecret(first, kikimr, nullptr, request);
            runtime.WaitFor("old secret response", [&] { return !oldValue.empty(); }, TDuration::Seconds(10));
            oldValue.Stop();
            kikimr.RunCall([&] { DropSchemaSecret(first, session); });
            runtime.WaitFor("confirmed deletion", [&] { return !runtime.FindActor(subscriber); }, TDuration::Seconds(10));
            kikimr.RunCall([&] { CreateSchemaSecret(first, "new", session); });
            auto reloaded = runtime.WaitFuture(ResolveSecret(first, kikimr).GetFuture());
            UNIT_ASSERT_VALUES_EQUAL(reloaded.Status, Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(reloaded.SecretValues.at(0), "new");
            oldValue.Unblock();
            auto stale = runtime.WaitFuture(pending.GetFuture(), TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(stale.Status, Ydb::StatusIds::UNAVAILABLE);
            UNIT_ASSERT(stale.SecretValues.empty());
        }
        blocked.Stop().Unblock();

        auto result = runtime.WaitFuture(batch.GetFuture(), TDuration::Seconds(15));
        if (WithRetries) {
            UNIT_ASSERT_VALUES_EQUAL(result.Status, Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(result.SecretValues.at(0), "new");
            UNIT_ASSERT_VALUES_EQUAL(result.SecretValues.at(1), "other");
            UNIT_ASSERT_VALUES_EQUAL(result.SecretValues.at(2), "new");
        } else {
            UNIT_ASSERT_VALUES_EQUAL(result.Status, Ydb::StatusIds::UNAVAILABLE);
            UNIT_ASSERT(result.SecretValues.empty());
        }
    }

    Y_UNIT_TEST(BigBatchRequest) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);

        TVector<TString> names;
        TVector<TString> values;
        for (int i = 0; i < 10; ++i) {
            names.push_back("/Root/secret-name-" + ToString(i));
            values.push_back("secret-value-" + ToString(i));
        }

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        for (size_t i = 0; i < names.size(); ++i) {
            CreateSchemaSecret(names[i], values[i], session);
        }

        { // nothing from cache
            const auto SecretsToResolveCnt = names.size() / 2;
            auto promise = ResolveSecrets({names.begin(), names.begin() + SecretsToResolveCnt}, kikimr);
            AssertSecretValues({values.begin(), values.begin() + SecretsToResolveCnt}, promise);
        }

        { // something from cache
            auto promise = ResolveSecrets(names, kikimr);
            AssertSecretValues(values, promise);
        }
    }

    Y_UNIT_TEST(EmptyBatch) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);

        auto promise = ResolveSecrets(TVector<TString>{}, kikimr);
        AssertBadRequest(promise, "<main>: Error: empty secret names list\n");
    }

    Y_UNIT_TEST(MixedGrantsInBatch) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);

        auto adminSession = kikimr.GetTableClient(NYdb::NTable::TClientSettings().AuthToken("root@builtin"))
            .CreateSession().GetValueSync().GetSession();

        TVector<TString> names;
        TVector<TString> values;
        for (int i = 0; i < 2; ++i) {
            names.push_back("/Root/secret-name-" + ToString(i));
            values.push_back("secret-value-" + ToString(i));
            CreateSchemaSecret(names.back(), values.back(), adminSession);
        }

        auto grantResult = adminSession.ExecuteSchemeQuery(
            Sprintf("GRANT 'ydb.granular.select_row' ON `%s` TO `%s`;", names[0].data(), "user@builtin")
        ).GetValueSync();
        UNIT_ASSERT_C(grantResult.GetStatus() == NYdb::EStatus::SUCCESS, grantResult.GetIssues().ToString());

        auto userToken = GetUserToken("user@builtin");
        { // user has grants for names[0], has no grants for names[1]
            auto promise = ResolveSecrets({names[0], names[1]}, kikimr, userToken);
            AssertBadRequest(promise, "<main>: Error: secret `/Root/secret-name-1` not found\n");
        }

        grantResult = adminSession.ExecuteSchemeQuery(
            Sprintf("GRANT 'ydb.granular.select_row' ON `%s` TO `%s`;", names[1].data(), "user@builtin")
        ).GetValueSync();
        UNIT_ASSERT_C(grantResult.GetStatus() == NYdb::EStatus::SUCCESS, grantResult.GetIssues().ToString());

        { // user has grants for all names[0]
            auto promise = ResolveSecrets({names[0], names[1]}, kikimr, userToken);
            AssertSecretValues(values, promise);
        }
    }

    Y_UNIT_TEST(SchemeCacheRetryErrors) {
        TKikimrSettings settings;
        auto schemeCacheStatusGetter = MakeHolder<TTestSchemeCacheStatusGetter>(
            TTestSchemeCacheStatusGetter::EFailProbability::OneTenth);
        auto factory = std::make_shared<TTestDescribeSchemaSecretsServiceFactory>(
            /* secretUpdateListener */ nullptr,
            schemeCacheStatusGetter.Get(),
            /* schemeShardStatusGetter */ nullptr);
        settings.SetDescribeSchemaSecretsServiceFactory(factory);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        static const auto SECRETS_CNT = 20;
        std::vector<std::pair<TString, TString>> secrets;
        for (int i = 0; i < SECRETS_CNT; ++i) {
            secrets.push_back({"/Root/secret-name-" + ToString(i), "secret-value-" + ToString(i)});
            CreateSchemaSecret(secrets.back().first, secrets.back().second, session);
        }
        std::vector<TDescriptionPromise> promises;
        for (const auto& [secretName, secretValue] : secrets) {
            promises.push_back(ResolveSecret(secretName, kikimr));
        }

        for (int i = 0; i < SECRETS_CNT; ++i) {
            AssertSecretValue(secrets[i].second, promises[i]);
        }
    }

    Y_UNIT_TEST(SchemeCacheMultipleNotRetryableErrors) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const TString secretName1 = "/Root/s1";
        const TString secretName2 = "/Root/s2";
        const TString secretName3 = "/Root/s3";
        CreateSchemaSecret(secretName2, /* secretValue */ "", session);
        auto promise = ResolveSecrets({secretName1, secretName2, secretName3}, kikimr);

        AssertBadRequest(promise, "<main>: Error: secrets `/Root/s1`, `/Root/s3` not found\n");
    }

    Y_UNIT_TEST(SchemeShardRetrySingleSecret) {
        TKikimrSettings settings;
        auto schemeShardStatusGetter = MakeHolder<TTestSchemeShardStatusGetter>(
            /* statusOverwriteRemainingCount */ 2,
            NKikimrScheme::EStatus::StatusNotAvailable);
        auto factory = std::make_shared<TTestDescribeSchemaSecretsServiceFactory>(
            /* secretUpdateListener */ nullptr,
            /* schemeCacheStatusGetter */ nullptr,
            schemeShardStatusGetter.Get());
        settings.SetDescribeSchemaSecretsServiceFactory(factory);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const TString secretName = "/Root/secret-name";
        const TString secretValue = "secret-value";
        CreateSchemaSecret(secretName, secretValue, session);

        TDescribeSecretSettings describeSettings;
        auto promise = ResolveSecret(secretName, kikimr, /* userToken */ nullptr, std::move(describeSettings));
        AssertSecretValue(secretValue, promise);
    }

    Y_UNIT_TEST(SchemeShardRetryWithDefaultPolicy) {
        TKikimrSettings settings;
        auto schemeShardStatusGetter = MakeHolder<TTestSchemeShardStatusGetter>(
            /* statusOverwriteRemainingCount */ 1,
            NKikimrScheme::EStatus::StatusNotAvailable);
        auto factory = std::make_shared<TTestDescribeSchemaSecretsServiceFactory>(
            /* secretUpdateListener */ nullptr,
            /* schemeCacheStatusGetter */ nullptr,
            schemeShardStatusGetter.Get());
        settings.SetDescribeSchemaSecretsServiceFactory(factory);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const TString secretName = "/Root/secret-name";
        const TString secretValue = "secret-value";
        CreateSchemaSecret(secretName, secretValue, session);

        auto promise = ResolveSecret(secretName, kikimr, /* userToken */ nullptr, /* settings */ {});
        AssertSecretValue(secretValue, promise);
    }

    Y_UNIT_TEST(SchemeCacheAndSchemeShardRetryErrors) {
        TKikimrSettings settings;
        auto schemeCacheStatusGetter = MakeHolder<TTestSchemeCacheStatusGetter>(
            TTestSchemeCacheStatusGetter::EFailProbability::OneTenth);
        auto schemeShardStatusGetter = MakeHolder<TTestSchemeShardStatusGetter>(
            /* statusOverwriteRemainingCount */ 1,
            NKikimrScheme::EStatus::StatusNotAvailable);
        auto factory = std::make_shared<TTestDescribeSchemaSecretsServiceFactory>(
            /* secretUpdateListener */ nullptr,
            schemeCacheStatusGetter.Get(),
            schemeShardStatusGetter.Get());
        settings.SetDescribeSchemaSecretsServiceFactory(factory);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const TVector<TString> secretNames = {"/Root/secret-name-0", "/Root/secret-name-1"};
        const TVector<TString> secretValues = {"secret-value-0", "secret-value-1"};
        for (size_t i = 0; i < secretNames.size(); ++i) {
            CreateSchemaSecret(secretNames[i], secretValues[i], session);
        }

        auto promise = ResolveSecrets(secretNames, kikimr, /* userToken */ nullptr, TDescribeSecretSettings{});
        AssertSecretValues(secretValues, promise);
    }

    Y_UNIT_TEST(SchemeShardRetryManySecrets) {
        TKikimrSettings settings;
        static const auto SECRETS_CNT = 20;
        static const auto FAILS_BUDGET_PER_SECRET = 2;
        auto schemeShardStatusGetter = MakeHolder<TTestSchemeShardStatusGetter>(
            /* statusOverwriteRemainingCount */ SECRETS_CNT * FAILS_BUDGET_PER_SECRET,
            NKikimrScheme::EStatus::StatusNotAvailable);
        auto factory = std::make_shared<TTestDescribeSchemaSecretsServiceFactory>(
            /* secretUpdateListener */ nullptr,
            /* schemeCacheStatusGetter */ nullptr,
            schemeShardStatusGetter.Get());
        settings.SetDescribeSchemaSecretsServiceFactory(factory);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TVector<TString> secretNames;
        TVector<TString> secretValues;
        secretNames.reserve(SECRETS_CNT);
        secretValues.reserve(SECRETS_CNT);
        for (int i = 0; i < SECRETS_CNT; ++i) {
            secretNames.push_back("/Root/secret-name-" + ToString(i));
            secretValues.push_back("secret-value-" + ToString(i));
            CreateSchemaSecret(secretNames.back(), secretValues.back(), session);
        }

        auto promise = ResolveSecrets(secretNames, kikimr, /* userToken */ nullptr, TDescribeSecretSettings{});
        AssertSecretValues(secretValues, promise);
    }

    Y_UNIT_TEST(SchemeShardRetryManySecretsPartialFailures) {
        TKikimrSettings settings;
        static const auto SECRETS_CNT = 20;
        auto schemeShardStatusGetter = MakeHolder<TTestSchemeShardStatusGetter>(
            /* statusOverwriteRemainingCount */ SECRETS_CNT / 2,
            NKikimrScheme::EStatus::StatusNotAvailable);
        auto factory = std::make_shared<TTestDescribeSchemaSecretsServiceFactory>(
            /* secretUpdateListener */ nullptr,
            /* schemeCacheStatusGetter */ nullptr,
            schemeShardStatusGetter.Get());
        settings.SetDescribeSchemaSecretsServiceFactory(factory);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TVector<TString> secretNames;
        TVector<TString> secretValues;
        secretNames.reserve(SECRETS_CNT);
        secretValues.reserve(SECRETS_CNT);
        for (int i = 0; i < SECRETS_CNT; ++i) {
            secretNames.push_back("/Root/secret-name-" + ToString(i));
            secretValues.push_back("secret-value-" + ToString(i));
            CreateSchemaSecret(secretNames.back(), secretValues.back(), session);
        }

        auto promise = ResolveSecrets(secretNames, kikimr, /* userToken */ nullptr, TDescribeSecretSettings{});
        AssertSecretValues(secretValues, promise);
    }

    Y_UNIT_TEST(SchemeShardNonRetryableErrorWithLongRetryPolicy) {
        // We expect that RetryPolicy will not be applied,
        // since the SchemeShard error is not retryable
        TKikimrSettings settings;
        auto schemeShardStatusGetter = MakeHolder<TTestSchemeShardStatusGetter>(
            /* statusOverwriteRemainingCount */ 100,
            NKikimrScheme::EStatus::StatusPathDoesNotExist);
        auto factory = std::make_shared<TTestDescribeSchemaSecretsServiceFactory>(
            /* secretUpdateListener */ nullptr,
            /* schemeCacheStatusGetter */ nullptr,
            schemeShardStatusGetter.Get());
        settings.SetDescribeSchemaSecretsServiceFactory(factory);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const TString secretName = "/Root/secret-name";
        CreateSchemaSecret(secretName, "secret-value", session);

        TDescribeSecretSettings describeSettings;
        describeSettings.RetryPolicy = ERetryPolicy::LongRetries;
        auto promise = ResolveSecret(secretName, kikimr, /* userToken */ nullptr, describeSettings);
        AssertBadRequest(promise, "<main>: Error: Secret `/Root/secret-name` not found\n");
    }

    Y_UNIT_TEST(SchemeShardNotAvailableWithExplicitNoRetryPolicy) {
        TKikimrSettings settings;
        auto schemeShardStatusGetter = MakeHolder<TTestSchemeShardStatusGetter>(
            /* statusOverwriteRemainingCount */ 1,
            NKikimrScheme::EStatus::StatusNotAvailable);
        auto factory = std::make_shared<TTestDescribeSchemaSecretsServiceFactory>(
            /* secretUpdateListener */ nullptr,
            /* schemeCacheStatusGetter */ nullptr,
            schemeShardStatusGetter.Get());
        settings.SetDescribeSchemaSecretsServiceFactory(factory);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const TString secretName = "/Root/secret-name";
        CreateSchemaSecret(secretName, "secret-value", session);

        TDescribeSecretSettings describeSettings;
        describeSettings.RetryPolicy = ERetryPolicy::NoRetries;
        auto promise = ResolveSecret(secretName, kikimr, /* userToken */ nullptr, describeSettings);
        AssertBadRequest(
            promise,
            "<main>: Error: Schemeshard is not available for secret `/Root/secret-name`\n",
            Ydb::StatusIds::UNAVAILABLE);
    }

}

} // NKikimr::NSecret
