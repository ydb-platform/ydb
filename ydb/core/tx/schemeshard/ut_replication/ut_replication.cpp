#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/replication/controller/public_events.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/ydb_convert/replication_description.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/lib/ydb_cli/dump/util/replication_utils.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>

#include <yql/essentials/public/udf/udf_data_type.h>

using namespace NSchemeShardUT_Private;

Y_UNIT_TEST_SUITE(TReplicationTests) {
    static TString DefaultScheme(const TString& name) {
        return Sprintf(R"(
            Name: "%s"
            Config {
              SrcConnectionParams {
                StaticCredentials {
                  User: "user"
                  Password: "pwd"
                }
              }
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
            }
        )", name.c_str());
    }

    void SetupLogging(TTestActorRuntimeBase& runtime) {
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NActors::NLog::PRI_TRACE);
    }

    ui64 ExtractControllerId(const NKikimrSchemeOp::TPathDescription& desc) {
        UNIT_ASSERT(desc.HasReplicationDescription());
        const auto& r = desc.GetReplicationDescription();
        UNIT_ASSERT(r.HasControllerId());
        return r.GetControllerId();
    }

    Y_UNIT_TEST(Create) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathExist,
            NLs::ReplicationState(NKikimrReplication::TReplicationState::kStandBy),
        });
    }

    TString AvailabilityScheme(const TString& name, const TString& period) {
        auto scheme = DefaultScheme(name);
        scheme.insert(scheme.find("Config {") + TStringBuf("Config {").size(),
            TStringBuilder() << " AvailabilityPeriod { " << period << " } ");
        return scheme;
    }

    Y_UNIT_TEST(AvailabilityPeriodCreateAndReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;
        const TVector<TString> periods = {"", "Unlimited {}", "Duration { seconds: 10 nanos: 1 }", "Duration { nanos: 1 }"};
        for (ui32 i = 0; i < periods.size(); ++i) {
            const auto name = TStringBuilder() << "Replication" << i;
            TestCreateReplication(runtime, ++txId, "/MyRoot",
                i == 0 ? DefaultScheme(name) : AvailabilityScheme(name, periods[i]));
            env.TestWaitNotification(runtime, txId);
        }

        const auto check = [&] {
            for (ui32 i = 0; i < periods.size(); ++i) {
                const auto desc = DescribePath(runtime, TStringBuilder() << "/MyRoot/Replication" << i);
                const auto& path = desc.GetPathDescription();
                const auto& period = path.GetReplicationDescription().GetConfig().GetAvailabilityPeriod();
                UNIT_ASSERT_VALUES_EQUAL(period.HasUnlimited(), i < 2);
                if (i >= 2) {
                    UNIT_ASSERT(period.HasDuration());
                    UNIT_ASSERT_VALUES_EQUAL(period.GetDuration().seconds(), i == 2 ? 10 : 0);
                    UNIT_ASSERT_VALUES_EQUAL(period.GetDuration().nanos(), 1000000);
                }
                using namespace NKikimr::NReplication;
                const auto edge = runtime.AllocateEdgeActor();
                auto request = MakeHolder<TEvController::TEvDescribeReplication>();
                request->Record.MutablePathId()->SetOwnerId(path.GetSelf().GetSchemeshardId());
                request->Record.MutablePathId()->SetLocalId(path.GetSelf().GetPathId());
                runtime.SendToPipe(ExtractControllerId(path), edge, request.Release());
                const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(edge);
                UNIT_ASSERT(result->Get()->Record.HasAvailabilityPeriod());
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetAvailabilityPeriod().SerializeAsString(), period.SerializeAsString());
            }
        };
        check();
        for (ui32 i = 0; i < periods.size(); ++i) {
            const TString name = TStringBuilder() << "Replication" << i;
            TestAlterReplication(runtime, ++txId, "/MyRoot",
                Sprintf(R"(Name: "%s" State { Paused {} })", name.c_str()));
            env.TestWaitNotification(runtime, txId);
            TestAlterReplication(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s"
                Config { SrcConnectionParams { StaticCredentials { Password: "new-password" } } }
            )", name.c_str()));
            env.TestWaitNotification(runtime, txId);
        }
        check();
        // Both tablets must reload the persisted, normalized policy.
        TVector<ui64> controllers;
        for (ui32 i = 0; i < periods.size(); ++i) {
            controllers.push_back(ExtractControllerId(DescribePath(runtime,
                TStringBuilder() << "/MyRoot/Replication" << i).GetPathDescription()));
        }
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        for (const auto id : controllers) {
            RebootTablet(runtime, id, runtime.AllocateEdgeActor());
        }
        check();
    }

    Y_UNIT_TEST_FLAG(AvailabilityPeriodLegacyControllerConfig, CustomDefault) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        if (CustomDefault) {
            runtime.GetAppData().ReplicationConfig.SetConsumerAvailabilityPeriodSeconds(7201);
        }
        const auto seconds = runtime.GetAppData().ReplicationConfig.GetConsumerAvailabilityPeriodSeconds();
        using namespace NKikimr::NReplication;
        auto observer = runtime.AddObserver<TEvController::TEvCreateReplication>([](const auto& ev) {
            ev->Get()->Record.MutableConfig()->ClearAvailabilityPeriod();
        });
        TestCreateReplication(runtime, 101, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, 101);
        observer.Remove();
        const auto desc = DescribePath(runtime, "/MyRoot/Replication");
        const auto& path = desc.GetPathDescription();
        const auto controller = ExtractControllerId(path);
        const auto check = [&] {
            const auto edge = runtime.AllocateEdgeActor();
            auto request = MakeHolder<TEvController::TEvDescribeReplication>();
            request->Record.MutablePathId()->SetOwnerId(path.GetSelf().GetSchemeshardId());
            request->Record.MutablePathId()->SetLocalId(path.GetSelf().GetPathId());
            runtime.SendToPipe(controller, edge, request.Release());
            const auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(edge);
            UNIT_ASSERT(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
            const auto& record = result->Get()->Record;
            UNIT_ASSERT(record.HasAvailabilityPeriod());
            UNIT_ASSERT(record.GetAvailabilityPeriod().HasDuration());
            UNIT_ASSERT_VALUES_EQUAL(record.GetAvailabilityPeriod().GetDuration().seconds(), seconds);

            Ydb::Replication::DescribeReplicationResult proto;
            FillReplicationDescription(proto, record);
            const NYdb::NReplication::TReplicationDescription description(proto);
            UNIT_ASSERT(description.GetAvailabilityPeriodKind() ==
                NYdb::NReplication::TReplicationDescription::EAvailabilityPeriodKind::Finite);
            UNIT_ASSERT_VALUES_EQUAL(*description.GetAvailabilityPeriod(), TDuration::Seconds(seconds));
            const auto query = NYdb::NDump::BuildCreateReplicationQuery("/MyRoot", "/MyRoot", "Replication", description);
            UNIT_ASSERT_STRING_CONTAINS(query, TStringBuilder() << "AVAILABILITY_PERIOD = Interval('PT" << seconds << "S')");

            const auto stored = ReadSystemTable(runtime, controller, "Replications", {"Id"}, {"Config"});
            const auto& rows = stored.GetValue().GetStruct(0).GetOptional().GetStruct(0);
            UNIT_ASSERT_VALUES_EQUAL(rows.ListSize(), 1);
            NKikimrReplication::TReplicationConfig config;
            UNIT_ASSERT(config.ParseFromString(rows.GetList(0).GetStruct(0).GetOptional().GetBytes()));
            UNIT_ASSERT(!config.HasAvailabilityPeriod());
        };
        check();
        RebootTablet(runtime, controller, runtime.AllocateEdgeActor());
        check();
    }

    Y_UNIT_TEST(AvailabilityPeriodInvalidCreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;
        for (const TString period : {"", "Duration {}", "Duration { seconds: -1 }", "Duration { nanos: -1 }",
                "Duration { seconds: 1 nanos: -1 }", "Duration { nanos: 1000000000 }",
                "Duration { seconds: 315576000000 nanos: 999999999 }", "Duration { seconds: 315576000001 }", "Duration { seconds: 9223372036854775807 }"})
        {
            TestCreateReplication(runtime, ++txId, "/MyRoot", AvailabilityScheme("Replication", period),
                {NKikimrScheme::StatusInvalidParameter});
            env.TestWaitNotification(runtime, txId);
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathNotExist});
        }
        // Failed validation must not reserve the name or leave a partial object.
        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AvailabilityPeriodSqlIntervalBoundary) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;
        const auto lastValid = TDuration::MilliSeconds((NYql::NUdf::MAX_TIMESTAMP - 1) / 1000);
        const auto scheme = [&](const TString& name, TDuration value) {
            return AvailabilityScheme(name, TStringBuilder() << "Duration { seconds: " << value.Seconds()
                << " nanos: " << value.NanoSecondsOfSecond() << " }");
        };

        for (const auto value : {lastValid - TDuration::MicroSeconds(1), lastValid}) {
            const TString name = TStringBuilder() << "Valid" << txId;
            TestCreateReplication(runtime, ++txId, "/MyRoot", scheme(name, value));
            env.TestWaitNotification(runtime, txId);
            const auto desc = DescribePath(runtime, "/MyRoot/" + name);
            const auto& duration = desc.GetPathDescription().GetReplicationDescription()
                .GetConfig().GetAvailabilityPeriod().GetDuration();
            UNIT_ASSERT_VALUES_EQUAL(duration.seconds(), lastValid.Seconds());
            UNIT_ASSERT_VALUES_EQUAL(duration.nanos(), lastValid.NanoSecondsOfSecond());
        }

        for (const auto value : {lastValid + TDuration::MicroSeconds(1),
                TDuration::MicroSeconds(NYql::NUdf::MAX_TIMESTAMP), lastValid + TDuration::Days(1)})
        {
            TestCreateReplication(runtime, ++txId, "/MyRoot", scheme("Replication", value),
                {NKikimrScheme::StatusInvalidParameter});
            env.TestWaitNotification(runtime, txId);
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathNotExist});
        }

        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AvailabilityPeriodCreateOnly) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;
        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, txId);
        TestAlterReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            State { Paused {} }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            Config { AvailabilityPeriod { Duration { seconds: 10 } } }
        )", {NKikimrScheme::StatusInvalidParameter});
        env.TestWaitNotification(runtime, txId);
        const auto desc = DescribePath(runtime, "/MyRoot/Replication");
        UNIT_ASSERT(desc.GetPathDescription().GetReplicationDescription().GetConfig().GetAvailabilityPeriod().HasUnlimited());
    }

    Y_UNIT_TEST(CreateWithoutInitialScan) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        runtime.GetAppData().ReplicationConfig.SetInitialScan(false);
        ui64 txId = 100;

        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathExist,
            NLs::ReplicationState(NKikimrReplication::TReplicationState::kPaused),
        });

        TestAlterReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            State { StandBy {} }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(Disabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true).EnableReplication(false));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"),
            {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathNotExist,
        });
    }

    static TString BootstrapScheme(const TString& name, const TString& bootstrap,
            const TString& storage, const TString& extra = {})
    {
        auto scheme = DefaultScheme(name);
        TStringBuilder fields;
        fields << " Bootstrap: " << bootstrap << ' ' << extra << ' ';
        if (storage) {
            fields << " BootstrapStorage { " << storage << " } ";
        }
        scheme.insert(scheme.find("Config {") + TStringBuf("Config {").size(), fields);
        return scheme;
    }

    static constexpr TStringBuf EdsStorage = R"(ExternalDataSource { Path: "/MyRoot/Storage" })";

    static void CreateStorage(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId,
            const TString& name = "Storage", const TString& auth = R"(Aws {
                AwsAccessKeyIdSecretName: "id" AwsSecretAccessKeySecretName: "secret" AwsRegion: "ru-central1" })",
            const TString& sourceType = "ObjectStorage")
    {
        TestCreateExternalDataSource(runtime, ++txId, "/MyRoot", Sprintf(R"(
            Name: "%s"
            SourceType: "%s"
            Location: "http://localhost:1/bucket"
            Auth { %s }
        )", name.c_str(), sourceType.c_str(), auth.c_str()));
        env.TestWaitNotification(runtime, txId);
    }

    static TTestEnvOptions BootstrapEnvOptions() {
        return TTestEnvOptions()
            .InitYdbDriver(true)
            .RunFakeConfigDispatcher(true)
            .EnableAsyncReplicationBootstrap(true);
    }

    Y_UNIT_TEST(BootstrapAutoImportRequiresFeatureFlag) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot",
            BootstrapScheme("Replication", "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)),
            {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathNotExist,
        });
    }

    Y_UNIT_TEST(BootstrapStorageOnlyWithAutoImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);

        // Unreachable from SQL, but a direct ModifyScheme must refuse them too.
        for (const auto* mode : {"BOOTSTRAP_MODE_SCAN", "BOOTSTRAP_MODE_IMPORT"}) {
            TestCreateReplication(runtime, ++txId, "/MyRoot",
                BootstrapScheme("Replication", mode, TString(EdsStorage)),
                {{NKikimrScheme::StatusInvalidParameter, "only supported with BOOTSTRAP = 'AUTO_IMPORT'"}});
            env.TestWaitNotification(runtime, txId);
        }

        // And the mode means nothing without a locator.
        TestCreateReplication(runtime, ++txId, "/MyRoot",
            BootstrapScheme("Replication", "BOOTSTRAP_MODE_AUTO_IMPORT", {}),
            {{NKikimrScheme::StatusInvalidParameter, "requires BOOTSTRAP_STORAGE"}});
        env.TestWaitNotification(runtime, txId);

        // A locator has to name something.
        TestCreateReplication(runtime, ++txId, "/MyRoot",
            BootstrapScheme("Replication", "BOOTSTRAP_MODE_AUTO_IMPORT", R"(Prefix: "seed")"),
            {{NKikimrScheme::StatusInvalidParameter, "must name an external data source"}});
        env.TestWaitNotification(runtime, txId);

        // AUTO_IMPORT takes no initial scan, so an explicit one contradicts it.
        TestCreateReplication(runtime, ++txId, "/MyRoot",
            BootstrapScheme("Replication", "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage),
                "InitialScan: true"),
            {{NKikimrScheme::StatusInvalidParameter, "BOOTSTRAP and INITIAL_SCAN contradict each other"}});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathNotExist,
        });

        // A well-formed AUTO_IMPORT is accepted and left Paused for the controller to bootstrap.
        TestCreateReplication(runtime, ++txId, "/MyRoot",
            BootstrapScheme("Replication", "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathExist,
            NLs::ReplicationState(NKikimrReplication::TReplicationState::kPaused),
        });
    }

    Y_UNIT_TEST(BootstrapStorageWithoutBootstrapMode) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .InitYdbDriver(true)
            .EnableAsyncReplicationBootstrap(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        auto scheme = DefaultScheme("Replication");
        scheme.insert(scheme.find("Config {") + TStringBuf("Config {").size(),
            TStringBuilder() << " BootstrapStorage { " << EdsStorage << " } ");

        TestCreateReplication(runtime, ++txId, "/MyRoot", scheme,
            {{NKikimrScheme::StatusInvalidParameter, "only supported with BOOTSTRAP = 'AUTO_IMPORT'"}});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathNotExist,
        });
    }

    Y_UNIT_TEST(BootstrapPrefixIsNormalized) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);

        // The export normalizes item prefixes; the controller must look where the export wrote.
        TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage) + R"( Prefix: "/seed//nested/")"));
        env.TestWaitNotification(runtime, txId);

        const auto describe = DescribePath(runtime, "/MyRoot/Replication");
        UNIT_ASSERT_VALUES_EQUAL(describe.GetPathDescription().GetReplicationDescription().GetConfig()
            .GetBootstrapStorage().GetPrefix(), "seed/nested");
    }

    Y_UNIT_TEST(BootstrapPrefixRejectsUnsafe) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);

        for (const TString& prefix : TVector<TString>{"a/../b", "..", "a\\001b", "///", TString(1025, 'a')}) {
            TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
                "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage) + " Prefix: \"" + prefix + "\""),
                {{NKikimrScheme::StatusInvalidParameter, "BOOTSTRAP_PREFIX"}});
            env.TestWaitNotification(runtime, txId);
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathNotExist,
        });
    }

    // Checked at CREATE, so a mistake is reported to the caller rather than later on the replication.
    Y_UNIT_TEST(BootstrapStorageMustBeAwsObjectStorage) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId, "NoAuth", "None {}");
        CreateStorage(runtime, env, txId, "Postgres",
            R"(Basic { Login: "login" PasswordSecretName: "password" } }
            Properties {
                Properties { key: "mdb_cluster_id" value: "id" }
                Properties { key: "database_name" value: "postgres" })", "PostgreSQL");

        const auto create = [&](const TString& path, NKikimrScheme::EStatus status, const TString& reason) {
            TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
                "BOOTSTRAP_MODE_AUTO_IMPORT", Sprintf(R"(ExternalDataSource { Path: "%s" })", path.c_str())),
                {{status, reason}});
            env.TestWaitNotification(runtime, txId);
        };
        create("/MyRoot/Missing", NKikimrScheme::StatusPathDoesNotExist, "BOOTSTRAP_STORAGE");
        create("/MyRoot", NKikimrScheme::StatusNameConflict, "path is not a external data source");
        create("/MyRoot/NoAuth", NKikimrScheme::StatusInvalidParameter, "AUTH_METHOD = 'AWS'");
        create("/MyRoot/Postgres", NKikimrScheme::StatusInvalidParameter, "of type ObjectStorage");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathNotExist,
        });
    }

    // The replication pins its storage: referenced against DROP, and its location recorded at CREATE.
    Y_UNIT_TEST(BootstrapStorageIsReferencedAndPinned) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);

        TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)));
        env.TestWaitNotification(runtime, txId);

        const auto storagePathId = DescribePath(runtime, "/MyRoot/Storage").GetPathDescription().GetSelf().GetPathId();
        const auto eds = DescribePath(runtime, "/MyRoot/Replication").GetPathDescription()
            .GetReplicationDescription().GetConfig().GetBootstrapStorage().GetExternalDataSource();
        UNIT_ASSERT_VALUES_EQUAL(eds.GetPathId().GetLocalId(), storagePathId);
        UNIT_ASSERT_VALUES_EQUAL(eds.GetEndpoint(), "localhost:1");
        UNIT_ASSERT_VALUES_EQUAL(eds.GetBucket(), "bucket");

        TestDropExternalDataSource(runtime, ++txId, "/MyRoot", "Storage",
            {{NKikimrScheme::StatusSchemeError, "/MyRoot/Replication"}});
        env.TestWaitNotification(runtime, txId);

        TestDropReplication(runtime, ++txId, "/MyRoot", "Replication");
        env.TestWaitNotification(runtime, txId);
        TestDropExternalDataSource(runtime, ++txId, "/MyRoot", "Storage");
        env.TestWaitNotification(runtime, txId);
    }

    // Feed records past a finite availability period would expire before a long bootstrap hands over.
    Y_UNIT_TEST(BootstrapRejectsFiniteAvailabilityPeriod) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);

        TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage), "AvailabilityPeriod { Duration { seconds: 3600 } }"),
            {{NKikimrScheme::StatusInvalidParameter, "AVAILABILITY_PERIOD"}});
        env.TestWaitNotification(runtime, txId);

        TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage), "AvailabilityPeriod { Unlimited {} }"));
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CreateSequential) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        THashSet<ui64> controllerIds;

        for (int i = 0; i < 2; ++i) {
            const auto name = Sprintf("Replication%d", i);

            TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme(name));
            env.TestWaitNotification(runtime, txId);

            const auto desc = DescribePath(runtime, "/MyRoot/" + name);
            TestDescribeResult(desc, {
                NLs::PathExist,
                NLs::Finished,
            });

            controllerIds.insert(ExtractControllerId(desc.GetPathDescription()));
        }

        UNIT_ASSERT_VALUES_EQUAL(controllerIds.size(), 2);
    }

    Y_UNIT_TEST(CreateInParallel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        THashSet<ui64> controllerIds;

        for (int i = 0; i < 2; ++i) {
            TVector<TString> names;
            TVector<ui64> txIds;

            for (int j = 0; j < 2; ++j) {
                auto name = Sprintf("Replication%d-%d", i, j);

                TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme(name));

                names.push_back(std::move(name));
                txIds.push_back(txId);
            }

            env.TestWaitNotification(runtime, txIds);
            for (const auto& name : names) {
                const auto desc = DescribePath(runtime, "/MyRoot/" + name);
                TestDescribeResult(desc, {
                    NLs::PathExist,
                    NLs::Finished,
                });

                controllerIds.insert(ExtractControllerId(desc.GetPathDescription()));
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(controllerIds.size(), 4);
    }

    Y_UNIT_TEST(CreateDropRecreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        ui64 controllerId = 0;

        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, txId);
        {
            const auto desc = DescribePath(runtime, "/MyRoot/Replication");
            TestDescribeResult(desc, {NLs::PathExist});
            controllerId = ExtractControllerId(desc.GetPathDescription());
        }

        TestDropReplication(runtime, ++txId, "/MyRoot", "Replication");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathNotExist});

        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, txId);
        {
            const auto desc = DescribePath(runtime, "/MyRoot/Replication");
            TestDescribeResult(desc, {NLs::PathExist});
            UNIT_ASSERT_VALUES_UNEQUAL(controllerId, ExtractControllerId(desc.GetPathDescription()));
        }
    }

    Y_UNIT_TEST(CreateWithoutCredentials) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            Config {
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto desc = DescribePath(runtime, "/MyRoot/Replication");
        const auto& params = desc.GetPathDescription().GetReplicationDescription().GetConfig().GetSrcConnectionParams();
        UNIT_ASSERT_VALUES_UNEQUAL("root@builtin", params.GetOAuthToken().GetToken());
    }

    Y_UNIT_TEST(ConsistencyLevel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication1"
            Config {
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto desc = DescribePath(runtime, "/MyRoot/Replication1");
            const auto& config = desc.GetPathDescription().GetReplicationDescription().GetConfig();
            UNIT_ASSERT(config.GetConsistencySettings().HasRow());
        }

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication2"
            Config {
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
              ConsistencySettings {
                Row {}
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto desc = DescribePath(runtime, "/MyRoot/Replication2");
            const auto& config = desc.GetPathDescription().GetReplicationDescription().GetConfig();
            UNIT_ASSERT(config.GetConsistencySettings().HasRow());
        }

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication3"
            Config {
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
              ConsistencySettings {
                Global {
                  CommitIntervalMilliSeconds: 10000
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto desc = DescribePath(runtime, "/MyRoot/Replication3");
            const auto& config = desc.GetPathDescription().GetReplicationDescription().GetConfig();
            UNIT_ASSERT(config.GetConsistencySettings().HasGlobal());
            UNIT_ASSERT_VALUES_EQUAL(config.GetConsistencySettings().GetGlobal().GetCommitIntervalMilliSeconds(), 10000);
        }
    }

    Y_UNIT_TEST(CommitInterval) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication1"
            Config {
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
              ConsistencySettings {
                Global {}
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto desc = DescribePath(runtime, "/MyRoot/Replication1");
            const auto& config = desc.GetPathDescription().GetReplicationDescription().GetConfig();
            UNIT_ASSERT(config.GetConsistencySettings().HasGlobal());
            UNIT_ASSERT_VALUES_EQUAL(config.GetConsistencySettings().GetGlobal().GetCommitIntervalMilliSeconds(), 10000);
        }

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication2"
            Config {
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
              ConsistencySettings {
                Global {
                  CommitIntervalMilliSeconds: 15000
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto desc = DescribePath(runtime, "/MyRoot/Replication2");
            const auto& config = desc.GetPathDescription().GetReplicationDescription().GetConfig();
            UNIT_ASSERT(config.GetConsistencySettings().HasGlobal());
            UNIT_ASSERT_VALUES_EQUAL(config.GetConsistencySettings().GetGlobal().GetCommitIntervalMilliSeconds(), 15000);
        }
    }

    Y_UNIT_TEST(SecureMode) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            Config {
              SrcConnectionParams {
                CaCert: "-----BEGIN CERTIFICATE-----"
              }
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            Config {
              SrcConnectionParams {
                EnableSsl: false
                CaCert: "-----BEGIN CERTIFICATE-----"
              }
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication1"
            Config {
              SrcConnectionParams {
                EnableSsl: true
                CaCert: "-----BEGIN CERTIFICATE-----"
              }
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto desc = DescribePath(runtime, "/MyRoot/Replication1");
            const auto& params = desc.GetPathDescription().GetReplicationDescription().GetConfig().GetSrcConnectionParams();
            UNIT_ASSERT(params.GetEnableSsl());
            UNIT_ASSERT_VALUES_EQUAL(params.GetCaCert(), "-----BEGIN CERTIFICATE-----");
        }

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication2"
            Config {
              SrcConnectionParams {
                EnableSsl: true
              }
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            const auto desc = DescribePath(runtime, "/MyRoot/Replication2");
            const auto& params = desc.GetPathDescription().GetReplicationDescription().GetConfig().GetSrcConnectionParams();
            UNIT_ASSERT(params.GetEnableSsl());
            UNIT_ASSERT(!params.HasCaCert());
        }
    }

    Y_UNIT_TEST(Alter) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, txId);
        {
            const auto desc = DescribePath(runtime, "/MyRoot/Replication");
            TestDescribeResult(desc, {NLs::PathExist});
        }

        TestAlterReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            State {
              Paused {
              }
            }
        )");

        TestAlterReplication(runtime, ++txId, "/MyRoot", R"(
          Name: "Replication"
          State {
            StandBy {
            }
          }
        )");

        TestAlterReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            State {
              Done {
                FailoverMode: FAILOVER_MODE_FORCE
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathExist,
            NLs::ReplicationState(NKikimrReplication::TReplicationState::kDone),
        });
    }

    Y_UNIT_TEST(Describe) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication")); // default with user & password
        env.TestWaitNotification(runtime, txId);

        const auto desc = DescribePath(runtime, "/MyRoot/Replication");
        const auto& params = desc.GetPathDescription().GetReplicationDescription().GetConfig().GetSrcConnectionParams();
        UNIT_ASSERT(!params.GetStaticCredentials().HasPassword());
    }

    void CreateReplicatedTable(NKikimrSchemeOp::TTableReplicationConfig::EReplicationMode mode, const TUserAttrs& attrs) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
            ReplicationConfig {
              Mode: %s
            }
        )", NKikimrSchemeOp::TTableReplicationConfig::EReplicationMode_Name(mode).c_str()));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::ReplicationMode(mode),
            NLs::UserAttrsEqual(attrs),
        });

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::ReplicationMode(mode),
            NLs::UserAttrsEqual(attrs),
        });
    }

    struct TCdcAttachmentFixture {
        TTestBasicRuntime Runtime;
        TTestEnv Env{Runtime, TTestEnvOptions().InitYdbDriver(true).EnableProtoSourceIdInfo(true).EnableCdcKeyRangeHeartbeats(true)};
        const ui64 SchemeShard = TTestTxConfig::SchemeShard;
        ui64 TxId = 100;
        NKikimr::TPathId Owner;
        NKikimrSchemeOp::TPathDescription Topic;
        const TString Consumer = "source-consumer";

        explicit TCdcAttachmentFixture(const char* streamSettings = "") {
            using NKikimr::TPathId;
            using TConfig = NKikimrSchemeOp::TTableReplicationConfig;
            TestCreateReplication(Runtime, ++TxId, "/MyRoot", DefaultScheme("Owner"));
            Env.TestWaitNotification(Runtime, TxId);
            Owner = TPathId(SchemeShard, DescribePath(Runtime, "/MyRoot/Owner").GetPathDescription().GetSelf().GetPathId());
            auto* create = InternalTransaction(CreateTableRequest(++TxId, "/MyRoot", R"(
                Name: "Table" Columns { Name: "key" Type: "Uint64" } KeyColumnNames: ["key"]
            )"));
            auto& replica = *create->Record.MutableTransaction(0)->MutableCreateTable()->MutableReplicationConfig();
            replica.SetMode(TConfig::REPLICATION_MODE_READ_ONLY);
            replica.SetConsistencyLevel(TConfig::CONSISTENCY_LEVEL_ROW);
            replica.SetImportState(TConfig::IMPORTING);
            Owner.ToProto(replica.MutableOwnerPathId());
            AsyncSend(Runtime, SchemeShard, create);
            TestModificationResult(Runtime, TxId);
            Env.TestWaitNotification(Runtime, TxId);

            AsyncSend(Runtime, SchemeShard, InternalTransaction(CreateCdcStreamRequest(++TxId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                    Name: "Feed" Mode: ECdcStreamModeKeysOnly Format: ECdcStreamFormatJson State: ECdcStreamStateDisabled
                    %s
                }
            )", streamSettings))));
            TestModificationResult(Runtime, TxId);
            Env.TestWaitNotification(Runtime, TxId);

            Topic = DescribePrivatePath(Runtime, "/MyRoot/Table/Feed/streamImpl").GetPathDescription();
        }

        void AlterTopic(const auto& edit, const NKikimr::TPathId* owner, NKikimrScheme::EStatus expected) {
            const auto desc = DescribePrivatePath(Runtime, "/MyRoot/Table/Feed/streamImpl").GetPathDescription();
            auto* request = AlterPQGroupRequest(++TxId, "/MyRoot/Table/Feed", R"(Name: "streamImpl")");
            auto& tx = *request->Record.MutableTransaction(0);
            tx.SetAllowAccessToPrivatePaths(true);
            if (owner) {
                InternalTransaction(request);
                owner->ToProto(tx.MutableExpectedReplicationOwnerPathId());
            }

            auto& config = *tx.MutableAlterPersQueueGroup()->MutablePQTabletConfig();
            config = desc.GetPersQueueGroup().GetPQTabletConfig();
            config.ClearPartitionKeySchema();
            edit(config);

            AsyncSend(Runtime, SchemeShard, request);
            TestModificationResult(Runtime, TxId, expected);
        }

        void Attach(NKikimrScheme::EStatus expected) {
            AlterTopic([&](auto& config) { config.SetReplicationSourceConsumer(Consumer); }, &Owner, expected);
        }

        void StartMirroring() {
            Attach(NKikimrScheme::StatusAccepted);
            Env.TestWaitNotification(Runtime, TxId);

            AlterTopic([&](auto& config) {
                auto* mirror = config.MutablePartitionConfig()->MutableMirrorFrom();
                mirror->SetEndpoint("localhost");
                mirror->SetEndpointPort(2135);
                mirror->SetDatabase("/MyRoot");
                mirror->SetTopic("/MyRoot/source");
                mirror->SetConsumer(Consumer);
            }, &Owner, NKikimrScheme::StatusAccepted);
            Env.TestWaitNotification(Runtime, TxId);
        }

        void Split(ui64 boundary) {
            const auto shard = GetTableShards(Runtime, SchemeShard, "/MyRoot/Table").front();
            TestSplitTable(Runtime, ++TxId, "/MyRoot/Table", Sprintf(R"(
                SourceTabletId: %lu SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: %lu } } } }
            )", shard, boundary), {NKikimrScheme::StatusAccepted});
        }

    };

    Y_UNIT_TEST(CdcTopicAttachmentDuringTableSplit) {
        TCdcAttachmentFixture test;
        NActors::TBlockEvents<NKikimr::TEvDataShard::TEvSplit> splitting(test.Runtime);
        test.Split(100);
        const ui64 splitId = test.TxId;
        test.Runtime.WaitFor("split source", [&] { return !splitting.empty(); });

        test.Attach(NKikimrScheme::StatusAccepted);
        splitting.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        test.Env.TestWaitNotification(test.Runtime, splitId);
    }

    Y_UNIT_TEST_TWIN(CdcTopicAttachmentRejectsPartitionQuorum, SchemaChanges) {
        TCdcAttachmentFixture test(SchemaChanges ? "SchemaChanges: true" : "ResolvedTimestampsIntervalMs: 1000");
        test.Attach(NKikimrScheme::StatusPreconditionFailed);
    }

    Y_UNIT_TEST(CdcTopicAttachmentRejectsKeyRangeHeartbeats) {
        TCdcAttachmentFixture test(R"(
            ResolvedTimestampsIntervalMs: 1000
            UserAttributes {
                Key: "__async_replication"
                Value: '{"id":"1","path":"/MyRoot/Owner","supports_key_range_autopartitioning":true}'
            }
        )");
        TestDescribeResult(DescribePrivatePath(test.Runtime, "/MyRoot/Table/Feed"), {
            NLs::StreamHeartbeatMode(NKikimrSchemeOp::ECdcStreamHeartbeatModeKeyRange),
        });
        test.Attach(NKikimrScheme::StatusPreconditionFailed);
    }

    Y_UNIT_TEST(ConsumerAlterOnRunningCdcMirror) {
        TCdcAttachmentFixture test;
        // Exercise SchemeShard while the topic is configured to mirror, without connecting to a source.
        NActors::TBlockEvents<NKikimr::TEvPQ::TEvInitCredentials> blockMirrorReader(test.Runtime);
        test.StartMirroring();

        test.AlterTopic([](auto& config) { config.AddConsumers()->SetName("reader"); }, nullptr, NKikimrScheme::StatusAccepted);
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        const NKikimr::TPathId staleOwner(test.Owner.OwnerId, test.Owner.LocalPathId + 1);
        test.AlterTopic([](auto&) {}, &staleOwner, NKikimrScheme::StatusPreconditionFailed);
        test.AlterTopic([](auto& config) { config.MutablePartitionConfig()->MutableMirrorFrom()->SetConsumer("other"); },
            nullptr, NKikimrScheme::StatusPreconditionFailed);
        test.AlterTopic([](auto& config) { config.MutablePartitionConfig()->ClearMirrorFrom(); },
            nullptr, NKikimrScheme::StatusPreconditionFailed);
    }

    Y_UNIT_TEST(CreateReplicatedTable) {
        CreateReplicatedTable(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE, {});
        CreateReplicatedTable(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY, {{"__async_replica", "true"}});
    }

    Y_UNIT_TEST_TWIN(OwnerCanChangeOnlyAfterReplicationDropCompletes, TableOwnership) {
        using NKikimr::TPathId;
        using TConfig = NKikimrSchemeOp::TTableReplicationConfig;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationTableOwnership(TableOwnership);
        ui64 txId = 100;
        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Owner"));
        env.TestWaitNotification(runtime, txId);
        const TPathId owner1(TTestTxConfig::SchemeShard,
            DescribePath(runtime, "/MyRoot/Owner").GetPathDescription().GetSelf().GetPathId());
        const TPathId owner2(owner1.OwnerId, 1000000);
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription { Name: "Index" KeyColumnNames: ["value"] Type: EIndexTypeGlobal }
        )");
        env.TestWaitNotification(runtime, txId);
        auto config = [&] { return DescribePath(runtime, "/MyRoot/Table").GetPathDescription().GetTable().GetReplicationConfig(); };
        // No expected owner means attachment; an expected owner means conditional cleanup.
        auto change = [&](const TPathId& owner, const TPathId& expected = {}, bool drop = false,
                NKikimrScheme::EStatus status = NKikimrScheme::StatusAccepted, bool waitForCompletion = true) {
            auto* request = InternalTransaction(AlterTableRequest(++txId, "/MyRoot", R"(
                Name: "Table"
                ReplicationConfig { Mode: REPLICATION_MODE_READ_ONLY ConsistencyLevel: CONSISTENCY_LEVEL_ROW }
            )"));
            auto& tx = *request->Record.MutableTransaction(0);
            if (owner) {
                owner.ToProto(tx.MutableAlterTable()->MutableReplicationConfig()->MutableOwnerPathId());
            }
            if (expected) {
                expected.ToProto(tx.MutableExpectedReplicationOwnerPathId());
                tx.MutableAlterTable()->MutableReplicationConfig()->SetMode(TConfig::REPLICATION_MODE_NONE);
                tx.MutableAlterTable()->MutableReplicationConfig()->ClearConsistencyLevel();
            }
            if (drop) {
                tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropTable);
                tx.ClearAlterTable();
                tx.MutableDrop()->SetName("Table");
            }
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
            TestModificationResults(runtime, txId, {status});
            if (waitForCompletion && status == NKikimrScheme::StatusAccepted) {
                env.TestWaitNotification(runtime, txId);
            }
        };
        change(owner1);
        change(owner1);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(config().GetOwnerPathId()), owner1);
        change(owner2, {}, false, NKikimrScheme::StatusPreconditionFailed);
        NActors::TBlockEvents<NKikimr::NReplication::TEvController::TEvDropReplication> drops(runtime);
        TestDropReplication(runtime, ++txId, "/MyRoot", "Owner");
        const auto dropping = txId;
        runtime.WaitFor("controller drop request", [&] { return !drops.empty(); });
        change(owner2, {}, false, NKikimrScheme::StatusPreconditionFailed);
        drops.Stop().Unblock();
        env.TestWaitNotification(runtime, dropping);
        UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(config().GetOwnerPathId()), owner1);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        const auto takeover = txId + 1;
        NActors::TBlockEvents<NKikimr::TEvDataShard::TEvProposeTransactionResult> block(runtime,
            [&](const auto& ev) { return ev->Get()->Record.GetTxId() == takeover; });
        change(owner2, {}, false, NKikimrScheme::StatusAccepted, false);
        runtime.WaitFor("owner takeover in flight", [&] { return !block.empty(); });
        change({}, owner2, false, NKikimrScheme::StatusMultipleModifications); // Fence after the in-flight check.
        block.Stop().Unblock();
        env.TestWaitNotification(runtime, takeover);
        for (const bool drop : {false, true}) {
            change({}, owner1, drop, NKikimrScheme::StatusSuccess);
            UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(config().GetOwnerPathId()), owner2);
            UNIT_ASSERT_VALUES_EQUAL(config().GetMode(), TConfig::REPLICATION_MODE_READ_ONLY);
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable"), {NLs::PathExist});
        }
        for (const bool legacy : {false, true}) {
            if (legacy) {
                change({});
                change(owner2, {}, false, NKikimrScheme::StatusPreconditionFailed); // Never claim a legacy replica.
            }
            change({}, owner2);
            UNIT_ASSERT(!config().HasOwnerPathId());
            UNIT_ASSERT_VALUES_EQUAL(config().GetMode(), TConfig::REPLICATION_MODE_NONE);
        }
        change({}, owner2); // Idempotent cleanup also works without an owner.
        // Drop both an owned table and an ownerless legacy replica.
        change(TableOwnership ? owner2 : TPathId{});
        change({}, owner2, true);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(CannotAddReplicationConfig) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            ReplicationConfig {
              Mode: REPLICATION_MODE_READ_ONLY
            }
        )", {NKikimrScheme::StatusInvalidParameter});
    }

    Y_UNIT_TEST(CannotSetAsyncReplicaAttribute) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )", {NKikimrScheme::StatusInvalidParameter}, AlterUserAttrs({{"__async_replica", "true"}}));

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
            ReplicationConfig {
              Mode: REPLICATION_MODE_READ_ONLY
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::UserAttrsHas({{"__async_replica", "true"}}),
        });

        TestUserAttrs(runtime, ++txId, "/MyRoot", "Table", {NKikimrScheme::StatusInvalidParameter},
            AlterUserAttrs({{"__async_replica", "true"}}, {}));

        TestUserAttrs(runtime, ++txId, "/MyRoot", "Table", {NKikimrScheme::StatusInvalidParameter},
            AlterUserAttrs({}, {"__async_replica"}));
    }

    Y_UNIT_TEST(AlterReplicatedTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
            ReplicationConfig {
              Mode: REPLICATION_MODE_READ_ONLY
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            DropColumns { Name: "value" }
        )", {NKikimrScheme::StatusSchemeError});

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusSchemeError});

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "by_value", {"value"},
            Ydb::StatusIds::BAD_REQUEST);

        AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(AlterTableRequest(++txId, "/MyRoot", R"(
            Name: "Table"
            ReplicationConfig {
              Mode: REPLICATION_MODE_NONE
              ConsistencyLevel: CONSISTENCY_LEVEL_ROW
            }
        )")));
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusInvalidParameter});

        AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(AlterTableRequest(++txId, "/MyRoot", R"(
            Name: "Table"
            ReplicationConfig {
              Mode: REPLICATION_MODE_NONE
            }
        )")));
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::ReplicationMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE),
            NLs::UserAttrsEqual({}),
        });
    }

    Y_UNIT_TEST_FLAG(DropReplicatedTableWithCdc, GlobalConsistency) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // A destination may already have a CDC stream before attachment.
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto consistency = GlobalConsistency
            ? NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_GLOBAL
            : NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_ROW;
        AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(AlterTableRequest(++txId, "/MyRoot", Sprintf(R"(
            Name: "Table"
            ReplicationConfig {
              Mode: REPLICATION_MODE_READ_ONLY
              ConsistencyLevel: %s
            }
        )", NKikimrSchemeOp::TTableReplicationConfig::EConsistencyLevel_Name(consistency).c_str()))));
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::ReplicationMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY),
        });
        for (const auto* path : {"/MyRoot/Table/Stream", "/MyRoot/Table/Stream/streamImpl"}) {
            TestDescribeResult(DescribePrivatePath(runtime, path), {NLs::PathExist});
        }

        // Standalone CDC removal on an active replica must remain forbidden.
        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "Stream"
        )", {{NKikimrScheme::StatusSchemeError, "path is an async replica table"}});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathExist});

        // This is the internal table drop issued by replication CASCADE.
        AsyncSend(runtime, TTestTxConfig::SchemeShard,
            InternalTransaction(DropTableRequest(++txId, "/MyRoot", "Table")));
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        for (const auto* path : {"/MyRoot/Table", "/MyRoot/Table/Stream", "/MyRoot/Table/Stream/streamImpl"}) {
            TestDescribeResult(DescribePrivatePath(runtime, path), {NLs::PathNotExist});
        }
    }

    Y_UNIT_TEST(AlterReplicatedIndexTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(CreateIndexedTableRequest(++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "indexed" Type: "Uint64" }
              KeyColumnNames: ["key"]
              ReplicationConfig {
                Mode: REPLICATION_MODE_READ_ONLY
              }
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["indexed"]
              IndexImplTableDescriptions: [ {
                ReplicationConfig {
                  Mode: REPLICATION_MODE_READ_ONLY
                }
              } ]
            }
        )")));
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable"), {
            NLs::ReplicationMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY),
        });

        AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(AlterTableRequest(++txId, "/MyRoot/Table/Index", R"(
            Name: "indexImplTable"
            ReplicationConfig {
              Mode: REPLICATION_MODE_NONE
            }
        )")));
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable"), {
            NLs::ReplicationMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE),
        });
    }

    Y_UNIT_TEST(CopyReplicatedTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
            ReplicationConfig {
              Mode: REPLICATION_MODE_READ_ONLY
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CopyTable"
            CopyFromTable: "/MyRoot/Table"
        )");
        env.TestWaitNotification(runtime, txId);

        const auto desc = DescribePath(runtime, "/MyRoot/CopyTable");
        const auto& table = desc.GetPathDescription().GetTable();
        UNIT_ASSERT(!table.HasReplicationConfig());
    }

    Y_UNIT_TEST(DropReplicationWithInvalidCredentials) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            Config {
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathExist});

        TestDropReplication(runtime, ++txId, "/MyRoot", "Replication");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(DropReplicationWithUnknownSecret) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            Config {
              SrcConnectionParams {
                StaticCredentials {
                  User: "user"
                  PasswordSecretName: "unknown_secret"
                }
              }
              Specific {
                Targets {
                  SrcPath: "/MyRoot1/Table"
                  DstPath: "/MyRoot2/Table"
                }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathExist});

        TestDropReplication(runtime, ++txId, "/MyRoot", "Replication");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(DescribeDuringDropAfterControllerShardDeletion) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathExist,
            NLs::ReplicationState(NKikimrReplication::TReplicationState::kStandBy),
        });
        // The controller shard is the only shard in the domain: the root
        // schemeshard is fresh in this test and assigns local shard ids
        // from 1, so the controller shard has local id 1. (In a tenant
        // schemeshard this would never hold.)
        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {NLs::ShardsInsideDomain(1)});

        // Hold the drop's proposal to the coordinator so the drop cannot
        // commit. The controller tablet is deleted before the commit: the
        // drop queues the Hive deletion fire-and-forget, and schemeshard
        // erases the controller shard from ShardInfos upon processing
        // Hive's confirmation while the replication is still describable.
        // This is the race the original crash happened on.
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> dropPropose(runtime);

        const auto dropTxId = ++txId;
        TestDropReplication(runtime, dropTxId, "/MyRoot", "Replication");
        runtime.WaitFor("drop propose", [&] { return !dropPropose.empty(); });

        // TEvNotifyShardDeleted is sent by the transaction that erases the
        // shard from ShardInfos.
        env.TestWaitShardDeletion(runtime, {1});

        // The drop's proposal is withheld, so the drop is not committed
        // yet: this describe crashed the whole schemeshard before the
        // tolerant ShardInfos lookup was introduced.
        const auto described = DescribePath(runtime, "/MyRoot/Replication");
        TestDescribeResult(described, {
            NLs::PathExist,
            NLs::CheckPathState(NKikimrSchemeOp::EPathStateDrop),
        });
        UNIT_ASSERT(!described.GetPathDescription().GetReplicationDescription().HasControllerId());

        dropPropose.Stop().Unblock();
        env.TestWaitNotification(runtime, dropTxId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(PerItemIssueReachesTheDescribeResult) {
        NKikimrReplication::TEvDescribeReplicationResult record;
        record.SetStatus(NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
        record.MutableConnectionParams()->SetDatabase("/MyRoot");

        auto& broken = *record.AddTargets();
        broken.SetId(1);
        broken.SetSrcPath("/MyRoot/src1");
        broken.SetDstPath("/MyRoot/dst1");
        auto& brokenIssue = *broken.AddIssues();
        brokenIssue.set_severity(static_cast<uint32_t>(NYdb::NIssue::ESeverity::Error));
        brokenIssue.set_message("Cannot attach destination table '/MyRoot/dst1'");

        auto& healthy = *record.AddTargets();
        healthy.SetId(2);
        healthy.SetSrcPath("/MyRoot/src2");
        healthy.SetDstPath("/MyRoot/dst2");

        Ydb::Replication::DescribeReplicationResult proto;
        FillReplicationDescription(proto, record);
        UNIT_ASSERT_VALUES_EQUAL(proto.items_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(proto.items(0).issues_size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(proto.items(0).issues(0).message(), "Cannot attach destination table");
        // Not the protobuf default of 0, which renders as Fatal: one broken item is not fatal.
        UNIT_ASSERT_VALUES_EQUAL(proto.items(0).issues(0).severity(),
            static_cast<uint32_t>(NYdb::NIssue::ESeverity::Error));
        UNIT_ASSERT_VALUES_EQUAL(proto.items(1).issues_size(), 0);

        const NYdb::NReplication::TReplicationDescription description(proto);
        const auto& items = description.GetItems();
        UNIT_ASSERT_VALUES_EQUAL(items.size(), 2);
        UNIT_ASSERT(!items[0].Issues.Empty());
        UNIT_ASSERT_STRING_CONTAINS(items[0].Issues.ToOneLineString(), "Cannot attach destination table");
        UNIT_ASSERT(items[1].Issues.Empty());
    }

} // TReplicationTests
