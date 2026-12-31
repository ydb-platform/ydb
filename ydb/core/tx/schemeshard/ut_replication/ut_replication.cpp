#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/write_meta/write_meta.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/replication/controller/public_events.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/ydb_convert/replication_description.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/lib/ydb_cli/dump/util/replication_utils.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>

#include <yql/essentials/public/udf/udf_data_type.h>

#include <library/cpp/json/json_reader.h>

#include <util/string/subst.h>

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

    Y_UNIT_TEST(ConsumerNamePersistsAcrossReboots) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        auto scheme = DefaultScheme("Replication");
        scheme.insert(scheme.find("Config {") + TStringBuf("Config {").size(),
            R"( ConsumerName: "account/replication-reader" )");
        TestCreateReplication(runtime, 101, "/MyRoot", scheme);
        env.TestWaitNotification(runtime, 101);
        const auto controller = ExtractControllerId(DescribePath(runtime, "/MyRoot/Replication").GetPathDescription());

        const auto check = [&] {
            const auto description = DescribePath(runtime, "/MyRoot/Replication");
            UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().GetReplicationDescription()
                .GetConfig().GetConsumerName(), "account/replication-reader");
            const auto stored = ReadSystemTable(runtime, controller, "Replications", {"Id"}, {"Config"});
            const auto& rows = stored.GetValue().GetStruct(0).GetOptional().GetStruct(0);
            UNIT_ASSERT_VALUES_EQUAL(rows.ListSize(), 1);
            NKikimrReplication::TReplicationConfig config;
            UNIT_ASSERT(config.ParseFromString(rows.GetList(0).GetStruct(0).GetOptional().GetBytes()));
            UNIT_ASSERT_VALUES_EQUAL(config.GetConsumerName(), "account/replication-reader");
        };
        check();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        RebootTablet(runtime, controller, runtime.AllocateEdgeActor());
        check();

        TestAlterReplication(runtime, 102, "/MyRoot", R"(
            Name: "Replication"
            Config { ConsumerName: "another-reader" }
        )", {NKikimrScheme::StatusInvalidParameter});
        env.TestWaitNotification(runtime, 102);
        check();
    }

    Y_UNIT_TEST(ConsumerNameRejectsEmptyName) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        auto scheme = DefaultScheme("Replication");
        scheme.insert(scheme.find("Config {") + TStringBuf("Config {").size(), R"( ConsumerName: "" )");
        TestCreateReplication(runtime, 101, "/MyRoot", scheme, {NKikimrScheme::StatusInvalidParameter});
        env.TestWaitNotification(runtime, 101);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathNotExist});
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

    Y_UNIT_TEST(RefusedBootstrapLeavesNoPath) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const auto withConfig = [](const TString& fields) {
            auto scheme = DefaultScheme("Replication");
            scheme.insert(scheme.find("Config {") + TStringBuf("Config {").size(), " " + fields + " ");
            return scheme;
        };
        TestCreateReplication(runtime, ++txId, "/MyRoot",
            withConfig("Bootstrap: BOOTSTRAP_MODE_SCAN InitialScan: false"),
            {{NKikimrScheme::StatusInvalidParameter, "contradict"}});
        env.TestWaitNotification(runtime, txId);
        TestCreateReplication(runtime, ++txId, "/MyRoot", withConfig("Bootstrap: BOOTSTRAP_MODE_SWITCHOVER"),
            {{NKikimrScheme::StatusAccessDenied, "cluster administrator"}});
        env.TestWaitNotification(runtime, txId);
        TestCreateTransfer(runtime, ++txId, "/MyRoot", R"(
            Name: "Transfer"
            Config {
              SrcConnectionParams { Endpoint: "localhost:1" Database: "/Source" }
              Bootstrap: BOOTSTRAP_MODE_SCAN
              TransferSpecific { Target { SrcPath: "/Source/Topic" DstPath: "/MyRoot/Table" } }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "not supported for a transfer"}});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Transfer"), {NLs::PathNotExist});

        TestCreateReplication(runtime, ++txId, "/MyRoot", DefaultScheme("Replication"));
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathExist});
    }

    static TString BootstrapScheme(const TString& name, const TString& bootstrap,
            const TString& storage, const TString& extra = {})
    {
        auto scheme = DefaultScheme(name);
        TStringBuilder fields;
        if (bootstrap) {
            fields << " Bootstrap: " << bootstrap << ' ';
        }
        fields << extra << ' ';
        if (storage) {
            fields << " BootstrapStorage { " << storage << " } ";
        }
        scheme.insert(scheme.find("Config {") + TStringBuf("Config {").size(), fields);
        scheme.insert(scheme.find("SrcConnectionParams {") + TStringBuf("SrcConnectionParams {").size(),
            R"( Endpoint: "localhost:1" Database: "/Source" )");
        return scheme;
    }

    static constexpr TStringBuf EdsStorage = R"(ExternalDataSource { Path: "/MyRoot/Storage" })";

    static void CreateStorage(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId,
            const TString& name = "Storage", const TString& auth = R"(Aws {
                AwsAccessKeyIdSecretName: "/MyRoot/id" AwsSecretAccessKeySecretName: "/MyRoot/secret" AwsRegion: "ru-central1" })",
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
            .EnableAsyncReplicationBootstrap(true)
            .EnableReplaceIfExistsForExternalEntities(true);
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
        for (const auto* mode : {"", "BOOTSTRAP_MODE_SCAN", "BOOTSTRAP_MODE_IMPORT"}) {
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
            {{NKikimrScheme::StatusInvalidParameter, "path is empty"}});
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

        TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage) + R"( Prefix: "a/../b")"),
            {{NKikimrScheme::StatusInvalidParameter, "BOOTSTRAP_PREFIX"}});
        env.TestWaitNotification(runtime, txId);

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
        CreateStorage(runtime, env, txId, "RelativeId", R"(Aws {
            AwsAccessKeyIdSecretName: "id" AwsSecretAccessKeySecretName: "/MyRoot/secret" AwsRegion: "ru-central1" })");
        CreateStorage(runtime, env, txId, "RelativeSecret", R"(Aws {
            AwsAccessKeyIdSecretName: "/MyRoot/id" AwsSecretAccessKeySecretName: "secret" AwsRegion: "ru-central1" })");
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
        create("/MyRoot/RelativeId", NKikimrScheme::StatusInvalidParameter, "absolute paths of schema secrets, but has 'id'");
        create("/MyRoot/RelativeSecret", NKikimrScheme::StatusInvalidParameter, "absolute paths of schema secrets, but has 'secret'");
        create("/MyRoot/Postgres", NKikimrScheme::StatusInvalidParameter, "of type ObjectStorage");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathNotExist,
        });
    }

    // The replication references its storage by path id, which blocks its DROP.
    Y_UNIT_TEST(BootstrapStorageIsReferenced) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);

        NKikimrReplication::TBootstrapStorageSettings::TExternalDataSource referenced;
        auto observer = runtime.AddObserver<NKikimr::NReplication::TEvController::TEvCreateReplication>([&](auto& ev) {
            referenced = ev->Get()->Record.GetConfig().GetBootstrapStorage().GetExternalDataSource();
        });
        TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)));
        env.TestWaitNotification(runtime, txId);

        const auto storagePathId = DescribePath(runtime, "/MyRoot/Storage").GetPathDescription().GetSelf().GetPathId();
        UNIT_ASSERT_VALUES_EQUAL(referenced.GetPath(), "/MyRoot/Storage");
        UNIT_ASSERT_VALUES_EQUAL(referenced.GetPathId().GetLocalId(), storagePathId);

        // Describe keeps the path the caller named, not the path id.
        const auto eds = DescribePath(runtime, "/MyRoot/Replication").GetPathDescription()
            .GetReplicationDescription().GetConfig().GetBootstrapStorage().GetExternalDataSource();
        UNIT_ASSERT_VALUES_EQUAL(eds.GetPath(), "/MyRoot/Storage");
        UNIT_ASSERT(!eds.HasPathId());

        TestDropExternalDataSource(runtime, ++txId, "/MyRoot", "Storage",
            {{NKikimrScheme::StatusSchemeError, "/MyRoot/Replication"}});
        env.TestWaitNotification(runtime, txId);

        TestDropReplication(runtime, ++txId, "/MyRoot", "Replication");
        env.TestWaitNotification(runtime, txId);
        TestDropExternalDataSource(runtime, ++txId, "/MyRoot", "Storage");
        env.TestWaitNotification(runtime, txId);
    }

    static void ReplaceStorage(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, const TString& location,
            const TString& keyIdSecret, const TVector<TExpectedResult>& expected, const TString& name = "Storage",
            const TString& auth = {})
    {
        const auto aws = Sprintf(R"(Aws { AwsAccessKeyIdSecretName: "/MyRoot/%s" AwsSecretAccessKeySecretName: "/MyRoot/secret"
            AwsRegion: "ru-central1" })", keyIdSecret.c_str());
        TestCreateExternalDataSourceOrReplace(runtime, ++txId, "/MyRoot", Sprintf(R"(
            Name: "%s"
            SourceType: "ObjectStorage"
            Location: "%s"
            Auth { %s }
        )", name.c_str(), location.c_str(), (auth ? auth : aws).c_str()), expected);
        env.TestWaitNotification(runtime, txId);
    }

    // Two bootstraps share the storage: its location and AWS auth are kept until both are over, AWS credentials may be rotated.
    Y_UNIT_TEST(BootstrapStorageLocationIsLocked) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);
        for (const auto* name : {"Replication1", "Replication2"}) {
            TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme(name,
                "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)));
            env.TestWaitNotification(runtime, txId);
        }

        const auto location = [&] {
            return DescribePath(runtime, "/MyRoot/Storage").GetPathDescription().GetExternalDataSourceDescription().GetLocation();
        };
        const auto refused = [](const TString& dependents) {
            return TVector<TExpectedResult>{{NKikimrScheme::StatusPreconditionFailed, "has not finished: " + dependents + "."}};
        };
        const TString both = "/MyRoot/Replication1, /MyRoot/Replication2";
        const auto accepted = TVector<TExpectedResult>{NKikimrScheme::StatusAccepted};

        ReplaceStorage(runtime, env, txId, "http://localhost:1/other", "id", refused(both));
        ReplaceStorage(runtime, env, txId, "http://localhost:2/bucket", "id", refused(both));
        UNIT_ASSERT_VALUES_EQUAL(location(), "http://localhost:1/bucket");
        ReplaceStorage(runtime, env, txId, "http://localhost:1/bucket", "rotated", accepted);
        const auto authRefused = [](const TString& dependents) {
            return TVector<TExpectedResult>{{NKikimrScheme::StatusPreconditionFailed,
                "Cannot change the authentication of external data source '/MyRoot/Storage': it is the BOOTSTRAP_STORAGE"
                " of replications whose BOOTSTRAP = 'AUTO_IMPORT' has not finished: " + dependents + "."}};
        };
        const TString relative = R"(Aws { AwsAccessKeyIdSecretName: "id" AwsSecretAccessKeySecretName: "/MyRoot/secret" AwsRegion: "ru-central1" })";
        for (const auto& auth : {TString("None {}"), relative}) {
            ReplaceStorage(runtime, env, txId, "http://localhost:1/bucket", "", authRefused(both), "Storage", auth);
        }
        UNIT_ASSERT(DescribePath(runtime, "/MyRoot/Storage").GetPathDescription().GetExternalDataSourceDescription()
            .GetAuth().HasAws());

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        ReplaceStorage(runtime, env, txId, "http://localhost:1/other", "rotated", refused(both));

        // The controller's hand-over, sent once the bootstrap's export and import are forgotten.
        auto* handOver = AlterReplicationRequest(++txId, "/MyRoot", R"(Name: "Replication1" State { StandBy {} })");
        handOver->Record.MutableTransaction(0)->SetInternal(true);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, handOver);
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        ReplaceStorage(runtime, env, txId, "http://localhost:1/other", "rotated", refused("/MyRoot/Replication2"));
        ReplaceStorage(runtime, env, txId, "http://localhost:1/bucket", "", authRefused("/MyRoot/Replication2"),
            "Storage", "None {}");

        TestDropReplication(runtime, ++txId, "/MyRoot", "Replication2");
        env.TestWaitNotification(runtime, txId);
        ReplaceStorage(runtime, env, txId, "http://localhost:1/other", "rotated", accepted);
        UNIT_ASSERT_VALUES_EQUAL(location(), "http://localhost:1/other");
        ReplaceStorage(runtime, env, txId, "http://localhost:1/other", "", accepted, "Storage", "None {}");
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        ReplaceStorage(runtime, env, txId, "http://localhost:2/bucket", "rotated", accepted);
    }

    // The lock covers what the bootstrap derives from LOCATION: the scheme and the addressing style too.
    Y_UNIT_TEST(BootstrapStorageLockCoversSchemeAndAddressing) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        ReplaceStorage(runtime, env, txId, "https://s3.example.com/bucket", "id", {NKikimrScheme::StatusAccepted});
        TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)));
        env.TestWaitNotification(runtime, txId);

        for (const auto* moved : {"http://s3.example.com/bucket", "https://bucket.s3.example.com",
                "https://s3.example.com/bucket/folder", "https://s3.example.com:9000/bucket"}) {
            ReplaceStorage(runtime, env, txId, moved, "id",
                {{NKikimrScheme::StatusPreconditionFailed, "Cannot change the storage location"}});
        }
        ReplaceStorage(runtime, env, txId, "https://s3.example.com/bucket", "other", {NKikimrScheme::StatusAccepted});
    }

    // SchemeBoard keeps a cached description of the same version, so a reference change must advance it.
    Y_UNIT_TEST(BootstrapStorageReferenceAdvancesVersion) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);

        const auto version = [&] {
            return DescribePath(runtime, "/MyRoot/Storage").GetPathDescription().GetSelf().GetVersion()
                .GetExternalDataSourceVersion();
        };
        const auto created = version();

        TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)));
        env.TestWaitNotification(runtime, txId);
        const auto referenced = version();
        UNIT_ASSERT_GT(referenced, created);

        TestDropReplication(runtime, ++txId, "/MyRoot", "Replication");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_GT(version(), referenced);
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(runtime, "/MyRoot/Storage").GetPathDescription()
            .GetExternalDataSourceDescription().GetReferences().ReferencesSize(), 0);
    }

    // A forced subtree drop bypasses the replication drop, yet must not leave the outside storage referenced.
    Y_UNIT_TEST(BootstrapStorageReleasedByForcedSubtreeDrop) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);

        TestCreateReplication(runtime, ++txId, "/MyRoot/Dir", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)));
        env.TestWaitNotification(runtime, txId);
        const auto referenced = DescribePath(runtime, "/MyRoot/Storage").GetPathDescription().GetSelf().GetVersion()
            .GetExternalDataSourceVersion();

        const auto dirId = DescribePath(runtime, "/MyRoot/Dir").GetPathDescription().GetSelf().GetPathId();
        TestForceDropUnsafe(runtime, ++txId, dirId);
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir/Replication"), {NLs::PathNotExist});

        const auto storage = DescribePath(runtime, "/MyRoot/Storage");
        UNIT_ASSERT_GT(storage.GetPathDescription().GetSelf().GetVersion().GetExternalDataSourceVersion(), referenced);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetPathDescription().GetExternalDataSourceDescription()
            .GetReferences().ReferencesSize(), 0);

        // Also after a restart: the release is persisted, not only in memory.
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDropExternalDataSource(runtime, ++txId, "/MyRoot", "Storage");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(BootstrapStorageReleasedByForcedDropDuringCreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);

        NActors::TBlockEvents<NKikimr::NReplication::TEvController::TEvCreateReplication> blocked(runtime);
        AsyncCreateReplication(runtime, ++txId, "/MyRoot/Dir", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)));
        const auto createTxId = txId;
        runtime.WaitFor("create replication", [&]{ return blocked.size() >= 1; });
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(runtime, "/MyRoot/Storage").GetPathDescription()
            .GetExternalDataSourceDescription().GetReferences().ReferencesSize(), 1);

        const auto dirId = DescribePath(runtime, "/MyRoot/Dir").GetPathDescription().GetSelf().GetPathId();
        TestForceDropUnsafe(runtime, ++txId, dirId);
        env.TestWaitNotification(runtime, {createTxId, txId});
        blocked.Stop();

        UNIT_ASSERT_VALUES_EQUAL(DescribePath(runtime, "/MyRoot/Storage").GetPathDescription()
            .GetExternalDataSourceDescription().GetReferences().ReferencesSize(), 0);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDropExternalDataSource(runtime, ++txId, "/MyRoot", "Storage");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(BootstrapAutoImportRefusesSourceChange) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);

        TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)));
        env.TestWaitNotification(runtime, txId);

        auto alter = [&](const TString& body, TVector<TExpectedResult> expected = {NKikimrScheme::StatusAccepted}) {
            TestAlterReplication(runtime, ++txId, "/MyRoot", "Name: \"Replication\" " + body, expected);
            env.TestWaitNotification(runtime, txId);
        };
        const auto refused = TVector<TExpectedResult>{{NKikimrScheme::StatusInvalidParameter, "AUTO_IMPORT"}};
        alter(R"(Config { SrcConnectionParams { Endpoint: "otherhost:1" } })", refused);
        alter(R"(Config { SrcConnectionParams { Database: "/Other" } })", refused);
        alter(R"(Config { SrcConnectionParams { Endpoint: "otherhost:1" Database: "/Other" } })", refused);
        alter(R"(Config { SrcConnectionParams { Endpoint: "localhost:1" Database: "/Source" } })");
        alter(R"(Config { SrcConnectionParams { StaticCredentials { Password: "new" } } })");

        const auto config = DescribePath(runtime, "/MyRoot/Replication").GetPathDescription()
            .GetReplicationDescription().GetConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.GetSrcConnectionParams().GetEndpoint(), "localhost:1");
        UNIT_ASSERT_VALUES_EQUAL(config.GetSrcConnectionParams().GetDatabase(), "/Source");
    }

    // Only AUTO_IMPORT waits for a hand-over, whatever a direct ModifyScheme request says.
    Y_UNIT_TEST(BootstrapPendingIsDerivedFromMode) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        TestCreateReplication(runtime, ++txId, "/MyRoot",
            "BootstrapPending: true " + BootstrapScheme("Replication", "BOOTSTRAP_MODE_IMPORT", {}));
        env.TestWaitNotification(runtime, txId);
        const auto describe = [&] {
            return DescribePath(runtime, "/MyRoot/Replication").GetPathDescription().GetReplicationDescription();
        };
        UNIT_ASSERT(!describe().GetBootstrapPending());
        UNIT_ASSERT(describe().GetState().HasPaused());

        AsyncSend(runtime, TTestTxConfig::SchemeShard,
            AlterReplicationRequest(++txId, "/MyRoot", R"(Name: "Replication" State { StandBy {} })"));
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(describe().GetState().HasStandBy());
    }

    // Until the controller hands over, a user STANDBY or DONE would complete the bootstrap without the import.
    Y_UNIT_TEST(BootstrapAutoImportStateWaitsForHandOver) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);

        TestCreateReplication(runtime, ++txId, "/MyRoot", BootstrapScheme("Replication",
            "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage)));
        env.TestWaitNotification(runtime, txId);

        auto alter = [&](const TString& body, TVector<TExpectedResult> expected, bool internal = false) {
            auto* request = AlterReplicationRequest(++txId, "/MyRoot", "Name: \"Replication\" " + body);
            request->Record.MutableTransaction(0)->SetInternal(internal);
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
            TestModificationResults(runtime, txId, expected);
            env.TestWaitNotification(runtime, txId);
        };
        const auto describe = [&] {
            return DescribePath(runtime, "/MyRoot/Replication").GetPathDescription().GetReplicationDescription();
        };
        const auto accepted = TVector<TExpectedResult>{NKikimrScheme::StatusAccepted};
        const auto refused = TVector<TExpectedResult>{{NKikimrScheme::StatusPreconditionFailed, "AUTO_IMPORT"}};

        UNIT_ASSERT(describe().GetBootstrapPending());
        alter("State { StandBy {} }", refused);
        alter("State { Done {} }", refused);
        alter("State { Done { FailoverMode: FAILOVER_MODE_FORCE } }", refused);
        alter("State { Done {} }", refused, true);
        // A config-only ALTER, the retry of a failed bootstrap, stays allowed.
        alter(R"(Config { SrcConnectionParams { StaticCredentials { Password: "new" } } })", accepted);
        UNIT_ASSERT(describe().GetState().HasPaused());

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        UNIT_ASSERT(describe().GetBootstrapPending());
        alter("State { StandBy {} }", refused);

        // The controller's hand-over.
        alter("State { StandBy {} }", accepted, true);
        UNIT_ASSERT(describe().GetState().HasStandBy());
        UNIT_ASSERT(!describe().GetBootstrapPending());
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        UNIT_ASSERT(!describe().GetBootstrapPending());

        alter("State { Paused {} }", accepted);
        alter("State { StandBy {} }", accepted);
        alter("State { Done {} }", accepted);
        UNIT_ASSERT(describe().GetState().HasDone());
    }

    Y_UNIT_TEST(BootstrapTransferDoesNotProbeStorage) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        for (const auto* storage : {"/MyRoot/Missing", "/MyRoot/Table"}) {
            TestCreateTransfer(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "Transfer"
                Config {
                  SrcConnectionParams { Endpoint: "localhost:1" Database: "/Source" }
                  Bootstrap: BOOTSTRAP_MODE_AUTO_IMPORT
                  BootstrapStorage { ExternalDataSource { Path: "%s" } }
                  TransferSpecific { Target { SrcPath: "/Source/Topic" DstPath: "/MyRoot/Table" } }
                }
            )", storage), {{NKikimrScheme::StatusInvalidParameter, "not supported for a transfer"}});
            env.TestWaitNotification(runtime, txId);
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Transfer"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(BootstrapAutoImportRequiresRemoteSource) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BootstrapEnvOptions());
        ui64 txId = 100;

        SetupLogging(runtime);
        CreateStorage(runtime, env, txId);

        auto scheme = BootstrapScheme("Replication", "BOOTSTRAP_MODE_AUTO_IMPORT", TString(EdsStorage));
        SubstGlobal(scheme, R"(Endpoint: "localhost:1" )", "");
        TestCreateReplication(runtime, ++txId, "/MyRoot", scheme,
            {{NKikimrScheme::StatusInvalidParameter, "remote source endpoint"}});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {NLs::PathNotExist});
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
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true).EnableCdcKeyRangePartitioning(true));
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
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true).EnableCdcKeyRangePartitioning(true));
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

    Y_UNIT_TEST(ShouldRejectGlobalConsistencyWhenKeyRangePartitioningDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true).EnableCdcKeyRangePartitioning(false));
        ui64 txId = 100;

        SetupLogging(runtime);

        // when
        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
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
        )", {{NKikimrScheme::StatusPreconditionFailed, "GLOBAL consistency level is disabled (EnableCdcKeyRangePartitioning)"}});
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::PathNotExist,
        });
    }

    Y_UNIT_TEST(ShouldAlterGlobalReplicationWhenKeyRangePartitioningDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true).EnableCdcKeyRangePartitioning(true));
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
              ConsistencySettings {
                Global {}
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(false);

        // when
        TestAlterReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Replication"
            State { Paused {} }
        )");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto desc = DescribePath(runtime, "/MyRoot/Replication");
        TestDescribeResult(desc, {
            NLs::PathExist,
            NLs::ReplicationState(NKikimrReplication::TReplicationState::kPaused),
        });
        UNIT_ASSERT(desc.GetPathDescription().GetReplicationDescription().GetConfig().GetConsistencySettings().HasGlobal());
    }

    TString GlobalConsistencyScheme(const TString& name) {
        return Sprintf(R"(
            Name: "%s"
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
        )", name.c_str());
    }

    Y_UNIT_TEST(ShouldAcceptRepeatedGlobalCreateWhenKeyRangePartitioningDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true).EnableCdcKeyRangePartitioning(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", GlobalConsistencyScheme("Replication"));
        env.TestWaitNotification(runtime, txId);
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(false);

        // when
        TestCreateReplication(runtime, ++txId, "/MyRoot", GlobalConsistencyScheme("Replication"),
            {NKikimrScheme::StatusAlreadyExists});
        env.TestWaitNotification(runtime, txId);

        // then
        const auto desc = DescribePath(runtime, "/MyRoot/Replication");
        TestDescribeResult(desc, {
            NLs::PathExist,
            NLs::Finished,
        });
        UNIT_ASSERT(desc.GetPathDescription().GetReplicationDescription().GetConfig().GetConsistencySettings().HasGlobal());
    }

    Y_UNIT_TEST(ShouldRejectGlobalCreateUnderNewNameWhenKeyRangePartitioningDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true).EnableCdcKeyRangePartitioning(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateReplication(runtime, ++txId, "/MyRoot", GlobalConsistencyScheme("Replication"));
        env.TestWaitNotification(runtime, txId);
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(false);

        // when
        TestCreateReplication(runtime, ++txId, "/MyRoot", GlobalConsistencyScheme("Replication2"),
            {{NKikimrScheme::StatusPreconditionFailed, "GLOBAL consistency level is disabled (EnableCdcKeyRangePartitioning)"}});
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication2"), {
            NLs::PathNotExist,
        });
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

    struct TCredentialAlter {
        TTestBasicRuntime Runtime;
        TTestEnv Env{Runtime, TTestEnvOptions().InitYdbDriver(true).EnableCdcKeyRangePartitioning(true)};
        ui64 TxId = 100;
        ui64 PathId;

        explicit TCredentialAlter(const TString& credentials = R"(OAuthToken { TokenSecretName: "/MyRoot/token" })") {
            TestCreateReplication(Runtime, ++TxId, "/MyRoot", Sprintf(R"(
                Name: "Replication"
                Config {
                    SrcConnectionParams {
                        Endpoint: "localhost:2135"
                        Database: "/Source"
                        %s
                    }
                    Specific { Targets { SrcPath: "/Source/Table" DstPath: "/MyRoot/Table" } }
                    ConsistencySettings { Global { CommitIntervalMilliSeconds: 15000 } }
                }
            )", credentials.c_str()));
            Env.TestWaitNotification(Runtime, TxId);
            PathId = DescribePath(Runtime, "/MyRoot/Replication").GetPathDescription().GetSelf().GetPathId();
        }

        void Alter(const TString& body, TVector<TExpectedResult> expected = {NKikimrScheme::StatusAccepted}) {
            TestAlterReplication(Runtime, ++TxId, "/MyRoot", R"(Name: "Replication" )" + body, expected);
            Env.TestWaitNotification(Runtime, TxId);
        }

        void Credentials(const TString& credentials, TVector<TExpectedResult> expected = {NKikimrScheme::StatusAccepted}) {
            Alter("Config { SrcConnectionParams { " + credentials + " } }", expected);
        }

        NKikimrSchemeOp::TReplicationDescription Read() {
            // DescribePath redacts the whole InitialToken, including its secret reference.
            const auto result = LocalMiniKQL(Runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
                (
                    (let key '('('PathId (Uint64 '%lu))))
                    (return (AsList (SetResult 'Result (SelectRow 'Replications key '('Description)))))
                )
            )", PathId));
            const auto& row = result.GetValue().GetStruct(0).GetOptional();
            UNIT_ASSERT(row.HasOptional());
            NKikimrSchemeOp::TReplicationDescription desc;
            UNIT_ASSERT(desc.ParseFromString(row.GetOptional().GetStruct(0).GetOptional().GetBytes()));
            return desc;
        }
    };

    Y_UNIT_TEST(AlterOAuthToIam) {
        TCredentialAlter test;
        const auto before = test.Read().GetConfig();
        UNIT_ASSERT_VALUES_EQUAL(before.GetSrcConnectionParams().GetOAuthToken().GetTokenSecretName(), "/MyRoot/token");
        const TString iam = R"(IamCredentials {
            ServiceAccountId: "service-account-id"
            InitialToken { TokenSecretName: "/MyRoot/initial-token-secret" }
        })";
        test.Credentials(iam, {{NKikimrScheme::StatusInvalidParameter, "StandBy"}});
        test.Alter("State { Paused {} }");
        test.Credentials(iam);

        const auto check = [&](NKikimrReplication::TReplicationState::StateCase state) {
            const auto stored = test.Read();
            UNIT_ASSERT(stored.GetState().GetStateCase() == state);
            const auto& config = stored.GetConfig();
            const auto& params = config.GetSrcConnectionParams();
            UNIT_ASSERT(params.GetCredentialsCase() == NKikimrReplication::TConnectionParams::kIamCredentials);
            UNIT_ASSERT(!params.HasOAuthToken());
            UNIT_ASSERT_VALUES_EQUAL(params.GetIamCredentials().GetServiceAccountId(), "service-account-id");
            const auto& token = params.GetIamCredentials().GetInitialToken();
            UNIT_ASSERT_VALUES_EQUAL(token.GetTokenSecretName(), "/MyRoot/initial-token-secret");
            UNIT_ASSERT(!token.HasToken());
            UNIT_ASSERT_VALUES_EQUAL(params.GetEndpoint(), "localhost:2135");
            UNIT_ASSERT_VALUES_EQUAL(params.GetDatabase(), "/Source");
            UNIT_ASSERT_VALUES_EQUAL(config.GetSpecific().SerializeAsString(), before.GetSpecific().SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(config.GetConsistencySettings().SerializeAsString(), before.GetConsistencySettings().SerializeAsString());
        };
        check(NKikimrReplication::TReplicationState::kPaused);
        RebootTablet(test.Runtime, TTestTxConfig::SchemeShard, test.Runtime.AllocateEdgeActor());
        test.Alter("State { StandBy {} }");
        check(NKikimrReplication::TReplicationState::kStandBy);
    }

    Y_UNIT_TEST(AlterIamSourceRequiresInitialTokenForDiscovery) {
        TCredentialAlter test(R"(IamCredentials { ServiceAccountId: "account" ResourceId: "original-cloud" })");
        test.Alter("State { Paused {} }");
        test.Credentials(R"(Endpoint: "localhost:2135")");
        const auto before = test.Read().GetConfig().GetSrcConnectionParams();
        UNIT_ASSERT_VALUES_EQUAL(before.GetIamCredentials().GetResourceId(), "original-cloud");
        test.Credentials(R"(IamCredentials { ServiceAccountId: "account" InitialToken {} })");
        UNIT_ASSERT(test.Read().GetConfig().GetSrcConnectionParams().SerializeAsString() == before.SerializeAsString());
        for (const auto* change : {
            R"(Endpoint: "other:2135")", R"(Database: "/Other")", "EnableSsl: true",
            R"(IamCredentials { ServiceAccountId: "other" })",
            R"(IamCredentials { InitialToken { Token: "" } })"
        }) {
            test.Credentials(change, {{NKikimrScheme::StatusInvalidParameter, "INITIAL_TOKEN"}});
            UNIT_ASSERT(test.Read().GetConfig().GetSrcConnectionParams().SerializeAsString() == before.SerializeAsString());
        }
        test.Credentials(R"(Endpoint: "other:2135" IamCredentials { InitialToken { TokenSecretName: "/MyRoot/initial" } })");
        const auto updated = test.Read().GetConfig().GetSrcConnectionParams();
        UNIT_ASSERT_VALUES_EQUAL(updated.GetEndpoint(), "other:2135");
        UNIT_ASSERT(!updated.GetIamCredentials().HasResourceId());
        UNIT_ASSERT_VALUES_EQUAL(updated.GetIamCredentials().GetInitialToken().GetTokenSecretName(), "/MyRoot/initial");
    }

    Y_UNIT_TEST(AlterIamSourceSwitchesToOAuth) {
        TCredentialAlter test(R"(IamCredentials { ServiceAccountId: "account" ResourceId: "original-cloud" })");
        test.Alter("State { Paused {} }");
        test.Credentials(R"(Database: "/Other" OAuthToken { TokenSecretName: "/MyRoot/token" })");
        const auto params = test.Read().GetConfig().GetSrcConnectionParams();
        UNIT_ASSERT_VALUES_EQUAL(params.GetDatabase(), "/Other");
        UNIT_ASSERT(params.HasOAuthToken());
    }

    Y_UNIT_TEST(AlterIamSourceTlsSettings) {
        TCredentialAlter test;
        test.Alter("State { Paused {} }");
        test.Credentials(R"(CaCert: "new-ca")", {{NKikimrScheme::StatusInvalidParameter, "CA_CERT"}});
        test.Credentials(R"(EnableSsl: true CaCert: "old-ca")");
        test.Credentials(R"(CaCert: "new-ca" IamCredentials {
            ServiceAccountId: "account" InitialToken { TokenSecretName: "/MyRoot/initial" }
        })");
        auto params = test.Read().GetConfig().GetSrcConnectionParams();
        UNIT_ASSERT(params.HasIamCredentials());
        UNIT_ASSERT(params.GetEnableSsl());
        UNIT_ASSERT_VALUES_EQUAL(params.GetCaCert(), "new-ca");
        test.Credentials("EnableSsl: false");
        params = test.Read().GetConfig().GetSrcConnectionParams();
        UNIT_ASSERT(!params.GetEnableSsl());
        UNIT_ASSERT(!params.HasCaCert());
        UNIT_ASSERT_VALUES_EQUAL(params.GetIamCredentials().GetInitialToken().GetTokenSecretName(), "/MyRoot/initial");
    }

    Y_UNIT_TEST(AlterPartialIamCredentials) {
        TCredentialAlter test;
        test.Alter("State { Paused {} }");
        test.Credentials(R"(IamCredentials { ServiceAccountId: "account" })",
            {{NKikimrScheme::StatusInvalidParameter, "INITIAL_TOKEN"}});
        test.Credentials(R"(IamCredentials { InitialToken { TokenSecretName: "/MyRoot/initial" } })",
            {{NKikimrScheme::StatusInvalidParameter, "SERVICE_ACCOUNT_ID"}});
        test.Credentials(R"(IamCredentials { ServiceAccountId: "account" InitialToken { TokenSecretName: "" } })",
            {{NKikimrScheme::StatusInvalidParameter, "INITIAL_TOKEN"}});
        test.Credentials(R"(IamCredentials { ServiceAccountId: "account" InitialToken { Token: "test" TokenSecretName: "ref" } })",
            {{NKikimrScheme::StatusInvalidParameter, "INITIAL_TOKEN"}});
        test.Credentials(R"(IamCredentials { ServiceAccountId: "account" ResourceId: "cloud" })",
            {{NKikimrScheme::StatusInvalidParameter, "RESOURCE_ID"}});
        UNIT_ASSERT(test.Read().GetConfig().GetSrcConnectionParams().HasOAuthToken());

        test.Credentials(R"(IamCredentials { ServiceAccountId: "account" InitialToken { TokenSecretName: "/MyRoot/initial" } })");
        test.Credentials(R"(IamCredentials { ServiceAccountId: "" })",
            {{NKikimrScheme::StatusInvalidParameter, "SERVICE_ACCOUNT_ID"}});
        test.Credentials(R"(IamCredentials { InitialToken { Token: "" } })",
            {{NKikimrScheme::StatusInvalidParameter, "INITIAL_TOKEN"}});
        // The gateway serializes an empty InitialToken for a service-account-only ALTER.
        test.Credentials(R"(IamCredentials { ServiceAccountId: "other" InitialToken {} })");
        auto iam = test.Read().GetConfig().GetSrcConnectionParams().GetIamCredentials();
        UNIT_ASSERT_VALUES_EQUAL(iam.GetServiceAccountId(), "other");
        UNIT_ASSERT_VALUES_EQUAL(iam.GetInitialToken().GetTokenSecretName(), "/MyRoot/initial");
        test.Credentials(R"(IamCredentials { InitialToken { Token: "test-token" } })");
        iam = test.Read().GetConfig().GetSrcConnectionParams().GetIamCredentials();
        UNIT_ASSERT_VALUES_EQUAL(iam.GetServiceAccountId(), "other");
        UNIT_ASSERT(iam.GetInitialToken().GetToken() == "test-token");
        UNIT_ASSERT(!iam.GetInitialToken().HasTokenSecretName());
        const auto desc = DescribePath(test.Runtime, "/MyRoot/Replication");
        UNIT_ASSERT(!desc.GetPathDescription().GetReplicationDescription().GetConfig()
            .GetSrcConnectionParams().GetIamCredentials().HasInitialToken());
        test.Credentials(R"(IamCredentials { InitialToken { TokenSecretName: "/MyRoot/next" } })");
        iam = test.Read().GetConfig().GetSrcConnectionParams().GetIamCredentials();
        UNIT_ASSERT_VALUES_EQUAL(iam.GetServiceAccountId(), "other");
        UNIT_ASSERT_VALUES_EQUAL(iam.GetInitialToken().GetTokenSecretName(), "/MyRoot/next");
        UNIT_ASSERT(!iam.GetInitialToken().HasToken());

        test.Credentials(R"(StaticCredentials { PasswordSecretName: "/MyRoot/password" })",
            {{NKikimrScheme::StatusInvalidParameter, "User"}});
        test.Credentials(R"(StaticCredentials { User: "user" PasswordSecretName: "/MyRoot/password" })");
        UNIT_ASSERT_VALUES_EQUAL(test.Read().GetConfig().GetSrcConnectionParams().GetStaticCredentials().GetUser(), "user");
        test.Credentials(R"(OAuthToken { TokenSecretName: "/MyRoot/next-token" })");
        UNIT_ASSERT_VALUES_EQUAL(test.Read().GetConfig().GetSrcConnectionParams().GetOAuthToken().GetTokenSecretName(), "/MyRoot/next-token");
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

    static TString SchemaSyncScheme(const TString& name, const TString& extra = {},
            const TString& endpoint = "localhost:1", bool withTarget = true) {
        const TString endpointField = endpoint ? TString::Join("Endpoint: \"", endpoint, "\" ") : TString();
        return TStringBuilder() << "Name: \"" << name << "\" Config { "
            << "SrcConnectionParams { " << endpointField
            << "Database: \"/Source\" StaticCredentials { User: \"user\" Password: \"pwd\" } } "
            << "Specific { "
            << (withTarget ? "Targets { SrcPath: \"/Source/Dir\" DstPath: \"/MyRoot/Dir\" } " : "")
            << "} " << extra << " }";
    }

    static NKikimrReplication::TReplicationConfig DescribeReplicationConfig(TTestActorRuntime& runtime, const TString& path) {
        const auto desc = DescribePath(runtime, path);
        TestDescribeResult(desc, {NLs::PathExist});
        return desc.GetPathDescription().GetReplicationDescription().GetConfig();
    }

    static bool IsSchemaSyncStored(TTestActorRuntime& runtime, const TString& path) {
        const auto config = DescribeReplicationConfig(runtime, path);
        UNIT_ASSERT(!config.HasSchemaSync() || config.GetSchemaSync().GetEnabled());
        return config.GetSchemaSync().GetEnabled();
    }

    static bool IsFollowTopicsStored(TTestActorRuntime& runtime, const TString& path) {
        const auto config = DescribeReplicationConfig(runtime, path);
        UNIT_ASSERT(!config.GetSchemaSync().GetFollowTopics() || config.GetSchemaSync().GetEnabled());
        return config.GetSchemaSync().GetFollowTopics();
    }

    Y_UNIT_TEST(SchemaSyncModeAtCreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true).EnableCdcKeyRangePartitioning(true));
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableAsyncReplicationSchemaSync(true);
        flags.SetEnableAsyncReplicationSchemaChanges(true);
        runtime.GetAppData().AdministrationAllowedSIDs = {"admin@builtin"};
        ui64 txId = 100;

        const TString forced = "SchemaSync { Enabled: true }";
        auto create = [&](const TString& name, const TString& scheme) {
            TestCreateReplication(runtime, ++txId, "/MyRoot", scheme);
            env.TestWaitNotification(runtime, txId);
            return IsSchemaSyncStored(runtime, "/MyRoot/" + name);
        };

        UNIT_ASSERT(create("Qualified", SchemaSyncScheme("Qualified")));
        UNIT_ASSERT(create("Scan", SchemaSyncScheme("Scan", "Bootstrap: BOOTSTRAP_MODE_SCAN")));
        UNIT_ASSERT(create("ScanRow", SchemaSyncScheme("ScanRow", "InitialScan: true ConsistencySettings { Row {} }")));

        UNIT_ASSERT(!create("Global", SchemaSyncScheme("Global", "ConsistencySettings { Global {} } " + forced)));
        UNIT_ASSERT(!create("NoScan", SchemaSyncScheme("NoScan", "InitialScan: false " + forced)));
        UNIT_ASSERT(!create("Import", SchemaSyncScheme("Import", "Bootstrap: BOOTSTRAP_MODE_IMPORT " + forced)));
        {
            auto* request = CreateReplicationRequest(++txId, "/MyRoot",
                SchemaSyncScheme("Switchover", "Bootstrap: BOOTSTRAP_MODE_SWITCHOVER " + forced));
            request->Record.SetUserToken(NACLib::TUserToken("admin@builtin", {}).SerializeAsString());
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
            TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
            env.TestWaitNotification(runtime, txId);
            UNIT_ASSERT(!IsSchemaSyncStored(runtime, "/MyRoot/Switchover"));
        }
        UNIT_ASSERT(!create("Local", SchemaSyncScheme("Local", forced, "")));
        UNIT_ASSERT(!create("NoTargets", SchemaSyncScheme("NoTargets", forced, "localhost:1", false)));
        UNIT_ASSERT(!create("Everything", R"(
            Name: "Everything"
            Config {
              SrcConnectionParams { Endpoint: "localhost:1" Database: "/Source" }
              Everything {}
              SchemaSync { Enabled: true }
            }
        )"));

        flags.SetEnableAsyncReplicationSchemaChanges(false);
        UNIT_ASSERT(!create("NoSchemaChanges", SchemaSyncScheme("NoSchemaChanges", forced)));
        flags.SetEnableAsyncReplicationSchemaChanges(true);

        flags.SetEnableAsyncReplicationSchemaSync(false);
        UNIT_ASSERT(!create("FlagOff", SchemaSyncScheme("FlagOff", forced)));

        // a later flag change does not touch an existing replication
        UNIT_ASSERT(IsSchemaSyncStored(runtime, "/MyRoot/Qualified"));

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        UNIT_ASSERT(IsSchemaSyncStored(runtime, "/MyRoot/Qualified"));
        UNIT_ASSERT(!IsSchemaSyncStored(runtime, "/MyRoot/Global"));
    }

    Y_UNIT_TEST(SchemaSyncFollowTopicsAtCreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true).EnableCdcKeyRangePartitioning(true));
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableAsyncReplicationSchemaSync(true);
        flags.SetEnableAsyncReplicationSchemaChanges(true);
        ui64 txId = 100;

        const TString forced = "SchemaSync { Enabled: true FollowTopics: true }";
        auto create = [&](const TString& scheme) {
            TestCreateReplication(runtime, ++txId, "/MyRoot", scheme);
            env.TestWaitNotification(runtime, txId);
        };

        flags.SetEnableTopicReplication(true);
        create(SchemaSyncScheme("Topics"));
        UNIT_ASSERT(IsSchemaSyncStored(runtime, "/MyRoot/Topics"));
        UNIT_ASSERT(IsFollowTopicsStored(runtime, "/MyRoot/Topics"));

        create(SchemaSyncScheme("Global", "ConsistencySettings { Global {} } " + forced));
        UNIT_ASSERT(!IsSchemaSyncStored(runtime, "/MyRoot/Global"));
        UNIT_ASSERT(!IsFollowTopicsStored(runtime, "/MyRoot/Global"));

        flags.SetEnableAsyncReplicationSchemaSync(false);
        create(SchemaSyncScheme("FlagOff", forced));
        UNIT_ASSERT(!IsFollowTopicsStored(runtime, "/MyRoot/FlagOff"));
        flags.SetEnableAsyncReplicationSchemaSync(true);

        flags.SetEnableTopicReplication(false);
        create(SchemaSyncScheme("TablesOnly", forced));
        UNIT_ASSERT(IsSchemaSyncStored(runtime, "/MyRoot/TablesOnly"));
        UNIT_ASSERT(!IsFollowTopicsStored(runtime, "/MyRoot/TablesOnly"));

        // a later flag change does not touch an existing replication
        UNIT_ASSERT(IsFollowTopicsStored(runtime, "/MyRoot/Topics"));
        flags.SetEnableTopicReplication(true);
        UNIT_ASSERT(!IsFollowTopicsStored(runtime, "/MyRoot/TablesOnly"));

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        UNIT_ASSERT(IsFollowTopicsStored(runtime, "/MyRoot/Topics"));
        UNIT_ASSERT(!IsFollowTopicsStored(runtime, "/MyRoot/TablesOnly"));
    }

    Y_UNIT_TEST(SchemaSyncFallbackClearsFollowTopics) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableAsyncReplicationSchemaSync(true);
        flags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.SetEnableTopicReplication(true);
        ui64 txId = 100;

        TestCreateReplication(runtime, ++txId, "/MyRoot", SchemaSyncScheme("Synced"));
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(IsFollowTopicsStored(runtime, "/MyRoot/Synced"));

        using namespace NKikimr::NReplication;
        auto observer = runtime.AddObserver<TEvController::TEvAlterReplicationResult>([](const auto& ev) {
            ev->Get()->Record.SetSchemaSyncEnabled(false);
        });
        TestAlterReplication(runtime, ++txId, "/MyRoot", R"(Name: "Synced" State { Paused {} })");
        env.TestWaitNotification(runtime, txId);
        observer.Remove();

        auto check = [&] {
            const auto config = DescribeReplicationConfig(runtime, "/MyRoot/Synced");
            UNIT_ASSERT(!config.GetSchemaSync().GetEnabled());
            UNIT_ASSERT(!config.GetSchemaSync().HasFollowTopics());
        };
        check();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        check();
    }

    Y_UNIT_TEST(SchemaSyncAlterSource) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableAsyncReplicationSchemaSync(true);
        flags.SetEnableAsyncReplicationSchemaChanges(true);
        ui64 txId = 100;

        TestCreateReplication(runtime, ++txId, "/MyRoot", SchemaSyncScheme("Synced"));
        env.TestWaitNotification(runtime, txId);
        flags.SetEnableAsyncReplicationSchemaSync(false);
        TestCreateReplication(runtime, ++txId, "/MyRoot", SchemaSyncScheme("Plain"));
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(IsSchemaSyncStored(runtime, "/MyRoot/Synced"));
        UNIT_ASSERT(!IsSchemaSyncStored(runtime, "/MyRoot/Plain"));

        auto alter = [&](const TString& name, const TString& body, TVector<TExpectedResult> expected = {NKikimrScheme::StatusAccepted}) {
            TestAlterReplication(runtime, ++txId, "/MyRoot", Sprintf("Name: \"%s\" %s", name.c_str(), body.c_str()), expected);
            env.TestWaitNotification(runtime, txId);
        };

        for (const auto& name : {"Synced", "Plain"}) {
            alter(name, "State { Paused {} }");
        }

        const auto refused = TVector<TExpectedResult>{{NKikimrScheme::StatusInvalidParameter, "schema sync"}};
        alter("Synced", R"(Config { SrcConnectionParams { Endpoint: "otherhost:1" } })", refused);
        alter("Synced", R"(Config { SrcConnectionParams { Database: "/Other" } })", refused);
        alter("Synced", R"(Config { SrcConnectionParams { Endpoint: "localhost:1" Database: "/Source" } })");
        alter("Synced", R"(Config { SrcConnectionParams { StaticCredentials { Password: "new" } } })");
        const auto schemaSyncRefused = TVector<TExpectedResult>{{NKikimrScheme::StatusInvalidParameter, "Schema sync"}};
        alter("Synced", R"(Config { SrcConnectionParams { OAuthToken { Token: "token" } } SchemaSync { Enabled: false } })", schemaSyncRefused);
        alter("Synced", R"(Config { SchemaSync { Enabled: false } })", schemaSyncRefused);
        {
            const auto config = DescribeReplicationConfig(runtime, "/MyRoot/Synced");
            UNIT_ASSERT(config.GetSchemaSync().GetEnabled());
            UNIT_ASSERT_VALUES_EQUAL(config.GetSrcConnectionParams().GetEndpoint(), "localhost:1");
            UNIT_ASSERT_VALUES_EQUAL(config.GetSrcConnectionParams().GetDatabase(), "/Source");
        }

        alter("Plain", R"(Config { SchemaSync { Enabled: true } })", schemaSyncRefused);
        alter("Plain", R"(Config { SrcConnectionParams { Endpoint: "otherhost:1" Database: "/Other" } })");
        {
            const auto config = DescribeReplicationConfig(runtime, "/MyRoot/Plain");
            UNIT_ASSERT(!config.HasSchemaSync());
            UNIT_ASSERT_VALUES_EQUAL(config.GetSrcConnectionParams().GetEndpoint(), "otherhost:1");
            UNIT_ASSERT_VALUES_EQUAL(config.GetSrcConnectionParams().GetDatabase(), "/Other");
        }
    }

    Y_UNIT_TEST(SchemaSyncFallbackReport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true));
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableAsyncReplicationSchemaSync(true);
        flags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.SetEnableTopicReplication(true);
        ui64 txId = 100;

        TestCreateReplication(runtime, ++txId, "/MyRoot", SchemaSyncScheme("Synced"));
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(IsFollowTopicsStored(runtime, "/MyRoot/Synced"));

        auto internalAlter = [&](const TString& body, TVector<TExpectedResult> expected) {
            auto* request = AlterReplicationRequest(++txId, "/MyRoot", "Name: \"Synced\" " + body);
            request->Record.MutableTransaction(0)->SetInternal(true);
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
            TestModificationResults(runtime, txId, expected);
            env.TestWaitNotification(runtime, txId);
        };

        const auto refused = TVector<TExpectedResult>{{NKikimrScheme::StatusInvalidParameter, "Schema sync"}};
        internalAlter(R"(Config { SchemaSync { Enabled: true } })", refused);
        internalAlter(R"(Config { SrcConnectionParams { Endpoint: "otherhost:1" } SchemaSync { Enabled: false } })", refused);
        UNIT_ASSERT(IsSchemaSyncStored(runtime, "/MyRoot/Synced"));

        // in StandBy, where user config changes are refused
        internalAlter(R"(Config { SchemaSync { Enabled: false } })", {NKikimrScheme::StatusAccepted});
        internalAlter(R"(Config { SchemaSync { Enabled: false } })", {NKikimrScheme::StatusAccepted});
        auto check = [&] {
            const auto config = DescribeReplicationConfig(runtime, "/MyRoot/Synced");
            UNIT_ASSERT(!config.GetSchemaSync().GetEnabled());
            UNIT_ASSERT(!config.GetSchemaSync().HasFollowTopics());
        };
        check();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        check();

        TestAlterReplication(runtime, ++txId, "/MyRoot", R"(Name: "Synced" State { Paused {} })");
        env.TestWaitNotification(runtime, txId);
        TestAlterReplication(runtime, ++txId, "/MyRoot",
            R"(Name: "Synced" Config { SrcConnectionParams { Endpoint: "otherhost:1" Database: "/Other" } })");
        env.TestWaitNotification(runtime, txId);
        const auto config = DescribeReplicationConfig(runtime, "/MyRoot/Synced");
        UNIT_ASSERT_VALUES_EQUAL(config.GetSrcConnectionParams().GetEndpoint(), "otherhost:1");
        UNIT_ASSERT_VALUES_EQUAL(config.GetSrcConnectionParams().GetDatabase(), "/Other");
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
        TTestEnv Env{Runtime, TTestEnvOptions().InitYdbDriver(true).EnableProtoSourceIdInfo(true).EnableCdcKeyRangePartitioning(true)};
        const ui64 SchemeShard = TTestTxConfig::SchemeShard;
        ui64 TxId = 100;
        NKikimr::TPathId Owner;
        NKikimrSchemeOp::TPathDescription Topic;
        const TString Consumer = "source-consumer";

        using TConfig = NKikimrSchemeOp::TTableReplicationConfig;

        explicit TCdcAttachmentFixture(const char* streamSettings = "") {
            using NKikimr::TPathId;
            TestCreateReplication(Runtime, ++TxId, "/MyRoot", DefaultScheme("Owner"));
            Env.TestWaitNotification(Runtime, TxId);
            Owner = TPathId(SchemeShard, DescribePath(Runtime, "/MyRoot/Owner").GetPathDescription().GetSelf().GetPathId());

            CreateReplica("Table", TConfig::CONSISTENCY_LEVEL_ROW);
            CreateFeed("Feed", [](auto&) {}, NKikimrScheme::StatusAccepted, streamSettings);
            Env.TestWaitNotification(Runtime, TxId);
            Topic = DescribePrivatePath(Runtime, "/MyRoot/Table/Feed/streamImpl", true).GetPathDescription();
        }

        void CreateReplica(const char* name, TConfig::EConsistencyLevel level) {
            auto* create = InternalTransaction(CreateTableRequest(++TxId, "/MyRoot", Sprintf(R"(
                Name: "%s" Columns { Name: "key" Type: "Uint64" } KeyColumnNames: ["key"]
            )", name)));
            auto& replica = *create->Record.MutableTransaction(0)->MutableCreateTable()->MutableReplicationConfig();
            replica.SetMode(TConfig::REPLICATION_MODE_READ_ONLY);
            replica.SetConsistencyLevel(level);
            Owner.ToProto(replica.MutableOwnerPathId());
            AsyncSend(Runtime, SchemeShard, create);
            TestModificationResult(Runtime, TxId);
            Env.TestWaitNotification(Runtime, TxId);
        }

        void CreateFeed(const char* name, const auto& edit, NKikimrScheme::EStatus expected,
                const char* streamSettings = "")
        {
            auto* request = InternalTransaction(CreateCdcStreamRequest(++TxId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription {
                    Name: "%s" Mode: ECdcStreamModeKeysOnly Format: ECdcStreamFormatJson State: ECdcStreamStateDisabled
                    %s
                }
            )", name, streamSettings)));
            auto& tx = *request->Record.MutableTransaction(0);
            Owner.ToProto(tx.MutableExpectedReplicationOwnerPathId());
            edit(tx);

            AsyncSend(Runtime, SchemeShard, request);
            TestModificationResult(Runtime, TxId, expected);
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

        void PrepareHandoff() {
            Attach(NKikimrScheme::StatusAccepted);
            Env.TestWaitNotification(Runtime, TxId);
        }

        auto* DetachRequest(bool activateFeed) {
            auto* request = InternalTransaction(AlterTableRequest(++TxId, "/MyRoot", ""));
            auto& tx = *request->Record.MutableTransaction(0);
            const auto table = DescribePath(Runtime, "/MyRoot/Table").GetPathDescription().GetSelf().GetPathId();
            NKikimr::TPathId(SchemeShard, table).ToProto(tx.MutableAlterTable()->MutablePathId());
            Owner.ToProto(tx.MutableExpectedReplicationOwnerPathId());
            if (activateFeed) {
                const auto feed = DescribePrivatePath(Runtime, "/MyRoot/Table/Feed").GetPathDescription().GetSelf().GetPathId();
                NKikimr::TPathId(SchemeShard, feed).ToProto(tx.MutableAlterTable()->AddActivateCdcStreams());
            } else {
                tx.MutableAlterTable()->MutableReplicationConfig()->SetMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
            }
            return request;
        }

        void CheckFirstNativeWrite() {
            const ui64 key = 42;
            WriteOp(Runtime, SchemeShard, ++TxId, "/MyRoot/Table", 0,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                {1}, TSerializedCellMatrix({TCell::Make(key)}, 1, 1), true);

            const auto& topic = Topic.GetPersQueueGroup();
            UNIT_ASSERT_VALUES_EQUAL(topic.PartitionsSize(), 1);
            const auto& partition = topic.GetPartitions(0);
            auto request = MakeHolder<TEvPersQueue::TEvRequest>();
            auto& part = *request->Record.MutablePartitionRequest();
            part.SetPartition(partition.GetPartitionId());
            auto& read = *part.MutableCmdRead();
            read.SetClientId(NPQ::CLIENTID_WITHOUT_CONSUMER);
            read.SetOffset(0);
            read.SetCount(1);
            read.SetTimeoutMs(10000);
            read.SetExternalOperation(true);

            const auto edge = Runtime.AllocateEdgeActor();
            ForwardToTablet(Runtime, partition.GetTabletId(), edge, request.Release());
            const auto reply = Runtime.GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(edge);
            const auto& result = reply->Get()->Record.GetPartitionResponse().GetCmdReadResult();
            UNIT_ASSERT_VALUES_EQUAL_C(result.ResultSize(), 1, reply->Get()->Record.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResult(0).GetOffset(), 0);
            NJson::TJsonValue record;
            UNIT_ASSERT(NJson::ReadJsonTree(GetDeserializedData(result.GetResult(0).GetData()).GetData(), &record));
            UNIT_ASSERT(record["update"].IsMap());
            UNIT_ASSERT_VALUES_EQUAL(record["key"].GetArraySafe().at(0).GetUIntegerSafe(), key);
        }

        void Split(ui64 boundary) {
            const auto shard = GetTableShards(Runtime, SchemeShard, "/MyRoot/Table").front();
            TestSplitTable(Runtime, ++TxId, "/MyRoot/Table", Sprintf(R"(
                SourceTabletId: %lu SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: %lu } } } }
            )", shard, boundary), {NKikimrScheme::StatusAccepted});
        }

    };

    Y_UNIT_TEST(ShouldCreateFixedCdcMirrorWhenKeyRangeEnabled) {
        // when
        TCdcAttachmentFixture test;

        // then
        TestDescribeResult(DescribePrivatePath(test.Runtime, "/MyRoot/Table/Feed"), {
            NLs::StreamPartitioningMode(NKikimrSchemeOp::ECdcStreamPartitioningModeDirect),
        });
        const auto& config = test.Topic.GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT(!config.GetSplitByPartitionKey());
        UNIT_ASSERT(config.GetPartitionStrategy().GetPartitionStrategyType() == NKikimrPQ::TPQTabletConfig::DISABLED);
    }

    Y_UNIT_TEST(CdcCreationRequiresInternalDisabledStreamAndOwner) {
        TCdcAttachmentFixture test;
        const NKikimr::TPathId other(test.SchemeShard, test.Owner.LocalPathId + 1);
        test.CreateFeed("Other", [&](auto& tx) {
            other.ToProto(tx.MutableExpectedReplicationOwnerPathId());
        }, NKikimrScheme::StatusPreconditionFailed);
        test.CreateFeed("External", [](auto& tx) {
            tx.SetInternal(false);
        }, NKikimrScheme::StatusPreconditionFailed);
        test.CreateFeed("Ready", [](auto& tx) {
            tx.MutableCreateCdcStream()->MutableStreamDescription()->SetState(NKikimrSchemeOp::ECdcStreamStateReady);
        }, NKikimrScheme::StatusPreconditionFailed);
        test.CreateFeed("Missing", [](auto& tx) {
            tx.ClearExpectedReplicationOwnerPathId();
        }, NKikimrScheme::StatusSchemeError);
    }

    Y_UNIT_TEST(CdcCreationChecksReplicaConsistency) {
        using TConfig = NKikimrSchemeOp::TTableReplicationConfig;
        TCdcAttachmentFixture test;
        test.CreateReplica("Unknown", TConfig::CONSISTENCY_LEVEL_UNKNOWN);
        test.CreateFeed("Feed", [](auto& tx) {
            tx.MutableCreateCdcStream()->SetTableName("Unknown");
        }, NKikimrScheme::StatusPreconditionFailed);

        test.CreateReplica("Global", TConfig::CONSISTENCY_LEVEL_GLOBAL);
        test.CreateFeed("Feed", [](auto& tx) {
            tx.MutableCreateCdcStream()->SetTableName("Global");
        }, NKikimrScheme::StatusAccepted);
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
    }

    Y_UNIT_TEST(CdcHandoffRequiresExplicitStreamCommand) {
        using TConfig = NKikimrSchemeOp::TTableReplicationConfig;
        TCdcAttachmentFixture test;
        test.PrepareHandoff();
        test.Runtime.GetAppData().FeatureFlags.SetEnableCdcHandoff(true);

        // A SchemeShard predating ActivateCdcStreams only recognizes the table path and expected owner.
        auto* empty = test.DetachRequest(true);
        empty->Record.MutableTransaction(0)->MutableAlterTable()->ClearActivateCdcStreams();
        AsyncSend(test.Runtime, test.SchemeShard, empty);
        TestModificationResults(test.Runtime, test.TxId, {{NKikimrScheme::StatusInvalidParameter, "No changes specified"}});

        auto* combined = test.DetachRequest(true);
        combined->Record.MutableTransaction(0)->MutableAlterTable()->MutableReplicationConfig()->SetMode(TConfig::REPLICATION_MODE_NONE);
        AsyncSend(test.Runtime, test.SchemeShard, combined);
        TestModificationResults(test.Runtime, test.TxId, {{NKikimrScheme::StatusPreconditionFailed, "only the table path and stream IDs"}});
        TestDescribeResult(DescribePath(test.Runtime, "/MyRoot/Table"), {NLs::ReplicationMode(TConfig::REPLICATION_MODE_READ_ONLY)});
    }

    Y_UNIT_TEST_TWIN(CdcHandoffAdmission, ActivateFeed) {
        using TConfig = NKikimrSchemeOp::TTableReplicationConfig;
        TCdcAttachmentFixture test;
        test.PrepareHandoff();

        AsyncSend(test.Runtime, test.SchemeShard, test.DetachRequest(true));
        TestModificationResults(test.Runtime, test.TxId, {{NKikimrScheme::StatusPreconditionFailed, "EnableCdcHandoff"}});
        TestDescribeResult(DescribePath(test.Runtime, "/MyRoot/Table"), {NLs::ReplicationMode(TConfig::REPLICATION_MODE_READ_ONLY)});

        test.Runtime.GetAppData().FeatureFlags.SetEnableCdcHandoff(ActivateFeed);
        NActors::TBlockEvents<NKikimr::TEvDataShard::TEvProposeTransactionResult> prepared(test.Runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTxId() == test.TxId
                && ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED;
        });
        AsyncSend(test.Runtime, test.SchemeShard, test.DetachRequest(ActivateFeed));
        TestModificationResult(test.Runtime, test.TxId);
        test.Runtime.WaitFor("prepared detach", [&] { return !prepared.empty(); });

        test.Runtime.GetAppData().FeatureFlags.SetEnableCdcHandoff(false);
        const auto shardId = prepared.front()->Get()->Record.GetOrigin();
        RebootTablet(test.Runtime, shardId, test.Runtime.AllocateEdgeActor());
        if (ActivateFeed) {
            RebootTablet(test.Runtime, test.SchemeShard, test.Runtime.AllocateEdgeActor());
        }
        prepared.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        TestDescribeResult(DescribePath(test.Runtime, "/MyRoot/Table"), {NLs::ReplicationMode(TConfig::REPLICATION_MODE_NONE)});
        TestDescribeResult(DescribePrivatePath(test.Runtime, "/MyRoot/Table/Feed"), {
            NLs::StreamState(ActivateFeed ? NKikimrSchemeOp::ECdcStreamStateReady : NKikimrSchemeOp::ECdcStreamStateDisabled),
        });
        if (ActivateFeed) {
            test.CheckFirstNativeWrite();
        }
    }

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
            NLs::StreamPartitioningMode(NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange),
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
