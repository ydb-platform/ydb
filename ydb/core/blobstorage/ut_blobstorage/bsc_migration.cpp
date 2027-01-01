#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <ydb/core/protos/tx_proxy.pb.h>

#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>

Y_UNIT_TEST_SUITE(BSCMigration) {
    using TColor = NKikimrBlobStorage::TPDiskSpaceColor;

    void AssertDatabaseSpaceSettings(TEnvironmentSetup& env, TColor::E block, TColor::E unblock, bool separateErrors) {
        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableReadSettings();
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
        const auto& settings = response.GetStatus(0).GetSettings();
        UNIT_ASSERT_VALUES_EQUAL(settings.DatabaseSpaceBlockColorSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.DatabaseSpaceUnblockColorSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetDatabaseSpaceBlockColor(0), block);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetDatabaseSpaceUnblockColor(0), unblock);
        UNIT_ASSERT_VALUES_EQUAL(settings.EnableSeparateDatabaseSpaceErrorsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetEnableSeparateDatabaseSpaceErrors(0), separateErrors);
    }

    Y_UNIT_TEST(DatabaseSpaceThresholdsForNewCluster) {
        TEnvironmentSetup env{{.NodeCount = 1}};
        AssertDatabaseSpaceSettings(env, TColor::YELLOW, TColor::LIGHT_YELLOW, true);

        env.RebootTablet(env.TabletId, TDuration::Seconds(5));
        AssertDatabaseSpaceSettings(env, TColor::YELLOW, TColor::LIGHT_YELLOW, true);
    }

    Y_UNIT_TEST(SeparateDatabaseSpaceErrorsDisabledInConfig) {
        TEnvironmentSetup env{{
            .NodeCount = 1,
            .ConfigPreprocessor = [](ui32, TNodeWardenConfig& conf) {
                conf.BlobStorageConfig->MutableBscSettings()->SetEnableSeparateDatabaseSpaceErrors(false);
            },
        }};
        env.Sim(TDuration::Seconds(5));
        AssertDatabaseSpaceSettings(env, TColor::YELLOW, TColor::LIGHT_YELLOW, false);
    }

    Y_UNIT_TEST(DatabaseSpaceThresholdsForExistingCluster) {
        // Local MiniKQL needs a function registry, which TTestActorSystem does not provide; it must outlive env.
        const auto functionRegistry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());
        TEnvironmentSetup env{{.NodeCount = 1}};
        env.Runtime->GetNode(env.Settings.ControllerNodeId)->AppData->FunctionRegistry = functionRegistry.Get();
        env.CreateBoxAndPool(1, 1);

        // Simulate a State row without any database space settings.
        const TActorId sender = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId, __FILE__, __LINE__);
        auto request = std::make_unique<TEvTablet::TEvLocalMKQL>();
        request->Record.MutableProgram()->MutableProgram()->SetText(R"(
            (
                (return (AsList
                    (UpdateRow 'State
                        '('('FixedKey (Bool 'true)))
                        '('('DatabaseSpaceBlockColor) '('DatabaseSpaceUnblockColor) '('EnableSeparateDatabaseSpaceErrors)))
                ))
            )
        )");
        env.Runtime->SendToPipe(env.TabletId, sender, request.release(), 0, TTestActorSystem::GetPipeConfigWithRetries());
        const auto response = env.WaitForEdgeActorEvent<TEvTablet::TEvLocalMKQLResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), NKikimrProto::OK,
            response->Get()->Record.DebugString());

        env.RebootTablet(env.TabletId, TDuration::Seconds(5));
        AssertDatabaseSpaceSettings(env, TColor::GREEN, TColor::GREEN, false);

        env.RebootTablet(env.TabletId, TDuration::Seconds(5));
        AssertDatabaseSpaceSettings(env, TColor::GREEN, TColor::GREEN, false);

        // A cluster may already have blocking enabled with no stored reporting mode.
        NKikimrBlobStorage::TConfigRequest update;
        auto* settings = update.AddCommand()->MutableUpdateSettings();
        settings->AddDatabaseSpaceBlockColor(TColor::YELLOW);
        settings->AddDatabaseSpaceUnblockColor(TColor::LIGHT_YELLOW);
        const auto result = env.Invoke(update);
        UNIT_ASSERT_C(result.GetSuccess(), result.GetErrorDescription());
        env.RebootTablet(env.TabletId, TDuration::Seconds(5));
        AssertDatabaseSpaceSettings(env, TColor::YELLOW, TColor::LIGHT_YELLOW, false);
    }

    Y_UNIT_TEST(DatabaseSpaceThresholdsPreserveExplicitSettings) {
        TEnvironmentSetup env{{.NodeCount = 1}};
        for (const auto& [block, unblock, separateErrors] : {std::tuple{TColor::RED, TColor::ORANGE, true},
                std::tuple{TColor::GREEN, TColor::GREEN, false}}) {
            NKikimrBlobStorage::TConfigRequest request;
            auto* settings = request.AddCommand()->MutableUpdateSettings();
            settings->AddDatabaseSpaceBlockColor(block);
            settings->AddDatabaseSpaceUnblockColor(unblock);
            settings->AddEnableSeparateDatabaseSpaceErrors(separateErrors);
            const auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());

            env.RebootTablet(env.TabletId, TDuration::Seconds(5));
            AssertDatabaseSpaceSettings(env, block, unblock, separateErrors);
        }
    }

    Y_UNIT_TEST(RestartBeforeCompatibilityInfoUpdate) {
        TFeatureFlags ff;
        ff.SetBsControllerRestartBeforeCompatibilityInfoUpdate(true);
        TEnvironmentSetup env{{
            .NodeCount = 1,
            .Erasure = TBlobStorageGroupType::ErasureNone,
            .FeatureFlags = std::move(ff),
        }};

        auto compatibilityInfo = MakeCompatibilityInfo(TVersion{ 26, 1, 1, 0 },
                NKikimrConfig::TCompatibilityRule::BlobStorageController);

        TCompatibilityInfoTest::Reset(&compatibilityInfo);
        env.Sim(TDuration::Seconds(30));

        env.RebootTablet(env.TabletId, TDuration::Seconds(5));
    
        env.CreateBoxAndPool(1, 1);
    }

}
