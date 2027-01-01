#include <ydb/core/base/path.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

// Tests for EnableMergedCreatePartsStep: all parts of a multi-part
// scheme operation stay in CreateParts (or are held before their first
// ConfigureParts progress) until every part's tablets are created.
Y_UNIT_TEST_SUITE(TMergedCreatePartsStepTests) {
    Y_UNIT_TEST(HoldsConfigurePartsUntilAllTabletsCreated) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMergedCreatePartsStep(true));
        ui64 txId = 100;

        size_t proposeCount = 0;
        auto proposeObserver = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr&) { ++proposeCount; }
        );

        TBlockEvents<TEvHive::TEvCreateTabletReply> blockedReplies(runtime);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "indexed" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "UserDefinedIndex"
                KeyColumnNames: ["indexed"]
                Type: EIndexTypeGlobalAsync
            }
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReplies.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        blockedReplies.Unblock(1);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        blockedReplies.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_GT(proposeCount, 0);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndex"), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalAsync),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
    }

    Y_UNIT_TEST(HoldsAtTablePartWhileStreamTabletPending) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableProtoSourceIdInfo(true)
            .EnableMergedCreatePartsStep(true));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        size_t proposeCount = 0;
        auto proposeObserver = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr&) { ++proposeCount; }
        );

        TBlockEvents<TEvHive::TEvCreateTabletReply> blockedReplies(runtime);

        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
                Name: "Stream"
                Mode: ECdcStreamModeKeysOnly
                Format: ECdcStreamFormatProto
            }
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_GT(blockedReplies.size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        blockedReplies.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_GT(proposeCount, 0);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::PathExist,
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });
    }

    Y_UNIT_TEST(RestartWhileGated) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMergedCreatePartsStep(true));
        ui64 txId = 100;

        size_t proposeCount = 0;
        auto proposeObserver = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr&) { ++proposeCount; }
        );

        TBlockEvents<TEvHive::TEvCreateTabletReply> blockedReplies(runtime);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "indexed" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "UserDefinedIndex"
                KeyColumnNames: ["indexed"]
                Type: EIndexTypeGlobalAsync
            }
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReplies.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.SimulateSleep(TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        blockedReplies.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndex"), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
    }

    Y_UNIT_TEST(PartiallyAckedRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMergedCreatePartsStep(true));
        ui64 txId = 100;

        size_t proposeCount = 0;
        auto proposeObserver = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr&) { ++proposeCount; }
        );

        TBlockEvents<TEvHive::TEvCreateTabletReply> blockedReplies(runtime);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "indexed" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "UserDefinedIndex"
                KeyColumnNames: ["indexed"]
                IndexImplTableDescriptions {
                    SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 1 } } } }
                }
            }
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReplies.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        blockedReplies.Unblock(1);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        blockedReplies.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndex"), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
    }

    Y_UNIT_TEST(DuplicateReplyWhileParked) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMergedCreatePartsStep(true));
        ui64 txId = 100;

        size_t proposeCount = 0;
        auto proposeObserver = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr&) { ++proposeCount; }
        );

        TBlockEvents<TEvHive::TEvCreateTabletReply> blockedReplies(runtime);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "indexed" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "UserDefinedIndex"
                KeyColumnNames: ["indexed"]
                IndexImplTableDescriptions {
                    SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 1 } } } }
                }
            }
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReplies.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        auto dupRecord = blockedReplies.front()->Get()->Record;
        blockedReplies.Unblock(1);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor(),
            new TEvHive::TEvCreateTabletReply(
                dupRecord.GetStatus(),
                dupRecord.GetOwner(),
                dupRecord.GetOwnerIdx(),
                dupRecord.GetTabletID(),
                dupRecord.GetOrigin(),
                dupRecord.GetErrorReason()
            )
        );
        runtime.SimulateSleep(TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        blockedReplies.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndex"), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
    }

    // The wake of a parked part must not re-request created tablets from
    // Hive, and a part's transition after the gate opens must not re-run
    // a sibling already in ConfigureParts (duplicate datashard proposals).
    Y_UNIT_TEST(NoHiveResendNorDuplicateProposeOnWake) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMergedCreatePartsStep(true));
        ui64 txId = 100;

        size_t createRequestCount = 0;
        auto createRequestObserver = runtime.AddObserver<TEvHive::TEvCreateTablet>(
            [&](TEvHive::TEvCreateTablet::TPtr&) { ++createRequestCount; }
        );

        size_t proposeCount = 0;
        auto proposeObserver = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr&) { ++proposeCount; }
        );

        TBlockEvents<TEvHive::TEvCreateTabletReply> blockedReplies(runtime);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "indexed" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "UserDefinedIndex"
                KeyColumnNames: ["indexed"]
                Type: EIndexTypeGlobalAsync
            }
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReplies.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(createRequestCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        blockedReplies.Unblock(1);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(createRequestCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        blockedReplies.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(createRequestCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 2);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndex"), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
    }

    Y_UNIT_TEST(ForceDropWhileGated) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMergedCreatePartsStep(true));
        ui64 txId = 100;

        size_t proposeCount = 0;
        auto proposeObserver = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr&) { ++proposeCount; }
        );

        TBlockEvents<TEvHive::TEvCreateTabletReply> blockedReplies(runtime);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "indexed" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "UserDefinedIndex"
                KeyColumnNames: ["indexed"]
                Type: EIndexTypeGlobalAsync
            }
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReplies.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        auto describe = DescribePrivatePath(runtime, "/MyRoot/Table");
        ui64 tablePathId = describe.GetPathDescription().GetSelf().GetPathId();

        // Let one part drain and park under the closed gate.
        blockedReplies.Unblock(1);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        ui64 dropTxId = ++txId;
        AsyncForceDropUnsafe(runtime, dropTxId, tablePathId);
        runtime.SimulateSleep(TDuration::Seconds(1));

        blockedReplies.Stop().Unblock();
        env.TestWaitNotification(runtime, {txId, dropTxId});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table"), {
            NLs::PathNotExist,
        });
    }

    Y_UNIT_TEST(FlagOnMidFlightDoesNotAffectStartedOp) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        size_t proposeCount = 0;
        auto proposeObserver = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr&) { ++proposeCount; }
        );

        TBlockEvents<TEvHive::TEvCreateTabletReply> blockedReplies(runtime);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "indexed" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "UserDefinedIndex"
                KeyColumnNames: ["indexed"]
                Type: EIndexTypeGlobalAsync
            }
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReplies.size(), 2);

        // Enable the flag mid-flight: the operation keeps the policy it was
        // proposed under, so the legacy per-part behavior continues.
        runtime.GetAppData().FeatureFlags.SetEnableMergedCreatePartsStep(true);

        blockedReplies.Unblock(1);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_GT(proposeCount, 0);

        blockedReplies.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndex"), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
    }

    Y_UNIT_TEST(FlagOffMidFlightCompletesByCapturedPolicy) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMergedCreatePartsStep(true));
        ui64 txId = 100;

        size_t proposeCount = 0;
        auto proposeObserver = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr&) { ++proposeCount; }
        );

        TBlockEvents<TEvHive::TEvCreateTabletReply> blockedReplies(runtime);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "indexed" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "UserDefinedIndex"
                KeyColumnNames: ["indexed"]
                Type: EIndexTypeGlobalAsync
            }
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReplies.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        blockedReplies.Unblock(1);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(proposeCount, 0);

        // Disable the flag mid-flight: the operation keeps the policy it was
        // proposed under, so the parked part still wakes and the operation
        // completes without a restart.
        runtime.GetAppData().FeatureFlags.SetEnableMergedCreatePartsStep(false);

        blockedReplies.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_GT(proposeCount, 0);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndex"), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
    }

    Y_UNIT_TEST(LegacyBehaviorWhenDisabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        size_t proposeCount = 0;
        auto proposeObserver = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>(
            [&](TEvDataShard::TEvProposeTransaction::TPtr&) { ++proposeCount; }
        );

        TBlockEvents<TEvHive::TEvCreateTabletReply> blockedReplies(runtime);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "indexed" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "UserDefinedIndex"
                KeyColumnNames: ["indexed"]
                Type: EIndexTypeGlobalAsync
            }
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReplies.size(), 2);

        blockedReplies.Unblock(1);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_GT(proposeCount, 0);

        blockedReplies.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndex"), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
    }
}
