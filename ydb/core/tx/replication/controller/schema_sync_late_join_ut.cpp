#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(SchemaSyncLateJoin) {
    Y_UNIT_TEST(LateTableJoinsWithRowsAndLaterWrites) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (1u, "a"u), (2u, "b"u);)");

        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/late") == R"([[[1u];["a"]];[[2u];["b"]]])";
        }, "initial scan of the late table");

        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (3u, "c"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/late") == R"([[[1u];["a"]];[[2u];["b"]];[[3u];["c"]]])";
        }, "later writes");

        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().ObjectsSize(), 0);
        UNIT_ASSERT(desc.GetState().HasStandBy());
    }

    Y_UNIT_TEST(LateTableInNestedDirectoryWithSyncIndex) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, R"(CREATE TABLE `/Root/src/a/b/x` (
            key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_value GLOBAL SYNC ON (value));)");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/a/b/x` (key, value) VALUES (1u, "a"u), (2u, "b"u);)");

        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/a/b/x/by_value/indexImplTable") == R"([[[1u];["a"]];[[2u];["b"]]])"
                || env.Read(env.Destination, "/Root/dst/a/b/x/by_value/indexImplTable") == R"([[["a"];[1u]];[["b"];[2u]]])";
        }, "index impl table of the late table");
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());
    }

    Y_UNIT_TEST(ForeignTableAtDestinationBlocksJoin) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.ExecData(env.Destination, R"(UPSERT INTO `/Root/dst/late` (key, value) VALUES (7u, "mine"u);)");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            for (const auto& object : desc.GetSchemaSync().GetObjects()) {
                if (object.GetSrcPath() == "/Root/src/late"
                    && object.GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED)
                {
                    return true;
                }
            }
            return false;
        }, "blocked object");

        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/late"), R"([[[7u];["mine"]]])");
        env.WaitFor([&] {
            return env.Describe().TargetsSize() == 0
                && env.Source.GetDescription("/Root/src/late").GetPathDescription().GetTable().CdcStreamsSize() == 0;
        }, "blocked target and its changefeed removed");

        // A blocked join backs off: no changefeed is created again for the next rounds.
        env.WaitRound();
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Source.GetDescription("/Root/src/late").GetPathDescription().GetTable().CdcStreamsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/late"), R"([[[7u];["mine"]]])");
    }
}

}
