#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

namespace {

const TString CreateT1 = "CREATE TABLE `/Root/src/t1` (key Uint32, value Utf8, PRIMARY KEY (key));";
const TString CreateDir = "CREATE TABLE `/Root/src/d/t2` (key Uint32, value Utf8, PRIMARY KEY (key));";

THashSet<TString> TargetDstPaths(const NKikimrReplication::TEvDescribeReplicationResult& desc) {
    THashSet<TString> paths;
    for (const auto& target : desc.GetTargets()) {
        paths.insert(target.GetDstPath());
    }
    return paths;
}

bool StoredSchemaSync(TSchemaSyncEnv& env) {
    return env.Destination.GetDescription(TSchemaSyncEnv::ReplicationPath)
        .GetPathDescription().GetReplicationDescription().GetConfig().GetSchemaSync().GetEnabled();
}

void AlterSourceEndpoint(TSchemaSyncEnv& env) {
    NKikimrSchemeOp::TReplicationDescription source;
    source.MutableConfig()->MutableSrcConnectionParams()->SetEndpoint(TSchemaSyncEnv::UnreachableEndpoint);
    UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(source), NKikimrScheme::StatusAccepted);
    const auto config = env.Destination.GetDescription(TSchemaSyncEnv::ReplicationPath)
        .GetPathDescription().GetReplicationDescription().GetConfig();
    UNIT_ASSERT_VALUES_EQUAL(config.GetSrcConnectionParams().GetEndpoint(), TSchemaSyncEnv::UnreachableEndpoint);
}

}

Y_UNIT_TEST_SUITE(SchemaSyncRounds) {
    Y_UNIT_TEST_TWIN(DiscoverTableWithChangefeed, Directory) {
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.FeatureFlags.SetEnableCdcReplication(true);
        flags.FeatureFlags.SetEnableCdcHandoff(true);
        flags.FeatureFlags.SetEnableTopicReplication(true);
        flags.FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);
        const TString addFeed = "ALTER TABLE `/Root/src/t1` ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES');";
        TSchemaSyncEnv env(true, flags, {CreateT1, addFeed}, Directory ? "/Root/src" : "/Root/src/t1");

        const TString table = Directory ? "/Root/dst/t1" : "/Root/dst";
        const auto mirrored = [&] {
            const auto topic = env.Destination.GetDescription(table + "/feed/streamImpl").GetPathDescription();
            return topic.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom();
        };
        env.WaitFor(mirrored, "changefeed mirror");
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().HasSchemaSync(), Directory);
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 2);

        if (Directory) {
            env.RebootController();
            env.Exec(env.Source, "DROP TABLE `/Root/src/t1`;");
            env.WaitFor([&] {
                return !env.Describe().TargetsSize() && !env.Destination.GetDescription(TSchemaSyncEnv::ReplicationPath)
                    .GetPathDescription().GetReplicationDescription().GetManagesChangefeeds();
            }, "table and changefeed removal");

            env.Exec(env.Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
            env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
            env.Exec(env.Source, CreateT1);
            env.Exec(env.Source, addFeed);
            env.Exec(env.Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
            env.WaitFor(mirrored, "changefeed on a re-created table");
        }
    }

    Y_UNIT_TEST(InitialRoundIsTheDiscovery) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1, CreateDir});

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetSchemaSync().GetInitialRoundDone();
        }, "initial round");

        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().ObjectsSize(), 0); // all active
        const auto paths = TargetDstPaths(desc);
        UNIT_ASSERT_C(paths.contains("/Root/dst/t1") && paths.contains("/Root/dst/d/t2"), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 2);

        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/d/t2") == "[]"; }, "destination table");
    }

    Y_UNIT_TEST(EmptyScopeStartsAndStaysEmptyAfterReboot) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 0);

        env.RebootController();
        env.WaitRound();
        const auto desc = env.Describe();
        UNIT_ASSERT(desc.GetSchemaSync().GetInitialRoundDone());
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 0);
    }

    Y_UNIT_TEST(RoundsKeepTargetsStableAcrossReboot) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1});
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1; }, "initial target");

        // A discoverer started beside the catalog after a reboot would add a second target (H8).
        env.RebootController();
        env.WaitRound();
        env.WaitRound();
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
    }

    Y_UNIT_TEST(UnfinishedOrOtherKindsAreNotObjects) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {
            CreateT1,
            "CREATE TOPIC `/Root/src/topic`;",
        });
        const auto desc = env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
        bool topicReported = false;
        for (const auto& path : desc.GetSchemaSync().GetNotReplicated()) {
            topicReported |= path.EndsWith("/topic");
        }
        UNIT_ASSERT_C(topicReported, desc.ShortDebugString());
    }

    Y_UNIT_TEST(IdleRoundSkipsTheWalk) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1});
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == "[]"; }, "initial set replicated");

        // Our own changefeed and its initial scan move the source version for a while; wait until rounds stop walking.
        TString walk;
        ui32 quiet = 0;
        env.WaitFor([&] {
            const auto desc = env.WaitRound();
            UNIT_ASSERT_C(!desc.GetSchemaSync().HasRoundIssue(), desc.ShortDebugString());
            const auto current = desc.GetSchemaSync().GetLastWalkTime().ShortDebugString();
            quiet = current == walk ? quiet + 1 : 0;
            walk = current;
            return quiet >= 3;
        }, "idle rounds without a walk");

        auto desc = env.Describe();
        UNIT_ASSERT(desc.GetSchemaSync().HasVersion());
        const auto version = desc.GetSchemaSync().GetVersion();

        // After a restart the scope coverage is unknown: the first round walks, later ones skip again.
        env.RebootController();
        desc = env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetVersion(), version);
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 1);
        walk = desc.GetSchemaSync().GetLastWalkTime().ShortDebugString();
        env.WaitRound();
        desc = env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetLastWalkTime().ShortDebugString(), walk);

        env.Exec(env.Source, "CREATE TABLE `/Root/src/t2` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetObjectCount() == 2; }, "walk after a version change");
        desc = env.Describe();
        UNIT_ASSERT_GT(desc.GetSchemaSync().GetVersion(), version);
        UNIT_ASSERT_VALUES_UNEQUAL(desc.GetSchemaSync().GetLastWalkTime().ShortDebugString(), walk);
    }

    Y_UNIT_TEST(RootThatIsATableFallsBackToFixedSet) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1}, "/Root/src/t1");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return !desc.HasSchemaSync() && desc.TargetsSize() == 1;
        }, "fallback to the plain mode");

        env.RebootController();
        const auto desc = env.Describe();
        UNIT_ASSERT(!desc.HasSchemaSync());
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 1);
    }

    Y_UNIT_TEST(FallbackAllowsSourceChange) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {CreateT1}, "/Root/src/t1");
        const auto storedSchemaSync = [&] { return StoredSchemaSync(env); };
        env.WaitFor([&] { return !env.Describe().HasSchemaSync(); }, "fallback to the plain mode");
        env.WaitFor([&] { return !storedSchemaSync(); }, "fallback reported to SchemeShard");

        env.RebootController();
        env.RebootDestinationTablet(env.DestinationSchemeShard());

        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        UNIT_ASSERT(!storedSchemaSync());

        env.RebootDestinationTablet(env.DestinationSchemeShard());
        UNIT_ASSERT(!storedSchemaSync());

        AlterSourceEndpoint(env);
        UNIT_ASSERT(!env.Describe().HasSchemaSync());
    }

    // Rounds fail on a missing root and keep running while paused until the first one completes.
    void PauseBeforeFirstRound(TSchemaSyncEnv& env) {
        env.WaitFor([&] { return env.Describe().GetSchemaSync().HasRoundIssue(); }, "failed round");
        NKikimrSchemeOp::TReplicationDescription pause;
        pause.MutableState()->MutablePaused();
        UNIT_ASSERT_VALUES_EQUAL(env.AlterReplication(pause), NKikimrScheme::StatusAccepted);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        UNIT_ASSERT(StoredSchemaSync(env));
    }

    Y_UNIT_TEST(FallbackAfterPauseAllowsSourceChange) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src/t1");
        PauseBeforeFirstRound(env);

        env.Exec(env.Source, CreateT1);
        env.WaitFor([&] { return !env.Describe().HasSchemaSync(); }, "fallback while paused");
        env.WaitFor([&] { return !StoredSchemaSync(env); }, "fallback reported to SchemeShard");

        AlterSourceEndpoint(env);
        UNIT_ASSERT(!env.Describe().HasSchemaSync());
    }

    // The stored config of a controller that fell back but did not tell SchemeShard.
    Y_UNIT_TEST(FallbackReportedAfterRestart) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src/t1");
        PauseBeforeFirstRound(env);

        const auto rid = env.GetReplicationId();
        const auto row = env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'R (SelectRow 'Replications key '('Config)))))
        ))", rid)).GetValue().GetStruct(0).GetOptional().GetOptional();
        NKikimrReplication::TReplicationConfig config;
        UNIT_ASSERT(config.ParseFromString(row.GetStruct(0).GetOptional().GetBytes()));
        UNIT_ASSERT(config.GetSchemaSync().GetEnabled());
        config.MutableSchemaSync()->SetEnabled(false);
        TStringBuilder escaped;
        for (const unsigned char c : config.SerializeAsString()) {
            escaped << Sprintf("\\x%02x", c);
        }
        env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications key '('('Config (String '"%s"))))))
        ))", rid, escaped.c_str()));
        UNIT_ASSERT(StoredSchemaSync(env));

        env.RebootController();
        UNIT_ASSERT(!env.Describe().HasSchemaSync());
        env.WaitFor([&] { return !StoredSchemaSync(env); }, "fallback reported after the restart");
        AlterSourceEndpoint(env);
    }
}

}
