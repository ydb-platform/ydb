#include "replication.h"
#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/join.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {

namespace {

void ExpectCounters(TSchemaSyncEnv& env, ui64 failedTargets, ui64 notReplicated, ui64 blocked, ui64 pending) {
    env.WaitFor([&] {
        auto counters = env.Counters();
        return counters["SchemaSyncFailedTargets"] == failedTargets
            && counters["SchemaSyncNotReplicatedObjects"] == notReplicated
            && counters["SchemaSyncBlockedObjects"] == blocked
            && counters["SchemaSyncPendingObjects"] == pending;
    }, Sprintf("schema sync counters %lu/%lu/%lu/%lu", failedTargets, notReplicated, blocked, pending));
}

void SetState(TSchemaSyncEnv& env, TStringBuf state) {
    env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
        << "` SET (STATE = '" << state << "');");
}

ui32 TargetColumn(TSchemaSyncEnv& env, ui64 tid, TStringBuf table, TStringBuf key, TStringBuf column) {
    const auto row = env.LocalQuery(Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('%s (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow '%s key '('%s)))))
    ))", env.GetReplicationId(), TString(key).c_str(), tid, TString(table).c_str(), TString(column).c_str()))
        .GetValue().GetStruct(0).GetOptional();
    return row.HasOptional() ? row.GetOptional().GetStruct(0).GetOptional().GetUint32() : 0;
}

ui64 StoredNotReplicatedCount(TSchemaSyncEnv& env) {
    const auto row = env.LocalQuery(Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu))))
        (return (AsList (SetResult 'R (SelectRow 'SchemaSync key '('NotReplicatedCount)))))
    ))", env.GetReplicationId())).GetValue().GetStruct(0).GetOptional();
    return row.HasOptional() ? row.GetOptional().GetStruct(0).GetOptional().GetUint64() : 0;
}

// An older controller stored only the count, no list.
void WriteLegacyNotReplicatedCount(TSchemaSyncEnv& env, ui64 count) {
    env.LocalQuery(Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu))))
        (return (AsList (UpdateRow 'SchemaSync key '('('InitialRoundDone (Bool 'true)) '('NotReplicatedCount (Uint64 '%lu))))))
    ))", env.GetReplicationId(), count));
}

TVector<TString> Warnings(TSchemaSyncEnv& env) {
    const auto desc = env.Describe();
    UNIT_ASSERT_C(desc.GetState().HasStandBy(), desc.ShortDebugString());
    TVector<TString> warnings;
    for (const auto& issue : desc.GetState().GetStandBy().GetIssues()) {
        UNIT_ASSERT_VALUES_EQUAL(issue.severity(), ui32(NYdb::NIssue::ESeverity::Warning));
        warnings.push_back(issue.message());
    }
    return warnings;
}

}

Y_UNIT_TEST_SUITE(SchemaSyncSensors) {
    Y_UNIT_TEST(DegradedStateIsCountedAndWarned) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src", TSchemaSyncEnv::UnreachableEndpoint);
        const ui64 rid = env.GetReplicationId();
        env.LocalQuery(Sprintf(R"((
            (let sync (UpdateRow 'SchemaSync '('('ReplicationId (Uint64 '%lu)))
                '('('Version (Uint64 '42)) '('InitialRoundDone (Bool 'true)) '('RoundIssue (Utf8 '"listing failed"))
                  '('NextObjectId (Uint64 '4)))))
            (let active (UpdateRow 'SchemaObjects '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '1)))
                '('('SrcPath (Utf8 '"/Root/src/a")) '('DstPath (Utf8 '"/Root/dst/a")) '('SrcIdentity (String '"100"))
                  '('State (Uint8 '2)) '('TargetId (Uint64 '1)) '('NotReplicatedIndexes (Utf8 '"x/y")))))
            (let blocked (UpdateRow 'SchemaObjects '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '2)))
                '('('SrcPath (Utf8 '"/Root/src/b")) '('DstPath (Utf8 '"/Root/dst/b")) '('SrcIdentity (String '"200"))
                  '('State (Uint8 '3)) '('Issue (Utf8 '"occupied")))))
            (let pending (UpdateRow 'SchemaObjects '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '3)))
                '('('SrcPath (Utf8 '"/Root/src/c")) '('DstPath (Utf8 '"/Root/dst/c")) '('SrcIdentity (String '"300"))
                  '('State (Uint8 '1)))))
            (let target (UpdateRow 'Targets '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '1)))
                '('('Kind (Uint8 '%u)) '('SrcPath (Utf8 '"/Root/src/a")) '('DstPath (Utf8 '"/Root/dst/a"))
                  '('DstState (Uint8 '%u)) '('Issue (Utf8 '"Create dst error")) '('SrcIsImpl (Bool 'false)))))
            (let stream (UpdateRow 'SrcStreams '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '1)))
                '('('Name (Utf8 '"replicationFeed1")) '('State (Uint8 '%u)))))
            (let replication (UpdateRow 'Replications '('('Id (Uint64 '%lu))) '('('NextTargetId (Uint64 '2)))))
            (return (AsList sync active blocked pending target stream replication))
        ))", rid, rid, rid, rid, rid, ui32(TReplication::ETargetKind::Table), ui32(TReplication::EDstState::Error),
            rid, ui32(TReplication::EStreamState::Ready), rid));
        ExpectCounters(env, 0, 0, 0, 0);

        env.RebootController();
        ExpectCounters(env, 1, 2, 1, 1);
        const auto warnings = Warnings(env);
        UNIT_ASSERT_VALUES_EQUAL_C(warnings.size(), 2, JoinSeq("; ", warnings));
        UNIT_ASSERT_VALUES_EQUAL(warnings[0], "Schema sync degraded: 1 target(s) failed");
        UNIT_ASSERT_STRING_CONTAINS(warnings[1], "Schema sync round failed: ");

        NYdb::NReplication::TReplicationClient client(env.Destination.GetDriver());
        const auto result = env.Destination.RunCall([&] {
            return client.DescribeReplication(TSchemaSyncEnv::ReplicationPath).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& desc = result.GetReplicationDescription();
        UNIT_ASSERT(desc.GetState() == NYdb::NReplication::TReplicationDescription::EState::Running);
        const auto& issues = desc.GetRunningState().GetIssues();
        UNIT_ASSERT_VALUES_EQUAL_C(issues.Size(), 2, issues.ToString());
        UNIT_ASSERT(issues.begin()->GetSeverity() == NYdb::NIssue::ESeverity::Warning);

        // Rounds against the unreachable source keep failing.
        env.WaitFor([&] { return env.Counters()["SchemaSyncRoundFailures"] > 0; }, "a failed round counted");
        ExpectCounters(env, 1, 2, 1, 1);
    }

    Y_UNIT_TEST(BlockedJoinIsCountedUntilThePathIsFreed) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        ExpectCounters(env, 0, 0, 0, 0);
        UNIT_ASSERT(Warnings(env).empty());

        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        ExpectCounters(env, 0, 0, 1, 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Counters()["SchemaSyncRoundFailures"], 0);

        env.Exec(env.Destination, "DROP TABLE `/Root/dst/late`;");
        env.RebootController(); // retries the join at once
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1; }, "late table joined");
        ExpectCounters(env, 0, 0, 0, 0);
        UNIT_ASSERT(Warnings(env).empty());
    }

    Y_UNIT_TEST(NotFollowedIndexIsCounted) {
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.SetEnableAsyncIndexReplication(false);
        TSchemaSyncEnv env(true, flags, {R"(
            CREATE TABLE `/Root/src/table` (key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_async GLOBAL ASYNC ON (value));
        )"});
        ExpectCounters(env, 0, 1, 0, 0);
        UNIT_ASSERT(Warnings(env).empty());

        env.RebootController();
        ExpectCounters(env, 0, 1, 0, 0);
    }

    Y_UNIT_TEST(SkippedTopicIsCountedAfterPausedRestart) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.CreateTopic(env.Source, "/Root/src/topic");
        ExpectCounters(env, 0, 1, 0, 0);

        SetState(env, "PAUSED");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        env.RebootController(); // a paused replication walks no more
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused after reboot");
        ExpectCounters(env, 0, 1, 0, 0);
    }

    // A failed join keeps DstState Error while its stream is dropped: cleanup, not a failed target.
    Y_UNIT_TEST(FailedJoinCleanupIsNotAFailedTarget) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 1
                && TargetColumn(env, desc.GetTargets(0).GetId(), "Targets", "Id", "DstState") == ui32(TReplication::EDstState::Error)
                && TargetColumn(env, desc.GetTargets(0).GetId(), "SrcStreams", "TargetId", "State")
                    == ui32(TReplication::EStreamState::Removing);
        }, "failed join, its stream drop held");
        ExpectCounters(env, 0, 0, 1, 0);
        UNIT_ASSERT(Warnings(env).empty());

        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return env.Describe().TargetsSize() == 0; }, "targets removed");
        ExpectCounters(env, 0, 0, 1, 0);
    }

    Y_UNIT_TEST(LegacyNotReplicatedCountSurvivesFailedRounds) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src", TSchemaSyncEnv::UnreachableEndpoint);
        env.WaitFor([&] { return env.Describe().GetSchemaSync().HasRoundIssue(); }, "failed round"); // the next one backs off
        WriteLegacyNotReplicatedCount(env, 3);

        env.RebootController();
        ExpectCounters(env, 0, 3, 0, 0);
        const ui64 failures = env.Counters()["SchemaSyncRoundFailures"];
        env.WaitFor([&] { return env.Counters()["SchemaSyncRoundFailures"] > failures; }, "a failed round after the reboot");
        ExpectCounters(env, 0, 3, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(StoredNotReplicatedCount(env), 3);

        env.RebootController();
        ExpectCounters(env, 0, 3, 0, 0);
    }

    Y_UNIT_TEST(LegacyNotReplicatedCountReplacedByWalk) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        WriteLegacyNotReplicatedCount(env, 3);

        env.RebootController();
        ExpectCounters(env, 0, 0, 0, 0); // an empty walk replaces it
        env.WaitFor([&] { return StoredNotReplicatedCount(env) == 0; }, "count replaced");
    }
}

}
