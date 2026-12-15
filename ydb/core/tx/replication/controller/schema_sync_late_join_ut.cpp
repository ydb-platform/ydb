#include "replication.h"
#include "schema_sync.h"
#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tablet/resource_broker.h>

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

    size_t SrcStreams(TSchemaSyncEnv& env, const TString& path) {
        return env.Source.GetDescription(path).GetPathDescription().GetTable().CdcStreamsSize();
    }

    bool HasObject(TSchemaSyncEnv& env, NKikimrReplication::TSchemaSyncState::EObjectState state) {
        const auto desc = env.Describe();
        for (const auto& object : desc.GetSchemaSync().GetObjects()) {
            if (object.GetSrcPath() == "/Root/src/late" && object.GetState() == state) {
                return true;
            }
        }
        return false;
    }

    void WaitBlockedAndClean(TSchemaSyncEnv& env, bool indexed = true) {
        env.WaitFor([&] { return HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED); },
            "blocked object");
        env.WaitFor([&] {
            return env.Describe().TargetsSize() == 0
                && SrcStreams(env, "/Root/src/late") == 0
                && (!indexed || SrcStreams(env, "/Root/src/late/by_value/indexImplTable") == 0);
        }, "blocked table and index targets and their changefeeds removed");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
    }

    void UpsertWithRetry(TSchemaSyncEnv& env, const TString& query) {
        NYdb::NTable::TTableClient client(env.Source.GetDriver());
        env.WaitFor([&] {
            auto session = env.Source.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
            return env.Source.RunCall([&] {
                return session.ExecuteDataQuery(query, NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            }).IsSuccess();
        }, "source write while changefeeds are being added");
    }

    const TString CreateLateIndexed = R"(CREATE TABLE `/Root/src/late` (
        key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_value GLOBAL SYNC ON (value));)";

    Y_UNIT_TEST(ForeignTableBlocksJoinOfIndexedTableThenPathFreed) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, CreateLateIndexed);
        UpsertWithRetry(env, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (1u, "a"u);)");
        WaitBlockedAndClean(env);

        // A restart retries the join at once: it is blocked again and leaves nothing behind again.
        env.RebootController();
        env.WaitRound();
        env.WaitRound();
        WaitBlockedAndClean(env);

        env.Exec(env.Destination, "DROP TABLE `/Root/dst/late`;");
        env.RebootController();
        env.WaitFor([&] {
            const auto rows = env.Read(env.Destination, "/Root/dst/late/by_value/indexImplTable");
            return rows == R"([[["a"];[1u]]])" || rows == R"([[[1u];["a"]]])";
        }, "index impl table replicated after the path is freed");
        UpsertWithRetry(env, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/late") == R"([[[1u];["a"]];[[2u];["b"]]])";
        }, "later writes");

        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 1);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late/by_value/indexImplTable"), 1);
    }

    Y_UNIT_TEST(ForeignTableBlocksJoinOfIndexedTableThenSourceDropped) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");

        env.Exec(env.Source, CreateLateIndexed);
        env.WaitFor([&] { return HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED); },
            "blocked object");
        env.RebootController();
        env.Exec(env.Source, "DROP TABLE `/Root/src/late`;");

        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 0 && desc.GetSchemaSync().GetObjectCount() == 0;
        }, "targets and catalog row gone with the source");
        env.WaitRound();
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/late"), "[]");
    }

    struct TInjectedTarget {
        TReplication::ETargetKind Kind;
        TString SrcPath;
        TString DstPath;
        TReplication::EDstState DstState;
        TReplication::EStreamState StreamState;
    };

    // Persists targets of the blocked /Root/src/late object without a destination path id, as a restart would find them.
    void InjectTargets(TSchemaSyncEnv& env, const TVector<TInjectedTarget>& targets) {
        const auto rid = env.GetReplicationId();
        const auto replications = env.LocalQuery(R"((
            (let range '('('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'Replications range '('Id 'NextTargetId) '()))))
        ))").GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(replications.ListSize(), 1);
        const auto& next = replications.GetList(0).GetStruct(1);
        const ui64 first = next.HasOptional() ? next.GetOptional().GetUint64() : 1;

        const auto objects = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id 'SrcPath 'TargetId) '()))))
        ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        std::optional<ui64> objectId;
        for (ui32 i = 0; i < objects.ListSize(); ++i) {
            const auto& row = objects.GetList(i);
            if (row.GetStruct(1).GetOptional().GetText() == "/Root/src/late") {
                const auto& targetId = row.GetStruct(2);
                UNIT_ASSERT(!targetId.HasOptional() || targetId.GetOptional().GetUint64() == 0);
                objectId = row.GetStruct(0).GetOptional().GetUint64();
            }
        }
        UNIT_ASSERT(objectId);

        ui64 tid = first;
        for (const auto& target : targets) {
            env.LocalQuery(Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
                (let stream '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
                (return (AsList
                    (UpdateRow 'Targets key '(
                        '('Kind (Uint8 '%u))
                        '('SrcPath (Utf8 '@@%s@@))
                        '('DstPath (Utf8 '@@%s@@))
                        '('DstState (Uint8 '%u))
                        '('DstPathOwnerId (Uint64 '%lu))
                        '('DstPathLocalId (Uint64 '%lu))
                        '('SrcIsImpl (Bool 'false))))
                    (UpdateRow 'SrcStreams stream '(
                        '('Name (Utf8 '@@replicationFeed%lu@@))
                        '('State (Uint8 '%u))))))
            ))", rid, tid, rid, tid, ui32(target.Kind), target.SrcPath.c_str(), target.DstPath.c_str(),
                ui32(target.DstState), InvalidOwnerId, InvalidLocalPathId, tid, ui32(target.StreamState)));
            ++tid;
        }
        env.LocalQuery(Sprintf(R"((
            (let replication '('('Id (Uint64 '%lu))))
            (let object '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList
                (UpdateRow 'Replications replication '('('NextTargetId (Uint64 '%lu))))
                (UpdateRow 'SchemaObjects object '('('TargetId (Uint64 '%lu))))))
        ))", rid, rid, *objectId, tid, first));
    }

    // After cleanup the join is retried once the path is freed and replicates the table and its index.
    void FreePathAndRejoin(TSchemaSyncEnv& env, bool indexed = true) {
        env.Exec(env.Destination, "DROP TABLE `/Root/dst/late`;");
        env.RebootController();
        if (!indexed) {
            env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/late") == R"([[[1u];["a"]]])"; },
                "table replicated after the path is freed");
            const auto desc = env.Describe();
            UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 1);
            return;
        }
        env.WaitFor([&] {
            const auto rows = env.Read(env.Destination, "/Root/dst/late/by_value/indexImplTable");
            return rows == R"([[["a"];[1u]]])" || rows == R"([[[1u];["a"]]])";
        }, "index impl table replicated after the path is freed");
        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 1);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late/by_value/indexImplTable"), 1);
    }

    // ALTER cannot change credentials together with the state, so the stored config is edited.
    void SetSourceTokenSecretName(TSchemaSyncEnv& env, const TString& name) {
        const auto rid = env.GetReplicationId();
        const auto row = env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'R (SelectRow 'Replications key '('Config)))))
        ))", rid)).GetValue().GetStruct(0).GetOptional().GetOptional();
        NKikimrReplication::TReplicationConfig config;
        UNIT_ASSERT(config.ParseFromString(row.GetStruct(0).GetOptional().GetBytes()));
        auto& token = *config.MutableSrcConnectionParams()->MutableOAuthToken();
        token.ClearToken();
        token.SetTokenSecretName(name);
        TStringBuilder escaped;
        for (const unsigned char c : config.SerializeAsString()) {
            escaped << Sprintf("\\x%02x", c);
        }
        env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications key '('('Config (String '"%s"))))))
        ))", rid, escaped.c_str()));
    }

    void BlockJoin(TSchemaSyncEnv& env, bool indexed = true) {
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.Exec(env.Source, indexed ? CreateLateIndexed : "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        UpsertWithRetry(env, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (1u, "a"u);)");
        WaitBlockedAndClean(env, indexed);
    }

    void WaitTargetsGone(TSchemaSyncEnv& env) {
        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.TargetsSize() == 0;
        }, "targets of the blocked join removed");
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT(HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
    }

    // ALTER/PAUSE/RESUME during the join moved both targets to Alter; the table create then fails on the foreign table.
    Y_UNIT_TEST(IndexTargetMovedToAlterIsStoppedWhenJoinFails) {
        TSchemaSyncEnv env;
        BlockJoin(env);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Creating, TReplication::EStreamState::Removed},
            {TReplication::ETargetKind::IndexTable, "/Root/src/late/by_value", "/Root/dst/late/by_value/indexImplTable",
                TReplication::EDstState::Alter, TReplication::EStreamState::Removed},
        });
        env.RebootController();
        WaitTargetsGone(env);
        FreePathAndRejoin(env);
    }

    // A restart while the table target is parked behind an index target still being removed; the setup parks nothing.
    Y_UNIT_TEST(ParkedTableTargetSurvivesRestart) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Done, TReplication::EStreamState::Removed},
            {TReplication::ETargetKind::IndexTable, "/Root/src/late/by_value", "/Root/dst/late/by_value/indexImplTable",
                TReplication::EDstState::Error, TReplication::EStreamState::Removing},
        });
        env.RebootController();
        WaitTargetsGone(env);
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 0);
        FreePathAndRejoin(env, false);
    }

    // A parked table defers DONE until its index target leaves; that target's stream create result arrives after DONE.
    void DoneWaitsForIndexStreamCreate(bool reboot) {
        TSchemaSyncEnv env;
        BlockJoin(env);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Done, TReplication::EStreamState::Removed},
            {TReplication::ETargetKind::IndexTable, "/Root/src/late/by_value", "/Root/dst/late/by_value/indexImplTable",
                TReplication::EDstState::Creating, TReplication::EStreamState::Creating},
        });
        env.SetCreateStreamLimit(0);
        env.RebootController();
        env.WaitRound();

        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        if (reboot) {
            env.RebootController();
        }
        Sleep(TDuration::Seconds(3));
        auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasDone(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());

        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 0);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late/by_value/indexImplTable"), 0);
    }

    Y_UNIT_TEST(DoneWaitsForIndexStreamCreateOfParkedTable) {
        DoneWaitsForIndexStreamCreate(false);
    }

    Y_UNIT_TEST(DoneWaitsForIndexStreamCreateOfParkedTableAcrossReboot) {
        DoneWaitsForIndexStreamCreate(true);
    }

    // After a restart the secret-named source credentials leave DONE without a source connection for that create.
    Y_UNIT_TEST(DoneWithoutSourceConnectionCancelsIndexStreamCreate) {
        TSchemaSyncEnv env;
        BlockJoin(env);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Done, TReplication::EStreamState::Removed},
            {TReplication::ETargetKind::IndexTable, "/Root/src/late/by_value", "/Root/dst/late/by_value/indexImplTable",
                TReplication::EDstState::Creating, TReplication::EStreamState::Creating},
        });
        env.SetCreateStreamLimit(0);
        env.RebootController();
        env.WaitRound();

        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        Sleep(TDuration::Seconds(3));
        SetSourceTokenSecretName(env, "missing-secret");
        auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasDone(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());

        env.RebootController();
        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late/by_value/indexImplTable"), 0);
    }

    // DONE persisted as deferred, as a restart would find it.
    void SetDeferredDone(TSchemaSyncEnv& env) {
        env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications key '(
                '('DesiredState (Uint8 '%u))
                '('DeferredAlter (Bool 'true))))))
        ))", env.GetReplicationId(), ui32(TReplication::EState::Done)));
    }

    // A restart under DONE finds the join's destination create unfinished and its source stream ready.
    void DoneAfterRebootFinishesDstCreate(bool noConnection) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Creating, TReplication::EStreamState::Ready},
        });
        SetDeferredDone(env);
        if (noConnection) {
            SetSourceTokenSecretName(env, "missing-secret");
        }
        env.RebootController();

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Read(env.Destination, "/Root/dst/late"), "[]");
    }

    Y_UNIT_TEST(DoneAfterRebootFinishesDstCreate) {
        DoneAfterRebootFinishesDstCreate(false);
    }

    Y_UNIT_TEST(DoneAfterRebootWithoutSourceConnectionCancelsDstCreate) {
        DoneAfterRebootFinishesDstCreate(true);
    }

    // A restart under deferred DONE finds a dropping table without its destination path id, though its create committed.
    void DoneAfterRebootDropsOwnDst(TReplication::EDstState dstState, bool noConnection) {
        TSchemaSyncEnv env;
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        UpsertWithRetry(env, R"(UPSERT INTO `/Root/src/late` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/late") == R"([[[1u];["a"]]])"; }, "joined");

        const auto rid = env.GetReplicationId();
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 1);
        const auto tid = desc.GetTargets(0).GetId();
        const auto workers = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('TargetId (Uint64 '%lu) (Uint64 '%lu)) '('WorkerId (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'Workers range '('WorkerId) '()))))
        ))", rid, rid, tid, tid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        for (ui32 i = 0; i < workers.ListSize(); ++i) {
            env.LocalQuery(Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu)) '('WorkerId (Uint64 '%lu))))
                (return (AsList (EraseRow 'Workers key)))
            ))", rid, tid, workers.GetList(i).GetStruct(0).GetOptional().GetUint64()));
        }
        const auto objects = env.LocalQuery(Sprintf(R"((
            (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id) '()))))
        ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(objects.ListSize(), 1);
        env.LocalQuery(Sprintf(R"((
            (let target '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (let object '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList
                (UpdateRow 'Targets target '(
                    '('DstState (Uint8 '%u))
                    '('DstPathOwnerId (Uint64 '%lu))
                    '('DstPathLocalId (Uint64 '%lu))))
                (UpdateRow 'SchemaObjects object '('('State (Uint8 '%u))))))
        ))", rid, tid, rid, objects.GetList(0).GetStruct(0).GetOptional().GetUint64(), ui32(dstState),
            InvalidOwnerId, InvalidLocalPathId, ui32(ESchemaObjectState::Dropping)));
        SetDeferredDone(env);
        if (noConnection) {
            SetSourceTokenSecretName(env, "missing-secret");
        }
        env.RebootController();

        NKikimrReplication::TEvDescribeReplicationResult last;
        env.WaitFor([&] {
            last = env.Describe();
            return last.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(last.TargetsSize(), 0, last.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Destination.GetDescription("/Root/dst/late").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
    }

    Y_UNIT_TEST(DoneAfterRebootWithoutSourceConnectionDropsOwnDst) {
        DoneAfterRebootDropsOwnDst(TReplication::EDstState::Creating, true);
    }

    Y_UNIT_TEST(DoneAfterRebootDropsOwnDstOfPathlessAlter) {
        DoneAfterRebootDropsOwnDst(TReplication::EDstState::Alter, false);
    }

    Y_UNIT_TEST(DoneAfterRebootWithoutSourceConnectionDropsOwnDstOfPathlessAlter) {
        DoneAfterRebootDropsOwnDst(TReplication::EDstState::Alter, true);
    }

    // A failed join still removing its source stream is not a failed removal: DONE waits for it.
    Y_UNIT_TEST(DoneWaitsForStreamCleanupOfBlockedJoin) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Error, TReplication::EStreamState::Removing},
        });
        env.SetDropStreamLimit(0);
        env.RebootController();
        env.WaitRound();

        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        Sleep(TDuration::Seconds(3));
        auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasDone(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());

        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] {
            desc = env.Describe();
            return desc.GetState().HasDone();
        }, "done");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 0);
    }

    // The real remover fails and exits: the retry of a later round must start a new one for the same stream.
    Y_UNIT_TEST(FailedStreamDropOfBlockedJoinIsRetriedByNewRemover) {
        TSchemaSyncEnv env;
        env.Exec(env.Destination, "CREATE TABLE `/Root/dst/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        env.SetDropStreamLimit(0);
        env.Exec(env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.WaitFor([&] {
            return HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED)
                && env.Describe().TargetsSize() == 1 && SrcStreams(env, "/Root/src/late") == 1;
        }, "blocked join holding its stream drop");
        const auto rid = env.GetReplicationId();
        const auto tid = env.Describe().GetTargets(0).GetId();
        const auto streamState = [&] {
            const auto row = env.LocalQuery(Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
                (return (AsList (SetResult 'R (SelectRow 'SrcStreams key '('State)))))
            ))", rid, tid)).GetValue().GetStruct(0).GetOptional();
            UNIT_ASSERT_C(row.HasOptional(), "stream row removed");
            return row.GetOptional().GetStruct(0).GetOptional().GetUint32();
        };
        const auto alter = [&](const TString& settings) {
            env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
                << "` SET (" << settings << ");");
        };

        alter("STATE = 'PAUSED'");
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
        alter("TOKEN = 'nobody@builtin'");
        env.SetDropStreamLimit(1);
        env.PokeDropStreamQueue();
        env.WaitFor([&] { return streamState() == ui32(TReplication::EStreamState::Error); }, "stream drop failed");
        UNIT_ASSERT_VALUES_EQUAL(SrcStreams(env, "/Root/src/late"), 1);

        alter("TOKEN = 'root@builtin'");
        alter("STATE = 'STANDBY'");
        env.WaitFor([&] {
            return env.Describe().TargetsSize() == 0 && SrcStreams(env, "/Root/src/late") == 0;
        }, "stream dropped by a new remover");
        UNIT_ASSERT(HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
    }

    // A blocked join waiting out its backoff, its cleanup done, leaves the rounds to the version check.
    Y_UNIT_TEST(BlockedJoinInBackoffDoesNotForceWalks) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        auto desc = env.WaitRound();
        const auto lastWalk = desc.GetSchemaSync().GetLastWalkTime().seconds() * 1000000ull
            + desc.GetSchemaSync().GetLastWalkTime().nanos() / 1000;
        const auto lastRound = desc.GetSchemaSync().GetLastRoundTime().seconds();
        env.WaitRound();
        env.WaitRound();
        desc = env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().GetLastWalkTime().seconds() * 1000000ull
            + desc.GetSchemaSync().GetLastWalkTime().nanos() / 1000, lastWalk, desc.ShortDebugString());
        UNIT_ASSERT_C(desc.GetSchemaSync().GetLastRoundTime().seconds() > lastRound, desc.ShortDebugString());
        UNIT_ASSERT(HasObject(env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
    }

    // PAUSE moved the joining table to Alter; its create then fails on a foreign table and nothing else is left.
    Y_UNIT_TEST(PauseCompletesWhenTheLastJoinFails) {
        TSchemaSyncEnv env;
        BlockJoin(env, false);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Alter, TReplication::EStreamState::Removed},
        });
        env.LocalQuery(Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications key '('('DesiredState (Uint8 '%u))))))
        ))", env.GetReplicationId(), ui32(TReplication::EState::Paused)));
        env.RebootController();
        WaitTargetsGone(env);
        env.WaitFor([&] { return env.Describe().GetState().HasPaused(); }, "paused");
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

    // /Root/src/late seen by rounds only while its sync index by_v is held under build at the source.
    struct TDeferredJoin {
        TSchemaSyncEnv& Env;
        TActorId Edge;
        ui64 Hold = 0;
        NYdb::NTable::TTableClient Client;
        NYdb::NTable::TSession Session;
        NYdb::TAsyncStatus Build;

        explicit TDeferredJoin(TSchemaSyncEnv& env)
            : Env(env)
            , Client(env.Source.GetDriver())
            , Session(Client.CreateSession().GetValueSync().GetSession())
        {
            using namespace NResourceBroker;
            Env.WaitFor([&] { return Env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
            Alter("STATE = 'PAUSED'");
            Env.WaitFor([&] { return Env.Describe().GetState().HasPaused(); }, "paused");

            Env.Exec(Env.Source, "CREATE TABLE `/Root/src/late` (key Uint32, v Uint32, PRIMARY KEY (key));");
            Env.ExecData(Env.Source, "UPSERT INTO `/Root/src/late` (key, v) VALUES (1u, 10u), (2u, 20u), (3u, 30u);");

            // A task holding the whole build queue keeps the source index build from filling.
            auto& source = Env.Source.GetRuntime();
            Edge = source.AllocateEdgeActor();
            source.Send(new IEventHandle(MakeResourceBrokerID(), Edge, new TEvResourceBroker::TEvConfigRequest("queue_build_index")));
            const auto queue = source.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(Edge)->Get()->QueueConfig;
            UNIT_ASSERT(queue && queue->GetLimit().HasCpu());
            source.Send(new IEventHandle(MakeResourceBrokerID(), Edge, new TEvResourceBroker::TEvSubmitTask(
                "hold", {{queue->GetLimit().GetCpu(), 0}}, "build_index", 0, nullptr)));
            Hold = source.GrabEdgeEvent<TEvResourceBroker::TEvResourceAllocated>(Edge)->Get()->TaskId;

            Build = Session.ExecuteSchemeQuery("ALTER TABLE `/Root/src/late` ADD INDEX by_v GLOBAL SYNC ON (v);");
            Env.WaitFor([&] {
                return Env.Source.GetDescription("/Root/src/late").GetPathDescription().GetTable().TableIndexesSize() == 1;
            }, "source index under build");

            Alter("STATE = 'STANDBY'");
            Env.WaitRound();
            Env.WaitRound();
            const auto desc = Env.Describe();
            UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
            UNIT_ASSERT_C(HasObject(Env, NKikimrReplication::TSchemaSyncState::OBJECT_STATE_PENDING), desc.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(desc.GetSchemaSync().GetObjects(0).GetIssue(), "by_v");
            UNIT_ASSERT_VALUES_UNEQUAL(Env.Destination.GetDescription("/Root/dst/late").GetSchemeStatus(),
                (int)NKikimrScheme::StatusSuccess);
            UNIT_ASSERT(!Build.HasValue());
        }

        void Alter(const TString& settings) {
            Env.Exec(Env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
                << "` SET (" << settings << ");");
        }

        void Release() {
            Env.Source.GetRuntime().Send(new IEventHandle(NResourceBroker::MakeResourceBrokerID(), Edge,
                new NResourceBroker::TEvResourceBroker::TEvFinishTask(Hold)));
            const auto built = Build.GetValueSync();
            UNIT_ASSERT_C(built.IsSuccess(), built.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(JoinWaitsForSourceIndexBuild) {
        TSchemaSyncEnv env;
        TDeferredJoin join(env);
        join.Release();

        NYdb::NTable::TTableClient dst(env.Destination.GetDriver());
        auto dstSession = dst.CreateSession().GetValueSync().GetSession();
        TString viaIndex;
        env.WaitFor([&] {
            const auto result = dstSession.ExecuteDataQuery(
                "SELECT key, v FROM `/Root/dst/late` VIEW by_v WHERE v >= 10u ORDER BY key;",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            viaIndex = result.IsSuccess() ? NYdb::FormatResultSetYson(result.GetResultSet(0)) : TString(result.GetIssues().ToOneLineString());
            return viaIndex == "[[[1u];[10u]];[[2u];[20u]];[[3u];[30u]]]";
        }, "rows through the destination index");
    }

    // The round never takes a table's deferred-join issue for a topic that cannot be followed.
    Y_UNIT_TEST(BuildingIndexIssueNeverFailsTableTarget) {
        TSchemaSyncEnv env;
        TDeferredJoin join(env);

        // A table row that holds a target but is not Active is still described by every round.
        auto& appData = env.Destination.GetRuntime().GetAppData();
        appData.ReplicationConfig.SetSchemaSyncPollIntervalSeconds(600);
        InjectTargets(env, {
            {TReplication::ETargetKind::Table, "/Root/src/late", "/Root/dst/late",
                TReplication::EDstState::Paused, TReplication::EStreamState::Error},
        });
        env.RebootController();
        const auto rid = env.GetReplicationId();
        for (int i = 0; i < 2; ++i) {
            const auto since = TInstant::Now();
            ForwardToTablet(env.Destination.GetRuntime(), env.ControllerId, env.Destination.GetSender(),
                new TEvPrivate::TEvRunSchemaSyncRound(rid, true));
            env.WaitFor([&] {
                const auto desc = env.Describe();
                const auto last = desc.GetSchemaSync().GetLastRoundTime();
                return desc.GetState().HasError()
                    || TInstant::Seconds(last.seconds()) + TDuration::MicroSeconds(last.nanos() / 1000) > since;
            }, "requested round");
        }

        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT_C(!TString(desc.ShortDebugString()).Contains("cannot be followed"), desc.ShortDebugString());
        join.Release();
    }

    enum class EForbiddenOrder {
        SameBatchForbiddenFirst,
        SameBatchForbiddenLast,
        NeighbourAfterBlock,
        ForbiddenAfterNeighbour,
    };

    // YDBBUGS-1539: the replication account may only describe t3; t4 in the same directory must still flow.
    void ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder order) {
        const TString user = "replicator@builtin";
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {
            "CREATE TABLE `/Root/src/t1` (key Uint32, value Utf8, PRIMARY KEY (key));",
            TStringBuilder() << "GRANT 'ydb.database.connect' ON `/Root` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.list' ON `/Root/src` TO `" << user << "`;",
            TStringBuilder() << "GRANT 'ydb.generic.full' ON `/Root/src/t1` TO `" << user << "`;",
        }, "/Root/src", {}, {}, user);
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (1u, "a"u);)");
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["a"]]])"; }, "t1 replicated");

        const auto object = [&](const TString& path) {
            std::optional<NKikimrReplication::TSchemaSyncState::TObject> result;
            const auto desc = env.Describe();
            for (const auto& item : desc.GetSchemaSync().GetObjects()) {
                if (item.GetSrcPath() == path) {
                    result = item;
                }
            }
            return result;
        };
        const auto hasTarget = [&](const TString& path) {
            const auto desc = env.Describe();
            return AnyOf(desc.GetTargets(), [&](const auto& target) { return target.GetSrcPath() == path; });
        };
        const auto createT3 = [&] {
            env.Exec(env.Source, "CREATE TABLE `/Root/src/t3` (key Uint32, value Utf8, PRIMARY KEY (key));");
        };
        const auto createT4 = [&] {
            env.Exec(env.Source, "CREATE TABLE `/Root/src/t4` (key Uint32, value Utf8, PRIMARY KEY (key));");
            env.Exec(env.Source, TStringBuilder() << "GRANT 'ydb.generic.full' ON `/Root/src/t4` TO `" << user << "`;");
            env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t4` (key, value) VALUES (1u, "a"u);)");
        };
        const auto waitT3Blocked = [&] {
            env.WaitFor([&] {
                const auto t3 = object("/Root/src/t3");
                return t3 && t3->GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED;
            }, "t3 blocked");
        };
        // Stream creates wait at the limiter until the grant on t4 is in place.
        const auto releaseCreates = [&](const TVector<TString>& joined) {
            env.WaitFor([&] { return AllOf(joined, hasTarget); }, "joined targets");
            env.SetCreateStreamLimit(1);
            env.PokeCreateStreamQueue();
        };

        switch (order) {
        case EForbiddenOrder::SameBatchForbiddenFirst:
            env.SetCreateStreamLimit(0);
            createT3();
            createT4();
            releaseCreates({"/Root/src/t3", "/Root/src/t4"});
            break;
        case EForbiddenOrder::SameBatchForbiddenLast:
            env.SetCreateStreamLimit(0);
            createT4();
            createT3();
            releaseCreates({"/Root/src/t3", "/Root/src/t4"});
            break;
        case EForbiddenOrder::NeighbourAfterBlock:
            createT3();
            waitT3Blocked();
            env.SetCreateStreamLimit(0);
            createT4();
            releaseCreates({"/Root/src/t4"});
            break;
        case EForbiddenOrder::ForbiddenAfterNeighbour:
            env.SetCreateStreamLimit(0);
            createT4();
            releaseCreates({"/Root/src/t4"});
            env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t4") == R"([[[1u];["a"]]])"; }, "t4 replicated");
            createT3();
            break;
        }

        // Bounded: a few poll intervals plus the initial scan, far below the 30 s backoff of t3.
        const auto bound = TDuration::Seconds(20);
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t4") == R"([[[1u];["a"]]])"; }, "t4 initial rows", bound);
        waitT3Blocked();
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t4` (key, value) VALUES (2u, "b"u);)");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t1` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t4") == R"([[[1u];["a"]];[[2u];["b"]]])";
        }, "t4 control rows", bound);
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t1") == R"([[[1u];["a"]];[[2u];["b"]]])";
        }, "t1 control rows", bound);

        // Through the next rounds, with t3's cleanup and retries running.
        env.WaitRound();
        env.WaitRound();
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t4` (key, value) VALUES (3u, "c"u);)");
        env.WaitFor([&] {
            return env.Read(env.Destination, "/Root/dst/t4") == R"([[[1u];["a"]];[[2u];["b"]];[[3u];["c"]]])";
        }, "t4 later rows", bound);

        const auto desc = env.Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        const auto t3 = object("/Root/src/t3");
        UNIT_ASSERT_C(t3 && t3->GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED, desc.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS(t3->GetIssue(), "UNAUTHORIZED");
        const auto t4 = object("/Root/src/t4");
        UNIT_ASSERT_C(!t4 || t4->GetState() != NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED, desc.ShortDebugString());
    }

    Y_UNIT_TEST(ForbiddenTableDoesNotBlockNeighbourInSameBatchForbiddenFirst) {
        ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder::SameBatchForbiddenFirst);
    }

    Y_UNIT_TEST(ForbiddenTableDoesNotBlockNeighbourInSameBatchForbiddenLast) {
        ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder::SameBatchForbiddenLast);
    }

    Y_UNIT_TEST(ForbiddenTableDoesNotBlockNeighbourJoiningAfterBlock) {
        ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder::NeighbourAfterBlock);
    }

    Y_UNIT_TEST(ForbiddenTableDoesNotBlockReplicatedNeighbour) {
        ForbiddenTableDoesNotBlockNeighbour(EForbiddenOrder::ForbiddenAfterNeighbour);
    }
}

}
