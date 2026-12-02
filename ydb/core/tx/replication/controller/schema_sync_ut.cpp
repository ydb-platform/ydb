#include "schema.h"
#include "schema_sync.h"
#include "schema_sync_ut_env.h"

#include <ydb/core/tablet_flat/test/libs/table/test_dummy.h>

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {

namespace {

void SeedObjects(TSchemaSyncEnv& env, ui64 rid) {
    env.LocalQuery(Sprintf(R"((
        (let sync (UpdateRow 'SchemaSync '('('ReplicationId (Uint64 '%lu)))
            '('('Version (Uint64 '42)) '('LastRoundTime (Uint64 '1700000000000000))
              '('InitialRoundDone (Bool 'true)) '('RoundIssue (Utf8 '"listing failed")) '('NextObjectId (Uint64 '3)))))
        (let active (UpdateRow 'SchemaObjects '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '1)))
            '('('SrcPath (Utf8 '"/Root/src/a")) '('DstPath (Utf8 '"/Root/dst/a")) '('SrcIdentity (String '"100"))
              '('State (Uint8 '2)) '('TargetId (Uint64 '1)))))
        (let blocked (UpdateRow 'SchemaObjects '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '2)))
            '('('SrcPath (Utf8 '"/Root/src/b")) '('DstPath (Utf8 '"/Root/dst/b")) '('SrcIdentity (String '"200"))
              '('State (Uint8 '3)) '('MissingCount (Uint32 '1)) '('Issue (Utf8 '"occupied")))))
        (return (AsList sync active blocked))
    ))", rid, rid, rid));
}

ui64 CountRows(TSchemaSyncEnv& env, const TString& table, const TString& keyColumn, const TString& keyColumn2 = {}) {
    const TString range = keyColumn2
        ? Sprintf("'('%s (Null) (Void)) '('%s (Null) (Void))", keyColumn.c_str(), keyColumn2.c_str())
        : Sprintf("'('%s (Null) (Void))", keyColumn.c_str());
    const auto result = env.LocalQuery(Sprintf(R"((
        (let range '(%s))
        (return (AsList (SetResult 'R (SelectRange '%s range '('%s) '()))))
    ))", range.c_str(), table.c_str(), keyColumn.c_str()));
    return result.GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize();
}

}

Y_UNIT_TEST_SUITE(SchemaSync) {
    Y_UNIT_TEST(StateFindAndSerialize) {
        TSchemaSyncState state;
        state.Version = 7;
        state.InitialRoundDone = true;
        state.LastRoundTime = TInstant::MicroSeconds(1700000000123456);
        state.RoundIssue = "round failed";
        state.Objects[1] = TSchemaObject{.Id = 1, .SrcPath = "/Root/src/a", .DstPath = "/Root/dst/a",
            .SrcIdentity = "100", .State = ESchemaObjectState::Active, .TargetId = 5};
        state.Objects[2] = TSchemaObject{.Id = 2, .SrcPath = "/Root/src/b", .DstPath = "/Root/dst/b",
            .SrcIdentity = "200", .State = ESchemaObjectState::Blocked, .Issue = "occupied"};
        state.NotReplicated.push_back("/Root/src/topic");

        UNIT_ASSERT_VALUES_EQUAL(state.FindBySrcPath("/Root/src/b")->Id, 2);
        UNIT_ASSERT_VALUES_EQUAL(state.FindByDstPath("/Root/dst/a")->Id, 1);
        UNIT_ASSERT_VALUES_EQUAL(state.FindByTargetId(5)->Id, 1);
        UNIT_ASSERT(!state.FindByTargetId(0));
        UNIT_ASSERT(!state.FindBySrcPath("/Root/src/c"));

        NKikimrReplication::TSchemaSyncState out;
        state.Serialize(out);
        UNIT_ASSERT(!out.HasEnabled());
        UNIT_ASSERT_VALUES_EQUAL(out.GetVersion(), 7);
        UNIT_ASSERT(out.GetInitialRoundDone());
        UNIT_ASSERT_VALUES_EQUAL(out.GetLastRoundTime().seconds(), 1700000000);
        UNIT_ASSERT_VALUES_EQUAL(out.GetLastRoundTime().nanos(), 123456000);
        UNIT_ASSERT(!out.HasLastWalkTime());
        UNIT_ASSERT_VALUES_EQUAL(out.GetRoundIssue(), "round failed");
        UNIT_ASSERT_VALUES_EQUAL(out.GetObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(out.ObjectsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(out.GetObjects(0).GetSrcPath(), "/Root/src/b");
        UNIT_ASSERT_VALUES_EQUAL(ui32(out.GetObjects(0).GetState()), ui32(NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
        UNIT_ASSERT(!out.GetObjects(0).HasTargetId());
        UNIT_ASSERT_VALUES_EQUAL(out.GetObjects(0).GetIssue(), "occupied");
        UNIT_ASSERT_VALUES_EQUAL(out.NotReplicatedSize(), 1);
    }

    Y_UNIT_TEST(PersistAndErase) {
        using Schema = TControllerSchema;
        NTable::TDatabase database;
        NIceDb::TNiceDb db(database);
        ui64 stamp = 0;
        auto run = [&](auto&& body) {
            NTable::TDummyEnv env;
            database.Begin(++stamp, env);
            body();
            database.Commit(stamp, true);
        };
        auto countObjects = [&] {
            ui64 count = 0;
            run([&] {
                auto rowset = db.Table<Schema::SchemaObjects>().Select();
                UNIT_ASSERT(rowset.IsReady());
                while (!rowset.EndOfSet()) {
                    ++count;
                    UNIT_ASSERT(rowset.Next());
                }
            });
            return count;
        };

        run([&] { db.Materialize<Schema>(); });

        TSchemaSyncState state;
        state.Version = 9;
        state.LastRoundTime = TInstant::MicroSeconds(1000);
        state.LastWalkTime = TInstant::MicroSeconds(2000);
        state.InitialRoundDone = true;
        state.RoundIssue = "issue";
        state.NextObjectId = 3;
        state.Objects[1] = TSchemaObject{.Id = 1, .SrcPath = "/Root/src/a", .DstPath = "/Root/dst/a",
            .SrcIdentity = "100", .State = ESchemaObjectState::Dropping, .TargetId = 5, .MissingCount = 2, .Issue = "gone"};
        state.Objects[2] = TSchemaObject{.Id = 2, .SrcPath = "/Root/src/b", .DstPath = "/Root/dst/b"};
        run([&] {
            PersistSchemaSyncState(db, 7, state);
            for (const auto& [_, object] : state.Objects) {
                PersistSchemaObject(db, 7, object);
            }
        });

        run([&] {
            auto row = db.Table<Schema::SchemaSync>().Key(7).Select();
            UNIT_ASSERT(row.IsReady() && row.IsValid());
            UNIT_ASSERT_VALUES_EQUAL(row.GetValue<Schema::SchemaSync::Version>(), 9);
            UNIT_ASSERT_VALUES_EQUAL(row.GetValue<Schema::SchemaSync::LastRoundTime>(), 1000);
            UNIT_ASSERT_VALUES_EQUAL(row.GetValue<Schema::SchemaSync::LastWalkTime>(), 2000);
            UNIT_ASSERT(row.GetValue<Schema::SchemaSync::InitialRoundDone>());
            UNIT_ASSERT_VALUES_EQUAL(row.GetValue<Schema::SchemaSync::RoundIssue>(), "issue");
            UNIT_ASSERT_VALUES_EQUAL(row.GetValue<Schema::SchemaSync::NextObjectId>(), 3);

            auto object = db.Table<Schema::SchemaObjects>().Key(7, 1).Select();
            UNIT_ASSERT(object.IsReady() && object.IsValid());
            UNIT_ASSERT_VALUES_EQUAL(object.GetValue<Schema::SchemaObjects::SrcPath>(), "/Root/src/a");
            UNIT_ASSERT_VALUES_EQUAL(object.GetValue<Schema::SchemaObjects::DstPath>(), "/Root/dst/a");
            UNIT_ASSERT_VALUES_EQUAL(object.GetValue<Schema::SchemaObjects::SrcIdentity>(), "100");
            UNIT_ASSERT(object.GetValue<Schema::SchemaObjects::State>() == ESchemaObjectState::Dropping);
            UNIT_ASSERT_VALUES_EQUAL(object.GetValue<Schema::SchemaObjects::TargetId>(), 5);
            UNIT_ASSERT_VALUES_EQUAL(object.GetValue<Schema::SchemaObjects::MissingCount>(), 2);
            UNIT_ASSERT_VALUES_EQUAL(object.GetValue<Schema::SchemaObjects::Issue>(), "gone");
        });

        state.Version.reset();
        run([&] {
            PersistSchemaSyncState(db, 7, state);
            EraseSchemaObject(db, 7, 1);
        });
        run([&] {
            auto row = db.Table<Schema::SchemaSync>().Key(7).Select();
            UNIT_ASSERT(row.IsReady() && row.IsValid());
            UNIT_ASSERT(!row.HaveValue<Schema::SchemaSync::Version>());
        });
        UNIT_ASSERT_VALUES_EQUAL(countObjects(), 1);

        state.Objects.erase(1);
        run([&] { EraseSchemaSync(db, 7, state); });
        UNIT_ASSERT_VALUES_EQUAL(countObjects(), 0);
        run([&] {
            auto row = db.Table<Schema::SchemaSync>().Key(7).Select();
            UNIT_ASSERT(row.IsReady());
            UNIT_ASSERT(!row.IsValid());
        });
    }

    Y_UNIT_TEST(DescribeShowsInitialState) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src", TSchemaSyncEnv::UnreachableEndpoint);
        const auto record = env.Describe();
        UNIT_ASSERT_C(record.HasSchemaSync(), record.ShortDebugString());
        const auto& state = record.GetSchemaSync();
        UNIT_ASSERT(state.GetEnabled());
        UNIT_ASSERT(!state.GetInitialRoundDone());
        UNIT_ASSERT(!state.HasVersion());
        UNIT_ASSERT(!state.HasLastRoundTime());
        UNIT_ASSERT(!state.HasLastWalkTime());
        UNIT_ASSERT(!state.HasRoundIssue());
        UNIT_ASSERT_VALUES_EQUAL(state.GetObjectCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(state.ObjectsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(env, "SchemaSync", "ReplicationId"), 1);
    }

    Y_UNIT_TEST(SurvivesControllerReboot) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src", TSchemaSyncEnv::UnreachableEndpoint);
        const ui64 rid = env.GetReplicationId();
        SeedObjects(env, rid);

        UNIT_ASSERT(!env.Describe().GetSchemaSync().HasVersion());
        env.RebootController();

        const auto record = env.Describe();
        const auto& state = record.GetSchemaSync();
        UNIT_ASSERT_C(state.GetEnabled(), record.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(state.GetVersion(), 42);
        UNIT_ASSERT(state.GetInitialRoundDone());
        UNIT_ASSERT_VALUES_EQUAL(state.GetLastRoundTime().seconds(), 1700000000);
        UNIT_ASSERT_VALUES_EQUAL(state.GetRoundIssue(), "listing failed");
        UNIT_ASSERT_VALUES_EQUAL(state.GetObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(state.ObjectsSize(), 1);
        const auto& object = state.GetObjects(0);
        UNIT_ASSERT_VALUES_EQUAL(object.GetSrcPath(), "/Root/src/b");
        UNIT_ASSERT_VALUES_EQUAL(object.GetDstPath(), "/Root/dst/b");
        UNIT_ASSERT_VALUES_EQUAL(ui32(object.GetState()), ui32(NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
        UNIT_ASSERT_VALUES_EQUAL(object.GetIssue(), "occupied");
    }

    Y_UNIT_TEST(DropErasesCatalog) {
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src", TSchemaSyncEnv::UnreachableEndpoint);
        SeedObjects(env, env.GetReplicationId());
        env.RebootController();
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().GetSchemaSync().GetObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(env, "SchemaObjects", "ReplicationId", "Id"), 2);

        auto request = MakeHolder<TEvController::TEvDropReplication>();
        env.ReplicationPathId.ToProto(request->Record.MutablePathId());
        request->Record.MutableOperationId()->SetTxId(1);
        request->Record.MutableOperationId()->SetPartId(0);
        auto result = env.Destination.Send<TEvController::TEvDropReplicationResult>(env.ControllerId, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL(ui32(result->Get()->Record.GetStatus()),
            ui32(NKikimrReplication::TEvDropReplicationResult::SUCCESS));

        UNIT_ASSERT_VALUES_EQUAL(CountRows(env, "Replications", "Id"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(env, "SchemaSync", "ReplicationId"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(env, "SchemaObjects", "ReplicationId", "Id"), 0);
    }

    Y_UNIT_TEST(NoSectionWithoutMode) {
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(false);
        TSchemaSyncEnv env(false, flags);
        const auto record = env.Describe();
        UNIT_ASSERT_C(!record.HasSchemaSync(), record.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(env, "SchemaSync", "ReplicationId"), 0);
    }
}

}
