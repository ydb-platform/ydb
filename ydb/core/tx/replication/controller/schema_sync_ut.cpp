#include "schema.h"
#include "schema_sync.h"
#include "schema_sync_ut_env.h"

#include <ydb/core/tablet_flat/test/libs/table/test_dummy.h>

#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/join.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {

namespace {

NYdb::NReplication::TDescribeReplicationResult PublicDescribe(TSchemaSyncEnv& env) {
    NYdb::NReplication::TReplicationClient client(env.Destination.GetDriver());
    auto result = env.Destination.RunCall([&] {
        return client.DescribeReplication(TSchemaSyncEnv::ReplicationPath).ExtractValueSync();
    });
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    return result;
}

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

// An added index kind that is not followed must not fail the whole replication.
void CheckUnsupportedAddedIndex(const TString& kind, bool strict = false) {
    auto flags = TSchemaSyncEnv::DefaultFlags();
    flags.SetEnableAsyncIndexReplication(true);
    TSchemaSyncEnv env(true, flags, {
        "CREATE TABLE `/Root/src/a` (key Uint32, value Utf8, PRIMARY KEY (key));",
        "CREATE TABLE `/Root/src/b` (key Uint32, value Utf8, PRIMARY KEY (key));",
    });
    if (strict) {
        env.Destination.GetRuntime().GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
            NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);
    }
    env.ExecData(env.Source, R"(
        UPSERT INTO `/Root/src/a` (key, value) VALUES (1u, "a1"u);
        UPSERT INTO `/Root/src/b` (key, value) VALUES (1u, "b1"u);
    )");

    const auto waitFor = [&](TStringBuf what, auto&& pred) {
        env.WaitFor([&] {
            const auto desc = env.Describe();
            UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
            return pred(desc);
        }, what);
    };
    const auto rows = [&](const TString& table, const TString& expected) {
        return [&env, table, expected](const auto&) { return env.Read(env.Destination, table) == expected; };
    };

    waitFor("initial rows of a", rows("/Root/dst/a", R"([[[1u];["a1"]]])"));
    waitFor("initial rows of b", rows("/Root/dst/b", R"([[[1u];["b1"]]])"));

    const TString alter = TStringBuilder() << "ALTER TABLE `/Root/src/a` ADD INDEX by_value "
        << kind << " ON (value);";
    NYdb::NTable::TTableClient client(env.Source.GetDriver());
    auto session = env.Source.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
    for (int i = 0;; ++i) {
        // the table can still be under the changefeed's operation
        const auto result = env.Source.RunCall([&] { return session.ExecuteSchemeQuery(alter).GetValueSync(); });
        if (result.IsSuccess()) {
            break;
        }
        UNIT_ASSERT_C(i < 100, result.GetIssues().ToString());
        Sleep(TDuration::MilliSeconds(100));
    }

    env.ExecData(env.Source, R"(
        UPSERT INTO `/Root/src/a` (key, value) VALUES (2u, "a2"u);
        UPSERT INTO `/Root/src/b` (key, value) VALUES (2u, "b2"u);
    )");
    if (strict) {
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.GetState().HasError() && desc.ShortDebugString().Contains(kind == "GLOBAL SYNC"
                ? "ADD SYNC INDEX replication requires global consistency"
                : "ADD INDEX replication is not supported: by_value");
        }, "replication error");
        return;
    }
    waitFor("the index in not_replicated", [](const auto& desc) {
        const auto& notReplicated = desc.GetSchemaSync().GetNotReplicatedObjects();
        return notReplicated.size() == 1 && notReplicated[0].GetSrcPath() == "/Root/src/a/by_value"
            && notReplicated[0].GetReason();
    });
    waitFor("post-DDL rows of a", rows("/Root/dst/a", R"([[[1u];["a1"]];[[2u];["a2"]]])"));
    waitFor("post-DDL rows of b", rows("/Root/dst/b", R"([[[1u];["b1"]];[[2u];["b2"]]])"));

    env.Exec(env.Source, "CREATE TABLE `/Root/src/c` (key Uint32, value Utf8, PRIMARY KEY (key));");
    env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/c` (key, value) VALUES (3u, "c3"u);)");
    waitFor("the new table", rows("/Root/dst/c", R"([[[3u];["c3"]]])"));

    const auto dst = env.Destination.GetDescription("/Root/dst/a");
    UNIT_ASSERT_VALUES_EQUAL(dst.GetPathDescription().GetTable().TableIndexesSize(), 0);
    const auto desc = env.Describe();
    for (const auto& target : desc.GetTargets()) {
        UNIT_ASSERT_C(!TString(target.GetDstPath()).Contains("by_value"), desc.ShortDebugString());
    }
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

ui64 ReadSchemaObjectId(TSchemaSyncEnv& env, ui64 rid) {
    const auto objects = env.LocalQuery(Sprintf(R"((
        (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('Id (Null) (Void))))
        (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id) '()))))
    ))", rid, rid)).GetValue().GetStruct(0).GetOptional().GetStruct(0);
    UNIT_ASSERT_VALUES_EQUAL(objects.ListSize(), 1);
    return objects.GetList(0).GetStruct(0).GetOptional().GetUint64();
}

// Forwards everything to the source tx proxy; holds path describes and listings while closed, so no round completes.
class TNavigateHold: public TActor<TNavigateHold> {
public:
    static constexpr ui64 ReleaseTag = 0x4e41;

    TNavigateHold(const TActorId& proxy, std::shared_ptr<std::atomic<bool>> closed, std::shared_ptr<std::atomic<ui32>> held)
        : TActor(&TThis::StateWork)
        , Proxy(proxy)
        , Closed(std::move(closed))
        , HeldCount(std::move(held))
    {
    }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvents::TSystem::Wakeup && ev->Get<TEvents::TEvWakeup>()->Tag == ReleaseTag) {
            for (auto& event : Held) {
                TActivationContext::Forward(event, Proxy);
            }
            Held.clear();
            return;
        }
        if (ev->GetTypeRewrite() == TEvTxUserProxy::EvNavigate && Closed->load()) {
            Held.push_back(ev);
            ++*HeldCount;
            return;
        }
        TActivationContext::Forward(ev, Proxy);
    }

private:
    const TActorId Proxy;
    std::shared_ptr<std::atomic<bool>> Closed;
    std::shared_ptr<std::atomic<ui32>> HeldCount;
    TVector<TAutoPtr<IEventHandle>> Held;
};

void WaitForNotReplicatedIndex(TSchemaSyncEnv& env) {
    env.WaitFor([&] {
        const auto record = env.Describe();
        return record.GetSchemaSync().NotReplicatedObjectsSize() == 1
            && record.GetSchemaSync().GetNotReplicatedObjects(0).GetSrcPath() == "/Root/src/table/by_async";
    }, "the index in not_replicated");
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
            .SrcIdentity = "200", .State = ESchemaObjectState::Blocked, .Issue = "occupied",
            .Kind = TReplication::ETargetKind::Topic};
        state.Objects[3] = TSchemaObject{.Id = 3, .SrcPath = "/Root/src/c", .State = ESchemaObjectState::Pending};
        state.NotReplicatedObjects.push_back({"/Root/src/topic", "Topics are not followed", TReplication::ETargetKind::Topic});

        UNIT_ASSERT_VALUES_EQUAL(state.FindBySrcPath("/Root/src/b")->Id, 2);
        UNIT_ASSERT_VALUES_EQUAL(state.FindByDstPath("/Root/dst/a")->Id, 1);
        UNIT_ASSERT_VALUES_EQUAL(state.FindByTargetId(5)->Id, 1);
        UNIT_ASSERT(!state.FindByTargetId(0));
        UNIT_ASSERT(!state.FindBySrcPath("/Root/src/d"));

        NKikimrReplication::TSchemaSyncState out;
        state.Serialize(out);
        UNIT_ASSERT(!out.HasEnabled());
        UNIT_ASSERT_VALUES_EQUAL(out.GetVersion(), 7);
        UNIT_ASSERT(out.GetInitialRoundDone());
        UNIT_ASSERT_VALUES_EQUAL(out.GetLastRoundTime().seconds(), 1700000000);
        UNIT_ASSERT_VALUES_EQUAL(out.GetLastRoundTime().nanos(), 123456000);
        UNIT_ASSERT(!out.HasLastWalkTime());
        UNIT_ASSERT_VALUES_EQUAL(out.GetRoundIssue(), "round failed");
        UNIT_ASSERT_VALUES_EQUAL(out.GetObjectCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(out.ObjectsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(out.GetObjects(0).GetSrcPath(), "/Root/src/b");
        UNIT_ASSERT_VALUES_EQUAL(ui32(out.GetObjects(0).GetState()), ui32(NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED));
        UNIT_ASSERT(!out.GetObjects(0).HasTargetId());
        UNIT_ASSERT_VALUES_EQUAL(out.GetObjects(0).GetIssue(), "occupied");
        UNIT_ASSERT_VALUES_EQUAL(ui32(out.GetObjects(0).GetKind()), ui32(NKikimrReplication::TSchemaSyncState::OBJECT_KIND_TOPIC));
        UNIT_ASSERT_VALUES_EQUAL(ui32(out.GetObjects(1).GetKind()), ui32(NKikimrReplication::TSchemaSyncState::OBJECT_KIND_TABLE));
        UNIT_ASSERT_VALUES_EQUAL(out.NotReplicatedObjectsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(out.GetNotReplicatedObjects(0).GetSrcPath(), "/Root/src/topic");
        UNIT_ASSERT_VALUES_EQUAL(out.GetNotReplicatedObjects(0).GetReason(), "Topics are not followed");
    }

    Y_UNIT_TEST(TopicConsumerPublicNames) {
        UNIT_ASSERT(IsTopicConsumerListed({"c1"}, "", "c1"));
        UNIT_ASSERT(IsTopicConsumerListed({"c1"}, "other", "c1"));
        UNIT_ASSERT(IsTopicConsumerListed({"other", "shared/c1"}, "shared/c1", "c1")); // federated
        UNIT_ASSERT(IsTopicConsumerListed({"a/c1"}, "", "a/c1"));
        UNIT_ASSERT(!IsTopicConsumerListed({"shared/c2", "c11", "other/c1"}, "shared/c2", "c1"));
        UNIT_ASSERT(!IsTopicConsumerListed({}, "shared/c1", "c1"));
        // first-class source: an application consumer shared/c1 is not c1
        UNIT_ASSERT(!IsTopicConsumerListed({"shared/c1"}, "", "c1"));
        UNIT_ASSERT(!IsTopicConsumerListed({"shared/c1", "r"}, "r", "c1"));
        // prefixed only and unmarked: neither listed nor missing
        UNIT_ASSERT(IsTopicConsumerUnmarked({"shared/c1"}, "", "c1"));
        UNIT_ASSERT(IsTopicConsumerUnmarked({"shared/c1", "r"}, "r", "c1"));
        UNIT_ASSERT(!IsTopicConsumerUnmarked({"shared/c1"}, "shared/c1", "c1"));
        UNIT_ASSERT(!IsTopicConsumerUnmarked({"c1", "shared/c1"}, "", "c1"));
        UNIT_ASSERT(!IsTopicConsumerUnmarked({"other"}, "", "c1"));
    }

    Y_UNIT_TEST(NotReplicatedIndexes) {
        TSchemaSyncState state;
        auto& object = state.Objects[1];
        object.Id = 1;
        object.SrcPath = "/Root/src/t";
        object.State = ESchemaObjectState::Active;
        const TVector<TNotReplicatedObject> indexes{{"a", "ra"}, {"b", "rb"}};
        UNIT_ASSERT(SetNotReplicatedIndexes(object, indexes));
        UNIT_ASSERT(!SetNotReplicatedIndexes(object, std::nullopt));
        UNIT_ASSERT(!SetNotReplicatedIndexes(object, indexes));
        UNIT_ASSERT(SetNotReplicatedIndexes(object, TVector<TNotReplicatedObject>{{"a", "ra"}, {"b", "other"}}));
        UNIT_ASSERT(SetNotReplicatedIndexes(object, indexes));
        NKikimrReplication::TSchemaSyncState out;
        state.Serialize(out);
        UNIT_ASSERT_VALUES_EQUAL(out.NotReplicatedObjectsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(out.GetNotReplicatedObjects(0).GetSrcPath(), "/Root/src/t/a");
        UNIT_ASSERT_VALUES_EQUAL(out.GetNotReplicatedObjects(1).GetSrcPath(), "/Root/src/t/b");
        UNIT_ASSERT_VALUES_EQUAL(out.GetNotReplicatedObjects(1).GetReason(), "rb");

        UNIT_ASSERT(SetNotReplicatedIndexes(object, TVector<TNotReplicatedObject>{}));
        UNIT_ASSERT(object.NotReplicatedIndexes.empty());
    }

    // A kept row and a not-replicated entry at its path are different generations unless their creations match.
    Y_UNIT_TEST(KeptRowMatchesEntryOfItsGeneration) {
        using EKind = TReplication::ETargetKind;
        TKeptObjects kept;
        kept.Add("/Root/src/t", EKind::Table, "5");
        UNIT_ASSERT(kept.Contains({"/Root/src/t", "Cannot describe table: UNAUTHORIZED", EKind::Table, "5"}));
        UNIT_ASSERT(!kept.Contains({"/Root/src/t", "Cannot describe table: UNAUTHORIZED", EKind::Table, "9"}));
        UNIT_ASSERT(!kept.Contains({"/Root/src/t", "Topics are not followed", EKind::Topic, "5"}));
        UNIT_ASSERT(!kept.Contains({"/Root/src/u", "Cannot describe table: UNAUTHORIZED", EKind::Table, "5"}));
        UNIT_ASSERT(!kept.Contains({"/Root/src/t", "Nested database is not entered"}));
        UNIT_ASSERT(kept.Contains({"/Root/src/t", "stored by an earlier version", EKind::Table}));
        UNIT_ASSERT(!kept.Contains({"/Root/src/t", "stored by an earlier version", EKind::Topic}));

        // A row kept without an identity is another generation than any entry that has one.
        kept.Add("/Root/src/v", EKind::Table, "");
        UNIT_ASSERT(!kept.Contains({"/Root/src/v", "Cannot describe table: UNAUTHORIZED", EKind::Table, "7"}));
        UNIT_ASSERT(kept.Contains({"/Root/src/v", "stored by an earlier version", EKind::Table}));
    }

    Y_UNIT_TEST(NotReplicatedObjectsOrderIsCanonical) {
        TSchemaSyncState state;
        const TVector<TNotReplicatedObject> sorted = {{"/Root/src/a", "ra", TReplication::ETargetKind::Topic}, {"/Root/src/b", "rb"}};
        UNIT_ASSERT(SetNotReplicatedObjects(state, {sorted[1], sorted[0]}));
        UNIT_ASSERT_VALUES_EQUAL(state.NotReplicatedObjects, sorted);
        UNIT_ASSERT(!SetNotReplicatedObjects(state, sorted));
        UNIT_ASSERT(!SetNotReplicatedObjects(state, {sorted[1], sorted[0]}));
        UNIT_ASSERT(SetNotReplicatedObjects(state, {sorted[0]}));
        UNIT_ASSERT(SetNotReplicatedObjects(state, {}));
        UNIT_ASSERT(state.NotReplicatedObjects.empty());
    }

    Y_UNIT_TEST(NotReplicatedIndexColumnsRoundTrip) {
        using TNames = TControllerSchema::SchemaObjects::NotReplicatedIndexes;
        using TReasons = TControllerSchema::SchemaObjects::NotReplicatedReasons;
        auto raw = [](const TRawTypeValue& value) {
            return TString(static_cast<const char*>(value.Data()), value.Size());
        };
        const TVector<TNotReplicatedObject> entries = {{"x", "rx"}, {"y", ""}};
        const auto names = NIceDb::TConvert<TNames, TRawTypeValue>::Convert(entries);
        const auto reasons = NIceDb::TConvert<TReasons, TRawTypeValue>::Convert(entries);
        UNIT_ASSERT_VALUES_EQUAL(raw(names), "x/y");
        UNIT_ASSERT_VALUES_EQUAL(raw(reasons), "rx\n");
        const TVector<TNotReplicatedObject> decoded = MergeNotReplicatedReasons(
            NIceDb::TConvert<TNames, TNames::Type>::Convert(static_cast<const TRawTypeValue&>(names)),
            NIceDb::TConvert<TReasons, TReasons::Type>::Convert(static_cast<const TRawTypeValue&>(reasons)));
        UNIT_ASSERT_VALUES_EQUAL(decoded, (TVector<TNotReplicatedObject>{{"x", "rx"}, {"y", "Reason not recorded by an earlier version"}}));
        // a row written before the reasons column
        UNIT_ASSERT_VALUES_EQUAL(MergeNotReplicatedReasons(TNames::Decode("x/y"), {}),
            (TVector<TNotReplicatedObject>{{"x", "Reason not recorded by an earlier version"},
                {"y", "Reason not recorded by an earlier version"}}));
    }

    Y_UNIT_TEST(PersistNotReplicatedObjects) {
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
        auto load = [&] {
            TVector<TNotReplicatedObject> entries;
            run([&] {
                auto row = db.Table<Schema::SchemaSync>().Key(7).Select();
                UNIT_ASSERT(row.IsReady() && row.IsValid());
                entries = ParseNotReplicatedObjects(row.GetValueOrDefault<Schema::SchemaSync::NotReplicated>(TString()));
            });
            return entries;
        };

        run([&] { db.Materialize<Schema>(); });
        const TVector<TNotReplicatedObject> entries = {{"/Root/src/topic", "Topics are not followed", TReplication::ETargetKind::Topic, "20"},
            {"/Root/src/db", ""}, {"/Root/src/t", "Cannot describe table: UNAUTHORIZED", TReplication::ETargetKind::Table, "9"}};
        run([&] { PersistNotReplicatedObjects(db, 7, entries); });
        UNIT_ASSERT_VALUES_EQUAL(load(), entries);
        // A controller before the Kind oneof reads only field 3: topics keep it, the rest read as indexes.
        run([&] {
            auto row = db.Table<Schema::SchemaSync>().Key(7).Select();
            UNIT_ASSERT(row.IsReady() && row.IsValid());
            NKikimrReplication::TSchemaSyncState stored;
            UNIT_ASSERT(stored.ParseFromString(row.GetValue<Schema::SchemaSync::NotReplicated>()));
            UNIT_ASSERT_VALUES_EQUAL(stored.NotReplicatedObjectsSize(), 3);
            for (const auto& item : stored.GetNotReplicatedObjects()) {
                UNIT_ASSERT_VALUES_EQUAL_C(item.GetTopic(), item.HasTopicKind(), item.ShortDebugString());
            }
        });
        run([&] { PersistNotReplicatedObjects(db, 7, {}); });
        UNIT_ASSERT(load().empty());

        // An entry stored by an earlier controller: only the bool field 3, no identity.
        NKikimrReplication::TSchemaSyncState earlier;
        auto& item = *earlier.AddNotReplicatedObjects();
        item.SetSrcPath("/Root/src/topic");
        item.SetReason("Topics are not followed");
        item.SetTopic(true);
        UNIT_ASSERT_VALUES_EQUAL(ParseNotReplicatedObjects(earlier.SerializeAsString()),
            (TVector<TNotReplicatedObject>{{"/Root/src/topic", "Topics are not followed", TReplication::ETargetKind::Topic}}));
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
            .SrcIdentity = "100", .State = ESchemaObjectState::Dropping, .TargetId = 5, .MissingCount = 2, .Issue = "gone",
            .NotReplicatedIndexes = {{"x", "rx"}, {"y", ""}}, .Kind = TReplication::ETargetKind::Topic, .PartitionCount = 4};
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
            UNIT_ASSERT_VALUES_EQUAL(MergeNotReplicatedReasons(object.GetValue<Schema::SchemaObjects::NotReplicatedIndexes>(),
                object.GetValue<Schema::SchemaObjects::NotReplicatedReasons>()),
                (TVector<TNotReplicatedObject>{{"x", "rx"}, {"y", "Reason not recorded by an earlier version"}}));
            UNIT_ASSERT(object.GetValueOrDefault<Schema::SchemaObjects::Kind>() == TReplication::ETargetKind::Topic);
            UNIT_ASSERT_VALUES_EQUAL(object.GetValueOrDefault<Schema::SchemaObjects::PartitionCount>(), 4);

            auto table = db.Table<Schema::SchemaObjects>().Key(7, 2).Select();
            UNIT_ASSERT(table.IsReady() && table.IsValid());
            UNIT_ASSERT(table.GetValueOrDefault<Schema::SchemaObjects::Kind>() == TReplication::ETargetKind::Table);
            UNIT_ASSERT_VALUES_EQUAL(table.GetValueOrDefault<Schema::SchemaObjects::PartitionCount>(), 0);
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

    Y_UNIT_TEST(RowWithoutKindLoadsAsTable) {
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

        run([&] { db.Materialize<Schema>(); });
        // the columns of a row written before Kind and PartitionCount existed
        run([&] {
            db.Table<Schema::SchemaObjects>().Key(7, 1).Update(
                NIceDb::TUpdate<Schema::SchemaObjects::SrcPath>("/Root/src/a"),
                NIceDb::TUpdate<Schema::SchemaObjects::DstPath>("/Root/dst/a"),
                NIceDb::TUpdate<Schema::SchemaObjects::SrcIdentity>("100"),
                NIceDb::TUpdate<Schema::SchemaObjects::State>(ESchemaObjectState::Active),
                NIceDb::TUpdate<Schema::SchemaObjects::TargetId>(3));
        });
        run([&] {
            auto row = db.Table<Schema::SchemaObjects>().Key(7, 1).Select();
            UNIT_ASSERT(row.IsReady() && row.IsValid());
            UNIT_ASSERT(!row.HaveValue<Schema::SchemaObjects::Kind>());
            UNIT_ASSERT(!row.HaveValue<Schema::SchemaObjects::PartitionCount>());
            UNIT_ASSERT(row.GetValueOrDefault<Schema::SchemaObjects::Kind>() == TReplication::ETargetKind::Table);
            UNIT_ASSERT_VALUES_EQUAL(row.GetValueOrDefault<Schema::SchemaObjects::PartitionCount>(), 0);
        });

        TSchemaObject object{.Id = 1, .SrcPath = "/Root/src/a", .DstPath = "/Root/dst/a", .SrcIdentity = "100",
            .State = ESchemaObjectState::Active, .TargetId = 3, .Kind = TReplication::ETargetKind::Topic, .PartitionCount = 2};
        run([&] { PersistSchemaObject(db, 7, object); });
        run([&] {
            auto row = db.Table<Schema::SchemaObjects>().Key(7, 1).Select();
            UNIT_ASSERT(row.IsReady() && row.IsValid());
            UNIT_ASSERT(row.GetValueOrDefault<Schema::SchemaObjects::Kind>() == TReplication::ETargetKind::Topic);
            UNIT_ASSERT_VALUES_EQUAL(row.GetValueOrDefault<Schema::SchemaObjects::PartitionCount>(), 2);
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

    Y_UNIT_TEST(PublicDescribe) {
        using EObjectState = NYdb::NReplication::TReplicationDescription::TSchemaSyncObject::EState;
        TSchemaSyncEnv env(true, TSchemaSyncEnv::DefaultFlags(), {}, "/Root/src", TSchemaSyncEnv::UnreachableEndpoint);
        SeedObjects(env, env.GetReplicationId());
        env.RebootController();

        const auto result = PublicDescribe(env);
        const auto& sync = result.GetReplicationDescription().GetSchemaSync();
        UNIT_ASSERT(sync);
        UNIT_ASSERT(sync->InitialRoundDone);
        UNIT_ASSERT_VALUES_EQUAL(*sync->LastRoundTime, TInstant::Seconds(1700000000));
        UNIT_ASSERT(!sync->LastWalkTime);
        UNIT_ASSERT_VALUES_EQUAL(sync->RoundIssues.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sync->RoundIssues.begin()->GetMessage(), "listing failed");
        UNIT_ASSERT_VALUES_EQUAL(sync->ObjectCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(sync->Objects.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sync->Objects[0].SrcPath, "/Root/src/b");
        UNIT_ASSERT_VALUES_EQUAL(sync->Objects[0].DstPath, "/Root/dst/b");
        UNIT_ASSERT(sync->Objects[0].State == EObjectState::Blocked);
        UNIT_ASSERT_VALUES_EQUAL(sync->Objects[0].Issues.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sync->Objects[0].Issues.begin()->GetMessage(), "occupied");
        UNIT_ASSERT(sync->NotReplicatedObjects.empty());
    }

    Y_UNIT_TEST(PublicDescribeWithoutMode) {
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(false);
        TSchemaSyncEnv env(false, flags);
        UNIT_ASSERT(!PublicDescribe(env).GetReplicationDescription().GetSchemaSync());
    }

    Y_UNIT_TEST(NotFollowedIndexIsListed) {
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.SetEnableAsyncIndexReplication(false);
        TSchemaSyncEnv env(true, flags, {R"(
            CREATE TABLE `/Root/src/table` (key Uint32, value Utf8, PRIMARY KEY (key));
        )"});

        const auto waitFor = [&](const char* what, auto&& pred) {
            for (int i = 0; i < 600; ++i) {
                const auto result = PublicDescribe(env);
                const auto& desc = result.GetReplicationDescription();
                UNIT_ASSERT_C(desc.GetState() != NYdb::NReplication::TReplicationDescription::EState::Error,
                    desc.GetErrorState().GetIssues().ToString());
                if (pred(desc)) {
                    return;
                }
                Sleep(TDuration::MilliSeconds(100));
            }
            UNIT_FAIL("Timed out waiting for " << what << ": " << env.Describe().ShortDebugString());
        };

        waitFor("the source changefeed", [&](const auto& desc) {
            const auto items = desc.GetItems();
            return items.size() == 1 && items[0].SrcChangefeedName;
        });
        UNIT_ASSERT(PublicDescribe(env).GetReplicationDescription().GetSchemaSync()->NotReplicatedObjects.empty());

        NYdb::NTable::TTableClient client(env.Source.GetDriver());
        auto session = env.Source.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        for (int i = 0;; ++i) {
            // the table can still be under the changefeed's operation
            const auto result = env.Source.RunCall([&] {
                return session.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD INDEX by_async GLOBAL ASYNC ON (value);").GetValueSync();
            });
            if (result.IsSuccess()) {
                break;
            }
            UNIT_ASSERT_C(i < 100, result.GetIssues().ToString());
            Sleep(TDuration::MilliSeconds(100));
        }
        waitFor("the index in not_replicated", [&](const auto& desc) {
            const auto& notReplicated = desc.GetSchemaSync()->NotReplicatedObjects;
            return notReplicated.size() == 1 && notReplicated[0].SourcePath == "/Root/src/table/by_async";
        });
        const auto dst = env.Destination.GetDescription("/Root/dst/table");
        UNIT_ASSERT_C(dst.GetPathDescription().HasTable(), dst.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(dst.GetPathDescription().GetTable().TableIndexesSize(), 0);

        // Persisted per object: listed right after a reboot, before any round.
        env.RebootController();
        const auto isListed = [&] {
            const auto result = PublicDescribe(env);
            const auto notReplicated = result.GetReplicationDescription().GetSchemaSync()->NotReplicatedObjects;
            return notReplicated.size() == 1 && notReplicated[0].SourcePath == "/Root/src/table/by_async";
        };
        UNIT_ASSERT_C(isListed(), env.Describe().ShortDebugString());
        env.WaitRound();
        UNIT_ASSERT_C(isListed(), env.Describe().ShortDebugString());
    }

    Y_UNIT_TEST(IndexLeftOutAtJoinIsListed) {
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.SetEnableAsyncIndexReplication(false);
        TSchemaSyncEnv env(true, flags, {R"(
            CREATE TABLE `/Root/src/table` (key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_async GLOBAL ASYNC ON (value));
        )"});

        for (int i = 0;; ++i) {
            const auto result = PublicDescribe(env);
            const auto& desc = result.GetReplicationDescription();
            UNIT_ASSERT_C(desc.GetState() != NYdb::NReplication::TReplicationDescription::EState::Error,
                desc.GetErrorState().GetIssues().ToString());
            const auto& notReplicated = desc.GetSchemaSync()->NotReplicatedObjects;
            if (notReplicated.size() == 1 && notReplicated[0].SourcePath == "/Root/src/table/by_async") {
                break;
            }
            UNIT_ASSERT_C(i < 600, "Timed out waiting for the index in not_replicated: " << env.Describe().ShortDebugString());
            Sleep(TDuration::MilliSeconds(100));
        }
        const auto dst = env.Destination.GetDescription("/Root/dst/table");
        UNIT_ASSERT_C(dst.GetPathDescription().HasTable(), dst.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(dst.GetPathDescription().GetTable().TableIndexesSize(), 0);

        env.RebootController();
        const auto rebooted = PublicDescribe(env);
        const auto& sync = rebooted.GetReplicationDescription().GetSchemaSync();
        UNIT_ASSERT_VALUES_EQUAL(sync->NotReplicatedObjects.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sync->NotReplicatedObjects[0].SourcePath, "/Root/src/table/by_async");
        UNIT_ASSERT_VALUES_EQUAL(sync->NotReplicatedObjects[0].Reason, "Async index replication is not enabled");
    }

    // YDBBUGS-1549: an excluded topic carries its reason in the public describe across rounds and a reboot.
    Y_UNIT_TEST_TWIN(ExcludedTopicReasonInPublicDescribe, FlagOffAtRuntime) {
        auto flags = FlagOffAtRuntime ? TSchemaSyncEnv::TopicFlags() : TSchemaSyncEnv::DefaultFlags();
        TSchemaSyncEnv env(true, flags);
        env.WaitFor([&] { return env.Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
        if (FlagOffAtRuntime) {
            env.Destination.GetRuntime().GetAppData().FeatureFlags.SetEnableTopicReplication(false);
        }
        const TString reason = FlagOffAtRuntime ? "Topic replication is not enabled" : "Topics are not followed";
        env.CreateTopic(env.Source, "/Root/src/topic");
        const auto hasReason = [&] {
            const auto result = PublicDescribe(env);
            const auto& schemaSync = result.GetReplicationDescription().GetSchemaSync();
            UNIT_ASSERT_C(schemaSync, "no schema_sync in the public describe");
            const auto& notReplicated = schemaSync->NotReplicatedObjects;
            return notReplicated.size() == 1 && notReplicated[0].SourcePath == "/Root/src/topic"
                && notReplicated[0].Reason == reason;
        };
        env.WaitFor(hasReason, "topic listed with its reason");
        auto& source = env.Source.GetRuntime();
        auto closed = std::make_shared<std::atomic<bool>>(false);
        auto held = std::make_shared<std::atomic<ui32>>(0);
        const auto hold = source.Register(new TNavigateHold(source.GetLocalServiceId(MakeTxProxyID()), closed, held));
        source.RegisterService(MakeTxProxyID(), hold);
        for (bool reboot : {false, true}) {
            if (reboot) {
                closed->store(true);
                env.RebootController();
                // The reason must come from the persisted state: the first round after the boot is held.
                env.WaitFor([&] { return held->load() > 0; }, "a held round");
                UNIT_ASSERT_C(hasReason(), env.Describe().ShortDebugString());
                closed->store(false);
                source.Send(new IEventHandle(hold, env.Source.GetSender(), new TEvents::TEvWakeup(TNavigateHold::ReleaseTag)));
            }
            for (int i = 0; i < 3; ++i) {
                env.WaitRound();
                UNIT_ASSERT_C(hasReason(), env.Describe().ShortDebugString());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 0);
    }

    Y_UNIT_TEST(ShouldWarnFromSchemaObjectWhenTargetHasNoNotReplicatedIndexes) {
        // given
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.SetEnableAsyncIndexReplication(false);
        TSchemaSyncEnv env(true, flags, {R"(
            CREATE TABLE `/Root/src/table` (key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_async GLOBAL ASYNC ON (value));
        )"});
        WaitForNotReplicatedIndex(env);
        env.LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Targets key '('('NotReplicatedIndexes (Null))))))
        ))", env.GetReplicationId(), env.Describe().GetTargets(0).GetId()));

        // when
        env.RebootController();

        // then
        const auto record = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(record.TargetsSize(), 1, record.ShortDebugString());
        const auto& target = record.GetTargets(0);
        UNIT_ASSERT_VALUES_EQUAL_C(target.IssuesSize(), 1, target.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(target.GetIssues(0).severity(), static_cast<ui32>(NYdb::NIssue::ESeverity::Warning));
        UNIT_ASSERT_STRING_CONTAINS(target.GetIssues(0).message(), "by_async");
    }

    Y_UNIT_TEST(ShouldNotWarnWhenSchemaObjectNoLongerListsIndex) {
        // given
        auto flags = TSchemaSyncEnv::DefaultFlags();
        flags.SetEnableAsyncIndexReplication(false);
        TSchemaSyncEnv env(true, flags, {R"(
            CREATE TABLE `/Root/src/table` (key Uint32, value Utf8, PRIMARY KEY (key), INDEX by_async GLOBAL ASYNC ON (value));
        )"});
        WaitForNotReplicatedIndex(env);
        const auto rid = env.GetReplicationId();
        env.LocalQuery(Sprintf(R"((
            (let object '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (let target '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList
                (UpdateRow 'SchemaObjects object '('('NotReplicatedIndexes (Utf8 '""))))
                (UpdateRow 'Targets target '('('NotReplicatedIndexes (Utf8 '"by_async"))))))
        ))", rid, ReadSchemaObjectId(env, rid), rid, env.Describe().GetTargets(0).GetId()));

        // when
        env.RebootController();

        // then
        const auto record = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(record.TargetsSize(), 1, record.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(record.GetTargets(0).IssuesSize(), 0, record.ShortDebugString());
    }

    Y_UNIT_TEST(AddedUniqueIndexKeepsReplicationRunning) {
        CheckUnsupportedAddedIndex("GLOBAL UNIQUE SYNC");
    }

    Y_UNIT_TEST(AddedAsyncIndexKeepsReplicationRunning) {
        CheckUnsupportedAddedIndex("GLOBAL ASYNC");
    }

    Y_UNIT_TEST(AddedSyncIndexKeepsReplicationRunning) {
        CheckUnsupportedAddedIndex("GLOBAL SYNC");
    }

    Y_UNIT_TEST(AddedUniqueIndexFailsReplicationUnderStrictPolicy) {
        CheckUnsupportedAddedIndex("GLOBAL UNIQUE SYNC", true);
    }

    Y_UNIT_TEST(AddedSyncIndexFailsReplicationUnderStrictPolicy) {
        CheckUnsupportedAddedIndex("GLOBAL SYNC", true);
    }
}

}
