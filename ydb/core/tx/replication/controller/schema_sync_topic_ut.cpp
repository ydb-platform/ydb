#include "schema_sync_ut_env.h"

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>

namespace NKikimr::NReplication::NController {

namespace {

const TString SrcTopic = "/Root/src/topic";
const TString DstTopic = "/Root/dst/topic";

class TTopicSyncEnv: public TSchemaSyncEnv {
public:
    explicit TTopicSyncEnv(const TVector<TString>& sourceSetup = {}, const TFeatureFlags& flags = TopicFlags())
        : TSchemaSyncEnv(true, flags, sourceSetup, "/Root/src", {}, "[::1]")
    {
    }

    bool DstExists(const TString& path) {
        return Destination.GetDescription(path).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
    }

    std::optional<ui64> EndOffset(TEnv& env, const TString& path) {
        const auto desc = DescribeTopic(env, path);
        if (!desc || desc->GetPartitions().empty() || !desc->GetPartitions().front().GetPartitionStats()) {
            return std::nullopt;
        }
        return desc->GetPartitions().front().GetPartitionStats()->GetEndOffset();
    }

    TVector<TString> Consumers(const TString& path) {
        const auto desc = DescribeTopic(Source, path);
        UNIT_ASSERT_C(desc, "no source topic " << path);
        TVector<TString> names;
        for (const auto& consumer : desc->GetConsumers()) {
            names.emplace_back(consumer.GetConsumerName());
        }
        return names;
    }

    TString MirrorConsumer(const TString& path) {
        return Destination.GetDescription(path).GetPathDescription().GetPersQueueGroup()
            .GetPQTabletConfig().GetPartitionConfig().GetMirrorFrom().GetConsumer();
    }

    // Waits until the destination topic holds exactly the given messages.
    void WaitMirrored(const TVector<TString>& messages) {
        WaitFor([&] { return EndOffset(Destination, DstTopic) == ui64(messages.size()); },
            TStringBuilder() << messages.size() << " messages mirrored");
        UNIT_ASSERT_VALUES_EQUAL(ReadTopic(Destination, DstTopic, messages.size()), messages);
    }

    void WaitInitialRound() {
        WaitFor([&] { return Describe().GetSchemaSync().GetInitialRoundDone(); }, "initial round");
    }

    void CheckOneTopicTarget() {
        const auto desc = Describe();
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 1, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetTargets(0).GetDstPath(), DstTopic);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString());
        const auto consumers = Consumers(SrcTopic);
        UNIT_ASSERT_VALUES_EQUAL(consumers.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumers.front(), MirrorConsumer(DstTopic));
    }
};

}

Y_UNIT_TEST_SUITE(SchemaSyncTopics) {
    Y_UNIT_TEST(LateTopicJoinsAndMirrors) {
        TMirrorReaderFactory mirrorReader;
        TTopicSyncEnv env;
        env.SetMirrorReaderFactory(mirrorReader);
        env.WaitInitialRound();

        env.CreateTopic(env.Source, SrcTopic);
        env.WriteTopic(env.Source, SrcTopic, {"first", "second"});
        env.WaitMirrored({"first", "second"});
        env.CheckOneTopicTarget();

        // Messages written while the mirrorer is paused arrive once it resumes.
        mirrorReader.Pause();
        Y_DEFER { mirrorReader.Resume(); };
        env.WriteTopic(env.Source, SrcTopic, {"third"});
        Sleep(TDuration::Seconds(2));
        UNIT_ASSERT(env.EndOffset(env.Destination, DstTopic) == 2u);
        mirrorReader.Resume();
        env.WaitMirrored({"first", "second", "third"});
    }

    Y_UNIT_TEST(SourceDropDropsDestinationAndConsumer) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        env.CheckOneTopicTarget();

        env.DropTopic(env.Source, SrcTopic);
        env.WaitFor([&] { return !env.DstExists(DstTopic); }, "destination topic dropped");
        env.WaitFor([&] {
            const auto desc = env.Describe();
            return desc.TargetsSize() == 0 && desc.GetSchemaSync().GetObjectCount() == 0;
        }, "target and catalog row erased");
        env.WaitRound();
        const auto desc = env.Describe();
        UNIT_ASSERT_C(desc.GetState().HasStandBy(), desc.ShortDebugString());
        UNIT_ASSERT(!env.DescribeTopic(env.Source, SrcTopic));
    }

    Y_UNIT_TEST(DropAndRecreateKeepsOnlyNewMessages) {
        TTopicSyncEnv env({"CREATE TOPIC `/Root/src/topic`;"});
        env.WriteTopic(env.Source, SrcTopic, {"old-1", "old-2"});
        env.WaitMirrored({"old-1", "old-2"});
        const auto oldId = env.Destination.GetPathId(DstTopic);
        const auto oldConsumer = env.MirrorConsumer(DstTopic);

        env.DropTopic(env.Source, SrcTopic);
        env.CreateTopic(env.Source, SrcTopic);
        env.WriteTopic(env.Source, SrcTopic, {"new-1"});

        env.WaitFor([&] {
            return env.DstExists(DstTopic) && env.Destination.GetPathId(DstTopic) != oldId
                && !env.MirrorConsumer(DstTopic).empty();
        }, "new destination topic");
        env.WaitMirrored({"new-1"});
        UNIT_ASSERT_VALUES_UNEQUAL(env.MirrorConsumer(DstTopic), oldConsumer);
        env.WriteTopic(env.Source, SrcTopic, {"new-2"});
        env.WaitMirrored({"new-1", "new-2"});
        env.CheckOneTopicTarget();
    }

    Y_UNIT_TEST(RestartDuringJoinKeepsOneTarget) {
        TTopicSyncEnv env;
        env.WaitInitialRound();
        env.SetCreateStreamLimit(0);

        env.CreateTopic(env.Source, SrcTopic);
        env.WaitFor([&] { return env.Describe().TargetsSize() == 1; }, "joined target");
        env.RebootController();
        env.WaitRound();
        env.WaitRound();
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().TargetsSize(), 1);
        UNIT_ASSERT(!env.DstExists(DstTopic));

        env.SetCreateStreamLimit(1);
        env.PokeCreateStreamQueue();
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitMirrored({"a"});
        env.CheckOneTopicTarget();

        // A restart after the destination exists adopts it.
        env.RebootController();
        env.WaitRound();
        env.WriteTopic(env.Source, SrcTopic, {"b"});
        env.WaitMirrored({"a", "b"});
        env.CheckOneTopicTarget();
    }

    Y_UNIT_TEST(DoneBeforeJoinAddsNoTarget) {
        TTopicSyncEnv env;
        env.WaitInitialRound();
        env.Exec(env.Destination, TStringBuilder() << "ALTER ASYNC REPLICATION `" << TSchemaSyncEnv::ReplicationPath
            << "` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        env.WaitFor([&] { return env.Describe().GetState().HasDone(); }, "done");

        env.CreateTopic(env.Source, SrcTopic);
        Sleep(TDuration::Seconds(4));
        const auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 0);
        UNIT_ASSERT(!env.DstExists(DstTopic));
        UNIT_ASSERT(env.Consumers(SrcTopic).empty());
    }

    Y_UNIT_TEST(TableAndTopicBothActiveWithKnownLag) {
        TTopicSyncEnv env({
            "CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key));",
            "CREATE TOPIC `/Root/src/topic`;",
        });
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "a"u);)");
        env.WriteTopic(env.Source, SrcTopic, {"a"});
        env.WaitFor([&] { return env.Read(env.Destination, "/Root/dst/t") == R"([[[1u];["a"]]])"; }, "table");
        env.WaitMirrored({"a"});

        const auto lagKnown = [&] {
            const auto desc = env.Describe();
            return desc.GetState().HasStandBy() && desc.GetState().GetStandBy().HasLagMilliSeconds();
        };
        env.WaitFor(lagKnown, "replication lag");
        auto desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 2, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetSchemaSync().ObjectsSize(), 0, desc.ShortDebugString());

        // A topic joining later does not hide the lag either.
        env.CreateTopic(env.Source, "/Root/src/late");
        env.WaitFor([&] { return env.Describe().TargetsSize() == 3; }, "late topic target");
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (2u, "b"u);)");
        env.WaitFor(lagKnown, "replication lag after a late topic");

        env.RebootController();
        env.ExecData(env.Source, R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (3u, "c"u);)");
        env.WaitFor(lagKnown, "replication lag after a restart");
        desc = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 3, desc.ShortDebugString());
        UNIT_ASSERT_C(!desc.GetState().HasError(), desc.ShortDebugString());
    }

    Y_UNIT_TEST(TopicNotReplicatedWithoutFollowTopics) {
        TTopicSyncEnv env({}, TSchemaSyncEnv::DefaultFlags());
        env.WaitInitialRound();
        env.CreateTopic(env.Source, SrcTopic);

        NKikimrReplication::TEvDescribeReplicationResult desc;
        env.WaitFor([&] {
            desc = env.Describe();
            for (const auto& path : desc.GetSchemaSync().GetNotReplicated()) {
                if (path.EndsWith("/topic")) {
                    return true;
                }
            }
            return false;
        }, "topic listed as not replicated");
        UNIT_ASSERT_VALUES_EQUAL_C(desc.TargetsSize(), 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetSchemaSync().GetObjectCount(), 0);
        UNIT_ASSERT(!env.DstExists(DstTopic));
        UNIT_ASSERT(env.Consumers(SrcTopic).empty());
    }
}

}
