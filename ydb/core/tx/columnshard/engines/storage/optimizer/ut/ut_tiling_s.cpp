#include <ydb/core/formats/arrow/rows/view.h>
#include <ydb/core/tx/columnshard/common/portion.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/tiling/counters.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/tiling/tiling-s/planner.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/size_literals.h>
#include <util/system/hp_timer.h>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

namespace {

struct TTestPortion {
    using TPtr = std::shared_ptr<TTestPortion>;
    using TConstPtr = std::shared_ptr<const TTestPortion>;

    ui64 PortionId;
    ui64 Start;
    ui64 Finish;
    ui64 BlobBytes;
    /// The budget reads raw bytes, the small-portion rule blob bytes; equal unless a test says otherwise.
    ui64 RawBytes;
    ui64 Snapshot;
    NPortion::EProduced Produced;
    ui32 CompactionLevel;

    TTestPortion(const ui64 portionId, const ui64 start, const ui64 finish, const ui64 blobBytes, const ui64 snapshot,
        const NPortion::EProduced produced = NPortion::INSERTED, const ui32 compactionLevel = 0)
        : PortionId(portionId)
        , Start(start)
        , Finish(finish)
        , BlobBytes(blobBytes)
        , RawBytes(blobBytes)
        , Snapshot(snapshot)
        , Produced(produced)
        , CompactionLevel(compactionLevel)
    {
    }

    ui64 GetPortionId() const {
        return PortionId;
    }

    ui64 IndexKeyStart() const {
        return Start;
    }

    ui64 IndexKeyEnd() const {
        return Finish;
    }

    ui64 GetTotalBlobBytes() const {
        return BlobBytes;
    }

    ui64 GetTotalRawBytes() const {
        return RawBytes;
    }

    ui64 RecordSnapshotMin() const {
        return Snapshot;
    }

    NPortion::EProduced GetProduced() const {
        return Produced;
    }

    ui32 GetCompactionLevel() const {
        return CompactionLevel;
    }
};

using TCore = TSnapshotTiling<ui64, TTestPortion, ui64>;

constexpr ui64 SMALL = 100;
constexpr ui64 LARGE = 4'000;

TSnapshotTilingSettings TestSettings() {
    TSnapshotTilingSettings settings;
    settings.AccumulatorPortionSizeLimit = 1'000;
    settings.PortionExpectedSize = 4'000;
    settings.AccumulatorTaskBytes = settings.LevelTaskBytes = settings.SnapshotTaskBytes = 64'000;
    // Test clocks are small integers read as seconds; the delay source stays out of the way unless a test asks for it.
    settings.DelayTrigger = TDuration::Seconds(100'000);
    settings.DelayOverload = TDuration::Seconds(200'000);
    return settings;
}

TTestPortion::TPtr Portion(const ui64 id, const ui64 start, const ui64 finish, const ui64 snapshot, const ui64 bytes = LARGE) {
    return std::make_shared<TTestPortion>(id, start, finish, bytes, snapshot);
}

TTestPortion::TPtr LinePortion(const ui64 id, const ui64 start, const ui64 finish, const ui64 snapshot) {
    return std::make_shared<TTestPortion>(id, start, finish, LARGE, snapshot, NPortion::SPLIT_COMPACTED, LINE_LEVEL);
}

TTestPortion::TPtr EvictedPortion(const ui64 id, const ui64 start, const ui64 finish, const ui64 snapshot) {
    return std::make_shared<TTestPortion>(id, start, finish, LARGE, snapshot, NPortion::EVICTED);
}

struct TFixture {
    NTiling::TCounters Counters;
    TCore Core;
    /// Inputs of running tasks, as the engine's locks manager would report them.
    THashSet<ui64> Locked;
    /// How often the core asked, for the tests of what a request scans.
    mutable ui64 LockQueries = 0;

    explicit TFixture(TSnapshotTilingSettings settings = TestSettings())
        : Core(std::move(settings), Counters)
    {
        Core.UpdateClock({ .Now = 1'000, .SettledBefore = 990 });
    }

    /// First batch: the bootstrap load.
    void Load(std::vector<TTestPortion::TPtr> portions) {
        Core.ModifyPortions(portions, {});
        Check();
    }

    void Add(const TTestPortion::TPtr& p) {
        Core.ModifyPortions({ p }, {});
        Check();
    }

    void Remove(const TTestPortion::TPtr& p) {
        Core.ModifyPortions({}, { p });
        Check();
    }

    void Check() const {
        const auto status = Core.CheckInvariants();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetErrorMessage());
    }

    ui8 LevelOf(const ui64 id) const {
        const auto level = Core.GetLayout().GetLevelOf(id);
        UNIT_ASSERT_C(level, "portion " << id << " is not tracked");
        return *level;
    }

    bool IsLocked(const TTestPortion::TConstPtr& p) const {
        ++LockQueries;
        return Locked.contains(p->GetPortionId());
    }

    /// A task request as the engine makes it: the inputs of running tasks are locked, the task taken gets locked.
    std::optional<TCore::TTask> Take() {
        auto task = Core.TakeNextTask([this](const TTestPortion::TConstPtr& p) {
            return IsLocked(p);
        });
        if (task) {
            Lock(*task);
        }
        Check();
        return task;
    }

    std::optional<TCore::TTask> TakeAdvance() {
        auto task = Core.TakeAdvanceTask([this](const TTestPortion::TConstPtr& p) {
            return IsLocked(p);
        });
        if (task) {
            Lock(*task);
        }
        Check();
        return task;
    }

    void Lock(const TCore::TTask& task) {
        for (const auto& p : task.Portions) {
            Locked.insert(p->GetPortionId());
        }
    }

    /// The engine released the task's locks, as it does on success and on abort alike.
    void ReleaseLocks(const TCore::TTask& task) {
        for (const auto& p : task.Portions) {
            Locked.erase(p->GetPortionId());
        }
    }

    /// The engine finished the task: its inputs are removed, the given outputs are added.
    void Finish(const TCore::TTask& task, std::vector<TTestPortion::TPtr> outputs = {}) {
        ReleaseLocks(task);
        Core.ModifyPortions(outputs, task.Portions);
        Check();
    }

    /// The task aborted: its locks are gone, and the next task request's first step puts the inputs back.
    void Abort(const TCore::TTask& task) {
        ReleaseLocks(task);
        Core.Resync([this](const TTestPortion::TConstPtr& p) {
            return IsLocked(p);
        });
        Check();
    }

    static std::vector<ui64> Ids(const TCore::TTask& task) {
        std::vector<ui64> ids;
        for (const auto& p : task.Portions) {
            ids.push_back(p->GetPortionId());
        }
        std::sort(ids.begin(), ids.end());
        return ids;
    }

    static TString Cuts(const TCore::TTask& task) {
        TStringBuilder out;
        for (const auto& cut : task.CheckPoints) {
            out << (cut.KeyBelongsToLeft ? "]" : "[") << cut.Key << " ";
        }
        return out;
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TilingSSettings) {
    Y_UNIT_TEST(Validate) {
        TSnapshotTilingSettings settings;
        UNIT_ASSERT_C(settings.Validate().IsSuccess(), settings.Validate().GetErrorMessage());
        // 256 MB holds sixteen 8 MB portions; 32 MB portions need 512 MB in the budget of every kind.
        settings.PortionExpectedSize = 8_MB;
        UNIT_ASSERT(settings.Validate().IsSuccess());
        settings.PortionExpectedSize = 32_MB;
        UNIT_ASSERT(!settings.Validate().IsSuccess());
        settings.AccumulatorTaskBytes = settings.SnapshotTaskBytes = 512_MB;
        UNIT_ASSERT(!settings.Validate().IsSuccess());
        settings.LevelTaskBytes = 512_MB;
        UNIT_ASSERT(settings.Validate().IsSuccess());
        // The overload height must be above the trigger.
        settings.OverloadHeight = settings.TriggerHeight;
        UNIT_ASSERT(!settings.Validate().IsSuccess());
        // By default there is a delay trigger and no delay overload; an overload needs a trigger below it.
        TSnapshotTilingSettings delay;
        UNIT_ASSERT(delay.DelayTrigger && !delay.DelayOverload);
        delay.DelayOverload = *delay.DelayTrigger;
        UNIT_ASSERT(!delay.Validate().IsSuccess());
        delay.DelayOverload = *delay.DelayTrigger + TDuration::Seconds(1);
        UNIT_ASSERT(delay.Validate().IsSuccess());
        delay.DelayTrigger.reset();
        UNIT_ASSERT(!delay.Validate().IsSuccess());
        delay.DelayOverload.reset();
        UNIT_ASSERT(delay.Validate().IsSuccess());
        // A product that does not fit 64 bits is rejected, not wrapped.
        TSnapshotTilingSettings huge;
        huge.PortionExpectedSize = 1ULL << 60;
        UNIT_ASSERT(!huge.Validate().IsSuccess());
    }

    Y_UNIT_TEST(Json) {
        TSnapshotTilingSettings settings;
        NJson::TJsonValue json(NJson::JSON_MAP);
        json["task_bytes"] = 128_MB;
        json["task_portions"] = 500;
        json["snapshot_task_portions"] = 300;
        json["ideal_sweep_budgets"] = 4;
        const auto status = settings.DeserializeFromJson(json);
        UNIT_ASSERT_C(status.IsSuccess(), status.GetErrorMessage());
        // The shorthands set every kind; a key of its own wins whatever the order the keys are read in.
        UNIT_ASSERT_VALUES_EQUAL(settings.AccumulatorTaskBytes, 128_MB);
        UNIT_ASSERT_VALUES_EQUAL(settings.LevelTaskBytes, 128_MB);
        UNIT_ASSERT_VALUES_EQUAL(settings.SnapshotTaskBytes, 128_MB);
        UNIT_ASSERT_VALUES_EQUAL(settings.AccumulatorTaskPortions, 500);
        UNIT_ASSERT_VALUES_EQUAL(settings.LevelTaskPortions, 500);
        UNIT_ASSERT_VALUES_EQUAL(settings.SnapshotTaskPortions, 300);
        UNIT_ASSERT_VALUES_EQUAL(settings.IdealSweepBudgets, 4);
        // The serialized form has no shorthand and reads back to the same settings.
        const auto back = settings.SerializeToJson();
        UNIT_ASSERT(!back.Has("task_bytes"));
        TSnapshotTilingSettings restored;
        UNIT_ASSERT(restored.DeserializeFromJson(back).IsSuccess());
        UNIT_ASSERT(restored.SerializeToJson() == back);
        // The two delays take null for not set, written back as zero; an absent key is the default.
        UNIT_ASSERT_VALUES_EQUAL(back["delay_trigger_seconds"].GetUIntegerSafe(), settings.DelayTrigger->Seconds());
        UNIT_ASSERT_VALUES_EQUAL(back["delay_overload_seconds"].GetUIntegerSafe(), 0);
        NJson::TJsonValue delays(NJson::JSON_MAP);
        delays["delay_trigger_seconds"] = NJson::TJsonValue(NJson::JSON_NULL);
        TSnapshotTilingSettings withoutTrigger;
        UNIT_ASSERT(withoutTrigger.DeserializeFromJson(delays).IsSuccess());
        UNIT_ASSERT(!withoutTrigger.DelayTrigger && !withoutTrigger.DelayOverload);
        UNIT_ASSERT_VALUES_EQUAL(withoutTrigger.SerializeToJson()["delay_trigger_seconds"].GetUIntegerSafe(), 0);
        delays["delay_trigger_seconds"] = 60;
        delays["delay_overload_seconds"] = 120;
        TSnapshotTilingSettings withBoth;
        UNIT_ASSERT(withBoth.DeserializeFromJson(delays).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(*withBoth.DelayTrigger, TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(*withBoth.DelayOverload, TDuration::Minutes(2));
        // A value that fails the validation, a value of another type and an unknown key are errors.
        json["ideal_sweep_budgets"] = 0;
        UNIT_ASSERT(!settings.DeserializeFromJson(json).IsSuccess());
        json["ideal_sweep_budgets"] = "4";
        UNIT_ASSERT(!settings.DeserializeFromJson(json).IsSuccess());
        json["ideal_sweep_budgets"] = -4;
        UNIT_ASSERT(!settings.DeserializeFromJson(json).IsSuccess());
        NJson::TJsonValue unknown(NJson::JSON_MAP);
        unknown["no_such_setting"] = 1;
        UNIT_ASSERT(!TSnapshotTilingSettings().DeserializeFromJson(unknown).IsSuccess());
        // Null means "not set" for the two delays only: for another setting it is an error, not an absent key.
        NJson::TJsonValue nullHeight(NJson::JSON_MAP);
        nullHeight["trigger_height"] = NJson::TJsonValue(NJson::JSON_NULL);
        UNIT_ASSERT(!TSnapshotTilingSettings().DeserializeFromJson(nullHeight).IsSuccess());
        // The keys of the planner container itself are not the planner's to judge.
        NJson::TJsonValue container(NJson::JSON_MAP);
        container["node_portions_count_limit"] = 1000;
        container["weight_kff"] = 1.5;
        UNIT_ASSERT(TSnapshotTilingSettings().DeserializeFromJson(container).IsSuccess());
        // Settings that were stored as JSON text are read with the unknown keys ignored.
        UNIT_ASSERT(TSnapshotTilingSettings().DeserializeFromJson(unknown, /*strict=*/false).IsSuccess());
    }

    Y_UNIT_TEST(Proto) {
        // The stored form holds every setting, a delay that is not set as zero, and reads back to the same settings.
        TSnapshotTilingSettings settings;
        settings.TriggerHeight = 3;
        settings.SettleTime = TDuration::Seconds(7);
        settings.DelayTrigger.reset();
        TSnapshotTilingSettings::TProto proto;
        settings.SerializeToProto(proto);
        UNIT_ASSERT(proto.HasDelayTriggerSeconds() && proto.HasDelayOverloadSeconds() && proto.HasMaxPriorityGap());
        UNIT_ASSERT(!proto.HasTaskBytes() && !proto.HasTaskPortions());
        UNIT_ASSERT_VALUES_EQUAL(proto.GetDelayTriggerSeconds(), 0);
        TSnapshotTilingSettings restored;
        UNIT_ASSERT(restored.DeserializeFromProto(proto).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(restored.TriggerHeight, 3);
        UNIT_ASSERT_VALUES_EQUAL(restored.SettleTime, TDuration::Seconds(7));
        UNIT_ASSERT(!restored.DelayTrigger && !restored.DelayOverload);
        UNIT_ASSERT(restored.SerializeToJson() == settings.SerializeToJson());
        // An absent field is the default.
        TSnapshotTilingSettings fromEmpty;
        UNIT_ASSERT(fromEmpty.DeserializeFromProto(TSnapshotTilingSettings::TProto()).IsSuccess());
        UNIT_ASSERT(fromEmpty.SerializeToJson() == TSnapshotTilingSettings().SerializeToJson());
        // A value beyond the range of its setting is an error, not a wrap.
        proto.SetTreeLevelsCount(257);
        UNIT_ASSERT(!restored.DeserializeFromProto(proto).IsSuccess());
        proto.SetTreeLevelsCount(settings.TreeLevelsCount);
        proto.SetCompactionThreads(1ULL << 32);
        UNIT_ASSERT(!restored.DeserializeFromProto(proto).IsSuccess());
    }

    Y_UNIT_TEST(DefaultPlanner) {
        UNIT_ASSERT_VALUES_EQUAL(IOptimizerPlannerConstructor::BuildDefault()->GetClassName(), "tiling-s");
        UNIT_ASSERT_VALUES_EQUAL(IOptimizerPlannerConstructor::BuildDefault("tiling++")->GetClassName(), "tiling++");
    }

    Y_UNIT_TEST(PlannerConstructor) {
        const auto build = [] {
            return IOptimizerPlannerConstructor::BuildDefault("tiling-s");
        };
        NJson::TJsonValue json(NJson::JSON_MAP);
        json["trigger_height"] = 3;
        json["task_bytes"] = 128_MB;
        json["delay_trigger_seconds"] = NJson::TJsonValue(NJson::JSON_NULL);
        json["node_portions_count_limit"] = 1000;
        const auto fromJson = build();
        const auto status = fromJson->DeserializeFromJson(json);
        UNIT_ASSERT_C(status.IsSuccess(), status.GetErrorMessage());
        // The planner stores its settings in a message of its own.
        IOptimizerPlannerConstructor::TProto proto;
        fromJson->SerializeToProto(proto);
        UNIT_ASSERT(proto.HasSnapshotTiling() && !proto.HasTiling());
        UNIT_ASSERT_VALUES_EQUAL(proto.GetSnapshotTiling().GetTriggerHeight(), 3);
        UNIT_ASSERT_VALUES_EQUAL(proto.GetSnapshotTiling().GetLevelTaskBytes(), 128_MB);
        UNIT_ASSERT_VALUES_EQUAL(proto.GetNodePortionsCountLimit(), 1000);
        const auto fromProto = build();
        UNIT_ASSERT(fromProto->DeserializeFromProto(proto));
        UNIT_ASSERT(fromProto->IsEqualTo(fromJson));
        // Settings stored as JSON text in tiling++'s message, the way they were before, still read, the unknown keys
        // ignored.
        IOptimizerPlannerConstructor::TProto text;
        text.SetNodePortionsCountLimit(1000);
        text.MutableTiling()->SetJson(R"({"trigger_height": 3, "task_bytes": 134217728, "delay_trigger_seconds": null, "no_such_setting": 1})");
        const auto fromText = build();
        UNIT_ASSERT(fromText->DeserializeFromProto(text));
        UNIT_ASSERT(fromText->IsEqualTo(fromJson));
        // Stored settings that do not pass the validation give way to the defaults instead of failing the tablet.
        IOptimizerPlannerConstructor::TProto broken;
        broken.MutableSnapshotTiling()->SetTriggerHeight(1);
        const auto fromBroken = build();
        UNIT_ASSERT(fromBroken->DeserializeFromProto(broken));
        UNIT_ASSERT(fromBroken->IsEqualTo(build()));
        // So does stored text that is not JSON. The parser forgives a lot, so the text is checked to be one it rejects.
        const TString notJson = "!";
        NJson::TJsonValue ignored;
        UNIT_ASSERT(!NJson::ReadJsonFastTree(notJson, &ignored));
        IOptimizerPlannerConstructor::TProto garbled;
        garbled.MutableTiling()->SetJson(notJson);
        const auto fromGarbled = build();
        UNIT_ASSERT(fromGarbled->DeserializeFromProto(garbled));
        UNIT_ASSERT(fromGarbled->IsEqualTo(build()));
    }
}

Y_UNIT_TEST_SUITE(TilingSPlacement) {
    Y_UNIT_TEST(ArrivalRule) {
        struct TCase {
            TString Name;
            TTestPortion::TPtr Arrival;
            ui8 Level;
        };

        // Against a line of one portion over the keys [0, 9] with snapshot 10, which is the placement threshold too.
        const std::vector<TCase> cases = {
            { "a small portion goes to the accumulator", Portion(2, 100, 109, 20, SMALL), ACCUMULATOR_LEVEL },
            { "old enough and free of the line: the line", Portion(2, 20, 29, 10), LINE_LEVEL },
            { "free but too fresh: a tree level", Portion(2, 20, 29, 11), FIRST_TREE_LEVEL },
            { "old enough but intersecting the line: a tree level", Portion(2, 5, 14, 10), FIRST_TREE_LEVEL },
            { "a shared border key intersects", Portion(2, 9, 9, 10), FIRST_TREE_LEVEL },
            { "the next key does not", Portion(2, 10, 10, 10), LINE_LEVEL },
            { "a persisted line level is honoured while the place is free", LinePortion(2, 20, 29, 50), LINE_LEVEL },
            { "and yields when the place is taken", LinePortion(2, 5, 29, 50), FIRST_TREE_LEVEL },
        };
        for (const auto& c : cases) {
            TFixture f;
            f.Load({ Portion(1, 0, 9, 10) });
            UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetPlacementThreshold(), 10);
            f.Add(c.Arrival);
            UNIT_ASSERT_VALUES_EQUAL_C(f.LevelOf(2), c.Level, c.Name);
            // S is the oldest portion outside the line.
            if (c.Level == LINE_LEVEL) {
                UNIT_ASSERT_C(!f.Core.GetCompactedSnapshot(), c.Name);
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(*f.Core.GetCompactedSnapshot(), c.Arrival->RecordSnapshotMin(), c.Name);
            }
        }
    }

    Y_UNIT_TEST(RaisingThresholdAdmitsLaterArrivals) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 20, 29, 15));
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(2), FIRST_TREE_LEVEL);
        f.Core.RaisePlacementThreshold(15);
        f.Add(Portion(3, 40, 49, 15));
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(3), LINE_LEVEL);
        f.Core.RaisePlacementThreshold(12);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetPlacementThreshold(), 15);
    }

    Y_UNIT_TEST(EvictedPortionsAreIgnored) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10), EvictedPortion(2, 0, 9, 1) });
        UNIT_ASSERT(!f.Core.GetLayout().GetLevelOf(2));
        f.Add(EvictedPortion(3, 100, 109, 1));
        UNIT_ASSERT(!f.Core.GetLayout().GetLevelOf(3));
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetRegistry().size(), 1);
        f.Remove(EvictedPortion(3, 100, 109, 1));
    }

    Y_UNIT_TEST(RemovalUpdatesEverySet) {
        TFixture f;
        const auto line = Portion(1, 0, 9, 10);
        const auto tree = Portion(2, 5, 14, 11);
        const auto small = Portion(3, 100, 109, 12, SMALL);
        f.Load({ line });
        f.Add(tree);
        f.Add(small);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetCompactedSnapshot(), 11);
        f.Remove(tree);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetTreeLevel(FIRST_TREE_LEVEL).Portions.size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetCompactedSnapshot(), 12);
        f.Remove(small);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetOutside().size(), 0);
        UNIT_ASSERT(!f.Core.GetCompactedSnapshot());
        f.Remove(line);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetRegistry().size(), 0);
    }
}

Y_UNIT_TEST_SUITE(TilingSBootstrap) {
    Y_UNIT_TEST(PlacesTheLoadedPortions) {
        struct TCase {
            TString Name;
            ui8 WidthThreshold = 10;
            ui8 TreeLevelsCount = 10;
            std::vector<TTestPortion::TPtr> Portions;
            /// The expected level of a portion, by id.
            std::vector<std::pair<ui64, ui8>> Levels;
            /// The expected placement threshold and S.
            std::optional<ui64> Y;
            std::optional<ui64> S;
        };

        const ui8 second = FIRST_TREE_LEVEL;
        const ui8 third = FIRST_TREE_LEVEL + 1;
        const std::vector<TCase> cases = {
            { .Name = "the line takes portions in snapshot order until the first that does not fit; the rest wait",
                .Portions = { Portion(4, 40, 49, 4), Portion(3, 5, 9, 3), Portion(1, 0, 9, 1), Portion(2, 20, 29, 2) },
                .Levels = { { 1, LINE_LEVEL }, { 2, LINE_LEVEL }, { 3, second }, { 4, second } },
                .Y = 2,
                .S = 3 },
            { .Name = "small portions go to the accumulator and count for S",
                .Portions = { Portion(1, 100, 101, 10, SMALL), Portion(2, 0, 9, 20), Portion(3, 5, 9, 30) },
                .Levels = { { 1, ACCUMULATOR_LEVEL }, { 2, LINE_LEVEL }, { 3, second } },
                .Y = 20,
                .S = 10 },
            { .Name = "an empty table has neither Y nor S" },
            { .Name = "everything fits the line: no S", .Portions = { Portion(1, 0, 9, 1), Portion(2, 20, 29, 2), Portion(3, 40, 49, 3) },
                .Levels = { { 1, LINE_LEVEL }, { 2, LINE_LEVEL }, { 3, LINE_LEVEL } },
                .Y = 3 },
            { .Name = "small portions only: no Y", .Portions = { Portion(1, 0, 9, 5, SMALL), Portion(2, 20, 29, 6, SMALL) },
                .Levels = { { 1, ACCUMULATOR_LEVEL }, { 2, ACCUMULATOR_LEVEL } },
                .S = 5 },
            { .Name = "persisted levels are ignored: the older portion takes the line",
                .Portions = { LinePortion(1, 0, 9, 10), LinePortion(2, 5, 14, 5) },
                .Levels = { { 2, LINE_LEVEL }, { 1, second } },
                .Y = 5,
                .S = 10 },
            { .Name = "a tree level is seeded in snapshot order; a portion too wide against the seeded level goes up", .WidthThreshold = 2,
                .Portions = { Portion(1, 0, 9, 0), Portion(2, 0, 4, 1), Portion(3, 0, 9, 2), Portion(4, 5, 6, 3), Portion(5, 7, 8, 4) },
                .Levels = { { 1, LINE_LEVEL }, { 2, second }, { 4, second }, { 5, second }, { 3, third } },
                .Y = 0,
                .S = 1 },
            { .Name = "what is too wide for the top level stays on it", .WidthThreshold = 2, .TreeLevelsCount = 1,
                .Portions = { Portion(1, 0, 99, 0), Portion(2, 0, 1, 1), Portion(3, 2, 3, 2), Portion(4, 4, 5, 3), Portion(5, 0, 5, 4) },
                .Levels = { { 1, LINE_LEVEL }, { 2, second }, { 3, second }, { 4, second }, { 5, second } },
                .Y = 0,
                .S = 1 },
        };
        for (const auto& c : cases) {
            auto settings = TestSettings();
            settings.WidthThreshold = c.WidthThreshold;
            settings.TreeLevelsCount = c.TreeLevelsCount;
            TFixture f(settings);
            f.Load(c.Portions);
            for (const auto& [id, level] : c.Levels) {
                UNIT_ASSERT_VALUES_EQUAL_C(f.LevelOf(id), level, c.Name << ", portion " << id);
            }
            UNIT_ASSERT_C(f.Core.GetPlacementThreshold() == c.Y, c.Name);
            UNIT_ASSERT_C(f.Core.GetCompactedSnapshot() == c.S, c.Name);
        }
    }
}

Y_UNIT_TEST_SUITE(TilingSWidth) {
    Y_UNIT_TEST(CountsMaximumDisjointSubset) {
        TFixture f;
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        f.Add(Portion(2, 0, 1, 11));
        f.Add(Portion(3, 2, 3, 11));
        f.Add(Portion(4, 4, 5, 11));
        f.Add(Portion(5, 0, 5, 11));
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetTreeLevel(FIRST_TREE_LEVEL).Portions.size(), 4);
        const TTestPortion probe(999, 0, 9, LARGE, 11);
        ui64 examined = 0;
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetPlacement().Width(probe, FIRST_TREE_LEVEL, &examined), 3);
        UNIT_ASSERT_VALUES_EQUAL(examined, 4);
    }

    Y_UNIT_TEST(StopsAtThresholdPlusOne) {
        TFixture f;
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 0; i < 20; ++i) {
            f.Add(Portion(10 + i, 2 * i, 2 * i + 1, 11));
        }
        const TTestPortion probe(999, 0, 100, LARGE, 11);
        ui64 examined = 0;
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetPlacement().Width(probe, FIRST_TREE_LEVEL, &examined), 11);
        UNIT_ASSERT_VALUES_EQUAL(examined, 11);
    }

    Y_UNIT_TEST(ExaminedCountIsBoundedByHeight) {
        auto settings = TestSettings();
        settings.WidthThreshold = 2;
        TFixture f(settings);
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 1; i <= 6; ++i) {
            f.Add(Portion(10 + i, 0, i, 11));
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHeight(FIRST_TREE_LEVEL), 6);
        const TTestPortion probe(999, 0, 10, LARGE, 11);
        ui64 examined = 0;
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetPlacement().Width(probe, FIRST_TREE_LEVEL, &examined), 1);
        UNIT_ASSERT_VALUES_EQUAL(examined, 6);
    }

    Y_UNIT_TEST(CountsTheStackAtTheEndKey) {
        TFixture f;
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        f.Add(Portion(2, 0, 100, 11));
        const TTestPortion probe(999, 50, 60, LARGE, 11);
        ui64 examined = 0;
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetPlacement().Width(probe, FIRST_TREE_LEVEL, &examined), 1);
        UNIT_ASSERT_VALUES_EQUAL(examined, 1);
        const TTestPortion outside(998, 200, 210, LARGE, 11);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetPlacement().Width(outside, FIRST_TREE_LEVEL, &examined), 0);
        UNIT_ASSERT_VALUES_EQUAL(examined, 0);
    }

    Y_UNIT_TEST(WidePortionStaysAboveAndNarrowDescends) {
        TFixture f;
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 0; i < 11; ++i) {
            f.Add(Portion(10 + i, 10 * i, 10 * i + 9, 11));
        }
        // Eleven disjoint portions on level 2: a portion over all of them is wider than the threshold of ten.
        f.Add(Portion(30, 0, 109, 11));
        f.Add(Portion(31, 0, 109, 11));
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(30), FIRST_TREE_LEVEL + 1);
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(31), FIRST_TREE_LEVEL + 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHeight(FIRST_TREE_LEVEL + 1), 2);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHeight(FIRST_TREE_LEVEL), 1);
        f.Add(Portion(40, 50, 55, 11));
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(40), FIRST_TREE_LEVEL);
    }
}

Y_UNIT_TEST_SUITE(TilingSTasks) {
    Y_UNIT_TEST(LevelTaskTakesTheStackAndHandsItOut) {
        TFixture f;
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 0; i < 9; ++i) {
            f.Add(Portion(10 + i, 0, 10, 11 + i));
            UNIT_ASSERT(!f.Core.GetTaskPriority());
            UNIT_ASSERT(!f.Take());
        }
        f.Add(Portion(19, 0, 10, 20));
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHeight(FIRST_TREE_LEVEL), 10);
        UNIT_ASSERT(f.Core.GetTaskPriority());
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetTaskPriority()->GetLevel(), 1);
        UNIT_ASSERT(!f.Core.IsOverloaded());

        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 10);
        UNIT_ASSERT(task->Kind == ETaskKind::Merge);
        UNIT_ASSERT(task->Reason == ETaskReason::Level);
        UNIT_ASSERT_VALUES_EQUAL(task->SourceLevel, FIRST_TREE_LEVEL);
        // Oldest first.
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.front()->GetPortionId(), 10);

        // Handed out: gone from the unlocked view, still in the registry and in the compacted snapshot.
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHeight(FIRST_TREE_LEVEL), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetTreeLevel(FIRST_TREE_LEVEL).Portions.size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHandedOut().size(), 10);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetOutside().size(), 10);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetCompactedSnapshot(), 11);
        UNIT_ASSERT(!f.Core.GetSchedulingCompactedSnapshot());
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        // While the task runs a request finds its inputs locked: nothing comes back, the priority is remembered.
        UNIT_ASSERT(!f.Take());
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHandedOut().size(), 10);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetSchedulingPriority()->GetLevel(), 1);

        // Success: the engine removes the inputs and adds the output.
        f.Finish(*task, { Portion(30, 0, 10, 11) });
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHandedOut().size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetRegistry().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(30), FIRST_TREE_LEVEL);
    }

    Y_UNIT_TEST(AbortedInputsComeBack) {
        TFixture f;
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 0; i < 10; ++i) {
            f.Add(Portion(10 + i, 0, 10, 11));
        }
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHeight(FIRST_TREE_LEVEL), 0);
        // The level reports nothing, but the planner remembers the task's priority until its inputs are back or gone,
        // so the scheduling pass after an abort still asks the queue.
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetSchedulingPriority()->GetLevel(), 1);
        // The task aborted and the engine released its locks: the re-sync puts the inputs back.
        f.Abort(*task);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHandedOut().size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHeight(FIRST_TREE_LEVEL), 10);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetSchedulingCompactedSnapshot(), 11);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetSchedulingPriority()->GetLevel(), 1);
        // A task request re-syncs by itself: after a second abort the next request builds the task again.
        const auto second = f.Take();
        UNIT_ASSERT(second);
        f.ReleaseLocks(*second);
        const auto third = f.Take();
        UNIT_ASSERT(third);
        UNIT_ASSERT_VALUES_EQUAL(third->Portions.size(), 10);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetHandedOut().size(), 10);
        UNIT_ASSERT(!f.Core.GetSchedulingCompactedSnapshot());
        f.Finish(*third, { Portion(30, 0, 10, 11) });
        UNIT_ASSERT(!f.Core.GetSchedulingPriority());
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetSchedulingCompactedSnapshot(), 11);
    }

    Y_UNIT_TEST(LevelTaskStopsAtItsBudget) {
        struct TCase {
            TString Name;
            ui64 PortionsCap;
            ui64 PortionBytes;
            ui64 Taken;
            EStopCause Cause;
        };

        // A stack of twenty portions against a budget of 64 000 bytes.
        const std::vector<TCase> cases = {
            { "the byte cap: sixteen portions of 4 000", 1'000, LARGE, 16, EStopCause::BytesLimit },
            { "two portions always fit", 1'000, 40'000, 2, EStopCause::BytesLimit },
            { "the portion cap", 5, LARGE, 5, EStopCause::PortionsLimit },
        };
        for (const auto& c : cases) {
            auto settings = TestSettings();
            settings.LevelTaskPortions = c.PortionsCap;
            TFixture f(settings);
            f.Load({ Portion(1, 1'000, 1'009, 10) });
            for (ui64 i = 0; i < 20; ++i) {
                f.Add(Portion(10 + i, 0, 10, 11 + i, c.PortionBytes));
            }
            UNIT_ASSERT_C(f.Core.IsOverloaded(), c.Name);
            UNIT_ASSERT_VALUES_EQUAL_C(f.Core.GetTaskPriority()->GetLevel(), 10, c.Name);
            const auto stops = [&]() {
                const auto& counters = *f.Counters.LevelStops;
                return (c.Cause == EStopCause::BytesLimit ? counters.BytesLimit : counters.PortionsLimit)->Val();
            };
            const i64 stopsBefore = stops();
            const auto task = f.Take();
            UNIT_ASSERT_C(task, c.Name);
            UNIT_ASSERT_VALUES_EQUAL_C(task->Portions.size(), c.Taken, c.Name);
            UNIT_ASSERT_VALUES_EQUAL_C(task->Bytes, c.Taken * c.PortionBytes, c.Name);
            UNIT_ASSERT_C(task->StopCause == c.Cause, c.Name);
            UNIT_ASSERT_VALUES_EQUAL_C(stops(), stopsBefore + 1, c.Name);
            // What the task left behind is counted anew: fifteen is the overload edge.
            UNIT_ASSERT_VALUES_EQUAL_C(f.Core.GetLayout().GetHeight(FIRST_TREE_LEVEL), 20 - c.Taken, c.Name);
            UNIT_ASSERT_VALUES_EQUAL_C(f.Core.IsOverloaded(), 20 - c.Taken >= 15, c.Name);
        }
    }

    Y_UNIT_TEST(OverloadIsPublishedToTheNodeBuckets) {
        TFixture f;
        const auto nodeMax = [&f]() {
            return f.Counters.GetTilingCounters().Portions->GetMaxOverloadLevel();
        };
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        UNIT_ASSERT_VALUES_EQUAL(nodeMax(), 0);
        for (ui64 i = 0; i < 9; ++i) {
            f.Add(Portion(10 + i, 0, 10, 11 + i));
        }
        UNIT_ASSERT_VALUES_EQUAL(nodeMax(), 0);
        f.Add(Portion(19, 0, 10, 20));
        // Height 10 is the trigger: level 1.
        UNIT_ASSERT_VALUES_EQUAL(nodeMax(), 1);
        for (ui64 i = 0; i < 5; ++i) {
            f.Add(Portion(20 + i, 0, 10, 21 + i));
        }
        // Height 15 is the overload edge: critical.
        UNIT_ASSERT(f.Core.IsOverloaded());
        UNIT_ASSERT_VALUES_EQUAL(nodeMax(), 10);
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 15);
        // The whole stack is running: nothing is overloaded on the unlocked view.
        UNIT_ASSERT(!f.Core.IsOverloaded());
        UNIT_ASSERT_VALUES_EQUAL(nodeMax(), 0);
        f.Abort(*task);
        UNIT_ASSERT_VALUES_EQUAL(nodeMax(), 10);
    }

    Y_UNIT_TEST(LockedPortionsAreSkippedButKeepCounting) {
        TFixture f;
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 0; i < 10; ++i) {
            f.Add(Portion(10 + i, 0, 10, 11));
        }
        const auto lockedElsewhere = [](const TTestPortion::TConstPtr& p) {
            return p->GetPortionId() == 15;
        };
        auto task = f.Core.TakeNextTask(lockedElsewhere);
        f.Check();
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 9);
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(15), FIRST_TREE_LEVEL);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetTreeLevel(FIRST_TREE_LEVEL).Portions.size(), 1);
    }

    Y_UNIT_TEST(TopUpTakesContainedPortionsOfOtherLevels) {
        TFixture f;
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 0; i < 11; ++i) {
            f.Add(Portion(10 + i, 10 * i, 10 * i + 9, 11));
        }
        for (ui64 i = 0; i < 10; ++i) {
            f.Add(Portion(30 + i, 0, 109, 11));
            UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(30 + i), FIRST_TREE_LEVEL + 1);
        }
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->SourceLevel, FIRST_TREE_LEVEL + 1);
        // Ten wide portions, 40 000 bytes, then six contained narrow ones fill the 64 000 budget.
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 16);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetTreeLevel(FIRST_TREE_LEVEL).Portions.size(), 5);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetTreeLevel(FIRST_TREE_LEVEL + 1).Portions.size(), 0);
    }

    Y_UNIT_TEST(AccumulatorTaskAtTrigger) {
        auto settings = TestSettings();
        settings.AccumulatorTriggerPortions = 3;
        settings.AccumulatorOverloadPortions = 10;
        TFixture f(settings);
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        f.Add(Portion(2, 0, 1, 11, SMALL));
        f.Add(Portion(3, 50, 51, 11, SMALL));
        UNIT_ASSERT(!f.Take());
        f.Add(Portion(4, 20, 21, 11, SMALL));
        const i64 exhausted = f.Counters.AccumulatorStops->Exhausted->Val();
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::Accumulator);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 3);
        // The whole accumulator fit: the task stopped because nothing was left.
        UNIT_ASSERT(task->StopCause == EStopCause::Exhausted);
        UNIT_ASSERT_VALUES_EQUAL(f.Counters.AccumulatorStops->Exhausted->Val(), exhausted + 1);
        // End-key order, so that neighbours meet.
        UNIT_ASSERT_VALUES_EQUAL(task->Portions[1]->GetPortionId(), 4);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetAccumulator().size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetCompactedSnapshot(), 11);
        f.Finish(*task, { Portion(5, 0, 51, 11) });
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(5), FIRST_TREE_LEVEL);
    }

    Y_UNIT_TEST(AccumulatorPortionCapSplitsTheTrigger) {
        auto settings = TestSettings();
        settings.AccumulatorTriggerPortions = 3;
        settings.AccumulatorOverloadPortions = 10;
        settings.AccumulatorTaskPortions = 2;
        TFixture f(settings);
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        f.Add(Portion(2, 0, 1, 11, SMALL));
        f.Add(Portion(3, 50, 51, 11, SMALL));
        f.Add(Portion(4, 20, 21, 11, SMALL));
        const i64 portionStops = f.Counters.AccumulatorStops->PortionsLimit->Val();
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::Accumulator);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 2);
        UNIT_ASSERT(task->StopCause == EStopCause::PortionsLimit);
        UNIT_ASSERT_VALUES_EQUAL(f.Counters.AccumulatorStops->PortionsLimit->Val(), portionStops + 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetAccumulator().size(), 1);
    }

    Y_UNIT_TEST(HigherPriorityUnitWins) {
        auto settings = TestSettings();
        settings.AccumulatorTriggerPortions = 2;
        settings.AccumulatorOverloadPortions = 100;
        TFixture f(settings);
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        f.Add(Portion(2, 0, 1, 11, SMALL));
        f.Add(Portion(3, 2, 3, 11, SMALL));
        for (ui64 i = 0; i < 15; ++i) {
            f.Add(Portion(10 + i, 100, 110, 11));
        }
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::Level);
        const auto next = f.Take();
        UNIT_ASSERT(next);
        UNIT_ASSERT(next->Reason == ETaskReason::Accumulator);
    }

    Y_UNIT_TEST(SourcesBelowTheNodeGapAreHeldBack) {
        // Another planner of the node at its overload edge: the node's level is 10.
        TFixture busy;
        busy.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 0; i < 15; ++i) {
            busy.Add(Portion(10 + i, 0, 10, 11 + i));
        }
        UNIT_ASSERT_VALUES_EQUAL(busy.Counters.GetTilingCounters().Portions->GetMaxOverloadLevel(), 10);
        const i64 skipped = busy.Counters.TasksSkippedByPriorityGap->Val();

        // A level at its trigger is level 1, more than max_priority_gap = 3 levels below: held back.
        TFixture level;
        level.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 0; i < 10; ++i) {
            level.Add(Portion(10 + i, 0, 10, 11 + i));
        }
        UNIT_ASSERT(!level.Take());
        UNIT_ASSERT_VALUES_EQUAL(busy.Counters.TasksSkippedByPriorityGap->Val(), skipped + 1);

        // So is the advance at its delay trigger, which was composed and is not stalled.
        auto settings = TestSettings();
        settings.DelayTrigger = TDuration::Seconds(100);
        settings.DelayOverload = TDuration::Seconds(200);
        TFixture advance(settings);
        advance.Load({ Portion(1, 0, 9, 10) });
        advance.Add(Portion(2, 5, 14, 900));
        UNIT_ASSERT_VALUES_EQUAL(advance.Core.GetTaskPriority()->GetLevel(), 1);
        UNIT_ASSERT(!advance.Take());
        UNIT_ASSERT(!advance.Core.IsAdvanceStalled());
        UNIT_ASSERT_VALUES_EQUAL(busy.Counters.TasksSkippedByPriorityGap->Val(), skipped + 2);

        // The busy planner's task takes its stack off the unlocked view: the node's level drops and the others go.
        UNIT_ASSERT(busy.Take());
        UNIT_ASSERT(level.Take());
        UNIT_ASSERT(advance.Take());
    }

    Y_UNIT_TEST(BudgetCountsRawBytesAndSmallnessBlobBytes) {
        auto settings = TestSettings();
        settings.AccumulatorTriggerPortions = 3;
        settings.AccumulatorOverloadPortions = 10;
        TFixture f(settings);
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        // Well compressed: small on disk, 30 000 bytes each in memory.
        for (ui64 i = 0; i < 4; ++i) {
            const auto p = Portion(10 + i, 10 * i, 10 * i + 1, 11, SMALL);
            p->RawBytes = 30'000;
            f.Add(p);
            UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(10 + i), ACCUMULATOR_LEVEL);
        }
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::Accumulator);
        // The budget of 64 000 bytes holds two of them.
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(task->Bytes, 60'000);
        UNIT_ASSERT(task->StopCause == EStopCause::BytesLimit);
    }
}

Y_UNIT_TEST_SUITE(TilingSDelay) {
    TSnapshotTilingSettings DelaySettings() {
        auto settings = TestSettings();
        settings.DelayTrigger = TDuration::Seconds(100);
        settings.DelayOverload = TDuration::Seconds(200);
        return settings;
    }

    Y_UNIT_TEST(DelayPriorityGrowsFromTheTriggerToCritical) {
        TFixture f(DelaySettings());
        f.Load({ Portion(1, 0, 9, 10) });
        // S is 950 against a clock of 1000: a lag of 50, below the trigger of 100. No source, no task, no overload.
        f.Add(Portion(2, 5, 14, 950));
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetDelaySeconds(), 50);
        UNIT_ASSERT(!f.Core.GetSchedulingPriority());
        UNIT_ASSERT(!f.Take());
        UNIT_ASSERT(!f.Core.IsOverloaded());
        // A lag of exactly the trigger: level 1.
        f.Core.UpdateClock({ .Now = 1'050, .SettledBefore = 1'040 });
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetDelaySeconds(), 100);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetTaskPriority()->GetLevel(), 1);
        // Halfway to the edge: level 5.
        f.Core.UpdateClock({ .Now = 1'100, .SettledBefore = 1'090 });
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetTaskPriority()->GetLevel(), 5);
        UNIT_ASSERT(!f.Core.IsOverloaded());
        // At the edge: critical, overloaded, and the node's buckets follow the clock, not only portion changes.
        f.Core.UpdateClock({ .Now = 1'150, .SettledBefore = 1'140 });
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetTaskPriority()->GetLevel(), 10);
        UNIT_ASSERT(f.Core.IsOverloaded());
        UNIT_ASSERT_VALUES_EQUAL(f.Counters.GetTilingCounters().Portions->GetMaxOverloadLevel(), 10);
        // The advance is taken as a prioritized task: the target with its line portion, at the delay's priority.
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::AdvanceMerge);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2 }));
        UNIT_ASSERT_VALUES_EQUAL(task->Priority.GetLevel(), 10);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetPlacementThreshold(), 950);
        // Handed out, the target counts for nothing on the unlocked view: no lag, no overload, the priority is remembered.
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetDelaySeconds(), 0);
        UNIT_ASSERT(!f.Core.IsOverloaded());
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetSchedulingPriority()->GetLevel(), 10);
    }

    Y_UNIT_TEST(DelayTriggerAndOverloadAreOptional) {
        // Without an overload the lag is a source at level 0 with its delay bucket as the weight, however long: it is
        // no overload and does not show in the node's overload levels.
        auto settings = DelaySettings();
        settings.DelayOverload.reset();
        {
            TFixture f(settings);
            f.Load({ Portion(1, 0, 9, 10) });
            f.Add(Portion(2, 5, 14, 950));
            // Lags of 100 and of 100 000 against a trigger of 100: buckets 1 and 10.
            for (const auto& [now, bucket] : std::vector<std::pair<ui64, ui32>>{ { 1'050, 1 }, { 100'950, 10 } }) {
                f.Core.UpdateClock({ .Now = now, .SettledBefore = now - 10 });
                UNIT_ASSERT_VALUES_EQUAL(f.Core.GetDelayBucket(), bucket);
                const auto priority = f.Core.GetTaskPriority();
                UNIT_ASSERT(priority);
                UNIT_ASSERT_VALUES_EQUAL(priority->GetLevel(), 0);
                UNIT_ASSERT_VALUES_EQUAL(priority->GetInternalLevelWeight(), static_cast<i64>(bucket));
                UNIT_ASSERT(!f.Core.IsOverloaded());
                UNIT_ASSERT_VALUES_EQUAL(f.Counters.GetTilingCounters().Portions->GetMaxOverloadLevel(), 0);
            }
            const auto task = f.Take();
            UNIT_ASSERT(task);
            UNIT_ASSERT(task->Reason == ETaskReason::AdvanceMerge);
            UNIT_ASSERT_VALUES_EQUAL(task->Priority.GetLevel(), 0);
        }
        // Without a trigger the lag is no source at all; a forced compaction still runs the advance.
        settings.DelayTrigger.reset();
        {
            TFixture f(settings);
            f.Load({ Portion(1, 0, 9, 10) });
            f.Add(Portion(2, 5, 14, 950));
            f.Core.UpdateClock({ .Now = 100'950, .SettledBefore = 100'940 });
            UNIT_ASSERT(!f.Core.GetTaskPriority());
            UNIT_ASSERT(!f.Take());
            UNIT_ASSERT(!f.Core.IsOverloaded());
            f.Core.StartForcedCompaction(1, 100'950);
            const auto task = f.Take();
            UNIT_ASSERT(task);
            UNIT_ASSERT(task->Reason == ETaskReason::AdvanceMerge);
            UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2 }));
        }
    }

    /// A trigger of 100 without an overload: the advance goes by delay buckets.
    TSnapshotTilingSettings BucketSettings() {
        auto settings = DelaySettings();
        settings.DelayOverload.reset();
        return settings;
    }

    /// A planner with one line portion and one target outside it whose snapshot is that far behind the clock of 1000.
    std::unique_ptr<TFixture> Lagging(const ui64 lag) {
        auto f = std::make_unique<TFixture>(BucketSettings());
        f->Load({ Portion(1, 0, 9, 10) });
        f->Add(Portion(2, 5, 14, 1'000 - lag));
        return f;
    }

    Y_UNIT_TEST(DelayBucketsDouble) {
        TFixture f(BucketSettings());
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 14, 1'000));
        const std::vector<std::pair<ui64, ui32>> cases{ { 99, 0 }, { 100, 1 }, { 199, 1 }, { 200, 2 }, { 399, 2 }, { 400, 3 }, { 799, 3 },
            { 800, 4 }, { (100ull << 18) - 1, 18 }, { 100ull << 18, 19 }, { 100ull << 30, 19 } };
        for (const auto& [lag, bucket] : cases) {
            f.Core.UpdateClock({ .Now = 1'000 + lag, .SettledBefore = 990 + lag });
            UNIT_ASSERT_VALUES_EQUAL_C(f.Core.GetDelayBucket(), bucket, lag);
            // Published to the node with the clock, as the overload levels are.
            UNIT_ASSERT_VALUES_EQUAL_C(f.Counters.DelayBuckets->GetMax(), bucket, lag);
        }
        // With an overload the lag goes by the overload levels and reports no bucket; without a trigger there is none.
        for (const bool withOverload : { true, false }) {
            auto settings = DelaySettings();
            if (!withOverload) {
                settings.DelayTrigger.reset();
                settings.DelayOverload.reset();
            }
            TFixture other(settings);
            other.Load({ Portion(1, 0, 9, 10) });
            other.Add(Portion(2, 5, 14, 500));
            UNIT_ASSERT_VALUES_EQUAL(other.Core.GetDelaySeconds(), 500);
            UNIT_ASSERT_VALUES_EQUAL(other.Core.GetDelayBucket(), 0);
        }
    }

    Y_UNIT_TEST(AdvanceByBucketsIsTheLastSource) {
        TFixture f(BucketSettings());
        f.Load({ Portion(1, 0, 9, 10) });
        // A lag of 200: bucket 2. And a tree level at its trigger height, level 1 with a weight of 10.
        f.Add(Portion(2, 5, 14, 800));
        for (ui64 i = 0; i < 10; ++i) {
            f.Add(Portion(10 + i, 100, 110, 900));
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetDelayBucket(), 2);
        // The level goes first, though the lag is far above its weight.
        const auto level = f.Take();
        UNIT_ASSERT(level);
        UNIT_ASSERT(level->Reason == ETaskReason::Level);
        // With nothing else due the advance is taken, at level 0: it is neither an overload nor an overload level.
        const auto advance = f.Take();
        UNIT_ASSERT(advance);
        UNIT_ASSERT(advance->Reason == ETaskReason::AdvanceMerge);
        UNIT_ASSERT_EQUAL(f.Ids(*advance), (std::vector<ui64>{ 1, 2 }));
        UNIT_ASSERT_VALUES_EQUAL(advance->Priority.GetLevel(), 0);
        UNIT_ASSERT_VALUES_EQUAL(advance->Priority.GetInternalLevelWeight(), 2);
        UNIT_ASSERT(!f.Core.IsOverloaded());
        UNIT_ASSERT_VALUES_EQUAL(f.Counters.GetTilingCounters().Portions->GetMaxOverloadLevel(), 0);
    }

    Y_UNIT_TEST(AdvanceYieldsToHigherBucketsAndToOverloadLevels) {
        // Three planners of one node: lags of 800, 200 and 100 against the trigger of 100 are buckets 4, 2 and 1.
        const auto far = Lagging(800);
        const auto middle = Lagging(200);
        const auto near = Lagging(100);
        UNIT_ASSERT_VALUES_EQUAL(far->Core.GetDelayBucket(), 4);
        UNIT_ASSERT_VALUES_EQUAL(middle->Core.GetDelayBucket(), 2);
        UNIT_ASSERT_VALUES_EQUAL(near->Core.GetDelayBucket(), 1);
        UNIT_ASSERT_VALUES_EQUAL(near->Counters.DelayBuckets->GetMax(), 4);
        const auto asks = [](const std::unique_ptr<TFixture>& f) {
            return f->Core.GetSchedulingPriority().has_value();
        };
        // No shard has a source at its trigger: the three highest buckets advance, 4, 3 and 2. Bucket 1 yields: it asks
        // for no slot, and given one it takes nothing and does not stall.
        UNIT_ASSERT(asks(far));
        UNIT_ASSERT(asks(middle));
        UNIT_ASSERT(!asks(near));
        const i64 skipped = near->Counters.TasksSkippedByPriorityGap->Val();
        UNIT_ASSERT(!near->Take());
        UNIT_ASSERT_VALUES_EQUAL(near->Counters.TasksSkippedByPriorityGap->Val(), skipped + 1);
        UNIT_ASSERT(!near->Core.IsAdvanceStalled());
        UNIT_ASSERT_VALUES_EQUAL(near->Core.GetDelayBucket(), 1);

        // Another planner of the node with a tree level at height 10, overload level 1: the two highest buckets, 4 and 3.
        TFixture busy;
        busy.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 0; i < 10; ++i) {
            busy.Add(Portion(10 + i, 0, 10, 11 + i));
        }
        UNIT_ASSERT_VALUES_EQUAL(busy.Counters.GetTilingCounters().Portions->GetMaxOverloadLevel(), 1);
        UNIT_ASSERT(asks(far));
        UNIT_ASSERT(!asks(middle));
        // Height 11, level 2: the highest bucket alone.
        busy.Add(Portion(20, 0, 10, 21));
        UNIT_ASSERT_VALUES_EQUAL(busy.Counters.GetTilingCounters().Portions->GetMaxOverloadLevel(), 2);
        UNIT_ASSERT(asks(far));
        // Height 12, level 4: no advance by buckets at all.
        busy.Add(Portion(21, 0, 10, 22));
        UNIT_ASSERT_VALUES_EQUAL(busy.Counters.GetTilingCounters().Portions->GetMaxOverloadLevel(), 4);
        UNIT_ASSERT(!asks(far));
        UNIT_ASSERT(!far->Take());

        // The busy planner's task takes its stack off the unlocked view, and the advance of the furthest planner goes.
        UNIT_ASSERT(busy.Take());
        const auto task = far->Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::AdvanceMerge);
        // Its target is handed out: on the unlocked view it lags by nothing and leaves its bucket. The highest is now 2,
        // and bucket 1 is within the gap of it.
        UNIT_ASSERT_VALUES_EQUAL(far->Core.GetDelayBucket(), 0);
        UNIT_ASSERT_VALUES_EQUAL(near->Counters.DelayBuckets->GetMax(), 2);
        UNIT_ASSERT(asks(near));
        UNIT_ASSERT(near->Take());
    }

    Y_UNIT_TEST(AdvanceThatCannotActLeavesItsBucket) {
        const auto far = Lagging(800);
        const auto near = Lagging(100);
        UNIT_ASSERT(!near->Core.GetSchedulingPriority());
        // The furthest planner's target is locked by something else, an eviction, say: its advance stalls. A bucket
        // nobody works on would hold back every other shard of the node, so it reports none.
        far->Locked.insert(2);
        UNIT_ASSERT(!far->Take());
        UNIT_ASSERT(far->Core.IsAdvanceStalled());
        UNIT_ASSERT_VALUES_EQUAL(far->Core.GetDelayBucket(), 0);
        UNIT_ASSERT_VALUES_EQUAL(near->Counters.DelayBuckets->GetMax(), 1);
        UNIT_ASSERT(near->Take());
    }

    Y_UNIT_TEST(ForcedCompactionIsNotHeldBackByTheBuckets) {
        const auto far = Lagging(800);
        const auto near = Lagging(100);
        UNIT_ASSERT(!near->Take());
        // The request's marker covers the target: the advance runs whatever the other shards' buckets are.
        near->Core.StartForcedCompaction(1, 950);
        const auto task = near->Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(near->Ids(*task), (std::vector<ui64>{ 1, 2 }));
        UNIT_ASSERT_VALUES_EQUAL(task->Priority.GetLevel(), 1);
    }

    Y_UNIT_TEST(StalledAdvanceStopsCountingUntilPortionsChange) {
        auto settings = TestSettings();
        settings.DelayTrigger = TDuration::Seconds(1);
        settings.DelayOverload = TDuration::Seconds(2);
        TFixture f(std::move(settings));
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 6, 11));
        UNIT_ASSERT(f.Core.IsOverloaded());
        const auto first = f.Take();
        UNIT_ASSERT(first);
        UNIT_ASSERT_EQUAL(f.Ids(*first), (std::vector<ui64>{ 1, 2 }));
        // A second target needs the line portion the first task holds: the advance can compose nothing for it.
        f.Add(Portion(3, 7, 8, 12));
        UNIT_ASSERT(f.Core.GetTaskPriority());
        UNIT_ASSERT(f.Core.IsOverloaded());
        UNIT_ASSERT(!f.Take());
        // Stalled: the lag still shows, but it is neither a source nor an overload until something changes.
        UNIT_ASSERT(f.Core.IsAdvanceStalled());
        UNIT_ASSERT(f.Core.GetDelaySeconds() > 0);
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        UNIT_ASSERT(!f.Core.IsOverloaded());
        // The first task finishes: its outputs arrive, the source counts again, and the blocked target goes through.
        f.Finish(*first, { LinePortion(5, 0, 9, 10) });
        UNIT_ASSERT(!f.Core.IsAdvanceStalled());
        UNIT_ASSERT(f.Core.GetTaskPriority());
        const auto second = f.Take();
        UNIT_ASSERT(second);
        UNIT_ASSERT_EQUAL(f.Ids(*second), (std::vector<ui64>{ 3, 5 }));
    }

    Y_UNIT_TEST(LevelTaskStillWinsOverALowerDelayPriority) {
        TFixture f(DelaySettings());
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        // Height 15 is critical; the lag of 100 is only level 1.
        for (ui64 i = 0; i < 15; ++i) {
            f.Add(Portion(10 + i, 0, 10, 900));
        }
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::Level);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 15);
    }

    Y_UNIT_TEST(StalledAdvanceIsAskedAgainAfterTheRetryPeriod) {
        auto settings = TestSettings();
        settings.DelayTrigger = TDuration::Seconds(1);
        settings.DelayOverload = TDuration::Seconds(2);
        settings.StallRetry = TDuration::Seconds(30);
        TFixture f(std::move(settings));
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 6, 11));
        // The target is locked by something else, an eviction, say: the advance stalls.
        f.Locked.insert(2);
        UNIT_ASSERT(!f.Take());
        UNIT_ASSERT(f.Core.IsAdvanceStalled());
        UNIT_ASSERT(!f.Core.GetSchedulingPriority());
        // The lock goes away without a portion change. Nothing tells the planner, so it asks again after the period.
        f.Locked.erase(2);
        f.Core.UpdateClock({ .Now = 1'029, .SettledBefore = 1'019 });
        UNIT_ASSERT(!f.Core.GetSchedulingPriority());
        f.Core.UpdateClock({ .Now = 1'030, .SettledBefore = 1'020 });
        UNIT_ASSERT(f.Core.GetSchedulingPriority());
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2 }));
    }

    Y_UNIT_TEST(TargetYoungerThanTheSettleTimeIsNotASource) {
        auto settings = TestSettings();
        settings.DelayTrigger = TDuration::Seconds(1);
        settings.DelayOverload = TDuration::Seconds(2);
        TFixture f(std::move(settings));
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 6, 995));
        // S lags the clock by more than the overload delay, but nothing is settled: no source, no overload, no stall.
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetDelaySeconds(), 5);
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        UNIT_ASSERT(!f.Core.IsOverloaded());
        UNIT_ASSERT(!f.Take());
        UNIT_ASSERT(!f.Core.IsAdvanceStalled());
        // The clock passes the settle time: the source is there by itself.
        f.Core.UpdateClock({ .Now = 1'010, .SettledBefore = 1'000 });
        UNIT_ASSERT(f.Core.IsOverloaded());
        UNIT_ASSERT(f.Take());
    }
}

/// ALTER TABLE ... COMPACT. In these tests the delay trigger is far away: only a forced compaction makes the advance a source.
Y_UNIT_TEST_SUITE(TilingSForcedCompaction) {
    Y_UNIT_TEST(AdvancesUpToTheMarkerAndReturnsToTheSettings) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 6, 900));
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        UNIT_ASSERT(!f.Core.NeedsForcedCompaction());
        // The marker is the snapshot of the request: the portion written at 900 is below it.
        f.Core.StartForcedCompaction(1, 1'000);
        UNIT_ASSERT(f.Core.NeedsForcedCompaction());
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetTaskPriority()->GetLevel(), 1);
        UNIT_ASSERT(!f.Core.IsOverloaded());
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2 }));
        // The inputs of the running task still count: the request waits for the task.
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        UNIT_ASSERT(f.Core.NeedsForcedCompaction());
        // A part of the output comes back outside the line, as a remainder beyond a cut does: still below the marker.
        f.Finish(*task, { LinePortion(3, 0, 5, 10), Portion(4, 5, 9, 900) });
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(4), FIRST_TREE_LEVEL);
        UNIT_ASSERT(f.Core.NeedsForcedCompaction());
        const auto rest = f.Take();
        UNIT_ASSERT(rest);
        UNIT_ASSERT_EQUAL(f.Ids(*rest), (std::vector<ui64>{ 3, 4 }));
        f.Finish(*rest, { LinePortion(5, 0, 9, 10) });
        // Nothing at or below the marker is outside the line: the shard answers the request, which ends the forced mode.
        UNIT_ASSERT(!f.Core.NeedsForcedCompaction());
        f.Core.FinishForcedCompaction();
        UNIT_ASSERT(!f.Core.GetForcedMarker());
        // Back to the settings: a later write waits for the delay trigger, and a repeat of the finished operation
        // changes nothing.
        f.Core.UpdateClock({ .Now = 1'100, .SettledBefore = 1'090 });
        f.Add(Portion(6, 20, 29, 1'050));
        f.Core.StartForcedCompaction(1, 1'100);
        UNIT_ASSERT(!f.Core.GetForcedMarker());
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        UNIT_ASSERT(!f.Take());
    }

    Y_UNIT_TEST(RetryKeepsTheMarkerAndAnotherOperationMovesIt) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 6, 900));
        f.Core.StartForcedCompaction(7, 1'000);
        // A write after the request is above the marker, and a repeat of the request does not move the marker,
        // whatever snapshot comes with it.
        f.Core.UpdateClock({ .Now = 1'100, .SettledBefore = 1'090 });
        f.Add(Portion(3, 20, 29, 1'050));
        f.Core.StartForcedCompaction(7, 1'100);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetForcedMarker(), 1'000);
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2 }));
        f.Finish(*task, { LinePortion(4, 0, 9, 10) });
        // The later write is not the request's business.
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        UNIT_ASSERT(!f.Core.NeedsForcedCompaction());
        // Another operation moves the marker, here above that write.
        f.Core.StartForcedCompaction(8, 1'100);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetForcedMarker(), 1'100);
        UNIT_ASSERT(f.Core.NeedsForcedCompaction());
        const auto move = f.Take();
        UNIT_ASSERT(move && move->Kind == ETaskKind::MetadataMove);
        UNIT_ASSERT_EQUAL(f.Ids(*move), (std::vector<ui64>{ 3 }));
    }

    Y_UNIT_TEST(MarkerLastsUntilTheRequestIsAnswered) {
        TFixture f;
        const auto line = Portion(1, 0, 9, 10);
        f.Load({ line, Portion(2, 20, 29, 10) });
        f.Core.StartForcedCompaction(1, 1'000);
        // Nothing to compact, but the request waits for something else, a CASCADE rewrite, say: the marker stays.
        UNIT_ASSERT(!f.Core.NeedsForcedCompaction());
        UNIT_ASSERT(f.Core.GetForcedMarker());
        // The rewrite returns a line portion as a small one with its old snapshot: work for the forced compaction.
        f.Remove(line);
        f.Add(Portion(3, 0, 9, 10, SMALL));
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(3), ACCUMULATOR_LEVEL);
        UNIT_ASSERT(f.Core.NeedsForcedCompaction());
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 2, 3 }));
        f.Finish(*task, { LinePortion(4, 0, 29, 10) });
        UNIT_ASSERT(!f.Core.NeedsForcedCompaction());
    }

    Y_UNIT_TEST(DoesNotAdvanceBeyondTheMarker) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 6, 900));
        f.Add(Portion(3, 20, 29, 960));
        f.Core.StartForcedCompaction(1, 950);
        // The target below the marker is locked by something else; the portion above the marker is free, and is left.
        f.Locked.insert(2);
        UNIT_ASSERT(!f.Take());
        UNIT_ASSERT(f.Core.IsAdvanceStalled());
        UNIT_ASSERT(f.Core.NeedsForcedCompaction());
        // The lock is released, and another request asks the blocked targets again at once.
        f.Locked.erase(2);
        f.Core.StartForcedCompaction(2, 950);
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2 }));
    }

    Y_UNIT_TEST(ArrivalsDoNotPostponeTheRescanOfBlockedTargets) {
        auto settings = TestSettings();
        settings.StallRetry = TDuration::Seconds(30);
        TFixture f(std::move(settings));
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 6, 900));
        f.Add(Portion(3, 20, 29, 960));
        f.Core.StartForcedCompaction(1, 950);
        // The target is locked by something else; the scan stops at the portion above the marker and remembers the place.
        f.Locked.insert(2);
        UNIT_ASSERT(!f.Take());
        f.Locked.erase(2);
        // Writes keep arriving more often than the retry period: each ends the stall, and the next request stalls again
        // at the remembered place.
        for (ui64 i = 1; i <= 2; ++i) {
            f.Core.UpdateClock({ .Now = 1'000 + 10 * i, .SettledBefore = 990 + 10 * i });
            f.Add(Portion(10 + i, 100 * i, 100 * i + 9, 995 + 10 * i));
            UNIT_ASSERT(!f.Take());
        }
        // The period is counted from the first of those scans, not from the last stall.
        f.Core.UpdateClock({ .Now = 1'030, .SettledBefore = 1'020 });
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2 }));
    }

    Y_UNIT_TEST(WaitsForTheSettleTimeAndIsNotHeldBackByTheNodeGap) {
        // Another planner of the node at its overload edge: sources more than three levels below are held back.
        TFixture busy;
        busy.Load({ Portion(1, 1'000, 1'009, 10) });
        for (ui64 i = 0; i < 15; ++i) {
            busy.Add(Portion(10 + i, 0, 10, 11 + i));
        }
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        // Written five seconds ago, with a settle time of ten.
        f.Add(Portion(2, 5, 6, 995));
        f.Core.StartForcedCompaction(1, 1'000);
        UNIT_ASSERT(f.Core.NeedsForcedCompaction());
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        UNIT_ASSERT(!f.Take());
        UNIT_ASSERT(!f.Core.IsAdvanceStalled());
        f.Core.UpdateClock({ .Now = 1'005, .SettledBefore = 995 });
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetTaskPriority()->GetLevel(), 1);
        // Level 1 against the node's 10, and yet the task goes.
        const auto task = f.Take();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2 }));
    }
}

Y_UNIT_TEST_SUITE(TilingSCounters) {
    Y_UNIT_TEST(CompactedSnapshotGauges) {
        NTiling::TCounters counters;
        auto& snapshots = counters.GetCompactedSnapshotCounters();
        snapshots.Set(1, 1'000, 1'100);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetOldestSeconds(), 1'000);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetCurrentSeconds(), 1'100);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetMaxDelaySeconds(), 100);
        // The oldest planner gives the maximum delay, the newest the minimum.
        snapshots.Set(2, 900, 1'100);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetOldestSeconds(), 900);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetMaxDelaySeconds(), 200);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetMinDelaySeconds(), 100);
        // A settled planner reports the clock minus the settle time, 10 here, and goes quiet. A minute later it still
        // shows a delay of 10, while the planners with portions outside the line have aged.
        snapshots.Set(3, 1'090, 1'100, /*settled=*/true);
        snapshots.Set(2, 900, 1'160);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetMaxDelaySeconds(), 260);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetMinDelaySeconds(), 10);
        // The oldest planner leaves: the next one is the oldest.
        snapshots.Remove(2, 1'200);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetOldestSeconds(), 1'000);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetMaxDelaySeconds(), 200);
        // No planner left: the oldest snapshot is the clock and the delays are zero.
        snapshots.Remove(1, 1'300);
        snapshots.Remove(3, 1'300);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetOldestSeconds(), 1'300);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetCurrentSeconds(), 1'300);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetMaxDelaySeconds(), 0);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetMinDelaySeconds(), 0);
    }
}

Y_UNIT_TEST_SUITE(TilingSAdvance) {
    Y_UNIT_TEST(FreeTargetIsMovedByMetadata) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 20, 29, 11));
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(2), FIRST_TREE_LEVEL);
        UNIT_ASSERT(f.Core.HasAdvanceTarget());
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Kind == ETaskKind::MetadataMove);
        UNIT_ASSERT(task->Reason == ETaskReason::AdvanceMove);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(task->TargetLevel, LINE_LEVEL);
        UNIT_ASSERT(task->CheckPoints.empty());
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetPlacementThreshold(), 11);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetCompactedSnapshot(), 11);
        UNIT_ASSERT(!f.Core.GetSchedulingCompactedSnapshot());
        UNIT_ASSERT(!f.Core.HasAdvanceTarget());
        // The engine commits the move: the same portion comes back with level 1 persisted.
        const i64 landed = f.Counters.AdvanceMoveLanded->Val();
        const i64 returned = f.Counters.AdvanceMoveReturned->Val();
        f.Core.ModifyPortions({ LinePortion(2, 20, 29, 11) }, { task->Portions.front() });
        f.Check();
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(2), LINE_LEVEL);
        UNIT_ASSERT(!f.Core.GetCompactedSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(f.Counters.AdvanceMoveLanded->Val(), landed + 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Counters.AdvanceMoveReturned->Val(), returned);
    }

    Y_UNIT_TEST(MoveWhoseDestinationWasTakenIsPlacedByTheArrivalRule) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 20, 29, 11));
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task && task->Kind == ETaskKind::MetadataMove);
        // An old free arrival takes the destination while the move runs.
        f.Add(Portion(3, 25, 35, 10));
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(3), LINE_LEVEL);
        const i64 landed = f.Counters.AdvanceMoveLanded->Val();
        const i64 returned = f.Counters.AdvanceMoveReturned->Val();
        f.Core.ModifyPortions({ LinePortion(2, 20, 29, 11) }, { task->Portions.front() });
        f.Check();
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(2), FIRST_TREE_LEVEL);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetCompactedSnapshot(), 11);
        // The returned move is what the node-wide counter Advance/Move/Returned counts.
        UNIT_ASSERT_VALUES_EQUAL(f.Counters.AdvanceMoveLanded->Val(), landed);
        UNIT_ASSERT_VALUES_EQUAL(f.Counters.AdvanceMoveReturned->Val(), returned + 1);
    }

    Y_UNIT_TEST(AbortedAdvanceKeepsAFloorPriority) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 20, 29, 11));
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task && task->Kind == ETaskKind::MetadataMove);
        UNIT_ASSERT(!f.Core.GetTaskPriority());
        UNIT_ASSERT(!f.Core.HasAdvanceTarget());
        // Level 0 with weight 1 passes the engine's zero filter, so the pass after an abort still asks the queue.
        UNIT_ASSERT(f.Core.GetSchedulingPriority());
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetSchedulingPriority()->GetLevel(), 0);
        UNIT_ASSERT(!f.Core.GetSchedulingPriority()->IsZero());
        // The move aborted: the next advance request restores the target and takes it again.
        f.ReleaseLocks(*task);
        const auto again = f.TakeAdvance();
        UNIT_ASSERT(again && again->Kind == ETaskKind::MetadataMove);
        UNIT_ASSERT_VALUES_EQUAL(again->Portions.front()->GetPortionId(), 2);
        UNIT_ASSERT(f.Core.GetSchedulingPriority());
    }

    Y_UNIT_TEST(TargetOverLinePortionsMergesWithThemWithoutCuts) {
        // The target ends inside the second line portion, or beyond it, where the line has nothing: either way the
        // window holds everything, and the whole output enters the line.
        for (const ui64 targetEnd : { 25, 40 }) {
            TFixture f;
            f.Load({ Portion(1, 0, 9, 10), Portion(2, 20, 29, 10) });
            f.Add(Portion(3, 5, targetEnd, 11));
            const auto task = f.TakeAdvance();
            UNIT_ASSERT(task);
            UNIT_ASSERT(task->Kind == ETaskKind::Merge);
            UNIT_ASSERT(task->Reason == ETaskReason::AdvanceMerge);
            UNIT_ASSERT_VALUES_EQUAL(task->TargetLevel, LINE_LEVEL);
            UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2, 3 }));
            UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "");
            // Handed-out line portions stay in the line, so that nothing is placed over them.
            UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetLine().size(), 2);
            const i64 landed = f.Counters.AdvanceMoveLanded->Val();
            f.Finish(*task, { LinePortion(4, 0, std::max<ui64>(29, targetEnd), 10) });
            UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(4), LINE_LEVEL);
            // The output of a merge arrives with the line's level too, and is not a metadata move.
            UNIT_ASSERT_VALUES_EQUAL(f.Counters.AdvanceMoveLanded->Val(), landed);
            UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetOutside().size(), 0);
        }
    }

    Y_UNIT_TEST(BudgetCutsTheWindowAtTheFirstPortionThatDoesNotFit) {
        // A target over twenty disjoint portions, which are in the line or on the target's level.
        for (const bool inLine : { true, false }) {
            TFixture f;
            std::vector<TTestPortion::TPtr> narrow;
            for (ui64 i = 0; i < 20; ++i) {
                narrow.push_back(Portion(10 + i, 10 * i, 10 * i + 9, inLine ? 10 : 12));
            }
            if (inLine) {
                f.Load(narrow);
            } else {
                f.Load({ Portion(1'000, 1'000, 1'009, 10) });
            }
            f.Add(Portion(1, 0, 199, 11));
            if (!inLine) {
                for (const auto& p : narrow) {
                    f.Add(p);
                }
            }
            const auto task = f.TakeAdvance();
            UNIT_ASSERT(task);
            UNIT_ASSERT(task->Reason == ETaskReason::AdvancePrefix);
            UNIT_ASSERT(task->StopCause == EStopCause::BytesLimit);
            // 64 000 bytes of budget: the target and the fifteen leftmost. The sixteenth starts at 150: the slice below
            // it is absorbed whole, the rest stays for the next advance.
            std::vector<ui64> expected{ 1 };
            for (ui64 i = 0; i < 15; ++i) {
                expected.push_back(10 + i);
            }
            UNIT_ASSERT_EQUAL(f.Ids(*task), expected);
            UNIT_ASSERT_VALUES_EQUAL(task->Bytes, 64'000);
            UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "[150 ");
            UNIT_ASSERT_VALUES_EQUAL(task->TargetLevel, inLine ? LINE_LEVEL : FIRST_TREE_LEVEL);
            // The uncut window: the target and all twenty.
            UNIT_ASSERT_VALUES_EQUAL(task->IdealBytes, 84'000);
        }
    }

    Y_UNIT_TEST(CutInsideATakenLinePortionMovesToItsEnd) {
        // Three line portions. The target reaches over all of them and beyond; a second tree portion starts inside the
        // second line portion and is the first that does not fit the budget of 64 000.
        TFixture f;
        const auto second = Portion(2, 100, 199, 10);
        second->RawBytes = 52'000;
        f.Load({ Portion(1, 0, 99, 10), second, Portion(3, 200, 299, 10) });
        f.Add(Portion(4, 50, 900, 11));
        const auto late = Portion(5, 150, 800, 12);
        late->RawBytes = 8'000;
        f.Add(late);
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::AdvancePrefix);
        UNIT_ASSERT(task->StopCause == EStopCause::BytesLimit);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2, 4 }));
        UNIT_ASSERT_VALUES_EQUAL(task->TargetLevel, LINE_LEVEL);
        // Cut at 150, where the portion that did not fit starts, the rows of the second line portion from 150 on would
        // leave the line with the remainder. The window closes at that portion's last key instead.
        UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "]199 ");
        // The slice up to 199 enters the line. The remainder holds rows of the target only; it intersects the third
        // line portion and stays outside, so nothing older than the target is outside the line.
        f.Finish(*task, { LinePortion(6, 0, 199, 10), LinePortion(7, 200, 900, 11) });
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(6), LINE_LEVEL);
        UNIT_ASSERT(f.LevelOf(7) != LINE_LEVEL);
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetCompactedSnapshot(), 11);
    }

    Y_UNIT_TEST(IdealSweepStopsAtItsCap) {
        // The dry sweep behind IdealBytes goes ideal_sweep_budgets budgets far, eight of 64'000 here: 128 portions.
        for (const ui64 chain : { 100, 200 }) {
            TFixture f;
            f.Load({ Portion(1, 1'000'000, 1'000'009, 10) });
            for (ui64 i = 0; i < chain; ++i) {
                f.Add(Portion(100 + i, 10 * i, 10 * i + 15, 11));
            }
            const auto cappedBefore = f.Counters.AdvanceIdealCapped->Val();
            const auto task = f.TakeAdvance();
            UNIT_ASSERT(task);
            UNIT_ASSERT(task->Reason == ETaskReason::AdvancePrefix);
            UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 16);
            UNIT_ASSERT_VALUES_EQUAL(task->Bytes, 64'000);
            UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "[160 ");
            if (chain == 100) {
                UNIT_ASSERT_VALUES_EQUAL(task->IdealBytes, 400'000);
                UNIT_ASSERT(!task->IdealCapped);
                UNIT_ASSERT_VALUES_EQUAL(f.Counters.AdvanceIdealCapped->Val(), cappedBefore);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(task->IdealBytes, 512'000);
                UNIT_ASSERT(task->IdealCapped);
                UNIT_ASSERT_VALUES_EQUAL(f.Counters.AdvanceIdealCapped->Val(), cappedBefore + 1);
            }
        }
    }

    Y_UNIT_TEST(IdealSweepStopsAtItsStepCap) {
        // The dry sweep considers at most ideal_sweep_budgets portion budgets of candidates: two budgets of four here.
        auto settings = TestSettings();
        settings.SnapshotTaskPortions = 4;
        settings.IdealSweepBudgets = 2;
        TFixture f(std::move(settings));
        f.Load({ Portion(1, 1'000'000, 1'000'009, 10) });
        for (ui64 i = 0; i < 100; ++i) {
            f.Add(Portion(100 + i, 10 * i, 10 * i + 15, 11));
        }
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::AdvancePrefix);
        UNIT_ASSERT(task->StopCause == EStopCause::PortionsLimit);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "[40 ");
        // Four taken, then the one over the cap and seven more considered, with candidates left behind them.
        UNIT_ASSERT_VALUES_EQUAL(task->IdealBytes, 12 * LARGE);
        UNIT_ASSERT(task->IdealCapped);
    }

    Y_UNIT_TEST(BlockedTargetsAreNotScannedAgainUntilSomethingChanges) {
        TFixture f;
        f.Load({ Portion(1, 0, 999, 10), Portion(9, 5'000, 5'009, 10) });
        // The first target takes a line portion; a hundred more behind it need the same one.
        f.Add(Portion(2, 5, 6, 11));
        const auto first = f.TakeAdvance();
        UNIT_ASSERT(first);
        UNIT_ASSERT_EQUAL(f.Ids(*first), (std::vector<ui64>{ 1, 2 }));
        for (ui64 i = 0; i < 100; ++i) {
            f.Add(Portion(100 + i, 10 + 2 * i, 11 + 2 * i, 12 + i));
        }
        f.LockQueries = 0;
        UNIT_ASSERT(!f.TakeAdvance());
        // Each portion is asked about once per request: the two held inputs at the re-sync, then each target.
        UNIT_ASSERT_C(f.LockQueries <= 103, f.LockQueries);
        // Fresh arrivals behind the blocked targets do not bring them back into the scan.
        f.Add(Portion(300, 500, 501, 200));
        f.LockQueries = 0;
        UNIT_ASSERT(!f.TakeAdvance());
        UNIT_ASSERT_C(f.LockQueries <= 5, f.LockQueries);
        // An arrival that sorts before the scan's position has not been judged: the scan starts over and takes it.
        f.Add(Portion(400, 2'000, 2'001, 5, SMALL));
        const auto older = f.TakeAdvance();
        UNIT_ASSERT(older);
        UNIT_ASSERT_EQUAL(f.Ids(*older), (std::vector<ui64>{ 9, 400 }));
        // The first task finishes: everything is scanned again, and the oldest blocked target goes through with the
        // line portion and the fourteen targets after it that fit.
        f.Finish(*first, { LinePortion(5, 0, 999, 10) });
        const auto second = f.TakeAdvance();
        UNIT_ASSERT(second);
        UNIT_ASSERT_VALUES_EQUAL(second->Portions.size(), 16);
        UNIT_ASSERT_VALUES_EQUAL(f.Ids(*second)[0], 5);
        UNIT_ASSERT_VALUES_EQUAL(f.Ids(*second)[1], 100);
    }

    Y_UNIT_TEST(WindowTakesWhatIntersectsItAndChainsUntilAGap) {
        TFixture f;
        f.Load({ Portion(1, 1'000, 1'009, 10) });
        f.Add(Portion(2, 0, 100, 11));
        // Inside the target's range.
        f.Add(Portion(3, 10, 20, 12));
        f.Add(Portion(4, 40, 50, 12));
        // Reaches beyond it, and the next one overlaps that: the window follows them to 150.
        f.Add(Portion(5, 80, 130, 12));
        f.Add(Portion(6, 120, 150, 12));
        // Beyond a gap.
        f.Add(Portion(7, 160, 170, 12));
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::AdvanceMerge);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 2, 3, 4, 5, 6 }));
        // Nothing of the line was taken: the output keeps the target's level, with no cut and no remainder.
        UNIT_ASSERT_VALUES_EQUAL(task->TargetLevel, FIRST_TREE_LEVEL);
        UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "");
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetTreeLevel(FIRST_TREE_LEVEL).Portions.size(), 1);
    }

    Y_UNIT_TEST(EveryLevelAndTheLineJoinTheWindow) {
        TFixture f;
        f.Load({ Portion(1, 0, 109, 10) });
        for (ui64 i = 0; i < 11; ++i) {
            f.Add(Portion(10 + i, 10 * i, 10 * i + 9, 11));
        }
        f.Add(Portion(30, 0, 109, 12));
        UNIT_ASSERT_VALUES_EQUAL(f.LevelOf(30), FIRST_TREE_LEVEL + 1);
        // The target is the narrow portion with the smallest end key; the line portion grows the window over everything.
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::AdvanceMerge);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 13);
        UNIT_ASSERT_VALUES_EQUAL(task->TargetLevel, LINE_LEVEL);
        UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "");
        UNIT_ASSERT_VALUES_EQUAL(task->IdealBytes, task->Bytes);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetTreeLevel(FIRST_TREE_LEVEL).Portions.size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetTreeLevel(FIRST_TREE_LEVEL + 1).Portions.size(), 0);
        f.Finish(*task, { LinePortion(40, 0, 109, 11) });
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetOutside().size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetLine().size(), 1);
    }

    Y_UNIT_TEST(HeldLinePortionBeyondTheLeftBorderCutsTheWindow) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10), Portion(2, 20, 29, 10) });
        f.Add(Portion(4, 22, 23, 11));
        const auto first = f.TakeAdvance();
        UNIT_ASSERT(first);
        UNIT_ASSERT_EQUAL(f.Ids(*first), (std::vector<ui64>{ 2, 4 }));
        f.Add(Portion(3, 5, 25, 12));
        const auto second = f.TakeAdvance();
        UNIT_ASSERT(second);
        UNIT_ASSERT(second->Reason == ETaskReason::AdvancePrefix);
        UNIT_ASSERT_EQUAL(f.Ids(*second), (std::vector<ui64>{ 1, 3 }));
        UNIT_ASSERT_VALUES_EQUAL(second->TargetLevel, LINE_LEVEL);
        UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*second), "[20 ");
        UNIT_ASSERT(first->StopCause == EStopCause::Exhausted);
        UNIT_ASSERT(second->StopCause == EStopCause::Held);
        UNIT_ASSERT(f.Counters.SnapshotStops->Held->Val() >= 1);
    }

    Y_UNIT_TEST(HeldCutStaysTheStopCauseOfAFullTask) {
        TFixture f;
        // The first line portion fills the budget of 64 000 together with the small target; a task holds the second.
        f.Load({ Portion(1, 0, 9, 10, 63'900), Portion(2, 20, 29, 10) });
        f.Add(Portion(3, 22, 23, 11));
        UNIT_ASSERT(f.TakeAdvance());
        f.Add(Portion(4, 5, 25, 12, SMALL));
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 4 }));
        UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "[20 ");
        // The top-up of small portions finds the task full, which is not why the window was cut.
        UNIT_ASSERT(task->StopCause == EStopCause::Held);
    }

    Y_UNIT_TEST(HeldLinePortionMetBeforeAnythingWasTakenBlocksTheTarget) {
        // The window would be cut at the held line portion with nothing inside but a prefix of the target.
        for (const ui64 bytes : { LARGE, SMALL }) {
            TFixture f;
            f.Load({ Portion(1, 0, 5, 10), Portion(2, 20, 29, 10) });
            f.Add(Portion(3, 22, 23, 11));
            const auto first = f.TakeAdvance();
            UNIT_ASSERT(first);
            UNIT_ASSERT_EQUAL(f.Ids(*first), (std::vector<ui64>{ 2, 3 }));
            // Neither a metadata move to a place that is taken, nor a merge with the line portion on the other side.
            f.Add(Portion(4, 10, 25, 12, bytes));
            UNIT_ASSERT(!f.TakeAdvance());
            f.Finish(*first, { LinePortion(5, 20, 29, 10) });
            const auto second = f.TakeAdvance();
            UNIT_ASSERT(second);
            UNIT_ASSERT(second->Kind == ETaskKind::Merge);
            UNIT_ASSERT_EQUAL(f.Ids(*second), (std::vector<ui64>{ 4, 5 }));
        }
    }

    Y_UNIT_TEST(WindowIsCutAfterTooManyLockedPortionsInside) {
        // The walk passes over as many locked portions as the dry sweep may consider: two portion budgets of four here.
        auto settings = TestSettings();
        settings.SnapshotTaskPortions = 4;
        settings.IdealSweepBudgets = 2;
        TFixture f(std::move(settings));
        f.Load({ Portion(1, 0, 999, 10) });
        f.Add(Portion(2, 0, 500, 11));
        for (ui64 i = 0; i < 20; ++i) {
            f.Add(Portion(100 + i, 10 + 10 * i, 15 + 10 * i, 12));
            f.Locked.insert(100 + i);
        }
        f.LockQueries = 0;
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2 }));
        // Eight are passed over and the walk stops at the ninth, which starts at 90, inside the taken line portion. A
        // cut there would send the line portion's rows from 90 on out of the line, so the window closes at its last
        // key, 999, which is the task's right border: no cut is left.
        UNIT_ASSERT(task->Reason == ETaskReason::AdvancePrefix);
        UNIT_ASSERT(task->StopCause == EStopCause::PortionsLimit);
        UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "");
        UNIT_ASSERT_C(f.LockQueries <= 12, f.LockQueries);
    }

    Y_UNIT_TEST(LockedPortionsBeyondTheWindowAreNotWalked) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 6, 11));
        // A hundred portions far beyond the target's window, locked by something else, an eviction, say.
        for (ui64 i = 0; i < 100; ++i) {
            f.Add(Portion(100 + i, 1'000 + 10 * i, 1'005 + 10 * i, 12));
            f.Locked.insert(100 + i);
        }
        f.LockQueries = 0;
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2 }));
        UNIT_ASSERT_C(f.LockQueries <= 5, f.LockQueries);
    }

    Y_UNIT_TEST(PortionsCoveringTheLeftBorderBeyondTheBudgetCloseAtTheLinePortion) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 0, 100, 11));
        for (ui64 i = 0; i < 16; ++i) {
            f.Add(Portion(10 + i, 0, 100 + i, 12));
        }
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task);
        UNIT_ASSERT(task->Reason == ETaskReason::AdvancePrefix);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 16);
        UNIT_ASSERT_VALUES_EQUAL(task->TargetLevel, LINE_LEVEL);
        // Every sibling covers key 0, so no cut at a start key works; the window closes at the line portion's end.
        UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "]9 ");
        UNIT_ASSERT_VALUES_EQUAL(task->IdealBytes, 72'000);
    }

    Y_UNIT_TEST(SmallTargetTakesItsWindowAndTheSmallPortionsInside) {
        TFixture f;
        f.Load({ Portion(1, 0, 99, 10) });
        f.Add(Portion(2, 10, 11, 11, SMALL));
        // A tree portion that intersects the target joins, as the line portion does.
        f.Add(Portion(3, 5, 30, 12));
        // Small portions inside the task's span join; one outside does not.
        f.Add(Portion(4, 50, 51, 12, SMALL));
        f.Add(Portion(5, 500, 501, 12, SMALL));
        const auto task = f.TakeAdvance();
        UNIT_ASSERT(task);
        UNIT_ASSERT_EQUAL(f.Ids(*task), (std::vector<ui64>{ 1, 2, 3, 4 }));
        UNIT_ASSERT_VALUES_EQUAL(task->TargetLevel, LINE_LEVEL);
        UNIT_ASSERT_VALUES_EQUAL(f.Cuts(*task), "");
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetLayout().GetAccumulator().size(), 1);
    }

    Y_UNIT_TEST(SmallTargetThatIntersectsNothingTakesTheNearestNeighbour) {
        struct TCase {
            TString Name;
            std::vector<TTestPortion::TPtr> Loaded;
            std::vector<TTestPortion::TPtr> Added;
            std::vector<ui64> Ids;
            ui8 TargetLevel;
        };

        const std::vector<TCase> cases = {
            { "the nearest line portion, the successor first", { Portion(1, 0, 9, 10), Portion(2, 100, 109, 10) },
                { Portion(3, 50, 51, 11, SMALL) }, { 2, 3 }, LINE_LEVEL },
            { "with an empty line, the nearest tree portion", {}, { Portion(1, 0, 1, 11, SMALL), Portion(2, 100, 109, 12) }, { 1, 2 },
                LINE_LEVEL },
            { "with small portions only, the nearest of them, and the output stays in the accumulator", {},
                { Portion(1, 0, 1, 11, SMALL), Portion(2, 10, 11, 11, SMALL), Portion(3, 20, 21, 11, SMALL) }, { 1, 2, 3 }, ACCUMULATOR_LEVEL },
        };
        for (const auto& c : cases) {
            TFixture f;
            f.Load(c.Loaded);
            for (const auto& p : c.Added) {
                f.Add(p);
            }
            const auto task = f.TakeAdvance();
            UNIT_ASSERT_C(task, c.Name);
            UNIT_ASSERT_C(task->Kind == ETaskKind::Merge, c.Name);
            UNIT_ASSERT_EQUAL_C(f.Ids(*task), c.Ids, c.Name);
            UNIT_ASSERT_VALUES_EQUAL_C(task->TargetLevel, c.TargetLevel, c.Name);
            // No cut between the target and its neighbour: it would hand the small target back unchanged.
            UNIT_ASSERT_C(task->CheckPoints.empty(), c.Name);
        }
    }

    Y_UNIT_TEST(LoneSmallTableIsSettled) {
        TFixture f;
        f.Load({});
        f.Add(Portion(1, 0, 1, 11, SMALL));
        // Nothing to merge the portion with: no target, no S in either reading, no delay.
        UNIT_ASSERT(f.Core.IsLoneSmallTable());
        UNIT_ASSERT(!f.Core.HasAdvanceTarget());
        UNIT_ASSERT(!f.TakeAdvance());
        UNIT_ASSERT(!f.Core.GetCompactedSnapshot());
        UNIT_ASSERT(!f.Core.GetSchedulingCompactedSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(f.Core.GetDelaySeconds(), 0);
        UNIT_ASSERT(f.Core.IsSettled());
        // A second small portion makes a table with work again.
        f.Add(Portion(2, 10, 11, 12, SMALL));
        UNIT_ASSERT(!f.Core.IsLoneSmallTable());
        UNIT_ASSERT(f.Core.HasAdvanceTarget());
        UNIT_ASSERT_VALUES_EQUAL(*f.Core.GetCompactedSnapshot(), 11);
        UNIT_ASSERT(!f.Core.IsSettled());
    }

    Y_UNIT_TEST(BlockedTargetIsSkippedAndRetried) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 6, 11));
        const auto first = f.TakeAdvance();
        UNIT_ASSERT(first);
        UNIT_ASSERT_EQUAL(f.Ids(*first), (std::vector<ui64>{ 1, 2 }));
        // The next target needs the line portion that the first task holds; the free target behind it goes ahead.
        f.Add(Portion(3, 7, 8, 12));
        f.Add(Portion(4, 100, 109, 13));
        const auto second = f.TakeAdvance();
        UNIT_ASSERT(second && second->Kind == ETaskKind::MetadataMove);
        UNIT_ASSERT_EQUAL(f.Ids(*second), (std::vector<ui64>{ 4 }));
        UNIT_ASSERT(!f.TakeAdvance());
        // The first task finishes: the blocked target goes through.
        f.Finish(*first, { LinePortion(5, 0, 9, 10) });
        const auto third = f.TakeAdvance();
        UNIT_ASSERT(third);
        UNIT_ASSERT_EQUAL(f.Ids(*third), (std::vector<ui64>{ 3, 5 }));
    }

    Y_UNIT_TEST(YoungTargetsWaitForTheSettleTime) {
        TFixture f;
        f.Load({ Portion(1, 0, 9, 10) });
        f.Add(Portion(2, 5, 6, 995));
        UNIT_ASSERT(!f.Core.HasAdvanceTarget());
        UNIT_ASSERT(!f.TakeAdvance());
        f.Core.UpdateClock({ .Now = 1'100, .SettledBefore = 1'090 });
        UNIT_ASSERT(f.Core.HasAdvanceTarget());
        UNIT_ASSERT(f.TakeAdvance());
    }
}

namespace {

/// A portion with the engine's key type, NArrow::TSimpleRow, returned by value as the engine does.
struct TRowPortion {
    using TPtr = std::shared_ptr<TRowPortion>;
    using TConstPtr = std::shared_ptr<const TRowPortion>;

    ui64 PortionId;
    NArrow::TSimpleRow Start;
    NArrow::TSimpleRow End;
    ui64 BlobBytes;
    ui64 Snapshot;
    ui32 CompactionLevel;

    ui64 GetPortionId() const {
        return PortionId;
    }

    NArrow::TSimpleRow IndexKeyStart() const {
        return Start;
    }

    NArrow::TSimpleRow IndexKeyEnd() const {
        return End;
    }

    ui64 GetTotalBlobBytes() const {
        return BlobBytes;
    }

    /// Tests give a portion one size: the budget reads raw bytes, the small-portion rule blob bytes.
    ui64 GetTotalRawBytes() const {
        return BlobBytes;
    }

    ui64 RecordSnapshotMin() const {
        return Snapshot;
    }

    NPortion::EProduced GetProduced() const {
        return NPortion::INSERTED;
    }

    ui32 GetCompactionLevel() const {
        return CompactionLevel;
    }
};

using TRowCore = TSnapshotTiling<NArrow::TSimpleRow, TRowPortion, ui64>;

std::shared_ptr<arrow::Schema> BenchSchema() {
    static std::shared_ptr<arrow::Schema> schema = arrow::schema(
        { arrow::field("resource_id", arrow::uint64()), arrow::field("timestamp", arrow::uint64()), arrow::field("uid", arrow::utf8()) });
    return schema;
}

NArrow::TSimpleRow BenchKey(const ui64 resource, const ui64 ts, const TString& uid) {
    NArrow::TSimpleRowViewV0::TWriter writer(64);
    writer.Append<ui64>(resource);
    writer.Append<ui64>(ts);
    writer.Append<ui8>(1, false);
    writer.Append<ui32>(uid.size(), false);
    writer.Append(uid.data(), uid.size(), false);
    return NArrow::TSimpleRow(writer.Finish(), BenchSchema());
}

TRowPortion::TPtr RowPortion(const ui64 id, const ui64 tsStart, const ui64 tsEnd, const ui64 snapshot, const ui64 bytes, const ui32 level = 0) {
    return std::make_shared<TRowPortion>(TRowPortion{
        .PortionId = id, .Start = BenchKey(7, tsStart, "aaaaaaaa-start"), .End = BenchKey(7, tsEnd, "zzzzzzzz-end"), .BlobBytes = bytes,
        .Snapshot = snapshot,
        .CompactionLevel = level });
}

double Micros(const THPTimer& timer, const ui64 ops) {
    return timer.Passed() * 1e6 / ops;
}

}   // namespace

Y_UNIT_TEST_SUITE(TilingSBench) {
    /// Per-call costs of the core on a shard-sized structure with the engine's key type; prints, asserts nothing tight.
    Y_UNIT_TEST(PortionChangeCostWithSimpleRowKeys) {
        NTiling::TCounters counters;
        auto settings = TestSettings();
        // The advance is live from the start: everything loaded is far older than one second.
        settings.DelayTrigger = TDuration::Seconds(1);
        TRowCore core(std::move(settings), counters);
        core.UpdateClock({ .Now = 1'000, .SettledBefore = 990 });
        ui64 nextId = 1;
        std::vector<TRowPortion::TPtr> load;
        // The line: 2000 disjoint portions over the key space.
        for (ui64 i = 0; i < 2'000; ++i) {
            load.push_back(RowPortion(nextId++, i * 1'000, i * 1'000 + 999, 10, LARGE, LINE_LEVEL));
        }
        // Level 2: 400 normal-size portions in stacks of 9 below the level trigger, each spanning about 5 line portions.
        for (ui64 i = 0; i < 400; ++i) {
            const ui64 base = 1'500'000 + (i / 9) * 6'000;
            load.push_back(RowPortion(nextId++, base + (i % 9) * 100, base + 4'900 + (i % 9) * 100, 11, LARGE));
        }
        // The accumulator: 5600 small portions near the frontier.
        for (ui64 i = 0; i < 5'600; ++i) {
            const ui64 ts = 1'900'000 + (i * 7'919) % 100'000;
            load.push_back(RowPortion(nextId++, ts, ts + 3, 12, SMALL));
        }
        {
            THPTimer timer;
            core.ModifyPortions(load, {});
            Cerr << "bootstrap of " << load.size() << " portions: " << timer.Passed() * 1e3 << " ms" << Endl;
        }
        UNIT_ASSERT_VALUES_EQUAL(core.GetLayout().GetLine().size(), 2'000);
        UNIT_ASSERT_VALUES_EQUAL(core.GetLayout().GetAccumulator().size(), 5'600);
        THashSet<ui64> locked;
        const auto isLocked = [&locked](const TRowPortion::TConstPtr& p) {
            return locked.contains(p->GetPortionId());
        };
        const auto take = [&]() {
            auto task = core.TakeNextTask(isLocked);
            if (task) {
                for (const auto& p : task->Portions) {
                    locked.insert(p->GetPortionId());
                }
            }
            return task;
        };

        const auto measure = [&](const TString& name) {
            std::vector<TRowPortion::TPtr> added;
            {
                THPTimer timer;
                for (ui64 i = 0; i < 1'000; ++i) {
                    const ui64 ts = 1'950'000 + (i * 7'919) % 100'000;
                    added.push_back(RowPortion(nextId++, ts, ts + 3, 12, SMALL));
                    core.ModifyPortions({ added.back() }, {});
                }
                Cerr << name << ": add small portion " << Micros(timer, 1'000) << " us";
            }
            {
                THPTimer timer;
                for (const auto& p : added) {
                    core.ModifyPortions({}, { p });
                }
                Cerr << ", remove small " << Micros(timer, 1'000) << " us";
            }
            {
                std::vector<TRowPortion::TPtr> normal;
                THPTimer timer;
                for (ui64 i = 0; i < 200; ++i) {
                    const ui64 base = 1'600'000 + i * 400;
                    normal.push_back(RowPortion(nextId++, base, base + 60'000, 12, LARGE));
                    core.ModifyPortions({ normal.back() }, {});
                }
                Cerr << ", add normal-size " << Micros(timer, 200) << " us";
                timer.Reset();
                for (const auto& p : normal) {
                    core.ModifyPortions({}, { p });
                }
                Cerr << ", remove normal-size " << Micros(timer, 200) << " us";
            }
            {
                THPTimer timer;
                ui64 sum = 0;
                for (ui64 i = 0; i < 1'000; ++i) {
                    core.UpdateClock({ .Now = 1'000 + i, .SettledBefore = 990 + i });
                    sum += core.GetSchedulingPriority().has_value();
                    sum += core.GetDelaySeconds();
                }
                Cerr << ", clock + priority " << Micros(timer, 1'000) << " us (" << sum << ")" << Endl;
            }
        };

        measure("idle");
        {
            THPTimer timer;
            ui64 accumulatorTasks = 0;
            ui64 inputs = 0;
            while (true) {
                const auto task = take();
                if (!task || task->Reason != ETaskReason::Accumulator) {
                    break;
                }
                ++accumulatorTasks;
                inputs += task->Portions.size();
            }
            Cerr << "TakeNextTask: " << accumulatorTasks << " accumulator tasks of " << inputs / std::max<ui64>(1, accumulatorTasks)
                 << " portions, " << Micros(timer, accumulatorTasks + 1) << " us each" << Endl;
        }
        measure("accumulator handed out");
        {
            THPTimer timer;
            ui64 advances = 0;
            ui64 inputs = 0;
            for (ui64 i = 0; i < 50; ++i) {
                const auto task = take();
                if (!task) {
                    break;
                }
                UNIT_ASSERT(task->Reason == ETaskReason::AdvanceMerge || task->Reason == ETaskReason::AdvancePrefix ||
                            task->Reason == ETaskReason::AdvanceMove);
                ++advances;
                inputs += task->Portions.size();
            }
            Cerr << "TakeNextTask: " << advances << " advance tasks of " << inputs / std::max<ui64>(1, advances) << " portions, "
                 << Micros(timer, std::max<ui64>(1, advances)) << " us each" << Endl;
        }
        measure("advances handed out at the front of the set");
        {
            THPTimer timer;
            ui64 found = 0;
            for (ui64 i = 0; i < 100; ++i) {
                found += take().has_value();
            }
            Cerr << "TakeNextTask x100 more: " << Micros(timer, 100) << " us each, found " << found << Endl;
        }
    }

    /// The advance window over a wide target covering many narrow portions. Prints the cost of one composition.
    Y_UNIT_TEST(AdvanceWindowOverAWideTarget) {
        for (const ui64 narrow : { 2'000, 20'000 }) {
            NTiling::TCounters counters;
            TRowCore core(TestSettings(), counters);
            core.UpdateClock({ .Now = 1'000, .SettledBefore = 990 });
            core.ModifyPortions({ RowPortion(1, 100'000'000, 100'000'009, 10, LARGE) }, {});
            std::vector<TRowPortion::TPtr> added;
            added.push_back(RowPortion(2, 0, narrow * 100, 11, LARGE));
            for (ui64 i = 0; i < narrow; ++i) {
                added.push_back(RowPortion(100 + i, i * 100, i * 100 + 50, 12, LARGE));
            }
            THPTimer timer;
            core.ModifyPortions(added, {});
            Cerr << "wide target over " << narrow << " narrow portions: add " << timer.Passed() * 1e3 << " ms";
            const auto isLocked = [](const TRowPortion::TConstPtr&) {
                return false;
            };
            timer.Reset();
            const auto task = core.TakeAdvanceTask(isLocked);
            Cerr << ", compose advance " << timer.Passed() * 1e3 << " ms" << Endl;
            UNIT_ASSERT(task);
            UNIT_ASSERT(task->Reason == ETaskReason::AdvancePrefix);
            UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 16);
            UNIT_ASSERT(task->IdealCapped);
        }
    }

    /// The advance window over a chain of overlapping tree portions. Prints the cost of one composition; the ideal sweep
    /// must stop at its cap.
    Y_UNIT_TEST(AdvanceWindowOverAnOverlappingChain) {
        for (const auto& [chain, width] :
            std::initializer_list<std::pair<ui64, ui64>>{ { 3'000, 150 }, { 600, 5'000'000 }, { 3'000, 5'000'000 } }) {
            NTiling::TCounters counters;
            TRowCore core(TestSettings(), counters);
            core.UpdateClock({ .Now = 1'000, .SettledBefore = 990 });
            // Bootstrap: one line portion far to the right, so that the chain arrives outside the line.
            core.ModifyPortions({ RowPortion(1, 100'000'000, 100'000'009, 10, LARGE) }, {});
            std::vector<TRowPortion::TPtr> added;
            for (ui64 i = 0; i < chain; ++i) {
                added.push_back(RowPortion(100 + i, i * 100, i * 100 + width, 11, LARGE));
            }
            THPTimer timer;
            core.ModifyPortions(added, {});
            Cerr << "chain of " << chain << " portions " << width << " wide: add " << timer.Passed() * 1e3 << " ms";
            const auto isLocked = [](const TRowPortion::TConstPtr&) {
                return false;
            };
            timer.Reset();
            const auto task = core.TakeAdvanceTask(isLocked);
            Cerr << ", compose advance " << timer.Passed() * 1e3 << " ms" << Endl;
            UNIT_ASSERT(task);
            UNIT_ASSERT(task->Reason == ETaskReason::AdvancePrefix);
            UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 16);
            UNIT_ASSERT_VALUES_EQUAL(task->Bytes, 64'000);
            UNIT_ASSERT(task->IdealCapped);
            UNIT_ASSERT_VALUES_EQUAL(task->IdealBytes, 8 * 64'000);
        }
    }
}

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
