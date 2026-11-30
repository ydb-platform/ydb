#include "planner.h"
#include "settings.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/columnshard/blobs_action/abstract/storages_manager.h>
#include <ydb/core/tx/columnshard/data_locks/manager/manager.h>
#include <ydb/core/tx/columnshard/engines/changes/counters/general.h>
#include <ydb/core/tx/columnshard/engines/changes/general_compaction.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/tiling/counters.h>

#include <ydb/library/actors/core/log.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

namespace {

using TCore = TSnapshotTiling<NArrow::TSimpleRow, TPortionInfo, TSnapshot>;

TInstant CurrentInstant() {
    return HasAppData() ? AppDataVerified().TimeProvider->Now() : TInstant::Now();
}

TString ReasonName(const ETaskReason reason) {
    switch (reason) {
        case ETaskReason::Accumulator:
            return "accumulator";
        case ETaskReason::Level:
            return "level";
        case ETaskReason::AdvanceMerge:
            return "snapshot_merge";
        case ETaskReason::AdvancePrefix:
            return "snapshot_prefix";
        case ETaskReason::AdvanceMove:
            return "snapshot_move";
    }
    return "generic";
}

/// The adapter between the engine's planner interface and the core. The engine calls it through const methods; task
/// requests hand portions out and re-sync the core, hence the mutable core.
class TOptimizerPlannerAdapter: public IOptimizerPlanner {
private:
    using TBase = IOptimizerPlanner;
    TSnapshotTilingSettings Settings;
    NTiling::TCounters Counters;
    mutable TCore Core;
    std::shared_ptr<IStoragesManager> StoragesManager;
    std::shared_ptr<arrow::Schema> PrimaryKeysSchema;
    static inline std::atomic<ui64> NextPlannerId{ 1 };
    const ui64 PlannerId = NextPlannerId++;

    /// The node's clock as a plan step. Plan steps are mediator milliseconds, so a skew between the two clocks shifts the
    /// settle time by at most the skew.
    TCore::TClock BuildClock() const {
        const TInstant now = CurrentInstant();
        return TCore::TClock{
            .Now = TSnapshot::MaxForPlanInstant(now),
            .SettledBefore = TSnapshot::MaxForPlanInstant(now - Settings.SettleTime),
        };
    }

    /// The node-wide gauges of S: the forced-request reading, or the clock minus the settle time when nothing is outside
    /// the line. An unchanged reading is published at most once per second: the registry behind the gauges is one mutex
    /// shared by every shard of the node.
    static constexpr TDuration SnapshotsPublishPeriod = TDuration::Seconds(1);
    mutable TInstant SnapshotsPublished = TInstant::Zero();
    mutable ui64 PublishedSnapshotSeconds = 0;
    mutable bool PublishedSettled = false;

    /// The throttle holds back only a report equal to the last one. The engine hands a changed portion over as a removal
    /// and then an addition, and the first call publishes S without the portion; were the second throttled, that reading
    /// would stay on the gauges until the shard's next change.
    void PublishSnapshots(const TCore::TClock& clock) const {
        const TInstant now = TInstant::MilliSeconds(clock.Now.GetPlanStep());
        const auto s = Core.GetForcedCompactedSnapshot();
        const bool settled = !s;
        const ui64 snapshotSeconds = (s ? *s : clock.SettledBefore).GetPlanStep() / 1000;
        const bool unchanged = settled == PublishedSettled && (settled || snapshotSeconds == PublishedSnapshotSeconds);
        if (unchanged && now < SnapshotsPublished + SnapshotsPublishPeriod) {
            return;
        }
        SnapshotsPublished = now;
        PublishedSnapshotSeconds = snapshotSeconds;
        PublishedSettled = settled;
        Counters.GetCompactedSnapshotCounters().Set(PlannerId, snapshotSeconds, clock.Now.GetPlanStep() / 1000, settled);
    }

    static bool IsLockedBy(const std::shared_ptr<NDataLocks::TManager>& dataLocksManager, const TPortionInfo::TConstPtr& p) {
        return dataLocksManager && dataLocksManager->IsLocked(*p, NDataLocks::ELockCategory::Compaction).has_value();
    }

    /// One core task is one engine change: a merge with its checkpoints, or a metadata move, which reads no blobs and only
    /// rewrites the compaction level.
    std::shared_ptr<TColumnEngineChanges> BuildChanges(const std::shared_ptr<TGranuleMeta>& granule, const TCore::TTask& task) const {
        std::vector<TPortionInfo::TConstPtr> toMerge;
        std::vector<TPortionInfo::TPtr> toMove;
        if (task.Kind == ETaskKind::MetadataMove) {
            for (const auto& p : task.Portions) {
                // The engine keeps its portions mutable; the core hands them out as const.
                toMove.push_back(std::const_pointer_cast<TPortionInfo>(p));
            }
        } else {
            toMerge = task.Portions;
        }
        auto result = std::make_shared<NCompaction::TGeneralCompactColumnEngineChanges>(granule, toMerge, TSaverContext(StoragesManager));
        if (!toMove.empty()) {
            result->AddMovePortions(toMove);
        }
        // The level is persisted on the outputs. Only the line's level means anything to the planner, and the engine
        // has per-level counters for a fixed range and aborts on a level outside it, also on a binary rolled back to:
        // the tree levels beyond the range are persisted as the last level inside it.
        result->SetTargetCompactionLevel(std::min<ui32>(task.TargetLevel, NChanges::TGeneralCompactionCounters::CompactionLevelsLimit - 1));
        result->SetPortionExpectedSize(Settings.PortionExpectedSize);
        result->SetTaskReason(ReasonName(task.Reason));
        for (const auto& cut : task.CheckPoints) {
            // The merger's include flag puts a row equal to the key into the left slice, as KeyBelongsToLeft says.
            NArrow::NMerger::TSortableBatchPosition position(cut.Key.ToBatch(), 0, PrimaryKeysSchema->field_names(), {}, false);
            result->AddCheckPoint(position, cut.KeyBelongsToLeft);
        }
        YDB_LOG_DEBUG("",
            {"event", "tiling-s_task"},
            {"task_id", result->GetTaskIdentifier()},
            {"kind", (ui32)task.Kind},
            {"reason", (ui32)task.Reason},
            {"portions", task.Portions.size()},
            {"bytes", task.Bytes},
            {"ideal_bytes", task.IdealBytes},
            {"ideal_capped", task.IdealCapped},
            {"stop_cause", (ui32)task.StopCause},
            {"target_level", (ui32)task.TargetLevel},
            {"cuts", task.CheckPoints.size()});
        return result;
    }

protected:
    class TTimed {
        const NMonitoring::THistogramPtr& Histogram;
        const TMonotonic Start = TMonotonic::Now();

    public:
        explicit TTimed(const NMonitoring::THistogramPtr& histogram)
            : Histogram(histogram)
        {
        }

        ~TTimed() {
            Histogram->Collect(static_cast<i64>((TMonotonic::Now() - Start).MicroSeconds()));
        }
    };

    void DoModifyPortions(const std::vector<TPortionInfo::TPtr>& add, const std::vector<TPortionInfo::TPtr>& remove) override {
        TTimed timed(Counters.PlannerModifyPortionsUs);
        Core.ModifyPortions(add, std::vector<TPortionInfo::TConstPtr>(remove.begin(), remove.end()));
        PublishSnapshots(BuildClock());
    }

    bool DoUsesPullCompactionScheduling() const override {
        return true;
    }

    ui32 DoGetMaxCompactionInflight() const override {
        return Settings.CompactionThreads;
    }

    std::shared_ptr<TColumnEngineChanges> DoGetNextOptimizationTask(
        std::shared_ptr<TGranuleMeta> granule, const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) const override {
        TTimed timed(Counters.PlannerNextTaskUs);
        const auto isLocked = [&dataLocksManager](const TPortionInfo::TConstPtr& p) {
            return IsLockedBy(dataLocksManager, p);
        };
        const auto clock = BuildClock();
        Core.UpdateClock(clock);
        PublishSnapshots(clock);
        const auto task = Core.TakeNextTask(isLocked);
        if (!task) {
            return nullptr;
        }
        return BuildChanges(granule, *task);
    }

    std::vector<std::shared_ptr<TColumnEngineChanges>> DoGetOptimizationTasks(
        std::shared_ptr<TGranuleMeta> granule, const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) const override {
        if (auto task = DoGetNextOptimizationTask(granule, dataLocksManager)) {
            return { std::move(task) };
        }
        return {};
    }

    /// Zero when no source is at its trigger and no task is running: the table asks for no compaction.
    TOptimizationPriority DoGetUsefulMetric() const override {
        TTimed timed(Counters.PlannerUsefulMetricUs);
        const auto clock = BuildClock();
        Core.UpdateClock(clock);
        PublishSnapshots(clock);
        return Core.GetSchedulingPriority().value_or(TOptimizationPriority::Zero());
    }

    /// Forced compaction (ALTER TABLE ... COMPACT): until the request is answered the core compacts up to the request's
    /// snapshot whatever the delay settings say; a repeated request of the same operation changes nothing.
    void DoStartForcedCompaction(const ui64 operationId, const TSnapshot& marker) override {
        Core.StartForcedCompaction(operationId, marker);
    }

    void DoFinishForcedCompaction() override {
        Core.FinishForcedCompaction();
    }

    /// The request waits while a portion at or below its snapshot is outside the line, inputs of running tasks included.
    bool DoNeedCompaction() const override {
        return Core.NeedsForcedCompaction();
    }

    bool DoIsOverloaded() const override {
        TTimed timed(Counters.PlannerOverloadedUs);
        return Core.IsOverloaded();
    }

    void DoActualize(const TInstant /*currentInstant*/) override {
        // Nothing to do: the core learns the clock and the lock state at task requests.
    }

    NArrow::NMerger::TIntervalPositions GetBucketPositions() const override {
        return {};
    }

    std::vector<TTaskDescription> DoGetTasksDescription() const override {
        return {};
    }

    TString DoDebugString() const override {
        return DoSerializeToJsonVisual().GetStringRobust();
    }

    NJson::TJsonValue DoSerializeToJsonVisual() const override {
        NJson::TJsonValue info = NJson::JSON_MAP;
        info.InsertValue("1-Name", "TILING-S");
        info.InsertValue("2-Settings", Settings.SerializeToJson());
        info.InsertValue("3-Levels", Core.SerializeToJsonVisual());
        return info;
    }

public:
    TOptimizerPlannerAdapter(const TInternalPathId pathId, const std::shared_ptr<IStoragesManager>& storagesManager,
        const std::shared_ptr<arrow::Schema>& primaryKeysSchema, const TSnapshotTilingSettings& settings,
        const std::optional<ui64>& nodePortionsCountLimit)
        : TBase(pathId, nodePortionsCountLimit)
        , Settings(settings)
        , Counters()
        , Core(settings, Counters)
        , StoragesManager(storagesManager)
        , PrimaryKeysSchema(primaryKeysSchema)
    {
        YDB_LOG_VERIFY(StoragesManager);
        YDB_LOG_VERIFY(PrimaryKeysSchema);
    }

    ~TOptimizerPlannerAdapter() override {
        Counters.GetCompactedSnapshotCounters().Remove(PlannerId, BuildClock().Now.GetPlanStep() / 1000);
    }
};

}   // namespace

/// Registered as "tiling-s"; the settings travel in the same JSON blob of the planner container as tiling++'s.
class TSnapshotTilingPlannerConstructor: public IOptimizerPlannerConstructor {
private:
    using TBase = IOptimizerPlannerConstructor;
    TSnapshotTilingSettings Settings;

    void DoSerializeToProto(TProto& proto) const override {
        proto.MutableTiling()->SetJson(NJson::WriteJson(Settings.SerializeToJson(), /*formatOutput=*/false));
    }

    bool DoDeserializeFromProto(const TProto& proto) override {
        if (!proto.HasTiling()) {
            YDB_LOG_ERROR("",
                {"error", "cannot parse tiling-s compaction planner from proto"},
                {"proto", proto.DebugString()});
            return false;
        }
        if (!proto.GetTiling().HasJson()) {
            return true;
        }
        NJson::TJsonValue json;
        if (!NJson::ReadJsonFastTree(proto.GetTiling().GetJson(), &json)) {
            YDB_LOG_ERROR("",
                {"error", "cannot parse tiling-s compaction planner from proto"},
                {"description", "the settings are not valid JSON"});
            return false;
        }
        // The stored settings may come from another version, and a failure here keeps the tablet from starting: an
        // unknown key is ignored, and settings that do not pass the validation give way to the defaults.
        std::vector<TString> unknownKeys;
        const auto status = Settings.DeserializeFromJson(json, &unknownKeys);
        for (const auto& key : unknownKeys) {
            YDB_LOG_WARN("",
                {"event", "tiling-s_unknown_setting_ignored"},
                {"key", key});
        }
        if (status.IsFail()) {
            YDB_LOG_ERROR("",
                {"error", "tiling-s settings from proto are not usable, the defaults are taken"},
                {"description", status.GetErrorDescription()});
            Settings = TSnapshotTilingSettings();
        }
        return true;
    }

    TConclusionStatus DoDeserializeFromJson(const NJson::TJsonValue& jsonInfo) override {
        return Settings.DeserializeFromJson(jsonInfo);
    }

    bool DoApplyToCurrentObject(IOptimizerPlanner& /*current*/) const override {
        return false;
    }

    TConclusion<std::shared_ptr<IOptimizerPlanner>> DoBuildPlanner(const TBuildContext& context) const override {
        if (const auto status = Settings.Validate(); status.IsFail()) {
            return status;
        }
        YDB_LOG_DEBUG("",
            {"message", "creating tiling-s compaction optimizer"});
        return std::make_shared<TOptimizerPlannerAdapter>(
            context.GetPathId(), context.GetStorages(), context.GetPKSchema(), Settings, GetNodePortionsCountLimit());
    }

public:
    static TString GetClassNameStatic() {
        return "tiling-s";
    }

private:
    static inline const TFactory::TRegistrator<TSnapshotTilingPlannerConstructor> Registrator =
        TFactory::TRegistrator<TSnapshotTilingPlannerConstructor>(GetClassNameStatic());

public:
    TString GetClassName() const override {
        return GetClassNameStatic();
    }
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
