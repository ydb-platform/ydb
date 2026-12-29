#pragma once

#include <util/generic/hash.h>
#include <util/generic/ptr.h>

#include <functional>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace optimizer_trace {
struct Tile;
}

namespace NKikimr::NKqp {

class IOperator;
class TInfoUnitRegistry;
enum class TStageEdgeId : ui32;
struct TTraceBuildState;

class TRBOTraceLog {
public:
    TRBOTraceLog();
    ~TRBOTraceLog();
    TTraceBuildState BuildState(const TInfoUnitRegistry& registry);

    // A closed sink (including a full monitoring capture) stops all
    // further metadata construction for this compilation.
    using TSubmitCallback = std::function<bool(const std::string&, optimizer_trace::Tile)>;
    using TPostBuildEnricher = std::function<void(optimizer_trace::Tile&, const TTraceBuildState&)>;

    void Configure(TSubmitCallback submit, bool forceTypes = false);
    bool ForceTypes() const { return ForceTypes_; }
    bool NeedToLog() const;
    void SetQueryText(std::optional<std::string> queryText);
    const std::optional<std::string>& QueryText() const;

    void SetStage(std::string name);
    optimizer_trace::Tile* CurrentRuleTile();
    void SetCurrentRuleTile(optimizer_trace::Tile* tile);
    void AddPostBuildEnricher(TPostBuildEnricher enricher);
    void ApplyPostBuildEnrichers(optimizer_trace::Tile& tile, const TTraceBuildState& state);
    void ClearPostBuildEnrichers();

    void StartPlan(size_t rootIndex);
    // Record a choice at the point where it is made. Later rewrites can
    // change the input metadata and both hash policies can use the same hash.
    struct TPartitioning {
        enum class EOrigin { Reuse, ColumnShard, Default };
        EOrigin Origin;
        std::vector<ui32> Keys;
    };
    void RecordReuse(TStageEdgeId edge, std::span<const ui32> keys = {});
    void RecordHashChoice(TStageEdgeId edge, bool matchColumnShard);
    const TPartitioning* Partitioning(TStageEdgeId edge) const;
    void SubmitPlan(optimizer_trace::Tile tile, bool onlyIfChanged = false);
    void Submit(optimizer_trace::Tile tile);

private:
    // Retain traced operators so a reused address never anchors an unrelated plan node.
    THashMap<TIntrusivePtr<IOperator>, ui64> OperatorIds;
    std::string CurrentStage;
    THashMap<TStageEdgeId, TPartitioning> PartitioningDecisions;
    std::string PlanSeries;
    std::string LastPlanKey;
    optimizer_trace::Tile* CurrentTile = nullptr;
    TSubmitCallback SubmitTraceTile;
    bool ForceTypes_ = false;
    std::vector<TPostBuildEnricher> PostBuildEnrichers;
    std::optional<std::string> QueryText_;
};

} // namespace NKikimr::NKqp
