#pragma once

#include <util/generic/strbuf.h>
#include <util/system/types.h>

#include <exception>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace optimizer_trace {
struct Tile;
}

namespace NKikimr::NKqp {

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
    using TPostBuildEnricher = std::function<void(optimizer_trace::Tile&, TTraceBuildState&)>;

    void Configure(TSubmitCallback submit, bool forceTypes = false);
    bool NeedToLog() const { return static_cast<bool>(Active); }
    bool ForceTypes() const;
    void SetQueryText(std::string queryText);
    std::string TakeQueryText();

    // Run diagnostic work only. Never wrap an optimizer operation here.
    // On failure leave the last committed checkpoint recoverable.
    template <class F>
    void Capture(F&& build) {
        if (!Active) return;
        try {
            build();
        } catch (const std::exception&) {
            CaptureFailed();
        }
    }

    template <class F>
    void CaptureRule(F&& build) {
        if (auto* tile = CurrentRuleTile()) {
            Capture([&] { build(*tile); });
        }
    }

    void SetStage(TStringBuf name);
    optimizer_trace::Tile* CurrentRuleTile();
    void BeginRule(TStringBuf title);
    void EndRule();
    void AddPostBuildEnricher(TPostBuildEnricher enricher);
    void ApplyPostBuildEnrichers(optimizer_trace::Tile& tile, TTraceBuildState& state);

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
    struct TSession;
    std::unique_ptr<TSession> Active;
    void CaptureFailed();
};

} // namespace NKikimr::NKqp
