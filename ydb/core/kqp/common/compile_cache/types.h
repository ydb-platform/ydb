#pragma once

#include <util/generic/string.h>

#include <memory>
#include <unordered_map>
#include <utility>

namespace NKikimr::NKqp {

// Identifies a published cache entry without extending its lifetime across publication, accounting or invalidation.
using TQueryCacheEntryToken = std::weak_ptr<const void>;

struct TPreCboGraph {
    explicit TPreCboGraph(TString serialized = {})
        : Serialized(std::move(serialized))
    {}

    virtual ~TPreCboGraph() = default;
    virtual ui64 ByteSize() const { return Serialized.size(); }

    // RBO validates the table bindings and schema versions encoded in these bytes on restore.
    const TString Serialized;
};

struct TPeepholeResult {
    virtual ~TPeepholeResult() = default;
    virtual ui64 ByteSize() const = 0;
};

using TPreCboGraphPtr = std::shared_ptr<const TPreCboGraph>;
using TPeepholeResultPtr = std::shared_ptr<const TPeepholeResult>;

// Placeholder: an opaque string built by the optimizer. TString because that is what the optimizer builds.
using TPeepholeKey = TString;

// Thread-safe. nullptr on miss; a returned result stays valid regardless of later eviction.
struct IPeepholeLookup {
    virtual ~IPeepholeLookup() = default;
    virtual TPeepholeResultPtr Find(const TPeepholeKey& key) = 0;
};

using IPeepholeLookupPtr = std::shared_ptr<IPeepholeLookup>;

struct TOptimizerInput {
    TPreCboGraphPtr PreCboGraph;       // nullptr: no pre-CBO graph for this query
    IPeepholeLookupPtr PeepholeLookup; // nullptr: always miss
    bool EnablePreCboCache = false;
};

struct TOptimizerCacheOutput {
    // Return the pre-CBO graph for the next compilation, including an unchanged input graph.
    // A null graph selects the final plan, including after a cold fallback.
    TPreCboGraphPtr PreCboGraph;
    std::unordered_map<TPeepholeKey, TPeepholeResultPtr> NewPeephole;

    // The optimizer rejected the input graph, or KQP hit a compilation error while using it.
    // A timeout or cancellation alone preserves the graph.
    bool ShouldInvalidateInputGraph = false;

    void Clear() {
        ShouldInvalidateInputGraph = false;
        PreCboGraph.reset();
        NewPeephole.clear();
    }
};

} // namespace NKikimr::NKqp
