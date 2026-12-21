#pragma once

#include <util/generic/string.h>

#include <memory>
#include <unordered_map>
#include <utility>

namespace NKikimr::NKqp {

// Identifies a published cache entry without extending its lifetime across publication, accounting or invalidation.
using TQueryCacheEntryToken = std::weak_ptr<const void>;

// Whether the token was issued for a publication at all, even one gone by now: an expired token still proves
// which publication its holder saw, and matches no current record.
inline bool IsIssued(const TQueryCacheEntryToken& token) {
    return token.owner_before(TQueryCacheEntryToken{}) || TQueryCacheEntryToken{}.owner_before(token);
}

struct TPreCboGraph {
    explicit TPreCboGraph(TString serialized = {})
        : Serialized(std::move(serialized))
    {}

    virtual ~TPreCboGraph() = default;
    virtual ui64 ByteSize() const { return Serialized.size(); }

    // RBO validates the table bindings and schema versions encoded in these bytes on restore.
    const TString Serialized;
};

// A published fragment owns its data and supports concurrent reads after its compilation ends.
// Materialize any TExprNode data needed from the originating expression context before publication.
struct TPeepholeResult {
    virtual ~TPeepholeResult() = default;
    virtual ui64 ByteSize() const = 0;
};

using TPreCboGraphPtr = std::shared_ptr<const TPreCboGraph>;
using TPeepholeResultPtr = std::shared_ptr<const TPeepholeResult>;

// All databases on a node share one cache. KQP resets it on path alias changes, on TableServiceConfig
// changes that invalidate compiled queries, and when peephole caching is disabled or enabled.
// The optimizer scopes keys to the database. Queries using the same key must be able to reuse
// the same fragment, including when their execution settings differ.
// For session-local dependencies such as a temp table, skip Find and omit the fragment from NewPeephole.
using TPeepholeKey = TString;
using TPeepholeResults = std::unordered_map<TPeepholeKey, TPeepholeResultPtr>;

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
    TPeepholeResults NewPeephole;

    // Set by the optimizer when it rejects the input graph, even if compilation subsequently fails.
    bool ShouldInvalidateInputGraph = false;

    void Clear() {
        ShouldInvalidateInputGraph = false;
        PreCboGraph.reset();
        NewPeephole.clear();
    }
};

} // namespace NKikimr::NKqp
