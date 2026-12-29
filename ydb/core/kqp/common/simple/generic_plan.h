#pragma once

#include <library/cpp/threading/future/fwd.h>

#include <util/digest/multi.h>
#include <util/generic/maybe.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <algorithm>
#include <functional>
#include <memory>
#include <utility>

namespace NKikimrKqp {
class TPreparedQuery;
}

namespace NKikimr::NKqp {

class TTableParameters;

// The query cache also holds short UIDs. Keep its key small and share the immutable
// signature between the plan, the LRU and the in-flight compilation.
class TGenericPlanKey {
    struct TData {
        size_t Hash;
        ui64 ConfigGeneration;
        TString QueryContext;
        bool DisablePgCompatibility;
        TString SqlAndSchema;

        bool operator==(const TData&) const = default;
    };

public:
    TGenericPlanKey(const TString& queryContext, bool disablePgCompatibility, ui64 configGeneration, TString sqlAndSchema)
        : Data_(std::make_shared<const TData>(TData{
            MultiHash(queryContext, disablePgCompatibility, configGeneration, sqlAndSchema),
            configGeneration, queryContext, disablePgCompatibility, std::move(sqlAndSchema)}))
    {}

    bool operator==(const TGenericPlanKey& other) const {
        return Data_ == other.Data_ || *Data_ == *other.Data_;
    }

    size_t ByteSize() const { return Data_->QueryContext.size() + Data_->SqlAndSchema.size(); }
    size_t GetHash() const noexcept { return Data_->Hash; }

private:
    std::shared_ptr<const TData> Data_;
};

struct TGenericPlanTableStats {
    ui64 Rows;
    ui64 Bytes;

    // The optimizer substitutes these for a table without statistics (kqp_statistics_transformer.cpp).
    static constexpr ui64 DefaultRows = 1000;
    static constexpr ui64 DefaultBytes = 100000;
    // The legacy optimizer allows a lookup join only up to this many probe rows at level 4
    // and a map join only under this many build-side bytes (CONSTS_MAPJOIN_MAX_RIGHT_BYTES).
    static constexpr ui64 LookupJoinMaxRows = 5000;
    static constexpr ui64 MapJoinMaxBytes = 1000000;
    // Within a regime the plan of a table serves tables up to this many times larger.
    static constexpr ui64 GrowthFactor = 4;

    // Sizes below each boundary change the join strategy the optimizer would pick.
    enum class ERegime {
        Lookup,
        Map,
        Grace,
    };

    // The sizes as the optimizer sees them.
    TGenericPlanTableStats Normalized() const {
        TGenericPlanTableStats result = *this;
        if (result.Rows == 0 && result.Bytes != 0) {
            // The optimizer derives rows from bytes at ten bytes per column, assume ten columns.
            result.Rows = result.Bytes / 100;
        }
        if (result.Rows == 0 || result.Bytes == 0) {
            result.Rows = DefaultRows;
            result.Bytes = DefaultBytes;
        }
        return result;
    }

    ERegime Regime() const {
        const auto sizes = Normalized();
        if (sizes.Rows <= LookupJoinMaxRows) {
            return ERegime::Lookup;
        }
        return sizes.Bytes < MapJoinMaxBytes ? ERegime::Map : ERegime::Grace;
    }

    // The first lookup knows only the schema. A candidate with sizes must be validated before use.
    static bool MayMatch(const TVector<TGenericPlanTableStats>& current, const TVector<TGenericPlanTableStats>& stored) {
        return current.empty() || Compatible(current, stored);
    }

    // CBO levels 0-2 skip the size check.
    static bool Compatible(const TVector<TGenericPlanTableStats>& current, const TVector<TGenericPlanTableStats>& stored) {
        return stored.empty() || std::ranges::equal(current, stored, &TGenericPlanTableStats::Fits);
    }

    // Whether these sizes can run the plan captured for `stored`. The regime must be the same:
    // a plan built for a lookup join would probe once per row of a large table, and a plan built
    // for a hash join would scan the partner instead of a few lookups. Within a regime a smaller
    // table is always fine, and a larger one may still use the plan until it outgrows the captured
    // sizes by GrowthFactor; past that a recompilation stores the plan of the larger table.
    bool Fits(const TGenericPlanTableStats& stored) const {
        const auto current = Normalized();
        const auto captured = stored.Normalized();
        return current.Regime() == captured.Regime()
            && WithinGrowth(current.Rows, captured.Rows) && WithinGrowth(current.Bytes, captured.Bytes);
    }

private:
    // current <= captured * GrowthFactor without overflow.
    static bool WithinGrowth(ui64 current, ui64 captured) {
        return current <= captured || current / GrowthFactor < captured
            || (current / GrowthFactor == captured && current % GrowthFactor == 0);
    }
};

// A table the plan reads or writes under its own path. A hit checks that it is still the same table.
struct TGenericPlanFixedTable {
    TString Path;
    ui64 OwnerId = 0;
    ui64 TableId = 0;
    ui64 SchemaVersion = 0;
};

class TLlvmSettings;
enum class ETableReadType;

// A hit skips translation, including the pragmas that configured the original holder.
struct TGenericPlanExecutionSettings {
    std::shared_ptr<const TLlvmSettings> Llvm;
    ETableReadType MaxReadType{};
    bool UseKqpTasksGraphV2 = false;
    bool UsedNewRbo = false;
};

// One template for compatible temporary tables from a pool. A parameter such as
// __ydb_bind/0 can refer to a different physical table on each execution.
// Tables referenced directly keep their identity and are validated on every hit.
struct TGenericPlan {
    // The query text after the bindings pragma and the schema of the bound tables.
    TGenericPlanKey Key;
    TVector<TGenericPlanTableStats> Sizes;
    std::shared_ptr<const NKikimrKqp::TPreparedQuery> PreparedQuery;
    std::shared_ptr<const TTableParameters> TableParameters = {};
    size_t TemplateBytes = 0;
    TVector<TGenericPlanFixedTable> FixedTables;
    bool AllowCache = false;
    TMaybe<TString> CommandTagName;
    TGenericPlanExecutionSettings Execution = {};

    static constexpr size_t MaxBytes = 256 * 1024;

    size_t ByteSize() const {
        size_t bytes = Key.ByteSize() + TemplateBytes + Sizes.size() * sizeof(TGenericPlanTableStats);
        for (const auto& table : FixedTables) {
            bytes += sizeof(table) + table.Path.size();
        }
        return bytes;
    }
};

using TGenericPlanPtr = std::shared_ptr<const TGenericPlan>;
using TGenericPlanFuture = NThreading::TFuture<TGenericPlanPtr>;

// Shared read-only across retries. A planner owns the mutable state of each attempt.
struct TGenericPlanSettings {
    std::function<TGenericPlanFuture(const TGenericPlanKey&, const TVector<TGenericPlanTableStats>&)> Lookup;
    std::function<void(const TGenericPlan&)> Reject;
    TString QueryContext;
    bool DisablePgCompatibility = false;
    ui64 ConfigGeneration = 0;
};

struct TGenericPlanResult {
    TGenericPlanPtr Reused;
    std::unique_ptr<TGenericPlan> Captured;
};

} // namespace NKikimr::NKqp

template <>
struct THash<NKikimr::NKqp::TGenericPlanKey> {
    size_t operator()(const NKikimr::NKqp::TGenericPlanKey& key) const noexcept {
        return key.GetHash();
    }
};
