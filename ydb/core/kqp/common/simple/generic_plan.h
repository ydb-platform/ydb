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

    // The first lookup knows only the schema. A candidate with sizes must be validated before use.
    static bool MayMatch(const TVector<TGenericPlanTableStats>& current, const TVector<TGenericPlanTableStats>& stored) {
        return current.empty() || Compatible(current, stored);
    }

    // An empty `stored` list means the statistics did not shape the plan (CBO levels 0-2).
    static bool Compatible(const TVector<TGenericPlanTableStats>& current, const TVector<TGenericPlanTableStats>& stored) {
        return stored.empty() || std::ranges::equal(current, stored, &TGenericPlanTableStats::Fits);
    }

    // Row count and byte size must be within a factor of two, inclusive. Zero matches only zero.
    bool Fits(const TGenericPlanTableStats& other) const {
        const auto withinFactorTwo = [](ui64 a, ui64 b) {
            return a < b ? b - a <= a : a - b <= b;
        };
        return withinFactorTwo(Rows, other.Rows) && withinFactorTwo(Bytes, other.Bytes);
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

// A reusable query plan for compatible temporary tables from a pool.
// The SQL names a logical slot such as __ydb_bind/0. Each request maps that slot to a physical
// table via PRAGMA ydb.TableBindings, e.g. /Root/_temp/_pool_17 on one execution and
// /Root/_temp/_pool_93 on the next.
//
// The plan is a prepared query whose bound tables are named by their logical slots. A hit binds a
// copy to the tables of the request: their physical paths, IDs and schema versions.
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
