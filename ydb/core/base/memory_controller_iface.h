#pragma once

#include <ydb/core/base/events.h>

#include <util/generic/ylimits.h>
#include <util/generic/utility.h>

#include <atomic>
#include <limits>
#include <optional>

namespace NKikimr::NMemory {

enum class EMemoryConsumerKind {
    SharedCache,
    MemTable,

    ColumnTablesScanGroupedMemory,
    ColumnTablesCompGroupedMemory,
    ColumnTablesBlobCache,
    ColumnTablesDataAccessorCache,
    ColumnTablesColumnDataCache,
    ColumnTablesDeduplicationGroupedMemory,
    ColumnTablesPortionsMetaDataCache,

    QueryExecution,
};

struct TConsumerReport {
    ui64 Used = 0;
    ui64 Demand = 0; // total desired footprint, invariant: Demand >= Used
    ui64 Reclaimable = 0; // releasable asynchronously on request, invariant: Reclaimable <= Used
    ui64 MetadataBytes = 0; // part of Used that occupies the active-pages reservation
    // This share of the effective limit is reserved for MetadataBytes first, then Reclaimable.
    ui32 ActivePagesReservationPercent = 0;
    ui64 LimitCap = Max<ui64>(); // configured upper bound the consumer applies to a delivered limit
    // Conservative estimate of pending bytes included in Used. Some or all may already be
    // resident, but RSS cannot tell us which bytes will still fault in.
    ui64 IntentBytes = 0;
};

inline ui64 GetActivePagesReservationBytes(ui64 limit, ui32 percent) noexcept {
    if (limit == Max<ui64>()) {
        return limit;
    }
    const ui64 head = limit / 100;
    const ui64 tail = (limit % 100) * percent / 100;
    if (percent > 100 && head > (Max<ui64>() - tail) / percent) {
        return Max<ui64>();
    }
    return head * percent + tail;
}

struct IMemoryConsumer : public TThrRefBase {
    virtual void SetReport(TConsumerReport report) = 0;

    // Configured maximum for automatic grants; max ui64 means unbounded.
    void SetLimitCeiling(ui64 value) {
        LimitCeiling.store(value);
    }

    ui64 GetLimitCeiling() const {
        return LimitCeiling.load();
    }

    void SetConsumption(ui64 value) {
        SetReport({.Used = value, .Demand = value, .Reclaimable = 0});
    }

private:
    std::atomic<ui64> LimitCeiling{std::numeric_limits<ui64>::max()};
};

enum EEvMemory {
    EvConsumerRegister = EventSpaceBegin(TKikimrEvents::ES_MEMORY),
    EvConsumerRegistered,
    EvConsumerLimit,

    EvMemTableRegister,
    EvMemTableRegistered,
    EvMemTableCompact,
    EvMemTableCompacted,
    EvMemTableUnregister,

    EvConsumerUnregister,
    EvConsumerDemand,

    EvEnd
};

static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_MEMORY), "expected EvEnd < EventSpaceEnd");

struct TEvConsumerRegister : public TEventLocal<TEvConsumerRegister, EvConsumerRegister> {
    const EMemoryConsumerKind Kind;
    // Permission before the first grant, in TEvConsumerLimit units; zero forbids growth.
    // An unbounded startup cap is represented by the maximum ui64 value.
    const ui64 InitialLimitBytes;
    const ui64 LimitCeiling;
    const bool DemandOnly;

    TEvConsumerRegister(EMemoryConsumerKind kind, ui64 initialLimitBytes = 0,
        ui64 limitCeiling = std::numeric_limits<ui64>::max(), bool demandOnly = false)
        : Kind(kind)
        , InitialLimitBytes(initialLimitBytes)
        , LimitCeiling(limitCeiling)
        , DemandOnly(demandOnly)
    {}
};

// Sent after the registrant has stopped using its grant and serving this kind.
struct TEvConsumerUnregister : public TEventLocal<TEvConsumerUnregister, EvConsumerUnregister> {
    const EMemoryConsumerKind Kind;

    const bool RetainUntilUnused;

    TEvConsumerUnregister(EMemoryConsumerKind kind, bool retainUntilUnused = false)
        : Kind(kind)
        , RetainUntilUnused(retainUntilUnused)
    {}
};

struct TEvConsumerRegistered : public TEventLocal<TEvConsumerRegistered, EvConsumerRegistered> {
    TIntrusivePtr<IMemoryConsumer> Consumer;

    TEvConsumerRegistered(TIntrusivePtr<IMemoryConsumer> consumer)
        : Consumer(std::move(consumer))
    {}
};

struct TEvConsumerLimit : public TEventLocal<TEvConsumerLimit, EvConsumerLimit> {
    ui64 LimitBytes;

    TEvConsumerLimit(ui64 limitBytes)
        : LimitBytes(limitBytes) {
    }
};

// Replaces the automatic share with a total limit in TEvConsumerLimit units.
// Zero keeps this registration at zero; nullopt restores automatic allocation.
// Increases wait for the full target. The caller must respect its configured ceiling.
struct TEvConsumerDemand : public TEventLocal<TEvConsumerDemand, EvConsumerDemand> {
    const EMemoryConsumerKind Kind;
    const std::optional<ui64> Desired;

    TEvConsumerDemand(EMemoryConsumerKind kind, std::optional<ui64> desired)
        : Kind(kind)
        , Desired(desired)
    {}
};

struct TEvMemTableRegister : public TEventLocal<TEvMemTableRegister, EvMemTableRegister> {
    const ui32 Table;

    TEvMemTableRegister(ui32 table)
        : Table(table)
    {}
};

struct TEvMemTableRegistered : public TEventLocal<TEvMemTableRegistered, EvMemTableRegistered> {
    const ui32 Table;
    TIntrusivePtr<IMemoryConsumer> Consumer;

    TEvMemTableRegistered(ui32 table, TIntrusivePtr<IMemoryConsumer> consumer)
        : Table(table)
        , Consumer(std::move(consumer))
    {}
};

struct TEvMemTableCompact : public TEventLocal<TEvMemTableCompact, EvMemTableCompact> {
    const ui32 Table;
    const ui64 ExpectedSize;

    TEvMemTableCompact(ui32 table, ui64 expectedSize)
        : Table(table)
        , ExpectedSize(expectedSize)
    {}
};

struct TEvMemTableCompacted : public TEventLocal<TEvMemTableCompacted, EvMemTableCompacted> {
    const TIntrusivePtr<IMemoryConsumer> MemoryConsumer;

    TEvMemTableCompacted(TIntrusivePtr<IMemoryConsumer> memoryConsumer)
        : MemoryConsumer(std::move(memoryConsumer))
    {}
};

struct TEvMemTableUnregister : public TEventLocal<TEvMemTableUnregister, EvMemTableUnregister> {
    const ui32 Table;

    TEvMemTableUnregister(ui32 table)
        : Table(table)
    {}
};

inline TActorId MakeMemoryControllerId(ui64 id = 0) {
    char x[12] = { 'm', 'e', 'm', 'c' };
    WriteUnaligned<ui64>((ui64*)(x+4), id);
    return TActorId(0, TStringBuf(x, 12));
}

}
