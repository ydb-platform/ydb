#pragma once

#include <ydb/core/base/events.h>

#include <util/generic/ylimits.h>
#include <util/generic/utility.h>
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

    Tablets, // the tablets' state, what they cannot give back
    TabletsElastic, // the part of the tablets' memory they report as Reclaimable
};

// Node memory pressure as the tablets see it: Green admits, Yellow forbids growth, Red admits one at a time
enum class EMemoryZone : ui8 {
    Green,
    Yellow,
    Red,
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

    void SetConsumption(ui64 value) {
        SetReport({.Used = value, .Demand = value, .Reclaimable = 0});
    }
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

    EvMemoryZone,

    EvEnd
};

static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_MEMORY), "expected EvEnd < EventSpaceEnd");

struct TEvConsumerRegister : public TEventLocal<TEvConsumerRegister, EvConsumerRegister> {
    const EMemoryConsumerKind Kind;
    const bool DemandOnly;

    TEvConsumerRegister(EMemoryConsumerKind kind, bool demandOnly = false)
        : Kind(kind)
        , DemandOnly(demandOnly)
    {}
};

// Sent by the registrant itself: a consumer that stops serving its kind takes its bytes out of the accounting
struct TEvConsumerUnregister : public TEventLocal<TEvConsumerUnregister, EvConsumerUnregister> {
    const EMemoryConsumerKind Kind;

    const bool RetainUntilUnused;

    TEvConsumerUnregister(EMemoryConsumerKind kind, bool retainUntilUnused = false)
        : Kind(kind)
        , RetainUntilUnused(retainUntilUnused)
    {}
};

struct TEvConsumerRegistered : public TEventLocal<TEvConsumerRegistered, EvConsumerRegistered> {
    const EMemoryConsumerKind Kind;
    TIntrusivePtr<IMemoryConsumer> Consumer;

    TEvConsumerRegistered(EMemoryConsumerKind kind, TIntrusivePtr<IMemoryConsumer> consumer)
        : Kind(kind)
        , Consumer(std::move(consumer))
    {}
};

struct TEvConsumerLimit : public TEventLocal<TEvConsumerLimit, EvConsumerLimit> {
    const EMemoryConsumerKind Kind;
    ui64 LimitBytes;
    // The node zone rides on every limit; registrants that do not care ignore it
    const EMemoryZone Zone;

    TEvConsumerLimit(EMemoryConsumerKind kind, ui64 limitBytes, EMemoryZone zone = EMemoryZone::Green)
        : Kind(kind)
        , LimitBytes(limitBytes)
        , Zone(zone)
    {}
};

// Sent to the executors of the tablets a Local runs
struct TEvMemoryZone : public TEventLocal<TEvMemoryZone, EvMemoryZone> {
    const EMemoryZone Zone;
    // Set when the tablet reported a reclaimable part: how much of it it may keep
    const std::optional<ui64> Share;
    const bool ClearShare;

    TEvMemoryZone(EMemoryZone zone, std::optional<ui64> share = std::nullopt, bool clearShare = false)
        : Zone(zone)
        , Share(share)
        , ClearShare(clearShare)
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
