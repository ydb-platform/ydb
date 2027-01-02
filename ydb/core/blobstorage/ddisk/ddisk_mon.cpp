#include "ddisk_mon.h"

#include <library/cpp/json/json_writer.h>
#include <library/cpp/resource/resource.h>

#include <util/stream/str.h>
#include <util/string/cast.h>
#include <util/string/printf.h>

#include <algorithm>
#include <initializer_list>
#include <map>
#include <utility>

namespace NKikimr::NDDisk {
namespace {

// Cache the decompressed, immutable assets at their call sites.
TString LoadResource(TStringBuf key) {
    TString content;
    if (!NResource::FindExact(key, &content)) {
        // Keep the server-rendered diagnostics usable if an asset is missing.
        return {};
    }
    return content;
}

TString Html(TStringBuf value) {
    TString result;
    for (char c : value) {
        switch (c) {
        case '&':
            result += "&amp;";
            break;
        case '<':
            result += "&lt;";
            break;
        case '>':
            result += "&gt;";
            break;
        case '"':
            result += "&quot;";
            break;
        case '\'':
            result += "&#39;";
            break;
        default:
            result += c;
        }
    }
    return result;
}

TString Bytes(ui64 value) {
    if (value >= (1ull << 40)) {
        return Sprintf("%.2f TiB", double(value) / (1ull << 40));
    }
    if (value >= (1ull << 30)) {
        return Sprintf("%.2f GiB", double(value) / (1ull << 30));
    }
    if (value >= (1ull << 20)) {
        return Sprintf("%.2f MiB", double(value) / (1ull << 20));
    }
    if (value >= (1ull << 10)) {
        return Sprintf("%.2f KiB", double(value) / (1ull << 10));
    }
    return ToString(value) + " B";
}

TString Capacity(ui64 chunks, ui64 chunkSize) {
    return chunkSize ? Bytes(chunks * chunkSize) : "unknown";
}

TString ByteRate(double value) {
    for (auto& [size, unit] : {std::pair<double, TStringBuf>{1ull << 40, "TiB/s"},
            {1ull << 30, "GiB/s"}, {1ull << 20, "MiB/s"}, {1ull << 10, "KiB/s"}}) {
        if (value >= size) {
            return Sprintf("%.2f ", value / size) + TString(unit);
        }
    }
    return value ? Sprintf("%.2f B/s", value) : TString("0 B/s");
}

TString Uptime(const TDDiskMonInfo& info) {
    if (!info.StartedAt || info.CollectedAt < info.StartedAt) {
        return "unknown";
    }
    ui64 seconds = (info.CollectedAt - info.StartedAt).Seconds();
    TStringStream out;
    if (seconds >= 86400) {
        out << seconds / 86400 << "d ";
    }
    if (seconds >= 3600) {
        out << seconds / 3600 % 24 << "h ";
    }
    if (seconds >= 60) {
        out << seconds / 60 % 60 << "m ";
    }
    out << seconds % 60 << "s";
    return out.Str();
}

TString StateBadge(TStringBuf state) {
    TStringBuf tone = state == "Ready" ? "ready" : state == "Broken" ? "broken"
        : state == "Recovering" || state == "Stopping" ? "pending" : "unknown";
    return "<span class=\"ddisk-state ddisk-state-" + TString(tone) + "\">" + Html(state) + "</span>";
}

TString Link(TStringBuf query, TStringBuf label, ui32 refreshRate = 0) {
    TString target(query);
    if (refreshRate) {
        target += "&refreshRate=" + ToString(refreshRate);
    }
    return "<a href=\"?" + Html(target) + "\">" + Html(label) + "</a>";
}

void Cell(TStringStream* out, TStringBuf value) {
    *out << "<td>" << Html(value) << "</td>";
}

TString GroupDigits(TString value) {
    auto dot = value.find('.');
    size_t position = dot == TString::npos ? value.size() : dot;
    while (position > 3) {
        position -= 3;
        value.insert(position, " ");
    }
    return value;
}

template <typename T>
void Number(TStringStream* out, T value) {
    Cell(out, GroupDigits(ToString(value)));
}

void Field(TStringStream* out, TStringBuf name, TStringBuf value) {
    *out << "<tr>";
    Cell(out, name);
    Cell(out, value);
    *out << "</tr>";
}

void Fields(TStringStream* out, TStringBuf title, const std::vector<TDDiskMonField>& fields) {
    *out << "<h3>" << Html(title) << "</h3><table class=\"table table-condensed\"><tbody>";
    if (fields.empty()) {
        Field(out, "State", "unknown");
    }
    for (auto& field : fields) {
        Field(out, field.Name, field.Value);
    }
    *out << "</tbody></table>";
}

TStringBuf DiagnosticValue(const std::vector<TDDiskMonField>& fields, TStringBuf name) {
    for (auto& field : fields) {
        if (field.Name == name) {
            return field.Value;
        }
    }
    return "unknown";
}

void DiagnosticFields(TStringStream* out, TStringBuf title, const std::vector<TDDiskMonField>& fields,
        std::initializer_list<std::pair<TStringBuf, TStringBuf>> names) {
    *out << "<h4>" << Html(title) << "</h4><table class=\"table table-condensed\"><tbody>";
    for (auto& [key, label] : names) {
        auto value = DiagnosticValue(fields, key);
        if (value == "true") {
            value = key == "Reservation in flight" ? "Yes" : "Enabled";
        } else if (value == "false") {
            value = key == "Reservation in flight" ? "No" : "Disabled";
        }
        Field(out, label, value);
    }
    *out << "</tbody></table>";
}

void Diagnostics(TStringStream* out, const TDDiskMonInfo& info) {
    *out << "<div class=\"ddisk-diagnostics\"><div><section><h3>Health</h3>"
        "<table class=\"table table-condensed\"><tbody>";
    auto state = [&](TStringBuf name, TStringBuf value) {
        *out << "<tr>";
        Cell(out, name);
        *out << "<td>" << StateBadge(value) << "</td></tr>";
    };
    state("DDisk", info.State);
    Field(out, "DDisk failure reason", info.BrokenReason.empty() ? TStringBuf("None") : TStringBuf(info.BrokenReason));
    Field(out, "DDisk I/O stalled", info.IoStalled ? "Yes" : "No");
    *out << "</tbody></table></section><section><h3>Integrity</h3>";
    DiagnosticFields(out, "DDisk checks", info.Integrity, {
        {"EnableChecksums", "Checksums"}, {"CheckChecksumBeforeWrite", "Verify before write"},
        {"CheckChecksumWhenRead", "Verify on read"}});
    *out << "</section><section><h3>I/O events</h3>";
    DiagnosticFields(out, "Since start", info.Lifecycle, {
        {"Unaligned write payloads", "Unaligned write payloads"}});
    *out << "</section><section><h3>Shutdown</h3><table class=\"table table-condensed\"><tbody>";
    auto stopping = DiagnosticValue(info.Lifecycle, "Stopping");
    auto yesNo = [](TStringBuf value) -> TStringBuf {
        return value == "true" ? "Yes" : value == "false" ? "No" : "unknown";
    };
    Field(out, "Stopping", yesNo(stopping));
    Field(out, "Waiting for PB to stop", stopping == "false" ? "-"
        : yesNo(DiagnosticValue(info.Lifecycle, "Waiting for PB")));
    Field(out, "DDisk I/O drained", stopping == "false" ? "-"
        : yesNo(DiagnosticValue(info.Lifecycle, "Own I/O drained")));
    *out << "</tbody></table>";
    DiagnosticFields(out, "Outstanding work / now", info.Lifecycle, {
        {"Reservation in flight", "Chunk reservation in flight"},
        {"Log waiters", "Log waiters"}, {"Chunk commits in flight", "Chunk map commits"},
        {"Pending chunk allocations", "Chunk allocations"}, {"Delayed I/O retries", "I/O retries"},
        {"Pending checksum reads", "Checksum reads"},
        {"Read callbacks (PDisk fallback)", "PDisk read callbacks"},
        {"Write callbacks (PDisk fallback)", "PDisk write callbacks"}});
    *out << "</section></div><div><section class=\"ddisk-identity\">";
    Fields(out, "Identity", info.Identity);
    *out << "</section><section><h3>Recovery</h3><table class=\"table table-condensed\"><tbody>";
    auto recovery = [&](TStringBuf key, TStringBuf label) {
        auto value = DiagnosticValue(info.Recovery, key);
        Field(out, label, value == "true" ? "Complete" : value == "false" ? "Pending" : "unknown");
    };
    recovery("PDisk initialized", "PDisk initialization");
    recovery("Log replay complete", "DDisk log replay");
    *out << "</tbody></table></section><section><h3>Log</h3>";
    DiagnosticFields(out, "Positions / LSN", info.Recovery, {
        {"NextLsn", "Next record"}, {"ChunkMapSnapshotLsn", "Chunk map snapshot"},
        {"FirstLsnToKeep", "First record to retain"}});
    DiagnosticFields(out, "Activity / since start", info.Recovery, {
        {"ReadLogChunks", "Log chunks read"}, {"LogRecordsProcessed", "Records processed"},
        {"LogRecordsApplied", "Records applied"}, {"LogRecordsWritten", "Records written"},
        {"NumChunkMapSnapshots", "Chunk map snapshots"}, {"NumChunkMapIncrements", "Chunk map increments"},
        {"CutLogMessages", "Cut log messages"}});
    *out << "</section></div></div>";
}

void Table(TStringStream* out, std::initializer_list<TStringBuf> headers) {
    *out << "<div class=\"table-responsive\"><table class=\"table table-condensed\"><thead><tr>";
    for (auto header : headers) {
        *out << "<th>" << Html(header) << "</th>";
    }
    *out << "</tr></thead><tbody>";
}

void EndTable(TStringStream* out) {
    *out << "</tbody></table></div>";
}

enum class EOperationScope {
    DDisk,
    DirectIo
};

struct TOperationSeries {
    TStringBuf Name;
    TStringBuf Label;
    TStringBuf Color;
};

constexpr TOperationSeries OperationSeries[] = {
    {"Read", "Read", "#377bba"},
    {"Write", "Write", "#9e79bd"},
    {"Sync", "Sync", "#5caaa5"},
    {"Read", "Read", "#377bba"},
    {"Write", "Write", "#9e79bd"},
};

void Swatch(TStringStream* out, TStringBuf cssClass, TStringBuf color) {
    *out << "<svg class=\"" << cssClass << "\" aria-hidden=\"true\" fill=\"" << color
        << "\"><rect width=\"100%\" height=\"100%\" rx=\"2\"/></svg>";
}

void Operations(TStringStream* out, TStringBuf title, const std::vector<TDDiskMonOperation>& operations,
    EOperationScope scope, bool compact = false) {
    if (!title.empty()) {
        *out << "<h3>" << Html(title) << "</h3>";
    }
    if (compact) {
        *out << "<div class=\"ddisk-operation-table\">";
        if (scope == EOperationScope::DirectIo) {
            Table(out, {"Operation", "Requests total", "Transferred total", "In flight now"});
        } else {
            Table(out, {"Operation", "Last IOPS", "Last throughput", "Requests total", "OK total", "Errors total", "Transferred total", "In flight now"});
        }
        size_t first = scope == EOperationScope::DDisk ? 0 : 3;
        size_t last = scope == EOperationScope::DDisk ? 3 : std::size(OperationSeries);
        for (size_t index = first; index < last; ++index) {
            auto& series = OperationSeries[index];
            auto it = std::find_if(operations.begin(), operations.end(), [&series](const auto& op) {
                return op.Name == series.Name;
            });
            if (it == operations.end()) {
                continue;
            }
            auto& op = *it;
            *out << "<tr><td>";
            Swatch(out, "ddisk-operation-swatch", series.Color);
            *out << Html(series.Label) << "</td>";
            if (scope != EOperationScope::DirectIo) {
                Cell(out, op.Rate ? GroupDigits(Sprintf("%.1f", op.Rate->Iops)) : TString("unknown"));
                Cell(out, op.Rate ? ByteRate(op.Rate->BytesPerSecond) : TString("unknown"));
            }
            Number(out, op.Requests);
            if (scope != EOperationScope::DirectIo) {
                Number(out, op.ReplyOk);
                Number(out, op.ReplyErr);
            }
            Cell(out, Bytes(op.Bytes));
            *out << "<td>" << GroupDigits(ToString(op.InFlight)) << " <span class=\"text-muted\">(" << Bytes(op.BytesInFlight)
                << ")</span></td></tr>";
        }
        EndTable(out);
        *out << "</div>";
        return;
    }
    if (scope == EOperationScope::DirectIo) {
        Table(out, {"Operation", "Requests", "In flight", "Bytes", "Bytes in flight"});
    } else {
        Table(out, {"Operation", "Requests", "In flight", "OK", "Error", "Bytes", "Bytes in flight"});
    }
    for (auto& op : operations) {
        bool isDDisk = op.Name == "Read" || op.Name == "Write" || op.Name == "Sync";
        if (scope == EOperationScope::DDisk && !isDDisk) {
            continue;
        }
        *out << "<tr>";
        Cell(out, op.Name);
        Number(out, op.Requests);
        Number(out, op.InFlight);
        if (scope != EOperationScope::DirectIo) {
            Number(out, op.ReplyOk);
            Number(out, op.ReplyErr);
        }
        Cell(out, Bytes(op.Bytes));
        Cell(out, Bytes(op.BytesInFlight));
        *out << "</tr>";
    }
    EndTable(out);
}

struct TSpaceAllocation {
    ui64 Quota;
    ui64 Allocated;
    ui64 Available;
    ui64 Shortfall;
    ui64 Classified;
};

std::optional<TSpaceAllocation> SpaceAllocation(const TDDiskMonInfo& info,
        const TPersistentBufferMonInfo* pb, ui64 dataChunks) {
    if (!pb || !pb->PDiskSpace || !pb->PDiskSpace->TotalChunks || !info.ChunkSize
            || pb->ChunkSize != info.ChunkSize) {
        return std::nullopt;
    }
    auto& sample = *pb->PDiskSpace;
    ui64 classified = dataChunks + info.IntegrityChunks + pb->AllocatedChunks + info.ReservedChunks;
    // Independent snapshots may disagree. Retain all known allocations.
    ui64 allocated = std::max(sample.UsedChunks, classified);
    ui64 remaining = sample.TotalChunks > allocated ? sample.TotalChunks - allocated : 0;
    ui64 available = std::min(remaining, sample.FreeChunks);
    return TSpaceAllocation{sample.TotalChunks, allocated, available, remaining - available, classified};
}

bool SpaceShare(TStringStream* out, const TDDiskMonInfo& info, const TPersistentBufferMonInfo* pb) {
    auto allocation = SpaceAllocation(info, pb, info.DataChunks);
    if (!allocation) {
        *out << "<p class=\"text-muted\">Fair share unavailable: waiting for a fresh PDisk space sample.</p>";
        return false;
    }
    auto& sample = *pb->PDiskSpace;
    auto [quota, allocated, available, shortfall, classified] = *allocation;
    ui64 scale = std::max(quota, allocated);
    struct TSegment {
        TStringBuf Key;
        TStringBuf Name;
        ui64 Chunks;
    };
    TSegment segments[] = {
        {"data", "Data chunks", info.DataChunks},
        {"integrity", "Checksums", info.IntegrityChunks},
        {"pb", "PersistentBuffer", pb->AllocatedChunks},
        {"reserve", "Empty reserve", info.ReservedChunks},
        {"other", "Other allocated", allocated - classified},
        {"available", "Unallocated share", available},
        {"shortfall", "Reserve shortfall", shortfall},
    };
    *out << "<div class=\"ddisk-space-summary\"><span>DDisk + PB fair share <strong>"
        << Capacity(sample.TotalChunks, info.ChunkSize) << "</strong></span><span>Allocated <strong>"
        << Capacity(allocated, info.ChunkSize) << " / " << Sprintf("%.1f%%", 100.0 * allocated / sample.TotalChunks)
        << "</strong></span></div>";
    NJson::TJsonValue data(NJson::JSON_MAP);
    data["title"] = "DDisk + PB space";
    data["entityLabel"] = "Resource";
    data["unit"] = "bytes";
    data["legend"] = true;
    data["capacity"] = scale * info.ChunkSize;
    data["segments"] = NJson::TJsonValue(NJson::JSON_ARRAY);
    std::array<TStringBuf, 7> colors = {"#377bba", "#9e79bd", "#5caaa5", "#d4d7dc", "#939ba5", "#f0f2f5", "#f5d6d6"};
    for (size_t i = 0; i < std::size(segments); ++i) {
        auto& segment = segments[i];
        if (!segment.Chunks && (segment.Key == "shortfall" || segment.Key == "other")) {
            continue;
        }
        NJson::TJsonValue value(NJson::JSON_MAP);
        value["key"] = TString(segment.Key);
        value["label"] = TString(segment.Name);
        value["value"] = segment.Chunks * info.ChunkSize;
        value["color"] = TString(colors[i]);
        if (segment.Key == "shortfall") {
            value["pattern"] = "striped";
        }
        data["segments"].AppendValue(std::move(value));
    }
    *out << "<div data-allocation=\"" << Html(NJson::WriteJson(data, false)) << "\"></div>";
    if (allocated > sample.TotalChunks) {
        *out << "<p class=\"text-warning\">Above fair share by "
            << Capacity(allocated - sample.TotalChunks, info.ChunkSize) << ". Bar scaled to allocated space.</p>";
    }
    return true;
}

void SpaceHistory(TStringStream* out, const TDDiskMonInfo& info);

void MemoryHistory(TStringStream* out, const TDDiskMonInfo& info);

void Space(TStringStream* out, const TDDiskMonInfo& info, const TPersistentBufferMonInfo* pb) {
    *out << "<h3>Space</h3>";
    SpaceHistory(out, info);
    SpaceShare(out, info, pb);
    *out << "<div class=\"ddisk-space-details\"><section>"
        "<div class=\"ddisk-space-title\"><h3>Allocated chunks</h3><span>Chunk size <strong>"
        << (info.ChunkSize ? Bytes(info.ChunkSize) : TString("unknown")) << "</strong></span></div>";
    Table(out, {"Resource", "Chunks", "Allocation"});
    auto row = [&](TStringBuf key, TStringBuf name, ui64 count, ui64 size) {
        *out << "<tr class=\"ddisk-space-resource ddisk-space-resource-" << key << "\">";
        Cell(out, name);
        Number(out, count);
        Cell(out, Capacity(count, size));
        *out << "</tr>";
    };
    row("data", "Data", info.DataChunks, info.ChunkSize);
    row("integrity", "Checksums", info.IntegrityChunks, info.ChunkSize);
    if (pb) {
        row("pb", "PersistentBuffer", pb->AllocatedChunks, pb->ChunkSize);
    } else {
        *out << "<tr>";
        Cell(out, "PersistentBuffer");
        Cell(out, "unknown");
        Cell(out, "unknown");
        *out << "</tr>";
    }
    row("reserve", "Empty reserve", info.ReservedChunks, info.ChunkSize);
    *out << "<tr class=\"ddisk-space-total\">";
    Cell(out, "Classified total");
    Cell(out, pb ? ToString(info.DataChunks + info.IntegrityChunks + info.ReservedChunks + pb->AllocatedChunks)
        : TString("unknown"));
    Cell(out, pb && info.ChunkSize && pb->ChunkSize
        ? Bytes((info.DataChunks + info.IntegrityChunks + info.ReservedChunks) * info.ChunkSize + pb->AllocatedChunks * pb->ChunkSize)
        : TString("unknown"));
    *out << "</tr>";
    EndTable(out);
    *out << "<div class=\"ddisk-space-processes\"><span>Allocating <strong>" << info.AllocationsInFlight
        << "</strong></span><span>Formatting <strong>" << info.FormattingChunks
        << "</strong></span><span>Releasing <strong>" << info.PendingRelease
        << "</strong></span></div></section><section>";
    MemoryHistory(out, info);
    *out << "</section></div>";
}

// Data stays in the monitoring snapshot. Shared components own only presentation.
void ChartData(TStringStream* out, const NJson::TJsonValue& data) {
    *out << "<div class=\"ddisk-metric-chart\" data-chart=\""
        << Html(NJson::WriteJson(data, false)) << "\"></div>";
}

NJson::TJsonValue Chart(TStringBuf title, TStringBuf unit, TInstant now, bool stacked = false) {
    NJson::TJsonValue data(NJson::JSON_MAP);
    data["title"] = TString(title);
    data["begin"] = (now - TDuration::Minutes(5)).MilliSeconds();
    data["end"] = now.MilliSeconds();
    data["emptyText"] = "Collecting history";
    data["settings"]["unit"] = TString(unit);
    data["settings"]["type"] = stacked ? "area" : "line";
    data["settings"]["fill"] = true;
    data["settings"]["height"] = 220;
    data["settings"]["precision"] = 2;
    data["series"] = NJson::TJsonValue(NJson::JSON_ARRAY);
    return data;
}

NJson::TJsonValue Series(TStringBuf name, TStringBuf color, bool step = false) {
    NJson::TJsonValue series(NJson::JSON_MAP);
    series["key"] = TString(name);
    series["display"] = TString(name);
    series["color"] = TString(color);
    series["step"] = step;
    series["width"] = 1.5;
    series["points"] = NJson::TJsonValue(NJson::JSON_ARRAY);
    return series;
}

void Point(NJson::TJsonValue* series, TInstant time, std::optional<double> value) {
    NJson::TJsonValue point(NJson::JSON_MAP);
    point["time"] = time.MilliSeconds();
    if (value) {
        point["value"] = *value;
        point["raw"] = ToString(*value);
    } else {
        point["value"] = NJson::TJsonValue(NJson::JSON_NULL);
        point["raw"] = NJson::TJsonValue(NJson::JSON_NULL);
    }
    (*series)["points"].AppendValue(std::move(point));
}

void SpaceHistory(TStringStream* out, const TDDiskMonInfo& info) {
    *out << "<section class=\"ddisk-space-history\"><h4>Allocated space history</h4>";
    std::map<ui64, std::array<std::optional<ui64>, 4>> samples;
    for (size_t i = 0; i < info.SpaceHistory.size(); ++i) {
        auto& history = info.SpaceHistory[i];
        if (!history.Error.empty()) {
            *out << "<p class=\"text-muted\">" << Html(history.Error) << "</p></section>";
            return;
        }
        for (auto& sample : history.Samples) {
            if (sample.Timestamp <= info.CollectedAt && info.CollectedAt - sample.Timestamp < TDuration::Minutes(5)) {
                samples[sample.Timestamp.Seconds()][i] = sample.Bytes;
            }
        }
    }
    auto data = Chart("Allocated space history", "bytes", info.CollectedAt, true);
    data["emptyText"] = "Collecting space history";
    data["tooltipTotal"] = "Allocated";
    std::array<TStringBuf, 4> colors = {"#377bba", "#9e79bd", "#5caaa5", "#d4d7dc"};
    std::array<TStringBuf, 4> names = {"Data chunks", "Checksums", "PersistentBuffer", "Empty reserve"};
    for (size_t i = 0; i < names.size(); ++i) {
        auto series = Series(names[i], colors[i], true);
        std::optional<ui64> previous;
        for (auto& [second, values] : samples) {
            if (previous && second > *previous + 1) {
                Point(&series, TInstant::Seconds(*previous + 1), {});
            }
            bool complete = std::all_of(values.begin(), values.end(), [](const auto& v) { return v.has_value(); });
            Point(&series, TInstant::Seconds(second), complete ? std::optional<double>(*values[i]) : std::nullopt);
            previous = second;
        }
        // These are one-second samples, not an indefinitely valid on-change value.
        if (previous && TInstant::Seconds(*previous + 1) < info.CollectedAt) {
            Point(&series, TInstant::Seconds(*previous + 1), {});
        }
        data["series"].AppendValue(std::move(series));
    }
    ChartData(out, data);
    *out << "</section>";
}

void MemoryChart(TStringStream* out, TStringBuf title, TStringBuf tooltipLabel, TStringBuf color,
        const TDDiskMonMemory& memory, TInstant now) {
    *out << "<section class=\"ddisk-memory-chart\"><h4>" << Html(title) << "</h4>";
    if (!memory.Error.empty()) {
        *out << "<p class=\"text-muted\">" << Html(memory.Error) << "</p></section>";
        return;
    }
    if (!memory.Samples.empty()) {
        *out << "<div class=\"ddisk-memory-values\"><span>Latest <strong>" << Bytes(memory.Samples.back().Bytes)
            << "</strong></span><span>Limit <strong>" << Bytes(memory.Limit) << "</strong></span></div>";
    }
    auto data = Chart(title, "bytes", now);
    auto series = Series(tooltipLabel, color);
    std::optional<TInstant> previous;
    for (auto& sample : memory.Samples) {
        if (sample.Timestamp < now - TDuration::Minutes(5) || sample.Timestamp > now) {
            continue;
        }
        if (previous && sample.Timestamp.Seconds() > previous->Seconds() + 1) {
            Point(&series, *previous + TDuration::Seconds(1), {});
        }
        Point(&series, sample.Timestamp, sample.Bytes);
        previous = sample.Timestamp;
    }
    data["series"].AppendValue(std::move(series));
    ChartData(out, data);
    *out << "</section>";
}

void MetricComponents(TStringStream* out) {
    static const TString charts = LoadResource("ddisk/charts.js");
    *out << "<link rel=\"stylesheet\" href=\"../../static/metric-chart/chart.css\">"
        << "<script type=\"module\">" << charts << "</script>";
}

void MemoryHistory(TStringStream* out, const TDDiskMonInfo& info) {
    *out << "<div class=\"ddisk-memory-history\">";
    MemoryChart(out, "DDisk checksum cache (estimated)", "Checksum cache", "#9e79bd", info.Memory, info.CollectedAt);
    *out << "</div>";
}

void OperationRateChart(TStringStream* out, const TDDiskMonInfo& info, EOperationScope scope, bool throughput) {
    size_t first = scope == EOperationScope::DDisk ? 0 : 3;
    size_t last = scope == EOperationScope::DDisk ? 3 : std::size(OperationSeries);
    *out << "<section><h4>" << (throughput ? "Throughput" : "Requests") << "</h4>";
    if (!info.OperationHistoryError.empty()) {
        *out << "<p class=\"text-muted\">" << Html(info.OperationHistoryError) << "</p></section>";
        return;
    }
    TString title = TString(scope == EOperationScope::DDisk ? "DDisk " : "Shared DirectIO ")
        + (throughput ? "bytes per second" : "requests per second");
    auto data = Chart(title, throughput ? "bytesPerSecond" : "iops", info.CollectedAt);
    for (size_t op = first; op < last; ++op) {
        auto series = Series(OperationSeries[op].Label, OperationSeries[op].Color);
        std::optional<TInstant> previous;
        for (auto& sample : info.RateHistory) {
            if (sample.Timestamp < info.CollectedAt - TDuration::Minutes(5) || sample.Timestamp > info.CollectedAt) {
                continue;
            }
            if (previous && sample.Timestamp.Seconds() > previous->Seconds() + 1) {
                Point(&series, *previous + TDuration::Seconds(1), {});
            }
            auto& rate = sample.Rates[op];
            Point(&series, sample.Timestamp, rate
                ? std::optional<double>(throughput ? rate->BytesPerSecond : rate->Iops) : std::nullopt);
            previous = sample.Timestamp;
        }
        data["series"].AppendValue(std::move(series));
    }
    ChartData(out, data);
    *out << "</section>";
}

void OperationHistory(TStringStream* out, const TDDiskMonInfo& info, EOperationScope scope) {
    *out << "<h3>" << (scope == EOperationScope::DDisk ? "Logical DDisk operations"
        : "Shared DirectIO counters / DDisk + PersistentBuffer")
        << "</h3><div class=\"ddisk-memory-history\">";
    OperationRateChart(out, info, scope, false);
    OperationRateChart(out, info, scope, true);
    *out << "</div>";
}

void WaitingRequests(TStringStream* out, const TDDiskMonInfo& info) {
    auto metric = [out](TStringBuf label, std::optional<ui64> value) {
        *out << "<tr>";
        Cell(out, label);
        *out << "<td>";
        if (!value) {
            *out << "<span class=\"text-muted\">unknown</span>";
        } else if (!*value) {
            *out << "<span class=\"text-muted\">0</span>";
        } else {
            *out << "<strong>" << *value << "</strong>";
        }
        *out << "</td></tr>";
    };
    *out << "<div class=\"ddisk-waiting-requests\"><h3>Requests waiting for</h3>"
        "<div class=\"ddisk-waiting-columns\"><section><table class=\"table table-condensed\"><tbody>";
    metric("DDisk initialization / recovery", info.PendingQueries);
    metric("Data chunk allocation", info.PendingAllocation);
    *out << "</tbody></table></section><section><table class=\"table table-condensed\"><tbody>";
    metric("Sync source replies", info.PendingSourceReads);
    *out << "</tbody></table></section></div></div>";
}

void TabletField(TStringStream* out, TStringBuf name, TStringBuf value) {
    *out << "<div><dt>" << Html(name) << "</dt><dd>" << Html(value) << "</dd></div>";
}

void Tablet(TStringStream* out, const TDDiskMonInfo& info,
    const TDDiskMonQuery& query) {
    ui64 tabletId = *query.TabletId;
    TString listQuery = "tab=tablets" + (query.AfterTabletId
        ? "&afterTabletId=" + ToString(*query.AfterTabletId) : TString());
    TString tabletQuery = listQuery + "&tabletId=" + ToString(tabletId);
    auto pageLink = [&query](TStringBuf target, TStringBuf label, TStringBuf fragment = {}) {
        TString url(target);
        if (query.RefreshRate) {
            url += "&refreshRate=" + ToString(query.RefreshRate);
        }
        url += fragment;
        return Link(url, label);
    };
    struct TGroup {
        const TDDiskMonConnection* Session = nullptr;
    };
    std::map<ui32, TGroup> groups;
    for (auto& session : info.Connections) {
        if (session.TabletId == tabletId) {
            groups[session.DirectBlockGroupIndex].Session = &session;
        }
    }
    *out << R"HTML(<div class="ddisk-tablet" id="ddisk-tablet-detail">)HTML";
    auto disk = std::find_if(info.Tablets.begin(), info.Tablets.end(), [tabletId](const auto& row) {
        return row.TabletId == tabletId;
    });
    static const TString tabs = LoadResource("ddisk/tablet-tabs.html");
    *out << "<p>&larr; " << pageLink(listQuery, "Tablets") << "</p><p class=\"text-muted\">DDisk "
        << Html(info.Id) << " / " << tabletId << "</p><h2>Tablet " << tabletId << "</h2><p>Node "
        << info.NodeId << " / PDisk " << info.PDiskId << " / Slot " << info.SlotId << "</p>"
        << tabs
        << "<section id=\"ddisk-overview-panel\" class=\"ddisk-tablet-panel\" role=\"tabpanel\" aria-labelledby=\"ddisk-overview-tab\">"
        "<div class=\"ddisk-tablet-grid\"><section><h3>Data</h3><dl class=\"ddisk-tablet-fields\">";
    TabletField(out, "Allocated", disk != info.Tablets.end() ? Capacity(disk->DataChunks, info.ChunkSize)
        : info.MoreTablets ? TString("unknown") : TString("0 B"));
    TabletField(out, "Mapped chunks", disk != info.Tablets.end() ? ToString(disk->DataChunks)
        : info.MoreTablets ? TString("unknown") : TString("0"));
    // Current mappings may have changed since the periodic stats snapshot.
    auto sample = std::find_if(info.TabletStats.begin(), info.TabletStats.end(), [tabletId](const auto& row) {
        return row.TabletId == tabletId;
    });
    bool haveSample = info.StatsAvailable && sample != info.TabletStats.end();
    TabletField(out, "Share of tablet space", haveSample && info.StatsChunks
        ? Sprintf("%.1f%%", 100.0 * sample->Chunks / info.StatsChunks) : TString("-"));
    *out << "</dl></section><section><h3>DDisk operations</h3>";
    if (haveSample) {
        auto& stats = *sample;
        Table(out, {"Operation", "IOPS", "Throughput"});
        constexpr TStringBuf names[] = {"Read", "Write", "Sync"};
        static_assert(std::size(names) == TabletOperationCount);
        double iops = 0, bytes = 0;
        for (size_t i = 0; i < std::size(names); ++i) {
            *out << "<tr>";
            Cell(out, names[i]);
            Cell(out, Sprintf("%.1f", stats.Rates[i].Iops));
            Cell(out, ByteRate(stats.Rates[i].BytesPerSecond));
            *out << "</tr>";
            iops += stats.Rates[i].Iops;
            bytes += stats.Rates[i].BytesPerSecond;
        }
        EndTable(out);
        *out << "<dl class=\"ddisk-tablet-fields\">";
        TabletField(out, "Share of IOPS", Sprintf("%.1f%%", info.StatsIops ? iops * 100 / info.StatsIops : 0));
        TabletField(out, "Share of throughput", Sprintf("%.1f%%", info.StatsBytesPerSecond ? bytes * 100 / info.StatsBytesPerSecond : 0));
        *out << "</dl>";
    } else {
        *out << "<p class=\"text-muted\">Tablet operation statistics unavailable.</p>";
    }
    *out << "</section></div></section><section id=\"ddisk-chunks-panel\" class=\"ddisk-tablet-panel\" role=\"tabpanel\" aria-labelledby=\"ddisk-chunks-tab\"><h3>Chunks</h3><div class=\"table-responsive\">";
    Table(out, {"Virtual chunk", "Physical chunk", "Allocated", "Checksum chunk", "Checksum slot", "Chunk pins", "Allocation pending"});
    auto chunks = info.Chunks;
    std::sort(chunks.begin(), chunks.end(), [](const auto& a, const auto& b) { return a.VChunk < b.VChunk; });
    ui32 chunkCount = 0;
    ui64 lastChunk = 0;
    bool moreChunks = info.MoreChunks;
    for (auto& chunk : chunks) {
        if (query.AfterVChunk && chunk.VChunk <= *query.AfterVChunk) {
            continue;
        }
        if (chunkCount == TDDiskMonQuery::MaxRows) {
            moreChunks = true;
            break;
        }
        ++chunkCount;
        lastChunk = chunk.VChunk;
        *out << "<tr>";
        Number(out, chunk.VChunk);
        Cell(out, chunk.PhysicalChunk ? ToString(chunk.PhysicalChunk) : TString("unmapped"));
        Cell(out, chunk.PhysicalChunk ? Capacity(1, info.ChunkSize) : TString("0 B"));
        Cell(out, chunk.IntegrityChunk ? ToString(*chunk.IntegrityChunk) : TString("none"));
        Cell(out, chunk.IntegritySlot ? ToString(*chunk.IntegritySlot) : TString("none"));
        Number(out, chunk.Pins);
        Number(out, chunk.PendingAllocation);
        *out << "</tr>";
    }
    EndTable(out);
    *out << "</div>";
    if (!chunkCount) {
        *out << "<p>No chunks in this page.</p>";
    }
    if (moreChunks && chunkCount) {
        *out << "<p>" << pageLink(tabletQuery + "&afterVChunk=" + ToString(lastChunk), "Next mappings", "#chunks") << "</p>";
    }
    *out << "</section><section id=\"ddisk-connections-panel\" class=\"ddisk-tablet-panel\" role=\"tabpanel\" aria-labelledby=\"ddisk-connections-tab\"><h3>DBG connections</h3>";
    *out << "<div class=\"table-responsive\">";
    Table(out, {"DBG index", "Node", "Generation", "Sequence", "Interconnect session"});
    for (auto& [index, group] : groups) {
        auto& session = *group.Session;
        *out << "<tr>";
        Number(out, index);
        Number(out, session.NodeId);
        Number(out, session.Generation);
        Number(out, session.Sequence);
        Cell(out, session.InterconnectSession);
        *out << "</tr>";
    }
    EndTable(out);
    *out << "</div>";
    if (groups.empty()) {
        *out << "<p>No DBG connections available.</p>";
    }
    if (info.MoreConnections) {
        *out << "<p class=\"text-muted\">Session list truncated.</p>";
    }
    static const TString script = LoadResource("ddisk/tablet.js");
    *out << "</section><script>" << script << "</script></div>";
}

TDDiskMonRate TabletRate(const TDDiskMonTabletStats& row) {
    TDDiskMonRate result;
    for (auto& rate : row.Rates) {
        result.Iops += rate.Iops;
        result.BytesPerSecond += rate.BytesPerSecond;
    }
    return result;
}

TStringBuf TabletColor(ui32 slot) {
    // Distinct palette slots, shared by all bars and the table. Later colors
    // were selected by their distance in CIELAB, rather than by a TabletId hash.
    static constexpr std::array<TStringBuf, 90> Palette = {
        "#4e79a7", "#f28e2b", "#59a14f", "#b07aa1", "#e15759", "#76b7b2",
        "#b6992d", "#9c755f", "#2626ed", "#ed26cc", "#26ed26", "#1d2587",
        "#cced26", "#970c69", "#26edbc", "#968ef6", "#dcea9a", "#a65af2",
        "#97460c", "#f68eed", "#5af280", "#762d3f", "#ed2679", "#f6c28e",
        "#2d7658", "#ed2626", "#26bced", "#8b0c97", "#70762d", "#85b526",
        "#edcc26", "#f68e9f", "#26eded", "#2668ed", "#0c970c", "#2d3976",
        "#8eb0f6", "#4a26b5", "#970c18", "#cc26ed", "#106ecb", "#6a2d76",
        "#e0896c", "#9aeac2", "#ddaba6", "#1d7e87", "#f25ab2", "#b0f68e",
        "#8a55be", "#99f25a", "#be5581", "#26b591", "#cb4f10", "#87631d",
        "#9f453c", "#970c46", "#b6be55", "#10cb7d", "#9ac8ea", "#be55b6",
        "#f2b25a", "#c2a6dd", "#b37ece", "#10cb3f", "#76452d", "#f2f25a",
        "#2647ed", "#be9255", "#7d10cb", "#ed2658", "#63871d", "#ea9ad6",
        "#ddd4a6", "#10bbcb", "#8eedf6", "#cb109c", "#7ece8b", "#2d7639",
        "#edab26", "#269aed", "#5ecb10", "#2d5e76", "#e55af2", "#d67d3d",
        "#7e84ce", "#0c978b", "#dda6c2", "#55be55", "#2691b5", "#f25a80",
    };
    return Palette.at(slot);
}

void TabletResources(TStringStream* out, const TDDiskMonInfo& info, const TPersistentBufferMonInfo* pb, const TDDiskMonQuery& query) {
    auto color = [&](ui64 id) {
        auto it = info.ParticipantSlots.find(id);
        return it == info.ParticipantSlots.end() ? TStringBuf("#d5d8de") : TabletColor(it->second);
    };
    auto percent = [](double value, double total) {
        if (total <= 0) {
            return TString("-");
        }
        double share = std::max(0.0, value / total * 100);
        return share > 0 && share < .1 ? TString("<0.1%") : Sprintf("%.1f%%", share);
    };
    ui64 dataChunks = std::max(info.StatsChunks, info.DataChunks);
    auto allocation = SpaceAllocation(info, pb, dataChunks);
    TString base = "tab=tablets";
    auto link = [&query](TStringBuf target, TStringBuf label) {
        return Link(target, label, query.RefreshRate);
    };
    *out << R"(<section class="ddisk-tablet-resources" aria-label="Tablet resource shares">)";
    auto bar = [&](TStringBuf kind, TStringBuf title, const auto& shares, double total) {
        bool space = kind == "space";
        bool iops = kind == "iops";
        auto value = [&](const auto& row) {
            auto rate = TabletRate(row);
            return space ? double(row.Chunks) * info.ChunkSize : iops ? rate.Iops : rate.BytesPerSecond;
        };
        if (space) {
            if (!allocation) {
                *out << "<div class=\"ddisk-share-head\"><strong>Space / fair share</strong></div>"
                    "<p class=\"text-muted\">Fair share unavailable: waiting for a fresh PDisk space sample.</p>";
                return;
            }
            total = allocation->Quota * info.ChunkSize;
        }
        TString formatted = space ? Bytes(ui64(total)) : iops ? Sprintf("%.1f ops/s", total) : ByteRate(total);
        *out << "<div class=\"ddisk-share-head\"><strong>" << title << "</strong>"
            << "<span class=\"ddisk-share-total\">" << formatted << "</span></div>";
        NJson::TJsonValue data(NJson::JSON_MAP);
        data["title"] = TString(title);
        data["entityLabel"] = space ? "Consumer" : "Tablet";
        data["unit"] = space ? "bytes" : iops ? "iops" : "bytesPerSecond";
        data["legend"] = false;
        data["segmentLabels"] = true;
        data["emptyText"] = space ? "No allocated data chunks" : "No I/O activity";
        data["capacity"] = space ? double(std::max(allocation->Quota, allocation->Allocated)) * info.ChunkSize : total;
        data["segments"] = NJson::TJsonValue(NJson::JSON_ARRAY);
        auto segment = [&](TStringBuf key, TStringBuf label, double amount, TStringBuf segmentColor, TString target) {
            NJson::TJsonValue item(NJson::JSON_MAP);
            item["key"] = TString(key);
            item["label"] = TString(label);
            item["value"] = amount;
            item["color"] = TString(segmentColor);
            if (!target.empty() && query.RefreshRate) {
                target += "&refreshRate=" + ToString(query.RefreshRate);
            }
            if (!target.empty()) {
                item["href"] = "?" + target;
            }
            data["segments"].AppendValue(std::move(item));
        };
        double selected = 0;
        for (auto& row : shares) {
            double amount = value(row);
            selected += amount;
            if (amount > 0 && total > 0) {
                auto id = ToString(row.TabletId);
                segment(id, id, amount, color(row.TabletId), base + "&searchTabletId=" + id);
            }
        }
        double rest = std::max(0.0, (space ? double(dataChunks) * info.ChunkSize : total) - selected);
        if (rest > total * 1e-12 && total > 0 && (space || info.StatsTablets > shares.size())) {
            ui64 otherCount = info.StatsTablets > shares.size() ? info.StatsTablets - shares.size() : 0;
            TString label = otherCount ? "Other / " + ToString(otherCount) + " tablets" : TString("Other data");
            TString target = otherCount ? base + "&other=" + TString(kind) : TString();
            auto selectedId = query.SearchTabletId ? query.SearchTabletId : query.StatsSelectedTabletId;
            if (!target.empty() && selectedId) {
                target += "&highlightTabletId=" + ToString(*selectedId);
            }
            segment("others", label, rest, "#d5d8de", target);
            data["segments"].GetArraySafe().back()["segmentLabel"] = otherCount ? "Other / " + ToString(otherCount) : TString("Other data");
        }
        if (space) {
            segment("integrity", "Checksums", info.IntegrityChunks * info.ChunkSize, "#9e79bd", {});
            segment("pb", "PersistentBuffer", pb->AllocatedChunks * info.ChunkSize, "#5caaa5", {});
            segment("reserve", "Empty reserve", info.ReservedChunks * info.ChunkSize, "#d4d7dc", {});
            if (allocation->Allocated > allocation->Classified) {
                segment("unattributed", "Other allocated", (allocation->Allocated - allocation->Classified) * info.ChunkSize, "#939ba5", {});
            }
            segment("available", "Unallocated share", allocation->Available * info.ChunkSize, "#f0f2f5", {});
            if (allocation->Shortfall) {
                segment("shortfall", "Reserve shortfall", allocation->Shortfall * info.ChunkSize, "#f5d6d6", {});
                data["segments"].GetArraySafe().back()["pattern"] = "striped";
            }
        }
        *out << "<div data-share-bar=\"" << kind << "\" data-allocation=\""
            << Html(NJson::WriteJson(data, false)) << "\"></div>";
    };
    bar("iops", "IOPS", info.StatsShares, info.StatsIops);
    bar("throughput", "Throughput", info.StatsShares, info.StatsBytesPerSecond);
    bar("space", "Space / fair share", info.StatsShares, double(info.StatsChunks));
    *out << "<form class=\"ddisk-tablet-search\" method=\"get\">"
        "<input type=\"hidden\" name=\"tab\" value=\"tablets\">";
    if (query.RefreshRate) {
        *out << "<input type=\"hidden\" name=\"refreshRate\" value=\"" << query.RefreshRate << "\">";
    }
    *out << "<input class=\"form-control\" type=\"text\" inputmode=\"numeric\" pattern=\"[0-9]*\" name=\"searchTabletId\""
        " aria-label=\"Search Tablet ID across this DDisk\" placeholder=\"Tablet ID\" value=\""
        << (query.SearchTabletId ? ToString(*query.SearchTabletId) : TString())
        << "\"><button class=\"btn btn-default\" type=\"submit\">Search</button>";
    if (query.SearchTabletId || !query.StatsOther.empty() || query.AfterTabletId) {
        *out << link(base, "All tablets");
    }
    *out << "<span class=\"text-muted\">" << info.StatsFilteredTablets << " tablets / 100 per page</span></form>";
    if (!query.StatsOther.empty() && !query.SearchTabletId) {
        *out << "<p>Other / " << (query.StatsOther == "space" ? "Allocated space" : query.StatsOther == "iops" ? "IOPS" : "Throughput") << "</p>";
    }
    static const TString columns = LoadResource("ddisk/tablet-columns.html");
    *out << "<div class=\"table-responsive\"><table class=\"table table-condensed tablet-stats\">"
        << columns << "<tbody>";
    for (auto& row : info.TabletStats) {
        auto rate = TabletRate(row);
        *out << "<tr data-tablet-row=\"" << row.TabletId << "\" data-tablet-id=\"" << row.TabletId << "\"><td>";
        Swatch(out, "ddisk-share-swatch", color(row.TabletId));
        *out << link("tab=tablets&tabletId=" + ToString(row.TabletId), ToString(row.TabletId)) << "</td>";
        Cell(out, GroupDigits(Sprintf("%.1f", rate.Iops)) + " (" + percent(rate.Iops, info.StatsIops) + ")");
        Cell(out, ByteRate(rate.BytesPerSecond) + " (" + percent(rate.BytesPerSecond, info.StatsBytesPerSecond) + ")");
        Cell(out, GroupDigits(ToString(row.Chunks)) + " (" + Bytes(row.Chunks * info.ChunkSize) + ")");
        Cell(out, allocation ? percent(double(row.Chunks), double(allocation->Quota)) : TString("-"));
        *out << "</tr>";
    }
    if (info.TabletStats.empty()) {
        *out << "<tr><td colspan=\"5\">" << (query.SearchTabletId ? "No data for this tablet on this DDisk" : "No tablets in this page") << "</td></tr>";
    }
    *out << "</tbody></table></div><div class=\"ddisk-tablet-pages\">";
    TString pageBase = base;
    if (query.StatsSelectedTabletId) {
        pageBase += "&highlightTabletId=" + ToString(*query.StatsSelectedTabletId);
    }
    if (!query.StatsOther.empty()) {
        pageBase += "&other=" + query.StatsOther;
    }
    if (query.AfterTabletId) {
        *out << link(pageBase, "First page");
    }
    if (info.StatsNextTabletId) {
        *out << link(pageBase + "&afterTabletId=" + ToString(*info.StatsNextTabletId), "Next tablets");
    }
    *out << "</div></section>";
}

void TopTablets(TStringStream* out, const TDDiskMonInfo& info, const TDDiskMonQuery& query) {
    *out << "<div class=\"ddisk-operation-heading\"><h3>Top 10 tablets</h3><div>";
    for (auto& [key, title] : std::initializer_list<std::pair<TStringBuf, TStringBuf>>{
            {"iops", "IOPS"}, {"throughput", "Throughput"}, {"chunks", "Space"}}) {
        *out << "<a class=\"btn btn-default" << (query.StatsSort == key ? " active" : "")
            << "\" href=\"?tab=overview&amp;sort=" << key;
        if (query.RefreshRate) {
            *out << "&amp;refreshRate=" << query.RefreshRate;
        }
        *out << "\">" << title << "</a> ";
    }
    *out << "</div></div><div class=\"ddisk-operation-rates table-responsive\">";
    Table(out, {"Tablet", "IOPS", "Throughput", "Allocated space"});
    for (auto& row : info.TabletStats) {
        auto rate = TabletRate(row);
        *out << "<tr><td><a href=\"?tab=tablets&amp;tabletId=" << row.TabletId << "\">" << row.TabletId << "</a></td>";
        Cell(out, Sprintf("%.1f", rate.Iops));
        Cell(out, ByteRate(rate.BytesPerSecond));
        Cell(out, Bytes(row.Chunks * info.ChunkSize));
        *out << "</tr>";
    }
    if (info.TabletStats.empty()) {
        *out << "<tr><td colspan=\"4\">" << (info.StatsAvailable ? "No tablets" : "Tablet statistics unavailable") << "</td></tr>";
    }
    EndTable(out);
    *out << "</div>";
}

void Tablets(TStringStream* out, const TDDiskMonInfo& info, const TDDiskMonQuery& query) {
    auto pageLink = [&query](TStringBuf target, TStringBuf label) {
        return Link(target, label, query.RefreshRate);
    };
    struct TRow {
        const TDDiskMonTablet* Disk = nullptr;
    };
    std::map<ui64, TRow> rows;
    for (auto& t : info.Tablets) {
        if (!query.AfterTabletId || t.TabletId > *query.AfterTabletId) {
            rows[t.TabletId].Disk = &t;
        }
    }
    *out << "<h3>Tablets</h3>";
    Table(out, {"Tablet ID", "Mapped chunks", "Data allocation"});
    ui32 shown = 0;
    ui64 last = 0;
    for (auto& [id, row] : rows) {
        if (shown == TDDiskMonQuery::MaxRows) {
            break;
        }
        ++shown;
        last = id;
        TString target = "tab=tablets&tabletId=" + ToString(id);
        if (query.AfterTabletId) {
            target += "&afterTabletId=" + ToString(*query.AfterTabletId);
        }
        *out << "<tr><td>" << pageLink(target, ToString(id)) << "</td>";
        // A missing entry in a truncated component page is unknown, not necessarily zero.
        if (row.Disk) {
            Number(out, row.Disk->DataChunks);
            Cell(out, Capacity(row.Disk->DataChunks, info.ChunkSize));
        } else {
            Cell(out, info.MoreTablets ? "unknown" : "0");
            Cell(out, info.MoreTablets ? "unknown" : "0 B");
        }
        *out << "</tr>";
    }
    EndTable(out);
    if (!shown) {
        *out << "<p>No tablets in this page.</p>";
    }
    bool more = rows.size() > shown || info.MoreTablets;
    if (shown && more) {
        *out << "<p>" << pageLink("tab=tablets&afterTabletId=" + ToString(last), "Next tablets") << "</p>";
    }
    *out << "<p class=\"text-muted\">Shown " << shown << " tablets; at most " << TDDiskMonQuery::MaxRows << " per page.</p>";
}

} // namespace

TString RenderDDiskMonPage(const TDDiskMonInfo& info, const TPersistentBufferMonInfo* pb,
    const TDDiskMonQuery& query, TStringBuf pbError) {
    TStringStream out;
    auto pageLink = [&query](TStringBuf target, TStringBuf label) {
        return Link(target, label, query.RefreshRate);
    };
    static const TString styles = LoadResource("ddisk/ddisk.css");
    out << "<style>" << styles << "</style>";
    if (query.RefreshRate) {
        static const TString refresh = LoadResource("ddisk/refresh.js");
        ui64 timeout = std::min<ui64>(ui64(query.RefreshRate) * 1000, 2147483647);
        out << "<script data-refresh-ms=\"" << timeout << "\">" << refresh << "</script>";
    }
    if (query.TabletId) {
        Tablet(&out, info, query);
        return out.Str();
    }
    TString tab = query.Tab == "analytics" ? "tablets" : query.Tab == "tablets" || query.Tab == "space" || query.Tab == "operations" || query.Tab == "diagnostics" ? query.Tab : "overview";
    out << "<p>Node " << info.NodeId << " / PDisk " << info.PDiskId << " / Slot " << info.SlotId << "</p><ul class=\"nav nav-tabs\">";
    for (auto& [key, title] : std::initializer_list<std::pair<TStringBuf, TStringBuf>>{{"overview", "Overview"}, {"tablets", "Tablets"}, {"space", "Space"}, {"operations", "Operations"}, {"diagnostics", "Diagnostics"}}) {
        out << "<li" << (tab == key ? " class=\"active\"" : "") << ">" << pageLink("tab=" + TString(key), title) << "</li>";
    }
    out << "</ul>";
    if (!pb && (tab == "overview" || tab == "space" || (tab == "tablets" && !pbError.empty()))) {
        out << "<p class=\"text-warning\">Shared space unavailable: " << Html(pbError.empty() ? TStringBuf("unknown") : pbError) << "</p>";
    }
    if (tab == "overview") {
        out << "<div class=\"ddisk-status\">"
            "<span class=\"ddisk-status-item\">DDisk " << StateBadge(info.State) << "</span>"
            "<span class=\"ddisk-status-item\">Backend <span class=\"ddisk-backend\">" << Html(info.Backend) << "</span></span>"
            "<span class=\"ddisk-status-item ddisk-uptime\">Uptime <span class=\"ddisk-uptime-value\">"
            << Uptime(info) << "</span></span></div>";
        if (!info.BrokenReason.empty()) {
            out << "<p class=\"text-danger\">DDisk: " << Html(info.BrokenReason) << "</p>";
        }
        if (info.PendingQueries || info.IoStalled) {
            out << "<p>Pending queries: " << info.PendingQueries << " / DDisk I/O stalled: "
                << (info.IoStalled ? "true" : "false") << "</p>";
        }
        out << "<div class=\"row\"><div class=\"col-md-6\"><h3>Space</h3>";
        if (!SpaceShare(&out, info, pb)) {
            out << "<table class=\"table table-condensed\"><tbody>";
            Field(&out, "Data mapped chunks", Capacity(info.DataChunks, info.ChunkSize));
            Field(&out, "Integrity", Capacity(info.IntegrityChunks, info.ChunkSize));
            Field(&out, "PersistentBuffer", pb ? Capacity(pb->AllocatedChunks, pb->ChunkSize) : TString("unknown"));
            Field(&out, "Free DDisk reserve", Capacity(info.ReservedChunks, info.ChunkSize));
            out << "</tbody></table>";
        }
        out << "</div><div class=\"col-md-6\"><div class=\"ddisk-operation-heading\"><h3>DDisk operations</h3><span>"
            << (info.RateWindowSeconds ? Sprintf("%.1fs average", *info.RateWindowSeconds) : TString("Collecting rates"))
            << "</span></div><div class=\"ddisk-operation-rates\">";
        Table(&out, {"Operation", "IOPS", "Throughput"});
        for (TStringBuf name : {TStringBuf("Read"), TStringBuf("Write"), TStringBuf("Sync")}) {
            auto it = std::find_if(info.Operations.begin(), info.Operations.end(), [name](const auto& op) {
                return op.Name == name;
            });
            out << "<tr>";
            Cell(&out, name);
            Cell(&out, it != info.Operations.end() && it->Rate ? Sprintf("%.1f", it->Rate->Iops) : TString("unknown"));
            Cell(&out, it != info.Operations.end() && it->Rate ? ByteRate(it->Rate->BytesPerSecond) : TString("unknown"));
            out << "</tr>";
        }
        EndTable(&out);
        out << "</div></div></div>";
        TopTablets(&out, info, query);
    } else if (tab == "tablets") {
        if (info.StatsAvailable) {
            TabletResources(&out, info, pb, query);
        } else if (!info.StatsError.empty()) {
            out << "<p class=\"text-warning\">" << Html(info.StatsError) << "</p>";
        } else {
            Tablets(&out, info, query);
        }
    } else if (tab == "space") {
        Space(&out, info, pb);
    } else if (tab == "operations") {
        OperationHistory(&out, info, EOperationScope::DDisk);
        Operations(&out, {}, info.Operations, EOperationScope::DDisk, true);
        OperationHistory(&out, info, EOperationScope::DirectIo);
        Operations(&out, {}, info.DirectIo, EOperationScope::DirectIo, true);
        WaitingRequests(&out, info);
    } else {
        Diagnostics(&out, info);
    }
    MetricComponents(&out);
    return out.Str();
}
} // namespace NKikimr::NDDisk
