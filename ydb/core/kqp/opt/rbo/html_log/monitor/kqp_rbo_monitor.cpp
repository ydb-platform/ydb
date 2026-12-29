#include "kqp_rbo_monitor.h"

#include "../cpp/optimizer_trace_output.h"

#include <ydb/library/actors/core/mon.h>
#include <util/generic/guid.h>
#include <util/string/builder.h>
#include <util/system/env.h>

namespace NKikimr::NKqp::NRboMonitor {

TDestination TDestination::FromEnvironment() {
    TDestination output{.File = GetEnv("NEW_RBO_LOG")};
    if (!output.File.empty()) output.ForceTypes = GetEnv("NEW_RBO_LOG_TYPES") == "1";
    return output;
}

TCapture::TCapture(NWilson::TTraceId root, NActors::TActorSystem* system, TString query, TDestination destination)
    : TCompileTrace(std::move(root), system)
    , Query(std::move(query))
    , Destination(std::move(destination))
{
    if (Destination.Preview) Data = MakeHolder<TEvCapture>();
}

namespace {
constexpr TStringBuf OpenTag = "<template class=\"rbo-query\"";
constexpr TStringBuf Partial = " data-incomplete";
constexpr TStringBuf CloseTag = "</template>\n";
}

// An interrupted compile or a full monitor may leave a trace declaration,
// a stage header or even a complete record beyond the last committed tile.
// Publish only the same prefix a reader could recover from the file.
void TCapture::ClosePartial() {
    if (DocumentStart == TString::npos) return;
    auto& records = Data->Records;
    records.resize(LastTile);
    if (LastTile > DocumentStart) {
        records.insert(DocumentStart + OpenTag.size(), Partial.data(), Partial.size());
        records += CloseTag;
    }
    DocumentStart = TString::npos;
}

bool TCapture::Append(optimizer_trace::TraceEvent event, std::string_view block) {
    using optimizer_trace::TraceEvent;
    std::lock_guard guard(Lock);
    if (!Data || Data->Truncated) return false;
    auto& records = Data->Records;
    constexpr auto reserve = Partial.size() + CloseTag.size();
    switch (event) {
        case TraceEvent::Begin:
            ClosePartial();
            if (OpenTag.size() + 2 + reserve > MaxBytes - records.size()) break;
            DocumentStart = LastTile = records.size();
            records += OpenTag;
            records += ">\n";
            return true;
        case TraceEvent::Record:
            if (block.size() + reserve > MaxBytes - records.size()) break;
            records.append(block.data(), block.size());
            return true;
        case TraceEvent::Checkpoint:
            LastTile = records.size();
            return true;
        case TraceEvent::Complete:
            records += CloseTag;
            DocumentStart = TString::npos;
            return true;
    }
    Data->Truncated = true;
    return false;
}

THolder<TEvCapture> TCapture::Take(bool success) {
    std::lock_guard guard(Lock);
    if (!Data) return {};
    ClosePartial();
    auto data = std::move(Data);
    if (data->Records.empty()) return {};
    data->Success = success;
    return data;
}

void TArchive::Expire(TInstant now) {
    while (!Entries.empty() && Entries.back().Created + TDuration::Minutes(5) <= now) Entries.pop_back();
}

void TArchive::Add(THolder<TEvCapture> data, TInstant now) {
    Expire(now);
    if (Entries.size() >= MaxCaptures) Entries.pop_back();
    Entries.push_front({CreateGuidAsString(), now, std::move(data)});
}

TString TArchive::Page(TStringBuf id, TInstant now) {
    Expire(now);
    if (id.empty()) {
        // Never put query text, database names or user-supplied values in the index.
        TStringBuilder page;
        page << "<h3>RBO traces</h3><p>Start a query with <code>" << TCapture::Marker
             << "</code> and compile it with the new RBO on this node. Refresh this page after compilation.</p>"
             << "<p>Use <code>" << TCapture::TypeMarker
             << "</code> to request type annotation on intermediate plans. This adds compilation work.</p>"
             << "<p>Explicit captures include SQL and plans. Administrators can view the last four for five minutes. "
             << "Cache hits and sensitive statements are skipped.</p><ul>";
        for (const auto& entry : Entries) {
            const TString url = TStringBuilder() << "?view=rbo&amp;capture=" << entry.Id;
            page << "<li><a href=\"" << url << "\">" << entry.Created.ToString()
                 << "</a> &nbsp; " << (entry.Data->Success ? "Compiled" : "Interrupted")
                 << (entry.Data->Truncated ? " (8 MiB limit)" : "")
                 << " &nbsp; <a href=\"" << url << "\" download=\"rbo-" << entry.Id
                 << ".html\">Save HTML</a></li>";
        }
        page << "</ul>";
        return page;
    }
    for (const auto& entry : Entries) {
        if (entry.Id != id) continue;
        TString body;
        const auto result = optimizer_trace::StreamWriter::writeViewerShell([&body](std::string_view chunk) {
            body.append(chunk.data(), chunk.size());
            return true;
        });
        if (!result) return {};
        body += entry.Data->Records;
        body += "</body></html>\n";
        return body;
    }
    return {};
}

THolder<NActors::NMon::TEvHttpInfoRes> TArchive::Respond(TStringBuf id, TInstant now, bool allowed) {
    using namespace NActors;
    const auto body = allowed ? Page(id, now) : TString{};
    if (allowed && id.empty()) {
        return MakeHolder<NMon::TEvHttpInfoRes>(body);
    }
    // Serve the viewer in its own opaque document, outside the
    // monitoring page. No script requests or access to the parent.
    TStringBuilder response;
    response << "HTTP/1.1 " << (!allowed ? "403 Forbidden" : body.empty() ? "404 Not Found" : "200 OK") << "\r\n"
             << "Content-Type: text/html; charset=utf-8\r\nCache-Control: no-store\r\n"
             << "X-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\n"
             << "Content-Security-Policy: sandbox allow-scripts; default-src 'none'; script-src 'unsafe-inline' 'wasm-unsafe-eval'; "
                "style-src 'unsafe-inline'; font-src data:; img-src data: blob:; worker-src blob:; base-uri 'none'\r\n"
             << "Content-Length: " << body.size() << "\r\n\r\n" << body;
    return MakeHolder<NMon::TEvHttpInfoRes>(response, 0, NMon::IEvHttpInfoRes::EContentType::Custom);
}

} // namespace NKikimr::NKqp::NRboMonitor
