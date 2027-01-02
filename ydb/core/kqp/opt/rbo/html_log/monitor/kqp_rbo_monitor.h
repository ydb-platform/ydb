#pragma once

#include "../kqp_rbo_trace_request.h"

#include <ydb/core/base/auth.h>
#include <ydb/library/actors/core/events.h>
#include <util/datetime/base.h>
#include <util/generic/deque.h>
#include <util/generic/string.h>

#include <memory>
#include <mutex>
#include <string_view>

namespace NActors::NMon {
    struct TEvHttpInfoRes;
}

namespace NKikimr::NKqp::NRboMonitor {

// The usual admin check treats an empty allowlist as open. On secured
// clusters require an actual administrator list before exposing raw SQL.
template<class TToken>
bool Allowed(const TAppData* app, const TToken& token) {
    return (!app->EnforceUserTokenRequirement || !app->AdministrationAllowedSIDs.empty()) &&
        IsAdministrator(app, token);
}

// A local event between the compiler and KQP Node on the same actor system.
// Only compressed data records cross the mailbox. Attach the viewer on GET.
struct TEvCapture : NActors::TEventLocal<TEvCapture, EventSpaceBegin(NActors::TEvents::ES_PRIVATE) + 381> {
    TString Records;
    bool Success = false;
    bool Truncated = false;
};

// Shared by the owning compilation and its possibly late observer callbacks.
class TCapture {
public:
    static constexpr size_t MaxBytes = 8 * 1024 * 1024;

    bool Append(optimizer_trace::TraceEvent event, std::string_view block = {});
    THolder<TEvCapture> Take(bool success);

private:
    std::mutex Lock;
    THolder<TEvCapture> Data = MakeHolder<TEvCapture>();
    size_t DocumentStart = TString::npos;
    size_t LastTile = 0;
    void ClosePartial();
};

class TCompileCapture {
public:
    static constexpr TStringBuf Marker = "/* rbo-trace */";
    static constexpr TStringBuf TypeMarker = "/* rbo-trace types */";

    std::shared_ptr<const TRboTraceRequest> Start(const TAppData* app, const NACLib::TUserToken* token,
        TStringBuf query, TRboTraceRequest request = TRboTraceRequest::FromEnvironment());
    THolder<TEvCapture> Finish(bool success);

private:
    std::shared_ptr<TCapture> Preview;
};

// All calls are serialized by the KQP Node actor.
class TArchive {
public:
    static constexpr size_t MaxCaptures = 4;
    void Add(THolder<TEvCapture> capture, TInstant now);
    void Expire(TInstant now);
    TString Page(TStringBuf id, TInstant now);
    THolder<NActors::NMon::TEvHttpInfoRes> Respond(TStringBuf id, TInstant now, bool allowed);
private:
    struct TEntry {
        TString Id;
        TInstant Created;
        THolder<TEvCapture> Data;
    };
    TDeque<TEntry> Entries;
};

} // namespace NKikimr::NKqp::NRboMonitor
