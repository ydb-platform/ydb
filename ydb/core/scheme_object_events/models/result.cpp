#include "result.h"

#include <util/string/builder.h>

namespace NKikimr::NSchemeObjectEvents {

TString FormatBuildResult(const TBuildResult& result) {
    if (const auto* event = std::get_if<NKikimrSchemeObjectEvents::TEvent>(&result)) {
        return TStringBuilder() << "Event(id=" << event->GetEventId()
            << ", type=" << NKikimrSchemeObjectEvents::EEventType_Name(event->GetEventType())
            << ", path=" << event->GetEntity().GetPath() << ")";
    }
    if (const auto* skip = std::get_if<TSkip>(&result)) {
        return TStringBuilder() << "Skip(" << skip->Reason << ")";
    }
    if (const auto* timeout = std::get_if<TTimeout>(&result)) {
        return TStringBuilder() << "Timeout(" << timeout->Reason << ")";
    }
    const auto& error = std::get<TError>(result);
    return TStringBuilder() << "Error(retriable=" << error.Retriable << ", reason=" << error.Reason << ")";
}

}
