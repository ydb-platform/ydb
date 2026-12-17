#include "events.h"

#include <util/string/builder.h>

namespace NKikimr::NSchemeObjectEvents {

TEvSchemeObjectEvents::TEvBuildEventResult::TEvBuildEventResult(ui64 seqNo, TBuildResult result)
    : SeqNo(seqNo)
    , Result(std::move(result))
{
}

TString TEvSchemeObjectEvents::TEvBuildEventResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " { SeqNo: " << SeqNo
        << " Result: " << FormatBuildResult(Result) << " }";
}

TEvSchemeObjectEvents::TEvEnqueue::TEvEnqueue(ui64 seqNo, NKikimrSchemeObjectEvents::TEvent event)
    : SeqNo(seqNo)
    , Event(std::move(event))
{
}

TString TEvSchemeObjectEvents::TEvEnqueue::ToString() const {
    return TStringBuilder() << ToStringHeader() << " { SeqNo: " << SeqNo
        << " EventId: " << Event.GetEventId()
        << " EventType: " << NKikimrSchemeObjectEvents::EEventType_Name(Event.GetEventType()) << " }";
}

TEvSchemeObjectEvents::TEvDelivered::TEvDelivered(ui64 seqNo)
    : SeqNo(seqNo)
{
}

TString TEvSchemeObjectEvents::TEvDelivered::ToString() const {
    return TStringBuilder() << ToStringHeader() << " { SeqNo: " << SeqNo << " }";
}

}
