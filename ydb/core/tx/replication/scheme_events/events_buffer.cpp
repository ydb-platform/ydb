#include "events_buffer.h"

#include <utility>

namespace NKikimr::NReplication::NSchemeEvents {

void TEventsBuffer::RegisterEvent(TEvent event) {
    Events.push_back(std::move(event));
}

TVector<TEventsBuffer::TEvent> TEventsBuffer::ExtractEvents() {
    return std::exchange(Events, {});
}

}
