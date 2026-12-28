#pragma once

#include <ydb/library/actors/core/event.h>

#include <memory>

namespace NYdb::NBS::NIcV2::NTests {

////////////////////////////////////////////////////////////////////////////////

// Serialize before passing the event to code that handles received events.
void PreserializeEvent(std::unique_ptr<NActors::IEventHandle>& handle);

}   // namespace NYdb::NBS::NIcV2::NTests
