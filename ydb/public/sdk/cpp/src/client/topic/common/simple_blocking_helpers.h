#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_events.h>

#include <atomic>
#include <cstddef>
#include <optional>
#include <type_traits>

namespace NYdb::inline Dev::NTopic::NDetail {

// Common helper for blocking write sessions to wait for a continuation token.
// Used by both TSimpleBlockingWriteSession and TSimpleBlockingFederatedWriteSession.
template <typename TWriter, typename TOnWait = std::nullptr_t>
std::optional<TContinuationToken> WaitForToken(
    TWriter& writer,
    std::atomic_bool& closed,
    const TDuration& timeout,
    TOnWait onWait = nullptr
) {
    TInstant startTime = TInstant::Now();
    TDuration remainingTime = timeout;

    std::optional<TContinuationToken> token;

    do {
        const auto pendingEvent = writer.WaitEvent();
        if constexpr (!std::is_same_v<TOnWait, std::nullptr_t>) {
            if (remainingTime > TDuration::Zero() && !pendingEvent.IsReady()) {
                onWait();
            }
        }
        pendingEvent.Wait(remainingTime);

        for (auto event : writer.GetEvents(false, std::nullopt)) {
            if (auto* readyEvent = std::get_if<TWriteSessionEvent::TReadyToAcceptEvent>(&event)) {
                Y_ABORT_UNLESS(!token.has_value());
                token = std::move(readyEvent->ContinuationToken);
            } else if (std::get_if<TWriteSessionEvent::TAcksEvent>(&event)) {
                // discard (maybe log?)
            } else if (std::get_if<TSessionClosedEvent>(&event)) {
                closed.store(true);
                return std::nullopt;
            }
        }

        if (token.has_value()) {
            return token;
        }

        remainingTime = timeout - (TInstant::Now() - startTime);
    } while (!closed.load() && remainingTime > TDuration::Zero());

    return std::nullopt;
}

}  // namespace NYdb::NTopic::NDetail
