#pragma once

#include <memory>

namespace NKikimr::NResourceBroker {

struct TEvResourceBroker;

// The last copy releases the broker task. Share it with owners of resources
// charged to the task, including events that can outlive the submitting actor.
// Broker-owned cookies are incompatible with this reservation.
class TResourceReservation {
public:
    TResourceReservation() = default;

    explicit operator bool() const noexcept {
        return bool(State);
    }

    // Call on successful completion, after the broker has granted the task.
    // Resources remain reserved until the last owner releases its copy.
    void MarkSuccessful() noexcept;

    // Call after the broker rejects the submission.
    void Disarm() noexcept;

private:
    friend struct TEvResourceBroker;

    struct TState;
    std::shared_ptr<TState> State;
};

} // namespace NKikimr::NResourceBroker
