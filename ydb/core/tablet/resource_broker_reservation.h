#pragma once

#include <memory>

namespace NKikimr::NResourceBroker {

struct TEvResourceBroker;

// The last copy finishes the broker task. Share it with owners of work or memory
// charged to that task, including events that can outlive the submitting actor.
class TResourceReservation {
public:
    TResourceReservation() = default;

    explicit operator bool() const noexcept {
        return bool(State);
    }

    // Call after the broker rejects the submission.
    void Disarm() noexcept;

private:
    friend struct TEvResourceBroker;

    struct TState;
    std::shared_ptr<TState> State;
};

} // namespace NKikimr::NResourceBroker
