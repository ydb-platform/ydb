#pragma once
#include "defs.h"
#include "immediate_control_board_control.h"

namespace NKikimr {

/**
 * Getting and setting the value of a control (operator i64, operator=) is thread safe: TControl is atomic.
 *
 * The wrapper itself is not. RegisterSharedControl() replaces the TIntrusivePtr inside the wrapper, so a wrapper
 * must not be registered from several threads concurrently, nor read on one thread while another registers it.
 * Keep a wrapper in the object that registers it (usually an actor, registering on its own thread) and give
 * other threads their own copies made after registration. Do not register static or global wrappers that more
 * than one thread can reach.
 */
class TControlWrapper {
    TIntrusivePtr<TControl> Control;
    friend class TControlBoard;
    friend class TDynamicControlBoard;

public:
    explicit TControlWrapper(TIntrusivePtr<TControl> control)
        : Control(std::move(control))
    {}

    TControlWrapper(TAtomicBase defaultValue = 0)
        : Control(new TControl(defaultValue, Min<TAtomicBase>(), Max<TAtomicBase>()))
    {}

    TControlWrapper(TAtomicBase defaultValue, TAtomicBase lowerBound, TAtomicBase upperBound)
        : Control(new TControl(defaultValue, lowerBound, upperBound))
    {}

    operator i64() const {
        return Control->Get();
    }

    bool IsDefault() const {
        return Control->IsDefault();
    }

    TAtomicBase GetDefault() const {
        return Control->GetDefault();
    }

    // Restore the current default in the shared control.
    void RestoreDefault() {
        Control->RestoreDefault();
    }

    i64 operator=(i64 value) {
        Control->Set(value);
        return value;
    }

    bool IsTheSame(TControlWrapper another) {
        return Control == another.Control;
    }

    /**
     * Resets an existing control to different values.
     *
     * WARNING: this method is not thread safe and may only be used during initialization.
     */
    void Reset(TAtomicBase defaultValue, TAtomicBase lowerBound, TAtomicBase upperBound) {
        Control->Reset(defaultValue, lowerBound, upperBound);
    }
};

// WARNING: not thread safe
class TMemorizableControlWrapper {
    static constexpr i32 RequestCountWithRelevantValue = 1024;
    static constexpr TDuration TimeDurationWithRelevantValue = TDuration::Seconds(15);
    TControlWrapper Control;
    TInstant CheckingRelevantDeadline;
    i32 CheckingCounter = 0;
    i64 CurrentValue = 0;

public:
    TMemorizableControlWrapper(const TControlWrapper &control)
        : Control(control)
        , CurrentValue(Control)
    {
    }

    void ResetControl(const TControlWrapper &control) {
        Control = control;
        CurrentValue = control;
    }

    i64 Update(TInstant now) {
        CheckingCounter--;
        if (now > CheckingRelevantDeadline || CheckingCounter <= 0) {
            CurrentValue = Control;
            CheckingRelevantDeadline = now + TimeDurationWithRelevantValue;
            CheckingCounter = RequestCountWithRelevantValue;
        }
        return CurrentValue;
    }

    operator i64() const {
        return CurrentValue;
    }
};

}
