#pragma once

#include <util/datetime/base.h>
#include <util/generic/vector.h>

#include <initializer_list>
#include <optional>

namespace NKikimr::NKqp {

template <typename TTask>
class TCompileScheduler {
public:
    class IQueue {
    public:
        virtual ~IQueue() = default;
        virtual size_t ActiveCount() const = 0;
        virtual std::optional<TTask> Dequeue(TInstant now) = 0;
    };

    struct TEntry {
        size_t Slots;
        IQueue* Queue;

        bool HasSlot() const {
            return Queue->ActiveCount() < Slots;
        }
    };

    // Registration order defines priority. Queues keep their running workers on reconfiguration.
    void Configure(size_t maxActive, std::initializer_list<TEntry> queues) {
        MaxActive = maxActive;
        Queues.assign(queues.begin(), queues.end());
    }

    bool HasSlot(const IQueue& queue) const {
        for (const auto& entry : Queues) {
            if (entry.Queue == &queue) {
                return entry.HasSlot() && HasGlobalSlot();
            }
        }
        return false;
    }

    std::optional<TTask> Dequeue(TInstant now) {
        if (!HasGlobalSlot()) {
            return {};
        }
        for (const auto& entry : Queues) {
            if (!entry.HasSlot()) {
                continue;
            }
            if (auto task = entry.Queue->Dequeue(now)) {
                return task;
            }
        }
        return {};
    }

private:
    bool HasGlobalSlot() const {
        size_t active = 0;
        for (const auto& entry : Queues) {
            active += entry.Queue->ActiveCount();
        }
        return active < MaxActive;
    }

    size_t MaxActive = 0;
    TVector<TEntry> Queues;
};

} // namespace NKikimr::NKqp
