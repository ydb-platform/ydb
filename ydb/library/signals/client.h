#pragma once
#include <ydb/library/accessor/accessor.h>
#include <util/datetime/base.h>
#include <util/system/types.h>
#include <util/generic/noncopyable.h>
#include <list>
#include <memory>
#include <atomic>
#include <optional>

namespace NKikimr::NColumnShard {
class TValueAggregationAgent;

class TValueAggregationClient: TNonCopyable {
private:
    std::atomic<i64> Value{0};
    const std::shared_ptr<std::atomic<bool>> Written;
    std::optional<TInstant> DeadlineActuality;

    void MarkWritten() {
        if (Written && !Written->load(std::memory_order_relaxed)) {
            Written->store(true, std::memory_order_release);
        }
    }

public:
    TValueAggregationClient() = default;

    explicit TValueAggregationClient(std::shared_ptr<std::atomic<bool>> written)
        : Written(std::move(written)) {
    }

    std::optional<i64> GetValue(const TInstant reqInstant) const {
        if (!DeadlineActuality || *DeadlineActuality > reqInstant) {
            return Value;
        } else {
            return {};
        }
    }

    i64 GetValueSimple() const {
        return Value;
    }

    void SetValue(const i64 value, const std::optional<TInstant> d = {}) {
        Value = value;
        if (d) {
            DeadlineActuality = d;
        }
        MarkWritten();
    }

    void Add(const i64 v) {
        Value += v;
        MarkWritten();
    }
    void Remove(const i64 v) {
        Value -= v;
        MarkWritten();
    }
};

}
