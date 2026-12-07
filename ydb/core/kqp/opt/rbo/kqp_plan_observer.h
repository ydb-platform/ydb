#pragma once

#include <util/generic/strbuf.h>

namespace NKikimrKqpRbo {
class TPlanRoot;
}

namespace NKikimr::NKqp {

// Optional, query-local instrumentation of SerializePlanRoot at the cache
// checkpoint. Callbacks are synchronous; implementations must copy the proto
// rather than retain its address. No callback on a cache hit or fallback before
// the checkpoint; consumers must account for missing captures.
class IRBOPlanObserver {
public:
    virtual ~IRBOPlanObserver() = default;
    virtual void OnPlanSerialized(const NKikimrKqpRbo::TPlanRoot& plan) noexcept = 0;
    virtual void OnPlanSerializationFailed(TStringBuf error) noexcept = 0;
};

} // namespace NKikimr::NKqp
