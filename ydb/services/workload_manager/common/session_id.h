#pragma once

#include <util/datetime/base.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/string/builder.h>

#include <atomic>

namespace NKikimr::NWorkloadManager {

/// Creates a WLM session ID for requests without a KQP session.
inline TString CreateSessionId(TStringBuf kind) {
    // Leased pool records can outlive the process that allocated their IDs.
    static const ui64 processEpoch = TInstant::Now().MicroSeconds();
    static std::atomic<ui64> sequence{ 0 };
    return TStringBuilder() << kind << '/' << processEpoch << '/' << sequence.fetch_add(1, std::memory_order_relaxed);
}

}   // namespace NKikimr::NWorkloadManager
