#pragma once
#include "defs.h"

#include <util/generic/ptr.h>

#include <atomic>

namespace NKikimr {
    namespace NBackpressure {
        class TFlowRecord : public TThrRefBase {
        protected:
            TAtomic PredictedDelayNs = 0;

        public:
            // The proxy's live on-disk cutoff for this VDisk. Zero keeps legacy readiness-only feedback.
            std::atomic<ui32> ProxyMinHugeBlobInBytes{0};

            inline void SetPredictedDelayNs(TAtomicBase value) {
                AtomicSet(PredictedDelayNs, value);
            }

            inline TAtomicBase GetPredictedDelayNs() {
                return AtomicGet(PredictedDelayNs);
            }

            // TODO(cthulhu): Improve the prediction, add parameters.
            // TAtomic PredictedSpeedBytesPerSecond;
        };

    } // NBackpressure
} // NKikimr
