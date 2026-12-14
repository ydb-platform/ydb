#include "vdisk_histogram_latency.h"

#include <ydb/core/blobstorage/base/common_latency_hist_bounds.h>

namespace NKikimr {
    namespace NVDiskMon {

        TLtcHisto::TLtcHisto(
                const NMonGroup::TCounterGroups& counters,
                const TString &name,
                const TString &value,
                NPDisk::EDeviceType type)
            : TLtcHisto(counters, name, value, GetCommonLatencyHistBounds(type))
        {}

        TLtcHisto::TLtcHisto(
                const NMonGroup::TCounterGroups& counters,
                const TString &name,
                const TString &value,
                NMonitoring::TBucketBounds bounds)
        {
            const auto group = counters.GetSubgroup(name, value);
            ThroughputBytes = group.Regular->GetCounter("requestBytes", true);

            // Set up Histo
            const auto [histoGroup, extendedHistoGroup] = group.GetSubgroup("subsystem", "latency_histo");

            auto h = NMonitoring::ExplicitHistogram(std::move(bounds));
            Histo = histoGroup->GetHistogram("LatencyMs", std::move(h));
<<<<<<< HEAD
=======
            LatencyUsMax.Init(histoGroup->GetCounter("LatencyUsMax", false));
            LatencyUsCompletedSum = extendedHistoGroup->GetCounter("LatencyUsCompletedSum", true,
                NMonGroup::GetVDiskCounterVisibility());
            LatencyCompletedCount = extendedHistoGroup->GetCounter("LatencyCompletedCount", true,
                NMonGroup::GetVDiskCounterVisibility());
            InFlightLatencyUsSum = histoGroup->GetCounter("InFlightLatencyUsSum", false);
            InFlightCount = histoGroup->GetCounter("InFlightCount", false);
>>>>>>> b7cc08453c4 (Move extended VDisk counters to a dedicated monitoring service (#62306))
        }

        void TLtcHisto::Collect(TDuration d, ui64 size) {
            if (Histo) {
                Histo->Collect(d.MillisecondsFloat());
            }
            if (size) {
                ThroughputBytes->Add(size);
            }
        }

    } // NKikimr
} // NKikimr
