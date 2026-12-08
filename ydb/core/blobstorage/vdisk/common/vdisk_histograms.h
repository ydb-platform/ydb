#pragma once

#include "defs.h"
#include "vdisk_histogram_latency.h"
#include <ydb/core/protos/blobstorage_base.pb.h>

namespace NKikimr {
    namespace NVDiskMon {

        /////////////////////////////////////////////////////////////////////////////////////////
        // THistograms -- all VDisk histograms in one place
        /////////////////////////////////////////////////////////////////////////////////////////
        class THistograms {
        public:
            THistograms(
                const TIntrusivePtr<::NMonitoring::TDynamicCounters>& regularCounters,
                const TIntrusivePtr<::NMonitoring::TDynamicCounters>& asyncCounters,
                const TIntrusivePtr<::NMonitoring::TDynamicCounters>& extendedCounters,
                NPDisk::EDeviceType type);
            const NVDiskMon::TLtcHistoPtr &GetHistogram(NKikimrBlobStorage::EGetHandleClass handleClass) const;
            const NVDiskMon::TLtcHistoPtr &GetHistogram(NKikimrBlobStorage::EPutHandleClass handleClass) const;
            void UpdateCounters(TInstant now);

            static bool IsAsyncHandleClass(TStringBuf handleClass);
            static NMonitoring::TBucketBounds GetAsyncLatencyHistBounds();

            NVDiskMon::TLtcHistoPtr VGetDiscoverLatencyHistogram;
            NVDiskMon::TLtcHistoPtr VGetFastLatencyHistogram;
            NVDiskMon::TLtcHistoPtr VGetAsyncLatencyHistogram;
            NVDiskMon::TLtcHistoPtr VGetLowLatencyHistogram;
            NVDiskMon::TLtcHistoPtr VPutTabletLogLatencyHistogram;
            NVDiskMon::TLtcHistoPtr VPutUserDataLatencyHistogram;
            NVDiskMon::TLtcHistoPtr VPutAsyncBlobLatencyHistogram;
        };

    } // NVDiskMon
} // NKikimr
