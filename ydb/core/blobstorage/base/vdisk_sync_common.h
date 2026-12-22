#pragma once

#include "defs.h"
#include "blobstorage_vdiskid.h"
#include <ydb/core/base/blobstorage_relevance.h>

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////////////////
    // dictionary used to determine BS_QUEUE actor id for a specific VDisk inside group
    // (identified by stable TVDiskIdShort)
    using TQueueActorMap = THashMap<TVDiskIdShort, TActorId>;
    using TQueueActorMapPtr = std::shared_ptr<TQueueActorMap>;

    // The scheduler owns the peer queues. Each job limits the lifetime of its own requests.
    struct TReplicationQueues {
        std::shared_ptr<const TQueueActorMap> Queues;
        TMessageRelevanceWatcher RelevanceWatcher;
    };

    namespace NRepl {
        struct TProxyStat {
            ui64 VDiskReqs = 0;
            ui64 VDiskRespOK = 0;
            ui64 VDiskRespRACE = 0;
            ui64 VDiskRespERROR = 0;
            ui64 VDiskRespNOTREADY = 0;
            ui64 VDiskRespDEADLINE = 0;
            ui64 VDiskRespOther = 0;
            ui64 LogoBlobGotIt = 0;
            ui64 LogoBlobNoData = 0;
            ui64 LogoBlobNotOK = 0;
            ui64 LogoBlobDataSize = 0;
            ui64 OverflowedMsgs = 0;

            TProxyStat &operator +=(const TProxyStat &stat) {
                VDiskReqs += stat.VDiskReqs;
                VDiskRespOK += stat.VDiskRespOK;
                VDiskRespRACE += stat.VDiskRespRACE;
                VDiskRespERROR += stat.VDiskRespERROR;
                VDiskRespNOTREADY += stat.VDiskRespNOTREADY;
                VDiskRespDEADLINE += stat.VDiskRespDEADLINE;
                VDiskRespOther += stat.VDiskRespOther;
                LogoBlobGotIt += stat.LogoBlobGotIt;
                LogoBlobNoData += stat.LogoBlobNoData;
                LogoBlobNotOK += stat.LogoBlobNotOK;
                LogoBlobDataSize += stat.LogoBlobDataSize;
                OverflowedMsgs += stat.OverflowedMsgs;
                return *this;
            }
        };

    } // NRepl

} // NKikimr
