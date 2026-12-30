#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>

namespace NKikimr {

    struct THullDs;

    ////////////////////////////////////////////////////////////////////////////
    // CreateTabletStatActor
    // Report all this VDisk knows about the requested Tablet
    ////////////////////////////////////////////////////////////////////////////
    IActor *CreateTabletStatActor(const THullDs &hullDs,
                                  const TActorId &parentId,
                                  TEvBlobStorage::TEvVDbStat::TPtr &ev,
                                  std::unique_ptr<TEvBlobStorage::TEvVDbStatResult> result);
} // NKikimr

