#include "s3_router.h"

#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NBlobDepot {

    IActor* CreateBlobDepotS3Router(NKikimrBlobDepot::TS3BackendSettings /*settings*/, ui64 /*tabletId*/,
            std::shared_ptr<TS3BalancerEndpoint> /*lastEndpoint*/, TActorId /*credentialSource*/) {
        Y_ABORT("S3 is not supported on Windows");
    }

} // NKikimr::NBlobDepot
