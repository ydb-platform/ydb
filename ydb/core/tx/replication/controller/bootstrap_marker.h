#pragma once

#include "bootstrap_storage.h"

#include <ydb/core/base/defs.h>

namespace NKikimr::NReplication::NController {

// Checks that <prefix>/export_complete.json names the export this bootstrap made.
IActor* CreateBootstrapMarkerVerifier(const TActorId& parent, ui64 rid,
    const TBootstrapStorage& storage, const TString& prefix, ui64 expectedExportId);

}
