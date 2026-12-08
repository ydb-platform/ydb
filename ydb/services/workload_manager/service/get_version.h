#pragma once

#include <ydb/services/workload_manager/events.h>

namespace NKikimr::NWorkloadManager {

NActors::IActor* CreateGetVersionActor(TEvGetVersion::TPtr request);

}
