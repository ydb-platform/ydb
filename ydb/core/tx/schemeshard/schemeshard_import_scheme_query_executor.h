#pragma once

#include <ydb/core/backup/common/workload_manager.h>

#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NSchemeShard {

NActors::IActor* CreateSchemeQueryExecutor(NActors::TActorId replyTo, ui64 importId, ui32 itemIdx, const TString& creationQuery, const TString& database, NBackup::EWorkloadObject workloadKind = NBackup::EWorkloadObject::None, const TString& workloadPath = {}, const TString& identity = {}, bool ensurePoolDirectory = false);

}
