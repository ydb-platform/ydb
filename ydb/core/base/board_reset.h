#pragma once

#include "statestorage.h"

namespace NKikimr {

struct TEvBoardReset {
    struct TEvResult : TEventLocal<TEvResult, TEvStateStorage::EvBoardResetResult> {
        const TString Path;
        const bool Success;

        TEvResult(const TString& path, bool success)
            : Path(path), Success(success)
        {}
    };
};

void SendBoardResetOnSession(TActorId recipient, TActorId session, IEventBase* msg, ui32 flags, ui64 cookie);
TString MakeRediscoveryBoardPath(const TPathId& database);
bool HasBoardResetQuorum();
enum class EBoardResetSelection { Bootstrap, Watch, Reset };
TVector<TActorId> SelectBoardResetReplicas(const TStateStorageInfo& info, const TString& path, EBoardResetSelection mode);

// The first majority to register is pinned until the watch reports loss.
IActor* CreateBoardResetWatch(const TString& path, TActorId owner);
IActor* CreateBoardReset(const TString& path, TActorId owner, TDuration timeout);

}
