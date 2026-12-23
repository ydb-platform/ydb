#pragma once

#include "replication.h"
#include "replication_status.h"

#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NReplication::NController {

class TReplicationAggregate {
public:
    explicit TReplicationAggregate(TReplication::TPtr data);

    void RestoreStatus(TReplicationStatus status);

    void RequestState(TReplication::EState desiredState);
    void Remove();

    void RegisterUnfinishedWork();
    void RegisterWorkFinished();
    void RegisterFailure(TString issue);

    bool CompleteTransition();
    void RecoverFromFailure();
    void RecoverPausedFromFailure();

    const TReplicationStatus& GetStatus();
    std::optional<EReplicationStatus> ExtractStatusChange();
    bool HasUnfinishedWork() const;

private:
    void AbsorbDataFailure();
    void ApplyStatusToData();

    TReplication::TPtr Data;
    TReplicationStatus Status;
};

}
