#include "controller_impl.h"
#include "replication_status_legacy.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

TReplicationAggregate& TController::GetAggregate(const TReplication& replication) {
    auto* aggregate = ReplicationAggregates.FindPtr(replication.GetId());
    Y_ABORT_UNLESS(aggregate);
    return *aggregate;
}

bool TController::HasDeferredAlter(ui64 replicationId) const {
    const auto* aggregate = ReplicationAggregates.FindPtr(replicationId);
    return aggregate && aggregate->HasUnfinishedWork();
}

void TController::SaveStatus(NIceDb::TNiceDb& db, const TReplication& replication) {
    const auto replicationId = replication.GetId();
    auto& aggregate = GetAggregate(replication);
    const auto& status = aggregate.GetStatus();
    const auto legacy = MakeLegacyState(status);
    const auto record = status.GetRecord();
    db.Table<Schema::Replications>().Key(replicationId).Update(
        NIceDb::TUpdate<Schema::Replications::State>(legacy.State),
        NIceDb::TUpdate<Schema::Replications::DesiredState>(legacy.DesiredState),
        NIceDb::TUpdate<Schema::Replications::DeferredAlter>(legacy.DeferredAlter),
        NIceDb::TUpdate<Schema::Replications::Issue>(replication.GetIssue()),
        NIceDb::TUpdate<Schema::Replications::Status>(record.Status),
        NIceDb::TUpdate<Schema::Replications::OriginStatus>(record.Origin),
        NIceDb::TUpdate<Schema::Replications::WaitReason>(record.WaitReason),
        NIceDb::TUpdate<Schema::Replications::ResumeRequested>(record.ResumeRequested));

    if (const auto changed = aggregate.ExtractStatusChange()) {
        db.GetDatabase().OnPersistent([this, replicationId, changed = *changed] {
            HandleStatusChanged(replicationId, changed);
        });
    }
}

void TController::HandleStatusChanged(ui64 replicationId, EReplicationStatus status) {
    YDB_LOG_NOTICE("Replication status changed",
        {"rid", replicationId},
        {"event", GetStatusEventName(status)});
}

}
