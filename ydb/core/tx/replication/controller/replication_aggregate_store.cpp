#include "controller_impl.h"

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
    const auto status = aggregate.GetStatus();
    const auto statusRow = aggregate.GetStatusRow();
    const auto stateRow = aggregate.GetStateRow();
    db.Table<Schema::Replications>().Key(replicationId).Update(
        NIceDb::TUpdate<Schema::Replications::State>(stateRow.State),
        NIceDb::TUpdate<Schema::Replications::DesiredState>(stateRow.DesiredState),
        NIceDb::TUpdate<Schema::Replications::DeferredAlter>(stateRow.DeferredAlter),
        NIceDb::TUpdate<Schema::Replications::Issue>(replication.GetIssue()),
        NIceDb::TUpdate<Schema::Replications::Status>(statusRow.Status),
        NIceDb::TUpdate<Schema::Replications::OriginStatus>(statusRow.OriginStatus),
        NIceDb::TUpdate<Schema::Replications::WaitReason>(statusRow.WaitReason),
        NIceDb::TUpdate<Schema::Replications::ResumeRequested>(statusRow.ResumeRequested));

    if (aggregate.ExtractStatusChange()) {
        db.GetDatabase().OnPersistent([this, replicationId, status] {
            HandleStatusChanged(replicationId, status);
        });
    }
}

void TController::HandleStatusChanged(ui64 replicationId, EReplicationStatus status) {
    YDB_LOG_NOTICE("Replication status changed",
        {"rid", replicationId},
        {"event", GetStatusEventName(status)});
}

}
