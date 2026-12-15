#include "flat_executor_vacuum_logic.h"

#include <ydb/core/base/tablet_move_data.h>

Y_DECLARE_OUT_SPEC(, NKikimr::NTabletFlatExecutor::TVacuumTag, stream, value) {
    if (auto* generation = std::get_if<NKikimr::NTabletFlatExecutor::TVacuumGeneration>(&value)) {
        stream << *generation;
    } else {
        stream << "[no tag]";
    }
}

namespace NKikimr::NTabletFlatExecutor {

TVacuumLogic::TVacuumLogic(IOps* ops, IExecutor* executor, ITablet* owner, NUtil::ILogger* logger, TExecutorGCLogic* gcLogic)
    : Ops(ops)
    , Executor(executor)
    , Owner(owner)
    , Logger(logger)
    , GcLogic(gcLogic)
{}

bool TVacuumLogic::TryStartVacuum(TVacuumTag tag, const TActorContext& ctx) {
    switch (State) {
        case EVacuumState::Idle: {
            // A queued request has already advanced MaxVacuumGeneration.
            if (!NextVacuumTag && !UpdateMaxGeneration(tag)) {
                if (auto logl = Logger->Log(ELnLev::Info)) {
                    logl << "TVacuumLogic: Vacuum for tablet with id " << Owner->TabletID()
                        << " had already completed for tag " << tag
                        << ", current Vacuum generation: " << MaxVacuumGeneration;
                }
                // repeat VacuumComplete callback
                CompleteVacuum(ctx);
                return false;
            } else {
                NextVacuumTag.reset();
                CurrentVacuumTag = tag;
                ActiveGroups.swap(PendingGroups);
                if (auto logl = Logger->Log(ELnLev::Info)) {
                    logl << "TVacuumLogic: Starting Vacuum for tablet with id " << Owner->TabletID()
                        << ", current Vacuum tag: " << CurrentVacuumTag;
                }
                ChangeState(EVacuumState::PendingCompaction);
                return true;
            }
            break;
        }
        default: { // Vacuum in progress
            if (UpdateMaxGeneration(tag)) {
                NextVacuumTag = tag;
                if (auto logl = Logger->Log(ELnLev::Info)) {
                    logl << "TVacuumLogic: schedule next Vacuum for tablet with id " << Owner->TabletID()
                        << ", current Vacuum tag: " << CurrentVacuumTag
                        << ", next Vacuum tag: " << *NextVacuumTag;
                }
                return false;
            } else {
                // more recent Vacuum in progress, so just ignore osolete generation
                return false;
            }
        }
    }
}

std::optional<TString> TVacuumLogic::ValidateMoveDataGroups(const THashSet<ui32>& groups) const {
    return NKikimr::ValidateMoveDataGroups(*Owner->Info(), Executor->Generation(), groups);
}

void TVacuumLogic::StartMoveDataVacuum(THashSet<ui32> groups, bool hasPendingPartSwitches) {
    if (State == EVacuumState::Idle) {
        PendingGroups = std::move(groups);
    } else if (!groups.empty()) {
        // A committed loan may still be loading when the request arrives.
        // Only a run that has yet to prepare compaction is guaranteed to see it.
        const bool mayHaveMissedParts = PartsAttachedAfterScan || (hasPendingPartSwitches && !NeedCompaction());
        for (ui32 group : groups) {
            if (mayHaveMissedParts || !ActiveGroups.contains(group)) {
                PendingGroups.insert(group);
            }
        }
        // The active run covers the request, or a follow-up run is already scheduled.
        if (PendingGroups.empty() || NextVacuumTag) {
            return;
        }
    }
    // An empty MoveData request still asks for an ordinary vacuum.
    Executor->StartVacuum(TNoTag());
}

THashSet<ui32> TVacuumLogic::OnBeginCompaction(ui32 tableId) {
    if (!ActiveGroups.empty()) {
        if (auto* table = CompactingTables.FindPtr(tableId)) {
            table->ScanStarted = true;
            return ActiveGroups;
        }
    }
    return {};
}

void TVacuumLogic::OnPartsAttached(ui32 tableId) {
    if (!ActiveGroups.empty() && !NeedCompaction()) {
        const auto* table = CompactingTables.FindPtr(tableId);
        if (!table || table->ScanStarted) {
            // A later request must also cover parts that the current run may have missed.
            PartsAttachedAfterScan = true;
        }
    }
}

bool TVacuumLogic::NeedsCompactionAfterMove(ui32 src, ui32 dst) const {
    // The part left the source before its forced pass finished. If the
    // destination already took its snapshot, neither pass may see the part.
    if (ActiveGroups.empty() || !CompactingTables.contains(src)) {
        return false;
    }
    const auto* table = CompactingTables.FindPtr(dst);
    return !table || table->ScanStarted;
}

void TVacuumLogic::OnCompactionPrepared(ui32 tableId, ui64 compactionId) {
    if (auto logl = Logger->Log(ELnLev::Dbg03)) {
        logl << "TVacuumLogic: OnCompactionPrepared"
            << " in tablet with id " << Owner->TabletID()
            << ", state: " << State
            << ", current Vacuum tag: " << CurrentVacuumTag;
    }
    Y_ENSURE(State == EVacuumState::PendingCompaction || State == EVacuumState::WaitCompaction);
    CompactingTables[tableId] = {tableId, compactionId};
}

void TVacuumLogic::WaitCompaction() {
    Y_ENSURE(State == EVacuumState::PendingCompaction);
    if (CompactingTables.empty()) {
        ChangeState(EVacuumState::PendingFirstSnapshot);
    } else {
        ChangeState(EVacuumState::WaitCompaction);
    }
}

void TVacuumLogic::OnCompleteCompaction(
    ui32 tableId,
    const TFinishedCompactionInfo& finishedCompactionInfo)
{
    if (auto logl = Logger->Log(ELnLev::Dbg03)) {
        logl << "TVacuumLogic: OnCompleteCompaction"
            << " in tablet with id " << Owner->TabletID()
            << ", state: " << State
            << ", current Vacuum tag: " << CurrentVacuumTag;
    }
    if (State != EVacuumState::WaitCompaction) {
        return;
    }

    const auto* table = CompactingTables.FindPtr(tableId);
    if (table && finishedCompactionInfo.Edge >= table->CompactionId) {
        RemoveCompactingTable(tableId);
    }
}

void TVacuumLogic::OnTableDropped(ui32 tableId) {
    // Dropping a table cancels its forced task without a completion callback.
    if (State == EVacuumState::WaitCompaction) {
        RemoveCompactingTable(tableId);
    }
}

void TVacuumLogic::RemoveCompactingTable(ui32 tableId) {
    CompactingTables.erase(tableId);
    if (CompactingTables.empty()) {
        ChangeState(EVacuumState::PendingFirstSnapshot);
    }
}

bool TVacuumLogic::NeedLogSnaphot() {
    switch (State) {
        case EVacuumState::PendingFirstSnapshot:
        case EVacuumState::PendingSecondSnapshot:
        case EVacuumState::PendingFinalSnapshot:
            return true;
        default:
            return false;
    }
}

void TVacuumLogic::OnMakeLogSnapshot(ui32 generation, ui32 step) {
    if (auto logl = Logger->Log(ELnLev::Dbg03)) {
        logl << "TVacuumLogic: OnMakeLogSnapshot"
            << " in tablet with id " << Owner->TabletID()
            << ", state: " << State
            << ", current Vacuum tag: " << CurrentVacuumTag;
    }
    switch (State) {
        case EVacuumState::PendingFirstSnapshot: {
            FirstLogSnaphotStep = TGCTime(generation, step);
            ChangeState(EVacuumState::WaitFirstSnapshot);
            break;
        }
        case EVacuumState::PendingSecondSnapshot: {
            SecondLogSnaphotStep = TGCTime(generation, step);
            ChangeState(EVacuumState::WaitSecondSnapshot);
            break;
        }
        case EVacuumState::PendingFinalSnapshot: {
            FinalLogSnaphotStep = TGCTime(generation, step);
            ChangeState(EVacuumState::WaitFinalSnapshot);
            break;
        }
        default: {
            break;
        }
    }
}

void TVacuumLogic::OnSnapshotCommited(ui32 generation, ui32 step, const TActorContext& ctx) {
    if (auto logl = Logger->Log(ELnLev::Dbg03)) {
        logl << "TVacuumLogic: OnSnapshotCommited"
            << " in tablet with id " << Owner->TabletID()
            << ", state: " << State
            << ", current Vacuum tag: " << CurrentVacuumTag;
    }
    switch (State) {
        case EVacuumState::WaitFirstSnapshot: {
            if (FirstLogSnaphotStep <= TGCTime(generation, step)) {
                ChangeState(EVacuumState::PendingSecondSnapshot);
            }
            break;
        }
        case EVacuumState::WaitSecondSnapshot: {
            if (SecondLogSnaphotStep <= TGCTime(generation, step)) {
                Ops->Send(Owner->Tablet(), new TEvTablet::TEvGcForStepAckRequest(FirstLogSnaphotStep.Generation, FirstLogSnaphotStep.Step));
                if (GcLogic->HasGarbageBefore(SecondLogSnaphotStep)) {
                    ChangeState(EVacuumState::WaitAllGCs);
                } else {
                    ChangeState(EVacuumState::WaitLogGC);
                }
            }
            break;
        }
        case EVacuumState::WaitFinalSnapshot: {
            if (FinalLogSnaphotStep <= TGCTime(generation, step)) {
                CompleteVacuum(ctx);
            }
            break;
        }
        default: {
            break;
        }
    }
}

void TVacuumLogic::CheckGcProgress() {
    if (auto logl = Logger->Log(ELnLev::Dbg03)) {
        logl << "TVacuumLogic: CheckGcProgress"
            << " in tablet with id " << Owner->TabletID()
            << ", state: " << State
            << ", current Vacuum tag: " << CurrentVacuumTag;
    }
    switch (State) {
        case EVacuumState::WaitAllGCs: {
            if (!GcLogic->HasGarbageBefore(SecondLogSnaphotStep)) {
                ChangeState(EVacuumState::WaitLogGC);
            }
            break;
        }
        case EVacuumState::WaitTabletGC: {
            if (!GcLogic->HasGarbageBefore(SecondLogSnaphotStep)) {
                StartFinalSnapshot();
            }
            break;
        }
        default: {
            break;
        }
    }
}

void TVacuumLogic::OnGcForStepAckResponse(ui32 generation, ui32 step, const TActorContext& ctx) {
    Y_UNUSED(ctx);
    if (auto logl = Logger->Log(ELnLev::Dbg03)) {
        logl << "TVacuumLogic: OnGcForStepAckResponse"
            << " in tablet with id " << Owner->TabletID()
            << ", state: " << State
            << ", current Vacuum tag: " << CurrentVacuumTag;
    }
    switch (State) {
        case EVacuumState::WaitAllGCs: {
            if (FirstLogSnaphotStep <= TGCTime(generation, step)) {
                ChangeState(EVacuumState::WaitTabletGC);
            }
            break;
        }
        case EVacuumState::WaitLogGC: {
            if (FirstLogSnaphotStep <= TGCTime(generation, step)) {
                StartFinalSnapshot();
            }
            break;
        }
        default: {
            break;
        }
    }
}

bool TVacuumLogic::NeedGC() const {
    switch (State) {
        case EVacuumState::PendingSecondSnapshot:
        case EVacuumState::WaitSecondSnapshot:
        case EVacuumState::WaitAllGCs:
        case EVacuumState::WaitTabletGC: {
            return true;
        }
        default: {
            return false;
        }
    }
}

void TVacuumLogic::CompleteVacuum(const TActorContext& ctx) {
    ActiveGroups.clear();
    PartsAttachedAfterScan = false;
    ChangeState(EVacuumState::Idle);
    if (NextVacuumTag) {
        Executor->StartVacuum(*NextVacuumTag);
    } else {
        if (auto logl = Logger->Log(ELnLev::Info)) {
            logl << "TVacuumLogic: Vacuum finished for tablet with id " << Owner->TabletID()
                << ", current Vacuum tag: " << CurrentVacuumTag;
        }
        // Report completion only after all queued runs have finished.
        Executor->VacuumComplete(MaxVacuumGeneration, ctx);
    }
}


void TVacuumLogic::StartFinalSnapshot() {
    ChangeState(EVacuumState::PendingFinalSnapshot);
}

void TVacuumLogic::ChangeState(EVacuumState to) {
    if (auto logl = Logger->Log(ELnLev::Debug)) {
        logl << "TVacuumLogic: State transition from " << State << " to " << to
            << " in tablet with id " << Owner->TabletID()
            << ", current Vacuum tag: " << CurrentVacuumTag;
    }
    State = to;
}

bool TVacuumLogic::UpdateMaxGeneration(TVacuumTag tag) {
    if (std::holds_alternative<TVacuumGeneration>(tag) && std::get<TVacuumGeneration>(tag) > MaxVacuumGeneration) {
        MaxVacuumGeneration = std::get<TVacuumGeneration>(tag);
        return true;
    }
    if (std::holds_alternative<TNoTag>(tag)) {
        // requests without a tag are always completed
        return true;
    }
    return false;
}

} // namespace NKikimr::NTabletFlatExecutor
