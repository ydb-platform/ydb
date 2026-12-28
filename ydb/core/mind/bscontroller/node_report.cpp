#include "impl.h"
#include "config.h"

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER

namespace NKikimr::NBsController {

class TBlobStorageController::TTxNodeReport
    : public TTransactionBase<TBlobStorageController>
{
    TEvBlobStorage::TEvControllerNodeReport::TPtr Event;
    std::optional<TConfigState> State;

public:
    TTxNodeReport(TEvBlobStorage::TEvControllerNodeReport::TPtr &ev, TBlobStorageController *controller)
        : TBase(controller)
        , Event(ev)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_NODE_REPORT; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        TRequestCounter counter(Self->TabletCounters, NBlobStorageController::COUNTER_NODE_REPORT_USEC);

        YDB_LOG_DEBUG("TTxNodeReport execute",
            {"marker", "BSCTXNR01"});

        if (!Self->ValidateIncomingNodeWardenEvent(*Event)) {
            return true;
        }

        const auto& record = Event->Get()->Record;
        const TNodeId nodeId = Event->Sender.NodeId();
        if (!record.HasNodeId() || record.GetNodeId() != nodeId) {
            YDB_LOG_ERROR("NodeId field mismatch",
                {"marker", "BSCTXNR03"},
                {"request", record},
                {"sender", Event->Sender});
            return true;
        }

        State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());
        State->CheckConsistency();

        for (const auto& report : record.GetVDiskReports()) {
            if (!report.HasVSlotId() || report.GetVSlotId().GetNodeId() != nodeId ||
                    !report.HasVDiskId() || !report.HasPhase()) {
                continue; // ignore incorrect report
            }

            TVSlotInfo *slot = State->VSlots.FindForUpdate(report.GetVSlotId());
            if (!slot || !slot->IsSameVDisk(VDiskIDFromVDiskID(report.GetVDiskId()))) {
                continue; // ignore entry -- possibly race/obsolete reply
            }

            switch (report.GetPhase()) {
                case NKikimrBlobStorage::TEvControllerNodeReport::UNKNOWN:
                    continue; // ignore incorrect report

                case NKikimrBlobStorage::TEvControllerNodeReport::WIPED:
                    if (slot->Mood == TMood::Wipe) {
                        slot->Mood = TMood::Normal;
                    }
                    break;

                case NKikimrBlobStorage::TEvControllerNodeReport::DESTROYED:
                    if (slot->IsBeingDeleted()) {
                        const size_t num = const_cast<TPDiskInfo&>(*slot->PDisk).VSlotsOnPDisk.erase(slot->VSlotId.VSlotId);
                        Y_ABORT_UNLESS(num);
                        State->DeleteDestroyedVSlot(slot);
                    }
                    break;

                case NKikimrBlobStorage::TEvControllerNodeReport::OPERATION_ERROR:
                    switch (slot->Mood) { // TODO(alexvru): implement some retry logic?
                        case TMood::Normal:
                            break;
                        case TMood::Wipe:
                            break;
                        case TMood::Delete:
                            break;
                        case TMood::Donor:
                            break;
                    }
                    break;
            }
        }

        for (const auto& report : record.GetPDiskReports()) {
            if (!report.HasPDiskId() || !report.HasPhase()) {
                continue; // ignore incorrect report
            }

            const TPDiskId pdiskId(nodeId, report.GetPDiskId());

            TPDiskInfo *pdisk = State->PDisks.FindForUpdate(pdiskId);
            if (!pdisk) {
                continue;
            } else if (report.HasPDiskGuid() && pdisk->Guid != report.GetPDiskGuid()) {
                continue; // race with reused PDisk id
            }

            switch (report.GetPhase()) {
                case NKikimrBlobStorage::TEvControllerNodeReport::PD_UNKNOWN:
                    continue;

                case NKikimrBlobStorage::TEvControllerNodeReport::PD_RESTARTED:
                    if (pdisk->Mood == TPDiskMood::Restarting) {
                        pdisk->Mood = TPDiskMood::Normal;
                    }
                    break;

                case NKikimrBlobStorage::TEvControllerNodeReport::PD_SHRED:
                    switch (report.GetShredStateCase()) {
                        case NKikimrBlobStorage::TEvControllerNodeReport::TPDiskReport::kShredGenerationFinished:
                            Self->ShredState.OnShredFinished(pdiskId, *pdisk, report.GetShredGenerationFinished(), txc);
                            break;

                        case NKikimrBlobStorage::TEvControllerNodeReport::TPDiskReport::kShredAborted:
                        case NKikimrBlobStorage::TEvControllerNodeReport::TPDiskReport::SHREDSTATE_NOT_SET:
                            YDB_LOG_ERROR("Shred aborted due to error",
                                {"marker", "BSCTXNR00"},
                                {"PDiskId", pdiskId},
                                {"errorReason", report.GetShredAborted()});
                            Self->ShredState.OnShredAborted(pdiskId, *pdisk);
                            break;
                    }
                    break;
            }
        }

        State->CheckConsistency();
        Self->ValidateAndCommitConfigUpdate(State, TConfigTxFlags(), txc);
        return true;
    }

    void Complete(const TActorContext&) override {
        YDB_LOG_DEBUG("TTxNodeReport complete",
            {"marker", "BSCTXNR02"});
        if (State) {
            State->ApplyConfigUpdates();
            State.reset();
        }
        Self->ShredState.OnNodeReportTxComplete();
    }
};

void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerNodeReport::TPtr &ev) {
    TabletCounters->Cumulative()[NBlobStorageController::COUNTER_NODE_REPORT_COUNT].Increment(1);
    TRequestCounter counter(TabletCounters, NBlobStorageController::COUNTER_NODE_REPORT_USEC);
    Execute(new TTxNodeReport(ev, this));
}

} // NKikimr::NBsController
