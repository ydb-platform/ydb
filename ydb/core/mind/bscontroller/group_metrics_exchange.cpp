#include "impl.h"

#include <ydb/core/node_whiteboard/node_whiteboard.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER

namespace NKikimr::NBsController {

    class TBlobStorageController::TTxGroupMetricsExchange : public TTransactionBase<TBlobStorageController> {
        std::unique_ptr<TEventHandle<TEvBlobStorage::TEvControllerGroupMetricsExchange>> Ev;
        std::unique_ptr<TEvBlobStorage::TEvControllerGroupMetricsExchange> Response;

    public:
        TTxGroupMetricsExchange(TBlobStorageController *controller, TEvBlobStorage::TEvControllerGroupMetricsExchange::TPtr ev)
            : TBase(controller)
            , Ev(ev.Release())
        {}

        TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_GROUP_METRICS_EXCHANGE; }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            auto& record = Ev->Get()->Record;

            YDB_LOG_DEBUG("TTxGroupMetricsExchange::Execute",
                {"marker", "BSCTXGME00"},
                {"record", record});

            NIceDb::TNiceDb db(txc.DB);

            THashSet<TGroupId> groupsToCheck;

            {
                TDatabaseSpaceTracker::TBatch batch(Self->DatabaseSpace);
                for (NKikimrBlobStorage::TGroupMetrics& item : *record.MutableGroupMetrics()) {
                    if (TGroupInfo *group = Self->FindGroup(TGroupId::FromProto(&item, &NKikimrBlobStorage::TGroupMetrics::GetGroupId))) {
                        const auto& prev = group->GroupMetrics ? group->GroupMetrics->GetGroupParameters()
                            : NKikimrBlobStorage::TGroupMetrics::TGroupParameters::default_instance();
                        const auto& next = item.GetGroupParameters();
                        const bool updateDatabaseSpace = group->IsBackupPileMember() &&
                            (prev.HasSpaceColor() != next.HasSpaceColor() || prev.GetSpaceColor() != next.GetSpaceColor());
                        group->GroupMetrics = std::move(item);
                        groupsToCheck.insert(group->ID);
                        if (updateDatabaseSpace) {
                            Self->UpdateDatabaseSpaceGroup(*group);
                        }

                        TString s;
                        const bool success = group->GroupMetrics->SerializeToString(&s);
                        Y_DEBUG_ABORT_UNLESS(success);
                        typename TGroupId::Type groupId = group->ID.GetRawId();
                        db.Table<Schema::Group>().Key(groupId).Update<Schema::Group::Metrics>(s);
                    }
                }
            }

            if (record.GroupsToQuerySize()) {
                Response.reset(new TEvBlobStorage::TEvControllerGroupMetricsExchange);
                auto& outRecord = Response->Record;
                for (const ui32 groupId : record.GetGroupsToQuery()) {
                    if (TGroupInfo *group = Self->FindGroup(TGroupId::FromValue(groupId))) {
                        auto *item = outRecord.AddGroupMetrics();
                        item->SetGroupId(group->ID.GetRawId());
                        group->FillInGroupParameters(item->MutableGroupParameters(), Self);
                    }
                }
            }

            Self->CommitDatabaseSpaceChanges(db);
            Self->UpdateWaitingGroups(groupsToCheck);

            return true;
        }

        void Complete(const TActorContext&) override {
            if (Response) {
                Self->Send(Ev->Sender, Response.release(), 0, Ev->Cookie);
            }
        }
    };

    void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerGroupMetricsExchange::TPtr& ev) {
        if (auto& record = ev->Get()->Record; record.HasWhiteboardUpdate()) {
            auto ev = std::make_unique<NNodeWhiteboard::TEvWhiteboard::TEvBSGroupStateUpdate>();
            ev->Record.Swap(record.MutableWhiteboardUpdate());
            Send(NNodeWhiteboard::MakeNodeWhiteboardServiceId(SelfId().NodeId()), ev.release());
        }
        Execute(new TTxGroupMetricsExchange(this, ev));
    }

} // NKikimr::NBsController
