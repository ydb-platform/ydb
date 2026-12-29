#include "hive_impl.h"

namespace NKikimr::NHive {

class TTxInitMigration : public TTransactionBase<THive> {
    TEvHive::TEvInitMigration::TPtr Request;
    NKikimrHive::TEvSeizeTablets Filter;
    NKikimrProto::EReplyStatus Status = NKikimrProto::OK;

public:
    TTxInitMigration(TEvHive::TEvInitMigration::TPtr request, THive* hive)
        : TBase(hive)
        , Request(std::move(request))
        , Filter(Request->Get()->Record.GetMigrationFilter())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_INIT_MIGRATION; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        auto row = db.Table<Schema::State>().Key(TSchemeIds::ActiveMigrationFilter);
        auto active = row.Select();
        if (!active.IsReady()) {
            return false;
        }
        if (!active.EndOfSet()) {
            Status = NKikimrProto::ALREADY;
            return true;
        }
        if (!Filter.HasFilterDomain()) {
            Filter.MutableFilterDomain()->CopyFrom(Self->GetMySubDomainKey());
        }
        if (!Filter.GetFilterDomain().GetSchemeShard()) {
            Status = NKikimrProto::ERROR;
            return true;
        }
        if (!Filter.GetMaxTabletsToSeize()) {
            Filter.SetMaxTabletsToSeize(1);
        }
        Filter.SetNewOwnerID(Self->TabletID());
        row.Update<Schema::State::StringValue>(Filter.SerializeAsString());
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Status == NKikimrProto::OK) {
            Self->MigrationFilter = std::move(Filter);
            Self->MigrationState = NKikimrHive::MIGRATION_ACTIVE;
            Self->RequestNextMigrationBatch();
        }
        ctx.Send(Request->Sender, new TEvHive::TEvInitMigrationReply(Status), 0, Request->Cookie);
    }
};

ITransaction* THive::CreateInitMigration(TEvHive::TEvInitMigration::TPtr event) {
    return new TTxInitMigration(std::move(event), this);
}

} // namespace NKikimr::NHive
