#include "blob_depot_tablet.h"
#include "schema.h"
#include "s3.h"
#include "blocks.h"
#include "data.h"
#include "garbage_collection.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT

namespace NKikimr::NBlobDepot {

    void TBlobDepot::ExecuteTxLoad() {
        class TTxLoad : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
        public:
            TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_LOAD; }

            TTxLoad(TBlobDepot *self)
                : TTransactionBase(self)
            {}

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                YDB_LOG_DEBUG("TTxLoad::Execute",
                    {"marker", "BDT19"},
                    {"id", Self->GetLogId()});

                NIceDb::TNiceDb db(txc.DB);

                if (!Precharge(db)) {
                    return false;
                }

                // Config
                {
                    auto table = db.Table<Schema::Config>().Key(Schema::Config::Key::Value).Select();
                    if (!table.IsReady()) {
                        return false;
                    } else if (table.IsValid()) {
                        if (table.HaveValue<Schema::Config::ConfigProtobuf>()) {
                            Self->Configured = Self->Config.ParseFromString(table.GetValue<Schema::Config::ConfigProtobuf>());
                            Y_ABORT_UNLESS(Self->Configured);
                            Self->RecommissionConfigGeneration = Self->Config.GetRecommissionGeneration();
                            if (Self->RecommissionConfigGeneration && !Self->Config.GetCancelRecommission() &&
                                    !Self->Config.GetPrepareRecommission()) {
                                Self->RecommissionSealed = Self->RecommissionConfigGeneration ==
                                    table.GetValueOrDefault<Schema::Config::RecommissionedGeneration>();
                                Self->RecommissionClosing = Self->RecommissionSealed;
                            }
                        }
                        auto& s3 = *Self->S3Manager;
                        s3.SetNumPutWatches(table.GetValueOrDefault<Schema::Config::NumPutWatches>());
                        s3.NextOrphanScan = table.GetValueOrDefault<Schema::Config::NextOrphanScan>();
                        s3.ScanMarker = table.GetValueOrDefault<Schema::Config::OrphanScanMarker>();
                        Self->DecommitState = table.GetValueOrDefault<Schema::Config::DecommitState>();
                        if (table.HaveValue<Schema::Config::AssimilatorState>()) {
                            Self->AssimilatorState.emplace(table.GetValue<Schema::Config::AssimilatorState>());
                        }
                        if (table.HaveValue<Schema::Config::PerGenerationCounter>()) {
                            Self->PerGenerationCounter = table.GetValue<Schema::Config::PerGenerationCounter>();
                        }
                    }
                }

                // Blocks
                {
                    auto table = db.Table<Schema::Blocks>().Select();
                    if (!table.IsReady()) {
                        return false;
                    }
                    while (table.IsValid()) {
                        Self->BlocksManager->AddBlockOnLoad(
                            table.GetValue<Schema::Blocks::TabletId>(),
                            table.GetValueOrDefault<Schema::Blocks::BlockedGeneration>(),
                            table.GetValueOrDefault<Schema::Blocks::IssuerGuid>(),
                            table.GetValueOrDefault<Schema::Blocks::Version>()
                        );
                        if (!table.Next()) {
                            return false;
                        }
                    }
                }

                // Barriers
                {
                    auto table = db.Table<Schema::Barriers>().Select();
                    if (!table.IsReady()) {
                        return false;
                    }
                    while (table.IsValid()) {
                        Self->BarrierServer->AddBarrierOnLoad(
                            table.GetValue<Schema::Barriers::TabletId>(),
                            table.GetValue<Schema::Barriers::Channel>(),
                            TGenStep(table.GetValue<Schema::Barriers::SoftGenCtr>()),
                            TGenStep(table.GetValue<Schema::Barriers::Soft>()),
                            TGenStep(table.GetValue<Schema::Barriers::HardGenCtr>()),
                            TGenStep(table.GetValue<Schema::Barriers::Hard>())
                        );
                        if (!table.Next()) {
                            return false;
                        }
                    }
                }

                // GC
                {
                    auto table = db.Table<Schema::GC>().Select();
                    if (!table.IsReady()) {
                        return false;
                    }
                    while (table.IsValid()) {
                        Self->Data->AddGenStepOnLoad(
                            table.GetValue<Schema::GC::Channel>(),
                            table.GetValue<Schema::GC::GroupId>(),
                            TGenStep(table.GetValueOrDefault<Schema::GC::IssuedGenStep>()),
                            TGenStep(table.GetValueOrDefault<Schema::GC::ConfirmedGenStep>())
                        );
                        if (!table.Next()) {
                            return false;
                        }
                    }
                }

                return true;
            }

            bool Precharge(NIceDb::TNiceDb& db) {
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wbitwise-instead-of-logical"
                return db.Table<Schema::Config>().Precharge()
                    & db.Table<Schema::Blocks>().Precharge()
                    & db.Table<Schema::Barriers>().Precharge()
                    & db.Table<Schema::GC>().Precharge();
#pragma clang diagnostic pop
            }

            void Complete(const TActorContext&) override {
                YDB_LOG_DEBUG("TTxLoad::Complete",
                    {"marker", "BDT20"},
                    {"id", Self->GetLogId()},
                    {"configured", Self->Configured});

                Self->OnUpdateDecommitState();

                if (Self->Configured) {
                    Self->StartOperation();
                    if (Self->Config.GetPrepareRecommission()) {
                        // Registrations on this incarnation validate cached reads. Expire the leases
                        // issued by the previous incarnation before permitting physical publication.
                        TActivationContext::Schedule(TBlocksManager::BlockLeaseTime, new IEventHandle(
                            TEvPrivate::EvRecommissionLeasesExpired, 0, Self->SelfId(), {}, nullptr, 0));
                    }
                }

                Self->OnLoadFinished();
            }
        };

        Execute(std::make_unique<TTxLoad>(this));
    }

} // NKikimr::NBlobDepot
