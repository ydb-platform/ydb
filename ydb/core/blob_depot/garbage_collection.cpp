#include "garbage_collection.h"
#include "schema.h"
#include "data.h"
#include "blocks.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT

namespace NKikimr::NBlobDepot {

    class TBlobDepot::TBarrierServer::TTxCollectGarbage : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
        std::unique_ptr<TEvBlobDepot::TEvCollectGarbage::THandle> Request;
        int KeepIndex = 0;
        int DoNotKeepIndex = 0;

        ui32 MaxItems = 10'000;

        bool Admitted = false;
        bool Finished = false;
        bool MoreData = false;

    public:
        TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_COLLECT_GARBAGE; }

        TTxCollectGarbage(TBlobDepot *self, std::unique_ptr<TEvBlobDepot::TEvCollectGarbage::THandle> request)
            : TTransactionBase(self)
            , Request(std::move(request))
        {}

        TTxCollectGarbage(TTxCollectGarbage& predecessor)
            : TTransactionBase(predecessor.Self)
            , Request(std::move(predecessor.Request))
            , KeepIndex(predecessor.KeepIndex)
            , DoNotKeepIndex(predecessor.DoNotKeepIndex)
            , Admitted(predecessor.Admitted)
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            YDB_LOG_DEBUG("TTxCollectGarbage::Execute",
                {"marker", "BDT77"},
                {"id", Self->GetLogId()},
                {"sender", Request->Sender},
                {"cookie", Request->Cookie});

            Y_ABORT_UNLESS(Self->Data->IsLoaded());

            if (!Admitted && Self->Config.HasRecommissionGeneration()) {
                if (Self->RecommissionClosing) {
                    Finish("group is switching to physical service");
                    return true;
                }
                // A barrier may need several transactions to delete the covered keys.
                Admitted = true;
                ++Self->RecommissionGcInFlight;
            }
            if (!Self->CheckBridgeGeneration(Request->Get()->Record.GetBridgeGroupGeneration())) {
                Finish("bridge group generation changed", NKikimrProto::RACE);
                return true;
            }
            if (!ValidateRequest()) {
                return true;
            }

            auto& record = Request->Get()->Record;

            MoreData = !ProcessFlags(txc, KeepIndex, record.GetKeep(), NKikimrBlobDepot::EKeepState::Keep) ||
                !ProcessFlags(txc, DoNotKeepIndex, record.GetDoNotKeep(), NKikimrBlobDepot::EKeepState::DoNotKeep) ||
                !ProcessBarrier(txc);

            return true;
        }

        void Complete(const TActorContext&) override {
            YDB_LOG_DEBUG("TTxCollectGarbage::Complete",
                {"marker", "BDT78"},
                {"id", Self->GetLogId()},
                {"sender", Request->Sender},
                {"cookie", Request->Cookie},
                {"finished", Finished},
                {"moreData", MoreData});

            Self->Data->CommitTrash(this);

            if (Finished) { // do nothing, error has already been reported
            } else if (MoreData) { // resume processing in next transaction
                Self->Execute(std::make_unique<TTxCollectGarbage>(*this));
            } else {
                Finish(std::nullopt);
            }
            if (Admitted && !MoreData && !--Self->RecommissionGcInFlight) {
                Self->OnRecommissionGcDrained();
            }
        }

        bool ProcessFlags(TTransactionContext& txc, int& index,
                const NProtoBuf::RepeatedPtrField<NKikimrProto::TLogoBlobID>& items,
                NKikimrBlobDepot::EKeepState state) {
            NIceDb::TNiceDb db(txc.DB);
            for (; index < items.size() && MaxItems; ++index) {
                MaxItems -= Self->Data->UpdateKeepState(TData::TKey(LogoBlobIDFromLogoBlobID(items[index])), state, txc, this);
            }
            return index == items.size();
        }

        bool ProcessBarrier(TTransactionContext& txc) {
            const auto& record = Request->Get()->Record;
            if (!record.HasCollectGeneration() || !record.HasCollectStep()) {
                return true; // no barrier, nothing to do
            }

            const ui64 tabletId = record.GetTabletId();
            const ui8 channel = record.GetChannel();
            const bool hard = record.GetHard();
            const TGenStep genCtr(record.GetGeneration(), record.GetPerGenerationCounter());
            const TGenStep collectGenStep(record.GetCollectGeneration(), record.GetCollectStep());

            if (Self->DropBarriersOnTabletDeletion && Self->BlocksManager->IsTabletDeleted(tabletId)) {
                // A retry from Hive must not recreate a purged barrier.
                return true;
            }

            const auto key = std::make_tuple(tabletId, channel);
            TBarrier& barrier = Self->BarrierServer->Barriers[key];
            TGenStep& barrierGenCtr = hard ? barrier.HardGenCtr : barrier.SoftGenCtr;
            TGenStep& barrierGenStep = hard ? barrier.Hard : barrier.Soft;

            if (genCtr < barrierGenCtr) { // obsolete barrier command, just ignore the barrier
                return true;
            }

            Y_ABORT_UNLESS(barrierGenCtr <= genCtr);
            Y_ABORT_UNLESS(barrierGenStep <= collectGenStep);

            if (!Self->Data->OnBarrierShift(tabletId, channel, hard, barrierGenStep, collectGenStep, MaxItems, txc, this)) {
                return false;
            }

            barrierGenCtr = genCtr;
            barrierGenStep = collectGenStep;
            Self->TrackRecommissionBarrier(tabletId, channel);

            Self->BarrierServer->ValidateBlobInvariant(tabletId, channel);

            auto row = NIceDb::TNiceDb(txc.DB).Table<Schema::Barriers>().Key(tabletId, channel);
            if (hard) {
                row.Update(
                    NIceDb::TUpdate<Schema::Barriers::HardGenCtr>(ui64(genCtr)),
                    NIceDb::TUpdate<Schema::Barriers::Hard>(ui64(collectGenStep))
                );
            } else {
                row.Update(
                    NIceDb::TUpdate<Schema::Barriers::SoftGenCtr>(ui64(genCtr)),
                    NIceDb::TUpdate<Schema::Barriers::Soft>(ui64(collectGenStep))
                );
            }

            return true;
        }

        bool ValidateRequest() {
            const auto& record = Request->Get()->Record;

            const ui64 tabletId = record.GetTabletId();
            const ui32 generation = record.GetGeneration();
            const bool isCompleteDeletion = generation == Max<ui32>() &&
                                            record.GetPerGenerationCounter() == Max<ui32>() &&
                                            record.GetCollectGeneration() == Max<ui32>() &&
                                            record.GetCollectStep() == Max<ui32>();
            if (!record.GetIgnoreBlock() && !isCompleteDeletion && !Self->BlocksManager->CheckBlock(tabletId, generation)) {
                Finish("block race detected", NKikimrProto::BLOCKED);
                return false;
            }

            if (!record.HasCollectGeneration() && !record.HasCollectStep()) {
                return true;
            } else if (!record.HasCollectGeneration() || !record.HasCollectStep()) {
                Finish("incorrect CollectGeneration/CollectStep pair");
                return false;
            }

            const ui8 channel = record.GetChannel();
            const auto key = std::make_tuple(tabletId, channel);
            auto& barriers = Self->BarrierServer->Barriers;
            if (const auto it = barriers.find(key); it != barriers.end()) {
                // extract existing barrier record
                auto& barrier = it->second;
                const bool hard = record.GetHard();
                const TGenStep barrierGenCtr = hard ? barrier.HardGenCtr : barrier.SoftGenCtr;
                const TGenStep barrierGenStep = hard ? barrier.Hard : barrier.Soft;
                const TGenStep genCtr(record.GetGeneration(), record.GetPerGenerationCounter());
                const TGenStep collectGenStep(record.GetCollectGeneration(), record.GetCollectStep());

                // validate them
                if (genCtr < barrierGenCtr) {
                    if (barrierGenStep < collectGenStep) {
                        Finish("incorrect barrier sequence");
                        return false;
                    }
                } else if (genCtr == barrierGenCtr) {
                    if (barrierGenStep != collectGenStep) {
                        Finish("repeated command with different collect parameters received");
                        return false;
                    }
                } else if (collectGenStep < barrierGenStep) {
                    Finish("decreasing barrier");
                    return false;
                }
            }

            return true;
        }

        void Finish(std::optional<TString> error, std::optional<NKikimrProto::EReplyStatus> status = {}) {
            Y_ABORT_UNLESS(!Finished);
            auto [response, result] = TEvBlobDepot::MakeResponseFor(*Request, status.value_or(error ? NKikimrProto::ERROR :
                NKikimrProto::OK), std::move(error));
            if (status == NKikimrProto::RACE) {
                result->SetBridgeGroupGeneration(Self->Config.GetBridgeGroupGeneration());
            }
            YDB_LOG_DEBUG("TTxCollectGarbage::Finish",
                {"marker", "BDT82"},
                {"id", Self->GetLogId()},
                {"sender", Request->Sender},
                {"cookie", Request->Cookie},
                {"error", error});
            TActivationContext::Send(response.release());
            Finished = true;
        }
    };

    void TBlobDepot::TBarrierServer::AddBarrierOnLoad(ui64 tabletId, ui8 channel, TGenStep softGenCtr, TGenStep soft,
            TGenStep hardGenCtr, TGenStep hard) {
        Barriers[std::make_tuple(tabletId, channel)] = {
            .SoftGenCtr = softGenCtr,
            .Soft = soft,
            .HardGenCtr = hardGenCtr,
            .Hard = hard,
        };
    }

    bool TBlobDepot::TBarrierServer::AddBarrierOnDecommit(const TEvBlobStorage::TEvAssimilateResult::TBarrier& barrier,
            ui32& maxItems, NTabletFlatExecutor::TTransactionContext& txc, void *cookie) {
        if (Self->DropBarriersOnTabletDeletion && Self->BlocksManager->IsTabletDeleted(barrier.TabletId)) {
            // blocks are assimilated before any barrier, so we already know this tablet is gone and
            // none of its blobs will be taken in -- there is nothing for this barrier to guard
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);

        const auto key = std::make_tuple(barrier.TabletId, barrier.Channel);
        auto& current = Barriers[key];
#define DO(TYPE, HARD) \
        { \
            const TGenStep barrierGenCtr(barrier.TYPE.RecordGeneration, barrier.TYPE.PerGenerationCounter); \
            const TGenStep barrierCollect(barrier.TYPE.CollectGeneration, barrier.TYPE.CollectStep); \
            if (current.TYPE##GenCtr < barrierGenCtr) { \
                if (current.TYPE <= barrierCollect) { \
                    if (!Self->Data->OnBarrierShift(barrier.TabletId, barrier.Channel, HARD, current.TYPE, \
                            barrierCollect, maxItems, txc, cookie)) { \
                        return false; \
                    } \
                    current.TYPE##GenCtr = barrierGenCtr; \
                    current.TYPE = barrierCollect; \
                    db.Table<Schema::Barriers>().Key(barrier.TabletId, barrier.Channel).Update( \
                        NIceDb::TUpdate<Schema::Barriers::TYPE##GenCtr>(ui64(barrierGenCtr)), \
                        NIceDb::TUpdate<Schema::Barriers::TYPE>(ui64(barrierCollect)) \
                    ); \
                    YDB_LOG_DEBUG("replaced " #TYPE " barrier through decommission", \
                        {"Marker", "BDT45"}, \
                        {"TabletId", barrier.TabletId}, \
                        {"Channel", int(barrier.Channel)}, \
                        {"GenCtr", current.TYPE##GenCtr}, \
                        {"Collect", current.TYPE}, \
                        {"Barrier", barrier}); \
                } else { \
                    YDB_LOG_ERROR("decreasing " #TYPE " barrier through decommission", \
                        {"Marker", "BDT36"}, \
                        {"TabletId", barrier.TabletId}, \
                        {"Channel", int(barrier.Channel)}, \
                        {"GenCtr", current.TYPE##GenCtr}, \
                        {"Collect", current.TYPE}, \
                        {"Barrier", barrier}); \
                } \
            } else if (current.TYPE##GenCtr == barrierGenCtr && current.TYPE != barrierCollect) { \
                YDB_LOG_ERROR("barrier value mismatch through decommission", \
                    {"Marker", "BDT43"}, \
                    {"TabletId", barrier.TabletId}, \
                    {"Channel", int(barrier.Channel)}, \
                    {"GenCtr", current.TYPE##GenCtr}, \
                    {"Collect", current.TYPE}, \
                    {"Barrier", barrier}); \
            } \
        }

        DO(Hard, true)
        DO(Soft, false)

        Self->BarrierServer->ValidateBlobInvariant(barrier.TabletId, barrier.Channel);

        return true;
    }

    void TBlobDepot::TBarrierServer::Handle(TEvBlobDepot::TEvCollectGarbage::TPtr ev) {
        const auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG("TBarrierServer::Handle(TEvCollectGarbage)",
            {"marker", "BDT74"},
            {"id", Self->GetLogId()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie},
            {"msg", record});
        if (Self->Data->IsLoaded()) {
            Self->Execute(std::make_unique<TTxCollectGarbage>(Self,
                std::unique_ptr<TEvBlobDepot::TEvCollectGarbage::THandle>(ev.Release())));
        } else {
            PendingRequests.emplace_back(ev.Release());
        }
    }

    void TBlobDepot::TBarrierServer::GetBlobBarrierRelation(TLogoBlobID id, bool *underSoft, bool *underHard) const {
        if (Self->BlocksManager->IsTabletDeleted(id.TabletID())) {
            // the tablet has been deleted for good, so every channel of it counts as fully collected
            // even though we may never see the matching hard barrier
            *underSoft = *underHard = true;
            return;
        }
        const auto it = Barriers.find(std::make_tuple(id.TabletID(), id.Channel()));
        const TGenStep genStep(id);
        *underSoft = it == Barriers.end() ? false : genStep <= it->second.Soft;
        *underHard = it == Barriers.end() ? false : genStep <= it->second.Hard;
    }

    void TBlobDepot::TBarrierServer::OnDataLoaded() {
        for (auto& ev : std::exchange(PendingRequests, {})) {
            Self->Execute(std::make_unique<TTxCollectGarbage>(Self, std::move(ev)));
        }
    }

    void TBlobDepot::TBarrierServer::OnTabletDeleted(ui64 tabletId, NTabletFlatExecutor::TTransactionContext& txc) {
        NIceDb::TNiceDb db(txc.DB);
        for (ui32 index = 0; index <= Max<ui8>(); ++index) {
            const ui8 channel = index;
            if (Barriers.erase(std::make_tuple(tabletId, channel))) {
                db.Table<Schema::Barriers>().Key(tabletId, channel).Delete();
            }
        }
    }

    void TBlobDepot::TBarrierServer::ValidateBlobInvariant(ui64 tabletId, ui8 channel) {
#ifndef NDEBUG
        for (const bool hard : {true, false}) {
            const auto it = Barriers.find(std::make_tuple(tabletId, channel));
            Y_ABORT_UNLESS(it != Barriers.end());
            const TBarrier& barrier = it->second;
            const TGenStep& barrierGenStep = hard ? barrier.Hard : barrier.Soft;
            const TData::TKey first(TLogoBlobID(tabletId, 0, 0, channel, 0, 0));
            const TData::TKey last(TLogoBlobID(tabletId, barrierGenStep.Generation(), barrierGenStep.Step(),
                channel, TLogoBlobID::MaxBlobSize, TLogoBlobID::MaxCookie, TLogoBlobID::MaxPartId,
                TLogoBlobID::MaxCrcMode));

            TData::TScanRange r{first, last, TData::EScanFlags::INCLUDE_BEGIN | TData::EScanFlags::INCLUDE_END};
            Self->Data->ScanRange(r, nullptr, nullptr, [&](const TData::TKey& key, const TData::TValue& value) {
                // there must be no blobs under the hard barrier and no blobs with mode other than Keep under the soft one
                Y_VERIFY_S(!hard && value.KeepState == NKikimrBlobDepot::EKeepState::Keep, "Key# " << key.ToString()
                    << " Value# " << value.ToString());
                return true;
            });
        }
#   if 0
        TData::TScanRange r{TData::TKey::Min(), TData::TKey::Max()};
        Self->Data->ScanRange(r, nullptr, nullptr, [&](const TData::TKey& key, const TData::TValue& value) {
            bool underSoft, underHard;
            Self->BarrierServer->GetBlobBarrierRelation(key.GetBlobId(), &underSoft, &underHard);
            Y_ABORT_UNLESS(!underHard && (!underSoft || value.KeepState == NKikimrBlobDepot::EKeepState::Keep));
            return true;
        });
#   endif
#else
        Y_UNUSED(tabletId);
        Y_UNUSED(channel);
#endif
    }

} // NKikimr::NBlobDepot
