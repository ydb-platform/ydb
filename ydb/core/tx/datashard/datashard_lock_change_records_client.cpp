#include "datashard_lock_change_records_client.h"
#include "datashard_impl.h"

#include <ydb/core/base/tablet_pipecache.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr::NDataShard {

    namespace {

    class TLockChangeRecordsClient
        : public TActorBootstrapped<TLockChangeRecordsClient>
    {
        using TEvPrivate = TDataShard::TEvPrivate;

    public:
        TLockChangeRecordsClient(
                TActorId owner,
                ui64 srcTabletId,
                ui64 dstTabletId,
                const NKikimrTxDataShard::TLockChangeRecordsCursor& cursor)
            : Owner(owner)
            , SrcTabletId(srcTabletId)
            , DstTabletId(dstTabletId)
            , Cursor(cursor)
            , PipeCache(MakePipePerNodeCacheID(false))
        { }

        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::TX_DATASHARD_SOURCE_OFFSETS_CLIENT;
        }

        void Bootstrap() {
            Become(&TThis::StateWork);
            SendRequest();
        }

        void PassAway() override {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(0));
            TActorBootstrapped::PassAway();
        }

    private:
        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                sFunc(TEvents::TEvPoison, PassAway);
                sFunc(TEvPipeCache::TEvDeliveryProblem, ScheduleRetry);
                hFunc(TEvents::TEvWakeup, Handle);
                hFunc(TEvDataShard::TEvLockChangeRecords, Handle);
            }
        }

        void SendRequest() {
            auto request = MakeHolder<TEvDataShard::TEvGetLockChangeRecords>();
            request->Record.SetReadId(++CurrentReadId);
            request->Record.SetDstTabletId(DstTabletId);
            *request->Record.MutableCursor() = Cursor;
            YDB_LOG_DEBUG("Requesting lock change records from srcTablet",
                {"tabletId", DstTabletId},
                {"srcTabletId", SrcTabletId},
                {"readId", CurrentReadId});
            Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SrcTabletId, true));
        }

        void ScheduleRetry() {
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup(CurrentReadId));
        }

        void Handle(TEvents::TEvWakeup::TPtr& ev) {
            if (ev->Get()->Tag == CurrentReadId) {
                SendRequest();
            }
        }

        void Handle(TEvDataShard::TEvLockChangeRecords::TPtr& ev) {
            auto& response = ev->Get()->Record;
            if (response.GetReadId() != CurrentReadId) {
                return;
            }
            if (response.GetStatus() == NKikimrTxDataShard::TEvLockChangeRecords::WRONG_SHARD_STATE) {
                YDB_LOG_WARN("srcTablet is not ready to send lock change records, retrying",
                    {"tabletId", DstTabletId},
                    {"srcTabletId", SrcTabletId});
                ScheduleRetry();
                return;
            }
            Send(Owner, new TEvPrivate::TEvLockChangeRecordsPage(SrcTabletId, std::move(*response.MutablePage())));
            PassAway();
        }

    private:
        const TActorId Owner;
        const ui64 SrcTabletId;
        const ui64 DstTabletId;
        const NKikimrTxDataShard::TLockChangeRecordsCursor Cursor;
        const TActorId PipeCache;
        ui64 CurrentReadId = 0;
    };

    }

    IActor* CreateLockChangeRecordsClient(
            TActorId owner,
            ui64 srcTabletId,
            ui64 dstTabletId,
            const NKikimrTxDataShard::TLockChangeRecordsCursor& cursor)
    {
        return new TLockChangeRecordsClient(owner, srcTabletId, dstTabletId, cursor);
    }

} // namespace NKikimr::NDataShard

#undef YDB_LOG_THIS_FILE_COMPONENT
