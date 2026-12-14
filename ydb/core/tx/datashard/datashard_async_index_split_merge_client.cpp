#include "datashard_impl.h"

#include <ydb/core/base/tablet_pipecache.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

namespace {

class TAsyncIndexChangesClient
    : public TActorBootstrapped<TAsyncIndexChangesClient>
{
    using TEvPrivate = TDataShard::TEvPrivate;

public:
    TAsyncIndexChangesClient(
            TActorId owner,
            ui64 srcTabletId,
            ui64 dstTabletId,
            const TPathId& pathId,
            const NKikimrTxDataShard::TAsyncIndexChangesPosition& from)
        : Owner(owner)
        , SrcTabletId(srcTabletId)
        , DstTabletId(dstTabletId)
        , PathId(pathId)
        , From(from)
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
            sFunc(TEvPipeCache::TEvDeliveryProblem, SendRequest);
            hFunc(TEvents::TEvWakeup, Handle);
            hFunc(TEvDataShard::TEvAsyncIndexChanges, Handle);
        }
    }

    void SendRequest() {
        auto req = MakeHolder<TEvDataShard::TEvGetAsyncIndexChanges>();
        req->Record.SetReadId(++CurrentReadId);
        req->Record.SetDstTabletId(DstTabletId);
        *req->Record.MutableFrom() = From;
        YDB_LOG_DEBUG("Requesting async index changes from srcTablet",
            {"tabletId", DstTabletId},
            {"srcTabletId", SrcTabletId},
            {"pathId", PathId},
            {"readId", CurrentReadId});
        Send(PipeCache, new TEvPipeCache::TEvForward(req.Release(), SrcTabletId, true));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == CurrentReadId) {
            SendRequest();
        }
    }

    void Handle(TEvDataShard::TEvAsyncIndexChanges::TPtr& ev) {
        auto& page = ev->Get()->Record;
        if (page.GetReadId() != CurrentReadId) {
            return;
        }
        if (page.GetStatus() == NKikimrTxDataShard::TEvAsyncIndexChanges::WRONG_SHARD_STATE) {
            YDB_LOG_WARN("srcTablet is not ready to send async index changes, retrying",
                {"tabletId", DstTabletId},
                {"srcTabletId", SrcTabletId},
                {"pathId", PathId});
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup(CurrentReadId));
            return;
        }
        const bool hasChangeWithoutWriteTx = AnyOf(page.GetChanges(), [](const auto& change) {
            return change.GetWriteTxId() == 0;
        });
        if (hasChangeWithoutWriteTx || !page.HasNext()) {
            YDB_LOG_WARN("Rejecting malformed async index changes from srcTablet, requesting them again",
                {"tabletId", DstTabletId},
                {"srcTabletId", SrcTabletId},
                {"pathId", PathId});
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup(CurrentReadId));
            return;
        }
        Send(Owner, new TEvPrivate::TEvAsyncIndexChanges(SrcTabletId, PathId, std::move(page)));
        PassAway();
    }

private:
    const TActorId Owner;
    const ui64 SrcTabletId;
    const ui64 DstTabletId;
    const TPathId PathId;
    const NKikimrTxDataShard::TAsyncIndexChangesPosition From;
    const TActorId PipeCache;
    ui64 CurrentReadId = 0;
};

}

void TDataShard::RequestAsyncIndexChangesFromSrc(
        ui64 srcTabletId,
        const TPathId& pathId,
        const NKikimrTxDataShard::TAsyncIndexChangesPosition& from)
{
    Actors.insert(RegisterWithSameMailbox(new TAsyncIndexChangesClient(SelfId(), srcTabletId, TabletID(), pathId, from)));
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
