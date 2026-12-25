#include "columnshard_impl.h"

#include <ydb/core/base/subdomain.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

class TTxPersistSubDomainOutOfSpace: public NTabletFlatExecutor::TTransactionBase<TColumnShard> {
public:
    TTxPersistSubDomainOutOfSpace(TColumnShard* self, const NKikimrSubDomains::TDomainState& state)
        : TTransactionBase(self)
    {
        const auto [quota, storage] = GetDatabaseSpaceErrors(state);
        const bool combined = state.GetStorageSpaceExhausted() && !storage;
        OutOfSpace = quota || storage;
        DiskQuotaExceeded = quota && !combined;
        StorageSpaceExhausted = storage;
        SmallBlobsQuotaExceeded = state.GetSmallBlobsQuotaExceeded();
    }

    TTxType GetTxType() const override {
        return TXTYPE_PERSIST_SUBDOMAIN_OUT_OF_SPACE;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);

        const auto saveFlag = [&db](Schema::EValueIds key, bool& current, bool value) {
            if (current != value) {
                Schema::SaveSpecialValue(db, key, value);
                current = value;
            }
        };
        auto& watcher = *Self->SpaceWatcher;
        saveFlag(Schema::EValueIds::SubDomainOutOfSpace, watcher.SubDomainOutOfSpace, OutOfSpace);
        saveFlag(Schema::EValueIds::SubDomainDiskQuotaExceeded, watcher.SubDomainDiskQuotaExceeded, DiskQuotaExceeded);
        saveFlag(Schema::EValueIds::SubDomainStorageSpaceExhausted, watcher.SubDomainStorageSpaceExhausted, StorageSpaceExhausted);
        saveFlag(Schema::EValueIds::SubDomainSmallBlobsQuotaExceeded, watcher.SubDomainSmallBlobsQuotaExceeded, SmallBlobsQuotaExceeded);

        return true;
    }

    void Complete(const TActorContext&) override {
        // nothing
    }

private:
    bool OutOfSpace;
    bool DiskQuotaExceeded;
    bool StorageSpaceExhausted;
    bool SmallBlobsQuotaExceeded;
};

class TTxPersistSubDomainPathId: public NTabletFlatExecutor::TTransactionBase<TColumnShard> {
public:
    TTxPersistSubDomainPathId(TColumnShard* self, ui64 localPathId)
        : TTransactionBase(self)
        , LocalPathId(localPathId)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_PERSIST_SUBDOMAIN_PATH_ID;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (!Self->SpaceWatcher->SubDomainPathId) {
            Self->SpaceWatcher->PersistSubDomainPathId(LocalPathId, txc);
            Self->SpaceWatcher->StartWatchingSubDomainPathId();
        }
        return true;
    }

    void Complete(const TActorContext&) override {
        // nothing
    }

private:
    const ui64 LocalPathId;
};

void TSpaceWatcher::PersistSubDomainPathId(ui64 localPathId, NTabletFlatExecutor::TTransactionContext& txc) {
    SubDomainPathId = localPathId;
    NIceDb::TNiceDb db(txc.DB);
    Schema::SaveSpecialValue(db, Schema::EValueIds::SubDomainLocalPathId, localPathId);
}

void TSpaceWatcher::StopWatchingSubDomainPathId() {
    if (WatchingSubDomainPathId) {
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove());
        WatchingSubDomainPathId.reset();
    }
}

void TSpaceWatcher::StartWatchingSubDomainPathId() {
    if (!SubDomainPathId) {
        return;
    }

    if (!WatchingSubDomainPathId) {
        YDB_LOG_DEBUG("",
            {"startedWatchingSubdomain", *SubDomainPathId});
        Self->Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(TPathId(Self->CurrentSchemeShardId, *SubDomainPathId)));
        WatchingSubDomainPathId = *SubDomainPathId;
    }
}

void TSpaceWatcher::Handle(NActors::TEvents::TEvPoison::TPtr&, const TActorContext& ctx) {
    Die(ctx);
}

void TColumnShard::Handle(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev, const TActorContext& ctx) {
    const auto* msg = ev->Get();
    YDB_LOG_DEBUG("",
        {"notifySubdomain", msg->PathId});
    const auto& domainState = msg->Result->GetPathDescription().GetDomainDescription().GetDomainState();
    Execute(new TTxPersistSubDomainOutOfSpace(this, domainState), ctx);
}

void TColumnShard::Handle(TEvTxProxySchemeCache::TEvWatchNotifyUnavailable::TPtr& ev, const TActorContext& ctx) {
    const auto* msg = ev->Get();
    YDB_LOG_DEBUG("",
        {"event", "scheme shard unavailable, will restart to try again"},
        {"pathId", msg->PathId});
    // This event may arrive while the tablet is still in StateInit, with init transactions
    // in flight. HandlePoison detaches the executor first (so those transactions stop
    // calling back into this object) and then dies - unlike a bare Die(), which would
    // leave the executor running against freed memory.
    HandlePoison(ctx);
}

static constexpr TDuration MaxFindSubDomainPathIdDelay = TDuration::Minutes(10);

void TSpaceWatcher::StartFindSubDomainPathId(bool delayFirstRequest) {
    if (!FindSubDomainPathIdActor && Self->CurrentSchemeShardId != 0 && (!SubDomainPathId)) {
        FindSubDomainPathIdActor = Register(CreateFindSubDomainPathIdActor(
            SelfId(), Self->TabletID(), Self->CurrentSchemeShardId, delayFirstRequest, MaxFindSubDomainPathIdDelay));
    }
}

void TSpaceWatcher::Handle(NSchemeShard::TEvSchemeShard::TEvSubDomainPathIdFound::TPtr& ev, const TActorContext& ctx) {
    const auto* msg = ev->Get();
    if (FindSubDomainPathIdActor == ev->Sender) {
        FindSubDomainPathIdActor = {};
    }
    YDB_LOG_INFO("",
        {"event", "subdomain_found"},
        {"schemeShardId", msg->SchemeShardId},
        {"localPathId", msg->LocalPathId});
    Self->Execute(new TTxPersistSubDomainPathId(Self, msg->LocalPathId), ctx);
}

}   // namespace NKikimr::NColumnShard
