#include "columnshard_impl.h"

#include <ydb/core/base/path.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

class TTxPersistSubDomainOutOfSpace: public NTabletFlatExecutor::TTransactionBase<TColumnShard> {
public:
    TTxPersistSubDomainOutOfSpace(TColumnShard* self, bool outOfSpace, bool smallBlobsQuotaExceeded)
        : TTransactionBase(self)
        , OutOfSpace(outOfSpace)
        , SmallBlobsQuotaExceeded(smallBlobsQuotaExceeded)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_PERSIST_SUBDOMAIN_OUT_OF_SPACE;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);

        if (Self->SpaceWatcher->SubDomainOutOfSpace != OutOfSpace) {
            Schema::SaveSpecialValue(db, Schema::EValueIds::SubDomainOutOfSpace, ui64(OutOfSpace ? 1 : 0));
            Self->SpaceWatcher->SubDomainOutOfSpace = OutOfSpace;
        }
        if (Self->SpaceWatcher->SubDomainSmallBlobsQuotaExceeded != SmallBlobsQuotaExceeded) {
            Schema::SaveSpecialValue(db, Schema::EValueIds::SubDomainSmallBlobsQuotaExceeded, ui64(SmallBlobsQuotaExceeded ? 1 : 0));
            Self->SpaceWatcher->SubDomainSmallBlobsQuotaExceeded = SmallBlobsQuotaExceeded;
        }

        return true;
    }

    void Complete(const TActorContext&) override {
        // nothing
    }

private:
    const bool OutOfSpace;
    const bool SmallBlobsQuotaExceeded;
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
    const auto& domain = msg->Result->GetPathDescription().GetDomainDescription();
    const auto domainKey = TPathId::FromDomainKey(domain.GetDomainKey());
    const bool serverless = domain.HasResourcesDomainKey() && TPathId::FromDomainKey(domain.GetResourcesDomainKey()) != domainKey;
    if (const TString databaseId = CreateDatabaseId(msg->Path, serverless, domainKey); databaseId != DatabaseId) {
        const bool firstDatabaseId = DatabaseId.empty();
        DatabaseId = databaseId;
        TrackedCompactionPool.clear();
        // A pooled compaction waits for the database of its pool.
        if (firstDatabaseId && CurrentStateFunc() == &TThis::StateWork && TablesManager.HasPrimaryIndex() && GetCompactionPool()) {
            SetupCompaction({});
        }
    }
    const auto& domainState = domain.GetDomainState();
    const bool outOfSpace = domainState.GetDiskQuotaExceeded();
    const bool smallBlobsQuotaExceeded = domainState.GetSmallBlobsQuotaExceeded();

    Execute(new TTxPersistSubDomainOutOfSpace(this, outOfSpace, smallBlobsQuotaExceeded), ctx);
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
