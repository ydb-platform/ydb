#include "datashard_impl.h"

#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/base/subdomain.h>
#include <ydb/core/tx/data_events/common/error_codes.h>

#include <util/random/random.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

static constexpr TDuration MaxFindSubDomainPathIdDelay = TDuration::Minutes(10);

void TDataShard::StopFindSubDomainPathId() {
    if (FindSubDomainPathIdActor) {
        Send(FindSubDomainPathIdActor, new TEvents::TEvPoison);
        FindSubDomainPathIdActor = { };
    }
}

void TDataShard::StartFindSubDomainPathId(bool delayFirstRequest) {
    if (!FindSubDomainPathIdActor &&
        CurrentSchemeShardId != 0 &&
        CurrentSchemeShardId != INVALID_TABLET_ID &&
        (!SubDomainPathId || SubDomainPathId->OwnerId != CurrentSchemeShardId))
    {
        FindSubDomainPathIdActor = Register(CreateFindSubDomainPathIdActor(SelfId(), TabletID(), CurrentSchemeShardId, delayFirstRequest, MaxFindSubDomainPathIdDelay));
    }
}

class TDataShard::TTxPersistSubDomainPathId : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
public:
    TTxPersistSubDomainPathId(TDataShard* self, ui64 schemeShardId, ui64 localPathId)
        : TTransactionBase(self)
        , SchemeShardId(schemeShardId)
        , LocalPathId(localPathId)
    { }

    TTxType GetTxType() const override { return TXTYPE_PERSIST_SUBDOMAIN_PATH_ID; }

    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (Self->CurrentSchemeShardId == SchemeShardId &&
            !Self->SubDomainPathId || Self->SubDomainPathId->OwnerId != SchemeShardId)
        {
            Self->PersistSubDomainPathId(SchemeShardId, LocalPathId, txc);
            Self->StartWatchingSubDomainPathId();
        }
        return true;
    }

    void Complete(const TActorContext&) override {
        // nothing
    }

private:
    const ui64 SchemeShardId;
    const ui64 LocalPathId;
};

void TDataShard::Handle(NSchemeShard::TEvSchemeShard::TEvSubDomainPathIdFound::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_DEBUG("Handle TEvSubDomainPathIdFound",
        {"ev", ev->Get()->ToString()});
    const auto* msg = ev->Get();

    if (FindSubDomainPathIdActor == ev->Sender) {
        FindSubDomainPathIdActor = { };
    }

    Execute(new TTxPersistSubDomainPathId(this, msg->SchemeShardId, msg->LocalPathId), ctx);
}

bool TDataShard::NeedToWatchSubDomainPathId() {
    switch (State) {
        case TShardState::WaitScheme:
            if (TransQueue.GetSchemaOperations().empty()) {
                // We cannot watch subdomain state until the first schema operation arrives
                return false;
            }

            // We start watching when storing the first schema operation
            return true;

        case TShardState::Ready:
            return true;

        case TShardState::Frozen:
            // While frozen shards are readonly they may unfreeze at any time
            // and need to know current subdomain state
            return true;

        case TShardState::SplitDstReceivingSnapshot:
            // We start watching as soon as split destination is initialized
            return true;

        case TShardState::SplitSrcWaitForNoTxInFlight:
        case TShardState::SplitSrcMakeSnapshot:
        case TShardState::SplitSrcSendingSnapshot:
        case TShardState::SplitSrcWaitForPartitioningChanged:
            // These are terminal states, and shard will move into PreOffline
            // eventually, so watching subdomain state may not be relevant.
            // However it may affect error messages, so it's better to keep
            // watching.
            return true;

        case TShardState::PreOffline:
        case TShardState::Offline:
            // Shard is waiting to be deleted and subdomain state is not
            // relevant anyway. Additinally we may have some ancient shards
            // which have been laying dormant, and we don't want they to
            // suddently wake up
            return false;

        case TShardState::Readonly:
            // Followers cannot watch subdomain state
            return false;

        default:
            // It may not be safe to watch in unexpected states
            return false;
    }
}

void TDataShard::StopWatchingSubDomainPathId() {
    if (WatchingSubDomainPathId) {
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove());
        WatchingSubDomainPathId.reset();
    }
}

void TDataShard::StartWatchingSubDomainPathId() {
    if (!SubDomainPathId || SubDomainPathId->OwnerId != CurrentSchemeShardId) {
        return;
    }

    if (WatchingSubDomainPathId && *WatchingSubDomainPathId != *SubDomainPathId) {
        StopWatchingSubDomainPathId();
    }

    if (!WatchingSubDomainPathId) {
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(*SubDomainPathId));
        WatchingSubDomainPathId = *SubDomainPathId;
    }
}

TString TDataShard::RecordSubDomainSpaceRejection(bool dataEvent) const {
    const bool quota = IsSubDomainDiskQuotaExceeded();
    const bool storage = IsSubDomainStorageSpaceExhausted();
    IncCounter(COUNTER_DATABASE_SPACE_REJECTED);
    if (quota || !storage) {
        IncCounter(dataEvent ? COUNTER_WRITE_DATABASE_DISK_SPACE_QUOTA_EXCEEDED : COUNTER_PREPARE_DATABASE_DISK_SPACE_QUOTA_EXCEEDED);
    }
    if (storage) {
        IncCounter(dataEvent ? COUNTER_WRITE_DATABASE_STORAGE_SPACE_EXHAUSTED : COUNTER_PREPARE_DATABASE_STORAGE_SPACE_EXHAUSTED);
    }
    if (!quota && !storage) {
        return "Cannot perform writes: database is out of disk space";
    }
    return NKikimr::NEvWrite::NErrorCodes::DatabaseSpaceErrorMessage(quota, storage);
}

class TDataShard::TTxPersistSubDomainOutOfSpace : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
public:
    TTxPersistSubDomainOutOfSpace(TDataShard* self, bool outOfSpace, ui64 reasons)
        : TTransactionBase(self)
        , OutOfSpace(outOfSpace)
        , Reasons(reasons)
    { }

    TTxType GetTxType() const override { return TXTYPE_PERSIST_SUBDOMAIN_OUT_OF_SPACE; }

    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);

        if (Self->SubDomainOutOfSpace != OutOfSpace || Self->SubDomainSpaceReasons != Reasons) {
            Self->PersistSys(db, Schema::Sys_SubDomainOutOfSpace, OutOfSpace);
            Self->PersistSys(db, Schema::Sys_SubDomainSpaceReasons, Reasons);
            Self->PersistSys(db, Schema::Sys_SubDomainSpaceReasonsGeneration, Self->Generation());
            Self->SubDomainOutOfSpace = OutOfSpace;
            Self->SubDomainSpaceReasons = Reasons;
        }

        return true;
    }

    void Complete(const TActorContext&) override {
        Self->AbortDirectImportsForSpace();
    }

private:
    const bool OutOfSpace;
    const ui64 Reasons;
};

class TDataShard::TTxPersistSubDomainTablesMetricsLevel : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
public:
    TTxPersistSubDomainTablesMetricsLevel(TDataShard* self, NKikimrSchemeOp::TTableDetailedMetricsSettings::EMetricsLevel level)
        : TTransactionBase(self)
        , Level(level)
    { }

    TTxType GetTxType() const override { return TXTYPE_PERSIST_SUBDOMAIN_TABLES_METRICS_LEVEL; }

    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);

        if (Self->SubDomainTablesMetricsLevel != Level) {
            Self->PersistSys(db, Schema::Sys_SubDomainTablesMetricsLevel, ui64(Level));
            Self->SubDomainTablesMetricsLevel = Level;
        }

        return true;
    }

    void Complete(const TActorContext&) override {
        // nothing
    }

private:
    const NKikimrSchemeOp::TTableDetailedMetricsSettings::EMetricsLevel Level;
};

void TDataShard::Handle(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev, const TActorContext& ctx) {
    const auto* msg = ev->Get();
    if (SubDomainPathId && msg->PathId == *SubDomainPathId) {
        const auto& domainDescription = msg->Result->GetPathDescription().GetDomainDescription();

        const auto& state = domainDescription.GetDomainState();
        const auto [quota, storage] = GetDatabaseSpaceErrors(state);
        const bool outOfSpace = quota || storage;
        const ui64 reasons = state.GetStorageSpaceExhausted() && !storage
            ? 0
            : (quota ? DiskQuotaExceeded : 0) | (storage ? StorageSpaceExhausted : 0);

        YDB_LOG_DEBUG_CTX(ctx, "Discovered subdomain state",
            {"pathId", msg->PathId},
            {"outOfSpace", outOfSpace},
            {"spaceReasons", reasons},
            {"tabletId", TabletID()});

        Execute(new TTxPersistSubDomainOutOfSpace(this, outOfSpace, reasons), ctx);

        // Persisted so that a restart keeps emitting detailed metrics without
        // waiting for the next subdomain publish.
        const auto tablesMetricsLevel = domainDescription.GetTablesMetricsLevel();

        if (tablesMetricsLevel != SubDomainTablesMetricsLevel) {
            LOG_DEBUG_S(ctx, NKikimrServices::TX_DATASHARD,
                "Discovered subdomain " << msg->PathId << " tablesMetricsLevel = "
                << NKikimrSchemeOp::TTableDetailedMetricsSettings::EMetricsLevel_Name(tablesMetricsLevel)
                << " at datashard " << TabletID());

            Execute(new TTxPersistSubDomainTablesMetricsLevel(this, tablesMetricsLevel), ctx);
        }
    }
}

} // namespace NDataShard
} // namespace NKikimr


#undef YDB_LOG_THIS_FILE_COMPONENT

