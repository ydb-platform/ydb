#pragma once

#include "console.h"
#include "defs.h"

#include <ydb/core/protos/console_tenant.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/public/api/protos/ydb_cms.pb.h>

#include <util/generic/hash.h>
#include <util/generic/set.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NConsole {

class TTenantsManager;

// Owns durable operation history and disposable runtime state. Uses Console's
// existing tenant transaction queue; it has no actor or executor of its own.
class TDatabaseReadOnlyOperations {
    using TOperation = NKikimrConsole::TDatabaseReadOnlyOperation;
    using TTransactionContext = NTabletFlatExecutor::TTransactionContext;

    struct TActiveOperation {
        TActorId Worker;
        std::optional<Ydb::Cms::DatabaseReadOnlyMetadata> Progress;
        TVector<TActorId> Subscribers;
    };

    class TTxFinish;

public:
    static constexpr size_t HistoryLimit = 20;

    explicit TDatabaseReadOnlyOperations(TTenantsManager& owner);
    TDatabaseReadOnlyOperations(const TDatabaseReadOnlyOperations&) = delete;
    TDatabaseReadOnlyOperations& operator=(const TDatabaseReadOnlyOperations&) = delete;

    void ClearState();
    void Detach();
    bool DbLoadState(TTransactionContext& txc);
    void Resume(const TActorContext& ctx);

    ui64 GetNextEpoch() const { return NextEpoch; }
    const TOperation& Get(ui64 epoch) const;
    const TOperation* Find(ui64 epoch) const;
    const TOperation* FindByIdempotencyKey(const TPathId& domainId, const TString& key) const;
    bool IsPending(ui64 epoch) const;
    bool BlocksModifications(ui64 epoch) const;
    void FillOperation(ui64 epoch, Ydb::Operations::Operation& result) const;
    void Subscribe(ui64 epoch, const TActorId& subscriber);

    void DbStore(const TOperation& operation, TTransactionContext& txc) const;
    void DbStoreNew(const TOperation& operation, TTransactionContext& txc) const;
    TVector<ui64> DbPrune(const TPathId& domainId, size_t keepCount, TTransactionContext& txc) const;

    // Called only after the transaction persisting these changes commits.
    void PublishNew(TOperation operation, const TVector<ui64>& removed, const TActorContext& ctx);
    void PublishFinished(const TOperation& operation, const TActorContext& ctx);
    void RemoveOperations(const TVector<ui64>& epochs);

    void Handle(NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult::TPtr& ev, const TActorContext& ctx);

private:
    void Index(const TOperation& operation);
    void Start(ui64 epoch, const TActorContext& ctx);
    void FinishActive(ui64 epoch, const TActorContext& ctx);

    TTenantsManager& Owner;
    ui64 NextEpoch = 1;
    THashMap<ui64, TOperation> Operations;
    THashMap<TPathId, TSet<ui64>> History;
    THashMap<std::pair<TPathId, TString>, ui64> IdempotencyKeys;
    THashMap<ui64, TActiveOperation> ActiveOperations;
};

} // namespace NKikimr::NConsole
