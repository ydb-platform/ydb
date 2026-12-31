#pragma once

#include "datashard.h"

#include "operation.h"
#include "key_validator.h"
#include "datashard_user_db.h"
#include "volatile_tx.h"

#include <ydb/core/engine/minikql/minikql_engine_host.h>
#include <ydb/core/protos/query_stats.pb.h>
#include <ydb/core/tx/locks/locks_db.h>

#include <util/generic/ptr.h>

#include <optional>

namespace NKikimr {
namespace NDataShard {

void KqpSetTxLocksKeys(
    const NKikimrDataEvents::TKqpLocks& locks, const TSysLocks& sysLocks,
    TKeyValidator& keyValidator, bool allowAncestorLocks);

void KqpPrepareInReadsets(TInputOpData::TInReadSets& inReadSets,
    const NKikimrDataEvents::TKqpLocks& kqpLocks, ui64 tabletId);

std::tuple<bool, TVector<NKikimrDataEvents::TLock>> KqpValidateLocks(
    TSysLocks& sysLocks, const NKikimrDataEvents::TKqpLocks* kqpLocks,
    bool useGenericReadSets, const TInputOpData::TInReadSets& inReadSets,
    bool allowAncestorLocks, bool requireReadOnlyLocks, bool isRetryableCommit, bool rejectOptimisticLocks);
std::tuple<EVolatileReadSetDecision, TVector<NKikimrDataEvents::TLock>> KqpValidateVolatileTx(
    TSysLocks& sysLocks, const NKikimrDataEvents::TKqpLocks* kqpLocks,
    bool useGenericReadSets, ui64 txId, ui64 planStep, ui64 commitId,
    const TVector<NKikimrTx::TEvReadSet>& delayedInReadSets,
    TInputOpData::TAwaitingDecisions& awaitingDecisions, TOutputOpData::TOutReadSets& outReadSets,
    bool allowAncestorLocks, bool requireReadOnlyLocks);
void KqpFillOutReadSets(
    TOutputOpData::TOutReadSets& outReadSets, const NKikimrDataEvents::TKqpLocks* kqpLocks,
    NKikimrTx::TReadSetData::EDecision decision, ui64 origin);
void KqpFillOutReadSets(
    TOutputOpData::TOutReadSets& outReadSets, const NKikimrDataEvents::TKqpLocks& kqpLocks,
    bool useGenericReadSets, TSysLocks& sysLocks, bool allowAncestorLocks, bool requireReadOnlyLocks);


bool KqpLocksHasArbiter(const NKikimrDataEvents::TKqpLocks* kqpLocks);
bool KqpLocksIsArbiter(ui64 tabletId, const NKikimrDataEvents::TKqpLocks* kqpLocks);

void KqpEraseLocks(
    const NKikimrDataEvents::TKqpLocks* kqpLocks, TSysLocks& sysLocks, bool allowAncestorLocks);
TVector<ui64> KqpCommitLocks(
    const NKikimrDataEvents::TKqpLocks* kqpLocks, TSysLocks& sysLocks,
    IDataShardUserDb& userDb, bool allowAncestorLocks, bool retainLocks);

void KqpUpdateDataShardStatCounters(TDataShard& dataShard, const NMiniKQL::TEngineHostCounters& counters);

void KqpFillTxStats(TDataShard& dataShard, const NMiniKQL::TEngineHostCounters& counters, NKikimrQueryStats::TTxStats& stats);


} // namespace NDataShard
} // namespace NKikimr
