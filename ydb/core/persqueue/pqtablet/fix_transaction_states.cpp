#include "fix_transaction_states.h"
#include <ydb/core/persqueue/common/key.h>
#include <util/generic/maybe.h>
#include <ydb/library/actors/core/log.h>

namespace NKikimr::NPQ {

static const size_t TX_KEY_LENGTH = GetTxKey(0).size();

bool IsMainContextOfTransaction(const TString& key)
{
    YDB_LOG_ENSURE(key.size() >= TX_KEY_LENGTH);
    return key.size() == TX_KEY_LENGTH;
}

ui32 GetPartitionsCount(const NKikimrPQ::TTransaction& tx)
{
    switch (tx.GetKind()) {
    case NKikimrPQ::TTransaction::KIND_DATA:
        return tx.OperationsSize();
    case NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY:
        return 0;
    case NKikimrPQ::TTransaction::KIND_CONFIG:
        return tx.GetTabletConfig().PartitionsSize();
    case NKikimrPQ::TTransaction::KIND_UNKNOWN:
        YDB_LOG_ENSURE(false);
    }
}

THashMap<ui64, NKikimrPQ::TTransaction> CollectTransactions(
    const TVector<NKikimrClient::TKeyValueResponse::TReadRangeResult>& readRanges,
    const NKikimrPQ::TDatabaseReadOnly& databaseReadOnly)
{
    THashMap<ui64, NKikimrPQ::TTransaction> txs;
    TMaybe<ui64> txId;
    ui32 current = 0;
    ui32 expected = 0;
    NKikimrPQ::TTransaction::EState state = NKikimrPQ::TTransaction::UNKNOWN;

    for (const auto& readRange : readRanges) {
        for (size_t i = 0; i < readRange.PairSize(); ++i) {
            const auto& pair = readRange.GetPair(i);

            NKikimrPQ::TTransaction tx;
            YDB_LOG_ENSURE(tx.ParseFromString(pair.GetValue()));
            YDB_LOG_ENSURE(tx.GetKind() != NKikimrPQ::TTransaction::KIND_UNKNOWN);

            if (IsMainContextOfTransaction(pair.GetKey())) {
                txId = tx.GetTxId();
                current = 0;
                expected = GetPartitionsCount(tx);
                state = tx.GetState();
                if (state == NKikimrPQ::TTransaction::CALCULATED) {
                    tx.SetState(NKikimrPQ::TTransaction::PLANNED);
                }
            } else {
                // не может быть бесхозных субтранзакций
                YDB_LOG_ENSURE(txId.Defined() && (*txId == tx.GetTxId()));
                ++current;
                YDB_LOG_ENSURE(current <= expected);
                // если есть записи от всех субтранзакций, то партиции уже выполнили транзакцию (stable-26-1)
                // если у основной транзакции статус EXECUTED, то таблетка уже выполнила транзакцию (stable-25-4)
                // иначе нам надо вернуть транзакцию в состояние PLANNED
                tx.SetState(((current == expected) || (state == NKikimrPQ::TTransaction::EXECUTED))
                            ? NKikimrPQ::TTransaction::EXECUTED
                            : NKikimrPQ::TTransaction::PLANNED);
            }

            txs.insert_or_assign(*txId, std::move(tx));
        }
    }

    // последняя транзакция
    // --------------------
    // если есть записи от всех субтранзакций, то сработает уcловие выше (EXECUTED)
    // если основная транзакция в состоянии EXECUTED, то сработает условие выше (EXECUTED)
    // если есть хоть одна субтранзакция, то сработает условие выше (PLANNED)
    // если нет ни одной субтранзакции, то либо останется в PREPARED, либо поменяется на PLANNED

    // Mode transactions have no partition subtransactions from which to
    // recover their plan. The durable mode record is written only while
    // executing the planned transaction, so it is also proof of its plan.
    // This closes the window between applying the mode and deleting the
    // original PREPARED record, even if the mediator already received its ACK.
    if (databaseReadOnly.GetVersion() && databaseReadOnly.HasReadOnly()
        && databaseReadOnly.GetModeTxId() && databaseReadOnly.GetModeStep()
        && databaseReadOnly.GetModeStep() != Max<ui64>())
    {
        const auto it = txs.find(databaseReadOnly.GetModeTxId());
        if (it != txs.end()) {
            auto& tx = it->second;
            const auto& proposed = tx.GetDatabaseReadOnly();
            if (tx.GetKind() == NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY
                && tx.GetState() == NKikimrPQ::TTransaction::PREPARED
                && (!tx.HasStep() || tx.GetStep() == databaseReadOnly.GetModeStep())
                && proposed.HasReadOnly() && proposed.GetVersion() == databaseReadOnly.GetVersion()
                && proposed.GetReadOnly() == databaseReadOnly.GetReadOnly()
                && proposed.GetSchemeShardId() == databaseReadOnly.GetSchemeShardId()
                && proposed.GetDomainPathId() == databaseReadOnly.GetDomainPathId()
                && proposed.GetDatabasePath() == databaseReadOnly.GetDatabasePath())
            {
                // Re-enter the ordinary queue, rather than reporting EXECUTED:
                // application by all partition actors must be confirmed again.
                tx.SetStep(databaseReadOnly.GetModeStep());
                tx.SetState(NKikimrPQ::TTransaction::PLANNED);
            }
        }
    }

    return txs;
}

}
