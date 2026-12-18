#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>

#include <util/generic/map.h>
#include <util/generic/vector.h>

namespace NKikimr::NSchemeShard {

class TTxCompletionRepository;

class TTxCompletionOutbox {
public:
    static constexpr ui64 DefaultMaxEntries = 10000;
    static constexpr ui64 DefaultMaxBatchSize = 1000;

    explicit TTxCompletionOutbox(ui64 maxEntries = DefaultMaxEntries);

    const NKikimrScheme::TCompletedTx& RegisterTxCompletion(NKikimrScheme::TCompletedTx record);
    NKikimrScheme::TEvTxCompletionsBatch GetNextBatch(
        ui64 fromSeqNo,
        ui64 maxBatchSize = DefaultMaxBatchSize) const;
    NKikimrScheme::TEvTxCompletionsBatch BuildLiveBatch(
        const TVector<NKikimrScheme::TCompletedTx>& records) const;
    void ConfirmBatch(ui64 upToSeqNo);
    void Clear();

private:
    friend class TTxCompletionRepository;

    struct TPendingChanges {
        TVector<ui64> UpsertedSeqNos;
        TVector<ui64> DeletedSeqNos;
        bool MetadataDirty = false;
    };

    ui64 MaxEntries = DefaultMaxEntries;
    ui64 LastSeqNo = 0;
    ui64 TruncatedUpToSeqNo = 0;
    TMap<ui64, NKikimrScheme::TCompletedTx> SeqNoToRecord;
    TPendingChanges PendingChanges;
};

}
