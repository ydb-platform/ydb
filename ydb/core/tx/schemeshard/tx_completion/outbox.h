#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>

#include <util/generic/vector.h>

namespace NKikimr::NSchemeShard {

class TTxCompletionRepository;

class TTxCompletionOutbox {
public:
    static constexpr ui64 DefaultMaxEntries = 10000;
    static constexpr ui64 DefaultMaxBatchSize = 1000;

    explicit TTxCompletionOutbox(ui64 maxEntries = DefaultMaxEntries);

    NKikimrScheme::TCompletedTx RegisterTxCompletion(NKikimrScheme::TCompletedTx record);
    NKikimrScheme::TEvTxCompletionsBatch BuildBatchHeader(ui64 fromSeqNo) const;
    NKikimrScheme::TEvTxCompletionsBatch BuildLiveBatch(
        const TVector<NKikimrScheme::TCompletedTx>& records) const;
    bool ConfirmBatch(ui64 upToSeqNo, ui64 maxDeleteCount = DefaultMaxBatchSize);
    void Clear();

private:
    friend class TTxCompletionRepository;

    struct TPendingChanges {
        TVector<NKikimrScheme::TCompletedTx> Upserts;
        ui64 DeleteFromSeqNo = 0;
        ui64 DeleteToSeqNo = 0;
        bool MetadataDirty = false;
    };

    void AdvanceTruncatedUpTo(ui64 newTruncated);

    ui64 MaxEntries = DefaultMaxEntries;
    ui64 LastSeqNo = 0;
    ui64 TruncatedUpToSeqNo = 0;
    TPendingChanges PendingChanges;
};

}
