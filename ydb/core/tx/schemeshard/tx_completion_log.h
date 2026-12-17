#pragma once

#include "schemeshard_identificators.h"
#include "schemeshard_subop_types.h"

#include <ydb/core/scheme/scheme_pathid.h>

#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimrSchemeOp {
    enum EOperationType : int;
}

namespace NKikimr::NSchemeShard {

struct TTxCompletionPath {
    TPathId PathId;
    TString Path;
    ui64 Version = 0;

    bool operator==(const TTxCompletionPath& other) const = default;
};

struct TTxCompletionRecord {
    ui64 SeqNo = 0;
    TTxId TxId = InvalidTxId;
    TStepId PlanStep = InvalidStepId;
    ETxType TxType = ETxType::TxInvalid;
    std::optional<NKikimrSchemeOp::EOperationType> OperationType;
    TTxCompletionPath Target;
    std::optional<TTxCompletionPath> Source;
    ui64 CreatedAtUs = 0;

    bool operator==(const TTxCompletionRecord& other) const = default;
};

class TTxCompletionLog {
public:
    static constexpr ui64 DefaultMaxEntries = 10000;
    static constexpr ui64 DefaultMaxBatchSize = 1000;

    struct TSubscriptionFilter {
        THashSet<ui32> TxTypes;
        THashSet<ui32> OperationTypes;

        bool IsEmpty() const;
        bool MatchesRecord(const TTxCompletionRecord& record) const;
    };

    struct TAppendDiff {
        TTxCompletionRecord Inserted;
        TVector<ui64> EvictedSeqNos;
    };

    struct TAckDiff {
        TVector<ui64> DeletedSeqNos;
        ui64 TruncatedUpToSeqNo = 0;
        bool MetadataChanged = false;
    };

    struct TReadResult {
        TVector<TTxCompletionRecord> Items;
        bool Truncated = false;
        ui64 TruncatedUpToSeqNo = 0;
        ui64 LastSeqNo = 0;
    };

    explicit TTxCompletionLog(ui64 maxEntries = DefaultMaxEntries);

    TAppendDiff AppendCompletion(TTxCompletionRecord record);
    void MarkCommitted(ui64 upToSeqNo);
    TAckDiff AcknowledgeUpTo(ui64 upToSeqNo);
    TReadResult ReadFrom(
        ui64 fromSeqNo,
        const TSubscriptionFilter& filter,
        ui64 maxBatchSize = DefaultMaxBatchSize) const;

    void RestoreMetadata(ui64 lastSeqNo, ui64 truncatedUpToSeqNo);
    void RestoreEntry(TTxCompletionRecord record);
    void Clear();

    ui64 GetLastSeqNo() const;
    ui64 GetCommittedSeqNo() const;
    ui64 GetTruncatedUpToSeqNo() const;

private:
    ui64 MaxEntries = DefaultMaxEntries;
    ui64 LastSeqNo = 0;
    ui64 CommittedSeqNo = 0;
    ui64 TruncatedUpToSeqNo = 0;
    TMap<ui64, TTxCompletionRecord> SeqNoToRecord;
};

}
