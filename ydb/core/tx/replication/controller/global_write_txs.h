#pragma once

#include "allocated_tx_ids.h"

#include <ydb/core/base/row_version.h>

#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NReplication::NController {

using TPendingWriteVersions = TMap<TRowVersion, THashSet<ui32>>;

struct TGlobalWriteTxsConfig {
    ui64 MaxOpenWriteTxs = 0;
};

struct TAssignedWriteTx {
    ui64 WriteTxId = 0;
    TRowVersion Version;
};

enum class EWriteTxAssignStop {
    None,
    TooManyOpenTxIds,
    TxIdsExhausted,
};

struct TWriteTxAssignment {
    TMap<TRowVersion, ui64> PendingVersionToWriteTxId;
    EWriteTxAssignStop StopReason = EWriteTxAssignStop::None;
};

struct TGlobalWriteTxsDiff {
    TMap<TRowVersion, ui64> Inserted;
    TVector<TRowVersion> Deleted;
};

class TGlobalWriteTxs {
public:
    TGlobalWriteTxs(const TGlobalWriteTxsConfig& config, TAllocatedTxIds::TPtr allocatedTxIds);
    TGlobalWriteTxs(
        const TGlobalWriteTxsConfig& config,
        TAllocatedTxIds::TPtr allocatedTxIds,
        TMap<TRowVersion, ui64> assignedTxIds);

    TWriteTxAssignment AssignTableWriteTxs(
        const TPendingWriteVersions& pendingVersions,
        const TVector<TRowVersion>& boundaryVersions,
        bool matchLaterWriteTx);
    std::optional<TAssignedWriteTx> AssignIndexWriteTx(
        const TRowVersion& version,
        const TRowVersion& joinVersion,
        ui64 committingWriteTxId);
    bool StartIndexJoin(const TRowVersion& joinVersion);

    std::optional<TAssignedWriteTx> GetWriteTxToCommit() const;
    void ConfirmWriteTxCommit(ui64 writeTxId);

    const TMap<TRowVersion, ui64>& GetAssignedTxIds() const;
    TGlobalWriteTxsDiff ExtractChanges();

private:
    std::optional<TAssignedWriteTx> FindOrOpenTableWriteTx(
        const TRowVersion& version,
        bool matchLaterWriteTx);
    TMap<TRowVersion, ui64> AssignOverflowVersions(
        const TPendingWriteVersions& pendingVersions,
        const TRowVersion& firstOverflowVersion,
        const TVector<TRowVersion>& boundaryVersions);
    std::optional<TAssignedWriteTx> OpenWriteTx(const TRowVersion& version);
    TAssignedWriteTx ExtendLastWriteTx(const TRowVersion& version);
    void InsertWriteTx(const TRowVersion& version, ui64 writeTxId);
    void EraseWriteTx(const TRowVersion& version);

    TGlobalWriteTxsConfig Config;
    TAllocatedTxIds::TPtr AllocatedTxIds;
    TMap<TRowVersion, ui64> AssignedTxIds;
    TGlobalWriteTxsDiff Changes;
};

}
