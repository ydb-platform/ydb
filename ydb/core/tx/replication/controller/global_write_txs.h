#pragma once

#include "allocated_tx_ids.h"

#include <ydb/core/base/row_version.h>
#include <ydb/core/protos/replication.pb.h>

#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/vector.h>

#include <optional>
#include <utility>

namespace NKikimr::NReplication::NController {

using TPendingWriteVersions = TMap<TRowVersion, THashSet<ui32>>;
using TIndexBuilds = TMap<std::pair<ui64, ui64>, NKikimrReplication::TIndexBuildState>;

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
    TVector<ui64> PendingWriteTxIds;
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
        const TIndexBuilds& indexBuilds);
    std::optional<TAssignedWriteTx> AssignIndexWriteTx(
        const TRowVersion& version,
        const TRowVersion& joinVersion,
        ui64 committingWriteTxId);
    bool StartIndexJoin(const TRowVersion& joinVersion);

    std::optional<TAssignedWriteTx> GetWriteTxToCommit() const;
    void ConfirmWriteTxCommit(ui64 writeTxId);

    const TMap<TRowVersion, ui64>& GetAssignedTxIds() const;
    TVector<TAssignedWriteTx> GetOpenWriteTxs() const;
    TGlobalWriteTxsDiff ExtractChanges();

private:
    std::optional<TAssignedWriteTx> FindOrOpenTableWriteTx(
        const TRowVersion& version,
        bool matchLaterWriteTx);
    bool CoverOverflowVersions(
        const TRowVersion& lastOverflowVersion,
        const TIndexBuilds& indexBuilds);
    size_t CountOpenWriteTxs() const;
    std::optional<TAssignedWriteTx> OpenWriteTx(const TRowVersion& version);
    TAssignedWriteTx ExtendWriteTx(ui64 writeTxId, const TRowVersion& version);
    TAssignedWriteTx ExtendLastWriteTx(const TRowVersion& version);
    void InsertWriteTx(const TRowVersion& version, ui64 writeTxId);
    void EraseWriteTx(const TRowVersion& version);

    TGlobalWriteTxsConfig Config;
    TAllocatedTxIds::TPtr AllocatedTxIds;
    TMap<TRowVersion, ui64> AssignedTxIds;
    TGlobalWriteTxsDiff Changes;
};

}
