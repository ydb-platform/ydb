#pragma once

#include "replication.h"

namespace NKikimrReplication {
    class TSchemaChange;
}

namespace NKikimr::NReplication::NController {

struct TSchemaChangeDstAlterSettings {
    ui64 TxId = 0;
    bool StopBeforeTableChange = false;
    bool GlobalConsistency = false;
    bool SchemaSync = false;
    bool BinaryCdc = false;
    TString IndexName;
    ui64 SnapshotTxId = 0;
    bool CancelIndex = false;
    THashSet<TString> CancelledIndexes;
    THashSet<TString> NotReplicatedIndexes; // persisted before this barrier
    TString RecoveredBuildIndex; // sync index TxId was saved for
};

// Reconciles an OLTP replica table with a complete source schema snapshot.
IActor* CreateSchemaChangeDstAlterer(
    const TActorId& parent,
    ui64 schemeShardId,
    ui64 rid,
    ui64 tid,
    TReplication::ETargetKind kind,
    const TPathId& dstPathId,
    const NKikimrReplication::TSchemaChange& desiredSchema,
    const TSchemaChangeDstAlterSettings& settings = {});

}
