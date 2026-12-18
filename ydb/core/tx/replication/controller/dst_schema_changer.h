#pragma once

#include "replication.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/replication/controller/generated/dst_schema_changer_actor.h>
#include <ydb/library/actors/async/async.h>

#include <util/generic/hash_set.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr::NReplication::NController {

struct TSchemaChangeDstAlterSettings {
    ui64 TxId = 0;
    bool StopBeforeTableChange = false;
    bool GlobalConsistency = false;
    TString IndexName;
    ui64 SnapshotTxId = 0;
    bool CancelIndex = false;
    THashSet<TString> CancelledIndexes;
};

struct TSchemaAlterPlan {
    NKikimrScheme::EStatus Status = NKikimrScheme::StatusSuccess;
    TString Error;
    NKikimrSchemeOp::TModifyScheme Alter;
    TVector<TString> NotReplicatedIndexes;
    bool HasTableChanges = false;
    bool HasChanges = false;
};

struct TDstSchemaChangerInput {
    ui64 SchemeShardId = 0;
    ui64 ReplicationId = 0;
    ui64 TargetId = 0;
    TReplication::ETargetKind Kind = TReplication::ETargetKind::Table;
    TPathId DstPathId;
    NKikimrReplication::TSchemaChange DesiredSchema;
    TSchemaChangeDstAlterSettings Settings;
};

TSchemaAlterPlan BuildSchemaAlterPlan(
    const NKikimrSchemeOp::TTableDescription& currentTable,
    const TString& path,
    const TPathId& dstPathId,
    const NKikimrReplication::TSchemaChange& desiredSchema,
    const TSchemaChangeDstAlterSettings& settings);

NActors::async<NGenerated::TDstSchemaChangerOutcome> RunDstSchemaChanger(
    TDstSchemaChangerInput input,
    NGenerated::TDstSchemaChangerContext& context);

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
