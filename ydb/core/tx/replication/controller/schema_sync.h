#pragma once

#include "replication.h"

#include <util/datetime/base.h>
#include <util/generic/map.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimrReplication {
    class TSchemaSyncState;
}

namespace NKikimr {

namespace NIceDb {
    class TNiceDb;
}

namespace NReplication::NController {

enum class ESchemaObjectState: ui8 {
    Pending = 1,
    Active = 2,
    Blocked = 3,
    Dropping = 4,
};

struct TSchemaObject {
    ui64 Id = 0;
    TString SrcPath;
    TString DstPath;
    TString SrcIdentity;
    ESchemaObjectState State = ESchemaObjectState::Pending;
    ui64 TargetId = 0;
    ui32 MissingCount = 0;
    TString Issue;
    TVector<TString> NotReplicatedIndexes; // source indexes left out of the destination
    TReplication::ETargetKind Kind = TReplication::ETargetKind::Table;
    ui32 PartitionCount = 0; // topics: the last source partition count acted on
    // Not persisted: a blocked join is retried with a growing delay.
    TInstant RetryAfter;
    TDuration RetryDelay;
};

struct TSchemaSyncState {
    std::optional<ui64> Version;
    TInstant LastRoundTime;
    TInstant LastWalkTime;
    bool InitialRoundDone = false;
    // Not persisted: reconcile SchemeShard registration on the first walk after a restart.
    std::optional<bool> RegisteredCdc;
    TString RoundIssue;
    ui64 NextObjectId = 1;
    TMap<ui64, TSchemaObject> Objects;
    TVector<TString> NotReplicated; // last round only, not persisted

    TSchemaObject* FindBySrcPath(const TString& path);
    TSchemaObject* FindByDstPath(const TString& path);
    TSchemaObject* FindByTargetId(ui64 targetId);
    void Serialize(NKikimrReplication::TSchemaSyncState& out) const; // Enabled not set here
};

bool SetNotReplicatedIndexes(TSchemaObject& object, const std::optional<TVector<TString>>& indexes); // nullopt: unknown, keep
void PersistSchemaObject(NIceDb::TNiceDb& db, ui64 rid, const TSchemaObject& object);
void EraseSchemaObject(NIceDb::TNiceDb& db, ui64 rid, ui64 objectId);
void PersistSchemaSyncState(NIceDb::TNiceDb& db, ui64 rid, const TSchemaSyncState& state); // the SchemaSync row only
void EraseSchemaSync(NIceDb::TNiceDb& db, ui64 rid, const TSchemaSyncState& state); // the row and every object row

}

}
