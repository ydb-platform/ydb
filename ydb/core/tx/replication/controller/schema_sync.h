#pragma once

#include "replication.h"

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/stream/output.h>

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

// A source object left out of the destination, identified by source path, with the reason.
struct TNotReplicatedObject {
    TString SrcPath; // an index: its name
    TString Reason;
    std::optional<TReplication::ETargetKind> Kind = std::nullopt; // a skipped table or topic, kept as a row at DONE
    TString SrcIdentity = {}; // of that object; empty if stored by an earlier version

    bool operator==(const TNotReplicatedObject&) const = default;
};

inline constexpr TStringBuf IndexBuildCancelledReason = "Index build was cancelled at DONE";

struct TSchemaObject {
    ui64 Id = 0;
    TString SrcPath;
    TString DstPath;
    TString SrcIdentity;
    ESchemaObjectState State = ESchemaObjectState::Pending;
    ui64 TargetId = 0;
    ui32 MissingCount = 0;
    TString Issue;
    TVector<TNotReplicatedObject> NotReplicatedIndexes; // source indexes left out of the destination
    TReplication::ETargetKind Kind = TReplication::ETargetKind::Table;
    ui32 PartitionCount = 0; // topics: the last source partition count acted on
    // A blocked join is retried with a growing delay.
    TInstant RetryAfter;
    TDuration RetryDelay;
    // A failed removal of its targets is retried by rounds with a growing delay.
    TInstant RemovalRetryAfter;
    TDuration RemovalRetryDelay;
    bool RemovalAttemptDelayed = false; // a failure of the current attempt has advanced the delay
};

struct TSchemaSyncState {
    std::optional<ui64> Version;
    TInstant LastRoundTime;
    TInstant LastWalkTime;
    bool InitialRoundDone = false;
    // Reconcile with SchemeShard after restart before admitting new CDC targets.
    std::optional<bool> RegisteredCdc;
    bool CdcJoinPending = false;
    TString RoundIssue;
    TString SourceDatabaseIdentity; // the source database the objects were seen in; empty: unknown
    TMap<TString, TString> SourceRootIdentities; // the scope roots with a plan step
    ui64 NextObjectId = 1;
    TMap<ui64, TSchemaObject> Objects;
    TVector<TNotReplicatedObject> NotReplicatedObjects; // the last walk's; kept as topic rows at DONE
    THashSet<ui64> Unadoptable; // unlinked targets the last walk did not defer: not persisted, so a boot waits for a walk
    THashSet<ui64> Identified; // linked targets with a known source identity: rebuilt by each walk and at boot
    ui64 LegacyNotReplicatedCount = 0; // an older controller's count without the list, until a walk replaces it

    TSchemaObject* FindBySrcPath(const TString& path);
    TSchemaObject* FindByDstPath(const TString& path);
    TSchemaObject* FindByTargetId(ui64 targetId);
    THashMap<ui64, TString> CollectTopicIssues() const;
    void Serialize(NKikimrReplication::TSchemaSyncState& out) const; // Enabled not set here
};

// Wall-clock checks that a backward clock step cannot stall: a deadline beyond its interval is due.
bool IsIntervalDue(TInstant last, TInstant now, TDuration interval);
bool IsBlockedRetryDue(const TSchemaObject& object, TInstant now);
bool IsRemovalRetryDue(const TSchemaObject& object, TInstant now);
// Failures of sibling targets within one attempt (until failed targets are retried) advance the delay once.
void DelaySchemaObjectRemoval(TSchemaObject& object, TInstant now);
// failedRemovalTables: TReplication::CollectFailedRemovalTables.
bool IsRemovalBackingOff(const TSchemaObject& object, TInstant now, const THashSet<ui64>& failedRemovalTables);
// A failed drop of our destination or of the source stream, with no stream work left.
bool IsFailedTargetRemoval(const TReplication::ITarget& target);

ui64 CountFailedTargets(const TReplication& replication); // destination or source stream in error, not while dropping the stream

// A federated source lists a topic consumer by its public name, e.g. shared/<name>; that form counts only when marked as replication's.
bool IsTopicConsumerListed(const TVector<TString>& listed, const TString& marked, const TString& consumer);
// Listed only by its public name, not marked: a federated source after the marker was cleared, or an unrelated consumer.
bool IsTopicConsumerUnmarked(const TVector<TString>& listed, const TString& marked, const TString& consumer);

TVector<TString> SrcPaths(const TVector<TNotReplicatedObject>& entries);
bool SetNotReplicatedIndexes(TSchemaObject& object, const std::optional<TVector<TNotReplicatedObject>>& indexes); // nullopt: unknown, keep
bool SetNotReplicatedObjects(TSchemaSyncState& state, TVector<TNotReplicatedObject> walked); // sorted; false: unchanged
// Rows kept at DONE. An entry names a kept object only with the same creation; one stored without it matches by path and kind.
class TKeptObjects {
public:
    void Add(const TString& path, TReplication::ETargetKind kind, const TString& identity);
    bool Contains(const TNotReplicatedObject& entry) const;

private:
    THashSet<TString> Objects; // identity:kind:path
    THashSet<TString> Paths; // kind:path
};
void PersistSchemaObject(NIceDb::TNiceDb& db, ui64 rid, const TSchemaObject& object);
void EraseSchemaObject(NIceDb::TNiceDb& db, ui64 rid, ui64 objectId);
TMap<TString, TString> ParseRootIdentities(const TString& value);
void PersistSchemaSyncState(NIceDb::TNiceDb& db, ui64 rid, const TSchemaSyncState& state); // the SchemaSync row only
void PersistNotReplicatedObjects(NIceDb::TNiceDb& db, ui64 rid, const TVector<TNotReplicatedObject>& entries);
TVector<TNotReplicatedObject> ParseNotReplicatedObjects(const TString& data);
void EraseSchemaSync(NIceDb::TNiceDb& db, ui64 rid, const TSchemaSyncState& state); // the row and every object row

}

}

Y_DECLARE_OUT_SPEC(inline, NKikimr::NReplication::NController::TNotReplicatedObject, out, value) {
    out << value.SrcPath << " (" << value.Reason << ")";
}
