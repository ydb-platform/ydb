#include "schema.h"
#include "schema_sync.h"

#include <ydb/core/protos/replication.pb.h>

#include <google/protobuf/timestamp.pb.h>

#include <util/string/builder.h>
#include <util/string/join.h>

namespace NKikimr::NReplication::NController {

namespace {

template <typename TPred>
TSchemaObject* FindObject(TMap<ui64, TSchemaObject>& objects, TPred&& pred) {
    for (auto& [_, object] : objects) {
        if (pred(object)) {
            return &object;
        }
    }
    return nullptr;
}

NKikimrReplication::TSchemaSyncState::EObjectKind SerializeKind(TReplication::ETargetKind kind) {
    switch (kind) {
    case TReplication::ETargetKind::Table:
        return NKikimrReplication::TSchemaSyncState::OBJECT_KIND_TABLE;
    case TReplication::ETargetKind::Topic:
        return NKikimrReplication::TSchemaSyncState::OBJECT_KIND_TOPIC;
    default:
        return NKikimrReplication::TSchemaSyncState::OBJECT_KIND_UNSPECIFIED;
    }
}

void SetTimestamp(google::protobuf::Timestamp& out, TInstant value) {
    out.set_seconds(value.Seconds());
    out.set_nanos(value.MicroSecondsOfSecond() * 1000);
}

}

TSchemaObject* TSchemaSyncState::FindBySrcPath(const TString& path) {
    return FindObject(Objects, [&](const TSchemaObject& o) { return o.SrcPath == path; });
}

TSchemaObject* TSchemaSyncState::FindByDstPath(const TString& path) {
    return FindObject(Objects, [&](const TSchemaObject& o) { return o.DstPath == path; });
}

TSchemaObject* TSchemaSyncState::FindByTargetId(ui64 targetId) {
    if (!targetId) {
        return nullptr;
    }
    return FindObject(Objects, [&](const TSchemaObject& o) { return o.TargetId == targetId; });
}

bool IsIntervalDue(TInstant last, TInstant now, TDuration interval) {
    return last > now || now >= last + interval;
}

bool IsBlockedRetryDue(const TSchemaObject& object, TInstant now) {
    return now >= object.RetryAfter || object.RetryAfter > now + object.RetryDelay;
}

void DelaySchemaObjectRemoval(TSchemaObject& object, TInstant now) {
    object.RetryDelay = Min(Max(object.RetryDelay * 2, TDuration::Seconds(5)), TDuration::Minutes(10));
    object.RetryAfter = now + object.RetryDelay;
}

bool SetNotReplicatedIndexes(TSchemaObject& object, const std::optional<TVector<TString>>& indexes) {
    if (!indexes || object.NotReplicatedIndexes == *indexes) {
        return false;
    }
    object.NotReplicatedIndexes = *indexes;
    return true;
}

void TSchemaSyncState::Serialize(NKikimrReplication::TSchemaSyncState& out) const {
    out.SetInitialRoundDone(InitialRoundDone);
    if (LastRoundTime) {
        SetTimestamp(*out.MutableLastRoundTime(), LastRoundTime);
    }
    if (LastWalkTime) {
        SetTimestamp(*out.MutableLastWalkTime(), LastWalkTime);
    }
    if (Version) {
        out.SetVersion(*Version);
    }
    if (RoundIssue) {
        out.SetRoundIssue(RoundIssue);
    }
    out.SetObjectCount(Objects.size());
    for (const auto& [_, object] : Objects) {
        if (object.State == ESchemaObjectState::Active) {
            continue;
        }
        auto& item = *out.AddObjects();
        item.SetSrcPath(object.SrcPath);
        item.SetDstPath(object.DstPath);
        item.SetState(static_cast<NKikimrReplication::TSchemaSyncState::EObjectState>(object.State));
        item.SetKind(SerializeKind(object.Kind));
        if (object.TargetId) {
            item.SetTargetId(object.TargetId);
        }
        if (object.Issue) {
            item.SetIssue(object.Issue);
        }
    }
    for (const auto& path : NotReplicated) {
        out.AddNotReplicated(path);
    }
    for (const auto& [_, object] : Objects) {
        for (const auto& name : object.NotReplicatedIndexes) {
            out.AddNotReplicated(TStringBuilder() << object.SrcPath << "/" << name);
        }
    }
}

void PersistSchemaObject(NIceDb::TNiceDb& db, ui64 rid, const TSchemaObject& object) {
    using Schema = TControllerSchema;
    db.Table<Schema::SchemaObjects>().Key(rid, object.Id).Update(
        NIceDb::TUpdate<Schema::SchemaObjects::SrcPath>(object.SrcPath),
        NIceDb::TUpdate<Schema::SchemaObjects::DstPath>(object.DstPath),
        NIceDb::TUpdate<Schema::SchemaObjects::SrcIdentity>(object.SrcIdentity),
        NIceDb::TUpdate<Schema::SchemaObjects::State>(object.State),
        NIceDb::TUpdate<Schema::SchemaObjects::TargetId>(object.TargetId),
        NIceDb::TUpdate<Schema::SchemaObjects::MissingCount>(object.MissingCount),
        NIceDb::TUpdate<Schema::SchemaObjects::Issue>(object.Issue),
        NIceDb::TUpdate<Schema::SchemaObjects::NotReplicatedIndexes>(JoinSeq("/", object.NotReplicatedIndexes)),
        NIceDb::TUpdate<Schema::SchemaObjects::Kind>(object.Kind),
        NIceDb::TUpdate<Schema::SchemaObjects::PartitionCount>(object.PartitionCount),
        NIceDb::TUpdate<Schema::SchemaObjects::RetryAfter>(object.RetryAfter.MicroSeconds()),
        NIceDb::TUpdate<Schema::SchemaObjects::RetryDelay>(object.RetryDelay.MicroSeconds()));
}

void EraseSchemaObject(NIceDb::TNiceDb& db, ui64 rid, ui64 objectId) {
    db.Table<TControllerSchema::SchemaObjects>().Key(rid, objectId).Delete();
}

void PersistSchemaSyncState(NIceDb::TNiceDb& db, ui64 rid, const TSchemaSyncState& state) {
    using Schema = TControllerSchema;
    auto row = db.Table<Schema::SchemaSync>().Key(rid);
    row.Update(
        NIceDb::TUpdate<Schema::SchemaSync::LastRoundTime>(state.LastRoundTime.MicroSeconds()),
        NIceDb::TUpdate<Schema::SchemaSync::LastWalkTime>(state.LastWalkTime.MicroSeconds()),
        NIceDb::TUpdate<Schema::SchemaSync::InitialRoundDone>(state.InitialRoundDone),
        NIceDb::TUpdate<Schema::SchemaSync::RoundIssue>(state.RoundIssue),
        NIceDb::TUpdate<Schema::SchemaSync::NextObjectId>(state.NextObjectId));
    if (state.Version) {
        row.Update(NIceDb::TUpdate<Schema::SchemaSync::Version>(*state.Version));
    } else {
        row.Update(NIceDb::TNull<Schema::SchemaSync::Version>());
    }
}

void EraseSchemaSync(NIceDb::TNiceDb& db, ui64 rid, const TSchemaSyncState& state) {
    for (const auto& [id, _] : state.Objects) {
        EraseSchemaObject(db, rid, id);
    }
    db.Table<TControllerSchema::SchemaSync>().Key(rid).Delete();
}

}
