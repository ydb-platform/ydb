#include "schema.h"
#include "schema_sync.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/public/sdk/cpp/src/library/persqueue/topic_parser_public/topic_parser.h>

#include <google/protobuf/timestamp.pb.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/string/split.h>

#include <tuple>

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

THashMap<ui64, TString> TSchemaSyncState::CollectTopicIssues() const {
    THashMap<ui64, TString> issues;
    for (const auto& [_, object] : Objects) {
        if (object.Kind == TReplication::ETargetKind::Topic && object.State == ESchemaObjectState::Active && object.Issue) {
            issues.emplace(object.TargetId, object.Issue);
        }
    }
    return issues;
}

bool IsIntervalDue(TInstant last, TInstant now, TDuration interval) {
    return last > now || now >= last + interval;
}

static bool IsRetryDue(TInstant retryAfter, TDuration retryDelay, TInstant now) {
    return now >= retryAfter || retryAfter > now + retryDelay;
}

bool IsBlockedRetryDue(const TSchemaObject& object, TInstant now) {
    return IsRetryDue(object.RetryAfter, object.RetryDelay, now);
}

bool IsRemovalRetryDue(const TSchemaObject& object, TInstant now) {
    return IsRetryDue(object.RemovalRetryAfter, object.RemovalRetryDelay, now);
}

void DelaySchemaObjectRemoval(TSchemaObject& object, TInstant now) {
    if (object.RemovalAttemptDelayed) {
        return;
    }
    object.RemovalRetryDelay = Min(Max(object.RemovalRetryDelay * 2, TDuration::Seconds(5)), TDuration::Minutes(10));
    object.RemovalRetryAfter = now + object.RemovalRetryDelay;
    object.RemovalAttemptDelayed = true;
}

bool IsRemovalBackingOff(const TSchemaObject& object, TInstant now, const THashSet<ui64>& failedRemovalTables) {
    return object.TargetId && !IsRemovalRetryDue(object, now) && failedRemovalTables.contains(object.TargetId);
}

bool IsFailedTargetRemoval(const TReplication::ITarget& target) {
    const auto stream = target.GetStreamState();
    return target.GetDstState() == TReplication::EDstState::Error
        && (target.GetDstPathId() || stream == TReplication::EStreamState::Error)
        && stream != TReplication::EStreamState::Creating && stream != TReplication::EStreamState::Removing;
}

ui64 CountFailedTargets(const TReplication& replication) {
    ui64 count = 0;
    for (const auto* target : replication.GetTargets()) {
        // A target whose stream is being dropped is cleanup in progress, e.g. a stopped index creator.
        const auto stream = target->GetStreamState();
        count += stream == TReplication::EStreamState::Error
            || (target->GetDstState() == TReplication::EDstState::Error && stream != TReplication::EStreamState::Removing);
    }
    return count;
}

static TString TopicConsumerPublicName(const TString& consumer) {
    return TString(NPersQueue::ConvertOldConsumerName(NPersQueue::ConvertNewConsumerName(consumer)));
}

bool IsTopicConsumerListed(const TVector<TString>& listed, const TString& marked, const TString& consumer) {
    const auto publicName = TopicConsumerPublicName(consumer);
    return IsIn(listed, consumer) || (publicName == marked && IsIn(listed, publicName));
}

bool IsTopicConsumerUnmarked(const TVector<TString>& listed, const TString& marked, const TString& consumer) {
    const auto publicName = TopicConsumerPublicName(consumer);
    return !IsIn(listed, consumer) && publicName != marked && IsIn(listed, publicName);
}

TVector<TString> SrcPaths(const TVector<TNotReplicatedObject>& entries) {
    TVector<TString> paths(Reserve(entries.size()));
    for (const auto& entry : entries) {
        paths.push_back(entry.SrcPath);
    }
    return paths;
}

TString TControllerSchema::SchemaObjects::NotReplicatedIndexes::Encode(const Type& entries) {
    return JoinSeq("/", SrcPaths(entries));
}

TControllerSchema::SchemaObjects::NotReplicatedIndexes::Type
TControllerSchema::SchemaObjects::NotReplicatedIndexes::Decode(TStringBuf data) {
    Type entries;
    for (const auto& it : StringSplitter(data).Split('/').SkipEmpty()) {
        entries.push_back({.SrcPath = TString(it.Token())});
    }
    return entries;
}

TString TControllerSchema::SchemaObjects::NotReplicatedReasons::Encode(const Type& entries) {
    TVector<TString> reasons(Reserve(entries.size()));
    for (const auto& entry : entries) {
        reasons.push_back(entry.Reason);
    }
    return JoinSeq("\n", reasons);
}

TControllerSchema::SchemaObjects::NotReplicatedReasons::Type
TControllerSchema::SchemaObjects::NotReplicatedReasons::Decode(TStringBuf data) {
    Type entries;
    for (const auto& it : StringSplitter(data).Split('\n')) {
        entries.push_back({.Reason = TString(it.Token())});
    }
    return entries;
}

TVector<TNotReplicatedObject> MergeNotReplicatedReasons(
        TVector<TNotReplicatedObject> names, const TVector<TNotReplicatedObject>& reasons) {
    for (size_t i = 0; i < names.size(); ++i) {
        names[i].Reason = i < reasons.size() && reasons[i].Reason
            ? reasons[i].Reason : TString("Reason not recorded by an earlier version");
    }
    return names;
}

bool SetNotReplicatedIndexes(TSchemaObject& object, const std::optional<TVector<TNotReplicatedObject>>& indexes) {
    if (!indexes || object.NotReplicatedIndexes == *indexes) {
        return false;
    }
    object.NotReplicatedIndexes = *indexes;
    return true;
}

namespace {

TString KeptKey(const TString& path, TReplication::ETargetKind kind) {
    return TStringBuilder() << static_cast<ui32>(kind) << ':' << path;
}

}

void TKeptObjects::Add(const TString& path, TReplication::ETargetKind kind, const TString& identity) {
    auto key = KeptKey(path, kind);
    Objects.insert(TStringBuilder() << identity << ':' << key);
    Paths.insert(std::move(key));
}

bool TKeptObjects::Contains(const TNotReplicatedObject& entry) const {
    if (!entry.Kind) {
        return false;
    }
    const auto key = KeptKey(entry.SrcPath, *entry.Kind);
    return entry.SrcIdentity ? Objects.contains(TStringBuilder() << entry.SrcIdentity << ':' << key) : Paths.contains(key);
}

bool SetNotReplicatedObjects(TSchemaSyncState& state, TVector<TNotReplicatedObject> walked) {
    // Replies arrive in any order: keep the list sorted so an unchanged walk compares equal.
    Sort(walked, [](const TNotReplicatedObject& a, const TNotReplicatedObject& b) {
        return std::tie(a.SrcPath, a.Kind, a.SrcIdentity, a.Reason) < std::tie(b.SrcPath, b.Kind, b.SrcIdentity, b.Reason);
    });
    if (state.NotReplicatedObjects == walked) {
        return false;
    }
    state.NotReplicatedObjects = std::move(walked);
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
        if (object.State == ESchemaObjectState::Active && object.TargetId) {
            continue; // an Active row without a target is kept at DONE with its issue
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
    auto add = [&](const TString& path, const TString& reason) {
        auto& skipped = *out.AddNotReplicatedObjects();
        skipped.SetSrcPath(path);
        skipped.SetReason(reason);
    };
    for (const auto& entry : NotReplicatedObjects) {
        add(entry.SrcPath, entry.Reason);
    }
    for (const auto& [_, object] : Objects) {
        for (const auto& index : object.NotReplicatedIndexes) {
            add(TStringBuilder() << object.SrcPath << "/" << index.SrcPath, index.Reason);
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
        NIceDb::TUpdate<Schema::SchemaObjects::NotReplicatedIndexes>(object.NotReplicatedIndexes),
        NIceDb::TUpdate<Schema::SchemaObjects::NotReplicatedReasons>(object.NotReplicatedIndexes),
        NIceDb::TUpdate<Schema::SchemaObjects::Kind>(object.Kind),
        NIceDb::TUpdate<Schema::SchemaObjects::PartitionCount>(object.PartitionCount),
        NIceDb::TUpdate<Schema::SchemaObjects::RetryAfter>(object.RetryAfter.MicroSeconds()),
        NIceDb::TUpdate<Schema::SchemaObjects::RetryDelay>(object.RetryDelay.MicroSeconds()),
        NIceDb::TUpdate<Schema::SchemaObjects::RemovalRetryAfter>(object.RemovalRetryAfter.MicroSeconds()),
        NIceDb::TUpdate<Schema::SchemaObjects::RemovalRetryDelay>(object.RemovalRetryDelay.MicroSeconds()),
        NIceDb::TUpdate<Schema::SchemaObjects::RemovalAttemptDelayed>(object.RemovalAttemptDelayed));
}

void EraseSchemaObject(NIceDb::TNiceDb& db, ui64 rid, ui64 objectId) {
    db.Table<TControllerSchema::SchemaObjects>().Key(rid, objectId).Delete();
}

TMap<TString, TString> ParseRootIdentities(const TString& value) {
    TMap<TString, TString> identities;
    for (const auto& line : StringSplitter(value).Split('\n').SkipEmpty()) {
        const TStringBuf token = line.Token();
        const auto pos = token.rfind('=');
        if (pos != TStringBuf::npos) {
            identities.emplace(TString(token.substr(0, pos)), TString(token.substr(pos + 1)));
        }
    }
    return identities;
}

void PersistSchemaSyncState(NIceDb::TNiceDb& db, ui64 rid, const TSchemaSyncState& state) {
    using Schema = TControllerSchema;
    auto row = db.Table<Schema::SchemaSync>().Key(rid);
    row.Update(
        NIceDb::TUpdate<Schema::SchemaSync::LastRoundTime>(state.LastRoundTime.MicroSeconds()),
        NIceDb::TUpdate<Schema::SchemaSync::LastWalkTime>(state.LastWalkTime.MicroSeconds()),
        NIceDb::TUpdate<Schema::SchemaSync::InitialRoundDone>(state.InitialRoundDone),
        NIceDb::TUpdate<Schema::SchemaSync::RoundIssue>(state.RoundIssue),
        NIceDb::TUpdate<Schema::SchemaSync::NextObjectId>(state.NextObjectId),
        NIceDb::TUpdate<Schema::SchemaSync::NotReplicatedCount>(state.NotReplicatedObjects.size() + state.LegacyNotReplicatedCount));
    if (state.SourceDatabaseIdentity) {
        row.Update(NIceDb::TUpdate<Schema::SchemaSync::SourceDatabaseIdentity>(state.SourceDatabaseIdentity));
    } else {
        row.UpdateToNull<Schema::SchemaSync::SourceDatabaseIdentity>();
    }
    if (state.SourceRootIdentities) {
        TStringBuilder roots;
        for (const auto& [path, identity] : state.SourceRootIdentities) {
            roots << path << '=' << identity << '\n';
        }
        row.Update(NIceDb::TUpdate<Schema::SchemaSync::SourceRootIdentities>(roots));
    } else {
        row.UpdateToNull<Schema::SchemaSync::SourceRootIdentities>();
    }
    if (state.Version) {
        row.Update(NIceDb::TUpdate<Schema::SchemaSync::Version>(*state.Version));
    } else {
        row.Update(NIceDb::TNull<Schema::SchemaSync::Version>());
    }
}

void PersistNotReplicatedObjects(NIceDb::TNiceDb& db, ui64 rid, const TVector<TNotReplicatedObject>& entries) {
    using Schema = TControllerSchema;
    auto row = db.Table<Schema::SchemaSync>().Key(rid);
    if (entries.empty()) {
        row.Update(NIceDb::TNull<Schema::SchemaSync::NotReplicated>());
        return;
    }
    NKikimrReplication::TSchemaSyncState proto;
    for (const auto& entry : entries) {
        auto& item = *proto.AddNotReplicatedObjects();
        item.SetSrcPath(entry.SrcPath);
        item.SetReason(entry.Reason);
        if (entry.Kind == TReplication::ETargetKind::Topic) {
            item.MutableTopicKind();
            item.SetTopic(true); // kept for controllers before the Kind oneof
        } else if (entry.Kind == TReplication::ETargetKind::Table) {
            item.MutableTableKind();
        }
        if (entry.SrcIdentity) {
            item.SetSrcIdentity(entry.SrcIdentity);
        }
    }
    row.Update(NIceDb::TUpdate<Schema::SchemaSync::NotReplicated>(proto.SerializeAsString()));
}

TVector<TNotReplicatedObject> ParseNotReplicatedObjects(const TString& data) {
    NKikimrReplication::TSchemaSyncState proto;
    TVector<TNotReplicatedObject> entries;
    if (!proto.ParseFromString(data)) {
        return entries; // informational: the next walk lists them again
    }
    for (const auto& item : proto.GetNotReplicatedObjects()) {
        auto& entry = entries.emplace_back(TNotReplicatedObject{item.GetSrcPath(), item.GetReason()});
        if (item.HasTopicKind() || (!item.HasTableKind() && item.GetTopic())) {
            entry.Kind = TReplication::ETargetKind::Topic;
        } else if (item.HasTableKind()) {
            entry.Kind = TReplication::ETargetKind::Table;
        }
        entry.SrcIdentity = item.GetSrcIdentity();
    }
    return entries;
}

void EraseSchemaSync(NIceDb::TNiceDb& db, ui64 rid, const TSchemaSyncState& state) {
    for (const auto& [id, _] : state.Objects) {
        EraseSchemaObject(db, rid, id);
    }
    db.Table<TControllerSchema::SchemaSync>().Key(rid).Delete();
}

}
