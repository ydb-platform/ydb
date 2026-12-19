#include "schema.h"
#include "schema_sync.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/public/sdk/cpp/src/library/persqueue/topic_parser_public/topic_parser.h>

#include <google/protobuf/timestamp.pb.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/string/split.h>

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
        NIceDb::TUpdate<Schema::SchemaSync::NotReplicatedCount>(state.NotReplicatedCount));
    if (state.SourceDatabaseIdentity) {
        row.Update(NIceDb::TUpdate<Schema::SchemaSync::SourceDatabaseIdentity>(state.SourceDatabaseIdentity));
    }
    if (state.SourceRootIdentities) {
        TStringBuilder roots;
        for (const auto& [path, identity] : state.SourceRootIdentities) {
            roots << path << '=' << identity << '\n';
        }
        row.Update(NIceDb::TUpdate<Schema::SchemaSync::SourceRootIdentities>(roots));
    }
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
