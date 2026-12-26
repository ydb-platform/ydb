#include "local_partition_actor.h"
#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::LOCAL_YDB_PROXY

namespace NKikimr::NReplication {

using namespace NSchemeCache;

TBaseLocalTopicPartitionActor::TBaseLocalTopicPartitionActor(
        const std::string& database,
        const std::string& topicPath,
        ui32 partitionId)
    : Database(database)
    , TopicPath(topicPath)
    , PartitionId(partitionId)
{
}

void TBaseLocalTopicPartitionActor::Bootstrap() {
    LogPrefix = MakeLogPrefix();
    YDB_LOG_CREATE_CONTEXT(LogPrefix);
    DoDescribe(TopicPath);
}

TString TBaseLocalTopicPartitionActor::MakeAbsolutePath(TString path) const {
    if (path.StartsWith(Database + "/")) {
        return path;
    }

    if (path.StartsWith("/")) {
        return TStringBuilder() << Database << path;
    }

    return TStringBuilder() << Database << "/" << path;
}

void TBaseLocalTopicPartitionActor::DoDescribe(const TString& topicPath) {
    auto path = MakeAbsolutePath(topicPath);
    YDB_LOG_DEBUG("Describe topic",
        {"path", path});

    auto request = MakeHolder<TNavigate>();
    request->DatabaseName = Database;

    request->ResultSet.emplace_back(MakeNavigateEntry(path, TNavigate::OpPath));
    Send(MakeSchemeCacheID(), new TEvNavigate(request.Release()));
    Become(&TThis::StateDescribe);
}

void TBaseLocalTopicPartitionActor::Handle(TEvNavigateResult::TPtr& ev) {
    YDB_LOG_TRACE("Handle",
        {"ev", ev->Get()->ToString()});

    auto& result = ev->Get()->Request;
    static const TString errorMarker = "LocalYdbProxy";

    if (!CheckNotEmpty(errorMarker, result, LeaveOnError())) {
        return;
    }

    if (!CheckEntriesCount(errorMarker, result, 1, LeaveOnError())) {
        return;
    }

    const auto& entry = result->ResultSet.at(0);
    if (entry.Status == TNavigate::EStatus::PathErrorUnknown) {
        return OnFatalError(TStringBuilder() << "Discovery for all topics failed."
            << " The last error was: no path '" << Database << TopicPath << "'");
    }

    if (!CheckEntrySucceeded(errorMarker, entry, DoRetryDescribe())) {
        return;
    }

    if (entry.Kind == TNavigate::EKind::KindCdcStream) {
        // The marker is on the feed; the describe of its streamImpl below does not carry it.
        IsAsyncReplication = entry.Attributes.contains("__async_replication");
        return DoDescribe(TStringBuilder() << TopicPath << "/streamImpl");
    }

    if (!CheckEntryKind(errorMarker, entry, TNavigate::EKind::KindTopic, LeaveOnError())) {
        return;
    }

    const auto* node = entry.PQGroupInfo->PartitionGraph->GetPartition(PartitionId);
    if (!node) {
        return OnError(TStringBuilder() << "The partition " << PartitionId << " of the topic '" << TopicPath << "' not found");
    }

    PartitionTabletId = node->TabletId;
    DoCreatePipe();
}

void TBaseLocalTopicPartitionActor::HandleOnDescribe(TEvents::TEvWakeup::TPtr& ev) {
    if (static_cast<ui64>(EWakeupType::Describe) == ev->Get()->Tag) {
        DoDescribe(TopicPath);
    }
}

TSchemeCacheHelpers::TCheckFailFunc TBaseLocalTopicPartitionActor::DoRetryDescribe() {
    return [this](const TString& error) {
        if (Attempt == MaxAttempts) {
            OnError(error);
        } else {
            Schedule(TDuration::Seconds(1 << Attempt++), NActors::NewEvent<TEvents::TEvWakeup>(static_cast<ui64>(EWakeupType::Describe)));
        }
    };
}

TSchemeCacheHelpers::TCheckFailFunc TBaseLocalTopicPartitionActor::LeaveOnError() {
    return [this](const TString& error) {
        OnFatalError(error);
    };
}

STATEFN(TBaseLocalTopicPartitionActor::StateDescribe) {
    YDB_LOG_CREATE_CONTEXT(LogPrefix,
        {"actorState", "StateDescribe"});
    switch (ev->GetTypeRewrite()) {
        hFunc(TEvNavigateResult, Handle);
        hFunc(TEvents::TEvWakeup, HandleOnDescribe);

        sFunc(TEvents::TEvPoison, PassAway);
    default:
        OnInitEvent(ev);
    }
}

void TBaseLocalTopicPartitionActor::DoCreatePipe() {
    YDB_LOG_TRACE("Create pipe",
        {"partitionTabletId", PartitionTabletId});

    Attempt = 0;
    CreatePipe();
    Become(&TBaseLocalTopicPartitionActor::StateCreatePipe);
}

void TBaseLocalTopicPartitionActor::CreatePipe() {
    NTabletPipe::TClientConfig config;
    config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
    PartitionPipeClient = RegisterWithSameMailbox(NTabletPipe::CreateClient(TThis::SelfId(), PartitionTabletId, config));
}

void TBaseLocalTopicPartitionActor::Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
    YDB_LOG_TRACE("Handle",
        {"ev", ev->Get()->ToString()});

    auto& msg = *ev->Get();
    if (msg.Status != NKikimrProto::OK) {
        if (Attempt++ == MaxAttempts) {
            return OnError("Pipe creation error");
        }
        return CreatePipe();
    }

    YDB_LOG_TRACE("Pipe has been connected");

    OnDescribeFinished();
}

void TBaseLocalTopicPartitionActor::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
    YDB_LOG_TRACE("Handle",
        {"ev", ev->Get()->ToString()});
    OnError("Pipe destroyed");
}

STATEFN(TBaseLocalTopicPartitionActor::StateCreatePipe) {
    YDB_LOG_CREATE_CONTEXT(LogPrefix,
        {"actorState", "StateCreatePipe"});
    switch (ev->GetTypeRewrite()) {
        hFunc(TEvTabletPipe::TEvClientConnected, Handle);
        hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);

        sFunc(TEvents::TEvPoison, PassAway);
    default:
        OnInitEvent(ev);
    }
}

void TBaseLocalTopicPartitionActor::PassAway() {
    if (PartitionPipeClient) {
        NTabletPipe::CloseAndForgetClient(SelfId(), PartitionPipeClient);
    }
    IActor::PassAway();
}

}
