#include "kafka_read_session_actor.h"
#include "kafka_read_session_utils.h"
#include <ydb/core/base/appdata.h>
#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KAFKA_PROXY

namespace NKafka {
static constexpr TDuration WAKEUP_INTERVAL = TDuration::Seconds(1);
static constexpr TDuration LOCK_PARTITION_DELAY = TDuration::Seconds(3);
static constexpr TKafkaUint16 ASSIGNMENT_VERSION = 3;

NActors::IActor* CreateKafkaReadSessionActor(const TContext::TPtr context, ui64 cookie) {
    return new TKafkaReadSessionActor(context, cookie);
}

void TKafkaReadSessionActor::Bootstrap(const NActors::TActorContext&) {
    Schedule(WAKEUP_INTERVAL, new TEvKafka::TEvWakeup());
    Become(&TKafkaReadSessionActor::StateWork);
}

NStructuredLog::TStructuredMessage TKafkaReadSessionActor::LogPrefix() {
    return YDB_LOG_CREATE_MESSAGE(
        {"actorClassName", "TKafkaReadSessionActor"},
        {"selfId", SelfId()},
        {"session", Session});
}

void TKafkaReadSessionActor::Die(const TActorContext& ctx) {
    YDB_LOG_DEBUG("PassAway",
        {LogPrefix()});
    for (auto& [topicName, topicInfo] : TopicsInfo) {
        NTabletPipe::CloseClient(ctx, topicInfo.PipeClient);
    }
    TBase::Die(ctx);
}

void TKafkaReadSessionActor::HandleWakeup(TEvKafka::TEvWakeup::TPtr, const TActorContext& ctx) {
    if (CheckHeartbeatIsExpired()) {
        YDB_LOG_DEBUG("Heartbeat expired",
            {LogPrefix()});
        CloseReadSession(ctx);
        return;
    }

    for (auto& [topicName, partitions]: NewPartitionsToLockOnTime) {
        for (auto partitionsIt = partitions.begin(); partitionsIt != partitions.end(); ) {
            if (partitionsIt->LockOn <= ctx.Now()) {
                TopicPartitions[topicName].ToLock.emplace(partitionsIt->PartitionId);
                NeedRebalance = true;
                partitionsIt = partitions.erase(partitionsIt);
            } else {
                ++partitionsIt;
            }
        }
    }

    Schedule(WAKEUP_INTERVAL, new TEvKafka::TEvWakeup());
}

void TKafkaReadSessionActor::CloseReadSession(const TActorContext& /*ctx*/) {
    Send(Context->ConnectionId, new TEvKafka::TEvKillReadSession());
}

void TKafkaReadSessionActor::HandleJoinGroup(TEvKafka::TEvJoinGroupRequest::TPtr ev, const TActorContext& ctx) {
    auto joinGroupRequest = ev->Get()->Request;

    if (CorellationId != 0) {
        CorellationId = 0;
        SendJoinGroupResponseFail(ctx, ev->Get()->CorrelationId, NextRequestError.Code, "JOIN_GROUP request already inflight");
        CloseReadSession(ctx);
        return;
    }

    if (NextRequestError.Code != NONE_ERROR) {
        SendJoinGroupResponseFail(ctx, ev->Get()->CorrelationId, NextRequestError.Code, NextRequestError.Message);
        CloseReadSession(ctx);
        return;
    }

    if (joinGroupRequest->MemberId.has_value() && joinGroupRequest->MemberId != "" && joinGroupRequest->MemberId != Session) {
        SendJoinGroupResponseFail(ctx, ev->Get()->CorrelationId, UNKNOWN_MEMBER_ID, TStringBuilder() << "unknown memberId# " << joinGroupRequest->MemberId);
        CloseReadSession(ctx);
        return;
    }

    if (!joinGroupRequest->GroupId.has_value() || (GroupId != "" && joinGroupRequest->GroupId.value() != GroupId)) {
        SendJoinGroupResponseFail(ctx, ev->Get()->CorrelationId, INVALID_GROUP_ID, TStringBuilder() << "invalid groupId# " << joinGroupRequest->GroupId.value_or(""));
        CloseReadSession(ctx);
        return;
    }

    switch (ReadStep) {
        case WAIT_JOIN_GROUP: { // join first time
            if (joinGroupRequest->ProtocolType.has_value() && !joinGroupRequest->ProtocolType.value().empty() && joinGroupRequest->ProtocolType.value() != SUPPORTED_JOIN_GROUP_PROTOCOL) {
                SendJoinGroupResponseFail(ctx, ev->Get()->CorrelationId, INVALID_REQUEST, TStringBuilder() << "unknown protocolType# " << joinGroupRequest->ProtocolType.value());
                CloseReadSession(ctx);
                return;
            }

            auto supportedProtocolFound = TryFillTopicsToRead(joinGroupRequest, TopicsToReadNames);

            GroupId = joinGroupRequest->GroupId.value();
            Session = TStringBuilder() << GroupId
                << "_" << ctx.SelfID.NodeId()
                << "_" << Cookie
                << "_" << TAppData::RandomProvider->GenRand64()
                << "_" << "kafka";

            if (!supportedProtocolFound) {
                SendJoinGroupResponseFail(ctx, ev->Get()->CorrelationId, INCONSISTENT_GROUP_PROTOCOL, TStringBuilder() << "unsupported assign protocol. Must be " << ASSIGN_STRATEGY_ROUNDROBIN);
                CloseReadSession(ctx);
                return;
            }

            if (TopicsToReadNames.size() == 0) {
                SendJoinGroupResponseFail(ctx, ev->Get()->CorrelationId, INVALID_REQUEST, "empty topics to read list");
                CloseReadSession(ctx);
                return;
            }

            CorellationId = ev->Get()->CorrelationId;
            AuthAndFindBalancers(ctx);
            break;
        }

        case READING: { // rejoin
            if (CheckTopicsListAreChanged(joinGroupRequest)) {
                SendJoinGroupResponseFail(ctx, ev->Get()->CorrelationId, REBALANCE_IN_PROGRESS); // tell client rejoin to group
                CloseReadSession(ctx);
                return;
            }
            ReadStep = WAIT_SYNC_GROUP;
            SendJoinGroupResponseOk(ctx, ev->Get()->CorrelationId);
            break;
        }

        default: {
            SendJoinGroupResponseFail(ctx, ev->Get()->CorrelationId, UNKNOWN_MEMBER_ID, TStringBuilder() << "unknown memberId# " << joinGroupRequest->MemberId);
            CloseReadSession(ctx);
            return;
        }
    }

    if (joinGroupRequest->SessionTimeoutMs > 0) {
        MaxHeartbeatTimeoutMs = TDuration::MilliSeconds(joinGroupRequest->SessionTimeoutMs);
    }
}

void TKafkaReadSessionActor::HandleSyncGroup(TEvKafka::TEvSyncGroupRequest::TPtr ev, const TActorContext& ctx) {
    auto syncGroupRequest = ev->Get()->Request;

    if (NextRequestError.Code != NONE_ERROR) {
        SendSyncGroupResponseFail(ctx, ev->Get()->CorrelationId, NextRequestError.Code, NextRequestError.Message);
        CloseReadSession(ctx);
        return;
    }

    if (ReadStep != WAIT_SYNC_GROUP || (syncGroupRequest->MemberId.has_value() && syncGroupRequest->MemberId != "" && syncGroupRequest->MemberId != Session)) {
        SendSyncGroupResponseFail(ctx, ev->Get()->CorrelationId, UNKNOWN_MEMBER_ID, TStringBuilder() << "unknown memberId# " << syncGroupRequest->MemberId);
        CloseReadSession(ctx);
        return;
    }

    if (syncGroupRequest->ProtocolType.has_value() && !syncGroupRequest->ProtocolType.value().empty() && syncGroupRequest->ProtocolType.value() != SUPPORTED_JOIN_GROUP_PROTOCOL) {
        SendSyncGroupResponseFail(ctx, ev->Get()->CorrelationId, INVALID_REQUEST, TStringBuilder() << "unknown protocolType# " << syncGroupRequest->ProtocolType.value());
        CloseReadSession(ctx);
        return;
    }

    if (syncGroupRequest->GroupId != GroupId) {
        SendSyncGroupResponseFail(ctx, ev->Get()->CorrelationId, INVALID_GROUP_ID, TStringBuilder() << "invalid groupId# " << syncGroupRequest->GroupId.value_or(""));
        CloseReadSession(ctx);
        return;
    }

    if (syncGroupRequest->GenerationId != GenerationId) {
        SendSyncGroupResponseFail(ctx, ev->Get()->CorrelationId, ILLEGAL_GENERATION, TStringBuilder() << "illegal generationId# " << syncGroupRequest->GenerationId << ", must be " << GenerationId);
        return;
    }

    ReadStep = READING;
    SendSyncGroupResponseOk(ctx, ev->Get()->CorrelationId);
    NeedRebalance = false;
}

void TKafkaReadSessionActor::HandleLeaveGroup(TEvKafka::TEvLeaveGroupRequest::TPtr ev, const TActorContext& ctx) {
    auto leaveGroupRequest = ev->Get()->Request;

    if (NextRequestError.Code != NONE_ERROR) {
        SendLeaveGroupResponseFail(ctx, ev->Get()->CorrelationId, NextRequestError.Code, NextRequestError.Message);
        CloseReadSession(ctx);
        return;
    }

    if (ReadStep == EReadSessionSteps::WAIT_JOIN_GROUP || (leaveGroupRequest->MemberId.has_value() && leaveGroupRequest->MemberId != "" && leaveGroupRequest->MemberId != Session)) {
        SendLeaveGroupResponseFail(ctx, ev->Get()->CorrelationId, UNKNOWN_MEMBER_ID, TStringBuilder() << "unknown memberId# " << leaveGroupRequest->MemberId.value_or(""));
        CloseReadSession(ctx);
        return;
    }

    if (leaveGroupRequest->GroupId != GroupId) {
        SendLeaveGroupResponseFail(ctx, ev->Get()->CorrelationId, INVALID_GROUP_ID, TStringBuilder() << "invalid groupId# " << leaveGroupRequest->GroupId.value_or(""));
        CloseReadSession(ctx);
        return;
    }

    SendLeaveGroupResponseOk(ctx, ev->Get()->CorrelationId);
    CloseReadSession(ctx);
}

void TKafkaReadSessionActor::HandleHeartbeat(TEvKafka::TEvHeartbeatRequest::TPtr ev, const TActorContext& ctx) {
    auto heartbeatRequest = ev->Get()->Request;

    if (NextRequestError.Code != NONE_ERROR) {
        SendHeartbeatResponseFail(ctx, ev->Get()->CorrelationId, NextRequestError.Code, NextRequestError.Message);
        CloseReadSession(ctx);
        return;
    }

    if (ReadStep != READING || heartbeatRequest->MemberId != Session || CheckHeartbeatIsExpired()) {
        SendHeartbeatResponseFail(ctx, ev->Get()->CorrelationId, EKafkaErrors::UNKNOWN_MEMBER_ID, TStringBuilder() << "unknown memberId# " << heartbeatRequest->MemberId);
        CloseReadSession(ctx);
        return;
    }

    if (heartbeatRequest->GroupId != GroupId) {
        SendHeartbeatResponseFail(ctx, ev->Get()->CorrelationId, INVALID_GROUP_ID, TStringBuilder() << "invalid groupId# " << heartbeatRequest->GroupId.value_or(""));
        CloseReadSession(ctx);
        return;
    }

    LastHeartbeatTime = TInstant::Now();
    EKafkaErrors error = NeedRebalance || GenerationId != heartbeatRequest->GenerationId ? EKafkaErrors::REBALANCE_IN_PROGRESS : EKafkaErrors::NONE_ERROR; // if REBALANCE_IN_PROGRESS, client rejoin
    SendHeartbeatResponseOk(ctx, ev->Get()->CorrelationId, error);
}

void TKafkaReadSessionActor::SendJoinGroupResponseOk(const TActorContext&, ui64 corellationId) {
    TJoinGroupResponseData::TPtr response = std::make_shared<TJoinGroupResponseData>();

    response->ProtocolType = SUPPORTED_JOIN_GROUP_PROTOCOL;
    response->ProtocolName = ASSIGN_STRATEGY_ROUNDROBIN;
    response->ErrorCode = EKafkaErrors::NONE_ERROR;
    response->GenerationId = GenerationId;
    response->MemberId = Session;

    Send(Context->ConnectionId, new TEvKafka::TEvResponse(corellationId, response, EKafkaErrors::NONE_ERROR));
}

void TKafkaReadSessionActor::SendJoinGroupResponseFail(const TActorContext&, ui64 corellationId, EKafkaErrors error, TString message) {
    YDB_LOG_CRIT("JOIN_GROUP failed",
        {LogPrefix()},
        {"reason", message});
    TJoinGroupResponseData::TPtr response = std::make_shared<TJoinGroupResponseData>();

    response->ErrorCode = error;

    Send(Context->ConnectionId, new TEvKafka::TEvResponse(corellationId, response, error));
}

void TKafkaReadSessionActor::SendSyncGroupResponseOk(const TActorContext& ctx, ui64 corellationId) {
    TSyncGroupResponseData::TPtr response = std::make_shared<TSyncGroupResponseData>();

    response->ProtocolType = SUPPORTED_JOIN_GROUP_PROTOCOL;
    response->ProtocolName = ASSIGN_STRATEGY_ROUNDROBIN;
    response->ErrorCode = EKafkaErrors::NONE_ERROR;

    auto assignment = BuildAssignmentAndInformBalancerIfRelease(ctx);

    TKafkaWriteBuffer buf(Context->Config.GetPacketSize());
    TKafkaWritable writable(buf);
    writable << ASSIGNMENT_VERSION;
    assignment.Write(writable, ASSIGNMENT_VERSION);
    response->AssignmentStr = buf.AsString();
    response->Assignment = response->AssignmentStr;

    Send(Context->ConnectionId, new TEvKafka::TEvResponse(corellationId, response, EKafkaErrors::NONE_ERROR));
}

void TKafkaReadSessionActor::SendSyncGroupResponseFail(const TActorContext&, ui64 corellationId, EKafkaErrors error, TString message) {
    YDB_LOG_CRIT("SYNC_GROUP failed",
        {LogPrefix()},
        {"reason", message});
    TSyncGroupResponseData::TPtr response = std::make_shared<TSyncGroupResponseData>();

    response->ErrorCode = error;
    response->Assignment = "";

    Send(Context->ConnectionId, new TEvKafka::TEvResponse(corellationId, response, error));
}

void TKafkaReadSessionActor::SendLeaveGroupResponseOk(const TActorContext&, ui64 corellationId) {
    TLeaveGroupResponseData::TPtr response = std::make_shared<TLeaveGroupResponseData>();

    response->ErrorCode = EKafkaErrors::NONE_ERROR;

    Send(Context->ConnectionId, new TEvKafka::TEvResponse(corellationId, response, EKafkaErrors::NONE_ERROR));
}

void TKafkaReadSessionActor::SendLeaveGroupResponseFail(const TActorContext&, ui64 corellationId, EKafkaErrors error, TString message) {
    YDB_LOG_CRIT("LEAVE_GROUP failed",
        {LogPrefix()},
        {"reason", message});
    TLeaveGroupResponseData::TPtr response = std::make_shared<TLeaveGroupResponseData>();

    response->ErrorCode = error;

    Send(Context->ConnectionId, new TEvKafka::TEvResponse(corellationId, response, error));
}

void TKafkaReadSessionActor::SendHeartbeatResponseOk(const TActorContext&, ui64 corellationId, EKafkaErrors error) {
    THeartbeatResponseData::TPtr response = std::make_shared<THeartbeatResponseData>();
    response->ErrorCode = error;
    Send(Context->ConnectionId, new TEvKafka::TEvResponse(corellationId, response, error));
}

void TKafkaReadSessionActor::SendHeartbeatResponseFail(const TActorContext&, ui64 corellationId, EKafkaErrors error, TString message) {
    THeartbeatResponseData::TPtr response = std::make_shared<THeartbeatResponseData>();
    YDB_LOG_CRIT("HEARTBEAT failed",
        {LogPrefix()},
        {"reason", message});
    response->ErrorCode = error;
    Send(Context->ConnectionId, new TEvKafka::TEvResponse(corellationId, response, error));
}

bool TKafkaReadSessionActor::CheckTopicsListAreChanged(const TMessagePtr<TJoinGroupRequestData> joinGroupRequestData) {
    THashSet<TString> topics;

    auto supportedProtocolFound = TryFillTopicsToRead(joinGroupRequestData, topics);
    if (!supportedProtocolFound) {
        return true;
    }

    return topics != TopicsToReadNames;
}

bool TKafkaReadSessionActor::CheckHeartbeatIsExpired() {
    auto now = TInstant::Now();
    return now - LastHeartbeatTime > MaxHeartbeatTimeoutMs;
}

bool TKafkaReadSessionActor::TryFillTopicsToRead(const TMessagePtr<TJoinGroupRequestData> request, THashSet<TString>& topics) {
    auto validProtocol = request->ProtocolType == SUPPORTED_JOIN_GROUP_PROTOCOL
        && AnyOf(request->Protocols, [](const TJoinGroupRequestData::TJoinGroupRequestProtocol& p) {
            return p.Name == ASSIGN_STRATEGY_ROUNDROBIN || p.Name == ASSIGN_STRATEGY_SERVER;
        });
    if (!validProtocol) {
        return false;
    }

    auto result = GetSubscriptions(*request);
    if (result.has_value()) {
        for (auto topic: result->Topics) {
            if (topic.has_value()) {
                YDB_LOG_DEBUG("JOIN_GROUP requested topic",
                    {LogPrefix()},
                    {"toRead", topic});

                auto normalizedTopicName = NormalizePath(Context->DatabasePath, topic.value());
                OriginalTopicNames[normalizedTopicName] = topic.value();
                OriginalTopicNames[normalizedTopicName + "/streamImpl"] = topic.value();
                topics.emplace(normalizedTopicName);
            }
        }
    }

    return true;
}

TConsumerProtocolAssignment TKafkaReadSessionActor::BuildAssignmentAndInformBalancerIfRelease(const TActorContext& ctx) {
    TConsumerProtocolAssignment assignment;
    YDB_LOG_DEBUG("SYNC_GROUP topics to assign",
        {LogPrefix()},
        {"count", TopicPartitions.size()});
    for (auto& [topicName, partitions] : TopicPartitions) {
        auto topicInfoIt = TopicsInfo.find(topicName);

        YDB_LOG_ENSURE(topicInfoIt != TopicsInfo.end(),
            {"topic", topicName},
            {"session", Session},
            {"group", GroupId},
            {"database", Context->DatabasePath});

        THashSet<ui64> finalPartitionsToRead;

        TConsumerProtocolAssignment::TopicPartition topicPartition;
        topicPartition.Topic = OriginalTopicNames[topicName];
        for (auto part: partitions.ToLock) {
            finalPartitionsToRead.emplace(part);
        }
        partitions.ToLock.clear();

        for (auto part: partitions.ReadingNow) {
            finalPartitionsToRead.emplace(part);
        }
        partitions.ReadingNow.clear();

        for (auto part: partitions.ToRelease) {
            finalPartitionsToRead.erase(part);
            InformBalancerAboutPartitionRelease(topicName, part, ctx);
        }
        partitions.ToRelease.clear();

        YDB_LOG_DEBUG("SYNC_GROUP partitions",
            {LogPrefix()},
            {"assigned", finalPartitionsToRead.size()});
        for (auto part: finalPartitionsToRead) {
            YDB_LOG_DEBUG("SYNC_GROUP assigned partition",
                {LogPrefix()},
                {"number", part});
            topicPartition.Partitions.push_back(part);
            partitions.ReadingNow.emplace(part);
        }
        assignment.AssignedPartitions.push_back(topicPartition);
    }

    return assignment;
}

void TKafkaReadSessionActor::HandlePipeConnected(TEvTabletPipe::TEvClientConnected::TPtr& ev, const TActorContext&) {
    const auto* msg = ev->Get();
    if (msg->Status != NKikimrProto::OK) {
        if (msg->Dead) {
            NextRequestError.Code = EKafkaErrors::INVALID_REQUEST;
            NextRequestError.Message = TStringBuilder()
                << "one of topics is deleted, tabletId# " << msg->TabletId;
        } else {
            NextRequestError.Code = EKafkaErrors::UNKNOWN_SERVER_ERROR;
            NextRequestError.Message = TStringBuilder()
                << "unable to connect to one of topics, tabletId# " << msg->TabletId;
        }
    }
}

void TKafkaReadSessionActor::HandlePipeDestroyed(TEvTabletPipe::TEvClientDestroyed::TPtr& ev, const TActorContext& ctx) {
    ProcessBalancerDead(ev->Get()->TabletId, ctx);
}

void TKafkaReadSessionActor::ProcessBalancerDead(ui64 tabletId, const TActorContext& ctx) {
    NewPartitionsToLockOnTime.clear();

    for (auto& [topicName, topicInfo] : TopicsInfo) {
        if (topicInfo.TabletID == tabletId) {
            auto partitionsIt = TopicPartitions.find(topicName);
            if (partitionsIt == TopicPartitions.end()) {
                return;
            }
            NeedRebalance = true;
            //release all partitions
            partitionsIt->second.ToLock.clear();
            partitionsIt->second.ToRelease.clear();
            for (auto readedPartition: partitionsIt->second.ReadingNow) {
                partitionsIt->second.ToRelease.emplace(readedPartition);
            }

            topicInfo.PipeClient = CreatePipeClient(topicInfo.TabletID, ctx);
            RegisterBalancerSession(topicInfo.FullConverter->GetInternalName(), topicInfo.PipeClient, topicInfo.Groups, ctx);
            return;
        }
    }

}

void TKafkaReadSessionActor::AuthAndFindBalancers(const TActorContext& ctx) {

    auto topicConverterFactory = std::make_shared<NPersQueue::TTopicNamesConverterFactory>(
        true, "", ""
    );
    auto topicHandler = std::make_unique<NPersQueue::TTopicsListController>(
        topicConverterFactory
    );

    TopicsToConverter = topicHandler->GetReadTopicsList(TopicsToReadNames, false, Context->DatabasePath,
        NKikimr::AppData()->FeatureFlags.GetEnableRelativePaths());
    if (!TopicsToConverter.IsValid) {
        SendJoinGroupResponseFail(ctx, CorellationId, INVALID_REQUEST, TStringBuilder() << "topicsToConverter is not valid");
        return;
    }

    ctx.Register(new NGRpcProxy::V1::TReadInitAndAuthActor(
        ctx, ctx.SelfID, GroupId, Cookie, Session, Context->DatabasePath, MakeSchemeCacheID(), nullptr, Context->Token.UserToken, TopicsToConverter,
        topicHandler->GetLocalCluster(), false));
}

void TKafkaReadSessionActor::HandleBalancerError(TEvPersQueue::TEvError::TPtr& ev, const TActorContext& ctx) {
    if (CorellationId != 0) {
        SendJoinGroupResponseFail(ctx, CorellationId, ConvertErrorCode(ev->Get()->Record.GetCode()), ev->Get()->Record.GetDescription());
        CloseReadSession(ctx);
        CorellationId = 0;
    } else {
        NextRequestError.Code = ConvertErrorCode(ev->Get()->Record.GetCode());
        NextRequestError.Message = ev->Get()->Record.GetDescription();
    }
}

void TKafkaReadSessionActor::HandleAuthOk(NGRpcProxy::V1::TEvPQProxy::TEvAuthResultOk::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_DEBUG("JOIN_GROUP auth success. Topics",
        {LogPrefix()},
        {"count", ev->Get()->TopicAndTablets.size()});

    for (const auto& [name, t] : ev->Get()->TopicAndTablets) {
        auto internalName = t.TopicNameConverter->GetInternalName();
        TopicsInfo.insert_or_assign(internalName, NGRpcProxy::TTopicHolderBase(t));
        FullPathToConverter[t.TopicNameConverter->GetPrimaryPath()] = t.TopicNameConverter;
        FullPathToConverter[t.TopicNameConverter->GetSecondaryPath()] = t.TopicNameConverter;
    }

    Send(Context->ConnectionId, new TEvKafka::TEvReadSessionInfo(GroupId));

    for (auto& [topicName, topicInfo] : TopicsInfo) {
        topicInfo.PipeClient = CreatePipeClient(topicInfo.TabletID, ctx);
        RegisterBalancerSession(topicInfo.FullConverter->GetInternalName(), topicInfo.PipeClient, topicInfo.Groups, ctx);
    }

    if (CorellationId != 0) {
        SendJoinGroupResponseOk(ctx, CorellationId);
        CorellationId = 0;
        ReadStep = WAIT_SYNC_GROUP;
    }
}

void TKafkaReadSessionActor::HandleAuthCloseSession(NGRpcProxy::V1::TEvPQProxy::TEvCloseSession::TPtr& ev, const TActorContext& ctx) {
    if (CorellationId != 0) {
        SendJoinGroupResponseFail(ctx, CorellationId, ConvertErrorCode(ev->Get()->ErrorCode), TStringBuilder() << "auth failed. " << ev->Get()->Reason);
        CorellationId = 0;
    }

    CloseReadSession(ctx);
}

TActorId TKafkaReadSessionActor::CreatePipeClient(ui64 tabletId, const TActorContext& ctx) {
    NTabletPipe::TClientConfig clientConfig;
    clientConfig.CheckAliveness = false;
    clientConfig.RetryPolicy = RetryPolicyForPipes;
    return ctx.RegisterWithSameMailbox(NTabletPipe::CreateClient(ctx.SelfID, tabletId, clientConfig));
}

void TKafkaReadSessionActor::RegisterBalancerSession(const TString& topic, const TActorId& pipe, const TVector<ui32>& groups, const TActorContext& ctx) {
    YDB_LOG_INFO("Register session",
        {LogPrefix()},
        {"topic", topic});
    auto request = MakeHolder<TEvPersQueue::TEvRegisterReadSession>();

    auto& req = request->Record;
    req.SetSession(Session);
    req.SetClientNode(Context->KafkaClient);
    ActorIdToProto(pipe, req.MutablePipeClient());
    req.SetClientId(GroupId);

    for (ui32 i = 0; i < groups.size(); ++i) {
        req.AddGroups(groups[i]);
    }

    NTabletPipe::SendData(ctx, pipe, request.Release());
}

void TKafkaReadSessionActor::HandleLockPartition(TEvPersQueue::TEvLockPartition::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    YDB_LOG_DEBUG("Partition lock is coming from PQRB",
        {LogPrefix()},
        {"topic", record.GetTopic()},
        {"partition", record.GetPartition()});

    YDB_LOG_ENSURE(record.GetSession() == Session,
        {"expected", Session},
        {"actual", record.GetSession()},
        {"topic", record.GetTopic()},
        {"database", Context->DatabasePath});
    YDB_LOG_ENSURE(record.GetClientId() == GroupId,
        {"expected", GroupId},
        {"actual", record.GetClientId()},
        {"topic", record.GetTopic()},
        {"database", Context->DatabasePath});
    YDB_LOG_ENSURE(record.GetGeneration() > 0,
        {"topic", record.GetTopic()},
        {"partition", record.GetPartition()},
        {"database", Context->DatabasePath});

    auto path = record.GetPath();
    if (path.empty()) {
        path = record.GetTopic();
    }

    auto converterIter = FullPathToConverter.find(NPersQueue::NormalizeFullPath(path));
    if (converterIter == FullPathToConverter.end()) {
        YDB_LOG_INFO("Ignored ev lock path not recognized",
            {LogPrefix()},
            {"topic", record.GetTopic()},
            {"partition", record.GetPartition()});
        return;
    }

    const auto topicName = converterIter->second->GetInternalName();

    auto topicInfoIt = TopicsInfo.find(topicName);
    if (topicInfoIt == TopicsInfo.end() || (topicInfoIt->second.PipeClient != ActorIdFromProto(record.GetPipeClient()))) {
        YDB_LOG_INFO("Ignored ev lock topic is unknown",
            {LogPrefix()},
            {"topic", record.GetTopic()},
            {"partition", record.GetPartition()});
        return;
    }

    TNewPartitionToLockInfo partitionToLock;
    partitionToLock.LockOn = ctx.Now() + LOCK_PARTITION_DELAY;
    partitionToLock.PartitionId = record.GetPartition();
    NewPartitionsToLockOnTime[topicName].push_back(partitionToLock);
}

void TKafkaReadSessionActor::HandleReleasePartition(TEvPersQueue::TEvReleasePartition::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    const ui32 group = record.HasGroup() ? record.GetGroup() : 0;
    YDB_LOG_DEBUG("Partition release is coming from PQRB",
        {LogPrefix()},
        {"topic", record.GetTopic()},
        {"group", group});

    YDB_LOG_ENSURE(record.GetSession() == Session,
        {"expected", Session},
        {"actual", record.GetSession()},
        {"topic", record.GetTopic()},
        {"database", Context->DatabasePath});
    YDB_LOG_ENSURE(record.GetClientId() == GroupId,
        {"expected", GroupId},
        {"actual", record.GetClientId()},
        {"topic", record.GetTopic()},
        {"database", Context->DatabasePath});

    auto pathIt = FullPathToConverter.find(NPersQueue::NormalizeFullPath(record.GetPath()));
    YDB_LOG_ENSURE(pathIt != FullPathToConverter.end(),
        {"path", record.GetPath()},
        {"topic", record.GetTopic()},
        {"database", Context->DatabasePath});

    auto topicInfoIt = TopicsInfo.find(pathIt->second->GetInternalName());
    YDB_LOG_ENSURE(topicInfoIt != TopicsInfo.end(),
        {"topic", pathIt->second->GetInternalName()},
        {"path", record.GetPath()},
        {"database", Context->DatabasePath});

    if (topicInfoIt->second.PipeClient != ActorIdFromProto(record.GetPipeClient())) {
        YDB_LOG_INFO("Ignored ev release topic is unknown",
            {LogPrefix()},
            {"topic", record.GetTopic()});
        return;
    }

    auto newPartitionsToLockIt = NewPartitionsToLockOnTime.find(pathIt->second->GetInternalName());
    auto newPartitionsToLockCount = newPartitionsToLockIt == NewPartitionsToLockOnTime.end() ? 0 : newPartitionsToLockIt->second.size();

    auto topicPartitionsIt = TopicPartitions.find(pathIt->second->GetInternalName());
    YDB_LOG_ENSURE(1 <= (topicPartitionsIt.IsEnd() ? 0 : topicPartitionsIt->second.ToLock.size() + topicPartitionsIt->second.ReadingNow.size()) + newPartitionsToLockCount,
        {"topic", record.GetTopic()},
        {"path", record.GetPath()},
        {"database", Context->DatabasePath});

    auto partitionToRelease = record.GetGroup() - 1;

    if (newPartitionsToLockIt != NewPartitionsToLockOnTime.end()) {
        auto& newPartitions = newPartitionsToLockIt->second;
        for (auto& newPartition : newPartitions) {
            if (newPartition.PartitionId == partitionToRelease) {
                InformBalancerAboutPartitionRelease(topicInfoIt->first, partitionToRelease, ctx);

                auto tmp = std::move(newPartitions);
                newPartitions.reserve(tmp.size() - 1);

                for (auto& t : tmp) {
                    if (t.PartitionId != partitionToRelease) {
                        newPartitions.push_back(t);
                    }
                }

                return;
            }
        }
    }

    if (topicPartitionsIt != TopicPartitions.end()) {
        if (topicPartitionsIt->second.ToLock.contains(partitionToRelease)) {
            InformBalancerAboutPartitionRelease(topicInfoIt->first, partitionToRelease, ctx);
            topicPartitionsIt->second.ToLock.erase(partitionToRelease);
            return;
        }

        if (topicPartitionsIt->second.ReadingNow.contains(partitionToRelease) && !topicPartitionsIt->second.ToRelease.contains(partitionToRelease)) {
            InformBalancerAboutPartitionRelease(topicInfoIt->first, partitionToRelease, ctx);
            NeedRebalance = true;
            topicPartitionsIt->second.ReadingNow.erase(partitionToRelease);
            return;
        }
    }

    YDB_LOG_INFO("Ignored ev release partition isn`t locked",
        {LogPrefix()},
        {"topic", record.GetTopic()},
        {"partitionToRelease", partitionToRelease});
}

void TKafkaReadSessionActor::InformBalancerAboutPartitionRelease(const TString& topic, ui64 partition, const TActorContext& ctx) {
    YDB_LOG_INFO("Released",
        {LogPrefix()},
        {"topic", topic},
        {"partition", partition});
    auto request = MakeHolder<TEvPersQueue::TEvPartitionReleased>();

    auto topicIt = TopicsInfo.find(topic);
    YDB_LOG_ENSURE(topicIt != TopicsInfo.end(),
        {"topic", topic},
        {"partition", partition},
        {"session", Session},
        {"database", Context->DatabasePath});

    auto& req = request->Record;
    req.SetSession(Session);
    ActorIdToProto(topicIt->second.PipeClient, req.MutablePipeClient());
    req.SetClientId(GroupId);
    req.SetTopic(topicIt->second.FullConverter->GetPrimaryPath());
    req.SetPartition(partition);

    NTabletPipe::SendData(ctx, topicIt->second.PipeClient, request.Release());
}

} // namespace NKafka
