#include "mlp_consumer.h"
#include "mlp_storage.h"

#include <ydb/core/persqueue/common/key.h>
#include <ydb/core/persqueue/public/config.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/library/persqueue/counter_time_keeper/counter_time_keeper.h>

#include <util/generic/algorithm.h>
#include <util/generic/serialized_enum.h>
#include <util/stream/format.h>

#include <cmath>
#include <ranges>

#define YDB_LOG_THIS_FILE_COMPONENT Service

namespace NKikimr::NPQ::NMLP {

namespace {

static constexpr size_t MaxWALCount = 1024;

enum class EKvCookie {
    InitialRead = 1,
    WALRead = 2,
    TxWrite = 3,
    BackgroundWrite = 4
};

enum EWakeUpTag {
    Regular = 1,
    Processing = 2,
    UpdateChildPartitions = 3,
};

enum class ESendCookie {
    SendToPQTablet = 1,
};

void ReplyError(const TActorIdentity selfActorId, ui32 partitionId, const TActorId& sender, ui64 cookie, TString&& error) {
    selfActorId.Send(sender, new TEvPQ::TEvMLPErrorResponse(partitionId, Ydb::StatusIds::UNAVAILABLE, std::move(error)), 0, cookie);
}

const auto& GetEvPtr(const auto& request) {
    if constexpr (requires { request.Ev; }) {
        return request.Ev;
    } else {
        return request;
    }
}

template<typename T>
void ReplyErrorAll(const TActorIdentity selfActorId, ui32 partitionId, std::deque<T>& queue) {
    for (auto& ev : queue) {
        ReplyError(selfActorId, partitionId, GetEvPtr(ev)->Sender, GetEvPtr(ev)->Cookie, "Actor destroyed");
    }
    queue.clear();
}

template<typename T>
void RollbackAll(const TActorIdentity selfActorId, ui32 partitionId, std::deque<T>& queue) {
    for (auto& ev : queue) {
        ReplyError(selfActorId, partitionId, ev.Sender, ev.Cookie, "Rollback");
    }
    queue.clear();
}

template<typename R>
R* MakeOkResponse(ui32 partitionId) {
    Y_UNUSED(partitionId);
    return new R();
}

template<>
TEvPQ::TEvMLPPurgeResponse* MakeOkResponse<TEvPQ::TEvMLPPurgeResponse>(ui32 partitionId) {
    return new TEvPQ::TEvMLPPurgeResponse(partitionId);
}

template<typename R, typename T>
void ReplyOk(const TActorIdentity selfActorId, ui32 partitionId, T& ev) {
    selfActorId.Send(ev.Sender, MakeOkResponse<R>(partitionId), 0, ev.Cookie);
}

template<typename R, typename T>
void ReplyOk(const TActorIdentity selfActorId, ui32 partitionId, std::deque<T>& queue) {
    for (auto& ev : queue) {
        ReplyOk<R>(selfActorId, partitionId, ev);
    }
    queue.clear();
}

template<typename R>
void ReplyOffsetsOk(const TActorIdentity selfActorId, const NActors::TActorId& sender, ui64 cookie,
    const absl::flat_hash_map<ui64, EOperationResult>& offsetResults) {
    auto* response = new R();
    auto& protoResults = *response->Record.MutableOffsetResults();
    for (const auto& [offset, status] : offsetResults) {
        protoResults[offset] = ToProto(status);
    }
    selfActorId.Send(sender, response, 0, cookie);
}

template<typename R>
void ReplyOffsetsOkAll(const TActorIdentity selfActorId, std::deque<TOffsetsResult>& queue) {
    for (auto& ev : queue) {
        ReplyOffsetsOk<R>(selfActorId, ev.Sender, ev.Cookie, ev.OffsetResults);
    }
    queue.clear();
}

}

TString MakeSnapshotKey(ui32 partitionId, const TString& consumerName) {
    TKeyPrefix ikey(TKeyPrefix::EType::TypeMLPConsumerData, TPartitionId(partitionId), TKeyPrefix::EMark::MarkMLPSnapshot);
    ikey.Append(consumerName.c_str(), consumerName.size());

    return ikey.ToString();
}

static constexpr char WALSeparator = '|';

TString MakeWALKey(ui32 partitionId, const TString& consumerName, ui64 index) {
    TKeyPrefix ikey(TKeyPrefix::EType::TypeMLPConsumerData, TPartitionId(partitionId), TKeyPrefix::EMark::MarkMLPWAL);
    ikey.Append(consumerName.c_str(), consumerName.size());
    ikey.Append(WALSeparator);

    auto bucket = Sprintf("%.16llX", index);
    ikey.Append(bucket.data(), bucket.size());

    return ikey.ToString();
}

TString MinWALKey(ui32 partitionId, const TString& consumerName) {
    return MakeWALKey(partitionId, consumerName, 0);
}

TString MaxWALKey(ui32 partitionId, const TString& consumerName) {
    return MakeWALKey(partitionId, consumerName, Max<ui64>());
}

static TStorage::TStorageSettings StorageSettingsFromConfig(const NKikimrPQ::TPQTabletConfig::TConsumer& config, const NKikimrPQ::TPQTabletConfig::TPartition& partitionConfig) {
    const bool keepMessageOrder = config.GetKeepMessageOrder();
    std::vector<ui32> parentPartitionId;
    for (ui32 p : partitionConfig.GetParentPartitionIds()) {
        parentPartitionId.push_back(p);
    }
    return TStorage::TStorageSettings{
        .KeepMessageOrder = keepMessageOrder,
        .ParentPartitionId = std::move(parentPartitionId),
    };
}

void AddReadWAL(std::unique_ptr<TEvKeyValue::TEvRequest>& request, ui32 partitionId, const TString& consumerName, ui64 fromIndex = 0) {
    auto* readWAL = request->Record.AddCmdReadRange();
    readWAL->MutableRange()->SetFrom(MakeWALKey(partitionId, consumerName, fromIndex));
    readWAL->MutableRange()->SetIncludeFrom(false);
    readWAL->MutableRange()->SetTo(MaxWALKey(partitionId, consumerName));
    readWAL->MutableRange()->SetIncludeTo(true);
    readWAL->SetIncludeData(true);
}

TConsumerActor::TConsumerActor(
    const TString& database,
    ui64 tabletId,
    const TActorId& tabletActorId,
    ui32 partitionId,
    const TActorId& partitionActorId,
    ui64 partitionGeneration,
    const NKikimrPQ::TPQTabletConfig& topicConfig,
    const NKikimrPQ::TPQTabletConfig_TConsumer& config,
    std::optional<TDuration> retentionPeriod, ui64 partitionEndOffset,
    NMonitoring::TDynamicCounterPtr& detailedMetricsRoot)
    : TBaseTabletActor(tabletId, tabletActorId, NKikimrServices::EServiceKikimr::PQ_MLP_CONSUMER)
    , Database(database)
    , PartitionId(partitionId)
    , PartitionActorId(partitionActorId)
    , PartitionGeneration(partitionGeneration)
    , TopicConfig(topicConfig)
    , Config(config)
    , RetentionPeriod(retentionPeriod)
    , PartitionEndOffset(partitionEndOffset)
    , Storage(std::make_unique<TStorage>(TAppData::TimeProvider, StorageSettingsFromConfig(Config, GetPartitionConfig())))
    , DetailedMetricsRoot(detailedMetricsRoot) {
}

void TConsumerActor::Bootstrap() {
    LOG_D(
        "Start MLP consumer",
        {"configName", Config.GetName()}
    );
    Become(&TConsumerActor::StateInit);

    UpdateStorageConfig();
    InitializeDetailedMetrics();

    auto request = std::make_unique<TEvKeyValue::TEvRequest>();
    request->Record.SetCookie(static_cast<ui64>(EKvCookie::InitialRead));
    request->Record.AddCmdRead()->SetKey(MakeSnapshotKey(PartitionId, Config.GetName()));
    AddReadWAL(request, PartitionId, Config.GetName());

    Send(TabletActorId, std::move(request));

    Schedule(WakeupInterval, new TEvents::TEvWakeup(EWakeUpTag::Regular));
}

void TConsumerActor::PassAway() {
    LOG_D("PassAway");

    RollbackAll(SelfId(), PartitionId,PendingReadQueue);
    RollbackAll(SelfId(), PartitionId, PendingCommitQueue);
    RollbackAll(SelfId(), PartitionId, PendingUnlockQueue);
    RollbackAll(SelfId(), PartitionId, PendingChangeMessageDeadlineQueue);
    RollbackAll(SelfId(), PartitionId, PendingPurgeQueue);

    ReplyErrorAll(SelfId(), PartitionId, ReadRequestsQueue);
    ReplyErrorAll(SelfId(), PartitionId, CommitRequestsQueue);
    ReplyErrorAll(SelfId(), PartitionId, UnlockRequestsQueue);
    ReplyErrorAll(SelfId(), PartitionId, ChangeMessageDeadlineRequestsQueue);
    ReplyErrorAll(SelfId(), PartitionId, PurgeRequestsQueue);

    if (DLQMoverActorId) {
        Send(DLQMoverActorId, new TEvents::TEvPoison());
    }

    Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvUnlink(0));

    TBase::PassAway();
}

TStructuredMessage TConsumerActor::BuildLogPrefix() const {
    return YDB_LOG_CREATE_MESSAGE(
        {"partition", PartitionId},
        {"consumer", Config.GetName()});
}

void TConsumerActor::Queue(TEvPQ::TEvMLPReadRequest::TPtr& ev) {
    LOG_D(
        "Queue TEvPQ::TEvMLPReadRequest",
        {"ev", ev->Get()->Record.ShortDebugString()}
    );
    ReadRequestsQueue.push_back({
        .Ev = std::move(ev),
    });
}

void TConsumerActor::Queue(TEvPQ::TEvMLPCommitRequest::TPtr& ev) {
    LOG_D(
        "Queue TEvPQ::TEvMLPCommitRequest",
        {"ev", ev->Get()->Record.ShortDebugString()}
    );
    CommitRequestsQueue.push_back(std::move(ev));
}

void TConsumerActor::Queue(TEvPQ::TEvMLPUnlockRequest::TPtr& ev) {
    LOG_D(
        "Queue TEvPQ::TEvMLPUnlockRequest",
        {"ev", ev->Get()->Record.ShortDebugString()}
    );
    UnlockRequestsQueue.push_back(std::move(ev));
}

void TConsumerActor::Queue(TEvPQ::TEvMLPChangeMessageDeadlineRequest::TPtr& ev) {
    LOG_D(
        "Queue TEvPQ::TEvMLPChangeMessageDeadlineRequest",
        {"ev", ev->Get()->Record.ShortDebugString()}
    );
    ChangeMessageDeadlineRequestsQueue.push_back(std::move(ev));
}

void TConsumerActor::Queue(TEvPQ::TEvMLPPurgeRequest::TPtr& ev) {
    LOG_D(
        "Queue TEvPQ::TEvMLPPurgeRequest",
        {"ev", ev->Get()->Record.ShortDebugString()}
    );
    PurgeRequestsQueue.push_back(std::move(ev));
}

void TConsumerActor::Queue(TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId::TPtr& ev) {
    LOG_D(
        "Queue TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId",
        {"ev", ev->Get()->Record.ShortDebugString()}
    );
    UpdateExternalLockedMessageGroupsIdRequestsQueue.push_back(std::move(ev));
}

void TConsumerActor::Handle(TEvPQ::TEvMLPReadRequest::TPtr& ev) {
    Queue(ev);
    ScheduleProcessing();
}

void TConsumerActor::Handle(TEvPQ::TEvMLPCommitRequest::TPtr& ev) {
    Queue(ev);
    ScheduleProcessing();
}

void TConsumerActor::Handle(TEvPQ::TEvMLPUnlockRequest::TPtr& ev) {
    Queue(ev);
    ScheduleProcessing();
}

void TConsumerActor::Handle(TEvPQ::TEvMLPChangeMessageDeadlineRequest::TPtr& ev) {
    Queue(ev);
    ScheduleProcessing();
}

void TConsumerActor::Handle(TEvPQ::TEvMLPPurgeRequest::TPtr& ev) {
    Queue(ev);
    ScheduleProcessing();
}

void TConsumerActor::Handle(TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId::TPtr& ev) {
    Queue(ev);
    ScheduleProcessing();
}

void TConsumerActor::HandleOnInit(TEvKeyValue::TEvResponse::TPtr& ev) {
    LOG_D("HandleOnInit TEvKeyValue::TEvResponse");
    auto& record = ev->Get()->Record;

    if (record.GetStatus() != NMsgBusProxy::MSTATUS_OK) {
        return Restart(TStringBuilder() << "Received KV error on initialization: " << record.GetStatus());
    }

    switch (record.GetCookie()) {
        case static_cast<int>(EKvCookie::InitialRead): {
            if (record.ReadResultSize() != 1) {
                return Restart(TStringBuilder() << "Unexpected KV response on initialization: " << record.ReadResultSize());
            }

            auto& readResult = record.GetReadResult(0);

            switch(readResult.GetStatus()) {
                case NKikimrProto::OK: {
                    YDB_LOG_ENSURE(readResult.HasValue() && readResult.GetValue().size());

                    NKikimrPQ::TMLPStorageSnapshot snapshot;
                    if (!snapshot.ParseFromString(readResult.GetValue())) {
                        return Restart(TStringBuilder() << "Parse snapshot error");
                    }

                    if (Config.GetName() != snapshot.GetConfiguration().GetConsumerName()) {
                        return Restart(TStringBuilder() << "Snapshot consumer id mismatch: " << Config.GetName() << " vs " << snapshot.GetConfiguration().GetConsumerName());
                    }

                    if (Config.GetGeneration() == snapshot.GetConfiguration().GetGeneration()) {
                        LOG_D("Read snapshot");
                        HasSnapshot = true;
                        LastWALIndex = snapshot.GetWALIndex();
                        Storage->Initialize(snapshot);
                    } else {
                        LOG_W(
                            "Received snapshot from old consumer vs",
                            {"generation", Config.GetGeneration()},
                            {"snapshotConfigurationGeneration", snapshot.GetConfiguration().GetGeneration()}
                        );
                    }

                    break;
                }
                case NKikimrProto::NODATA: {
                    LOG_D("Initializing new consumer");
                    break;
                }
                default:
                    return Restart(TStringBuilder() << "Received KV response error on initialization: " << readResult.GetStatus());
            }
        }
            [[fallthrough]];

        case static_cast<int>(EKvCookie::WALRead): {
            if (record.ReadRangeResultSize() != 1) {
                return Restart(TStringBuilder() << "Unexpected KV response on initialization: " << record.ReadResultSize());
            }

            auto& walResult = record.GetReadRangeResult(0);

            switch(walResult.GetStatus()) {
                case NKikimrProto::OK:
                case NKikimrProto::OVERRUN: {
                    for (auto& w : walResult.GetPair()) {
                        NKikimrPQ::TMLPStorageWAL wal;
                        if (!wal.ParseFromString(w.GetValue())) {
                            return Restart(TStringBuilder() << "Parse wal error");
                        }

                        if (Config.GetGeneration() == wal.GetGeneration()) {
                            LOG_D(
                                "Read WAL",
                                {"wKey", w.key()}
                            );
                            LastWALIndex = wal.GetWALIndex();
                            Storage->ApplyWAL(wal);
                        } else {
                            LOG_W(
                                "Received WAL from old consumer vs",
                                {"generation", Config.GetGeneration()},
                                {"walGeneration", wal.GetGeneration()},
                                {"key", w.key()}
                            );
                        }
                    }

                    if (walResult.GetStatus() == NKikimrProto::OVERRUN) {
                        LOG_D("WAL overrun");
                        auto request = std::make_unique<TEvKeyValue::TEvRequest>();
                        request->Record.SetCookie(static_cast<ui64>(EKvCookie::WALRead));

                        auto* readWAL = request->Record.AddCmdReadRange();
                        readWAL->MutableRange()->SetFrom(walResult.GetPair().rbegin()->GetKey());
                        readWAL->MutableRange()->SetIncludeFrom(false);
                        readWAL->MutableRange()->SetTo(MaxWALKey(PartitionId, Config.GetName()));
                        readWAL->MutableRange()->SetIncludeTo(true);
                        readWAL->SetIncludeData(true);

                        Send(TabletActorId, std::move(request));
                        return;
                    }

                    break;
                }
                case NKikimrProto::NODATA: {
                    LOG_D("Initializing new consumer");
                    break;
                }
                default:
                    return Restart(TStringBuilder() << "Received KV response error on initialization: " << walResult.GetStatus());
            }

            break;
        }
        default:
            YDB_LOG_ENSURE(false,
                {"c", record.GetCookie()});
    }

    Storage->FinishInitialization();
    StorageRecovered = true;
    CommitIfNeeded();
    UpdateLockedGroupsIdInChildPartitions(true);

    if (!FetchMessagesIfNeeded()) {
        LOG_D("Initialized");
        NotifyPQRB(true);
        Become(&TConsumerActor::StateWork);
        ProcessEventQueue();
    }
}

void TConsumerActor::Handle(TEvKeyValue::TEvResponse::TPtr& ev) {
    LOG_D(
        "HandleOnWrite TEvKeyValue::TEvResponse",
        {"ev", ev->Get()->Record.ShortDebugString()}
    );

    auto& record = ev->Get()->Record;

    if (record.GetStatus() != NMsgBusProxy::MSTATUS_OK) {
        return Restart(TStringBuilder() << "Received KV error on write: " << record.GetStatus()
            << " " << record.GetErrorReason());
    }

    if (record.WriteResultSize() != 1) {
        return Restart(TStringBuilder() << "Unexpected KV response on write: " << record.WriteResultSize());
    }

    auto& writeResult = record.GetWriteResult(0);
    if (writeResult.GetStatus() != NKikimrProto::OK) {
        return Restart(TStringBuilder() << "Received KV response error on write: " << writeResult.GetStatus());
    }

    if (record.GetCookie() == static_cast<ui64>(EKvCookie::BackgroundWrite)) {
        LOG_D("Background write finished");
        return;
    }

    YDB_LOG_ENSURE(CurrentStateFunc() == &TConsumerActor::StateWrite,
        {"c", record.GetCookie()});

    LOG_D("TX write finished");
    Become(&TConsumerActor::StateWork);

    CommitIfNeeded();
    UpdateChildPartitionsOnCommit();

    if (!PendingReadQueue.empty()) {
        auto msgs = std::exchange(PendingReadQueue, {});
        RegisterWithSameMailbox(CreateMessageEnricher(TabletId, PartitionId, Config.GetName(), std::move(msgs)));
    }
    ReplyOffsetsOkAll<TEvPQ::TEvMLPCommitResponse>(SelfId(), PendingCommitQueue);
    ReplyOffsetsOkAll<TEvPQ::TEvMLPUnlockResponse>(SelfId(), PendingUnlockQueue);
    ReplyOffsetsOkAll<TEvPQ::TEvMLPChangeMessageDeadlineResponse>(SelfId(), PendingChangeMessageDeadlineQueue);
    ReplyOk<TEvPQ::TEvMLPPurgeResponse>(SelfId(), PartitionId, PendingPurgeQueue);

    MoveToDLQIfPossible();
    FetchMessagesIfNeeded();
    ScheduleProcessing();
}

void TConsumerActor::CommitIfNeeded() {
    auto offset = Storage->GetFirstUncommittedOffset();
    LOG_D(
        "Try commit",
        {"offset", offset},
        {"lastCommittedOffset", LastCommittedOffset}
    );
    if (LastCommittedOffset != offset) {
        Send(PartitionActorId, MakeEvCommit(Config, offset));
        LastCommittedOffset = offset;
    }
}

void TConsumerActor::UpdateChildPartitionsOnCommit() {
    if (GetPartitionConfig().GetStatus() == NKikimrPQ::ETopicPartitionStatus::Active) {
        return;
    }
    bool update = false;
    if (LastCommittedOffset == PartitionEndOffset) {
        update = ChildPartitionsOrderManager.SetSendFullStateToAll(TChildPartitionsOrderManager::ESendReasons::Done, Storage->GetEstimatedLockedMessageGroupsIdSizeFromSelfAndParents());
    }
    if (!update) {
        if (PartitionEndOffset <= Storage->GetLastOffset()) {
            update = ChildPartitionsOrderManager.SetSendFullStateToAll(TChildPartitionsOrderManager::ESendReasons::Commit, Storage->GetEstimatedLockedMessageGroupsIdSizeFromSelfAndParents());
        }
    }
    if (update) {
        UpdateLockedGroupsIdInChildPartitions(false);
    }
}

void TConsumerActor::UpdateStorageConfig() {
    LOG_D(
        "Update config",
        {"retentionPeriod", (RetentionPeriod.has_value() ? RetentionPeriod->ToString() : "infinity")},
            {"config",
        Config.ShortDebugString()}
    );

    YDB_LOG_ENSURE(Storage->GetKeepMessageOrder() == Config.GetKeepMessageOrder(),
        {"initial", Storage->GetKeepMessageOrder()},
        {"new", Config.GetKeepMessageOrder()});
    Storage->SetMaxMessageProcessingCount(Config.GetMaxProcessingAttempts());
    Storage->SetRetentionPeriod(RetentionPeriod);
    Storage->SetReceiveAttemptIdPeriod(TDuration::MilliSeconds(Config.GetReadRequestAttemptIdPeriodMs()));
    if (Config.GetDeadLetterPolicyEnabled() && Config.GetDeadLetterPolicy() != NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_UNSPECIFIED) {
        Storage->SetDeadLetterPolicy(Config.GetDeadLetterPolicy());
    } else {
        Storage->SetDeadLetterPolicy(std::nullopt);
    }
}

void TConsumerActor::InitializeDetailedMetrics() {
    if (DetailedMetricsAreEnabled(TopicConfig)) {
        DetailedMetrics = std::make_unique<TDetailedMetrics>(Config, DetailedMetricsRoot);
    } else {
        DetailedMetrics = nullptr;
    }
}

void TConsumerActor::Handle(TEvPQ::TEvMLPConsumerUpdateConfig::TPtr& ev) {
    YDB_LOG_ENSURE(Config.GetGeneration() == ev->Get()->Config.GetGeneration(),
        {"c", Config.GetName()},
        {"l", Config.GetGeneration()},
        {"r", ev->Get()->Config.GetGeneration()});

    TopicConfig = std::move(ev->Get()->TopicConfig);
    Config = std::move(ev->Get()->Config);
    RetentionPeriod = std::move(ev->Get()->RetentionPeriod);
    DetailedMetricsRoot = std::move(ev->Get()->DetailedMetricsRoot);

    UpdateStorageConfig();
    InitializeDetailedMetrics();
    UpdateLockedGroupsIdInChildPartitions(false);

    ScheduleProcessing();
}

void TConsumerActor::HandleInit(TEvPQ::TEvEndOffsetChanged::TPtr& ev) {
    LOG_D(
        "Handle TEvPQ::TEvEndOffsetChanged",
        {"offset", ev->Get()->Offset}
    );
    PartitionEndOffset = ev->Get()->Offset;
}

void TConsumerActor::Handle(TEvPQ::TEvEndOffsetChanged::TPtr& ev) {
    LOG_D(
        "Handle TEvPQ::TEvEndOffsetChanged",
        {"offset", ev->Get()->Offset}
    );
    PartitionEndOffset = ev->Get()->Offset;
    FetchMessagesIfNeeded();
}

void TConsumerActor::Handle(TEvPQ::TEvGetMLPConsumerStateRequest::TPtr& ev) {
    auto response = std::make_unique<TEvPQ::TEvGetMLPConsumerStateResponse>();
    response->RetentionPeriod = RetentionPeriod;
    response->Config = Config;

    for (auto it = Storage->begin(); it != Storage->end(); ++it) {
        auto msg = *it;

        response->Messages.push_back({
            .Offset = msg.Offset,
            .Status = static_cast<ui8>(msg.Status),
            .ProcessingCount = msg.ProcessingCount,
            .ProcessingDeadline = msg.ProcessingDeadline,
            .WriteTimestamp = msg.WriteTimestamp
        });
    }

    Send(ev->Sender, std::move(response), 0, ev->Cookie);
}

void TConsumerActor::RetryChildPartitionSync(ui32 partitionId) {
    if (ChildPartitionsOrderManager.SetSendFullStateByPartitionId(partitionId, TChildPartitionsOrderManager::ESendReasons::DeliveryProblem)) {
        Schedule(ChildPartitionsOrderManager.UpdateChildPartitionsBackoff.Next(), new TEvents::TEvWakeup(EWakeUpTag::UpdateChildPartitions));
    }
}

void TConsumerActor::Handle(TEvPQ::TEvMLPErrorResponse::TPtr& ev) {
    LOG_D(
        "Handle TEvPQ::TEvMLPErrorResponse",
        {"partitionId", ev->Get()->GetPartitionId()},
            {"status", ev->Get()->GetStatus()},
            {"error", ev->Get()->Record.GetErrorMessage()}
    );
    RetryChildPartitionSync(ev->Get()->GetPartitionId());
}

void TConsumerActor::Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
    if (ev->Cookie == static_cast<int>(ESendCookie::SendToPQTablet)) {
        FirstPipeCacheRequest = true;
    } else {
        bool update = ChildPartitionsOrderManager.SetSendFullStateByCookie(ev->Cookie, TChildPartitionsOrderManager::ESendReasons::DeliveryProblem);
        if (update) {
            Schedule(ChildPartitionsOrderManager.UpdateChildPartitionsBackoff.Next(), new TEvents::TEvWakeup(EWakeUpTag::UpdateChildPartitions));
        }
    }
}

STFUNC(TConsumerActor::StateInit) {
    NPersQueue::TCounterTimeKeeper<ui64> keeper(CPUUsageMetric);

    switch (ev->GetTypeRewrite()) {
        hFunc(TEvPQ::TEvMLPReadRequest, Queue);
        hFunc(TEvPQ::TEvMLPCommitRequest, Queue);
        hFunc(TEvPQ::TEvMLPUnlockRequest, Queue);
        hFunc(TEvPQ::TEvMLPChangeMessageDeadlineRequest, Queue);
        hFunc(TEvPQ::TEvMLPPurgeRequest, Queue);
        hFunc(TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId, Queue);
        hFunc(TEvPQ::TEvMLPConsumerUpdateConfig, Handle);
        hFunc(TEvPQ::TEvEndOffsetChanged, HandleInit);
        hFunc(TEvPQ::TEvGetMLPConsumerStateRequest, Handle);
        hFunc(TEvPQ::TEvMLPConsumerMonRequest, Handle);
        hFunc(TEvKeyValue::TEvResponse, HandleOnInit);
        hFunc(TEvPersQueue::TEvResponse, HandleOnInit);
        hFunc(TEvPQ::TEvError, Handle);
        hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
        hFunc(TEvPQ::TEvMLPErrorResponse, Handle);
        hFunc(TEvents::TEvWakeup, Handle);
        sFunc(TEvents::TEvPoison, PassAway);
        default:
            LOG_E(
                "Unexpected",
                {"event", EventStr("StateInit", ev)}
            );
            YDB_LOG_VERIFY_DEBUG(false,
                {"Unexpected", EventStr("StateInit", ev)});
    }
}

STFUNC(TConsumerActor::StateWork) {
    NPersQueue::TCounterTimeKeeper<ui64> keeper(CPUUsageMetric);

    switch (ev->GetTypeRewrite()) {
        hFunc(TEvPQ::TEvMLPReadRequest, Handle);
        hFunc(TEvPQ::TEvMLPCommitRequest, Handle);
        hFunc(TEvPQ::TEvMLPUnlockRequest, Handle);
        hFunc(TEvPQ::TEvMLPChangeMessageDeadlineRequest, Handle);
        hFunc(TEvPQ::TEvMLPPurgeRequest, Handle);
        hFunc(TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId, Handle);
        hFunc(TEvPQ::TEvMLPConsumerUpdateConfig, Handle);
        hFunc(TEvPQ::TEvEndOffsetChanged, Handle);
        hFunc(TEvPQ::TEvGetMLPConsumerStateRequest, Handle);
        hFunc(TEvPQ::TEvMLPConsumerMonRequest, Handle);
        hFunc(TEvKeyValue::TEvResponse, Handle);
        hFunc(TEvPQ::TEvProxyResponse, Handle);
        hFunc(TEvPersQueue::TEvResponse, Handle);
        hFunc(TEvPQ::TEvError, Handle);
        hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
        hFunc(TEvPQ::TEvMLPErrorResponse, Handle);
        hFunc(TEvPQ::TEvMLPDLQMoverResponse, Handle);
        hFunc(TEvents::TEvWakeup, Handle);
        sFunc(TEvents::TEvPoison, PassAway);
        default:
            LOG_E(
                "Unexpected",
                {"event", EventStr("StateWork", ev)}
            );
            YDB_LOG_VERIFY_DEBUG(false,
                {"Unexpected", EventStr("StateWork", ev)});
    }
}

STFUNC(TConsumerActor::StateWrite) {
    NPersQueue::TCounterTimeKeeper<ui64> keeper(CPUUsageMetric);

    switch (ev->GetTypeRewrite()) {
        hFunc(TEvPQ::TEvMLPReadRequest, Queue);
        hFunc(TEvPQ::TEvMLPCommitRequest, Queue);
        hFunc(TEvPQ::TEvMLPUnlockRequest, Queue);
        hFunc(TEvPQ::TEvMLPChangeMessageDeadlineRequest, Queue);
        hFunc(TEvPQ::TEvMLPPurgeRequest, Queue);
        hFunc(TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId, Queue);
        hFunc(TEvPQ::TEvMLPConsumerUpdateConfig, Handle);
        hFunc(TEvPQ::TEvEndOffsetChanged, Handle);
        hFunc(TEvPQ::TEvGetMLPConsumerStateRequest, Handle);
        hFunc(TEvPQ::TEvMLPConsumerMonRequest, Handle);
        hFunc(TEvKeyValue::TEvResponse, Handle);
        hFunc(TEvPQ::TEvProxyResponse, Handle);
        hFunc(TEvPersQueue::TEvResponse, Handle);
        hFunc(TEvPQ::TEvError, Handle);
        hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
        hFunc(TEvPQ::TEvMLPErrorResponse, Handle);
        hFunc(TEvPQ::TEvMLPDLQMoverResponse, Handle);
        hFunc(TEvents::TEvWakeup, Handle);
        sFunc(TEvents::TEvPoison, PassAway);
        default:
            LOG_E(
                "Unexpected",
                {"event", EventStr("StateWrite", ev)}
            );
            YDB_LOG_VERIFY_DEBUG(false,
                {"Unexpected", EventStr("StateWrite", ev)});
    }
}

void TConsumerActor::Restart(TString&& error) {
    LOG_E(error);

    Send(TabletActorId, new TEvents::TEvPoison());

    PassAway();
}

bool TConsumerActor::InStateWork() const {
    return CurrentStateFunc() == &TConsumerActor::StateWork;
}

void TConsumerActor::ScheduleProcessing() {
    if (ProcessingScheduled || !InStateWork()) {
        return;
    }

    const bool force = NextForcedProcessingTime <= TAppData::TimeProvider->Now();
    const bool dlqEmptyOrAlreadyProcessing = DLQMoverActorId || Storage->DLQEmpty();
    if (!force &&
        ReadRequestsQueue.empty() &&
        CommitRequestsQueue.empty() &&
        UnlockRequestsQueue.empty() &&
        ChangeMessageDeadlineRequestsQueue.empty() &&
        PurgeRequestsQueue.empty() &&
        UpdateExternalLockedMessageGroupsIdRequestsQueue.empty() &&
        dlqEmptyOrAlreadyProcessing &&
        Storage->IsBatchEmpty()) {
        return;
    }

    auto now = TAppData::TimeProvider->Now();
    TDuration delay = NextProcessingTime > now && dlqEmptyOrAlreadyProcessing
        ? NextProcessingTime - now
        : TDuration::Zero();
    ProcessingScheduled = true;
    Schedule(delay, new TEvents::TEvWakeup(EWakeUpTag::Processing));
}

void TConsumerActor::ProcessEventQueue() {
    // Must not apply queued ops while a KV persist is in flight (StateWrite):
    // callers are gated by InStateWork(); Persist() switches to StateWrite only after this turn starts.
    YDB_LOG_ENSURE(InStateWork());

    LOG_D("ProcessEventQueue");

    NextProcessingTime = TAppData::TimeProvider->Now() + TDuration::MilliSeconds(AppData()->PQConfig.GetMLPBatchWindowMilliSeconds());
    NextForcedProcessingTime = TAppData::TimeProvider->Now() + TDuration::Seconds(1);

    for (auto& ev : CommitRequestsQueue) {
        absl::flat_hash_map<ui64, EOperationResult> offsetResults;
        offsetResults.reserve(ev->Get()->Record.GetOffset().size());
        for (auto offset : ev->Get()->Record.GetOffset()) {
            offsetResults.emplace(offset, Storage->Commit(offset));
        }

        if (Storage->IsBatchEmpty()) {
            ReplyOffsetsOk<TEvPQ::TEvMLPCommitResponse>(SelfId(), ev->Sender, ev->Cookie, offsetResults);
        } else {
            PendingCommitQueue.emplace_back(ev->Sender, ev->Cookie, std::move(offsetResults));
        }
    }
    CommitRequestsQueue.clear();

    for (auto& ev : UnlockRequestsQueue) {
        absl::flat_hash_map<ui64, EOperationResult> offsetResults;
        offsetResults.reserve(ev->Get()->Record.GetOffset().size());
        for (auto offset : ev->Get()->Record.GetOffset()) {
            offsetResults.emplace(offset, Storage->Unlock(offset));
        }

        if (Storage->IsBatchEmpty()) {
            ReplyOffsetsOk<TEvPQ::TEvMLPUnlockResponse>(SelfId(), ev->Sender, ev->Cookie, offsetResults);
        } else {
            PendingUnlockQueue.emplace_back(ev->Sender, ev->Cookie, std::move(offsetResults));
        }
    }
    UnlockRequestsQueue.clear();

    for (auto& ev : ChangeMessageDeadlineRequestsQueue) {
        absl::flat_hash_map<ui64, EOperationResult> offsetResults;
        offsetResults.reserve(ev->Get()->Record.GetMessage().size());
        for (const auto& message : ev->Get()->Record.GetMessage()) {
            offsetResults.emplace(
                message.GetOffset(),
                Storage->ChangeMessageDeadline(message.GetOffset(), TInstant::Seconds(message.GetDeadlineTimestampSeconds())));
        }

        if (Storage->IsBatchEmpty()) {
            ReplyOffsetsOk<TEvPQ::TEvMLPChangeMessageDeadlineResponse>(SelfId(), ev->Sender, ev->Cookie, offsetResults);
        } else {
            PendingChangeMessageDeadlineQueue.emplace_back(ev->Sender, ev->Cookie, std::move(offsetResults));
        }
    }
    ChangeMessageDeadlineRequestsQueue.clear();

    for (auto& ev : PurgeRequestsQueue) {
        auto toOffset = PartitionEndOffset;
        if (auto evToOffset = ev->Get()->GetToOffset()) {
            const auto committedOffset = Storage->GetFirstUncommittedOffset();
            toOffset = Max(committedOffset, *evToOffset);
            if (toOffset == committedOffset) {
                // Replayed replication offsets must preserve locks and individual commits.
                // A preceding operation in this batch may still need to be persisted.
                if (Storage->IsBatchEmpty()) {
                    Send(ev->Sender, new TEvPQ::TEvMLPPurgeResponse(PartitionId), 0, ev->Cookie);
                } else {
                    PendingPurgeQueue.emplace_back(ev->Sender, ev->Cookie);
                }
                continue;
            }
        }

        Storage->Purge(toOffset);
        PendingPurgeQueue.emplace_back(ev->Sender, ev->Cookie);
    }
    PurgeRequestsQueue.clear();

    for (auto& ev : UpdateExternalLockedMessageGroupsIdRequestsQueue) {
        const NKikimrPQ::TEvMLPUpdateExternalLockedMessageGroupsId& record = ev->Get()->Record;
        auto updateResult = Storage->UpdateExternalLockedMessageGroupsId(record.GetUpdate());
        LOG_D(
            "UpdateExternalLockedMessageGroupsId",
            {"applied", updateResult.Applied},
            {"invalid", updateResult.Invalid},
            {"modeChanged", updateResult.ModeChanged},
            {"setChanged", updateResult.SetChanged},
            {"versionChanged", updateResult.VersionChanged},
            {"shortDebugStringRecordUpdate", ShortDebugString(record.GetUpdate())}
        );
        if (updateResult.Applied) {
            ChildPartitionsOrderManager.SetSendFullStateToAll(updateResult.ModeChanged ? TChildPartitionsOrderManager::ESendReasons::ParentChange : TChildPartitionsOrderManager::ESendReasons::Commit, Storage->GetEstimatedLockedMessageGroupsIdSizeFromSelfAndParents());
        }
    }
    UpdateExternalLockedMessageGroupsIdRequestsQueue.clear();

    Storage->ProccessDeadlines();
    // remove messages expired by retention so that a FIFO group whose first live message is delayed is not readable
    Storage->Compact();
    LOG_T(
        "Dump NPQLOGPREFIX, afterDeadlinesDump",
        {"afterDeadlinesDump", Storage->DebugString()}
    );

    auto now = TAppData::TimeProvider->Now();

    TStorage::TPosition position;
    std::deque<TReadRequest> readRequestsQueue;
    for (auto& request : ReadRequestsQueue) {
        auto& ev = request.Ev;
        // Use the same `now` reference for the whole batch so that a zero VisibilityTimeout yields
        // visibilityDeadline == now (i.e. the message is delivered but unlocked immediately).
        auto visibilityDeadline = now + ev->Get()->GetProcessingTimeout();

        absl::flat_hash_set<ui32> skipMessageGroups; // TODO: remove after SQS migration finished
        skipMessageGroups.reserve(ev->Get()->Record.GetSkipMessageGroup().size());
        for (auto& skipMessageGroup : ev->Get()->Record.GetSkipMessageGroup()) {
            skipMessageGroups.insert(static_cast<ui32>(Hash(skipMessageGroup)) & 0x7FFFFFFF);
        }

        auto read = Storage->Read(
            now,
            visibilityDeadline,
            position,
            skipMessageGroups,
            ev->Get()->GetMaxNumberOfMessages(),
            ev->Get()->GetReceiveAttemptId()
        );
        if (read.Rejected) {
            Send(ev->Sender, new TEvPQ::TEvMLPErrorResponse(PartitionId, Ydb::StatusIds::BAD_REQUEST, "Receive attempt names a message behind the head of its ordered group"), 0, ev->Cookie);
            continue;
        }
        auto messages = std::move(read.Messages);

        const TDuration waitDuration = now - request.WaitForMessagesStartedAt;
        if (messages.empty() && ev->Get()->GetWaitDeadline() <= now) {
            // Optimization: do not need to upload the message body.
            LOG_D(
                "Reply empty result",
                {"sender", ev->Sender},
                            {"cookie",
                ev->Cookie}
            );
            auto response = std::make_unique<TEvPQ::TEvMLPReadResponse>();
            response->Record.SetWaitDurationMs(waitDuration.MilliSeconds());
            Send(ev->Sender, response.release(), 0, ev->Cookie);
            continue;
        } else if (messages.empty()) {
            request.WaitForMessagesStartedAt = Min(request.WaitForMessagesStartedAt, now);
            readRequestsQueue.push_back(std::move(request));
            continue;
        }

        PendingReadQueue.emplace_back(ev->Sender, ev->Cookie, std::move(messages), waitDuration);
    }

    ReadRequestsQueue = std::move(readRequestsQueue);

    Persist();
}

void TConsumerActor::Persist() {
    LOG_D("Persist");

    auto batch = Storage->ExtractBatch();
    if (batch.Empty()) {
        LOG_D("Batch is empty");
        MoveToDLQIfPossible();
        return;
    }

    Become(&TConsumerActor::StateWrite);

    LOG_T(
        "Dump befor",
        {"persist", Storage->DebugString()}
    );

    auto tryInlineChannel = [](auto& write) {
        if (write->GetValue().size() < 2048) {
            write->SetStorageChannel(NKikimrClient::TKeyValueRequest::INLINE);
        }
    };

    auto withWAL = HasSnapshot && Storage->GetMessageCount() > 32 && !batch.GetPurged();
    if (withWAL) {
        auto key = MakeWALKey(PartitionId, Config.GetName(), ++LastWALIndex);

        NKikimrPQ::TMLPStorageWAL wal;
        wal.SetGeneration(Config.GetGeneration());
        wal.SetWALIndex(LastWALIndex);
        batch.SerializeTo(wal);

        auto data = wal.SerializeAsString();
        LOG_D(
            "Write WAL",
            {"size", data.size()},
            {"key", key}
        );

        auto request = std::make_unique<TEvKeyValue::TEvRequest>();
        request->Record.SetCookie(static_cast<ui64>(EKvCookie::TxWrite));
        auto* write = request->Record.AddCmdWrite();
        write->SetKey(std::move(key));
        write->SetValue(std::move(data));
        tryInlineChannel(write);

        Send(TabletActorId, std::move(request));
    }

    if (!withWAL || LastWALIndex % MaxWALCount == 0) {
        HasSnapshot = true;

        NKikimrPQ::TMLPStorageSnapshot snapshot;

        auto* config = snapshot.MutableConfiguration();
        config->SetConsumerName(Config.GetName());
        config->SetGeneration(Config.GetGeneration());
        Storage->SerializeTo(snapshot);

        snapshot.SetWALIndex(LastWALIndex);

        auto request = std::make_unique<TEvKeyValue::TEvRequest>();

        auto cookie = withWAL ? static_cast<ui64>(EKvCookie::BackgroundWrite) : static_cast<ui64>(EKvCookie::TxWrite);
        request->Record.SetCookie(cookie);

        auto* write = request->Record.AddCmdWrite();
        write->SetKey(MakeSnapshotKey(PartitionId, Config.GetName()));
        write->SetValue(snapshot.SerializeAsString());
        write->SetPriority(withWAL ? ::NKikimrClient::TKeyValueRequest::BACKGROUND : ::NKikimrClient::TKeyValueRequest::REALTIME);
        tryInlineChannel(write);


        auto from = MinWALKey(PartitionId, Config.GetName());
        auto to = MakeWALKey(PartitionId, Config.GetName(), LastWALIndex);

        LOG_D(
            "Delete old",
            {"WAL", from},
            {"to", to}
        );

        auto* del = request->Record.AddCmdDeleteRange();
        del->MutableRange()->SetFrom(std::move(from));
        del->MutableRange()->SetIncludeFrom(true);
        del->MutableRange()->SetTo(std::move(to));
        del->MutableRange()->SetIncludeTo(true);

        Send(TabletActorId, std::move(request));

        LOG_D(
            "Write Snapshot",
            {"count", Storage->GetMessageCount()},
                    {"size",
            write->GetValue().size()},
                    {"cookie", cookie}
        );
    }
}

size_t TConsumerActor::RequiredToFetchMessageCount() const {
    auto& metrics = Storage->GetMetrics();

    auto maxMessages = Storage->HasRetentionExpiredMessages() ? Storage->MaxMessages : Storage->MinMessages;
    if (metrics.UnprocessedMessageCount <= metrics.InflightMessageCount / 4) {
        maxMessages = std::max<size_t>(maxMessages, metrics.InflightMessageCount + metrics.InflightMessageCount / 2);
    }
    if (metrics.LockedMessageCount * 2 > metrics.UnprocessedMessageCount) {
        maxMessages = std::max<size_t>(maxMessages, metrics.LockedMessageCount * 2 - metrics.UnprocessedMessageCount);
    }
    if (const size_t missingGroups = FifoUnlockedGroupDeficit()) {
        const size_t estimate = EstimateFetchCountForNewGroups(metrics.InflightMessageCount, metrics.InflightMessageGroupCount, missingGroups);
        maxMessages = std::max(maxMessages, estimate);
    }

    return std::min(maxMessages, Storage->MaxMessages - metrics.InflightMessageCount);
}

// messages whose group head is already in flight are Unprocessed but not readable,
// so check the number of groups
size_t TConsumerActor::FifoUnlockedGroupDeficit() const {
    if (!Config.GetKeepMessageOrder()) {
        return 0;
    }
    const float unlockedGroupsRatio = ClampVal<float>(AppData()->PQConfig.GetMLPUnlockedGroupsRatio(), 0.0, 1.0);
    if (unlockedGroupsRatio <= 0.0f) {
        return 0;
    }
    auto& metrics = Storage->GetMetrics();
    const size_t inflightGroups = metrics.InflightMessageGroupCount;
    const size_t lockedGroups = metrics.LockedMessageGroupCount;
    const size_t readableGroups = inflightGroups > lockedGroups ? inflightGroups - lockedGroups : 0;
    const size_t targetReadableGroups = static_cast<size_t>(std::ceil(unlockedGroupsRatio * inflightGroups));
    return readableGroups < targetReadableGroups ? targetReadableGroups - readableGroups : 0;
}

bool TConsumerActor::FetchMessagesIfNeeded() {
    if (AppData()->FeatureFlags.GetEnableMLPConsumerInFlightMutateDisabled()) {
        LOG_D("Fetch messages is disabled");
        return false;
    }


    if (Storage->GetMessageCount() > 0) {
        LastTimeWithMessages = TAppData::TimeProvider->Now();
        NotifyPQRB();
    }

    if (FetchInProgress) {
        return false;
    }

    if (PartitionEndOffset <= Storage->GetLastOffset()) {
        LOG_D(
            "Skip fetch: partition end offset is vs",
            {"reached", PartitionEndOffset},
            {"storageLastOffset", Storage->GetLastOffset()}
        );
        return false;
    }

    auto& metrics = Storage->GetMetrics();
    if (metrics.InflightMessageCount >= Storage->MaxMessages) {
        LOG_D("Skip fetch: infly limit exceeded");
        return false;
    }
    if (!Config.GetKeepMessageOrder()
        && metrics.InflightMessageCount >= Storage->MinMessages
        && metrics.UnprocessedMessageCount >= metrics.LockedMessageCount * 2
        && metrics.UnprocessedMessageCount >= metrics.InflightMessageCount / 4
        && !Storage->HasRetentionExpiredMessages()) {
        LOG_D(
            "Skip fetch: there are enough messages",
            {"inflightMessageCount", metrics.InflightMessageCount},
            {"unprocessedMessageCount", metrics.UnprocessedMessageCount},
            {"lockedMessageCount", metrics.LockedMessageCount}
        );
        return false;
    }

    FetchInProgress = true;

    auto maxMessages = RequiredToFetchMessageCount();
    LOG_D(
        "Fetching messages from offset",
        {"maxMessages", maxMessages},
        {"storageLastOffset", Storage->GetLastOffset()},
            {"partitionActorId",
        PartitionActorId}
    );
    Send(TabletActorId, MakeEvPQRead(Config.GetName(), PartitionId, Storage->GetLastOffset(), maxMessages));

    return true;
}

void TConsumerActor::Handle(TEvPQ::TEvProxyResponse::TPtr& ev) {
    LOG_D("Handle TEvPQ::TEvProxyResponse");

    YDB_LOG_ENSURE(IsSucess(ev),
        {"e", ev->Get()->Response->DebugString()});
}

void TConsumerActor::HandleOnInit(TEvPersQueue::TEvResponse::TPtr& ev) {
    LOG_D("Initialized");
    Become(&TConsumerActor::StateWork);
    Handle(ev);
}

void TConsumerActor::Handle(TEvPersQueue::TEvResponse::TPtr& ev) {
    LOG_D("Handle TEvPersQueue::TEvResponse");

    FetchInProgress = false;

    if (!IsSucess(ev)) {
        LOG_W(
            "Fetch messages",
            {"failed", ev->Get()->Record.DebugString()}
        );
        return;
    }

    auto& response = ev->Get()->Record;
    YDB_LOG_ENSURE(response.GetPartitionResponse().HasCmdReadResult());
    auto& results = response.GetPartitionResponse().GetCmdReadResult();

    bool allMessagesAdded = false;
    size_t logicalMessageCount = 0;

    auto lastOffset = Storage->GetLastOffset();
    for (auto& result : results.GetResult()) {
        const ui64 resultLogicalMessageCount = result.GetLogicalMessageCount();
        const ui64 resultEndOffset = result.GetOffset() + resultLogicalMessageCount;
        if (lastOffset >= resultEndOffset) {
            continue;
        }

        TString messageGroupId;
        size_t delaySeconds = Config.GetDefaultDelayMessageTimeMs() / 1000;

        NKikimrPQClient::TDataChunk proto;
        bool res = proto.ParseFromString(result.GetData());
        YDB_LOG_ENSURE(res,
            {"o", result.GetOffset()});

        for (auto& attr : *proto.MutableMessageMeta()) {
            if (attr.key() == MESSAGE_ATTRIBUTE_KEY) {
                messageGroupId = std::move(*attr.mutable_value());
            } else if (attr.key() == MESSAGE_ATTRIBUTE_DELAY_SECONDS) {
                delaySeconds = std::stoul(attr.value());
            }
        }

        allMessagesAdded = Storage->AddMessage(
            result.GetOffset(),
            !messageGroupId.empty(),
            static_cast<ui32>(Hash(messageGroupId)),
            TInstant::MilliSeconds(result.GetWriteTimestampMS()),
            TDuration::Seconds(delaySeconds),
            resultLogicalMessageCount
        );
        if (!allMessagesAdded) {
            break;
        }
        logicalMessageCount += resultLogicalMessageCount;
        lastOffset = resultEndOffset;
    }

    LOG_D(
        "Fetched messages",
        {"messageCount", logicalMessageCount}
    );

    if (allMessagesAdded) {
        FetchMessagesIfNeeded();
    }

    if (logicalMessageCount > 0) {
        LastTimeWithMessages = TAppData::TimeProvider->Now();
        NotifyPQRB();
    }
    ScheduleProcessing();
}

void TConsumerActor::Handle(TEvPQ::TEvError::TPtr& ev) {
    Restart(TStringBuilder() << "Received error: " << ev->Get()->Error);
}

void TConsumerActor::MoveToDLQIfPossible() {
    if (DLQMoverActorId) {
        return;
    }

    auto messages = Storage->GetDLQMessages();
    if (!messages.empty()) {
        LOG_D(
            "Move",
            {"toDLQ", JoinSeq(", ", messages)}
        );
        DLQMoverActorId = RegisterWithSameMailbox(CreateDLQMover({
            .ParentActorId = SelfId(),
            .Database = Database,
            .TabletId = TabletId,
            .PartitionId = PartitionId,
            .ConsumerName = Config.GetName(),
            .ConsumerGeneration = Config.GetGeneration(),
            .DestinationTopic = NormalizeDlqTopicPath(Config.GetDeadLetterQueue(), Database),
            .Messages = std::move(messages)
        }));
    }
}

void TConsumerActor::Handle(TEvPQ::TEvMLPDLQMoverResponse::TPtr& ev) {
    LOG_D("Handle TEvPQ::TEvMLPDLQMoverResponse");

    if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
        LOG_W(
            "Error moving messages to the DLQ",
            {"DLQ", ev->Get()->ErrorDescription}
        );
        Storage->WakeUpDLQ();
    }

    auto& moved = ev->Get()->MovedMessages;
    LOG_D(
        "Moved to the",
        {"DLQ", JoinSeq(", ", moved | std::views::transform(AsTDLQMessage))}
    );

    DLQMoverActorId = {};
    for (auto [offset, seqNo] : moved) {
        auto result = Storage->MarkDLQMoved({
            .Offset = offset,
            .SeqNo = seqNo
        });
        YDB_LOG_ENSURE(result,
            {"o", offset},
            {"s", seqNo});
    }

    ScheduleProcessing();
}

void TConsumerActor::Handle(TEvents::TEvWakeup::TPtr& ev) {
    LOG_D(
        "Handle TEvents::TEvWakeup",
        {"tag", ev->Get()->Tag}
    );
    switch (ev->Get()->Tag) {
        case EWakeUpTag::UpdateChildPartitions:
            UpdateLockedGroupsIdInChildPartitions(false);
            return;
        case EWakeUpTag::Processing:
            // The flag is reset in any state: the scheduled wakeup is consumed here, so
            // ScheduleProcessing() must be able to schedule a new one for later requests.
            ProcessingScheduled = false;
            if (!InStateWork()) {
                return;
            }
            ProcessEventQueue();
            return;
        case EWakeUpTag::Regular:
            if (InStateWork()) {
                FetchMessagesIfNeeded();
                if (!ProcessingScheduled) {
                    ProcessEventQueue();
                }
                ScheduleProcessing();
            }
            UpdateMetrics();
            NotifyPQRB(true);
            Schedule(WakeupInterval, new TEvents::TEvWakeup(EWakeUpTag::Regular));
            return;
    }
}

void TConsumerActor::SendToPQTablet(std::unique_ptr<IEventBase> ev) {
    auto forward = std::make_unique<TEvPipeCache::TEvForward>(ev.release(), TabletId, FirstPipeCacheRequest, static_cast<int>(ESendCookie::SendToPQTablet));
    Send(MakePipePerNodeCacheID(false), forward.release(), IEventHandle::FlagTrackDelivery);
    FirstPipeCacheRequest = false;
}

bool TConsumerActor::UseForReading() const {
    if (!Storage->HasUnlockedMessageGroupsId()) {
        return false;
    }
    return LastTimeWithMessages > TAppData::TimeProvider->Now() - NoMessagesTimeout || LastCommittedOffset < PartitionEndOffset;
}

void TConsumerActor::NotifyPQRB(bool force) {
    auto useForReading = UseForReading();
    if (force || useForReading != LastUseForReading) {
        auto ev = std::make_unique<TEvPQ::TEvMLPConsumerStatus>(Config.GetName(), PartitionId, useForReading);

        const auto& metrics = Storage->GetMetrics();

        ev->Record.SetLockedMessageCount(metrics.LockedMessageCount);
        ev->Record.SetDelayedMessageCount(metrics.DelayedMessageCount);
        ev->Record.SetMessageCount(GetMessageCountInQueue(*Storage, PartitionEndOffset));
        if (StorageRecovered) {
            ev->Record.SetReadyMessageCount(Storage->GetReadyMessageCount(PartitionEndOffset));
            // The requests that have not been processed yet may get messages, so they are not waiting.
            ev->Record.SetWaitingReadRequestCount(CountIf(ReadRequestsQueue, [](const TReadRequest& request) {
                return request.WaitForMessagesStartedAt != TInstant::Max();
            }));
        } else {
            // It is not known yet which messages are committed, and all the requests wait for the recovery.
            // The field is set explicitly: without it PQRB estimates ready messages by MessageCount.
            ev->Record.SetReadyMessageCount(0);
            ev->Record.SetWaitingReadRequestCount(ReadRequestsQueue.size());
        }

        Send(PartitionActorId, std::move(ev));
        LastUseForReading = useForReading;
    }
}

const NKikimrPQ::TPQTabletConfig::TPartition& TConsumerActor::GetPartitionConfig(ui32 partitionId) const {
    const NKikimrPQ::TPQTabletConfig::TPartition* configPtr = NPQ::GetPartitionConfigFromAllPartitions(TopicConfig, partitionId);
    YDB_LOG_ENSURE(configPtr != nullptr,
        {"partitionId", partitionId},
        {"selfPartitionId", PartitionId});
    return *configPtr;
}

const NKikimrPQ::TPQTabletConfig::TPartition& TConsumerActor::GetPartitionConfig() const {
    return GetPartitionConfig(PartitionId);
}

bool TConsumerActor::EnumerateChildrenPartitionsWithKeepOrder() {
    if (!Config.GetKeepMessageOrder()) {
        Y_ASSERT(ChildPartitionsOrderManager.Empty());
        return false;
    }
    const auto& partitionConfig = GetPartitionConfig();
    for (const auto childPartitionId : partitionConfig.GetChildPartitionIds()) {
        if (ChildPartitionsOrderManager.ChildrenPartitionWithKeepOrder.contains(childPartitionId)) {
            continue;
        }
        const auto& childPartitionConfig = GetPartitionConfig(childPartitionId);
        const auto childTabletId = childPartitionConfig.GetTabletId();
        ChildPartitionsOrderManager.ChildrenPartitionWithKeepOrder[childPartitionId] = TChildPartitionsOrderManager::TChildrenPartitionWithKeepOrder{
            .TabletId = childTabletId,
            .Cookie = ChildrenPartitionWithKeepOrderCookie++,
            .SendReasons = {.Reasons = TChildPartitionsOrderManager::ESendReasons::Initial},
        };
    }
    return !ChildPartitionsOrderManager.Empty();
}

void TConsumerActor::UpdateLockedGroupsIdInChildPartitions(bool force) {
    using NKikimrPQ::ETopicPartitionStatus;
    using NKikimrPQ::EReadWithKeepOrder;
    if (!EnumerateChildrenPartitionsWithKeepOrder()) {
        return;
    }
    const bool shouldSend = force || AnyOf(IterateValues(ChildPartitionsOrderManager.ChildrenPartitionWithKeepOrder), &TChildPartitionsOrderManager::TChildrenPartitionWithKeepOrder::NeedSendFullState);
    if (!shouldSend) {
        LOG_D("UpdateLockedGroupsIdInChildPartitions no send diff");
        return;
    }
    ++ChildPartitionsOrderManager.ConsumerStep;
    const auto& partitionConfig = GetPartitionConfig();
    const NKikimrPQ::ETopicPartitionStatus status = partitionConfig.GetStatus();
    Y_ASSERT(status != ETopicPartitionStatus::Active);
    const bool almostAllRead = (PartitionEndOffset <= Storage->GetLastOffset());
    const bool allRead = almostAllRead && (Storage->GetMessageCount() == 0) && Storage->ReadWithKeepOrder() == EReadWithKeepOrder::READ_WITH_KEEP_ORDER_ALLOW_ALL;
    const EReadWithKeepOrder childMode = allRead
        ? EReadWithKeepOrder::READ_WITH_KEEP_ORDER_ALLOW_ALL
        : almostAllRead && ChildPartitionsOrderManager.EnableSendFullBlacklist
        ? EReadWithKeepOrder::READ_WITH_KEEP_ORDER_BLACKLIST
        : EReadWithKeepOrder::READ_WITH_KEEP_ORDER_BLOCK_ALL;
    for (auto& [childPartitionId, state] : ChildPartitionsOrderManager.ChildrenPartitionWithKeepOrder) {
        if (!(force || state.NeedSendFullState())) {
            continue;
        }
        std::unique_ptr ev = std::make_unique<TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId>();
        auto& record = ev->Record;
        record.SetConsumer(Config.GetName());
        record.SetPartitionId(childPartitionId);
        auto* update = record.MutableUpdate();
        update->SetParentPartitionId(PartitionId);
        update->SetGeneration(PartitionGeneration);
        update->SetConsumerGeneration(Config.GetGeneration());
        update->SetStep(ChildPartitionsOrderManager.ConsumerStep);
        update->SetMode(childMode);
        if (childMode == EReadWithKeepOrder::READ_WITH_KEEP_ORDER_BLACKLIST) {
            auto* list = update->MutableFullBlacklist();
            auto append = [list](ui32 lockedHash) {
                list->AddParentLockedMessageGroupsIdHash(lockedHash);
            };
            for (ui32 lockedHash : Storage->GetMessageGroupsIdFromSelf()) {
                append(lockedHash);
            }
            Storage->IterateMessageGroupsIdExclusiveFromParent(append);
        }
        LOG_D(
            "UpdateLockedGroupsIdInChildPartitions: updating child partition",
            {"childPartitionId", childPartitionId},
            {"reason", state.SendFullStateReasonsAsString()},
            {"update", ShortDebugString(record)}
        );
        auto forward = std::make_unique<TEvPipeCache::TEvForward>(ev.release(), state.TabletId, true, state.Cookie);
        Send(MakePipePerNodeCacheID(false), forward.release(), IEventHandle::FlagTrackDelivery);
        state.MarkAsSent();
    }
}

NActors::IActor* CreateConsumerActor(
    const TString& database,
    ui64 tabletId,
    const NActors::TActorId& tabletActorId,
    ui32 partitionId,
    const NActors::TActorId& partitionActorId,
    ui64 partitionGeneration,
    const NKikimrPQ::TPQTabletConfig& topicConfig,
    const NKikimrPQ::TPQTabletConfig_TConsumer& config,
    const std::optional<TDuration> retention,
    ui64 partitionEndOffset,
    NMonitoring::TDynamicCounterPtr detailedMetricsRoot) {
    return new TConsumerActor(database, tabletId, tabletActorId, partitionId, partitionActorId, partitionGeneration, topicConfig, config, retention, partitionEndOffset, detailedMetricsRoot);
}

}
