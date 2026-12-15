#include "mlp_storage.h"

#include <ydb/core/persqueue/common/percentiles.h>
#include <ydb/library/actors/core/log.h>

#include <util/generic/algorithm.h>
#include <util/string/join.h>

#include <ranges>

namespace NKikimr::NPQ::NMLP {

namespace {

TInstant TrimToSeconds(TInstant time, bool up = true) {
    return TInstant::Seconds(time.Seconds() + (up && time.MilliSecondsOfSecond() > 0 ? 1 : 0));
}

}

TStorage::TStorage(TIntrusivePtr<ITimeProvider> timeProvider, const TStorageSettings& settings)
    : MaxMessages(settings.MaxMessages)
    , MinMessages(settings.MinMessages)
    , MaxFastMessages(MaxMessages - MaxMessages / 4)
    , MaxSlowMessages(MaxMessages / 4)
    , TimeProvider(timeProvider)
    , KeepMessageOrder(settings.KeepMessageOrder)
    , NextVacuumRun(TInstant::Zero())
    , Batch(this)
{
    Y_ASSERT(settings.ParentPartitionId.size() <= 2);
    if (KeepMessageOrder) {
        for (const ui32 parentPartitionId : settings.ParentPartitionId) {
            ParentPartitionExternalLockInfo.push_back(TParentPartitionExternalLockInfo{
                .PartitionId = parentPartitionId,
            });
        }
    }
    BaseDeadline = TrimToSeconds(timeProvider->Now(), false);
    Metrics.MessageLocks.Initialize(MLP_LOCKS_RANGES, std::size(MLP_LOCKS_RANGES), true);
    Metrics.MessageLockingDuration.Initialize(SLOW_LATENCY_RANGES, std::size(SLOW_LATENCY_RANGES), true);
    Metrics.WaitingLockingDuration.Initialize(SLOW_LATENCY_RANGES, std::size(SLOW_LATENCY_RANGES), true);
}

void TStorage::SetMaxMessageProcessingCount(ui32 maxMessageProcessingCount) {
    MaxMessageProcessingCount = maxMessageProcessingCount;
}

void TStorage::SetRetentionPeriod(std::optional<TDuration> retentionPeriod) {
    RetentionPeriod = retentionPeriod;
}

void TStorage::SetReceiveAttemptIdPeriod(TDuration receiveAttemptIdPeriod) {
    ReceiveAttemptIdPeriod = receiveAttemptIdPeriod;
}

void TStorage::SetDeadLetterPolicy(std::optional<NKikimrPQ::TPQTabletConfig::EDeadLetterPolicy> deadLetterPolicy) {
    DeadLetterPolicy = deadLetterPolicy;

    auto policy = DeadLetterPolicy.value_or(NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_UNSPECIFIED);
    switch (policy) {
        case NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_MOVE:
            break;
        case NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_DELETE:
            for (auto [offset, _] : std::exchange(DLQMessages, {})) {
                size_t c = 0;
                DoCommit(offset, c);
                ++Metrics.TotalDeletedByDeadlinePolicyMessageCount;
            }
            break;
        case NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_UNSPECIFIED:
            WakeUpDLQ();
            break;
    }

}

NKikimrPQ::EReadWithKeepOrder TStorage::ReadWithKeepOrder() const {
    using enum NKikimrPQ::EReadWithKeepOrder;
    NKikimrPQ::EReadWithKeepOrder result = READ_WITH_KEEP_ORDER_ALLOW_ALL;
    for (const auto& parentPartitionExternalLockInfo : ParentPartitionExternalLockInfo) {
        switch (parentPartitionExternalLockInfo.ReadWithKeepOrder) {
            case READ_WITH_KEEP_ORDER_BLOCK_ALL:
            case READ_WITH_KEEP_ORDER_BLACKLIST:
            case READ_WITH_KEEP_ORDER_ALLOW_ALL:
                static_assert(READ_WITH_KEEP_ORDER_BLOCK_ALL < READ_WITH_KEEP_ORDER_BLACKLIST && READ_WITH_KEEP_ORDER_BLACKLIST < READ_WITH_KEEP_ORDER_ALLOW_ALL);
                result = std::min(result, parentPartitionExternalLockInfo.ReadWithKeepOrder);
                break;
            case READ_WITH_KEEP_ORDER_UNSPECIFIED:
                YDB_LOG_ENSURE(false,
                    {"readWithKeepOrder", NKikimrPQ::EReadWithKeepOrder_Name(parentPartitionExternalLockInfo.ReadWithKeepOrder)});
                break;
            }
    }
    return result;
}

bool TStorage::GetKeepMessageOrder() const {
    return KeepMessageOrder;
}

bool TStorage::HasUnlockedMessageGroupsId() const {
    if (!KeepMessageOrder) {
        return true;
    }
    if (ReadWithKeepOrder() == NKikimrPQ::EReadWithKeepOrder::READ_WITH_KEEP_ORDER_BLOCK_ALL) {
        return false;
    }
    if (MessageGroups.UnlockedMessageGroupsIdSize() > 0) {
        return true;
    }
    return MessageGroups.UnorderedOffsets.size() > 0;
}

std::optional<ui32> TStorage::GetRetentionDeadlineDelta() const {
    if (RetentionPeriod) {
        auto retentionDeadline = TrimToSeconds(TimeProvider->Now(), false) - RetentionPeriod.value();
        if (retentionDeadline >= BaseWriteTimestamp) {
            return (retentionDeadline - BaseWriteTimestamp).Seconds();
        }
    }

    return std::nullopt;
}

bool TStorage::CanReadMessageGroupIdHashFromParentPartition(const ui32 messageGroupIdHash) const {
    if (!KeepMessageOrder) {
        return true;
    }
    using enum NKikimrPQ::EReadWithKeepOrder;
    if (auto order = ReadWithKeepOrder(); EqualToOneOf(order, READ_WITH_KEEP_ORDER_BLOCK_ALL, READ_WITH_KEEP_ORDER_ALLOW_ALL)) {
        return order == READ_WITH_KEEP_ORDER_ALLOW_ALL;
    }
    for (const auto& parentPartitionExternalLockInfo : ParentPartitionExternalLockInfo) {
        switch (parentPartitionExternalLockInfo.ReadWithKeepOrder) {
            case READ_WITH_KEEP_ORDER_BLOCK_ALL:
                Y_ASSERT(false && "checked before");
                return false;
            case READ_WITH_KEEP_ORDER_BLACKLIST:
                if (parentPartitionExternalLockInfo.LockedMessageGroupsIdSet.contains(messageGroupIdHash)) {
                    return false;
                }
                break;
            case READ_WITH_KEEP_ORDER_ALLOW_ALL:
                break;
            case READ_WITH_KEEP_ORDER_UNSPECIFIED:
                YDB_LOG_ENSURE(false,
                    {"readWithKeepOrder", NKikimrPQ::EReadWithKeepOrder_Name(parentPartitionExternalLockInfo.ReadWithKeepOrder)});
                break;
        }
    }
    return true;
}

bool TStorage::CanReadMessageGroupIdHash(const ui32 messageGroupIdHash) const {
    if (!KeepMessageOrder) {
        return true;
    }
    return MessageGroups.UnlockedMessageGroupsIdContains(messageGroupIdHash);
}

TReadMessage TStorage::ConvertToReadMessage(ui64 offset, const TMessage& message) const {
    return TReadMessage{
        .Offset = offset,
        .ApproximateReceiveCount = message.ProcessingCount,
        .ApproximateFirstReceiveTimestamp = TimeProvider->Now(), // TODO: replace with persisted first-receive timestamp
    };
}

static bool RetentionExpired(const TStorage::TMessage& message, const std::optional<ui32> retentionDeadlineDelta) {
    return retentionDeadlineDelta && message.WriteTimestampDelta <= retentionDeadlineDelta.value();
}

bool TStorage::IsMessageGroupLocked(const TMessage& message, const absl::flat_hash_set<ui32>& skipMessageGroups) const {
    return message.HasMessageGroupId && (!CanReadMessageGroupIdHash(message.MessageGroupIdHash) || skipMessageGroups.contains(message.MessageGroupIdHash));
};

TStorage::TTryGetMessageResult TStorage::TryGetMessage(ui64 offset, const std::optional<ui32> retentionDeadlineDelta, const absl::flat_hash_set<ui32>& skipMessageGroups, const char* caseDescription) {
    auto isMessageGroupSkipped = [&](const TMessage& message) {
        return message.HasMessageGroupId && skipMessageGroups.contains(message.MessageGroupIdHash);
    };
    // checks if message is eligible for return: it is not expired & not skipped
    const auto& [message, _] = GetMessageInt(offset);
    YDB_LOG_ENSURE(message != nullptr,
        {"offset", offset},
        {"case", caseDescription});
    if (message->GetStatus() != EMessageStatus::Unprocessed) {
        // in FIFO mode the first message in the group always Unprocessed
        YDB_LOG_ENSURE(!KeepMessageOrder,
            {"status", message->GetStatus()},
            {"offset", offset},
            {"case", caseDescription});
        return TTryGetMessageResult{
            .Message = message,
            .TryNextInGroup = true,
            .Usable = false,
        };
    }
    if (RetentionExpired(*message, retentionDeadlineDelta)) {
        return TTryGetMessageResult{
            .Message = message,
            .TryNextInGroup = true,
            .Usable = false,
        };
    }
    if (isMessageGroupSkipped(*message)) {
        return TTryGetMessageResult{
            .Message = message,
            .TryNextInGroup = false,
            .Usable = false,
        };
    }
    return TTryGetMessageResult{
        .Message = message,
        .TryNextInGroup = false,
        .Usable = true,
    };
}
TStorage::TNextMessageResult TStorage::SearchForEligibleMessage(const std::optional<ui32> retentionDeadlineDelta, const absl::flat_hash_set<ui32>& skipMessageGroups) {
    auto& unlockedList = MessageGroups.GetUnlockedMessageGroupsIdViewOrder();
    for (auto firstIt = unlockedList.begin(); firstIt != unlockedList.end(); ++firstIt) {
        const ui32 groupId{*firstIt};
        auto* group = MapFindPtr(MessageGroups.Groups, groupId);
        YDB_LOG_ENSURE(group != nullptr,
            {"groupId", groupId});
        ui64 offset = group->FirstOffset;

        while (true) {
            TTryGetMessageResult result = TryGetMessage(offset, retentionDeadlineDelta, skipMessageGroups, "unlocked");
            if (result.Usable) {
                return TNextMessageResult{
                    .Message = result.Message,
                    .Offset = offset,
                    .OrderIterator = firstIt,
                };
            }
            if (!result.TryNextInGroup) {
                break;
            }
            if (KeepMessageOrder) {
                // ProccessDeadlines() retires an expired head, but it runs at most once a second.
                // Until then only the head may be locked, so the group stays unreadable.
                break;
            }
            // The head of the group contains expired messages. Try to look in the tail of the same group.
            auto nextOffset = result.Message->NextMessageGroupIdOffset();
            if (nextOffset.Empty()) {
                break;
            }
            offset = *nextOffset;
        }
    }
    return TNextMessageResult{
        .Message = nullptr,
        .Offset = Max<ui64>(),
        .OrderIterator = unlockedList.end(),
    };
};

std::optional<TReadMessage> TStorage::Next(TInstant deadline, TPosition& position, const absl::flat_hash_set<ui32>& skipMessageGroups) {
    const std::optional<ui32> retentionDeadlineDelta = GetRetentionDeadlineDelta();

    if (!position.SlowPosition) {
        position.SlowPosition = SlowMessages.begin();
    }

    // If any of messages has a MessageGroupId, then use fairness selection, otherwise use a sequential offset scan
    if (!MessageGroups.Groups.empty()) {
        auto takeGroup = [&]() -> std::optional<TReadMessage> {
            TNextMessageResult nextMessage = SearchForEligibleMessage(retentionDeadlineDelta, skipMessageGroups);
            if (!nextMessage.Message) {
                return std::nullopt;
            }
            MessageGroups.RotateGroupsOrder(nextMessage.OrderIterator);
            if (!KeepMessageOrder && nextMessage.Message->HasMessageGroupId) {
                RotateStdMessageGroupPastReturned(nextMessage.Offset, *nextMessage.Message);
            }
            DoLock(nextMessage.Offset, *nextMessage.Message, deadline);
            return ConvertToReadMessage(nextMessage.Offset, *nextMessage.Message);
        };
        auto takeGroupless = [&]() -> std::optional<TReadMessage> {
            for (ui64 offset : MessageGroups.UnorderedOffsets) {
                TTryGetMessageResult result = TryGetMessage(offset, retentionDeadlineDelta, skipMessageGroups, "unordered");
                if (!result.Usable) {
                    continue;
                }
                DoLock(offset, *result.Message, deadline);
                return ConvertToReadMessage(offset, *result.Message);
            }
            return std::nullopt;
        };
        const bool grouplessFirst = (FairnessClassTurn++) % 2 == 0;
        if (grouplessFirst) { // handle mixed case of groupless and grouped messages in the same queue
            if (auto message = takeGroupless()) {
                return message;
            }
            return takeGroup();
        } else {
            if (auto message = takeGroup()) {
                return message;
            }
            return takeGroupless();
        }
    }

    for(; position.SlowPosition != SlowMessages.end(); ++position.SlowPosition.value()) {
        auto offset = position.SlowPosition.value()->first;
        auto& message = position.SlowPosition.value()->second;
        if (message.GetStatus() == EMessageStatus::Unprocessed) {
            if (RetentionExpired(message, retentionDeadlineDelta)) {
                continue;
            }

            if (IsMessageGroupLocked(message, skipMessageGroups)) {
                continue;
            }

            DoLock(offset, message, deadline);
            return ConvertToReadMessage(offset, message);
        }
    }

    bool moveUnlockedOffset = position.FastPosition <= FirstUnlockedOffset;
    for (size_t i = std::max(position.FastPosition, FirstUnlockedOffset) - FirstOffset; i < Messages.size(); ++i) {
        auto& message = Messages[i];
        if (message.GetStatus() == EMessageStatus::Unprocessed) {
            if (RetentionExpired(message, retentionDeadlineDelta)) {
                if (moveUnlockedOffset) {
                    ++FirstUnlockedOffset;
                }
                continue;
            }

            if (IsMessageGroupLocked(message, skipMessageGroups)) {
                moveUnlockedOffset = false;
                continue;
            }

            if (moveUnlockedOffset) {
                ++FirstUnlockedOffset;
            }

            ui64 offset = FirstOffset + i;
            position.FastPosition = offset + 1;

            DoLock(offset, message, deadline);
            return ConvertToReadMessage(offset, message);
        } else if (moveUnlockedOffset) {
            ++FirstUnlockedOffset;
        }
    }

    position.FastPosition = FirstOffset + Messages.size();

    return std::nullopt;
}

std::optional<TReadMessage> TStorage::ReadForReplay(ui64 offset, TInstant deadline) {
    auto [message, _] = GetMessageInt(offset);
    if (!message) {
        return std::nullopt;
    }

    switch (message->GetStatus()) {
        case EMessageStatus::Unprocessed: {
            // The message returned to the queue (deadline expired) between reads. Re-lock it,
            // unless its group is currently blocked by another in-flight message.
            if (IsMessageGroupLocked(*message, {})) {
                return std::nullopt;
            }
            DoLock(offset, *message, deadline);
            return ConvertToReadMessage(offset, *message);
        }
        case EMessageStatus::Locked: {
            Batch.AddChange(offset);
            message->DeadlineDelta = NormalizeDeadline(deadline);
            return ConvertToReadMessage(offset, *message);
        }
        default:
            return std::nullopt;
    }
}

void TStorage::MarkReceiveAttemptOffsetInvalid(ui64 offset) {
    InvalidatedReceiveAttemptOffsets_.insert(offset);
}

void TStorage::DropReceiveAttemptsBehindHead() {
    if (!KeepMessageOrder || ReceiveAttempts_.empty()) {
        return;
    }

    std::vector<TString> drop;
    for (auto& [receiveAttemptId, attempt] : ReceiveAttempts_) {
        size_t kept = 0;
        for (ui64 offset : attempt.Offsets) {
            auto [message, _] = GetMessageInt(offset);
            // A hole or a commit must not keep the attempt on the replay path: Read would
            // return nothing and renew the expiry instead of falling through to Next.
            if (!message || message->GetStatus() == EMessageStatus::Committed
                || IsBehindHeadOfOrderedGroup(offset, *message)) {
                continue;
            }
            attempt.Offsets[kept++] = offset;
        }
        if (kept == 0) {
            drop.push_back(receiveAttemptId);
        } else if (kept != attempt.Offsets.size()) {
            attempt.Offsets.resize(kept);
        }
    }
    for (const auto& receiveAttemptId : drop) {
        ReceiveAttempts_.erase(receiveAttemptId);
    }
}

void TStorage::CleanupReceiveAttempts(TInstant now) {
    if (ReceiveAttempts_.empty() && InvalidatedReceiveAttemptOffsets_.empty()) {
        return;
    }

    std::vector<TString> receiveAttemptIdsToDelete;
    for (const auto& [receiveAttemptId, attempt] : ReceiveAttempts_) {
        const bool expired = attempt.Expiry <= now;
        bool invalidated = false;
        if (!expired) {
            for (ui64 attemptOffset : attempt.Offsets) {
                if (InvalidatedReceiveAttemptOffsets_.contains(attemptOffset)) {
                    invalidated = true;
                    break;
                }
            }
        }
        if (expired || invalidated) {
            receiveAttemptIdsToDelete.push_back(receiveAttemptId);
        }
    }
    for (const auto& receiveAttemptId : receiveAttemptIdsToDelete) {
        RecordReceiveAttemptDelete(receiveAttemptId);
        ReceiveAttempts_.erase(receiveAttemptId);
    }

    InvalidatedReceiveAttemptOffsets_.clear();
}

void TStorage::ClearReceiveAttempts() {
    for (const auto& [receiveAttemptId, _] : ReceiveAttempts_) {
        RecordReceiveAttemptDelete(receiveAttemptId);
    }
    ReceiveAttempts_.clear();
    InvalidatedReceiveAttemptOffsets_.clear();
}

void TStorage::RecordReceiveAttemptUpsert(const TString& receiveAttemptId, const TReceiveAttempt& attempt) {
    Batch.AddReceiveAttemptUpsert(receiveAttemptId, attempt);
}

void TStorage::RecordReceiveAttemptDelete(const TString& receiveAttemptId) {
    Batch.AddReceiveAttemptDelete(receiveAttemptId);
}

std::deque<TReadMessage> TStorage::Read(
    TInstant now,
    TInstant visibilityDeadline,
    TPosition& position,
    const absl::flat_hash_set<ui32>& skipMessageGroups,
    size_t maxCount,
    const TString& receiveAttemptId
) {
    std::deque<TReadMessage> messages;

    // SQS VisibilityTimeout=0 semantics: the messages are still delivered to the client (their receive
    // count is incremented and they may be moved to the DLQ once the limit is reached), but their lock is
    // released immediately so they become visible again right away instead of staying in flight.
    const bool immediateUnlock = visibilityDeadline <= now;

    if (receiveAttemptId) {
        if (auto it = ReceiveAttempts_.find(receiveAttemptId); it != ReceiveAttempts_.end()) {
            auto& attempt = it->second;
            for (ui64 offset : attempt.Offsets) {
                if (auto result = ReadForReplay(offset, visibilityDeadline)) {
                    messages.push_back(std::move(result.value()));
                }
            }
            attempt.Expiry = now + ReceiveAttemptIdPeriod;
            RecordReceiveAttemptUpsert(receiveAttemptId, attempt);
            if (immediateUnlock) {
                for (const auto& message : messages) {
                    DoUnlock(message.Offset);
                }
            }
            return messages;
        }
    }

    for (size_t count = maxCount; count; --count) {
        auto result = Next(visibilityDeadline, position, skipMessageGroups);
        if (!result) {
            break;
        }
        messages.push_back(std::move(result.value()));
    }

    if (immediateUnlock) {
        // Replaying via receive-attempt-id is meaningless when the messages are unlocked right away,
        // so we do not record the attempt in that case.
        for (const auto& message : messages) {
            DoUnlock(message.Offset);
        }
        return messages;
    }

    if (receiveAttemptId && !messages.empty()) {
        TReceiveAttempt attempt;
        attempt.Expiry = now + ReceiveAttemptIdPeriod;
        attempt.Offsets.reserve(messages.size());
        for (const auto& message : messages) {
            attempt.Offsets.push_back(message.Offset);
        }
        ReceiveAttempts_[receiveAttemptId] = std::move(attempt);
        RecordReceiveAttemptUpsert(receiveAttemptId, ReceiveAttempts_[receiveAttemptId]);
    }

    return messages;
}

EOperationResult TStorage::Commit(ui64 messageId) {
    if (auto [message, _] = GetMessageInt(messageId); message && IsNeverDelivered(messageId, *message)) {
        return EOperationResult::NotInFlight;
    }
    auto result = DoCommit(messageId, Metrics.TotalCommittedMessageCount);
    if (result == EOperationResult::Success) {
        MarkReceiveAttemptOffsetInvalid(messageId);
    }
    return result;
}

EOperationResult TStorage::Unlock(ui64 messageId) {
    auto [message, _] = GetMessageInt(messageId);
    if (!message) {
        return EOperationResult::NotFound;
    }

    switch (message->GetStatus()) {
        case EMessageStatus::Locked:
            DoUnlock(messageId, *message);
            MarkReceiveAttemptOffsetInvalid(messageId);
            return EOperationResult::Success;
        case EMessageStatus::Committed:
            return EOperationResult::NotFound;
        case EMessageStatus::Unprocessed:
            return EOperationResult::NotInFlight;
        default:
            return EOperationResult::Failed;
    }
}

EOperationResult TStorage::ChangeMessageDeadline(ui64 messageId, TInstant deadline) {
    auto [message, _] = GetMessageInt(messageId);
    if (!message) {
        return EOperationResult::NotFound;
    }

    switch (message->GetStatus()) {
        case EMessageStatus::Locked: {
            Batch.AddChange(messageId);

            auto newDeadlineDelta = NormalizeDeadline(deadline);
            message->DeadlineDelta = newDeadlineDelta;

            MarkReceiveAttemptOffsetInvalid(messageId);
            return EOperationResult::Success;
        }
        case EMessageStatus::Unprocessed:
        case EMessageStatus::Delayed:
            return EOperationResult::NotInFlight;
        case EMessageStatus::Committed:
            return EOperationResult::NotFound;
        default:
            return EOperationResult::Failed;
    }
}

bool TStorage::Purge(ui64 endOffset) {
    Metrics.TotalPurgedMessageCount += Metrics.UnprocessedMessageCount + Metrics.LockedMessageCount
        + Metrics.DelayedMessageCount + Metrics.DLQMessageCount
        + (endOffset - GetLastOffset());

    Metrics.InflightMessageCount = 0;
    Metrics.UnprocessedMessageCount = 0;
    Metrics.LockedMessageCount = 0;
    Metrics.LockedMessageGroupCount = 0;
    Metrics.InflightMessageGroupCount = 0;
    Metrics.DelayedMessageCount = 0;
    Metrics.CommittedMessageCount = 0;
    Metrics.DeadlineExpiredMessageCount = 0;
    Metrics.DLQMessageCount = 0;

    SlowMessages.clear();
    Messages.clear();
    DLQQueue.clear();
    DLQMessages.clear();
    MessageGroups.Clear();
    FairnessClassTurn = 0;
    ClearReceiveAttempts();

    FirstOffset = endOffset;
    FirstUncommittedOffset = endOffset;
    FirstUnlockedOffset = endOffset;

    BaseDeadline = TrimToSeconds(TimeProvider->Now(), false);
    BaseWriteTimestamp = TrimToSeconds(TimeProvider->Now(), false);

    NextVacuumRun = TrimToSeconds(TimeProvider->Now(), false) + VACUUM_INTERVAL;

    Batch.SetPurged();

    return true;
}

TStorage::TUpdateExternalLockedMessageGroupsResult TStorage::UpdateExternalLockedMessageGroupsId(const NKikimrPQ::TExternalLockedMessageGroupsId& record) {
    return DoUpdateExternalLockedMessageGroupsId(record, false);
}

TStorage::TUpdateExternalLockedMessageGroupsResult TStorage::DoUpdateExternalLockedMessageGroupsId(const NKikimrPQ::TExternalLockedMessageGroupsId& record, bool loadState) {
    Y_ASSERT(KeepMessageOrder && "UpdateExternalLockedMessageGroupsId called for non-fifo queue");
    const ui32 parentPartitionId = record.GetParentPartitionId();
    TParentPartitionExternalLockInfo* info = FindIfPtr(ParentPartitionExternalLockInfo, [parentPartitionId](const auto& p) { return p.PartitionId == parentPartitionId; });
    if (!info) {
        Y_VERIFY_DEBUG(false, "UpdateExternalLockedMessageGroupsId for unknown partition");
        return TUpdateExternalLockedMessageGroupsResult{
            .Applied = false,
            .Invalid = true,
        };
    }
    const auto updateVersion = std::make_tuple(record.GetGeneration(), record.GetConsumerGeneration(), record.GetStep());
    auto currentVersion = std::tie(info->TabletGeneration, info->ConsumerGeneration, info->ConsumerStep);
    if (updateVersion < currentVersion) {
        Y_VERIFY_DEBUG(!loadState, "%s", (TStringBuilder() << "Loading obsolete state: "
                                                           << "(" << record.GetGeneration() << "," << record.GetConsumerGeneration() << "," << record.GetStep() << ") < "
                                                           << "(" << info->TabletGeneration << "," << info->ConsumerGeneration << "," << info->ConsumerStep << ")")
                                             .c_str());
        return TUpdateExternalLockedMessageGroupsResult{
            .Applied = false,
        };
    }
        if (record.GetMode() == NKikimrPQ::EReadWithKeepOrder::READ_WITH_KEEP_ORDER_UNSPECIFIED) {
        Y_VERIFY_DEBUG(false,
        "Unknown mode; mode: %s, newMode: %s",
        NKikimrPQ::EReadWithKeepOrder_Name(info->ReadWithKeepOrder).c_str(),
        NKikimrPQ::EReadWithKeepOrder_Name(record.GetMode()).c_str());
        return TUpdateExternalLockedMessageGroupsResult{
            .Applied = false,
            .Invalid = true,
        };
    }
    Y_VERIFY_DEBUG(
        info->ReadWithKeepOrder <= record.GetMode(),
        "mode: %s, newMode: %s",
        NKikimrPQ::EReadWithKeepOrder_Name(info->ReadWithKeepOrder).c_str(),
        NKikimrPQ::EReadWithKeepOrder_Name(record.GetMode()).c_str()
    );
    if (info->ReadWithKeepOrder == record.GetMode() && updateVersion == currentVersion) {
        return TUpdateExternalLockedMessageGroupsResult{
            .Applied = false,
        };
    }
    TUpdateExternalLockedMessageGroupsResult result{
        .Applied = true,
    };
    result.VersionChanged = true;
    currentVersion = updateVersion;

    result.ModeChanged = info->ReadWithKeepOrder < record.GetMode();
    if (info->ReadWithKeepOrder <= record.GetMode()) {
        info->ReadWithKeepOrder = record.GetMode();
    }
    if (info->ReadWithKeepOrder == NKikimrPQ::EReadWithKeepOrder::READ_WITH_KEEP_ORDER_BLACKLIST) {
        Y_ASSERT(record.HasFullBlacklist());
    }
    if (info->ReadWithKeepOrder == NKikimrPQ::EReadWithKeepOrder::READ_WITH_KEEP_ORDER_ALLOW_ALL) {
        info->LockedMessageGroupsIdSet.clear(); // free blacklist if any
    }
    if (record.HasFullBlacklist() || info->ReadWithKeepOrder == NKikimrPQ::EReadWithKeepOrder::READ_WITH_KEEP_ORDER_BLACKLIST) {
        const auto& list = record.GetFullBlacklist().GetParentLockedMessageGroupsIdHash();
        absl::flat_hash_set<ui32> lockedMessageGroupsIdSet(list.begin(), list.end());
        info->LockedMessageGroupsIdSet.swap(lockedMessageGroupsIdSet);
        UpdateMessageGroupsParentLocks(info->LockedMessageGroupsIdSet, lockedMessageGroupsIdSet, result.ModeChanged);
    } else if (result.ModeChanged) {
        UpdateMessageGroupsParentLocks(info->LockedMessageGroupsIdSet, info->LockedMessageGroupsIdSet, result.ModeChanged);
    }
    if (!loadState) {
        Batch.SetUpdateExternalLockedMessageGroupsId(parentPartitionId);
    }
    return result;
}

TInstant TStorage::GetMessageDeadline(ui64 messageId) {
    auto [message, _] = GetMessageInt(messageId);
    if (!message) {
        return TInstant::Zero();
    }

    switch (message->GetStatus()) {
        case EMessageStatus::Locked:
        case EMessageStatus::Delayed:
            return BaseDeadline + TDuration::Seconds(message->DeadlineDelta);
        default:
            return TInstant::Zero();
    }
}

size_t TStorage::ProccessDeadlines() {
    auto now = TimeProvider->Now();

    CleanupReceiveAttempts(now);

    if (now < NextVacuumRun) {
        return 0;
    }
    NextVacuumRun = TrimToSeconds(now, false) + VACUUM_INTERVAL;

    auto deadlineDelta = (now - BaseDeadline).Seconds();

    // The dead letter policy may delete a message of the slow zone, so the messages are not changed while iterating.
    std::vector<ui64> expired;
    IterateAllMessagesInOrder([&](ui64 offset, const TMessage& message) {
        if (message.DeadlineDelta < deadlineDelta && EqualToOneOf(message.GetStatus(), EMessageStatus::Locked, EMessageStatus::Delayed)) {
            expired.push_back(offset);
        }
    });

    size_t count = 0;
    for (ui64 offset : expired) {
        auto [message, _] = GetMessageInt(offset);
        if (!message) {
            continue;
        }
        switch (message->GetStatus()) {
            case EMessageStatus::Locked:
                ++Metrics.DeadlineExpiredMessageCount;
                ++count;
                DoUnlock(offset, *message);
                break;
            case EMessageStatus::Delayed:
                ++count;
                DoUndelay(offset);
                break;
            default:
                break;
        }
    }

    RetireExpiredOrderedGroupHeads();

    return count;
}

// Compact() removes only an expired prefix of each zone. Write timestamps can go out of offset order (e.g. mirroring),
// so the expired head of an ordered group can stay behind a live earlier offset and block its group.
// Such a head is deleted by retention here, and the next message of the group becomes the head.
void TStorage::RetireExpiredOrderedGroupHeads() {
    if (!KeepMessageOrder) {
        return;
    }
    const auto retentionDeadlineDelta = GetRetentionDeadlineDelta();
    if (!retentionDeadlineDelta) {
        return;
    }

    std::vector<ui64> heads;
    heads.reserve(MessageGroups.Groups.size());
    for (const auto& [_, group] : MessageGroups.Groups) {
        heads.push_back(group.FirstOffset);
    }

    for (ui64 offset : heads) {
        while (true) {
            auto [message, _] = GetMessageInt(offset);
            // a locked head is removed by Compact() after its processing grace, a DLQ head is taken by the mover
            if (!message
                || !EqualToOneOf(message->GetStatus(), EMessageStatus::Unprocessed, EMessageStatus::Delayed)
                || !RetentionExpired(*message, retentionDeadlineDelta)) {
                break;
            }
            const auto nextOffset = message->NextMessageGroupIdOffset();
            DoCommit(offset, Metrics.TotalDeletedByRetentionMessageCount);
            MarkReceiveAttemptOffsetInvalid(offset);
            if (nextOffset.Empty()) {
                break;
            }
            offset = *nextOffset;
        }
    }
}

size_t TStorage::Compact() {
    YDB_LOG_ENSURE(FirstOffset <= FirstUncommittedOffset,
        {"l", FirstOffset},
        {"r", FirstUncommittedOffset});
    YDB_LOG_ENSURE(FirstOffset <= FirstUnlockedOffset,
        {"l", FirstOffset},
        {"r", FirstUnlockedOffset});
    YDB_LOG_ENSURE(FirstUncommittedOffset <= FirstUnlockedOffset,
        {"l", FirstUncommittedOffset},
        {"r", FirstUnlockedOffset});

    size_t removed = 0;

    // Remove messages by retention
    if (auto retentionDeadlineDelta = GetRetentionDeadlineDelta(); retentionDeadlineDelta.has_value()) {
        auto dieProcessingDelta = retentionDeadlineDelta.value() + 1;

        auto canRemove = [&](auto& message) {
            switch (message.GetStatus()) {
                case EMessageStatus::Locked:
                case EMessageStatus::DLQ:
                    return message.WriteTimestampDelta <= dieProcessingDelta;
                case EMessageStatus::Committed:
                case EMessageStatus::Delayed:
                case EMessageStatus::Unprocessed:
                    return message.WriteTimestampDelta <= retentionDeadlineDelta.value();
                default:
                    return false;
            }
        };

        for (auto it = SlowMessages.begin(); it != SlowMessages.end() && canRemove(it->second);) {
            it = RemoveMessageFromSlowZone(it);
            ++removed;
            ++Metrics.TotalDeletedByRetentionMessageCount;
        }

        while (!Messages.empty() && canRemove(Messages.front())) {
            auto& message = Messages.front();

            switch (message.GetStatus()) {
                case EMessageStatus::Unprocessed:
                case EMessageStatus::Locked:
                case EMessageStatus::Delayed:
                    ++Metrics.TotalDeletedByRetentionMessageCount;
                    break;
                case EMessageStatus::Committed:
                case EMessageStatus::DLQ:
                    break;
            }
            RemoveFirstMessageFromFastZone();
            ++removed;
        }
    }

    // Remove already committed messages
    while(!Messages.empty() && FirstOffset < FirstUncommittedOffset) {
        RemoveFirstMessageFromFastZone();
        ++removed;
    }

    while(!DLQQueue.empty()) {
        auto offset = DLQQueue.front().Offset;
        auto seqNo = DLQQueue.front().SeqNo;

        auto it = DLQMessages.find(offset);
        if (it != DLQMessages.end() && it->second == seqNo) {
            break;
        }

        DLQQueue.pop_front();
    }

    FirstUnlockedOffset = std::max(FirstUnlockedOffset, FirstOffset);
    FirstUncommittedOffset = std::max(FirstUncommittedOffset, FirstOffset);

    Batch.Compacted(removed);

    return removed;
}
static bool TrackMessageStatusInLockedGroups(const TStorage::EMessageStatus status) {
    return !EqualToOneOf(status, TStorage::EMessageStatus::Committed);
}

static bool TrackMessageStatusInLockedGroups(const TStorage::TMessage& message) {
    return TrackMessageStatusInLockedGroups(message.GetStatus());
}

void TStorage::TMessageGroups::UpdateLockedMaps(const TLockedGroup& locked, ui32 messageGroupIdHash) {
    SetUnlockedEligibility(messageGroupIdHash, locked.IsAccessible());
    if (locked.LockedSelf) {
        LockedMessageGroupsId.insert(messageGroupIdHash);
    } else {
        LockedMessageGroupsId.erase(messageGroupIdHash);
    }
}

void TStorage::TMessageGroups::SetUnlockedEligibility(ui32 messageGroupIdHash, bool eligible) {
    if (eligible) {
        auto [uIt, uIns] = UnlockedMessageGroupsId.insert(messageGroupIdHash);
        if (uIns) {
            const TIntrusiveListItem<TOrderedMessageGroupIdHash>& pc = *uIt;
            // the base class cannot be declared as mutable
            TIntrusiveListItem<TOrderedMessageGroupIdHash>& p = const_cast<TIntrusiveListItem<TOrderedMessageGroupIdHash>&>(pc);
            UnlockedMessageGroupsIdViewOrder.PushBack(&p);
        }
    } else {
        UnlockedMessageGroupsIdErase(messageGroupIdHash);
    }
}

void TStorage::UpdateMessageGroupsParentLocks(const absl::flat_hash_set<ui32>& currLocked, const absl::flat_hash_set<ui32>& prevLocked, bool modeChanged) {
    auto update = [this](ui32 messageGroupIdHash, TSingleMessageGroupIdInfo& group) {
        bool newLockedParent = !CanReadMessageGroupIdHashFromParentPartition(messageGroupIdHash);
        if (group.Locked.LockedParent == newLockedParent) {
            return;
        }
        group.Locked.LockedParent = newLockedParent;
        MessageGroups.UpdateLockedMaps(group.Locked, messageGroupIdHash);
    };
    bool updateAll = currLocked.size() + prevLocked.size() >= MessageGroups.Groups.size();
    if (modeChanged || updateAll) {
        for (auto& [messageGroupIdHash, group] : MessageGroups.Groups) {
            update(messageGroupIdHash, group);
        }
    } else {
        for (auto messageGroupIdHash : currLocked) {
            if (prevLocked.contains(messageGroupIdHash)) {
                continue;
            }
            // unlocked -> locked
            Y_VERIFY_DEBUG_S(false, "Parent lock strictened; messageGroupIdHash=" << messageGroupIdHash);
            auto* group = MapFindPtr(MessageGroups.Groups, messageGroupIdHash);
            if (group) {
                update(messageGroupIdHash, *group);
            }
        }
        for (auto messageGroupIdHash : prevLocked) {
            if (currLocked.contains(messageGroupIdHash)) {
                continue;
            }
            // locked -> unlocked
            auto* group = MapFindPtr(MessageGroups.Groups, messageGroupIdHash);
            if (group) {
                update(messageGroupIdHash, *group);
            }
        }
    }
}

void TStorage::UpdateMessageGroupToNextMessage(ui64 offset, const TMessage& message) {
    auto messageGroupIterator = MessageGroups.Groups.find(message.MessageGroupIdHash);
    YDB_LOG_ENSURE(messageGroupIterator != MessageGroups.Groups.end());
    TSingleMessageGroupIdInfo* ptr = &messageGroupIterator->second;
    YDB_LOG_ENSURE(ptr->Size > 0);
    ptr->Size -= 1;
    YDB_LOG_ENSURE((ptr->Size == 0) == message.NextMessageGroupIdOffset().Empty(),
        {"size", ptr->Size},
        {"next", message.NextMessageGroupIdOffset()});
    YDB_LOG_ENSURE(ptr->FirstOffset <= offset,
        {"first", ptr->FirstOffset},
        {"offset", offset});

    auto nextOffset = message.NextMessageGroupIdOffset();
    if (nextOffset.Empty()) {
        MessageGroups.Groups.erase(messageGroupIterator);
        MessageGroups.LockedMessageGroupsId.erase(message.MessageGroupIdHash);
        MessageGroups.UnlockedMessageGroupsIdErase(message.MessageGroupIdHash);
        YDB_LOG_ENSURE(Metrics.InflightMessageGroupCount > 0);
        --Metrics.InflightMessageGroupCount;
        return;
    }
    ptr->FirstOffset = *nextOffset;
    auto [nextMessage, _] = GetMessageInt(*nextOffset);
    YDB_LOG_ENSURE(nextMessage != nullptr);
    ptr->Locked.FillFromStatus(nextMessage->GetStatus());
    MessageGroups.UpdateLockedMaps(ptr->Locked, message.MessageGroupIdHash);
}

bool TStorage::IsBehindHeadOfOrderedGroup(ui64 offset, const TMessage& message) const {
    if (!KeepMessageOrder || !message.HasMessageGroupId || !TrackMessageStatusInLockedGroups(message)) {
        return false;
    }
    const auto* group = MapFindPtr(MessageGroups.Groups, message.MessageGroupIdHash);
    YDB_LOG_ENSURE(group != nullptr,
        {"offset", offset},
        {"messageGroupIdHash", message.MessageGroupIdHash});
    return group->FirstOffset != offset;
}

// A delayed message and a message that is not the head of its ordered group are never delivered,
// so a client cannot have a valid receipt to commit them or to change their deadline.
bool TStorage::IsNeverDelivered(ui64 offset, const TMessage& message) const {
    return message.GetStatus() == EMessageStatus::Delayed || IsBehindHeadOfOrderedGroup(offset, message);
}

// An older version could deliver a message behind the head of its ordered group. Only the head may be in flight,
// so the lock (or the pending move to the DLQ) of such a message is dropped on restore: the message is delivered
// again after the head, and a commit by its old receipt is rejected.
void TStorage::DropLegacyLockBehindHead(ui64 offset, TMessage& message) {
    if (message.GetStatus() == EMessageStatus::DLQ) {
        DLQMessages.erase(offset);
    }
    message.SetStatus(EMessageStatus::Unprocessed);
    message.DeadlineDelta = 0;
    message.LockingTimestampMilliSecondsDelta = 0;
    message.LockingTimestampSign = 0;
}

// Removes a message that is not the head from its ordered group; the head keeps the group state.
void TStorage::UnlinkFromOrderedMessageGroup(ui64 offset, const TMessage& message) {
    auto* group = MapFindPtr(MessageGroups.Groups, message.MessageGroupIdHash);
    YDB_LOG_ENSURE(group != nullptr,
        {"offset", offset});
    YDB_LOG_ENSURE(group->FirstOffset < offset,
        {"first", group->FirstOffset},
        {"offset", offset});

    // An ordered group is linked through the next offsets only, so the previous message is found from the head.
    ui64 prevOffset = group->FirstOffset;
    TMessage* prev = nullptr;
    while (true) {
        prev = GetMessageInt(prevOffset).first;
        YDB_LOG_ENSURE(prev != nullptr,
            {"offset", offset},
            {"prev", prevOffset});
        const auto nextOffset = prev->NextMessageGroupIdOffset();
        YDB_LOG_ENSURE(nextOffset.Defined(),
            {"offset", offset},
            {"last", prevOffset});
        if (*nextOffset == offset) {
            break;
        }
        prevOffset = *nextOffset;
    }

    prev->RelinkNextMessageGroupIdOffset(message.NextMessageGroupIdOffset());
    if (group->LastOffset == offset) {
        group->LastOffset = prevOffset;
    }
    YDB_LOG_ENSURE(group->Size > 1,
        {"offset", offset});
    --group->Size;
    if (message.GetStatus() == EMessageStatus::Unprocessed) {
        YDB_LOG_ENSURE(group->UnprocessedCount > 0,
            {"offset", offset});
        --group->UnprocessedCount;
    }
}

void TStorage::UpdateMessageGroupOnMessageStatusChange(ui64 offset, const TMessage& message, EMessageStatus newStatus) {
    if (!message.HasMessageGroupId) {
        if (EqualToOneOf(newStatus, EMessageStatus::Unprocessed)) {
            MessageGroups.UnorderedOffsets.insert(offset);
        } else {
            MessageGroups.UnorderedOffsets.erase(offset);
        }
        return;
    }
    if (KeepMessageOrder && !TrackMessageStatusInLockedGroups(message)) {
        return;
    }
    if (message.GetStatus() == newStatus) {
        return;
    }

    TSingleMessageGroupIdInfo* group = MapFindPtr(MessageGroups.Groups, message.MessageGroupIdHash);
    YDB_LOG_ENSURE(group != nullptr,
        {"offset", offset},
        {"messageGroupIdHash", message.MessageGroupIdHash});
    const bool wasUnprocessed = message.GetStatus() == EMessageStatus::Unprocessed;
    const bool willBeUnprocessed = newStatus == EMessageStatus::Unprocessed;
    if (wasUnprocessed && !willBeUnprocessed) {
        YDB_LOG_ENSURE(group->UnprocessedCount > 0,
            {"offset", offset});
        --group->UnprocessedCount;
    } else if (!wasUnprocessed && willBeUnprocessed) {
        ++group->UnprocessedCount;
    }

    if (!KeepMessageOrder) {
        MessageGroups.SetUnlockedEligibility(message.MessageGroupIdHash, group->UnprocessedCount > 0);
        return;
    }
    if (!TrackMessageStatusInLockedGroups(newStatus)) {
        YDB_LOG_ENSURE(offset == group->FirstOffset,
            {"first", group->FirstOffset},
            {"offset", offset},
            {"status", message.GetStatus()});
        UpdateMessageGroupToNextMessage(offset, message);
        return;
    }
    if (offset != group->FirstOffset
        && (message.GetStatus() == EMessageStatus::Delayed || newStatus == EMessageStatus::Delayed)) {
        // the delay of a message in the middle of the group starts or ends (also on WAL replay);
        // the group state is defined by previous messages
        return;
    }
    group->Locked.FillFromStatus(newStatus);
    MessageGroups.UpdateLockedMaps(group->Locked, message.MessageGroupIdHash);
}

void TStorage::PushBackToMessageGroupList(ui64 offset, TMessage& message, TSingleMessageGroupIdInfo& group, bool firstMessageInGroup) {
    if (firstMessageInGroup) {
        message.RelinkPrevMessageGroupIdOffset(Nothing());
    } else {
        auto [prev, _] = GetMessageInt(group.LastOffset);
        YDB_LOG_ENSURE(prev != nullptr,
            {"offset", offset},
            {"last", group.LastOffset});
        prev->RelinkNextMessageGroupIdOffset(offset);
        message.RelinkPrevMessageGroupIdOffset(group.LastOffset);
    }
    message.RelinkNextMessageGroupIdOffset(Nothing());
    group.LastOffset = offset;
}

void TStorage::RotateStdMessageGroupPastReturned(ui64 offset, TMessage& returned) {
    const auto nextOffset = returned.NextMessageGroupIdOffset();
    if (nextOffset.Empty()) {
        return;
    }
    auto* group = MapFindPtr(MessageGroups.Groups, returned.MessageGroupIdHash);
    YDB_LOG_ENSURE(group != nullptr,
        {"offset", offset});
    TMessage* next = GetMessageInt(*nextOffset).first;
    YDB_LOG_ENSURE(next != nullptr,
        {"offset", offset},
        {"next", *nextOffset});
    TMessage* head = GetMessageInt(group->FirstOffset).first;
    YDB_LOG_ENSURE(head != nullptr,
        {"offset", offset},
        {"first", group->FirstOffset});
    TMessage* tail = GetMessageInt(group->LastOffset).first;
    YDB_LOG_ENSURE(tail != nullptr,
        {"offset", offset},
        {"last", group->LastOffset});

    const ui64 oldFirst = group->FirstOffset;
    const ui64 oldLast = group->LastOffset;
    tail->RelinkNextMessageGroupIdOffset(oldFirst);
    head->RelinkPrevMessageGroupIdOffset(oldLast);
    returned.RelinkNextMessageGroupIdOffset(Nothing());
    next->RelinkPrevMessageGroupIdOffset(Nothing());
    group->LastOffset = offset;
    group->FirstOffset = *nextOffset;
}

void TStorage::UnlinkFromMessageGroupList(ui64 offset, const TMessage& message, TSingleMessageGroupIdInfo& group) {
    const auto prevOffset = message.PrevMessageGroupIdOffset();
    const auto nextOffset = message.NextMessageGroupIdOffset();
    if (prevOffset.Defined()) {
        auto [prev, _] = GetMessageInt(*prevOffset);
        YDB_LOG_ENSURE(prev != nullptr,
            {"offset", offset},
            {"prev", *prevOffset});
        prev->RelinkNextMessageGroupIdOffset(nextOffset);
    } else {
        group.FirstOffset = nextOffset.GetOrElse(Max<ui64>());
    }
    if (nextOffset.Defined()) {
        auto [next, _] = GetMessageInt(*nextOffset);
        YDB_LOG_ENSURE(next != nullptr,
            {"offset", offset},
            {"next", *nextOffset});
        next->RelinkPrevMessageGroupIdOffset(prevOffset);
    } else {
        group.LastOffset = prevOffset.GetOrElse(Max<ui64>());
    }
}

void TStorage::UpdateMessageGroupForRemovedMessage(ui64 offset, const TMessage& message) {
    if (!message.HasMessageGroupId) {
        MessageGroups.UnorderedOffsets.erase(offset);
        return;
    }
    if (KeepMessageOrder && !TrackMessageStatusInLockedGroups(message)) {
        return;
    }

    auto groupIt = MessageGroups.Groups.find(message.MessageGroupIdHash);
    YDB_LOG_ENSURE(groupIt != MessageGroups.Groups.end(),
        {"offset", offset},
        {"messageGroupIdHash", message.MessageGroupIdHash});
    TSingleMessageGroupIdInfo& group = groupIt->second;
    if (message.GetStatus() == EMessageStatus::Unprocessed) {
        YDB_LOG_ENSURE(group.UnprocessedCount > 0,
            {"offset", offset});
        --group.UnprocessedCount;
    }

    if (KeepMessageOrder) {
        YDB_LOG_ENSURE(offset == group.FirstOffset,
            {"first", group.FirstOffset},
            {"offset", offset},
            {"status", message.GetStatus()});
        if (message.GetStatus() == EMessageStatus::Locked) {
            YDB_LOG_ENSURE(group.Locked.LockedSelf);
            group.Locked.LockedSelf = false;
        }
        if (message.GetStatus() == EMessageStatus::Delayed) {
            group.Locked.Delayed = false;
        }
        UpdateMessageGroupToNextMessage(offset, message);
        return;
    }

    UnlinkFromMessageGroupList(offset, message, group);

    YDB_LOG_ENSURE(group.Size > 0,
        {"offset", offset});
    --group.Size;
    if (group.Size == 0) {
        MessageGroups.UnlockedMessageGroupsIdErase(message.MessageGroupIdHash);
        MessageGroups.Groups.erase(groupIt);
        YDB_LOG_ENSURE(Metrics.InflightMessageGroupCount > 0);
        --Metrics.InflightMessageGroupCount;
        return;
    }
    MessageGroups.SetUnlockedEligibility(message.MessageGroupIdHash, group.UnprocessedCount > 0);
}

void TStorage::UpdateMessageGroupForNewMessage(ui64 offset, TMessage& message) {
    if (!message.HasMessageGroupId) {
        if (message.GetStatus() == EMessageStatus::Unprocessed) {
            MessageGroups.UnorderedOffsets.insert(offset);
        }
        return;
    }
    if (KeepMessageOrder && !TrackMessageStatusInLockedGroups(message)) {
        return;
    }

    const ui32 messageGroupIdHash = message.MessageGroupIdHash;
    auto [it, firstMessageInGroup] = MessageGroups.Groups.try_emplace(messageGroupIdHash);
    bool firstReadableMessageInGroup = false;
    TSingleMessageGroupIdInfo& group = it->second;
    group.Size++;
    if (firstMessageInGroup) {
        ++Metrics.InflightMessageGroupCount;
        group.FirstOffset = offset;
        if (KeepMessageOrder) {
            firstReadableMessageInGroup = TrackMessageStatusInLockedGroups(message); // may be false on snapshot restore
        } else {
            PushBackToMessageGroupList(offset, message, group, true);
        }
    } else {
        if (KeepMessageOrder) {
            auto [prev, _] = GetMessageInt(group.LastOffset);
            YDB_LOG_ENSURE(prev != nullptr,
                {"offset", offset},
                {"last", group.LastOffset});
            prev->SetNextMessageGroupIdOffset(offset);
            firstReadableMessageInGroup = !TrackMessageStatusInLockedGroups(*prev);
        } else {
            PushBackToMessageGroupList(offset, message, group, false);
        }
    }
    if (message.GetStatus() == EMessageStatus::Unprocessed) {
        ++group.UnprocessedCount;
    }
    if (KeepMessageOrder) {
        group.LastOffset = offset;
        if (message.GetStatus() == EMessageStatus::Locked) {
            YDB_LOG_ENSURE(firstReadableMessageInGroup,
                {"offset", offset},
                {"groupSize", group.Size});
        }
        if (firstReadableMessageInGroup) {
            group.FirstOffset = offset;
            group.Locked.LockedParent = !CanReadMessageGroupIdHashFromParentPartition(messageGroupIdHash);
            group.Locked.FillFromStatus(message.GetStatus());
            MessageGroups.UpdateLockedMaps(group.Locked, message.MessageGroupIdHash);
        }
        return;
    } else {
        MessageGroups.SetUnlockedEligibility(messageGroupIdHash, group.UnprocessedCount > 0);
    }
}

void TStorage::RemoveMessage(ui64 offset, const TMessage& message) {
    YDB_LOG_ENSURE(Metrics.InflightMessageCount > 0);
    --Metrics.InflightMessageCount;

    UpdateMessageGroupForRemovedMessage(offset, message);

    switch(message.GetStatus()) {
        case EMessageStatus::Unprocessed:
            YDB_LOG_ENSURE(Metrics.UnprocessedMessageCount > 0);
            --Metrics.UnprocessedMessageCount;
            break;
        case EMessageStatus::Locked:
            YDB_LOG_ENSURE(Metrics.LockedMessageCount > 0);
            --Metrics.LockedMessageCount;
            if (KeepMessageOrder && message.HasMessageGroupId) {
                YDB_LOG_ENSURE(Metrics.LockedMessageGroupCount > 0);
                --Metrics.LockedMessageGroupCount;
            }
            break;
        case EMessageStatus::Delayed:
            YDB_LOG_ENSURE(Metrics.DelayedMessageCount > 0);
            --Metrics.DelayedMessageCount;
            break;
        case EMessageStatus::Committed:
            YDB_LOG_ENSURE(Metrics.CommittedMessageCount > 0);
            --Metrics.CommittedMessageCount;
            break;
        case EMessageStatus::DLQ:
            DLQMessages.erase(offset);

            YDB_LOG_ENSURE(Metrics.DLQMessageCount > 0);
            --Metrics.DLQMessageCount;
            break;
    }
}

void TStorage::RemoveFirstMessageFromFastZone() {
    YDB_LOG_ENSURE(!Messages.empty());
    auto& message = Messages.front();
    Batch.NoteFastGroupChange(message);
    RemoveMessage(FirstOffset, message);
    Messages.pop_front();
    ++FirstOffset;
}

void TStorage::MoveFirstMessageFromFastZoneToSlowZone() {
    YDB_LOG_ENSURE(!Messages.empty());
    auto& message = Messages.front();
    switch (message.GetStatus()) {
        case EMessageStatus::Unprocessed:
        case EMessageStatus::Locked:
        case EMessageStatus::Delayed:
        case EMessageStatus::DLQ:
            SlowMessages.insert_or_assign(FirstOffset, message);
            Batch.MoveToSlow(FirstOffset);
            Messages.pop_front();
            ++FirstOffset;
            break;
        case EMessageStatus::Committed:
            RemoveFirstMessageFromFastZone();
            break;
    }
}

TStorage::TSlowMessagesMap::iterator TStorage::RemoveMessageFromSlowZone(TSlowMessagesMap::iterator it) {
    Batch.NoteSlowRemoval(it->first, it->second);
    RemoveMessage(it->first, it->second);
    return SlowMessages.erase(it);
}

void TStorage::RemoveMessageFromSlowZone(ui64 offset) {
    auto it = SlowMessages.find(offset);
    YDB_LOG_ENSURE(it != SlowMessages.end(),
        {"offset", offset});
    RemoveMessageFromSlowZone(it);
}

bool TStorage::AddMessage(ui64 offset, bool hasMessagegroup, ui32 messageGroupIdHash, TInstant writeTimestamp, TDuration delay, ui64 logicalMessageCount) {
    YDB_LOG_ENSURE(offset >= GetLastOffset(),
        {"l", offset},
        {"r", GetLastOffset()});

    // Gap in offsets: move messages to the slow zone, since the fast zone has to be a contiguous region
    while (!Messages.empty() && offset > GetLastOffset()) {
        MoveFirstMessageFromFastZoneToSlowZone();
    }

    if (Messages.size() >= MaxFastMessages) {
        // Move to slow zone
        const size_t slowMoveLimit = (MaxSlowMessages >= SlowMessages.size()) ? MaxSlowMessages - SlowMessages.size() : 0;
        const size_t fastMoveLimit = MaxMessages / 64;
        const size_t limit = Min(slowMoveLimit, fastMoveLimit);
        const size_t count = Max<size_t>(1, limit); // try to move at least one message
        for (size_t i = Min(Messages.size(), count); i; --i) {
            MoveFirstMessageFromFastZoneToSlowZone();
        }
    }

    if (Messages.empty()) {
        FirstOffset = offset;
    }

    if (Messages.size() >= MaxFastMessages) {
        return false;
    }

    FirstUnlockedOffset = std::max(FirstUnlockedOffset, FirstOffset);
    FirstUncommittedOffset = std::max(FirstUncommittedOffset, FirstOffset);

    writeTimestamp = TrimToSeconds(writeTimestamp);

    if (BaseWriteTimestamp == TInstant::Zero()) {
        BaseWriteTimestamp = writeTimestamp;
        Batch.MoveBaseTime(BaseDeadline, BaseWriteTimestamp);
    }

    auto writeTimestampDelta = (writeTimestamp - BaseWriteTimestamp).Seconds();
    if (auto retentionDeadlineDelta = GetRetentionDeadlineDelta(); retentionDeadlineDelta.has_value()) {
        auto removedByRetention = writeTimestampDelta <= retentionDeadlineDelta.value();
        // The message will be deleted by retention policy. Skip it.
        if (removedByRetention && Messages.empty()) {
            Metrics.TotalDeletedByRetentionMessageCount += logicalMessageCount;
            for (ui64 i = 0; i < logicalMessageCount; ++i) {
                Batch.AddNewMessage(offset + i);
            }
            // Advance past skipped offsets so FetchMessagesIfNeeded does not re-read them forever.
            FirstOffset = offset + logicalMessageCount;
            FirstUnlockedOffset = std::max(FirstUnlockedOffset, FirstOffset);
            FirstUncommittedOffset = std::max(FirstUncommittedOffset, FirstOffset);
            return true;
        }
    }

    ui32 deadlineDelta = delay == TDuration::Zero() ? 0 : NormalizeDeadline(writeTimestamp + delay);

    Messages.emplace_back(TMessageData{
        .Status = static_cast<ui32>(deadlineDelta ? EMessageStatus::Delayed : EMessageStatus::Unprocessed),
        .ProcessingCount = 0,
        .DeadlineDelta = deadlineDelta,
        .HasMessageGroupId = hasMessagegroup,
        .MessageGroupIdHash = messageGroupIdHash,
        .WriteTimestampDelta = ui32(writeTimestampDelta)
    });

    UpdateMessageGroupForNewMessage(offset, Messages.back());

    Batch.AddNewMessage(offset);

    ++Metrics.InflightMessageCount;
    if (deadlineDelta) {
        ++Metrics.DelayedMessageCount;
        Batch.AddChange(offset);
    } else {
        ++Metrics.UnprocessedMessageCount;
    }

    for (ui64 i = 1; i < logicalMessageCount; ++i) {
        const ui64 tailOffset = offset + i;
        Messages.emplace_back(TMessageData{
            .Status = static_cast<ui32>(EMessageStatus::Committed),
            .ProcessingCount = 0,
            .DeadlineDelta = 0,
            .HasMessageGroupId = false,
            .MessageGroupIdHash = 0,
            .WriteTimestampDelta = ui32(writeTimestampDelta),
            .LockingTimestampMilliSecondsDelta = 0,
            .LockingTimestampSign = 0,
        });
        Batch.AddNewMessage(tailOffset);
        Batch.AddChange(tailOffset);
        ++Metrics.InflightMessageCount;
        ++Metrics.CommittedMessageCount;
    }

    return true;
}

bool TStorage::MarkDLQMoved(TDLQMessage message) {
    while (!DLQQueue.empty() && message.SeqNo != DLQQueue.front().SeqNo) {
        auto frontOffset = DLQQueue.front().Offset;
        if (message.SeqNo < DLQQueue.front().SeqNo) {
            // The message was deleted by retention policy
            return true;
        }

        auto it = DLQMessages.find(frontOffset);
        if (it == DLQMessages.end()) {
            // The message queued second time
            DLQQueue.pop_front();
            continue;
        }

        auto [msg, _] = GetMessageInt(frontOffset, EMessageStatus::DLQ);
        if (!msg) {
            DLQMessages.erase(frontOffset);
            DLQQueue.pop_front();
            continue;
        }
        auto retentionDeadlineDelta = GetRetentionDeadlineDelta();
        if (retentionDeadlineDelta && msg->WriteTimestampDelta <= retentionDeadlineDelta.value()) {
            DLQMessages.erase(frontOffset);
            DLQQueue.pop_front();
            continue;
        }

        return false;
    }

    if (DLQQueue.empty()) {
        // DLQ policy changed for example
        return true;
    }

    DLQQueue.pop_front();

    ++Metrics.TotalMovedToDLQMessageCount;

    auto it = DLQMessages.find(message.Offset);
    if (it == DLQMessages.end()) {
        // message removed or message queued second time after changed dead letter policy
        return true;
    }

    if (it != DLQMessages.end() && it->second == message.SeqNo) {
        DoCommit(message.Offset, Metrics.TotalMovedToDLQMessageCount);
        return true;
    }

    return false;
}

bool TStorage::WakeUpDLQ() {
    for (auto [offset, _] : DLQMessages) {
        auto [message, slowZone] = GetMessageInt(offset, EMessageStatus::DLQ);
        if (message) {
            UpdateMessageGroupOnMessageStatusChange(offset, *message, EMessageStatus::Unprocessed);
            message->SetStatus(EMessageStatus::Unprocessed);
            if (!slowZone) {
                FirstUnlockedOffset = std::min(FirstUnlockedOffset, offset);
            }

            Batch.AddChange(offset);

            --Metrics.DLQMessageCount;
            ++Metrics.UnprocessedMessageCount;
        }
    }

    DLQMessages.clear();
    DLQQueue.clear();

    return true;
}

std::pair<const TStorage::TMessage*, bool> TStorage::GetMessageInt(ui64 offset) const {
    if (auto it = SlowMessages.find(offset); it != SlowMessages.end()) {
        return {&it->second,  true};
    }

    if (offset < FirstOffset) {
        return {nullptr, false};
    }

    auto offsetDelta = offset - FirstOffset;
    if (offsetDelta >= Messages.size()) {
        return {nullptr, false};
    }

    return {&Messages.at(offsetDelta), false};
}

std::pair<TStorage::TMessage*, bool> TStorage::GetMessageInt(ui64 offset) {
    if (auto it = SlowMessages.find(offset); it != SlowMessages.end()) {
        return {&it->second,  true};
    }

    if (offset < FirstOffset) {
        return {nullptr, false};
    }

    auto offsetDelta = offset - FirstOffset;
    if (offsetDelta >= Messages.size()) {
        return {nullptr, false};
    }

    return {&Messages.at(offsetDelta), false};
}

std::pair<const TStorage::TMessage*, bool> TStorage::GetMessage(ui64 message) {
    return GetMessageInt(message);
}

bool TStorage::DLQEmpty() const {
    return DLQQueue.empty();
}

std::deque<TDLQMessage> TStorage::GetDLQMessages() {
    static constexpr size_t MaxBatchSize = 1000;

    auto retentionDeadlineDelta = GetRetentionDeadlineDelta();

    std::deque<TDLQMessage> result;
    for (auto& [offset, seqNo] : DLQQueue) {
        auto [message, _] = GetMessageInt(offset, EMessageStatus::DLQ);
        if (!message) {
            continue;
        }
        if (retentionDeadlineDelta && message->WriteTimestampDelta <= retentionDeadlineDelta.value()) {
            continue;
        }

        auto it = DLQMessages.find(offset);
        if (it == DLQMessages.end() || seqNo < it->second) {
            // The message queued second time
            continue;
        }

        result.push_back({
            .Offset = offset,
            .SeqNo = seqNo
        });
        if (result.size() == MaxBatchSize) {
            break;
        }
    }

    return result;
}

const absl::flat_hash_set<ui32>& TStorage::GetLockedMessageGroupsId() const {
    return MessageGroups.LockedMessageGroupsId;
}

size_t TStorage::GetLockedMessageGroupsIdSize() const {
    return MessageGroups.LockedMessageGroupsId.size();
}

bool TStorage::HasRetentionExpiredMessages() const {
    if (Messages.empty()) {
        return false;
    }

    auto retentionDeadlineDelta = GetRetentionDeadlineDelta();
    if (!retentionDeadlineDelta.has_value()) {
        return false;
    }

    auto& message = Messages.front();
    return message.WriteTimestampDelta <= retentionDeadlineDelta.value();
}

std::pair<TStorage::TMessage*, bool> TStorage::GetMessageInt(ui64 offset, EMessageStatus expectedStatus) {
    auto [message, slowZone] = GetMessageInt(offset);
    if (!message) {
        return {nullptr, false};
    }

    if (message->GetStatus() != expectedStatus) {
        return {nullptr, slowZone};
    }

    return {message, slowZone};
}

ui64 TStorage::NormalizeDeadline(TInstant deadline) {
    auto now = TimeProvider->Now();
    if (deadline <= now) {
        return 0;
    }

    if (now < deadline && deadline - now > MaxDeadline) {
        deadline = now + MaxDeadline;
    }

    deadline = TrimToSeconds(deadline);

    auto deadlineDelta = (deadline - BaseDeadline).Seconds();
    if (deadlineDelta >= MaxDeadlineDelta) {
        MoveBaseDeadline();
        if (deadline <= BaseDeadline) {
            deadlineDelta = 0;
        } else {
            deadlineDelta = std::min((deadline - BaseDeadline).Seconds(), MaxDeadlineDelta - 1);
        }
    }

    return deadlineDelta;
}

ui64 TStorage::DoLock(ui64 offset, TMessage& message, const TInstant deadline) {
    auto now = TimeProvider->Now();

    YDB_LOG_VERIFY(message.GetStatus() == EMessageStatus::Unprocessed,
        {"status", message.GetStatus()});
    UpdateMessageGroupOnMessageStatusChange(offset, message, EMessageStatus::Locked);
    message.SetStatus(EMessageStatus::Locked);
    message.DeadlineDelta = NormalizeDeadline(deadline);
    if (message.ProcessingCount < MAX_PROCESSING_COUNT) {
        ++message.ProcessingCount;
    }
    Metrics.MessageLocks.IncrementFor(message.ProcessingCount);

    SetMessageLockingTime(message, now, BaseDeadline);

    Batch.AddChange(offset);
    if (KeepMessageOrder && message.HasMessageGroupId) {
        ++Metrics.LockedMessageGroupCount;
    }
    ++Metrics.LockedMessageCount;
    YDB_LOG_ENSURE(Metrics.UnprocessedMessageCount > 0,
        {"o", offset});
    --Metrics.UnprocessedMessageCount;

    auto writeTimestamp = BaseWriteTimestamp + TDuration::Seconds(message.WriteTimestampDelta);
    auto waitingLockingDuration = now > writeTimestamp ? now - writeTimestamp : TDuration::Zero();
    Metrics.WaitingLockingDuration.IncrementFor(waitingLockingDuration.MilliSeconds());

    return offset;
}

TInstant TStorage::GetMessageLockingTime(const TMessage& message) const {
    if (message.GetStatus() != EMessageStatus::Locked) {
        return TInstant::Zero();
    }

    return message.LockingTimestampSign == 0 ?
        BaseDeadline + TDuration::MilliSeconds(message.LockingTimestampMilliSecondsDelta) :
        BaseDeadline - TDuration::MilliSeconds(message.LockingTimestampMilliSecondsDelta);
}

void TStorage::SetMessageLockingTime(TMessage& message, const TInstant& lockingTime, const TInstant& baseDeadline) const {
    const ui64 MaxLockingTimestampMilliSecondsDelta = (1 << 26) - 1;

    auto delta = std::abs(static_cast<i64>(baseDeadline.MilliSeconds()) - static_cast<i64>(lockingTime.MilliSeconds()));
    message.LockingTimestampMilliSecondsDelta = std::min<ui64>(delta, MaxLockingTimestampMilliSecondsDelta);
    message.LockingTimestampSign = baseDeadline > lockingTime;
}

void TStorage::UpdateMessageLockingDurationMetrics(const TMessage& message) {
    if (message.GetStatus() != EMessageStatus::Locked) {
        return;
    }
    auto lockingDuration = TimeProvider->Now() - GetMessageLockingTime(message);
    Metrics.MessageLockingDuration.IncrementFor(lockingDuration.MilliSeconds());
}

EOperationResult TStorage::DoCommit(ui64 offset, size_t& totalMetrics) {
    auto [message, slowZone] = GetMessageInt(offset);
    if (!message) {
        return EOperationResult::NotFound;
    }

    if (message->GetStatus() == EMessageStatus::Committed) {
        return EOperationResult::NotFound;
    }

    UpdateMessageGroupOnMessageStatusChange(offset, *message, EMessageStatus::Committed);
    switch(message->GetStatus()) {
        case EMessageStatus::Unprocessed:
            ++Metrics.CommittedMessageCount;
            YDB_LOG_ENSURE(Metrics.UnprocessedMessageCount > 0,
                {"o", offset});
            --Metrics.UnprocessedMessageCount;
            ++totalMetrics;
            break;
        case EMessageStatus::Locked: {
            ++Metrics.CommittedMessageCount;
            YDB_LOG_ENSURE(Metrics.LockedMessageCount > 0,
                {"o", offset});
            --Metrics.LockedMessageCount;
            if (KeepMessageOrder && message->HasMessageGroupId) {
                YDB_LOG_ENSURE(Metrics.LockedMessageGroupCount > 0,
                    {"o", offset});
                --Metrics.LockedMessageGroupCount;
            }

            ++totalMetrics;

            UpdateMessageLockingDurationMetrics(*message);
            message->LockingTimestampMilliSecondsDelta = 0;
            message->LockingTimestampSign = 0;

            break;
        }
        case EMessageStatus::Delayed:
            ++Metrics.CommittedMessageCount;
            YDB_LOG_ENSURE(Metrics.DelayedMessageCount > 0,
                {"o", offset});
            --Metrics.DelayedMessageCount;
            ++totalMetrics;
            break;
        case EMessageStatus::Committed:
            return EOperationResult::NotFound;
        case EMessageStatus::DLQ:
            ++Metrics.CommittedMessageCount;
            DLQMessages.erase(offset);
            YDB_LOG_ENSURE(Metrics.DLQMessageCount > 0,
                {"o", offset});
            --Metrics.DLQMessageCount;
            break;
    }
    message->SetStatus(EMessageStatus::Committed);
    message->DeadlineDelta = 0;

    if (slowZone) {
        Batch.NoteSlowRemoval(offset, *message);
        RemoveMessage(offset, *message);
        SlowMessages.erase(offset);
        Batch.DeleteFromSlow(offset);
    } else {
        Batch.NoteFastGroupChange(*message);
        Batch.AddChange(offset);
    }

    UpdateFirstUncommittedOffset();

    return EOperationResult::Success;
}

EOperationResult TStorage::DoUnlock(ui64 offset) {
    auto [message, _] = GetMessageInt(offset, EMessageStatus::Locked);
    if (!message) {
        return EOperationResult::Failed;
    }

    DoUnlock(offset, *message);

    return EOperationResult::Success;
}

void TStorage::DoUnlock(ui64 offset, TMessage& message) {
    UpdateMessageLockingDurationMetrics(message);
    UpdateMessageGroupOnMessageStatusChange(offset, message, EMessageStatus::Unprocessed);
    message.SetStatus(EMessageStatus::Unprocessed);
    message.DeadlineDelta = 0;
    message.LockingTimestampMilliSecondsDelta = 0;
    message.LockingTimestampSign = 0;

    Batch.AddChange(offset);

    ++Metrics.UnprocessedMessageCount;

    if (KeepMessageOrder && message.HasMessageGroupId) {
        YDB_LOG_ENSURE(Metrics.LockedMessageGroupCount > 0,
            {"o", offset});
        --Metrics.LockedMessageGroupCount;
    }

    YDB_LOG_ENSURE(Metrics.LockedMessageCount > 0,
        {"o", offset});
    --Metrics.LockedMessageCount;

    if (message.ProcessingCount >= MaxMessageProcessingCount && DeadLetterPolicy) {
        switch (DeadLetterPolicy.value()) {
            case NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_MOVE: {
                 UpdateMessageGroupOnMessageStatusChange(offset, message, EMessageStatus::DLQ);
                message.SetStatus(EMessageStatus::DLQ);

                auto seqNo = ++Metrics.TotalScheduledToDLQMessageCount;
                DLQMessages[offset] = seqNo;
                DLQQueue.push_back({
                    .Offset = offset,
                    .SeqNo = seqNo
                });
                Batch.AddToDLQ(offset, seqNo);

                YDB_LOG_ENSURE(Metrics.UnprocessedMessageCount > 0,
                    {"o", offset});
                --Metrics.UnprocessedMessageCount;
                ++Metrics.DLQMessageCount;
                return;
            }
            case NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_DELETE:
                DoCommit(offset, Metrics.TotalDeletedByDeadlinePolicyMessageCount);
                return;
            case NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_UNSPECIFIED:
                break;
        }
    }

    if (offset >= FirstOffset) {
        FirstUnlockedOffset = std::min(FirstUnlockedOffset, offset);
    }
}

bool TStorage::DoUndelay(ui64 offset) {
    auto [message, _] = GetMessageInt(offset, EMessageStatus::Delayed);
    if (!message) {
        return false;
    }

    UpdateMessageGroupOnMessageStatusChange(offset, *message, EMessageStatus::Unprocessed);
    message->SetStatus(EMessageStatus::Unprocessed);
    message->DeadlineDelta = 0;

    Batch.AddChange(offset);

    ++Metrics.UnprocessedMessageCount;
    YDB_LOG_ENSURE(Metrics.DelayedMessageCount > 0,
        {"o", offset});
    --Metrics.DelayedMessageCount;

    if (offset >= FirstOffset) {
        FirstUnlockedOffset = std::min(FirstUnlockedOffset, offset);
    }

    return true;
}

void TStorage::MoveBaseDeadline() {
    if (Messages.empty() && SlowMessages.empty()) {
        return;
    }

    auto newBaseDeadline = TrimToSeconds(TimeProvider->Now(), false);
    auto newBaseWriteTimestamp = BaseWriteTimestamp +
        (SlowMessages.empty() ? TDuration::Seconds(Messages.front().WriteTimestampDelta)
            : TDuration::Seconds(SlowMessages.begin()->second.WriteTimestampDelta));

    MoveBaseDeadline(newBaseDeadline, newBaseWriteTimestamp);

    Batch.MoveBaseTime(BaseDeadline, BaseWriteTimestamp);
}

void TStorage::MoveBaseDeadline(TInstant newBaseDeadline, TInstant newBaseWriteTimestamp) {
    auto deadlineDiff = (newBaseDeadline - BaseDeadline).Seconds();
    auto writeTimestampDiff = (newBaseWriteTimestamp - BaseWriteTimestamp).Seconds();

    if (deadlineDiff == 0 && writeTimestampDiff == 0) {
        return;
    }

    auto doChange = [&](auto& message) {
        message.DeadlineDelta = message.DeadlineDelta > deadlineDiff ? message.DeadlineDelta - deadlineDiff : 0;
        message.WriteTimestampDelta = message.WriteTimestampDelta > writeTimestampDiff ? message.WriteTimestampDelta - writeTimestampDiff : 0;

        SetMessageLockingTime(message, GetMessageLockingTime(message), newBaseDeadline);
    };

    for (auto& [_, message] : SlowMessages) {
        doChange(message);
    }
    for (size_t i = 0; i < Messages.size(); ++i) {
        doChange(Messages[i]);
    }

    BaseDeadline = newBaseDeadline;
    BaseWriteTimestamp = newBaseWriteTimestamp;
}

void TStorage::FinishInitialization() {
    DropReceiveAttemptsBehindHead();

    // Delayed is not committed, so it stops both cursors. Locked and DLQ stop only the commit cursor.
    const auto isUncommitted = [](const auto& message) {
        return IsIn({EMessageStatus::Unprocessed, EMessageStatus::Delayed, EMessageStatus::DLQ, EMessageStatus::Locked}, message.GetStatus());
    };
    const auto isUnlocked = [](const auto& message) {
        return IsIn({EMessageStatus::Delayed, EMessageStatus::Unprocessed}, message.GetStatus());
    };

    const auto uncommittedIndex = std::ranges::find_if(Messages, isUncommitted) - Messages.begin();
    const auto unlockedIndex = std::ranges::find_if(Messages.begin() + uncommittedIndex, Messages.end(), isUnlocked) - Messages.begin();
    FirstUncommittedOffset = FirstOffset + uncommittedIndex;
    FirstUnlockedOffset = FirstOffset + unlockedIndex;
    InitMetrics();
}

void TStorage::UpdateFirstUncommittedOffset() {
    auto offsetDelta = FirstUncommittedOffset > FirstOffset ? FirstUncommittedOffset - FirstOffset : 0;
    while (offsetDelta < Messages.size() && Messages[offsetDelta].GetStatus() == EMessageStatus::Committed) {
        if (FirstUnlockedOffset == FirstUncommittedOffset) {
            ++FirstUnlockedOffset;
        }
        ++FirstUncommittedOffset;
        ++offsetDelta;
    }
}

TStorage::TBatch TStorage::ExtractBatch() {
    return std::exchange(Batch, {this});
}

bool TStorage::IsBatchEmpty() const {
    return Batch.Empty();
}

const TMetrics& TStorage::GetMetrics() const {
    return Metrics;
}

ui64 TStorage::GetFirstOffset() const {
    return FirstOffset;
}

size_t TStorage::GetMessageCount() const {
    return Messages.size() + SlowMessages.size();
}

ui64 TStorage::GetLastOffset() const {
    return FirstOffset + Messages.size();
}

ui64 TStorage::GetFirstUncommittedOffset() const {
    if (SlowMessages.empty()) {
        return FirstUncommittedOffset;
    }
    return SlowMessages.begin()->first;
}

ui64 TStorage::GetFirstUnlockedOffset() const {
    return FirstUnlockedOffset;
}

TInstant TStorage::GetBaseDeadline() const {
    return BaseDeadline;
}

TInstant TStorage::GetBaseWriteTimestamp() const {
    return BaseWriteTimestamp;
}

TString TStorage::DebugString() const {
    TStringBuilder sb;
    sb << "FirstOffset: " << FirstOffset
         << " FirstUncommittedOffset: " << FirstUncommittedOffset
         << " FirstUnlockedOffset: " << FirstUnlockedOffset
         << " BaseDeadline: " << BaseDeadline.ToString()
         << " BaseWriteTimestamp: " << BaseWriteTimestamp.ToString()
         << " Messages: [";

    auto dump = [&](const auto offset, const auto& message, auto zone) {
        sb << zone <<"{" << offset << ", "
            << static_cast<EMessageStatus>(message.Status) << ", "
            << message.DeadlineDelta << ", "
            << message.WriteTimestampDelta << ", "
            << GetMessageLockingTime(message).ToString() << ", "
            << message.MessageGroupIdHash << "} ";
    };

    for (auto& [offset, message] : SlowMessages) {
        dump(offset, message, 's');
    }
    for (size_t i = 0; i < Messages.size(); ++i) {
        dump(FirstOffset + i, Messages[i], 'f');
    }

    sb << "] LockedGroups [" << JoinSeq(", ", GetLockedMessageGroupsId()) << "]";
    sb << " DLQQueue [" << JoinSeq(", ", DLQQueue) << "]";
    sb << " DLQMessages [" << JoinSeq(", ", DLQMessages | std::views::transform(AsTDLQMessage)) << "]";
    sb << " Metrics {"
        << "Inflight: " << Metrics.InflightMessageCount << ", "
        << "Unprocessed: " << Metrics.UnprocessedMessageCount << ", "
        << "Locked: " << Metrics.LockedMessageCount << ", "
        << "LockedGroups: " << Metrics.LockedMessageGroupCount << ", "
        << "InflightGroups: " << Metrics.InflightMessageGroupCount << ", "
        << "Committed: " << Metrics.CommittedMessageCount << ", "
        << "DLQ: " << Metrics.DLQMessageCount
        << "}";
    return sb;
}

TStorage::TBatch::TBatch(TStorage* storage)
    : Storage(storage)
{
}

void TStorage::TBatch::AddChange(ui64 offset) {
    ChangedMessages.push_back(offset);
}

void TStorage::TBatch::AddToDLQ(ui64 offset, ui64 seqNo) {
    AddedToDLQ.emplace_back(offset, seqNo);
}

void TStorage::TBatch::AddNewMessage(ui64 offset) {
    if (!FirstNewMessage) {
        FirstNewMessage = offset;
    }
    ++NewMessageCount;
}

void TStorage::TBatch::MoveToSlow(ui64 offset) {
    MovedToSlowZone.push_back(offset);
}

void TStorage::TBatch::DeleteFromSlow(ui64 offset) {
    DeletedFromSlowZone.push_back(offset);
}

void TStorage::TBatch::NoteSlowRemoval(ui64 offset, const TMessage& message) {
    if (!Storage->KeepMessageOrder || !message.HasMessageGroupId) {
        return;
    }
    auto& range = SlowGroupRemovals[message.MessageGroupIdHash];
    if (!range.Any) {
        range.MinOffset = offset;
        range.MaxOffset = offset;
        range.Any = true;
        return;
    }
    range.MinOffset = Min(range.MinOffset, offset);
    range.MaxOffset = Max(range.MaxOffset, offset);
}

void TStorage::TBatch::NoteFastGroupChange(const TMessage& message) {
    if (!Storage->KeepMessageOrder || !message.HasMessageGroupId) {
        return;
    }
    FastGroupChanges.insert(message.MessageGroupIdHash);
}

bool TStorage::TBatch::IncompatibleWithPreviousReader() const {
    if (SlowGroupRemovals.empty()) {
        return false;
    }
    // Absent SlowFirstOffset means the whole slow zone is deleted in offset order.
    const ui64 slowBegin = Storage->SlowMessages.empty() ? Max<ui64>() : Storage->SlowMessages.begin()->first;
    for (const auto& [group, range] : SlowGroupRemovals) {
        if (FastGroupChanges.contains(group)) {
            return true;
        }
        // An earlier offset is implied by SlowFirstOffset, which the previous reader applies
        // after an explicit deletion of a later offset of the same group.
        if (range.MinOffset < slowBegin && range.MaxOffset >= slowBegin) {
            return true;
        }
    }
    return false;
}

void TStorage::TBatch::SetPurged() {
    Purged = true;
}

void TStorage::TBatch::SetUpdateExternalLockedMessageGroupsId(ui32 parentPartitionId) {
    UpdateExternalLockedMessageGroupsId.insert(parentPartitionId);
}

void TStorage::TBatch::AddReceiveAttemptUpsert(const TString& receiveAttemptId, const TReceiveAttempt& attempt) {
    ReceiveAttemptDeletes.erase(receiveAttemptId);
    ReceiveAttemptUpserts[receiveAttemptId] = attempt;
}

void TStorage::TBatch::AddReceiveAttemptDelete(const TString& receiveAttemptId) {
    ReceiveAttemptUpserts.erase(receiveAttemptId);
    ReceiveAttemptDeletes.insert(receiveAttemptId);
}

void TStorage::TBatch::Compacted(size_t count) {
    CompactedMessages += count;
}

void TStorage::TBatch::MoveBaseTime(TInstant baseDeadline, TInstant baseWriteTimestamp) {
    BaseDeadline = baseDeadline;
    BaseWriteTimestamp = baseWriteTimestamp;
}

bool TStorage::TBatch::Empty() const {
    return ChangedMessages.empty()
        && !FirstNewMessage.has_value()
        && AddedToDLQ.empty()
        && !BaseDeadline.has_value()
        && !BaseWriteTimestamp.has_value()
        && MovedToSlowZone.empty()
        && DeletedFromSlowZone.empty()
        && CompactedMessages == 0
        && !Purged
        && UpdateExternalLockedMessageGroupsId.empty()
        && ReceiveAttemptUpserts.empty()
        && ReceiveAttemptDeletes.empty();
}

size_t TStorage::TBatch::AddedMessageCount() const {
    return NewMessageCount;
}

size_t TStorage::TBatch::ChangedMessageCount() const {
    return ChangedMessages.size();
}

size_t TStorage::TBatch::DLQMessageCount() const {
    return AddedToDLQ.size();
}

bool TStorage::TBatch::GetPurged() const {
    return Purged;
}

TStorage::TMessageIterator::TMessageIterator(const TStorage& storage, std::map<ui64, TMessage>::const_iterator it, ui64 offset)
    : Storage(storage)
    , Iterator(it)
    , Offset(offset)
{
}

TStorage::TMessageIterator& TStorage::TMessageIterator::operator++() {
    if (Iterator != Storage.SlowMessages.end()) {
        ++Iterator;
    } else {
        ++Offset;
    }
    return *this;
}

TStorage::TMessageWrapper TStorage::TMessageIterator::operator*() const {
    ui64 offset;
    const TStorage::TMessage* message;
    if (Iterator != Storage.SlowMessages.end()) {
        offset = Iterator->first;
        message = &Iterator->second;
    } else {
        offset = Offset;
        auto [m, _] = Storage.GetMessageInt(Offset);
        message = m;
    }

    return TMessageWrapper{
        .SlowZone = Iterator != Storage.SlowMessages.end(),
        .Offset = offset,
        .Status = static_cast<EMessageStatus>(message->Status),
        .ProcessingCount = message->ProcessingCount,
        .ProcessingDeadline = static_cast<EMessageStatus>(message->Status) == EMessageStatus::Locked || static_cast<EMessageStatus>(message->Status) == EMessageStatus::Delayed ?
            Storage.BaseDeadline + TDuration::Seconds(message->DeadlineDelta) : TInstant::Zero(),
        .WriteTimestamp = Storage.BaseWriteTimestamp + TDuration::Seconds(message->WriteTimestampDelta),
        .LockingTimestamp = Storage.GetMessageLockingTime(*message),
        .MessageGroupIdHash = message->HasMessageGroupId ? std::optional<ui32>(message->MessageGroupIdHash) : std::nullopt,
        .MessageGroupIsLocked = Storage.KeepMessageOrder && message->HasMessageGroupId && !Storage.MessageGroups.UnlockedMessageGroupsIdContains(message->MessageGroupIdHash),
    };
}

bool TStorage::TMessageIterator::operator==(const TStorage::TMessageIterator& other) const {
    return Iterator == other.Iterator && Offset == other.Offset;
}

TStorage::TMessageIterator TStorage::begin() const {
    return TMessageIterator(*this, SlowMessages.begin(), FirstOffset);
}

TStorage::TMessageIterator TStorage::end() const {
    return TMessageIterator(*this, SlowMessages.end(), FirstOffset + Messages.size());
}

void TStorage::UpdateMessageMetrics(const TMessage& message) {
    switch (message.GetStatus()) {
        case EMessageStatus::Locked:
            ++Metrics.LockedMessageCount;
            if (KeepMessageOrder && message.HasMessageGroupId) {
                ++Metrics.LockedMessageGroupCount;
            }
            break;
        case EMessageStatus::Unprocessed:
            ++Metrics.UnprocessedMessageCount;
            break;
        case EMessageStatus::Delayed:
            ++Metrics.DelayedMessageCount;
            break;
        case EMessageStatus::Committed:
            ++Metrics.CommittedMessageCount;
            break;
        case EMessageStatus::DLQ:
            ++Metrics.DLQMessageCount;
            break;
    }
}

void TStorage::InitMetrics() {
    for (const auto& [_, message] : SlowMessages) {
        UpdateMessageMetrics(message);
    }

    for (const auto& message : Messages) {
        UpdateMessageMetrics(message);
    }

    Metrics.InflightMessageCount = Messages.size() + SlowMessages.size();
    Metrics.InflightMessageGroupCount = MessageGroups.Groups.size();
}

void TStorage::TMessageGroups::Clear() {
    Groups.clear();
    UnlockedMessageGroupsId.clear();
    LockedMessageGroupsId.clear();
    UnorderedOffsets.clear();
    UnlockedMessageGroupsIdViewOrder.Clear();
}

void TStorage::IterateMessageGroupsIdExclusiveFromParent(const std::function<void(ui32)>& callback) const {
    // handle case, when current partition is exhaused, but parent partition is still contains some unprocessed messages

    if (ParentPartitionExternalLockInfo.size() <= 1) [[likely]] {
        for (const auto& parentLockInfo : ParentPartitionExternalLockInfo) {
            for (const auto& messageGroupsId : parentLockInfo.LockedMessageGroupsIdSet) {
                if (MessageGroups.Groups.contains(messageGroupsId)) {
                    continue;
                }
                callback(messageGroupsId);
            }
        }
        return;
    }

    absl::flat_hash_set<ui32> processed;
    for (const auto& parentLockInfo : ParentPartitionExternalLockInfo) {
        for (const auto& messageGroupsId : parentLockInfo.LockedMessageGroupsIdSet) {
            if (MessageGroups.Groups.contains(messageGroupsId)) {
                continue;
            }
            if (!processed.insert(messageGroupsId).second) {
                continue;
            }
            callback(messageGroupsId);
        }
    }
}

size_t TStorage::GetEstimatedLockedMessageGroupsIdSizeFromSelfAndParents() const {
    size_t n = MessageGroups.Groups.size();
    for (const auto& parentLockInfo : ParentPartitionExternalLockInfo) {
        n += parentLockInfo.LockedMessageGroupsIdSet.size();
    }
    return n;
}

/* implicit */ TOrderedMessageGroupIdHash::TOrderedMessageGroupIdHash(ui32 groupIdHash)
    : GroupIdHash(groupIdHash)
{
}

TOrderedMessageGroupIdHash::TOrderedMessageGroupIdHash(TOrderedMessageGroupIdHash&& other) = default;

bool TOrderedMessageGroupIdHash::operator==(const TOrderedMessageGroupIdHash& other) const {
    return GroupIdHash == other.GroupIdHash;
}

TOrderedMessageGroupIdHash::operator ui32() const {
    return GroupIdHash;
}

void TStorage::TMessageGroups::RotateGroupsOrder(TIntrusiveList<TOrderedMessageGroupIdHash>::iterator cutAfter) {
    Y_ASSERT(cutAfter != UnlockedMessageGroupsIdViewOrder.end());
    TIntrusiveList<TOrderedMessageGroupIdHash> cut;
    UnlockedMessageGroupsIdViewOrder.Cut(UnlockedMessageGroupsIdViewOrder.begin(), std::next(cutAfter), cut.end());
    UnlockedMessageGroupsIdViewOrder.Append(std::move(cut));
}

bool TStorage::TMessageGroups::UnlockedMessageGroupsIdContains(const ui32 messageGroupIdHash) const {
    return UnlockedMessageGroupsId.contains(messageGroupIdHash);
}
size_t TStorage::TMessageGroups::UnlockedMessageGroupsIdSize() const {
    return UnlockedMessageGroupsId.size();
}

bool TStorage::TMessageGroups::UnlockedMessageGroupsIdErase(const ui32 messageGroupIdHash) {
    constexpr size_t maxCheckSizeLimit = 15;
    const bool checkSize = Y_IS_DEBUG_BUILD && UnlockedMessageGroupsId.size() < maxCheckSizeLimit;
    size_t viewOrderSz0 = checkSize ? UnlockedMessageGroupsIdViewOrder.Size() : 0;
    size_t n = UnlockedMessageGroupsId.erase(messageGroupIdHash);
    size_t viewOrderSz1 = checkSize ? UnlockedMessageGroupsIdViewOrder.Size() : 0;
    Y_ASSERT(!checkSize || (viewOrderSz0 == viewOrderSz1 + n));
    return n > 0;
}

const TIntrusiveList<TOrderedMessageGroupIdHash>& TStorage::TMessageGroups::GetUnlockedMessageGroupsIdViewOrder() const {
    return UnlockedMessageGroupsIdViewOrder;
}

TIntrusiveList<TOrderedMessageGroupIdHash>& TStorage::TMessageGroups::GetUnlockedMessageGroupsIdViewOrder() {
    return UnlockedMessageGroupsIdViewOrder;
}

TStorage::TMessageGroups::~TMessageGroups() = default;

} // namespace NKikimr::NPQ::NMLP
