#include "mlp_storage.h"

#include <ydb/library/actors/core/log.h>

#include <library/cpp/packedtypes/longs.h>
#include <util/generic/ymath.h>

namespace NKikimr::NPQ::NMLP {

namespace {

ui64 ReceiveAttemptExpiryToSeconds(TInstant expiry) {
    return CeilDiv<ui64>(expiry.MicroSeconds(), 1'000'000ULL);
}

struct TSnapshotMessage {
        union {
            struct {
                ui64 Status: 3;
                ui64 Reserve: 3;
                ui64 ProcessingCount: 10;
                ui64 DeadlineDelta: 16;
                ui64 HasMessageGroupId: 1;
                ui64 MessageGroupIdHash: 31;
            } Fields;
            ui64 Value;

            static_assert(sizeof(Value) == sizeof(Fields));
        } Common;
        ui32 WriteTimestampDelta;
        i64 LockingTimestampMilliSecondsDelta;
};

struct TAddedMessage {
    union {
        struct {
            ui32 HasMessageGroupId: 1;
            ui32 MessageGroupIdHash: 31;
        } Fields;
        ui32 Value;

        static_assert(sizeof(Value) == sizeof(Fields));
    } MessageGroup;
    ui32 WriteTimestampDelta;
};

static_assert(sizeof(TAddedMessage) == sizeof(ui32) + sizeof(ui32));

struct TMessageChange {
    union {
        struct {
            ui32 Status: 3;
            ui32 Reserve: 3;
            ui32 ProcessingCount: 10;
            ui32 DeadlineDelta: 16;
        } Fields;
        ui32 Value;

        static_assert(sizeof(Value) == sizeof(Fields));
    } Common;
    i64 LockingTimestampMilliSecondsDelta;
};

static_assert(sizeof(TMessageChange::Common) == sizeof(ui32));

struct TDLQMessageV1 {
    ui64 Offset;
    ui64 SeqNo;
};


void VarintSerialize(TString& buffer, i64 outValue) {
    char varIntOut[sizeof(outValue) + 1];
    auto bytes = out_long(outValue, varIntOut);

    buffer.append(varIntOut, bytes);
}

void VarintSerialize(TString& buffer, ui64 value) {
    VarintSerialize(buffer, static_cast<i64>(value));
}

void VarintDeserialize(const char*& data, i64& value) {
    data += in_long(value, data);
}

void VarintDeserialize(const char*& data, ui64& value) {
    i64 tmp;
    VarintDeserialize(data, tmp);
    value = tmp;
}

template<typename TMsg>
struct TItemSerializer {
    void Serialize(TString& buffer, const TMsg& msg) {
        buffer.append(reinterpret_cast<const char*>(&msg), sizeof(TMsg));
    }
    static_assert(std::is_trivially_copyable_v<TMsg>);
};

template<typename TMsg>
struct TItemDeserializer {
    bool Deserialize(const char*& data, const char* end, TMsg& msg) {
        if (data + sizeof(TMsg) > end) {
            return false;
        }

        memcpy(&msg, data, sizeof(TMsg));  // TODO BIGENDIAN/LOWENDIAN
        data += sizeof(TMsg);

        return true;
    }
    static_assert(std::is_trivially_copyable_v<TMsg>);
};

template<>
struct TItemSerializer<TSnapshotMessage> {
    ui64 LastWriteTimestampDelta = 0;

    void Serialize(TString& buffer, const TSnapshotMessage& msg) {
        buffer.append(reinterpret_cast<const char*>(&msg.Common.Value), sizeof(TSnapshotMessage::Common.Value));
        VarintSerialize(buffer, static_cast<ui64>(msg.WriteTimestampDelta - LastWriteTimestampDelta));
        LastWriteTimestampDelta = msg.WriteTimestampDelta;
        if (msg.Common.Fields.Status == static_cast<ui32>(TStorage::EMessageStatus::Locked)) {
            VarintSerialize(buffer, msg.LockingTimestampMilliSecondsDelta);
        }
    }
};

template<>
struct TItemDeserializer<TSnapshotMessage> {
    ui64 LastWriteTimestampDelta = 0;

    bool Deserialize(const char*& data, const char* end, TSnapshotMessage& msg) {
        if (data == end) {
            return false;
        }
        AFL_ENSURE(data < end)("d", std::distance(end, data));

        memcpy(&msg.Common.Value, data, sizeof(TSnapshotMessage::Common.Value));  // TODO BIGENDIAN/LOWENDIAN
        data += sizeof(TSnapshotMessage::Common.Value);

        ui64 delta;
        VarintDeserialize(data, delta);
        LastWriteTimestampDelta += delta;
        msg.WriteTimestampDelta = LastWriteTimestampDelta;

        if (msg.Common.Fields.Status == static_cast<ui32>(TStorage::EMessageStatus::Locked)) {
            VarintDeserialize(data, msg.LockingTimestampMilliSecondsDelta);
        }

        return true;
    }
};

template<>
struct TItemSerializer<TAddedMessage> {
    ui64 LastWriteTimestampDelta = 0;

    void Serialize(TString& buffer, const TAddedMessage& msg) {
        buffer.append(reinterpret_cast<const char*>(&msg.MessageGroup.Value), sizeof(msg.MessageGroup.Value));
        VarintSerialize(buffer, static_cast<ui64>(msg.WriteTimestampDelta - LastWriteTimestampDelta));
        LastWriteTimestampDelta = msg.WriteTimestampDelta;
    }
};

template<>
struct TItemDeserializer<TAddedMessage> {
    ui64 LastWriteTimestampDelta = 0;

    bool Deserialize(const char*& data, const char* end, TAddedMessage& msg) {
        if (data + sizeof(msg.MessageGroup.Value) + 1 > end) {
            return false;
        }

        memcpy(&msg.MessageGroup.Value, data, sizeof(msg.MessageGroup.Value));  // TODO BIGENDIAN/LOWENDIAN
        data += sizeof(msg.MessageGroup.Value);

        ui64 delta;
        VarintDeserialize(data, delta);
        LastWriteTimestampDelta += delta;
        msg.WriteTimestampDelta = LastWriteTimestampDelta;

        return true;
    }
};

template<>
struct TItemSerializer<TMessageChange> {
    void Serialize(TString& buffer, const TMessageChange& msg) {
        buffer.append(reinterpret_cast<const char*>(&msg.Common.Value), sizeof(TMessageChange::Common.Value));
        if (msg.Common.Fields.Status == static_cast<ui32>(TStorage::EMessageStatus::Locked)) {
            VarintSerialize(buffer, msg.LockingTimestampMilliSecondsDelta);
        }
    }
};

template<>
struct TItemDeserializer<TMessageChange> {
    bool Deserialize(const char*& data, const char* end, TMessageChange& msg) {
        if (data == end) {
            return false;
        }
        AFL_ENSURE(data < end)("d", std::distance(end, data));

        memcpy(&msg.Common.Value, data, sizeof(TMessageChange::Common.Value));  // TODO BIGENDIAN/LOWENDIAN
        data += sizeof(TMessageChange::Common.Value);
        if (msg.Common.Fields.Status == static_cast<ui32>(TStorage::EMessageStatus::Locked)) {
            VarintDeserialize(data, msg.LockingTimestampMilliSecondsDelta);
        }

        return true;
    }
};


template<>
struct TItemSerializer<TDLQMessageV1> {
    ui64 LastSeqNo = 0;

    void Serialize(TString& buffer, const TDLQMessageV1& msg) {
        VarintSerialize(buffer, msg.Offset);
        VarintSerialize(buffer, static_cast<ui64>(msg.SeqNo - LastSeqNo));
        LastSeqNo = msg.SeqNo;
    }
};

template<>
struct TItemDeserializer<TDLQMessageV1> {
    ui64 LastSeqNo = 0;

    bool Deserialize(const char*& data, const char* end, TDLQMessageV1& msg) {
        if (data + 2 > end) {
            return false;
        }

        VarintDeserialize(data, msg.Offset);

        ui64 delta;
        VarintDeserialize(data, delta);
        LastSeqNo += delta;
        msg.SeqNo = LastSeqNo;

        return true;
    }
};

template<typename TMsg>
struct TSerializer {
    TString Buffer;
    TItemSerializer<TMsg> ItemSerializer;

    void Reserve(size_t size) {
        Buffer.reserve(size * sizeof(TMsg));
    }

    void Add(const TMsg& message) {
        ItemSerializer.Serialize(Buffer, message);
    }
};

template<typename TMsg>
struct TDeserializer {
    const char* Data;
    const char* End;
    TItemDeserializer<TMsg> ItemDeserializer;

    TDeserializer(const TString& data)
        : Data(data.data())
        , End(data.data() + data.size())
    {
    }

    bool Next(TMsg& message) {
        return ItemDeserializer.Deserialize(Data, End, message);
    }
};

template<typename TMsg>
struct TSerializerWithOffset {
    TString Buffer;
    ui64 LastOffset = 0;
    TItemSerializer<TMsg> ItemSerializer;

    void Reserve(size_t size) {
        Buffer.reserve(size * (sizeof(TMsg) + 1 /* offset delta */) + sizeof(ui64) /* first offset*/);
    }

    void Add(ui64 offset, const TMsg& message) {
        VarintSerialize(Buffer, offset - LastOffset);
        ItemSerializer.Serialize(Buffer, message);
        LastOffset = offset;
    }
};

template<typename TMsg>
struct TDeserializerWithOffset {
    const char* Data;
    const char* End;
    TItemDeserializer<TMsg> ItemDeserializer;
    ui64 LastOffset = 0;

    TDeserializerWithOffset(const TString& data)
        : Data(data.data())
        , End(data.data() + data.size())
    {
    }

    bool Next(ui64& offset, TMsg& message) {
        if (Data >= End) {
            return false;
        }

        ui64 delta;
        VarintDeserialize(Data, delta);
        LastOffset += delta;
        offset = LastOffset;

        return ItemDeserializer.Deserialize(Data, End, message);
    }
};

void SerializeMetrics(const TMetrics& metrics, NKikimrPQ::TMLPMetrics& storedMetrics) {
    storedMetrics.SetTotalCommittedMessageCount(metrics.TotalCommittedMessageCount);
    storedMetrics.SetTotalMovedToDLQMessageCount(metrics.TotalMovedToDLQMessageCount);
    storedMetrics.SetTotalScheduledToDLQMessageCount(metrics.TotalScheduledToDLQMessageCount);
    storedMetrics.SetTotalPurgedMessageCount(metrics.TotalPurgedMessageCount);
    storedMetrics.SetTotalDeletedByDeadlinePolicyMessageCount(metrics.TotalDeletedByDeadlinePolicyMessageCount);
    storedMetrics.SetTotalDeletedByRetentionMessageCount(metrics.TotalDeletedByRetentionMessageCount);
}

void DeserializeMetrics(TMetrics& metrics, const NKikimrPQ::TMLPMetrics& storedMetrics) {
    metrics.TotalCommittedMessageCount = storedMetrics.GetTotalCommittedMessageCount();
    metrics.TotalMovedToDLQMessageCount = storedMetrics.GetTotalMovedToDLQMessageCount();
    metrics.TotalScheduledToDLQMessageCount = storedMetrics.GetTotalScheduledToDLQMessageCount();
    metrics.TotalPurgedMessageCount = storedMetrics.GetTotalPurgedMessageCount();
    metrics.TotalDeletedByDeadlinePolicyMessageCount = storedMetrics.GetTotalDeletedByDeadlinePolicyMessageCount();
    metrics.TotalDeletedByRetentionMessageCount = storedMetrics.GetTotalDeletedByRetentionMessageCount();
}

}

bool TStorage::Initialize(const NKikimrPQ::TMLPStorageSnapshot& snapshot) {
    AFL_ENSURE(snapshot.GetFormatVersion() == 1)("v", snapshot.GetFormatVersion());

    auto& meta = snapshot.GetMeta();
    FirstOffset = meta.GetFirstOffset();
    FirstUncommittedOffset = FirstOffset;
    FirstUnlockedOffset = FirstOffset;
    BaseDeadline = TInstant::Seconds(meta.GetBaseDeadlineSeconds());
    BaseWriteTimestamp = TInstant::Seconds(meta.GetBaseWriteTimestampSeconds());

    DeserializeMetrics(Metrics, snapshot.GetMetrics());

    auto fromSnapshot = [](const TSnapshotMessage& message) -> TMessage {
        TMessageData result = {
            .Status = message.Common.Fields.Status,
            .Reserve = message.Common.Fields.Reserve,
            .ProcessingCount = message.Common.Fields.ProcessingCount,
            .DeadlineDelta = message.Common.Fields.DeadlineDelta,
            .HasMessageGroupId = message.Common.Fields.HasMessageGroupId,
            .MessageGroupIdHash = message.Common.Fields.MessageGroupIdHash,
            .WriteTimestampDelta = message.WriteTimestampDelta,
            .LockingTimestampMilliSecondsDelta = 0,
            .LockingTimestampSign = 0,
        };

        if (message.Common.Fields.Status == static_cast<ui32>(TStorage::EMessageStatus::Locked)) {
            result.LockingTimestampMilliSecondsDelta = std::abs(message.LockingTimestampMilliSecondsDelta);
            result.LockingTimestampSign = message.LockingTimestampMilliSecondsDelta < 0;
        }

        return TMessage{std::move(result)};
    };

    {
        TDeserializer<TSnapshotMessage> deserializer(snapshot.GetMessages());
        TSnapshotMessage snapshot;
        while (deserializer.Next(snapshot)) {
            Messages.push_back(fromSnapshot(snapshot));
        }
    }

    {
        TDeserializerWithOffset<TSnapshotMessage> deserializer(snapshot.GetSlowMessages());
        ui64 offset;
        TSnapshotMessage snapshot;
        while (deserializer.Next(offset, snapshot)) {
            auto message = fromSnapshot(snapshot);
            SlowMessages.insert_or_assign(offset, message);
        }
    }

    {
        TDeserializer<TDLQMessageV1> deserializer(snapshot.GetDLQMessages());
        TDLQMessageV1 message;
        while(deserializer.Next(message)) {
            DLQMessages[message.Offset] = message.SeqNo;
            DLQQueue.push_back({
                .Offset = message.Offset,
                .SeqNo = message.SeqNo
            });
        }
    }

    for (const auto& externalLockedMessageGroupsId : snapshot.GetExternalLockedMessageGroupsId()) {
        DoUpdateExternalLockedMessageGroupsId(externalLockedMessageGroupsId, true);
    }

    for (const auto& receiveAttempt : snapshot.GetReceiveAttempts()) {
        ReceiveAttempts_[receiveAttempt.GetReceiveAttemptId()] = {
            .Offsets = {receiveAttempt.GetOffsets().begin(), receiveAttempt.GetOffsets().end()},
            .Expiry = TInstant::Seconds(receiveAttempt.GetExpirySeconds()),
        };
    }

    BuildAndLinkMessageGroups();
    RebuildFastZoneCursors();
    DropReceiveAttemptsBehindHead();
    return true;
}

void TStorage::RebuildFastZoneCursors() {
    FirstUncommittedOffset = FirstOffset;
    FirstUnlockedOffset = FirstOffset;

    bool moveUnlockedOffset = true;
    bool moveUncommittedOffset = true;
    for (const auto& message : Messages) {
        const auto messageStatus = message.GetStatus();

        // Delayed is not committed, so it stops both cursors. Locked and DLQ stop only the commit cursor.
        moveUnlockedOffset = moveUnlockedOffset && messageStatus != EMessageStatus::Delayed && messageStatus != EMessageStatus::Unprocessed;
        moveUncommittedOffset = moveUncommittedOffset && messageStatus != EMessageStatus::Unprocessed && messageStatus != EMessageStatus::Delayed && messageStatus != EMessageStatus::DLQ && messageStatus != EMessageStatus::Locked;

        if (moveUnlockedOffset) {
            ++FirstUnlockedOffset;
        }
        if (moveUncommittedOffset) {
            ++FirstUncommittedOffset;
        }
    }
}

void TStorage::BuildAndLinkMessageGroups() {
    AFL_ENSURE(MessageGroups.Groups.empty())("size", MessageGroups.Groups.size()); // multiple calls?
    if (!KeepMessageOrder) {
        return;
    }
    auto linkMessage = [this](ui64 offset, TMessage& message) {
        // an existing group already has a head before this message
        if (KeepMessageOrder && message.HasMessageGroupId
            && EqualToOneOf(message.GetStatus(), EMessageStatus::Locked, EMessageStatus::DLQ)
            && MessageGroups.Groups.contains(message.MessageGroupIdHash)) {
            DropLegacyLockBehindHead(offset, message);
        }
        UpdateMessageGroupForNewMessage(offset, message);
    };
    IterateAllMessagesInOrder(linkMessage);
}

bool TStorage::ApplyWAL(const NKikimrPQ::TMLPStorageWAL& wal) {
    AFL_ENSURE(wal.GetFormatVersion() == 1)("v", wal.GetFormatVersion());

    DeserializeMetrics(Metrics, wal.GetMetrics());

    if (wal.HasBaseDeadlineSeconds() || wal.HasBaseWriteTimestampSeconds()) {
        auto newBaseDeadline = wal.HasBaseDeadlineSeconds() ? TInstant::Seconds(wal.GetBaseDeadlineSeconds()) : BaseDeadline;
        auto newBaseWriteTimestamp = wal.HasBaseWriteTimestampSeconds() ? TInstant::Seconds(wal.GetBaseWriteTimestampSeconds()) : BaseWriteTimestamp;
        MoveBaseDeadline(newBaseDeadline, newBaseWriteTimestamp);
    }

    auto removeMessage = [this](ui64 offset, const TMessage& message) {
        const auto& messageStatus = message.GetStatus();
        if (messageStatus == EMessageStatus::DLQ) {
            DLQMessages.erase(offset);
        }
    };

    std::unordered_map<ui64, TAddedMessage> newMessages;
    if (wal.HasAddedMessages()) {
        TDeserializerWithOffset<TAddedMessage> deserializer(wal.GetAddedMessages());

        ui64 offset;
        TAddedMessage msg;
        while (deserializer.Next(offset, msg)) {
            newMessages[offset] = msg;
        }
    }

    absl::flat_hash_set<ui64> movedToSlowZone;
    {
        ui64 offset = 0;
        for (auto diff : wal.GetMovedToSlowZone()) {
            offset += diff;

            auto [message, slowZone] = GetMessageInt(offset);
            if (message) {
                AFL_ENSURE(!slowZone)("o", offset);
                SlowMessages.insert_or_assign(offset, *message);
                movedToSlowZone.insert(offset);
                continue;
            }

            auto it = newMessages.find(offset);
            AFL_ENSURE(it != newMessages.end())("o", offset);
            auto& msg = it->second;
            TMessageData msgData = TMessageData{
                .Status = static_cast<ui32>(EMessageStatus::Unprocessed),
                .ProcessingCount = 0,
                .DeadlineDelta = 0,
                .HasMessageGroupId = msg.MessageGroup.Fields.HasMessageGroupId,
                .MessageGroupIdHash = msg.MessageGroup.Fields.MessageGroupIdHash,
                .WriteTimestampDelta = msg.WriteTimestampDelta,
                .LockingTimestampMilliSecondsDelta = 0,
                .LockingTimestampSign = 0,
            };
            auto messageIt = SlowMessages.insert_or_assign(offset, TMessage{std::move(msgData)}).first;
            UpdateMessageGroupForNewMessage(offset, messageIt->second);
        }
    }

    // A message group loses its messages from the head, so the removed messages are replayed in offset order
    // across both zones. The replayed fast zone may still hold offsets that are smaller than the slow ones.
    std::vector<ui64> slowRemovals;
    const auto firstSlowOffset = wal.HasSlowFirstOffset() ? wal.GetSlowFirstOffset() : Max<ui64>();
    for (const auto& [offset, _] : SlowMessages) {
        if (offset >= firstSlowOffset) {
            break;
        }
        slowRemovals.push_back(offset);
    }
    {
        ui64 offset = 0;
        for (auto diff : wal.GetDeletedFromSlowZone()) {
            offset += diff;
            AFL_ENSURE(SlowMessages.find(offset) != SlowMessages.end())("o", offset);
            slowRemovals.push_back(offset);
        }
    }
    std::sort(slowRemovals.begin(), slowRemovals.end());
    slowRemovals.erase(std::unique(slowRemovals.begin(), slowRemovals.end()), slowRemovals.end());

    // A WAL written before Commit() rejected messages behind the head of an ordered group may commit such a message.
    // The client was told that the message is deleted, so the commit is applied and the head keeps the group state.
    auto unlinkIfBehindHead = [&](ui64 offset, const TMessage& message) {
        if (!IsBehindHeadOfOrderedGroup(offset, message)) {
            return false;
        }
        UnlinkFromOrderedMessageGroup(offset, message);
        return true;
    };

    auto removeFromGroup = [&](ui64 offset, const TMessage& message) {
        if (!unlinkIfBehindHead(offset, message)) {
            UpdateMessageGroupForRemovedMessage(offset, message);
        }
    };

    auto removeFromSlowZone = [&](ui64 offset) {
        auto it = SlowMessages.find(offset);
        removeFromGroup(offset, it->second);
        removeMessage(offset, it->second);
        SlowMessages.erase(it);
    };

    auto slowRemoval = slowRemovals.begin();
    while (!Messages.empty() && FirstOffset < wal.GetFirstOffset()) {
        for (; slowRemoval != slowRemovals.end() && *slowRemoval < FirstOffset; ++slowRemoval) {
            removeFromSlowZone(*slowRemoval);
        }
        auto& message = Messages.front();
        // a message moved to the slow zone by this WAL is removed from there
        if (!movedToSlowZone.contains(FirstOffset)) {
            removeFromGroup(FirstOffset, message);
            removeMessage(FirstOffset, message);
        }
        Messages.pop_front();
        ++FirstOffset;
    }
    for (; slowRemoval != slowRemovals.end(); ++slowRemoval) {
        removeFromSlowZone(*slowRemoval);
    }

    FirstOffset = wal.GetFirstOffset();

    if (wal.HasAddedMessages()) {
        TDeserializerWithOffset<TAddedMessage> deserializer(wal.GetAddedMessages());

        ui64 offset;
        TAddedMessage msg;
        while (deserializer.Next(offset, msg)) {
            if (offset >= GetLastOffset()) {
                Messages.emplace_back(TMessageData{
                    .Status = static_cast<ui32>(EMessageStatus::Unprocessed),
                    .ProcessingCount = 0,
                    .DeadlineDelta = 0,
                    .HasMessageGroupId = msg.MessageGroup.Fields.HasMessageGroupId,
                    .MessageGroupIdHash = msg.MessageGroup.Fields.MessageGroupIdHash,
                    .WriteTimestampDelta = msg.WriteTimestampDelta,
                    .LockingTimestampMilliSecondsDelta = 0,
                    .LockingTimestampSign = 0,
                });
                UpdateMessageGroupForNewMessage(offset, Messages.back());
            }
        }
    }

    if (wal.HasChangedMessages()) {
        TDeserializerWithOffset<TMessageChange> deserializer(wal.GetChangedMessages());

        ui64 offset;
        TMessageChange msg;
        while (deserializer.Next(offset, msg)) {
            auto [message, _] = GetMessageInt(offset);
            if (!message) {
                continue;
            }

            auto newStatus = static_cast<EMessageStatus>(msg.Common.Fields.Status);
            auto deadlineDelta = msg.Common.Fields.DeadlineDelta;
            if (EqualToOneOf(newStatus, EMessageStatus::Locked, EMessageStatus::DLQ) && IsBehindHeadOfOrderedGroup(offset, *message)) {
                // the lock of an older version behind the head is dropped, see DropLegacyLockBehindHead()
                newStatus = EMessageStatus::Unprocessed;
                deadlineDelta = 0;
            }

            auto statusChanged = message->GetStatus() != newStatus;
            if (statusChanged) {
                removeMessage(offset, *message);
            }
            if (newStatus != EMessageStatus::Committed || !unlinkIfBehindHead(offset, *message)) {
                UpdateMessageGroupOnMessageStatusChange(offset, *message, newStatus);
            }
            message->SetStatus(newStatus);
            message->DeadlineDelta = deadlineDelta;
            message->ProcessingCount = msg.Common.Fields.ProcessingCount;

            if (statusChanged && message->GetStatus() == EMessageStatus::Locked) {
                message->LockingTimestampMilliSecondsDelta = std::abs(msg.LockingTimestampMilliSecondsDelta);
                message->LockingTimestampSign = msg.LockingTimestampMilliSecondsDelta < 0;
            }
        }
    }

    {
        if (wal.HasFirstDLQSeqNo()) {
            auto firstSeqNo = wal.GetFirstDLQSeqNo();
            while(!DLQQueue.empty() && DLQQueue.front().SeqNo < firstSeqNo) {
                auto it = DLQMessages.find(DLQQueue.front().Offset);
                if (it != DLQMessages.end() && it->second <= DLQQueue.front().SeqNo) {
                    DLQMessages.erase(it);
                }
                DLQQueue.pop_front();
            }
        } else {
            DLQQueue.clear();
            DLQMessages.clear();
        }

        TDeserializer<TDLQMessageV1> deserializer(wal.GetAddedToDLQMessages());
        TDLQMessageV1 message;
        while(deserializer.Next(message)) {
            // A legacy WAL may move a FIFO tail to the DLQ. Replay has already dropped that status,
            // so the index must not keep an offset that is no longer DLQ: the delete policy commits it.
            auto [msg, _] = GetMessageInt(message.Offset);
            if (!msg || msg->GetStatus() != EMessageStatus::DLQ) {
                continue;
            }
            DLQMessages[message.Offset] = message.SeqNo;
            DLQQueue.push_back({
                .Offset = message.Offset,
                .SeqNo = message.SeqNo
            });
        }
    }

    for (const auto& externalLockedMessageGroupsId : wal.GetExternalLockedMessageGroupsId()) {
        DoUpdateExternalLockedMessageGroupsId(externalLockedMessageGroupsId, true);
    }

    for (const auto& receiveAttemptId : wal.GetReceiveAttemptDeletes()) {
        ReceiveAttempts_.erase(receiveAttemptId);
    }
    for (const auto& receiveAttempt : wal.GetReceiveAttemptUpserts()) {
        ReceiveAttempts_[receiveAttempt.GetReceiveAttemptId()] = {
            .Offsets = {receiveAttempt.GetOffsets().begin(), receiveAttempt.GetOffsets().end()},
            .Expiry = TInstant::Seconds(receiveAttempt.GetExpirySeconds()),
        };
    }

    RebuildFastZoneCursors();
    DropReceiveAttemptsBehindHead();

    // Reset changes
    Batch = { this };

    return true;
}

bool TStorage::SerializeTo(NKikimrPQ::TMLPStorageSnapshot& snapshot) {
    auto* meta = snapshot.MutableMeta();
    meta->SetFirstOffset(FirstOffset);
    meta->SetFirstUncommittedOffset(FirstUncommittedOffset);
    meta->SetBaseDeadlineSeconds(BaseDeadline.Seconds());
    meta->SetBaseWriteTimestampSeconds(BaseWriteTimestamp.Seconds());

    snapshot.SetFormatVersion(1);

    SerializeMetrics(Metrics, *snapshot.MutableMetrics());

    auto ToSnapshot = [](const TMessage& message) -> TSnapshotMessage {
        return {
            .Common = {
                .Fields = {
                    .Status = message.Status,
                    .Reserve = message.Reserve,
                    .ProcessingCount = message.ProcessingCount,
                    .DeadlineDelta = message.DeadlineDelta,
                    .HasMessageGroupId = message.HasMessageGroupId,
                    .MessageGroupIdHash = message.MessageGroupIdHash,
                },
            },
            .WriteTimestampDelta = message.WriteTimestampDelta,
            .LockingTimestampMilliSecondsDelta = message.LockingTimestampSign ? -message.LockingTimestampMilliSecondsDelta : message.LockingTimestampMilliSecondsDelta
        };
    };

    {
        TSerializer<TSnapshotMessage> serializer;
        serializer.Reserve(Messages.size());
        for (auto& message : Messages) {
            serializer.Add(ToSnapshot(message));
        }
        snapshot.SetMessages(std::move(serializer.Buffer));
    }
    {
        TSerializerWithOffset<TSnapshotMessage> serializer;
        serializer.Reserve(SlowMessages.size());
        for (auto& message : SlowMessages) {
            serializer.Add(message.first, ToSnapshot(message.second));
        }
        snapshot.SetSlowMessages(std::move(serializer.Buffer));
    }
    {
        // offset -> seqNo
        std::vector<std::pair<ui64, ui64>> messages;
        messages.insert(messages.end(), DLQMessages.begin(), DLQMessages.end());
        // sorting by seqNo
        std::sort(messages.begin(), messages.end(), [](const auto& a, const auto& b) {
            return a.second < b.second;
        });

        TSerializer<TDLQMessageV1> serializer;
        serializer.Reserve(messages.size());
        for (auto [offset, seqNo] : messages) {
            serializer.Add({
                .Offset = offset,
                .SeqNo = seqNo
            });
        }
        snapshot.SetDLQMessages(std::move(serializer.Buffer));
    }

    if (KeepMessageOrder) {
        for (const auto& info : ParentPartitionExternalLockInfo) {
            auto* msg = snapshot.AddExternalLockedMessageGroupsId();
            SerializeFullExternalLockedMessageGroupsIdTo(*msg, info);
        }
    }

    for (const auto& [receiveAttemptId, attempt] : ReceiveAttempts_) {
        auto* receiveAttempt = snapshot.AddReceiveAttempts();
        receiveAttempt->SetReceiveAttemptId(receiveAttemptId);
        receiveAttempt->MutableOffsets()->Assign(attempt.Offsets.begin(), attempt.Offsets.end());
        receiveAttempt->SetExpirySeconds(ReceiveAttemptExpiryToSeconds(attempt.Expiry));
    }

    return true;
}

bool TStorage::TBatch::SerializeTo(NKikimrPQ::TMLPStorageWAL& wal) {
    wal.SetFormatVersion(1);
    wal.SetFirstOffset(Storage->FirstOffset);
    if (!Storage->SlowMessages.empty()) {
        wal.SetSlowFirstOffset(Storage->SlowMessages.begin()->first);
    }

    if (BaseDeadline) {
        wal.SetBaseDeadlineSeconds(BaseDeadline->Seconds());
    }
    if (BaseWriteTimestamp) {
        wal.SetBaseWriteTimestampSeconds(BaseWriteTimestamp->Seconds());
    }

    SerializeMetrics(Storage->Metrics, *wal.MutableMetrics());

    if (FirstNewMessage) {
        auto lastOffset = Storage->GetLastOffset();

        TSerializerWithOffset<TAddedMessage> serializer;
        serializer.Reserve(NewMessageCount);

        auto add = [&](ui64 offset, const TMessage& message) {
            TAddedMessage msg;
            msg.MessageGroup.Fields.HasMessageGroupId = message.HasMessageGroupId;
            msg.MessageGroup.Fields.MessageGroupIdHash = message.MessageGroupIdHash;
            msg.WriteTimestampDelta = message.WriteTimestampDelta;
            serializer.Add(offset, msg);
        };

        // New messages that were moved to the slow zone within this batch
        for (auto it = Storage->SlowMessages.lower_bound(FirstNewMessage.value()); it != Storage->SlowMessages.end(); ++it) {
            add(it->first, it->second);
        }

        for (size_t offset = std::max(FirstNewMessage.value(), Storage->FirstOffset); offset < lastOffset; ++offset) {
            auto [message, _] = Storage->GetMessage(offset);
            if (message) {
                add(offset, *message);
            }
        }

        wal.SetAddedMessages(std::move(serializer.Buffer));
    }

    if (!ChangedMessages.empty()) {
        TSerializerWithOffset<TMessageChange> serializer;
        serializer.Reserve(ChangedMessages.size());
        std::sort(ChangedMessages.begin(), ChangedMessages.end());
        ui64 lastOffset = Max<ui64>();
        for (auto offset : ChangedMessages) {
            auto [message, _] = Storage->GetMessage(offset);
            if (lastOffset == offset) {
                continue;
            }
            lastOffset = offset;
            if (message) {
                TMessageChange msg;
                msg.Common.Fields.Status = message->Status;
                msg.Common.Fields.ProcessingCount = message->ProcessingCount;
                msg.Common.Fields.DeadlineDelta = message->DeadlineDelta;
                msg.LockingTimestampMilliSecondsDelta = message->LockingTimestampSign ? -message->LockingTimestampMilliSecondsDelta : message->LockingTimestampMilliSecondsDelta;
                serializer.Add(offset, msg);
            }
        }

        wal.SetChangedMessages(std::move(serializer.Buffer));
    }

    if (!Storage->DLQQueue.empty()) {
        auto firstSeqNo = Storage->DLQQueue.begin()->SeqNo;
        wal.SetFirstDLQSeqNo(firstSeqNo);

        auto retentionDeadlineDelta = Storage->GetRetentionDeadlineDelta();

        TSerializer<TDLQMessageV1> serializer;
        for (auto [offset, seqNo] : AddedToDLQ) {
            if (seqNo < firstSeqNo) {
                continue;
            }
            auto it = Storage->DLQMessages.find(offset);
            if (it == Storage->DLQMessages.end() || it->second != seqNo) {
                continue;
            }
            auto [msg, _] = Storage->GetMessageInt(offset, EMessageStatus::DLQ);
            if (!msg) {
                continue;
            }
            if (retentionDeadlineDelta && msg->WriteTimestampDelta <= retentionDeadlineDelta.value()) {
                continue;
            }

            serializer.Add({
                .Offset = offset,
                .SeqNo = seqNo
            });
        }
        wal.SetAddedToDLQMessages(std::move(serializer.Buffer));
    }
    // A message added, moved to the slow zone and deleted in this batch never existed in the previous
    // snapshot. Replay would abort: the move is not in AddedMessages, and the deletion is not in the slow zone.
    auto transientNewOffset = [&](ui64 offset) {
        return FirstNewMessage && offset >= *FirstNewMessage && !Storage->GetMessage(offset).first;
    };

    {
        ui64 lastOffset = 0;
        for (auto offset : MovedToSlowZone) {
            if (transientNewOffset(offset)) {
                continue;
            }
            wal.AddMovedToSlowZone(offset - lastOffset);
            lastOffset = offset;
        }
    }

    if (!Storage->SlowMessages.empty()) {
        ui64 lastOffset = 0;
        std::sort(DeletedFromSlowZone.begin(), DeletedFromSlowZone.end());
        for (auto offset : DeletedFromSlowZone) {
            if (transientNewOffset(offset)) {
                continue;
            }
            if (offset >= Storage->SlowMessages.begin()->first) {
                wal.AddDeletedFromSlowZone(offset - lastOffset);
                lastOffset = offset;
            }
        }
    }

    if (!UpdateExternalLockedMessageGroupsId.empty()) {
        for (const auto& info : Storage->ParentPartitionExternalLockInfo) {
            if (!UpdateExternalLockedMessageGroupsId.contains(info.PartitionId)) {
                continue;
            }
            auto* msg = wal.AddExternalLockedMessageGroupsId();
            Storage->SerializeFullExternalLockedMessageGroupsIdTo(*msg, info);
        }
    }

    for (const auto& receiveAttemptId : ReceiveAttemptDeletes) {
        wal.AddReceiveAttemptDeletes(receiveAttemptId);
    }
    for (const auto& [receiveAttemptId, attempt] : ReceiveAttemptUpserts) {
        auto* receiveAttempt = wal.AddReceiveAttemptUpserts();
        receiveAttempt->SetReceiveAttemptId(receiveAttemptId);
        receiveAttempt->MutableOffsets()->Assign(attempt.Offsets.begin(), attempt.Offsets.end());
        receiveAttempt->SetExpirySeconds(ReceiveAttemptExpiryToSeconds(attempt.Expiry));
    }

    return true;
}

void TStorage::SerializeFullExternalLockedMessageGroupsIdTo(NKikimrPQ::TExternalLockedMessageGroupsId& msg, const TParentPartitionExternalLockInfo& info) const {
    Y_ASSERT(KeepMessageOrder);
    msg.SetParentPartitionId(info.PartitionId);
    msg.SetGeneration(info.TabletGeneration);
    msg.SetConsumerGeneration(info.ConsumerGeneration);
    msg.SetStep(info.ConsumerStep);
    msg.SetMode(info.ReadWithKeepOrder);
    if (info.ReadWithKeepOrder == NKikimrPQ::EReadWithKeepOrder::READ_WITH_KEEP_ORDER_BLACKLIST) {
        auto* blacklist = msg.MutableFullBlacklist();
        blacklist->MutableParentLockedMessageGroupsIdHash()->Reserve(info.LockedMessageGroupsIdSet.size());
        for (const auto& messageGroupHash : info.LockedMessageGroupsIdSet) {
            blacklist->AddParentLockedMessageGroupsIdHash(messageGroupHash);
        }
    }
}

} // namespace NKikimr::NPQ::NMLP
