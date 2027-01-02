#include "sourceid.h"

#include <ydb/core/persqueue/pqtablet/common/constants.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>
#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::PERSQUEUE

namespace NKikimr::NPQ {

static constexpr ui64 MAX_DELETE_COMMAND_SIZE = 10_MB;
static constexpr ui64 MAX_DELETE_COMMAND_COUNT = 1000;

template <typename T>
T ReadAs(const TString& data, ui32& pos) {
    auto result = ReadUnaligned<T>(data.c_str() + pos);
    pos += sizeof(T);
    return result;
}

template <typename T>
T ReadAs(const TString& data, ui32& pos, const T& default_) {
    if (pos + sizeof(T) <= data.size()) {
        return ReadAs<T>(data, pos);
    } else {
        return default_;
    }
}

template <typename T>
void Write(T value, TBuffer& data, ui32& pos) {
    memcpy(data.Data() + pos, &value, sizeof(T));
    pos += sizeof(T);
}

TSourceIdInfo::EState TSourceIdInfo::ConvertState(NKikimrPQ::TMessageGroupInfo::EState value) {
    switch (value) {
    case NKikimrPQ::TMessageGroupInfo::STATE_REGISTERED:
        return TSourceIdInfo::EState::Registered;
    case NKikimrPQ::TMessageGroupInfo::STATE_PENDING_REGISTRATION:
        return TSourceIdInfo::EState::PendingRegistration;
    default:
        return TSourceIdInfo::EState::Unknown;
    }
}

NKikimrPQ::TMessageGroupInfo::EState TSourceIdInfo::ConvertState(TSourceIdInfo::EState value) {
    switch (value) {
    case TSourceIdInfo::EState::Registered:
        return NKikimrPQ::TMessageGroupInfo::STATE_REGISTERED;
    case TSourceIdInfo::EState::PendingRegistration:
        return NKikimrPQ::TMessageGroupInfo::STATE_PENDING_REGISTRATION;
    case TSourceIdInfo::EState::Unknown:
        return NKikimrPQ::TMessageGroupInfo::STATE_UNKNOWN;
    }
}

void FillWrite(const TKeyPrefix& key, const TBuffer& data, NKikimrClient::TKeyValueRequest::TCmdWrite& cmd) {
    cmd.SetKey(key.Data(), key.Size());
    cmd.SetValue(data.Data(), data.Size());
    cmd.SetStorageChannel(NKikimrClient::TKeyValueRequest::INLINE);
}

void FillDelete(const TKeyPrefix& key, NKikimrClient::TKeyValueRequest::TCmdDeleteRange& cmd) {
    auto& range = *cmd.MutableRange();
    range.SetFrom(key.Data(), key.Size());
    range.SetIncludeFrom(true);
    range.SetTo(key.Data(), key.Size());
    range.SetIncludeTo(true);
}

void FillDelete(const TPartitionId& partition, const TString& sourceId, TKeyPrefix::EMark mark, NKikimrClient::TKeyValueRequest::TCmdDeleteRange& cmd) {
    TKeyPrefix key(TKeyPrefix::TypeInfo, partition, mark);
    key.Append(sourceId.c_str(), sourceId.size());
    FillDelete(key, cmd);
}

void FillDelete(const TPartitionId& partition, const TString& sourceId, NKikimrClient::TKeyValueRequest::TCmdDeleteRange& cmd) {
    FillDelete(partition, sourceId, TKeyPrefix::MarkProtoSourceId, cmd);
}

void THeartbeatProcessor::ApplyHeartbeat(const TString& sourceId, const TRowVersion& version) {
    SourceIdsWithHeartbeat.insert(sourceId);
    SourceIdsByHeartbeat[version].insert(sourceId);
}

void THeartbeatProcessor::ForgetHeartbeat(const TString& sourceId, const TRowVersion& version) {
    auto it = SourceIdsByHeartbeat.find(version);
    if (it == SourceIdsByHeartbeat.end()) {
        return;
    }

    it->second.erase(sourceId);
    if (it->second.empty()) {
        SourceIdsByHeartbeat.erase(it);
    }
}

void THeartbeatProcessor::ForgetHeartbeatSourceId(const TString& sourceId) {
    SourceIdsWithHeartbeat.erase(sourceId);
}

void TSchemaChangeProcessor::ApplySchemaChange(const TString& sourceId, const TRowVersion& version) {
    SourceIdsWithSchemaChange.insert(sourceId);
    SourceIdsBySchemaChange[version].insert(sourceId);
}

void TSchemaChangeProcessor::ForgetSchemaChange(const TString& sourceId, const TRowVersion& version) {
    auto it = SourceIdsBySchemaChange.find(version);
    if (it == SourceIdsBySchemaChange.end()) {
        return;
    }

    it->second.erase(sourceId);
    if (it->second.empty()) {
        SourceIdsBySchemaChange.erase(it);
    }
}

void TSchemaChangeProcessor::ForgetSchemaChangeSourceId(const TString& sourceId) {
    SourceIdsWithSchemaChange.erase(sourceId);
}

TSourceIdInfo::TSourceIdInfo(ui64 seqNo, ui64 offset, TInstant createTs, TMaybe<i16> producerEpoch)
    : SeqNo(seqNo)
    , MinSeqNo(seqNo)
    , Offset(offset)
    , WriteTimestamp(createTs)
    , CreateTimestamp(createTs)
    , ProducerEpoch(producerEpoch)
{
}

TSourceIdInfo::TSourceIdInfo(ui64 seqNo, ui64 offset, TInstant createTs, THeartbeat&& heartbeat, TMaybe<i16> producerEpoch)
    : SeqNo(seqNo)
    , MinSeqNo(seqNo)
    , Offset(offset)
    , WriteTimestamp(createTs)
    , CreateTimestamp(createTs)
    , ProducerEpoch(producerEpoch)
    , LastHeartbeat(std::move(heartbeat))
{
}

TSourceIdInfo::TSourceIdInfo(ui64 seqNo, ui64 offset, TInstant createTs, TMaybe<TPartitionKeyRange>&& keyRange, bool isInSplit, TMaybe<i16> producerEpoch)
    : SeqNo(seqNo)
    , MinSeqNo(seqNo)
    , Offset(offset)
    , CreateTimestamp(createTs)
    , ProducerEpoch(producerEpoch)
    , Explicit(true)
    , KeyRange(std::move(keyRange))
{
    if (isInSplit) {
        State = EState::PendingRegistration;
    }
}

TSourceIdInfo TSourceIdInfo::Updated(ui64 seqNo, ui64 offset, TInstant writeTs, TMaybe<i16> producerEpoch) const {
    auto copy = *this;
    copy.SeqNo = seqNo;
    if (copy.MinSeqNo == 0) {
        copy.MinSeqNo = seqNo;
    }
    copy.Offset = offset;
    copy.WriteTimestamp = writeTs;
    copy.ProducerEpoch = producerEpoch;

    return copy;
}

TSourceIdInfo TSourceIdInfo::Updated(ui64 seqNo, ui64 offset, TInstant writeTs, THeartbeat&& heartbeat, TMaybe<i16> producerEpoch) const {
    auto copy = Updated(seqNo, offset, writeTs, producerEpoch);
    copy.LastHeartbeat = std::move(heartbeat);

    return copy;
}

TSourceIdInfo TSourceIdInfo::Updated(ui64 seqNo, ui64 offset, TInstant writeTs, TSchemaChangeInfo&& schemaChange, TMaybe<i16> producerEpoch) const {
    auto copy = Updated(seqNo, offset, writeTs, producerEpoch);
    copy.LastSchemaChange = std::move(schemaChange);
    copy.LastSchemaChangeSeqNo = seqNo;

    return copy;
}

TSourceIdInfo TSourceIdInfo::Updated(TSchemaChangeInfo&& schemaChange, ui64 schemaChangeSeqNo) const {
    auto copy = *this;
    copy.LastSchemaChange = std::move(schemaChange);
    copy.LastSchemaChangeSeqNo = schemaChangeSeqNo;

    return copy;
}

TSourceIdInfo TSourceIdInfo::Parse(const TString& data, TInstant now) {
    YDB_LOG_ENSURE(data.size() >= 2 * sizeof(ui64),
        {"description", "Data must contain at least SeqNo & Offset"});
    ui32 pos = 0;

    TSourceIdInfo result;
    result.SeqNo = ReadAs<ui64>(data, pos);
    result.Offset = ReadAs<ui64>(data, pos);
    result.WriteTimestamp = TInstant::MilliSeconds(ReadAs<ui64>(data, pos, now.MilliSeconds()));
    result.CreateTimestamp = TInstant::MilliSeconds(ReadAs<ui64>(data, pos, now.MilliSeconds()));
    result.ProducerEpoch = ReadAs<TMaybe<i16>>(data, pos);

    YDB_LOG_ENSURE(result.SeqNo <= (ui64)Max<i64>(),
        {"description", "SeqNo is too big"},
        {"seqNo", result.SeqNo});
    YDB_LOG_ENSURE(result.Offset <= (ui64)Max<i64>(),
        {"description", "Offset is too big"},
        {"offset", result.Offset});

    return result;
}

void TSourceIdInfo::Serialize(TBuffer& data) const {
    YDB_LOG_ENSURE(!Explicit);
    YDB_LOG_ENSURE(!KeyRange);

    data.Resize(4 * sizeof(ui64) + sizeof(TMaybe<i16>));
    ui32 pos = 0;

    Write<ui64>(SeqNo, data, pos);
    Write<ui64>(Offset, data, pos);
    Write<ui64>(WriteTimestamp.MilliSeconds(), data, pos);
    Write<ui64>(CreateTimestamp.MilliSeconds(), data, pos);
    Write<TMaybe<i16>>(ProducerEpoch, data, pos);
}

TSourceIdInfo TSourceIdInfo::Parse(const NKikimrPQ::TMessageGroupInfo& proto) {
    TSourceIdInfo result;
    result.SeqNo = proto.GetSeqNo();
    result.MinSeqNo = proto.GetMinSeqNo();
    result.Offset = proto.GetOffset();
    result.WriteTimestamp = TInstant::FromValue(proto.GetWriteTimestamp());
    result.CreateTimestamp = TInstant::FromValue(proto.GetCreateTimestamp());
    if (proto.HasProducerEpoch()) {
        result.ProducerEpoch = proto.GetProducerEpoch();
    }
    result.Explicit = proto.GetExplicit();
    if (result.Explicit) {
        result.State = ConvertState(proto.GetState());
    }
    if (proto.HasKeyRange()) {
        result.KeyRange = TPartitionKeyRange::Parse(proto.GetKeyRange());
    }
    if (proto.HasLastHeartbeat()) {
        result.LastHeartbeat = THeartbeat::Parse(proto.GetLastHeartbeat());
    }
    if (proto.HasLastSchemaChange()) {
        result.LastSchemaChange = TSchemaChangeInfo::Parse(proto.GetLastSchemaChange());
        result.LastSchemaChangeSeqNo = proto.GetLastSchemaChangeSeqNo();
    }

    return result;
}

void TSourceIdInfo::Serialize(NKikimrPQ::TMessageGroupInfo& proto) const {
    proto.SetSeqNo(SeqNo);
    proto.SetMinSeqNo(MinSeqNo);
    proto.SetOffset(Offset);
    proto.SetWriteTimestamp(WriteTimestamp.GetValue());
    proto.SetCreateTimestamp(CreateTimestamp.GetValue());
    proto.SetExplicit(Explicit);
    if (ProducerEpoch) {
        proto.SetProducerEpoch(*ProducerEpoch);
    }
    if (Explicit) {
        proto.SetState(ConvertState(State));
    }
    if (KeyRange) {
        KeyRange->Serialize(*proto.MutableKeyRange());
    }
    if (LastHeartbeat) {
        LastHeartbeat->Serialize(*proto.MutableLastHeartbeat());
    }
    if (LastSchemaChange) {
        LastSchemaChange->Serialize(*proto.MutableLastSchemaChange());
        proto.SetLastSchemaChangeSeqNo(LastSchemaChangeSeqNo);
    }
}

bool TSourceIdInfo::operator==(const TSourceIdInfo& rhs) const {
    return SeqNo == rhs.SeqNo
        && Offset == rhs.Offset
        && WriteTimestamp == rhs.WriteTimestamp
        && CreateTimestamp == rhs.CreateTimestamp
        && ProducerEpoch == rhs.ProducerEpoch
        && Explicit == rhs.Explicit
        && State == rhs.State;
}

void TSourceIdInfo::Out(IOutputStream& out) const {
    out << "{"
        << " SeqNo: " << SeqNo
        << " Offset: " << Offset
        << " WriteTimestamp: " << WriteTimestamp.GetValue()
        << " CreateTimestamp: " << CreateTimestamp.GetValue()
        << " ProducerEpoch: " << ProducerEpoch
        << " Explicit: " << (Explicit ? "true" : "false")
        << " State: " << State
    << " }";
}

bool TSourceIdInfo::IsExpired(TDuration ttl, TInstant now) const {
    Y_DEBUG_ABORT_UNLESS(!Explicit);
    return !Explicit && ((WriteTimestamp + ttl) <= now);
}

/// TSourceIdStorage
TSourceIdMap TSourceIdStorage::ExtractInMemorySourceIds() {
    auto ret = std::exchange(InMemorySourceIds, {});
    SourceIdsBytes = 0;
    for (auto& index : SourceIdsByOffset) {
        index.clear();
    }
    SourceIdOwners = {};
    SourceIdOwnersBytes = 0;
    return ret;
}

void TSourceIdStorage::DeregisterSourceId(const TString& sourceId) {
    auto it = InMemorySourceIds.find(sourceId);
    if (it == InMemorySourceIds.end()) {
        return;
    }

    ForgetHeartbeatSourceId(sourceId);
    ForgetSchemaChangeSourceId(sourceId);
    if (const auto& heartbeat = it->second.LastHeartbeat) {
        ForgetHeartbeat(sourceId, heartbeat->Version);
    }
    if (const auto& schemaChange = it->second.LastSchemaChange) {
        ForgetSchemaChange(sourceId, schemaChange->Version);
    }

    if (it->second.Explicit) {
        ExplicitSourceIds.erase(sourceId);
    }

    SourceIdsByOffset[it->second.Explicit].erase(std::make_pair(it->second.Offset, sourceId));
    SourceIdsBytes -= it->first.size();
    InMemorySourceIds.erase(it);

    auto jt = SourceIdOwners.find(sourceId);
    if (jt != SourceIdOwners.end()) {
        SourceIdOwnersBytes -= jt->second.size();
        OwnersToDrop.push_back(jt->second);
        SourceIdOwners.erase(jt);
    }
}

bool TSourceIdStorage::DropOldSourceIds(TEvKeyValue::TEvRequest* request, TInstant now, ui64 startOffset, const TPartitionId& partition, const NKikimrPQ::TPartitionConfig& config) {
    TVector<std::pair<ui64, TString>> toDelOffsets;

    ui64 maxDeleteSourceIds = 0;
    if (InMemorySourceIds.size() > config.GetSourceIdMaxCounts()) {
        maxDeleteSourceIds = InMemorySourceIds.size() - config.GetSourceIdMaxCounts();
        maxDeleteSourceIds = Min(maxDeleteSourceIds, MAX_DELETE_COMMAND_COUNT);
    }

    YDB_LOG_ENSURE(maxDeleteSourceIds <= InMemorySourceIds.size());

    const auto ttl = TDuration::Seconds(config.GetSourceIdLifetimeSeconds());
    ui32 size = request->Record.ByteSize();

    for (const auto& [offset, sourceId] : SourceIdsByOffset[0]) {
        if (offset >= startOffset && toDelOffsets.size() >= maxDeleteSourceIds) {
            break;
        }

        auto it = InMemorySourceIds.find(sourceId);
        YDB_LOG_ENSURE(it != InMemorySourceIds.end());
        if (it->second.Explicit) {
            continue;
        }

        if (toDelOffsets.size() < maxDeleteSourceIds || it->second.IsExpired(ttl, now)) {
            toDelOffsets.emplace_back(offset, sourceId);

            bool reachedLimit = false;
            for (const auto mark : {TKeyPrefix::MarkSourceId, TKeyPrefix::MarkProtoSourceId}) {
                auto& cmd = *request->Record.AddCmdDeleteRange();
                FillDelete(partition, sourceId, mark, cmd);

                size += cmd.ByteSize();
                if (size >= MAX_DELETE_COMMAND_SIZE || toDelOffsets.size() >= MAX_DELETE_COMMAND_COUNT) {
                    YDB_LOG_INFO("DropOldSourceIds reached proto size limit",
                        {"size", size},
                        {"count", toDelOffsets.size()});
                    reachedLimit = true;
                    break;
                }
            }

            if (reachedLimit) {
                break; // Check here size to prevent crashing in protobuf verify -max size is 25Mb's and no more then 100K operations
                       // but even 10Mbs sounds too big here.
                       // Rest of SourceIds will be deleted in next DropOldSourceIds calls, whitch will be made
                       // right after complete of current deletion.
            }
        } else {
            // there are no space for new sourcID to delete, stop check sourceIds
            break;
        }
    }

    for (auto& t : toDelOffsets) {
        // delete sourceId from memory
        size_t res = InMemorySourceIds.erase(t.second);
        YDB_LOG_ENSURE(res == 1);
        SourceIdsBytes -= t.second.size();
        // delete sourceID from offsets
        res = SourceIdsByOffset[0].erase(t);
        YDB_LOG_ENSURE(res == 1);
        // save owners to drop and delete records from map
        auto it = SourceIdOwners.find(t.second);
        if (it != SourceIdOwners.end()) {
            SourceIdOwnersBytes -= it->second.size();
            OwnersToDrop.push_back(it->second);
            SourceIdOwners.erase(it);
        }
    }

    return !toDelOffsets.empty();
}

void TSourceIdStorage::LoadSourceIdInfo(const TString& key, const TString& data, TInstant now) {
    YDB_LOG_ENSURE(key.size() >= TKeyPrefix::MarkedSize());

    const auto mark = TKeyPrefix::EMark(key[TKeyPrefix::MarkPosition()]);
    switch (mark) {
    case TKeyPrefix::MarkSourceId:
        return LoadRawSourceIdInfo(key, data, now);
    case TKeyPrefix::MarkProtoSourceId:
        return LoadProtoSourceIdInfo(key, data);
    default:
        YDB_LOG_ENSURE(false,
            {"reason", "Unexpected mark"},
            {"mark", (char)mark});
    }
}

void TSourceIdStorage::LoadRawSourceIdInfo(const TString& key, const TString& data, TInstant now) {
    YDB_LOG_ENSURE(key.size() >= TKeyPrefix::MarkedSize());
    YDB_LOG_ENSURE(key[TKeyPrefix::MarkPosition()] == TKeyPrefix::MarkSourceId);

    RegisterSourceIdInfo(key.substr(TKeyPrefix::MarkedSize()), TSourceIdInfo::Parse(data, now), true);
}

void TSourceIdStorage::LoadProtoSourceIdInfo(const TString& key, const TString& data) {
    YDB_LOG_ENSURE(key.size() >= TKeyPrefix::MarkedSize());
    YDB_LOG_ENSURE(key[TKeyPrefix::MarkPosition()] == TKeyPrefix::MarkProtoSourceId);

    NKikimrPQ::TMessageGroupInfo proto;
    const bool ok = proto.ParseFromString(data);
    YDB_LOG_ENSURE(ok);

    RegisterSourceIdInfo(key.substr(TKeyPrefix::MarkedSize()), TSourceIdInfo::Parse(proto), true);
}

void TSourceIdStorage::RegisterSourceIdInfo(const TString& sourceId, TSourceIdInfo&& sourceIdInfo, bool load) {
    auto it = InMemorySourceIds.find(sourceId);
    if (it != InMemorySourceIds.end()) {
        if (!load || it->second.Offset < sourceIdInfo.Offset) {
            const auto res = SourceIdsByOffset[sourceIdInfo.Explicit].erase(std::make_pair(it->second.Offset, sourceId));
            YDB_LOG_ENSURE(res == 1);
        } else {
            return;
        }
    }

    // Use the stored string if there is one: it shares the buffer, unlike the string from a new message
    const TString& storedSourceId = it != InMemorySourceIds.end() ? it->first : sourceId;
    const bool res = SourceIdsByOffset[sourceIdInfo.Explicit].emplace(sourceIdInfo.Offset, storedSourceId).second;
    YDB_LOG_ENSURE(res);

    if (sourceIdInfo.Explicit) {
        ExplicitSourceIds.insert(sourceId);
    }

    if (const auto& heartbeat = sourceIdInfo.LastHeartbeat) {
        YDB_LOG_ENSURE(sourceIdInfo.Explicit);

        if (it != InMemorySourceIds.end() && it->second.LastHeartbeat) {
            ForgetHeartbeat(sourceId, it->second.LastHeartbeat->Version);
        }

        ApplyHeartbeat(sourceId, heartbeat->Version);
    }

    if (const auto& schemaChange = sourceIdInfo.LastSchemaChange) {
        YDB_LOG_ENSURE(sourceIdInfo.Explicit);

        if (it != InMemorySourceIds.end() && it->second.LastSchemaChange) {
            ForgetSchemaChange(sourceId, it->second.LastSchemaChange->Version);
        }

        ApplySchemaChange(sourceId, schemaChange->Version);
    }

    if (it == InMemorySourceIds.end()) {
        SourceIdsBytes += sourceId.size();
    }
    InMemorySourceIds[sourceId] = std::move(sourceIdInfo);
}

ui64 TSourceIdStorage::GetMemoryUsage() const {
    // The same string is shared by InMemorySourceIds, SourceIdsByOffset and SourceIdOwners, so its bytes are counted once.
    static constexpr ui64 entryBytes = sizeof(TSourceIdMap::value_type) + HASH_NODE_OVERHEAD_BYTES
        + sizeof(std::pair<ui64, TString>) + TREE_NODE_OVERHEAD_BYTES
        + STRING_HEAP_OVERHEAD_BYTES;
    static constexpr ui64 ownerBytes = sizeof(std::pair<const TString, TString>) + HASH_NODE_OVERHEAD_BYTES
        + STRING_HEAP_OVERHEAD_BYTES;

    return SourceIdsBytes + InMemorySourceIds.size() * entryBytes
        + SourceIdOwnersBytes + SourceIdOwners.size() * ownerBytes;
}

void TSourceIdStorage::RegisterSourceIdOwner(const TString& sourceId, const TStringBuf& ownerCookie) {
    if (ownerCookie == "default") {
        // cookie for legacy http protocol - skip it, we use one cookie for all write sessions
        return;
    }
    // owner cookie could be deleted in main object - so we should copy it
    auto it = SourceIdOwners.find(sourceId);
    if (it == SourceIdOwners.end()) {
        const auto jt = InMemorySourceIds.find(sourceId);
        it = SourceIdOwners.emplace(jt != InMemorySourceIds.end() ? jt->first : sourceId, TString()).first;
    }
    if (it->second != ownerCookie) {
        SourceIdOwnersBytes += ownerCookie.size();
        SourceIdOwnersBytes -= it->second.size();
        it->second = ownerCookie;
    }
}

void TSourceIdStorage::MarkOwnersForDeletedSourceId(THashMap<TString, TOwnerInfo>& owners) {
    for (auto& sourceid : OwnersToDrop) {
        auto it = owners.find(sourceid);
        if (it != owners.end()) {
             it->second.SourceIdDeleted = true;
        }
    }

    OwnersToDrop.clear();
}

TInstant TSourceIdStorage::MinAvailableTimestamp(TInstant now) const {
    TInstant ds = now;
    for (ui32 i = 0 ; i < 2; ++i) {
        if (!SourceIdsByOffset[i].empty()) {
            auto it = InMemorySourceIds.find(SourceIdsByOffset[i].begin()->second);
            YDB_LOG_ENSURE(it != InMemorySourceIds.end());
            ds = Min(ds, it->second.WriteTimestamp);
        }
    }

    return ds;
}

TRowVersion TSourceIdStorage::GetCommittedSchemaChangeVersion() const {
    if (ExplicitSourceIds.empty() || ExplicitSourceIds.size() != SourceIdsWithSchemaChange.size()) {
        return TRowVersion::Min();
    }

    // Each explicit source with a schema change is in exactly one version bucket;
    // the map is ordered, so the minimum committed version is begin()->first.
    YDB_LOG_ENSURE(!SourceIdsBySchemaChange.empty());
    return SourceIdsBySchemaChange.begin()->first;
}

void TSourceIdStorage::AdvanceSeqNoToReleasedSchemaChanges(const TRowVersion& released) {
    const auto isSchemaChangeSeqNoUnknown = [this](const TString& sourceId) {
        auto jt = InMemorySourceIds.find(sourceId);
        return jt != InMemorySourceIds.end() && jt->second.LastSchemaChangeSeqNo == 0;
    };

    for (auto it = SourceIdsBySchemaChange.begin(); it != SourceIdsBySchemaChange.end() && it->first <= released; ++it) {
        if (AnyOf(it->second, isSchemaChangeSeqNoUnknown)) {
            continue;
        }

        for (const auto& sourceId : it->second) {
            auto jt = InMemorySourceIds.find(sourceId);
            if (jt == InMemorySourceIds.end()) {
                continue;
            }

            auto& info = jt->second;
            if (info.LastSchemaChange && info.LastSchemaChange->Version <= released) {
                info.SeqNo = Max(info.SeqNo, info.LastSchemaChangeSeqNo);
            }
        }
    }
}

/// TSourceIdWriter
TSourceIdWriter::TSourceIdWriter(ESourceIdFormat format)
    : Format(format)
{
}

void TSourceIdWriter::DeregisterSourceId(const TString& sourceId) {
    Deregistrations.insert(sourceId);
}

void TSourceIdWriter::Clear() {
    Registrations.clear();
    Deregistrations.clear();
}

void TSourceIdWriter::FillKeyAndData(ESourceIdFormat format, const TString& sourceId, const TSourceIdInfo& sourceIdInfo, TKeyPrefix& key, TBuffer& data) {
    key.Resize(TKeyPrefix::MarkedSize());
    key.Append(sourceId.c_str(), sourceId.size());

    switch (format) {
    case ESourceIdFormat::Raw:
        return FillRawData(sourceIdInfo, data);
    case ESourceIdFormat::Proto:
        return FillProtoData(sourceIdInfo, data);
    }
}

void TSourceIdWriter::FillRawData(const TSourceIdInfo& sourceIdInfo, TBuffer& data) {
    sourceIdInfo.Serialize(data);
}

void TSourceIdWriter::FillProtoData(const TSourceIdInfo& sourceIdInfo, TBuffer& data) {
    NKikimrPQ::TMessageGroupInfo proto;
    sourceIdInfo.Serialize(proto);

    const TString serialized = proto.SerializeAsString();
    data.Assign(serialized.c_str(), serialized.size());
}

TKeyPrefix::EMark TSourceIdWriter::FormatToMark(ESourceIdFormat format) {
    switch (format) {
    case ESourceIdFormat::Raw:
        return TKeyPrefix::MarkSourceId;
    case ESourceIdFormat::Proto:
        return TKeyPrefix::MarkProtoSourceId;
    }
}

void TSourceIdWriter::FillRequest(TEvKeyValue::TEvRequest* request, const TPartitionId& partition) {
    TKeyPrefix key(TKeyPrefix::TypeInfo, partition, FormatToMark(Format));
    TBuffer data;

    for (const auto& [sourceId, sourceIdInfo] : Registrations) {
        FillKeyAndData(Format, sourceId, sourceIdInfo, key, data);
        FillWrite(key, data, *request->Record.AddCmdWrite());
    }

    for (const auto& sourceId : Deregistrations) {
        FillDelete(partition, sourceId, *request->Record.AddCmdDeleteRange());
    }
}

/// THeartbeatEmitter
THeartbeatEmitter::THeartbeatEmitter(const TSourceIdStorage& storage)
    : Storage(storage)
{
}

void THeartbeatEmitter::Process(const TString& sourceId, THeartbeat&& heartbeat) {
    auto it = Storage.InMemorySourceIds.find(sourceId);
    if (it != Storage.InMemorySourceIds.end() && it->second.LastHeartbeat) {
        if (heartbeat.Version <= it->second.LastHeartbeat->Version) {
            return;
        }
    }

    if (!Storage.SourceIdsWithHeartbeat.contains(sourceId)) {
        NewSourceIdsWithHeartbeat.insert(sourceId);
    }

    if (Heartbeats.contains(sourceId)) {
        ForgetHeartbeat(sourceId, Heartbeats.at(sourceId).Version);
    }

    ApplyHeartbeat(sourceId, heartbeat.Version);
    Heartbeats[sourceId] = std::move(heartbeat);
}

TMaybe<THeartbeat> THeartbeatEmitter::CanEmit() const {
    if (Storage.ExplicitSourceIds.size() != (Storage.SourceIdsWithHeartbeat.size() + NewSourceIdsWithHeartbeat.size())) {
        // there is no quorum
        return Nothing();
    }

    if (SourceIdsByHeartbeat.empty()) {
        // there is no new heartbeats, nothing to emit
        return Nothing();
    }

    if (Storage.SourceIdsByHeartbeat.empty()) {
        // got quorum, memory state
        return GetFromDiff(SourceIdsByHeartbeat.begin());
    }

    if (!NewSourceIdsWithHeartbeat.empty()) {
        // got quorum, mixed state
        if (Storage.SourceIdsByHeartbeat.begin()->first < SourceIdsByHeartbeat.begin()->first) {
            return GetFromStorage(Storage.SourceIdsByHeartbeat.begin());
        } else {
            return GetFromDiff(SourceIdsByHeartbeat.begin());
        }
    }

    TMaybe<TRowVersion> emitVersion;

    for (auto it = Storage.SourceIdsByHeartbeat.begin(), end = Storage.SourceIdsByHeartbeat.end(); it != end; ++it) {
        const auto& [version, sourceIds] = *it;
        auto rest = sourceIds.size();

        for (const auto& sourceId : sourceIds) {
            if (Heartbeats.contains(sourceId) && Heartbeats.at(sourceId).Version > version) {
                --rest;
            } else {
                // Early exit: if any source in this bucket hasn't advanced past `version`,
                // the bucket is still active (rest > 0 regardless of iteration order).
                break;
            }
        }

        if (rest) {
            break;
        }

        if (auto next = std::next(it); next != end && next->first < SourceIdsByHeartbeat.begin()->first) {
            emitVersion = next->first;
        } else {
            emitVersion = SourceIdsByHeartbeat.begin()->first;
            break;
        }
    }

    if (emitVersion) {
        if (auto it = Storage.SourceIdsByHeartbeat.find(*emitVersion); it != Storage.SourceIdsByHeartbeat.end()) {
            return GetFromStorage(it);
        } else {
            return GetFromDiff(SourceIdsByHeartbeat.begin());
        }
    }

    return Nothing();
}

TMaybe<THeartbeat> THeartbeatEmitter::GetFromStorage(TSourceIdsByHeartbeat::const_iterator it) const {
    YDB_LOG_ENSURE(!it->second.empty());
    const auto& someSourceId = *it->second.begin();

    YDB_LOG_ENSURE(Storage.InMemorySourceIds.contains(someSourceId));
    return Storage.InMemorySourceIds.at(someSourceId).LastHeartbeat;
}

TMaybe<THeartbeat> THeartbeatEmitter::GetFromDiff(TSourceIdsByHeartbeat::const_iterator it) const {
    YDB_LOG_ENSURE(!it->second.empty());
    const auto& someSourceId = *it->second.begin();

    YDB_LOG_ENSURE(Heartbeats.contains(someSourceId));
    return Heartbeats.at(someSourceId);
}

/// TSchemaChangeEmitter
TSchemaChangeEmitter::TSchemaChangeEmitter(const TSourceIdStorage& storage)
    : Storage(storage)
{
}

void TSchemaChangeEmitter::Process(const TString& sourceId, TSchemaChangeInfo&& schemaChange) {
    auto it = Storage.InMemorySourceIds.find(sourceId);
    if (it != Storage.InMemorySourceIds.end() && it->second.LastSchemaChange) {
        if (schemaChange.Version <= it->second.LastSchemaChange->Version) {
            return;
        }
    }

    if (!Storage.SourceIdsWithSchemaChange.contains(sourceId)) {
        NewSourceIdsWithSchemaChange.insert(sourceId);
    }

    if (SchemaChanges.contains(sourceId)) {
        ForgetSchemaChange(sourceId, SchemaChanges.at(sourceId).Version);
    }

    ApplySchemaChange(sourceId, schemaChange.Version);
    SchemaChanges[sourceId] = std::move(schemaChange);
}

TMaybe<TSchemaChangeInfo> TSchemaChangeEmitter::CanEmit() const {
    if (Storage.ExplicitSourceIds.size() != (Storage.SourceIdsWithSchemaChange.size() + NewSourceIdsWithSchemaChange.size())) {
        // there is no quorum
        return Nothing();
    }

    if (SourceIdsBySchemaChange.empty()) {
        // there is no new schema changes, nothing to emit
        return Nothing();
    }

    if (Storage.SourceIdsBySchemaChange.empty()) {
        // got quorum, memory state
        return GetFromDiff(SourceIdsBySchemaChange.begin());
    }

    if (!NewSourceIdsWithSchemaChange.empty()) {
        // got quorum, mixed state
        auto it = Storage.SourceIdsBySchemaChange.begin();
        while (it != Storage.SourceIdsBySchemaChange.end() && IsAdvancedInBatch(it)) {
            ++it;
        }

        if (it != Storage.SourceIdsBySchemaChange.end() && it->first < SourceIdsBySchemaChange.begin()->first) {
            return GetFromStorage(it);
        } else {
            return GetFromDiff(SourceIdsBySchemaChange.begin());
        }
    }

    TMaybe<TRowVersion> emitVersion;

    for (auto it = Storage.SourceIdsBySchemaChange.begin(), end = Storage.SourceIdsBySchemaChange.end(); it != end; ++it) {
        const auto& [version, sourceIds] = *it;
        auto rest = sourceIds.size();

        for (const auto& sourceId : sourceIds) {
            if (SchemaChanges.contains(sourceId) && SchemaChanges.at(sourceId).Version > version) {
                --rest;
            } else {
                // Early exit: if any source in this bucket hasn't advanced past `version`,
                // the bucket is still active (rest > 0 regardless of iteration order).
                break;
            }
        }

        if (rest) {
            break;
        }

        if (auto next = std::next(it); next != end && next->first < SourceIdsBySchemaChange.begin()->first) {
            emitVersion = next->first;
        } else {
            emitVersion = SourceIdsBySchemaChange.begin()->first;
            break;
        }
    }

    if (emitVersion) {
        if (auto it = Storage.SourceIdsBySchemaChange.find(*emitVersion); it != Storage.SourceIdsBySchemaChange.end()) {
            return GetFromStorage(it);
        } else {
            return GetFromDiff(SourceIdsBySchemaChange.begin());
        }
    }

    return Nothing();
}

TMaybe<TSchemaChangeInfo> TSchemaChangeEmitter::GetFromStorage(TSourceIdsBySchemaChange::const_iterator it) const {
    YDB_LOG_ENSURE(!it->second.empty());
    const auto& someSourceId = *it->second.begin();

    YDB_LOG_ENSURE(Storage.InMemorySourceIds.contains(someSourceId));
    return Storage.InMemorySourceIds.at(someSourceId).LastSchemaChange;
}

TMaybe<TSchemaChangeInfo> TSchemaChangeEmitter::GetFromDiff(TSourceIdsBySchemaChange::const_iterator it) const {
    YDB_LOG_ENSURE(!it->second.empty());
    const auto& someSourceId = *it->second.begin();

    YDB_LOG_ENSURE(SchemaChanges.contains(someSourceId));
    return SchemaChanges.at(someSourceId);
}

bool TSchemaChangeEmitter::IsAdvancedInBatch(TSourceIdsBySchemaChange::const_iterator it) const {
    const auto& [version, sourceIds] = *it;
    for (const auto& sourceId : sourceIds) {
        if (!SchemaChanges.contains(sourceId) || SchemaChanges.at(sourceId).Version <= version) {
            return false;
        }
    }

    return true;
}

}
