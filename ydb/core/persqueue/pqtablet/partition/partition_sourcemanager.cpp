#include "partition.h"

#include <ydb/core/base/tablet_pipe.h>

namespace NKikimr::NPQ {

//
// TPartitionSourceManager
//

TPartitionSourceManager::TPartitionSourceManager(TPartition& partition)
    : Partition(partition) {
}


const TPartitionSourceManager::TSourceInfo TPartitionSourceManager::Get(const TString& sourceId) const {
    auto& knownSourceIds = GetSourceIdStorage().GetInMemorySourceIds();
    auto itk = knownSourceIds.find(sourceId);
    if (itk != knownSourceIds.end()) {
        return TSourceInfo(itk->second, Partition.LastEmittedSchemaChange);
    }

    return TSourceInfo{};
}


TPartitionSourceManager::TModificationBatch TPartitionSourceManager::CreateModificationBatch(const TActorContext& ctx) {
    const auto format = AppData(ctx)->PQConfig.GetEnableProtoSourceIdInfo()
        ? ESourceIdFormat::Proto
        : ESourceIdFormat::Raw;
    return TModificationBatch(*this, format);
}

const TPartitionSourceManager::TPartitionNode* TPartitionSourceManager::GetPartitionNode() const {
    return Partition.PartitionGraph.GetPartition(Partition.Partition.OriginalPartitionId);
}

TSourceIdStorage& TPartitionSourceManager::GetSourceIdStorage() const {
    return Partition.SourceIdStorage;
}

bool TPartitionSourceManager::HasParents() const {
    auto node = GetPartitionNode();
    return node && !node->DirectParents.empty();
}


//
// TPartitionSourceManager::TModificationBatch
//

TPartitionSourceManager::TModificationBatch::TModificationBatch(TPartitionSourceManager& manager, ESourceIdFormat format)
    : Manager(manager)
    , Node(Manager.GetPartitionNode())
    , SourceIdWriter(format)
    , HeartbeatEmitter(Manager.Partition.SourceIdStorage) {
}

TPartitionSourceManager::TModificationBatch::~TModificationBatch() {
}

TMaybe<THeartbeat> TPartitionSourceManager::TModificationBatch::CanEmitHeartbeat() const {
    return HeartbeatEmitter.CanEmit();
}

TMaybe<TSchemaChangeInfo> TPartitionSourceManager::TModificationBatch::CanEmitSchemaChange() const {
    const auto& storage = Manager.Partition.SourceIdStorage;
    const auto& lastEmitted = Manager.Partition.LastEmittedSchemaChange;
    if (!SchemaChangeQuorumChanged && storage.GetSchemaChangeQuorumVersion() <= lastEmitted) {
        return Nothing();
    }
    return storage.GetSchemaChangeToEmit(SourceIdWriter, lastEmitted);
}

TPartitionSourceManager::TSourceManager TPartitionSourceManager::TModificationBatch::GetSource(const TString& id) {
    return TPartitionSourceManager::TSourceManager(*this, id);
}

void TPartitionSourceManager::TModificationBatch::Cancel() {
    SchemaChangeQuorumChanged = false;
    SourceIdWriter.Clear();
}

bool TPartitionSourceManager::TModificationBatch::HasModifications() const {
    return !SourceIdWriter.GetSourceIdsToWrite().empty()
        || !SourceIdWriter.GetSourceIdsToDelete().empty();
}

void TPartitionSourceManager::TModificationBatch::FillRequest(TEvKeyValue::TEvRequest* request) {
    SourceIdWriter.FillRequest(request, Manager.Partition.Partition);
}

void TPartitionSourceManager::TModificationBatch::DeregisterSourceId(const TString& sourceId) {
    SchemaChangeQuorumChanged = true;
    SourceIdWriter.DeregisterSourceId(sourceId);
}

TPartitionSourceManager& TPartitionSourceManager::TModificationBatch::GetManager() const {
    return Manager;
}


//
// TPartitionSourceManager::TSourceManager
//

TPartitionSourceManager::TSourceManager::TSourceManager(TModificationBatch& batch, const TString& id)
    : Batch(batch)
    , SourceId(id)
    , InMemory(MemoryStorage().find(id))
    , InWriter(WriteStorage().find(id))
{
    if (const auto* source = CurrentSource()) {
        Info = TSourceInfo(*source, Batch.Manager.Partition.LastEmittedSchemaChange);
    }
}

const TSourceIdInfo* TPartitionSourceManager::TSourceManager::CurrentSource() const {
    if (InWriter != WriteStorage().end()) {
        return &InWriter->second;
    }
    return InMemory != MemoryStorage().end() ? &InMemory->second : nullptr;
}

std::optional<ui64> TPartitionSourceManager::TSourceManager::SeqNo() const {
    return Info.State == TSourceIdInfo::EState::Unknown ? std::nullopt : std::optional(Info.SeqNo);
}

std::optional<TMaybe<i16>> TPartitionSourceManager::TSourceManager::ProducerEpoch() const {
    return Info.State == TSourceIdInfo::EState::Unknown ? std::nullopt : std::optional(Info.ProducerEpoch);
}

bool TPartitionSourceManager::TSourceManager::Explicit() const {
    return Info.Explicit;
}

std::optional<ui64> TPartitionSourceManager::TSourceManager::CommittedSeqNo() const {
    return InMemory == MemoryStorage().end() ? std::nullopt : std::optional(InMemory->second.GetCommittedSeqNo(Batch.Manager.Partition.LastEmittedSchemaChange));
}

std::optional<ui64> TPartitionSourceManager::TSourceManager::UpdatedSeqNo() const {
    return InWriter == WriteStorage().end() ? std::nullopt : std::optional(InWriter->second.GetCommittedSeqNo(Batch.Manager.Partition.LastEmittedSchemaChange));
}

void TPartitionSourceManager::TSourceManager::Update(ui64 seqNo, ui64 offset, TInstant timestamp, TMaybe<i16> producerEpoch) {
    if (const auto* source = CurrentSource()) {
        Batch.SourceIdWriter.RegisterSourceId(SourceId, source->Updated(seqNo, offset, timestamp, producerEpoch));
    } else {
        Batch.SourceIdWriter.RegisterSourceId(SourceId, seqNo, offset, timestamp, producerEpoch);
    }
}

void TPartitionSourceManager::TSourceManager::Update(THeartbeat&& heartbeat) {
    Batch.HeartbeatEmitter.Process(SourceId, std::move(heartbeat));
}

void TPartitionSourceManager::TSourceManager::Update(TSchemaChangeInfo&& schemaChange) {
    const auto* source = CurrentSource();
    Y_DEBUG_ABORT_UNLESS(source && source->Explicit);

    const auto& lastEmitted = Batch.Manager.Partition.LastEmittedSchemaChange;
    Batch.RegisterSourceId(SourceId, source->Updated(std::move(schemaChange), lastEmitted));
}


const TSourceIdMap& TPartitionSourceManager::TSourceManager::MemoryStorage() const {
    return Batch.GetManager().GetSourceIdStorage().GetInMemorySourceIds();
}

const TSourceIdMap& TPartitionSourceManager::TSourceManager::WriteStorage() const {
    return Batch.SourceIdWriter.GetSourceIdsToWrite();
}


//
// TSourceInfo
//

TPartitionSourceManager::TSourceInfo::TSourceInfo(TSourceIdInfo::EState state)
    : State(state) {
}

TPartitionSourceManager::TSourceInfo::TSourceInfo(const TSourceIdInfo& source, const TRowVersion& lastEmitted)
    : State(source.State)
    , SeqNo(source.GetCommittedSeqNo(lastEmitted))
    , MinSeqNo(source.MinSeqNo)
    , Offset(source.Offset)
    , Explicit(source.Explicit)
    , WriteTimestamp(source.WriteTimestamp)
    , ProducerEpoch(source.ProducerEpoch)
{
}

} // namespace NKikimr::NPQ
