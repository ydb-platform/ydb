#include "autopartitioning_manager.h"
#include "message_id_deduplicator.h"
#include "offload_actor.h"
#include "partition.h"
#include "partition_compactification.h"
#include "partition_util.h"
#include <ydb/core/persqueue/common/percentiles.h>
#include <ydb/core/persqueue/pqtablet/common/logging.h>
#include <ydb/core/persqueue/pqtablet/common/constants.h>
#include <ydb/core/persqueue/public/write_sessions_quoter/quoter.h>
#include <ydb/core/protos/pqdata_mlp.pb.h>

#include <memory>

#define PQ_INIT_ENSURE(condition) AFL_ENSURE(condition)("tablet_id", Partition()->TabletId)("partition_id", Partition()->Partition)

namespace NKikimr::NPQ {

static const ui32 LEVEL0 = 32;
static const TString WRITE_QUOTA_ROOT_PATH = "write-quota";

bool DiskIsFull(TEvKeyValue::TEvResponse::TPtr& ev);
void RequestInfoRange(const TActorContext& ctx, const TActorId& dst, const TPartitionId& partition, const TString& key);
void RequestDataRange(const TActorContext& ctx, const TActorId& dst, const TPartitionId& partition, const TString& key);
void RequestDeduplicatorRange(const TActorContext& ctx, const TActorId& dst, const TPartitionId& partition, const TString& key);
[[nodiscard]] bool ValidateResponse(const TInitializerStep& step, TEvKeyValue::TEvResponse::TPtr& ev);

//
// TInitializer
//

TInitializer::TInitializer(TPartition* partition)
    : Partition(partition)
    , InProgress(false)
{
    Steps.push_back(MakeHolder<TInitConfigStep>(this));
    Steps.push_back(MakeHolder<TInitInternalFieldsStep>(this));
    Steps.push_back(MakeHolder<TInitDiskStatusStep>(this));
    Steps.push_back(MakeHolder<TInitMetaStep>(this));
    Steps.push_back(MakeHolder<TInitInfoRangeStep>(this));
    Steps.push_back(MakeHolder<TInitDataRangeStep>(this));
    Steps.push_back(MakeHolder<TInitDataStep>(this));
    Steps.push_back(MakeHolder<TInitEndWriteTimestampStep>(this));
    Steps.push_back(MakeHolder<TInitMessageDeduplicatorStep>(this));
    Steps.push_back(MakeHolder<TDeleteKeysStep>(this));
    Steps.push_back(MakeHolder<TInitFieldsStep>(this));
    Steps.push_back(MakeHolder<TNotifyWriteSessionsQuoterStep>(this));

    CurrentStep = Steps.begin();
}

void TInitializer::Execute(const TActorContext& ctx) {
    AFL_ENSURE(!InProgress)("description", "Initialization already in progress");
    InProgress = true;
    DoNext(ctx);
}

bool TInitializer::Handle(STFUNC_SIG) {
    AFL_ENSURE(InProgress)("description", "Initialization is not started");
    return CurrentStep->Get()->Handle(ev);
}

void TInitializer::Next(const TActorContext& ctx) {
    ++CurrentStep;
    DoNext(ctx);
}

void TInitializer::Done(const TActorContext& ctx) {
    LOG_D("Initializing completed");
    InProgress = false;
    Partition->InitComplete(ctx);
}

void TInitializer::DoNext(const TActorContext& ctx) {
    if (CurrentStep == Steps.end()) {
        Done(ctx);
        return;
    }

    if (Partition->NewPartition) {
        while(CurrentStep->Get()->SkipNewPartition) {
            if (++CurrentStep == Steps.end()) {
                Done(ctx);
                return;
            }
        }
    }

    LOG_D("Start initializing step",
        {"currentStepGetName", CurrentStep->Get()->Name});
    CurrentStep->Get()->Execute(ctx);
}

TStructuredMessage TInitializer::LogPrefix() const {
    return YDB_LOG_CREATE_MESSAGE(
        {"className", "Initializer"},
        {"topic", Partition->TopicName()},
        {"partition", Partition->Partition.ToString()});
}


//
// TInitializerStep
//

TInitializerStep::TInitializerStep(TInitializer* initializer, TString name, bool skipNewPartition)
    : Name(name)
    , SkipNewPartition(skipNewPartition)
    , Initializer(initializer) {
}

void TInitializerStep::Done(const TActorContext& ctx) {
    Initializer->Next(ctx);
}

void TInitializerStep::RestartTablet(const std::string_view message) const {
    if (NActors::TlsActivationContext) {
        LOG_E("Restarting tablet",
            {"partitionTabletId", Partition()->TabletId},
            {"message", message});
    }
    Partition()->RestartTablet();
}

bool TInitializerStep::Handle(STFUNC_SIG) {
    Y_UNUSED(ev);

    return false;
}

TPartition* TInitializerStep::Partition() const {
    return Initializer->Partition;
}

const TPartitionId& TInitializerStep::PartitionId() const {
    return Initializer->Partition->Partition;
}

const TString& TInitializerStep::TopicName() const {
    return Partition()->TopicName();
}

TInitializionContext& TInitializerStep::GetContext() {
    return Initializer->Ctx;
}

TStructuredMessage TInitializerStep::LogPrefix() const {
    return YDB_LOG_CREATE_MESSAGE(
        {"className", Name},
        {"topic", Partition()->TopicName()},
        {"partition", PartitionId().ToString()});
}



//
// TBaseKVStep
//

TBaseKVStep::TBaseKVStep(TInitializer* initializer, TString name, bool skipNewPartition)
    : TInitializerStep(initializer, name, skipNewPartition) {
}

bool TBaseKVStep::Handle(STFUNC_SIG) {
    switch(ev->GetTypeRewrite())
    {
        HFuncCtx(TEvKeyValue::TEvResponse, Handle, TActivationContext::AsActorContext());
        default:
            return false;
    }
    return true;
}


//
// TInitConfigStep
//

TInitConfigStep::TInitConfigStep(TInitializer* initializer)
    : TBaseKVStep(initializer, "TInitConfigStep", false) {
}

void TInitConfigStep::Execute(const TActorContext& ctx) {
    auto event = MakeHolder<TEvKeyValue::TEvRequest>();
    auto read = event->Record.AddCmdRead();
    read->SetKey(Partition()->GetKeyConfig());

    ctx.Send(Partition()->TabletActorId, event.Release());
}

void TInitConfigStep::Handle(TEvKeyValue::TEvResponse::TPtr& ev, const TActorContext& ctx) {
    if (!ValidateResponse(*this, ev)) {
        return;
    }

    auto& res = ev->Get()->Record;
    PQ_INIT_ENSURE(res.ReadResultSize() == 1);

    auto& response = res.GetReadResult(0);

    switch (response.GetStatus()) {
    case NKikimrProto::OK:
        PQ_INIT_ENSURE(Partition()->Config.ParseFromString(response.GetValue()));

        Migrate(Partition()->Config);

        if (Partition()->Config.GetVersion() < Partition()->TabletConfig.GetVersion()) {
            auto event = MakeHolder<TEvPQ::TEvChangePartitionConfig>(Partition()->TopicConverter,
                                                                     Partition()->TabletConfig);
            Partition()->PushFrontDistrTx(event.Release());
        }
        break;

    case NKikimrProto::NODATA:
        Partition()->Config = Partition()->TabletConfig;
        break;

    default:
<<<<<<< HEAD
        AFL_ENSURE(false)("status", response.GetStatus());
=======
        RestartTablet(TStringBuilder() << "read config failed. status: " << response.GetStatus()
            << " message: " << response.GetMessage());
        return;
>>>>>>> c7b8e0fce8c (Restart PQ partition tablet on KV init read errors (#64818))
    };

    // There should be no consumers in the configuration of the background partition. When creating a partition,
    // the PQ tablet specifically removes all consumer settings from the config.
    PQ_INIT_ENSURE(!Partition()->IsSupportive() ||
                   (Partition()->Config.GetConsumers().empty() && Partition()->TabletConfig.GetConsumers().empty()));

    Partition()->PartitionConfig = GetPartitionConfig(Partition()->Config, Partition()->Partition.OriginalPartitionId);
    Partition()->PartitionGraph = MakePartitionGraph(Partition()->Config);

    Done(ctx);
}


//
// TInitInternalFieldsStep
//
TInitInternalFieldsStep::TInitInternalFieldsStep(TInitializer* initializer)
    : TInitializerStep(initializer, "TInitInternalFieldsStep", false) {
}

void TInitInternalFieldsStep::Execute(const TActorContext &ctx) {
    Partition()->Initialize(ctx);

    Done(ctx);
}


//
// InitDiskStatusStep
//

TInitDiskStatusStep::TInitDiskStatusStep(TInitializer* initializer)
    : TBaseKVStep(initializer, "TInitDiskStatusStep", true) {
}

void TInitDiskStatusStep::Execute(const TActorContext& ctx) {
    THolder<TEvKeyValue::TEvRequest> request(new TEvKeyValue::TEvRequest);

    AddCheckDiskRequest(request.Get(), Partition()->NumChannels);

    ctx.Send(Partition()->TabletActorId, request.Release());
}

void TInitDiskStatusStep::Handle(TEvKeyValue::TEvResponse::TPtr& ev, const TActorContext& ctx) {
    if (!ValidateResponse(*this, ev)) {
        return;
    }

    auto& response = ev->Get()->Record;
    PQ_INIT_ENSURE(response.GetStatusResultSize());

    Partition()->DiskIsFull = DiskIsFull(ev);
    if (Partition()->DiskIsFull) {
        Partition()->LogAndCollectError(NKikimrServices::PERSQUEUE, "disk is full", ctx);
    }

    Done(ctx);
}


//
// TInitMetaStep
//

TInitMetaStep::TInitMetaStep(TInitializer* initializer)
    : TBaseKVStep(initializer, "TInitMetaStep", true) {
}

void TInitMetaStep::Execute(const TActorContext& ctx) {
    auto addKey = [](NKikimrClient::TKeyValueRequest& request, TKeyPrefix::EType type, const TPartitionId& partition) {
        auto read = request.AddCmdRead();
        TKeyPrefix key{type, partition};
        read->SetKey(key.Data(), key.Size());
    };

    THolder<TEvKeyValue::TEvRequest> request(new TEvKeyValue::TEvRequest);

    addKey(request->Record, TKeyPrefix::TypeMeta, PartitionId());
    addKey(request->Record, TKeyPrefix::TypeTxMeta, PartitionId());

    ctx.Send(Partition()->TabletActorId, request.Release());
}

void TInitMetaStep::Handle(TEvKeyValue::TEvResponse::TPtr &ev, const TActorContext &ctx) {
    if (!ValidateResponse(*this, ev)) {
        return;
    }

    auto& response = ev->Get()->Record;
    PQ_INIT_ENSURE(response.ReadResultSize() == 2);
    if (!LoadMeta(response)) {
        return;
    }
    Done(ctx);
}

bool TInitMetaStep::LoadMeta(const NKikimrClient::TResponse& kvResponse) {
    auto handleReadResult = [&](const NKikimrClient::TKeyValueResponse::TReadResult& response, auto&& action) {
        switch (response.GetStatus()) {
        case NKikimrProto::OK:
            action(response);
            return true;
        case NKikimrProto::NODATA:
            return true;
        default:
<<<<<<< HEAD
            AFL_ENSURE(false)("status", response.GetStatus());
=======
            RestartTablet(TStringBuilder() << "read meta failed. status: " << response.GetStatus()
                << " message: " << response.GetMessage());
            return false;
>>>>>>> c7b8e0fce8c (Restart PQ partition tablet on KV init read errors (#64818))
        };
    };

    auto loadMeta = [&](const NKikimrClient::TKeyValueResponse::TReadResult& response) {
        NKikimrPQ::TPartitionMeta meta;
        bool res = meta.ParseFromString(response.GetValue());
        PQ_INIT_ENSURE(res);

        Partition()->BlobEncoder.StartOffset = meta.GetStartOffset();
        Partition()->BlobEncoder.EndOffset = meta.GetEndOffset();
        Partition()->BlobEncoder.MirroredOffset = meta.GetMirroredOffset();
        Partition()->BlobEncoder.FirstUncompactedOffset = meta.GetFirstUncompactedOffset();

        if (meta.HasStartOffset()) {
            Partition()->CompactionBlobEncoder.StartOffset = meta.GetStartOffset();
        }
        if (meta.HasEndOffset()) {
            Partition()->CompactionBlobEncoder.EndOffset = meta.GetEndOffset();
            Partition()->CompactionBlobEncoder.Head.Offset = meta.GetEndOffset();
        }

        if (Partition()->BlobEncoder.StartOffset == Partition()->BlobEncoder.EndOffset) {
           Partition()->BlobEncoder.NewHead.Offset = Partition()->BlobEncoder.Head.Offset = Partition()->BlobEncoder.EndOffset;
        }

        if (meta.HasStartOffset()) {
            GetContext().StartOffset = meta.GetStartOffset();
        }
        if (meta.HasEndOffset()) {
            GetContext().EndOffset = meta.GetEndOffset();
        }

        Partition()->SubDomainOutOfSpace = meta.GetSubDomainOutOfSpace();
        Partition()->EndWriteTimestamp = TInstant::MilliSeconds(meta.GetEndWriteTimestamp());
        Partition()->PendingWriteTimestamp = Partition()->EndWriteTimestamp;
        Partition()->MessageIdDeduplicator.NextMessageIdDeduplicatorWAL = meta.GetNextMessageIdDeduplicatorWAL();
        if (Partition()->IsSupportive()) {
            const auto& counterData = meta.GetCounterData();
            Partition()->BytesWrittenGrpc.SetSavedValue(counterData.GetBytesWrittenGrpc());
            Partition()->BytesWrittenTotal.SetSavedValue(counterData.GetBytesWrittenTotal());
            Partition()->BytesWrittenUncompressed.SetSavedValue(counterData.GetBytesWrittenUncompressed());
            Partition()->MsgsWrittenGrpc.SetSavedValue(counterData.GetMessagesWrittenGrpc());
            Partition()->MsgsWrittenTotal.SetSavedValue(counterData.GetMessagesWrittenTotal());

            Partition()->MessageSize.SetValues(counterData.GetMessagesSizes());
        }
    };
    if (!handleReadResult(kvResponse.GetReadResult(0), loadMeta)) {
        return false;
    }

    auto loadTxMeta = [this](const NKikimrClient::TKeyValueResponse::TReadResult& response) {
        NKikimrPQ::TPartitionTxMeta meta;
        bool res = meta.ParseFromString(response.GetValue());
        PQ_INIT_ENSURE(res);

        if (meta.HasPlanStep()) {
            Partition()->PlanStep = meta.GetPlanStep();
        }
        if (meta.HasTxId()) {
            Partition()->TxId = meta.GetTxId();
        }
    };
    return handleReadResult(kvResponse.GetReadResult(1), loadTxMeta);
}


//
// TInitInfoRangeStep
//

TInitInfoRangeStep::TInitInfoRangeStep(TInitializer* initializer)
    : TBaseKVStep(initializer, "TInitInfoRangeStep", true) {
}

void TInitInfoRangeStep::Execute(const TActorContext &ctx) {
    RequestInfoRange(ctx, Partition()->TabletActorId, PartitionId(), "");
}

void TInitInfoRangeStep::Handle(TEvKeyValue::TEvResponse::TPtr &ev, const TActorContext &ctx) {
    if (!ValidateResponse(*this, ev)) {
        return;
    }

    auto& response = ev->Get()->Record;
    PQ_INIT_ENSURE(response.ReadRangeResultSize() == 1);

    auto& range = response.GetReadRangeResult(0);
    auto now = ctx.Now();

    PQ_INIT_ENSURE(response.ReadRangeResultSize() == 1);
    //megaqc check here all results
    PQ_INIT_ENSURE(range.HasStatus());
    const TString *key = nullptr;
    switch (range.GetStatus()) {
        case NKikimrProto::OK:
        case NKikimrProto::OVERRUN: {
            auto& sourceIdStorage = Partition()->SourceIdStorage;
            auto& usersInfoStorage = Partition()->UsersInfoStorage;
            const bool isSupportive = Partition()->IsSupportive();

            for (ui32 i = 0; i < range.PairSize(); ++i) {
                const auto& pair = range.GetPair(i);
                PQ_INIT_ENSURE(pair.HasStatus());

<<<<<<< HEAD
                AFL_ENSURE(pair.GetStatus() == NKikimrProto::OK)
                    ("status", pair.GetStatus())
                    ("key", pair.GetKey());
=======
                if (pair.GetStatus() != NKikimrProto::OK) {
                    RestartTablet(TStringBuilder() << "read info range pair failed. status: " << pair.GetStatus()
                        << " key: " << pair.GetKey());
                    return;
                }
>>>>>>> c7b8e0fce8c (Restart PQ partition tablet on KV init read errors (#64818))

                PQ_INIT_ENSURE(pair.HasKey());
                PQ_INIT_ENSURE(pair.HasValue());

                key = &pair.GetKey();
                const auto type = (*key)[TKeyPrefix::MarkPosition()];
                if (type == TKeyPrefix::MarkSourceId) {
                    sourceIdStorage.LoadSourceIdInfo(*key, pair.GetValue(), now);
                } else if (type == TKeyPrefix::MarkProtoSourceId) {
                    sourceIdStorage.LoadSourceIdInfo(*key, pair.GetValue(), now);
                } else if ((type == TKeyPrefix::MarkUser) && !isSupportive) {
                    usersInfoStorage->Parse(*key, pair.GetValue(), ctx);
                } else if ((type == TKeyPrefix::MarkUserDeprecated) && !isSupportive) {
                    usersInfoStorage->ParseDeprecated(*key, pair.GetValue(), ctx);
                }
            }
            //make next step
            if (range.GetStatus() == NKikimrProto::OVERRUN) {
                PQ_INIT_ENSURE(key);
                RequestInfoRange(ctx, Partition()->TabletActorId, PartitionId(), *key);
            } else {
                PostProcessing(ctx);
            }
            break;
        }
        case NKikimrProto::NODATA:
            PostProcessing(ctx);
            break;
        default:
<<<<<<< HEAD
            AFL_ENSURE(false)("status", range.GetStatus());
=======
            RestartTablet(TStringBuilder() << "read info range failed. status: " << range.GetStatus());
            return;
>>>>>>> c7b8e0fce8c (Restart PQ partition tablet on KV init read errors (#64818))
    };
}

void TInitInfoRangeStep::PostProcessing(const TActorContext& ctx) {
    auto& sourceIdStorage = Partition()->SourceIdStorage;
    sourceIdStorage.AdvanceSeqNoToReleasedSchemaChanges(sourceIdStorage.GetCommittedSchemaChangeVersion());
    Done(ctx);
}


//
// TInitDataRangeStep
//

TInitDataRangeStep::TInitDataRangeStep(TInitializer* initializer)
    : TBaseKVStep(initializer, "TInitDataRangeStep", true) {
}

void TInitDataRangeStep::Execute(const TActorContext &ctx) {
    Ranges.clear();
    RequestDataRange(ctx, Partition()->TabletActorId, PartitionId(), "");
}

void TInitDataRangeStep::Handle(TEvKeyValue::TEvResponse::TPtr &ev, const TActorContext &ctx) {
    if (!ValidateResponse(*this, ev)) {
        return;
    }

    auto& response = ev->Get()->Record;
    PQ_INIT_ENSURE(response.ReadRangeResultSize() == 1);

    auto& range = response.GetReadRangeResult(0);

    PQ_INIT_ENSURE(range.HasStatus());
    switch(range.GetStatus()) {
        case NKikimrProto::OK:
        case NKikimrProto::OVERRUN:
            Ranges.push_back(range);

            if (range.GetStatus() == NKikimrProto::OVERRUN) { //request rest of range
                PQ_INIT_ENSURE(range.PairSize());
                RequestDataRange(ctx, Partition()->TabletActorId, PartitionId(), range.GetPair(range.PairSize() - 1).GetKey());
                return;
            }

            if (!FillBlobsMetaData(ctx)) {
                return;
            }
            FormHeadAndProceed();
            Done(ctx);
            break;

        case NKikimrProto::NODATA:
            // Meta offsets were loaded earlier; without FormHeadAndProceed they stay
            // as Start < End with empty containers and break GetWriteTimeEstimate.
            NormalizeOffsetsForEmptyData();
            Done(ctx);
            break;
        default:
<<<<<<< HEAD
            AFL_ENSURE(false)("status", range.GetStatus());
=======
            RestartTablet(TStringBuilder() << "read data range failed. status: " << range.GetStatus());
            return;
>>>>>>> c7b8e0fce8c (Restart PQ partition tablet on KV init read errors (#64818))
    };
}

THashSet<TString> FilterBlobsMetaData(const TVector<NKikimrClient::TKeyValueResponse::TReadRangeResult>& ranges,
                                      const TPartitionId& partitionId)
{
    TVector<TString> keys;

    for (const auto& range : ranges) {
        for (ui32 i = 0; i < range.PairSize(); ++i) {
            const auto& pair = range.GetPair(i);
<<<<<<< HEAD
            AFL_ENSURE(pair.GetStatus() == NKikimrProto::OK) //this is readrange without keys, only OK could be here
                ("status", pair.GetStatus())
                ("key", pair.GetKey());
=======
>>>>>>> c7b8e0fce8c (Restart PQ partition tablet on KV init read errors (#64818))
            keys.push_back(pair.GetKey());
        }
    }

    auto compare = [](const TString& lhs, const TString& rhs) {
        auto getKeySuffix = [](const TString& v) {
            return (v.back() == TKey::ESuffix::FastWrite) ? TKey::ESuffix::FastWrite : TKey::ESuffix::Head;
        };

        if (getKeySuffix(lhs) == getKeySuffix(rhs)) {
            return lhs < rhs;
        }

        return getKeySuffix(lhs) == TKey::ESuffix::Head;
    };
    std::sort(keys.begin(), keys.end(), compare);

    for (size_t i = 0; i < keys.size(); ++i) {
        if (NActors::TlsActivationContext) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Dump key[index]",
                {LogPrefix()},
                {"index", i},
                {"value", keys[i]});
        }
    }

    TVector<TString> filtered;
    TKey lastKey;

    for (auto& k : keys) {
        if (filtered.empty()) {
            if (NActors::TlsActivationContext) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Add key",
                    {LogPrefix()},
                    {"k", k});
            }
            filtered.push_back(std::move(k));
            lastKey = TKey::FromString(filtered.back(), partitionId);
        } else {
            auto candidate = TKey::FromString(k, partitionId);

            if (lastKey.GetOffset() == candidate.GetOffset()) {
                if (lastKey.GetPartNo() == candidate.GetPartNo()) {
                    if (lastKey.GetCount() < candidate.GetCount()) {
                        // candidate содержит lastKey
                        if (NActors::TlsActivationContext) {
                            YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Replace key",
                                {LogPrefix()},
                                {"filteredBack", filtered.back()},
                                {"k", k});
                        }
                        filtered.back() = std::move(k);
                        lastKey = candidate;
                    } else if (lastKey.GetCount() == candidate.GetCount()) {
                        if (lastKey.GetInternalPartsCount() < candidate.GetInternalPartsCount()) {
                            // candidate содержит lastKey
                            if (NActors::TlsActivationContext) {
                                YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Replace key",
                                    {LogPrefix()},
                                    {"filteredBack", filtered.back()},
                                    {"k", k});
                            }
                            filtered.back() = std::move(k);
                            lastKey = candidate;
                        } else {
                            // lastKey содержит candidate
                            if (NActors::TlsActivationContext) {
                                YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Ignore key",
                                    {LogPrefix()},
                                    {"k", k});
                            }
                        }
                    } else {
                        // lastKey содержит candidate
                        if (NActors::TlsActivationContext) {
                            YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Ignore key",
                                {LogPrefix()},
                                {"k", k});
                        }
                    }
                } else if (lastKey.GetPartNo() > candidate.GetPartNo()) {
                    // lastKey содержит candidate
                    if (NActors::TlsActivationContext) {
                        YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Ignore key",
                            {LogPrefix()},
                            {"k", k});
                    }
                } else {
                    // candidate после lastKey
                    if (NActors::TlsActivationContext) {
                        YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Add key",
                            {LogPrefix()},
                            {"k", k});
                    }
                    filtered.push_back(std::move(k));
                    lastKey = candidate;
                }
            } else {
                if (const ui64 nextOffset = lastKey.GetOffset() + lastKey.GetCount(); nextOffset > candidate.GetOffset()) {
                    // lastKey содержит candidate
                    if (NActors::TlsActivationContext) {
                        YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Ignore key",
                            {LogPrefix()},
                            {"k", k});
                    }
                } else {
                    // candidate после lastKey или пропуск между lastKey и candidate
                    if (NActors::TlsActivationContext) {
                        YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Add key",
                            {LogPrefix()},
                            {"k", k});
                    }
                    filtered.push_back(std::move(k));
                    lastKey = candidate;
                }
            }
        }
    }

    return {filtered.begin(), filtered.end()};
}

static void CheckKeysTimestampOrder(const std::deque<TDataKey>& keys) {
    if (keys.size() < 2) {
        return;
    }
    ui64 disorderPairCount = 0;
    TString sample;
    auto prev = keys.begin();
    auto curr = std::next(prev);
    while (curr != keys.end()) {
        if (curr->Timestamp < prev->Timestamp) {
            ++disorderPairCount;
            if (sample.empty()) {
                TStringOutput out(sample);
                out << " prev_timestamp=" << prev->Timestamp
                    << " curr_timestamp=" << curr->Timestamp
                    << " prev_key=" << prev->Key.ToString()
                    << " curr_key=" << curr->Key.ToString()
                    << " index=" << std::distance(keys.begin(), curr);
            }
        }
        prev = curr++;
    }
    if (disorderPairCount > 0) {
        YDB_LOG_ERROR_COMP(NKikimrServices::PERSQUEUE, "Data keys have misarranged timestamps;",
            {LogPrefix()},
            {"disorderPairCount", disorderPairCount},
            {"sample", sample});
    }
}

bool TInitDataRangeStep::FillBlobsMetaData(const TActorContext&) {
    auto& endOffset = Partition()->BlobEncoder.EndOffset;
    auto& startOffset = Partition()->BlobEncoder.StartOffset;
    auto& head = Partition()->BlobEncoder.Head;
    auto& dataKeysBody = Partition()->BlobEncoder.DataKeysBody;
    auto& gapOffsets = Partition()->GapOffsets;
    auto& gapSize = Partition()->GapSize;
    auto& bodySize = Partition()->BlobEncoder.BodySize;

    for (const auto& range : Ranges) {
        for (ui32 i = 0; i < range.PairSize(); ++i) {
            const auto& pair = range.GetPair(i);
            if (!pair.HasStatus() || pair.GetStatus() != NKikimrProto::OK) {
                RestartTablet(TStringBuilder() << "read data range pair failed. status: "
                    << (pair.HasStatus() ? pair.GetStatus() : NKikimrProto::UNKNOWN)
                    << " key: " << pair.GetKey());
                return false;
            }
        }
    }

    // If there are multiple keys for a message, then only the key that contains more messages remains.
    //
    // Extra keys will be added to the queue for deletion.
    const auto actualKeys = FilterBlobsMetaData(Ranges, PartitionId());

    for (const auto& range : Ranges) {
        for (ui32 i = 0; i < range.PairSize(); ++i) {
            const auto& pair = range.GetPair(i);
            LOG_D("Check key",
                {"key", pair.GetKey()});
            const auto k = TKey::FromString(pair.GetKey(), PartitionId());
            if (!actualKeys.contains(pair.GetKey())) {
                LOG_D("Unknown key will be deleted",
                    {"key", pair.GetKey()});
                GetContext().DeletedKeys.emplace_back(k.ToString());
                continue;
            }
            if (dataKeysBody.empty()) { //no data - this is first pair of first range
                head.Offset = endOffset = startOffset = k.GetOffset();
                if (k.GetPartNo() > 0) {
                    ++startOffset;
                }
                head.PartNo = 0;
            } else {
                PQ_INIT_ENSURE(endOffset <= k.GetOffset())("endOffset", endOffset)("key", pair.GetKey());
                if (endOffset < k.GetOffset()) {
                    gapOffsets.push_back(std::make_pair(endOffset, k.GetOffset()));
                    gapSize += k.GetOffset() - endOffset;
                }
            }
            PQ_INIT_ENSURE(k.GetCount() + k.GetInternalPartsCount() > 0);
            PQ_INIT_ENSURE(k.GetOffset() >= endOffset);
            endOffset = k.GetOffset() + k.GetCount();
            //at this point EndOffset > StartOffset
            if (!k.HasSuffix() || !k.IsHead()) { //head.Size will be filled after read or head blobs
                bodySize += pair.GetValueSize();
            }

            LOG_D("Got data offset count size so eo",
                {"kOffset", k.GetOffset()},
                {"kCount", k.GetCount()},
                {"valueSize", pair.GetValueSize()},
                {"startOffset", startOffset},
                {"endOffset", endOffset},
                {"key", pair.GetKey()});
            dataKeysBody.emplace_back(k,
                                      pair.GetValueSize(),
                                      TInstant::Seconds(pair.GetCreationUnixTime()),
                                      dataKeysBody.empty() ? 0 : dataKeysBody.back().CumulativeSize + dataKeysBody.back().Size,
                                      Partition()->MakeBlobKeyToken(k.ToString()));
        }
    }
    CheckKeysTimestampOrder(dataKeysBody);

    PQ_INIT_ENSURE(endOffset >= startOffset);
    return true;
}

struct TKeyBoundaries {
    // [0, Head)         -- body
    // [Head, fastWrite) -- Head
    // [FastWrite, inf)  -- FastWrite
    size_t Head = 0;
    size_t FastWrite = 0;
};

TKeyBoundaries SplitBodyHeadAndFastWrite(const std::deque<TDataKey>& keys)
{
    TKeyBoundaries b;

    for (; b.Head < keys.size(); ++b.Head) {
        const auto& e = keys[b.Head];
        if (e.Key.HasSuffix()) {
            // Head or FastWrite
            break;
        }
    }

    for (b.FastWrite = b.Head; b.FastWrite < keys.size(); ++b.FastWrite) {
        const auto& e = keys[b.FastWrite];
        if (!e.Key.IsHead()) {
            break;
        }
    }

    AFL_ENSURE(b.Head <= b.FastWrite)("head", b.Head)("fastWrite", b.FastWrite);

    return b;
}

// Heal meta/keys mismatch on init: KV has no data keys (NODATA or OK with zero pairs),
// but TypeMeta still has StartOffset < EndOffset. That leaves encoders with a non-empty
// offset range and empty key containers — an inconsistent partition state; the next
// GetWriteTimeEstimate (e.g. from InitComplete → ReportCounters) hits PQ_ENSURE (#49507).
//
// Typical cause: compactification deletes blob keys in CompactificationWrite without
// AddMetaKey in the same KV request; meta is updated only later via Persist. A crash
// (or other restart) in between leaves stale meta on disk. Retention/GC can produce
// the same shape. Collapse both encoders to an empty partition at EndOffset (high-water
// mark); this is an in-memory bandage and does not rewrite TypeMeta.
void TInitDataRangeStep::NormalizeOffsetsForEmptyData() {
    auto& fwz = Partition()->BlobEncoder;
    auto& cz = Partition()->CompactionBlobEncoder;

    // Keep EndOffset from meta as the high-water mark for an empty partition.
    const ui64 endOffset = fwz.EndOffset;
    const ui64 startOffset = fwz.StartOffset;

    // Empty topics (Start == End, no keys) are normal and common — keep INFO.
    // WARN when meta claims a non-empty range while keys are gone: partition would stay
    // inconsistent (offset range without blobs) until we collapse to endOffset (#49507).
    if (startOffset < endOffset) {
        LOG_W("No data keys during partition init; normalizing empty partition offsets",
            {"tablet_id", Partition()->TabletId},
            {"metaStartOffset", startOffset},
            {"metaEndOffset", endOffset});
    } else {
        LOG_I("No data keys during partition init; normalizing empty partition offsets",
            {"tablet_id", Partition()->TabletId},
            {"metaStartOffset", startOffset},
            {"metaEndOffset", endOffset});
    }

    fwz.StartOffset = endOffset;
    fwz.Head.Offset = endOffset;
    fwz.Head.PartNo = 0;
    fwz.NewHead.Offset = endOffset;
    fwz.NewHead.PartNo = 0;
    fwz.BodySize = 0;

    cz.StartOffset = endOffset;
    cz.EndOffset = endOffset;
    cz.Head.Offset = endOffset;
    cz.Head.PartNo = 0;
    cz.NewHead.Offset = endOffset;
    cz.NewHead.PartNo = 0;
    cz.BodySize = 0;
}

void TInitDataRangeStep::FormHeadAndProceed() {
    auto& endOffset = Partition()->BlobEncoder.EndOffset;
    auto& startOffset = Partition()->BlobEncoder.StartOffset;
    auto& dataKeysBody = Partition()->BlobEncoder.DataKeysBody;

    auto keys = std::move(dataKeysBody);
    dataKeysBody.clear();

    if (keys.empty()) {
        NormalizeOffsetsForEmptyData();
        return;
    }

    auto& cz = Partition()->CompactionBlobEncoder; // Compaction zone
    auto& fwz = Partition()->BlobEncoder;   // FastWrite zone

    cz.StartOffset = Max<ui64>();
    cz.EndOffset = Min<ui64>();
    cz.BodySize = 0;

    fwz.Head.Offset = endOffset;
    fwz.Head.PartNo = 0;
    fwz.StartOffset = Max<ui64>();
    fwz.EndOffset = Min<ui64>();
    fwz.BodySize = 0;

    auto kb = SplitBodyHeadAndFastWrite(keys);

    // Compaction Body
    for (size_t k = 0; k < kb.Head; ++k) {
        cz.BodySize += keys[k].Size;
        keys[k].CumulativeSize = cz.DataKeysBody.empty() ? 0 : (cz.DataKeysBody.back().CumulativeSize + cz.DataKeysBody.back().Size);
        cz.DataKeysBody.push_back(std::move(keys[k]));

        const auto& bodyKey = cz.DataKeysBody.back().Key;

        cz.Head.Offset = bodyKey.GetOffset() + bodyKey.GetCount();
        cz.Head.PartNo = 0;
    }

    // Compaction Head
    for (size_t k = kb.Head; k < kb.FastWrite; ++k) {
        cz.HeadKeys.push_back(std::move(keys[k]));
    }

    if (!cz.HeadKeys.empty()) {
        const auto& headKey = cz.HeadKeys.front().Key;

        cz.Head.Offset = headKey.GetOffset();
        cz.Head.PartNo = headKey.GetPartNo();

        Partition()->WasTheLastBlobBig = false;
    }

    // FastWrite Body
    for (size_t k = kb.FastWrite; k < keys.size(); ++k) {
        fwz.BodySize += keys[k].Size;
        keys[k].CumulativeSize = fwz.DataKeysBody.empty() ? 0 : (fwz.DataKeysBody.back().CumulativeSize + fwz.DataKeysBody.back().Size);
        fwz.DataKeysBody.push_back(std::move(keys[k]));

        const auto& bodyKey = fwz.DataKeysBody.back().Key;

        fwz.Head.Offset = bodyKey.GetOffset() + bodyKey.GetCount();
        fwz.Head.PartNo = 0;
    }

    auto getStartOffset = [](const TKey& k) {
        return k.GetOffset() + (k.GetPartNo() ? 1 : 0);
    };
    auto getEndOffset = [](const TKey& k) {
        return k.GetOffset() + k.GetCount();
    };

    if (!cz.HeadKeys.empty()) {
        const auto& front = cz.HeadKeys.front();
        const auto& back = cz.HeadKeys.back();

        cz.StartOffset = getStartOffset(front.Key);
        cz.EndOffset = getEndOffset(back.Key);
    }

    if (!cz.DataKeysBody.empty()) {
        const auto& front = cz.DataKeysBody.front();
        const auto& back = cz.DataKeysBody.back();

        cz.StartOffset = Min<ui64>(getStartOffset(front.Key), cz.StartOffset);
        cz.EndOffset = Max<ui64>(getEndOffset(back.Key), cz.EndOffset);
    }

    if (!fwz.DataKeysBody.empty()) {
        const auto& front = fwz.DataKeysBody.front();
        const auto& back = fwz.DataKeysBody.back();

        fwz.StartOffset = getStartOffset(front.Key);
        fwz.EndOffset = getEndOffset(back.Key);
    }

    if (cz.StartOffset > cz.EndOffset) {
        cz.StartOffset = cz.EndOffset = fwz.StartOffset;
    }

    if (fwz.StartOffset > fwz.EndOffset) {
        fwz.StartOffset = fwz.EndOffset = cz.EndOffset;
    }

    if (cz.IsEmpty()) {
        cz.Head.Offset = fwz.StartOffset;
    }

    PQ_INIT_ENSURE((cz.StartOffset <= cz.EndOffset) && (fwz.StartOffset <= fwz.EndOffset) && (cz.EndOffset <= fwz.StartOffset))
        ("cz.StartOffset", cz.StartOffset)("cz.EndOffset", cz.EndOffset)
        ("fwz.StartOffset", fwz.StartOffset)("fwz.EndOffset", fwz.EndOffset);

    PQ_INIT_ENSURE(fwz.HeadKeys.empty() || fwz.Head.Offset == fwz.HeadKeys.front().Key.GetOffset() && fwz.Head.PartNo == fwz.HeadKeys.front().Key.GetPartNo());
    PQ_INIT_ENSURE(fwz.Head.Offset < endOffset || fwz.Head.Offset == endOffset && fwz.HeadKeys.empty());
    PQ_INIT_ENSURE(fwz.Head.Offset >= startOffset || fwz.Head.Offset == startOffset - 1 && fwz.Head.PartNo > 0);
}

//
// TDeleteKeysStep
//

TDeleteKeysStep::TDeleteKeysStep(TInitializer* initializer)
    : TBaseKVStep(initializer, "TDeleteKeysStep", true) {
}

void TDeleteKeysStep::Execute(const TActorContext &ctx) {
    if (GetContext().DeletedKeys.empty()) {
        Done(ctx);
        return;
    }

    auto request = std::make_unique<TEvKeyValue::TEvRequest>();
    for (auto& key : GetContext().DeletedKeys) {
        auto* cmd = request->Record.AddCmdDeleteRange();
        cmd->MutableRange()->SetFrom(key);
        cmd->MutableRange()->SetIncludeFrom(true);
        cmd->MutableRange()->SetTo(std::move(key));
        cmd->MutableRange()->SetIncludeTo(true);
    }
    GetContext().DeletedKeys = {};

    ctx.Send(Partition()->TabletActorId, request.release());
}

void TDeleteKeysStep::Handle(TEvKeyValue::TEvResponse::TPtr &ev, const TActorContext &ctx) {
    if (!ValidateResponse(*this, ev)) {
        return;
    }

    auto& response = ev->Get()->Record;
    for (ui32 i = 0; i < response.DeleteRangeResultSize(); ++i) {
        const auto& result = response.GetDeleteRangeResult(i);
        if (result.GetStatus() != NKikimrProto::OK) {
            RestartTablet(TStringBuilder() << "delete range failed. status: " << result.GetStatus());
            return;
        }
    }

    Done(ctx);
}

//
// TInitMessageDeduplicatorStep
//

TInitMessageDeduplicatorStep::TInitMessageDeduplicatorStep(TInitializer* initializer)
    : TBaseKVStep(initializer, "TInitMessageDeduplicatorStep", true) {
}

void TInitMessageDeduplicatorStep::Execute(const TActorContext &ctx) {
    // Replicated topics can accept client writes while destination replication is disabled.
    if ((MirroringEnabled(Partition()->Config) && !ReplicationEnabled(Partition()->Config))
        || Partition()->Partition.IsSupportivePartition())
    {
        return Done(ctx);
    }
    auto firstKey = MakeDeduplicatorWALKey(Partition()->Partition.OriginalPartitionId, 0);
    RequestDeduplicatorRange(ctx, Partition()->TabletActorId, PartitionId(), firstKey);
}

void TInitMessageDeduplicatorStep::Handle(TEvKeyValue::TEvResponse::TPtr &ev, const TActorContext &ctx) {
    if (!ValidateResponse(*this, ev)) {
        return;
    }

    auto& response = ev->Get()->Record;
    PQ_INIT_ENSURE(response.ReadRangeResultSize() == 1);

    auto* range = response.MutableReadRangeResult(0);

    PQ_INIT_ENSURE(range->HasStatus());
    switch(range->GetStatus()) {
        case NKikimrProto::OK:
        case NKikimrProto::OVERRUN:
            for (auto& w : range->GetPair()) {
                if (!w.HasStatus() || w.GetStatus() != NKikimrProto::OK) {
                    RestartTablet(TStringBuilder() << "read deduplicator range pair failed. status: "
                        << (w.HasStatus() ? w.GetStatus() : NKikimrProto::UNKNOWN)
                        << " key: " << w.GetKey());
                    return;
                }

                NKikimrPQ::TMessageDeduplicationIdWAL wal;
                auto r = wal.ParseFromString(w.GetValue());
                AFL_ENSURE(r)("key", w.key());

                auto a = Partition()->MessageIdDeduplicator.ApplyWAL(TString{w.GetKey()}, std::move(wal));
                AFL_ENSURE(a)("key", w.key());
            }

            if (range->GetStatus() == NKikimrProto::OVERRUN) { //request rest of range
                PQ_INIT_ENSURE(range->PairSize());
                RequestDeduplicatorRange(ctx, Partition()->TabletActorId, PartitionId(), range->GetPair(range->PairSize() - 1).GetKey());
                return;
            }

            [[fallthrough]];
        case NKikimrProto::NODATA:
            Done(ctx);
            break;
        default:
<<<<<<< HEAD
            AFL_ENSURE(false && "bad status")("status", range->GetStatus());
=======
            RestartTablet(TStringBuilder() << "read deduplicator range failed. status: " << range->GetStatus());
            return;
>>>>>>> c7b8e0fce8c (Restart PQ partition tablet on KV init read errors (#64818))
    };
}



//
// TInitDataStep
//

TInitDataStep::TInitDataStep(TInitializer* initializer)
    : TBaseKVStep(initializer, "TInitDataStep", true) {
}

void TInitDataStep::Execute(const TActorContext &ctx) {
    TVector<TString> keys;
    //form head request
    for (const auto& p : Partition()->CompactionBlobEncoder.HeadKeys) {
        keys.emplace_back(p.Key.Data(), p.Key.Size());
    }
    PQ_INIT_ENSURE(keys.size() < Partition()->TotalMaxCount);
    if (keys.empty()) {
        Done(ctx);
        return;
    }

    THolder<TEvKeyValue::TEvRequest> request(new TEvKeyValue::TEvRequest);
    for (auto& key: keys) {
        auto read = request->Record.AddCmdRead();
        read->SetKey(key);
    }
    ctx.Send(Partition()->TabletActorId, request.Release());
}

void TInitDataStep::Handle(TEvKeyValue::TEvResponse::TPtr &ev, const TActorContext &ctx) {
    if (!ValidateResponse(*this, ev)) {
        return;
    }

    auto& response = ev->Get()->Record;
    PQ_INIT_ENSURE(response.ReadResultSize());

    auto& head = Partition()->CompactionBlobEncoder.Head;
    auto& headKeys = Partition()->CompactionBlobEncoder.HeadKeys;
    auto& dataKeysHead = Partition()->CompactionBlobEncoder.DataKeysHead;
    auto& compactLevelBorder = Partition()->CompactLevelBorder;
    auto totalLevels = Partition()->TotalLevels;

    ui32 currentLevel = 0;
    PQ_INIT_ENSURE(headKeys.size() == response.ReadResultSize());
    for (ui32 i = 0; i < response.ReadResultSize(); ++i) {
        auto& read = response.GetReadResult(i);
        PQ_INIT_ENSURE(read.HasStatus());
        switch(read.GetStatus()) {
            case NKikimrProto::OK: {
                const TKey& key = headKeys[i].Key;
                PQ_INIT_ENSURE(key.HasSuffix());

                ui32 size = headKeys[i].Size;
                ui64 offset = key.GetOffset();
                while (currentLevel + 1 < totalLevels && size < compactLevelBorder[currentLevel + 1]) {
                    ++currentLevel;
                }
                PQ_INIT_ENSURE(size < compactLevelBorder[currentLevel])
                    ("l", size)
                    ("r", compactLevelBorder[currentLevel])
                    ("c", currentLevel);

                dataKeysHead[currentLevel].AddKey(key, size);
                PQ_INIT_ENSURE(dataKeysHead[currentLevel].KeysCount() < AppData(ctx)->PQConfig.GetMaxBlobsPerLevel())
                    ("l", dataKeysHead[currentLevel].KeysCount())
                    ("r", AppData(ctx)->PQConfig.GetMaxBlobsPerLevel())
                    ("c", currentLevel);
                PQ_INIT_ENSURE(!dataKeysHead[currentLevel].NeedCompaction())
                    ("c", currentLevel);

                LOG_D("Read res partition offset endOffset key valuesize expected",
                    {"offset", offset},
                    {"partitionBlobEncoderEndOffset", Partition()->BlobEncoder.EndOffset},
                    {"keyOffset", key.GetOffset()},
                    {"count", key.GetCount()},
                    {"valueSize", read.GetValue().size()},
                    {"size", size});

                PQ_INIT_ENSURE(offset + 1 >= Partition()->CompactionBlobEncoder.StartOffset);
                PQ_INIT_ENSURE(offset < Partition()->CompactionBlobEncoder.EndOffset)
                    ("offset", offset)("CompactionBlobEncoder.EndOffset", Partition()->CompactionBlobEncoder.EndOffset);
                PQ_INIT_ENSURE(size == read.GetValue().size())("size", size)("read.GetValue().size()", read.GetValue().size());

                for (TBlobIterator it(key, read.GetValue()); it.IsValid(); it.Next()) {
                    LOG_D("Add batch");
                    head.AddBatch(it.GetBatch());
                }
                head.PackedSize += size;

                break;
                }
            case NKikimrProto::ERROR:
<<<<<<< HEAD
                AFL_ENSURE(false)
                    ("m", read.GetMessage())
                    ("e", response.GetErrorReason());
            default:
                AFL_ENSURE(false)("status", read.GetStatus());
=======
                RestartTablet(TStringBuilder() << "read head blob failed. index: " << i
                    << " message: " << read.GetMessage()
                    << " errorReason: " << response.GetErrorReason());
                return;
            default:
                RestartTablet(TStringBuilder() << "unexpected read head blob status. index: " << i
                    << " status: " << read.GetStatus()
                    << " message: " << read.GetMessage());
                return;
>>>>>>> c7b8e0fce8c (Restart PQ partition tablet on KV init read errors (#64818))
        };
    }

    Partition()->InitFirstCompactionPart();

    Done(ctx);
}

void TPartition::InitFirstCompactionPart()
{
    auto& head = CompactionBlobEncoder.Head;
    head.TrailingOffsetDelta = 0;
    if (CompactionBlobEncoder.HeadKeys.empty()) {
        return;
    }

    TBatch batch = head.GetLastBatch();
    batch.Unpack();
    const auto& lastBlob = batch.Blobs.back();
    head.TrailingOffsetDelta = lastBlob.IsLastPart() ? 0 : lastBlob.LogicalMessageCount;
    FirstCompactionPart = std::make_pair(batch.GetOffset(), lastBlob.GetPartNo());
}


//
// TInitEndWriteTimestampStep
//

TInitEndWriteTimestampStep::TInitEndWriteTimestampStep(TInitializer* initializer)
    : TInitializerStep(initializer, "TInitEndWriteTimestampStep", true) {
}

void TInitEndWriteTimestampStep::Execute(const TActorContext &ctx) {
    if (Partition()->EndWriteTimestamp != TInstant::Zero() ||
        (Partition()->BlobEncoder.IsEmpty() && Partition()->CompactionBlobEncoder.IsEmpty())) {
        LOG_I("Initializing EndWriteTimestamp skipped because already initialized");
        return Done(ctx);
    }

    const TDataKey* lastKey = nullptr;
    if (!Partition()->BlobEncoder.IsEmpty()) {
        lastKey = Partition()->BlobEncoder.GetLastKey();
    } else if (!Partition()->CompactionBlobEncoder.IsEmpty()) {
        lastKey = Partition()->CompactionBlobEncoder.GetLastKey();
    }

    if (lastKey) {
        Partition()->EndWriteTimestamp = lastKey->Timestamp;
        Partition()->PendingWriteTimestamp = Partition()->EndWriteTimestamp;
    }

    LOG_I("Initializing EndWriteTimestamp from keys completed. Value",
        {"partitionEndWriteTimestamp", Partition()->EndWriteTimestamp});

    return Done(ctx);
}

//
// TInitFieldsStep
//

TInitFieldsStep::TInitFieldsStep(TInitializer* initializer)
    : TInitializerStep(initializer, "TInitFieldsStep", false) {
}

void TInitFieldsStep::Execute(const TActorContext &ctx) {
    auto& config = Partition()->Config;

    Partition()->AutopartitioningManager.reset(CreateAutopartitioningManager(config, Partition()->Partition));

    // After DataRange (FormHead / NormalizeOffsetsForEmptyData) offsets are final.
    // Recalculate here so AnyCommits matches runtime GetStartOffset(), not the pre-normalize meta StartOffset.
    for (auto&& [_, userInfo] : Partition()->UsersInfoStorage->GetAll()) {
        userInfo.AnyCommits = userInfo.Offset > (i64)Partition()->GetStartOffset();
    }

    Partition()->CreateCompacter();

    if (Partition()->EndWriteTimestamp != TInstant::Zero()) {
        Partition()->WriteTimestamp = Partition()->EndWriteTimestamp;
    } else {
        Partition()->WriteTimestamp = ctx.Now();
    }

    return Done(ctx);
}

//
// TNotifyWriteSessionsQuoterStep
//

TNotifyWriteSessionsQuoterStep::TNotifyWriteSessionsQuoterStep(TInitializer* initializer)
    : TInitializerStep(initializer, "TNotifyWriteSessionsQuoterStep", false) {
}

void TNotifyWriteSessionsQuoterStep::Execute(const TActorContext& ctx) {
    if (Partition()->IsSupportive()) {
        return Done(ctx);
    }

    auto actorId = MakeWriteSessionsQuoterId();

    Partition()->WriteSessionsQuoterNotified = true;
    ctx.Send(actorId, new TEvWriteSessionsQuoter::TEvNotify(
        Partition()->Config.GetYdbDatabasePath(), TopicName(), PartitionId().OriginalPartitionId, Partition()->TabletGeneration));
    Done(ctx);
}

//
// TPartition
//

void TPartition::Bootstrap(const TActorContext& ctx) {
    Become(&TThis::StateInit);
    Initializer.Execute(ctx);
}

void TPartition::Initialize(const TActorContext& ctx) {
    // SyncWriteTime was removed; mirrored partitions always use source write time
    // and therefore never manage a local write-timestamp estimate.
    ManageWriteTimestampEstimate = MirroringEnabled(Config) ? false : IsLocalDC;

    CreationTime = ctx.Now();
    WriteCycleStartTime = ctx.Now();

    if (!IsSupportive()) {
        ReadQuotaTrackerActor = RegisterWithSameMailbox(CreateReadQuoter(
            AppData(ctx)->PQConfig,
            TopicConverter,
            Config,
            Partition,
            TabletActorId,
            SelfId(),
            TabletId,
            Counters
        ));
    }

    TotalPartitionWriteSpeed = Config.GetPartitionConfig().GetWriteSpeedInBytesPerSecond();
    TotalPartitionWriteSpeedInMessages = Config.GetPartitionConfig().GetWriteSpeedInMessagesPerSecond();
    LastUsedStorageMeterTimestamp = ctx.Now();
    WriteTimestampEstimate = ManageWriteTimestampEstimate ? ctx.Now() : TInstant::Zero();

    CloudId = Config.GetYcCloudId();
    DbId = Config.GetYdbDatabaseId();
    DbPath = Config.GetYdbDatabasePath();
    FolderId = Config.GetYcFolderId();
    MonitoringProjectId = Config.GetMonitoringProjectId();

    UsersInfoStorage.ConstructInPlace(DCId,
                                      TopicConverter,
                                      Partition.InternalPartitionId,
                                      Config,
                                      CloudId,
                                      DbId,
                                      Config.GetYdbDatabasePath(),
                                      IsServerless,
                                      FolderId,
                                      IsSupportive());
    TotalChannelWritesByHead.resize(NumChannels);

    if (!IsSupportive()) {
        if (AppData()->PQConfig.GetTopicsAreFirstClassCitizen()) {
            PartitionCountersLabeled = CreateProtobufTabletLabeledCounters<EPartitionLabeledCounters_descriptor>(
                                                                         EscapeBadChars(TopicName()),
                                                                         Partition.InternalPartitionId,
                                                                         Config.GetYdbDatabasePath());

            PartitionCountersExtended = CreateProtobufTabletLabeledCounters<EPartitionExtendedLabeledCounters_descriptor>(
                                                                                  EscapeBadChars(TopicName()),
                                                                                  Partition.InternalPartitionId,
                                                                                  Config.GetYdbDatabasePath());
        } else {
            PartitionCountersLabeled = CreateProtobufTabletLabeledCounters<EPartitionLabeledCounters_descriptor>(
                                                                        TopicName(),
                                                                        Partition.InternalPartitionId);
            PartitionCountersExtended = CreateProtobufTabletLabeledCounters<EPartitionExtendedLabeledCounters_descriptor>(
                                                                        TopicName(),
                                                                        Partition.InternalPartitionId);
        }
    }

    UsersInfoStorage->Init(TabletActorId, SelfId(), ctx);

    PQ_ENSURE(AppData(ctx)->PQConfig.GetMaxBlobsPerLevel() > 0);
    ui32 border = LEVEL0;
    MaxSizeCheck = 0;
    MaxBlobSize = AppData(ctx)->PQConfig.GetMaxBlobSize();
    BlobEncoder.ClearPartitionedBlob(Partition, MaxBlobSize);
    for (ui32 i = 0; i < TotalLevels; ++i) {
        CompactLevelBorder.push_back(border);
        MaxSizeCheck += border;
        PQ_ENSURE(i + 1 < TotalLevels && border < MaxBlobSize || i + 1 == TotalLevels && border == MaxBlobSize);
        border *= AppData(ctx)->PQConfig.GetMaxBlobsPerLevel();
        border = Min(border, MaxBlobSize);
    }
    TotalMaxCount = AppData(ctx)->PQConfig.GetMaxBlobsPerLevel() * TotalLevels;

    std::reverse(CompactLevelBorder.begin(), CompactLevelBorder.end());

    for (ui32 i = 0; i < TotalLevels; ++i) {
        BlobEncoder.DataKeysHead.emplace_back(CompactLevelBorder[i]);
        CompactionBlobEncoder.DataKeysHead.emplace_back(CompactLevelBorder[i]);
    }

    if (Config.HasOffloadConfig() && !OffloadActor && !IsSupportive()) {
        OffloadActor = Register(CreateOffloadActor(TabletActorId, TabletId, Partition,
            Config.GetYdbDatabasePath(), Config.GetOffloadConfig()));
    }

    LOG_I("Bootstrapping");

    if (AppData(ctx)->Counters) {
        if (AppData()->PQConfig.GetTopicsAreFirstClassCitizen()) {
            SetupStreamCounters(ctx);
        } else {
            SetupTopicCounters(ctx);
        }

        SetupDetailedMetrics();
        UsersInfoStorage->SetupDetailedMetrics(ctx);
    }
}

void TPartition::SetupTopicCounters(const TActorContext& ctx) {
    const bool exportCounters = !Config.HasMetricsLevel() || Config.GetMetricsLevel() != METRICS_LEVEL_DISABLED;
    auto counters = AppData(ctx)->Counters;
    const auto getSubGroup = [&](const TString& service) {
        return exportCounters ? GetServiceCounters(counters, service) : nullptr;
    };
    auto labels = NPersQueue::GetLabels(TopicConverter);
    const TString suffix = IsLocalDC ? "Original" : "Mirrored";

    if (exportCounters) {
        WriteBufferIsFullCounter.SetCounter(
            NPersQueue::GetCounters(counters, "writingTime", TopicConverter),
                {{"host", DCId},
                {"Partition", ToString<ui32>(Partition.InternalPartitionId)}},
                {"sensor", "BufferFullTime" + suffix, true});
    } else {
        WriteBufferIsFullCounter.ResetCounter();
    }

    auto subGroup = getSubGroup("pqproxy|writeTimeLag");
    InputTimeLag = THolder<NKikimr::NPQ::TPercentileCounter>(new NKikimr::NPQ::TPercentileCounter(
        subGroup, labels, {{"sensor", "TimeLags" + suffix}}, "Interval",
        SLOW_LATENCY_MS_INTERVALS, true, true, exportCounters));


    subGroup = getSubGroup("pqproxy|writeInfo");
    {
        std::unique_ptr<TPercentileCounter> percentileCounter(new TPercentileCounter(
            subGroup, labels, {{"sensor", "MessageSize" + suffix}}, "Size",
            SIZE_KB_INTERVALS, true, true, exportCounters));

        MessageSize.Setup(IsSupportive(), std::move(percentileCounter));
    }

    subGroup = getSubGroup("pqproxy|writeSession");
    auto txSuffix = IsSupportive() ? "Uncommitted" : suffix;
    BytesWrittenTotal.Setup(
        IsSupportive(), true,
        NKikimr::NPQ::TMultiCounter(subGroup, labels, {}, {"BytesWritten" + txSuffix}, true, "sensor", true, exportCounters));
    BytesWrittenUncompressed.Setup(
        IsSupportive(), false,
        NKikimr::NPQ::TMultiCounter(subGroup, labels, {}, {"UncompressedBytesWritten" + suffix}, true, "sensor", true, exportCounters));
    BytesWrittenComp = NKikimr::NPQ::TMultiCounter(subGroup, labels, {}, {"CompactedBytesWritten" + suffix}, true, "sensor", true, exportCounters);
    MsgsWrittenTotal.Setup(
        IsSupportive(), true,
        NKikimr::NPQ::TMultiCounter(subGroup, labels, {}, {"MessagesWritten" + txSuffix}, true, "sensor", true, exportCounters));
    if (IsLocalDC) {
        MsgsDiscarded = NKikimr::NPQ::TMultiCounter(subGroup, labels, {}, {"DiscardedMessages"}, true, "sensor", true, exportCounters);
        BytesDiscarded = NKikimr::NPQ::TMultiCounter(subGroup, labels, {}, {"DiscardedBytes"}, true, "sensor", true, exportCounters);
    }

    TVector<NPersQueue::TPQLabelsInfo> aggr = {{{{"Account", TopicConverter->GetAccount()}}, {"total"}}};
    ui32 border = AppData(ctx)->PQConfig.GetWriteLatencyBigMs();
    subGroup = getSubGroup("pqproxy|SLI");
    WriteLatency = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, aggr, "Write", border,
                                                          {100, 200, 500, 1000, 1500, 2000,
                                                           5000, 10'000, 30'000, 99'999'999}, exportCounters, false);
    SLIBigLatency = NKikimr::NPQ::TMultiCounter(subGroup, aggr, {}, {"WriteBigLatency"}, true, "sensor", false, exportCounters);
    WritesTotal = NKikimr::NPQ::TMultiCounter(subGroup, aggr, {}, {"WritesTotal"}, true, "sensor", false, exportCounters);
    if (IsQuotingEnabled()) {
        TopicWriteQuotaWaitCounter = THolder<NKikimr::NPQ::TPercentileCounter>(
            new NKikimr::NPQ::TPercentileCounter(
                getSubGroup("pqproxy|topicWriteQuotaWait"), labels,
                    {{"sensor", "TopicWriteQuotaWait" + suffix}}, "Interval",
                        FAST_LATENCY_MS_INTERVALS, true, true, exportCounters)
        );
    }

    PartitionWriteQuotaWaitCounter = THolder<NKikimr::NPQ::TPercentileCounter>(
        new NKikimr::NPQ::TPercentileCounter(getSubGroup("pqproxy|partitionWriteQuotaWait"),
            labels, {{"sensor", "PartitionWriteQuotaWait" + suffix}}, "Interval",
                FAST_LATENCY_MS_INTERVALS, true, true, exportCounters)
    );
}

void TPartition::SetupStreamCounters(const TActorContext& ctx) {
    const bool exportCounters = !Config.HasMetricsLevel() || Config.GetMetricsLevel() != METRICS_LEVEL_DISABLED;
    auto counters = AppData(ctx)->Counters;
    auto streamCounters = exportCounters ? NPersQueue::GetCountersForTopic(counters, IsServerless) : nullptr;
    auto subgroups = NPersQueue::GetSubgroupsForTopic(TopicConverter, CloudId, DbId, DbPath, FolderId);

/*
    WriteBufferIsFullCounter.SetCounter(
        NPersQueue::GetCountersForTopic(counters, IsServerless),
        {
         {"database", DbPath},
         {"cloud_id", CloudId},
         {"folder_id", FolderId},
         {"database_id", DbId},
         {"topic", TopicConverter->GetFederationPath()},
         {"host", DCId},
         {"partition", ToString<ui32>(Partition)}},
        {"name", "api.grpc.topic.stream_write.buffer_brimmed_milliseconds", true});
*/

    subgroups.push_back({"name", "topic.write.lag_milliseconds"});

    if (IsSupportive()) {
        if (!SupportivePartitionTimeLag) {
            SupportivePartitionTimeLag = MakeHolder<TMultiBucketCounter>(
                TVector<ui64>{100, 200, 500, 1000, 2000, 5000, 10'000, 30'000, 60'000, 180'000, 9'999'999},
                DEFAULT_BUCKET_COUNTER_MULTIPLIER, ctx.Now().MilliSeconds());
        }
    } else {
        InputTimeLag = THolder<NKikimr::NPQ::TPercentileCounter>(new NKikimr::NPQ::TPercentileCounter(
            streamCounters, {},
                        subgroups, "bin",
                        SLOW_LATENCY_INTERVALS, true, true, exportCounters));

    }
    subgroups.back().second = "topic.write.message_size_bytes";
    {
        std::unique_ptr<TPercentileCounter> percentileCounter(new TPercentileCounter(
            streamCounters, {},
            subgroups, "bin",
            SIZE_INTERVALS, true, true, exportCounters));
        MessageSize.Setup(IsSupportive(), std::move(percentileCounter));
    }

    subgroups.pop_back();
    TString bytesSuffix = IsSupportive() ? "uncommitted_bytes" : "bytes";
    TString messagesSuffix = IsSupportive() ? "uncommitted_messages" : "messages";
    BytesWrittenGrpc.Setup(
        IsSupportive(), true,
        NKikimr::NPQ::TMultiCounter(
        streamCounters, {}, subgroups,
                    {"api.grpc.topic.stream_write." + bytesSuffix} , true, "name", true, exportCounters));
    BytesWrittenTotal.Setup(
        IsSupportive(), true,
        NKikimr::NPQ::TMultiCounter(
        streamCounters, {}, subgroups,
                    {"topic.write." + bytesSuffix} , true, "name", true, exportCounters));

    MsgsWrittenGrpc.Setup(
        IsSupportive(), true,
        NKikimr::NPQ::TMultiCounter(
        streamCounters, {}, subgroups,
                    {"api.grpc.topic.stream_write." + messagesSuffix}, true, "name", true, exportCounters));
    MsgsWrittenTotal.Setup(
        IsSupportive(), true,
        NKikimr::NPQ::TMultiCounter(
        streamCounters, {}, subgroups,
                    {"topic.write." + messagesSuffix}, true, "name", true, exportCounters));

    MsgsDiscarded = NKikimr::NPQ::TMultiCounter(
        streamCounters, {}, subgroups,
                    {"topic.write.discarded_messages"}, true, "name", true, exportCounters);
    BytesDiscarded = NKikimr::NPQ::TMultiCounter(
        streamCounters, {}, subgroups,
                    {"topic.write.discarded_bytes"} , true, "name", true, exportCounters);

    BytesWrittenUncompressed.Setup(
        IsSupportive(), false,
        NKikimr::NPQ::TMultiCounter(
        streamCounters, {}, subgroups,
                    {"topic.write.uncompressed_bytes"}, true, "name", true, exportCounters));

    CompactionUnprocessedCount = TMultiCounter{
        streamCounters,
        {},
        subgroups,
        {"topic.partition.blobs.uncompacted_count_max"},
        false,
        "name",
        true,
        exportCounters};
    CompactionUnprocessedBytes = TMultiCounter{
        streamCounters,
        {},
        subgroups,
        {"topic.partition.blobs.uncompacted_bytes_max"},
        false,
        "name",
        true,
        exportCounters};
    CompactionTimeLag = TMultiCounter{
        streamCounters,
        {},
        subgroups,
        {"topic.partition.blobs.compaction_lag_milliseconds_max"},
        false, // not deriv
        "name",
        true, // expiring
        exportCounters
    };

    // KeyCompactionReadCyclesTotal = TMultiCounter{
    //     NPersQueue::GetCountersForTopic(counters, IsServerless),
    //     {},
    //     subgroups,
    //     {"topic.key_compaction.read_cycles_complete_total"},
    //     true, // deriv
    //     "name",
    //     true // expiring
    // };

    // KeyCompactionWriteCyclesTotal = TMultiCounter{
    //     NPersQueue::GetCountersForTopic(counters, IsServerless),
    //     {},
    //     subgroups,
    //     {"topic.key_compaction.write_cycles_complete_total"},
    //     true, // deriv
    //     "name",
    //     true // expiring
    // };

    TVector<NPersQueue::TPQLabelsInfo> aggr = {{{{"Account", TopicConverter->GetAccount()}}, {"total"}}};
    ui32 border = AppData(ctx)->PQConfig.GetWriteLatencyBigMs();
    auto subGroup = exportCounters ? GetServiceCounters(counters, "pqproxy|SLI") : nullptr;
    WriteLatency = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, aggr, "Write", border,
                                                          {100, 200, 500, 1000, 1500, 2000,
                                                           5000, 10'000, 30'000, 99'999'999}, exportCounters, false);
    SLIBigLatency = NKikimr::NPQ::TMultiCounter(subGroup, aggr, {}, {"WriteBigLatency"}, true, "name", false, exportCounters);
    WritesTotal = NKikimr::NPQ::TMultiCounter(subGroup, aggr, {}, {"WritesTotal"}, true, "name", false, exportCounters);
    if (IsQuotingEnabled()) {
        subgroups.push_back({"name", "topic.write.topic_throttled_milliseconds"});
        TopicWriteQuotaWaitCounter = THolder<NKikimr::NPQ::TPercentileCounter>(
            new NKikimr::NPQ::TPercentileCounter(
                streamCounters, {},
                            subgroups, "bin",
                            FAST_LATENCY_INTERVALS, true, true, exportCounters)
        );
        subgroups.pop_back();
    }

    subgroups.push_back({"name", "topic.write.partition_throttled_milliseconds"});
    PartitionWriteQuotaWaitCounter = THolder<NKikimr::NPQ::TPercentileCounter>(
        new NKikimr::NPQ::TPercentileCounter(
            streamCounters, {}, subgroups, "bin",
            FAST_LATENCY_INTERVALS, true, true, exportCounters)
    );
}

void TPartition::CreateCompacter() {
    if (!IsKeyCompactionEnabled()) {
        if (ReadQuotaTrackerActor) {
            Send(ReadQuotaTrackerActor, new TEvPQ::TEvReleaseExclusiveLock());
        }
        Compacter.Reset();
        PartitionKeyCompactionCounters.reset();
        return;
    }
    if (Compacter) {
        Compacter->TryCompactionIfPossible();
        return;
    }
    auto& userInfo = UsersInfoStorage->GetOrCreate(CLIENTID_COMPACTION_CONSUMER, ActorContext());
    ui64 compStartOffset = userInfo.Offset;
    Compacter = MakeHolder<TPartitionCompaction>(compStartOffset, ++CompacterCookie, this);

    //Init compacter counters
    if (AppData()->PQConfig.GetTopicsAreFirstClassCitizen()) {
        PartitionKeyCompactionCounters = CreateProtobufTabletLabeledCounters<EPartitionKeyCompactionLabeledCounters_descriptor>(
                                            EscapeBadChars(TopicName()),
                                            Partition.OriginalPartitionId,
                                            Config.GetYdbDatabasePath()
                                        );
    } else {
        PartitionKeyCompactionCounters = CreateProtobufTabletLabeledCounters<EPartitionKeyCompactionLabeledCounters_descriptor>(
                                            TopicName(),
                                            Partition.OriginalPartitionId
                                        );
    }
    Compacter->TryCompactionIfPossible();
}

//
// Functions
//

[[nodiscard]] bool ValidateResponse(const TInitializerStep& step, TEvKeyValue::TEvResponse::TPtr& ev) {
    auto& response = ev->Get()->Record;
    if (response.GetStatus() != NMsgBusProxy::MSTATUS_OK) {
        step.RestartTablet(TStringBuilder() << "commands for topic are not processed at all. status: " << response.GetStatus());
        return false;
    }

    for (ui32 i = 0; i < response.GetStatusResultSize(); ++i) {
        auto& res = response.GetGetStatusResult(i);
        if (res.GetStatus() != NKikimrProto::OK) {
            step.RestartTablet(TStringBuilder() << "got KV error in CmdGetStatus. status: " << res.GetStatus());
            return false;
        }
    }

    return true;
}

bool DiskIsFull(TEvKeyValue::TEvResponse::TPtr& ev) {
    auto& response = ev->Get()->Record;

    bool diskIsOk = true;
    for (ui32 i = 0; i < response.GetStatusResultSize(); ++i) {
        auto& res = response.GetGetStatusResult(i);
        TStorageStatusFlags status = res.GetStatusFlags();
        diskIsOk = diskIsOk && !status.Check(NKikimrBlobStorage::StatusDiskSpaceYellowStop);
    }
    return !diskIsOk;
}

void AddCmdDeleteRange(TEvKeyValue::TEvRequest& request, TKeyPrefix::EType c, const TPartitionId& partitionId)
{
    auto keyPrefixes = MakeKeyPrefixRange(c, partitionId);
    const TKeyPrefix& from = keyPrefixes.first;
    const TKeyPrefix& to = keyPrefixes.second;

    auto del = request.Record.AddCmdDeleteRange();
    auto range = del->MutableRange();

    range->SetFrom(from.Data(), from.Size());
    range->SetIncludeFrom(true);
    range->SetTo(to.Data(), to.Size());
    range->SetIncludeTo(false);
}

static void RequestRange(const TActorContext& ctx, const TActorId& dst, const TPartitionId& partition,
                         TKeyPrefix::EType c, bool includeData = false, const TString& key = "", bool dropTmp = false) {
    THolder<TEvKeyValue::TEvRequest> request(new TEvKeyValue::TEvRequest);

    auto keyPrefixes = MakeKeyPrefixRange(c, partition);
    TKeyPrefix& from = keyPrefixes.first;
    const TKeyPrefix& to = keyPrefixes.second;

    if (!key.empty()) {
        AFL_ENSURE(key.StartsWith(TStringBuf(from.Data(), from.Size())));
        from.Clear();
        from.Append(key.data(), key.size());
    }

    auto read = request->Record.AddCmdReadRange();
    auto range = read->MutableRange();

    range->SetFrom(from.Data(), from.Size());
    range->SetTo(to.Data(), to.Size());

    if (includeData)
        read->SetIncludeData(true);

    if (dropTmp) {
        AddCmdDeleteRange(*request, TKeyPrefix::TypeTmpData, partition);
    }

    YDB_LOG_DEBUG_COMP(NKikimrServices::PERSQUEUE, "Read range request. From",
        {LogPrefix()},
        {"from", from},
        {"to", to});

    ctx.Send(dst, request.Release());
}

void RequestInfoRange(const TActorContext& ctx, const TActorId& dst, const TPartitionId& partition, const TString& key) {
    RequestRange(ctx, dst, partition, TKeyPrefix::TypeInfo, true, key, key == "");
}

void RequestDataRange(const TActorContext& ctx, const TActorId& dst, const TPartitionId& partition, const TString& key) {
    RequestRange(ctx, dst, partition, TKeyPrefix::TypeData, false, key);
}

void RequestDeduplicatorRange(const TActorContext& ctx, const TActorId& dst, const TPartitionId& partition, const TString& key) {
    RequestRange(ctx, dst, partition, TKeyPrefix::TypeDeduplicator, true, key, key == "");
}

} // namespace NKikimr::NPQ
