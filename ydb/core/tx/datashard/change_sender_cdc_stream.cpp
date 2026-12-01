#include "cdc_aggregated_heartbeats.h"
#include "cdc_stream_key_range.h"
#include "change_exchange.h"
#include "change_exchange_impl.h"
#include "change_record.h"
#include "change_record_cdc_serializer.h"
#include "datashard_user_table.h"

#include <ydb/core/change_exchange/change_sender.h>
#include <ydb/core/change_exchange/change_sender_monitoring.h>
#include <ydb/core/change_exchange/resolve_partition.h>
#include <ydb/core/change_exchange/util.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <ydb/core/persqueue/writer/common.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/cdc_aggregator/public/events.h>
#include <ydb/core/tx/scheme_cache/helpers.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/library/aclib/user_context.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/services/lib/sharding/sharding.h>

#include <library/cpp/json/json_writer.h>

#include <algorithm>
#include <iterator>
#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CHANGE_EXCHANGE

namespace NKikimr::NDataShard {

using namespace NPQ;
using ESenderType = TEvChangeExchange::ESenderType;

static THolder<IChangeRecordSerializer> CreateCdcStreamSerializer(const TUserTable::TCdcStream& stream, ui64 shardId) {
    return THolder<IChangeRecordSerializer>(CreateChangeRecordSerializer({
        .StreamFormat = stream.Format,
        .StreamMode = stream.Mode,
        .AwsRegion = stream.AwsRegion.GetOrElse(AppData()->AwsCompatibilityConfig.GetAwsRegion()),
        .VirtualTimestamps = stream.VirtualTimestamps,
        .ShardId = shardId,
        .UserSIDs = stream.UserSIDs,
        .TraceIds = stream.TraceIds,
        .Compression = stream.Compression,
        .CompressionLevel = stream.CompressionLevel,
        .WriteRowKeys = stream.PartitioningMode == NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange,
    }));
}

namespace {

TVector<ui64> MakeIntersectingPartitionIds(const TVector<TKeyDesc::TPartitionInfo>& partitions,
        const TSerializedTableRange& shardKeyRange, TConstArrayRef<NScheme::TTypeInfo> keyTypes)
{
    const auto shardRange = MakeKeyRange(shardKeyRange.From, shardKeyRange.To);
    TVector<ui64> partitionIds;
    TPartitionKeyRange partitionRange;
    for (const auto& partition : partitions) {
        partitionRange.ToBound.Clear();
        if (partition.Range && !partition.Range->EndKeyPrefix.GetCells().empty()) {
            partitionRange.ToBound = partition.Range->EndKeyPrefix;
        }
        if (NPQ::Intersects(partitionRange, shardRange, keyTypes)) {
            partitionIds.push_back(partition.ShardId);
        }
        partitionRange.FromBound = partitionRange.ToBound;
    }
    return partitionIds;
}

bool IsChecksumRecord(const NChangeExchange::IChangeRecord& record) {
    using EKind = TChangeRecord::EKind;
    return record.GetKind() == EKind::CdcChecksumCheckpoint || record.GetKind() == EKind::CdcChecksumResult;
}

// The stream sender and its partition writers share a mailbox. Writers see the
// most recent membership even for records queued before the refresh.
struct TTopicLayout {
    TPathId TopicId;
    THashMap<ui32, ui64> PartitionToShard;
    ui64 MembershipVersion = 0;

    void Update(const TPathId& topicId, const NKikimrSchemeOp::TPersQueueGroupDescription& description) {
        THashMap<ui32, ui64> active;
        for (const auto& partition : description.GetPartitions()) {
            if (partition.GetStatus() == NKikimrPQ::ETopicPartitionStatus::Active) {
                active.emplace(partition.GetPartitionId(), partition.GetTabletId());
            }
        }
        if (TopicId != topicId || PartitionToShard.size() != active.size() || AnyOf(active, [&](const auto& partition) {
                return !PartitionToShard.contains(partition.first);
            })) {
            ++MembershipVersion;
        }
        TopicId = topicId;
        PartitionToShard.swap(active);
    }
};

// All partitions of a broadcast share this record. A redelivery gets a new validation.
class TValidatedChecksum final: public TChangeRecord {
    using TCmdWrite = NKikimrClient::TPersQueuePartitionRequest::TCmdWrite;

public:
    TValidatedChecksum(const TChangeRecord& record, std::shared_ptr<const TTopicLayout> layout, IChangeRecordSerializer& serializer)
        : TChangeRecord(record)
        , Layout(std::move(layout))
        , MembershipVersion(Layout->MembershipVersion)
    {
        NKikimrChangeExchange::TChangeRecord proto;
        record.Serialize(proto);
        const bool checkpoint = proto.HasCdcChecksumCheckpoint();
        const auto& metadata = checkpoint ? proto.GetCdcChecksumCheckpoint().GetMeta() : proto.GetCdcChecksumResult().GetMeta();
        const auto* stream = metadata.StreamsSize() == 1 ? &metadata.GetStreams(0) : nullptr;
        serializer.Serialize(Command, record);
        if (stream) {
            TopicId = TPathId::FromProto(stream->GetTopicId());
        }
        if (checkpoint && stream) {
            Members.insert(stream->GetPartitionIds().begin(), stream->GetPartitionIds().end());
        }
        if (stream && TopicId == Layout->TopicId &&
            (!checkpoint || (Members.size() == Layout->PartitionToShard.size() && AllOf(Members, [&](ui32 id) {
                return Layout->PartitionToShard.contains(id);
            })))) {
            return;
        }

        SetLayoutFailure(metadata, serializer);
    }

    const TCmdWrite* NextWrite(ui32 partitionId, i64 maxSeqNo, IChangeRecordSerializer& serializer) {
        if (!LayoutFailure && Command.HasSchemaChange() && MembershipVersion != Layout->MembershipVersion) {
            NKikimrChangeExchange::TChangeRecord proto;
            Serialize(proto);
            SetLayoutFailure(proto.GetCdcChecksumCheckpoint().GetMeta(), serializer);
        }
        if (LayoutFailure) {
            if (Command.HasSchemaChange() && TopicId == Layout->TopicId && Members.contains(partitionId) && maxSeqNo < GetSeqNo()) {
                // A surviving partition may still need our vote. Replay the original
                // barrier at its own sequence number, then append the failure after its ACK.
                return &Command;
            }
            return &*LayoutFailure;
        }
        if (Command.HasSchemaChange() && !Members.contains(partitionId)) {
            return nullptr;   // Refresh the stale writer's route.
        }
        return &Command;
    }

private:
    void SetLayoutFailure(const NKikimrChangeExchange::TCdcChecksumMetadata& metadata, IChangeRecordSerializer& serializer) {
        NKikimrChangeExchange::TCdcChecksumResult failure;
        *failure.MutableMeta() = metadata;
        failure.SetStatus(Ydb::StatusIds::PRECONDITION_FAILED);
        failure.AddIssues()->set_message("Changefeed partition layout changed during delivery");
        const auto result = TChangeRecordBuilder(EKind::CdcChecksumResult)
            .WithOrder(GetKind() == EKind::CdcChecksumCheckpoint ? GetOrder() + 1 : GetOrder())
            .WithStep(GetStep())
            .WithTxId(GetTxId())
            .WithBody(failure.SerializeAsString())
            .Build();
        serializer.Serialize(LayoutFailure.emplace(), *result);
    }

    const std::shared_ptr<const TTopicLayout> Layout;
    const ui64 MembershipVersion;
    TPathId TopicId;
    THashSet<ui32> Members;
    TCmdWrite Command;
    std::optional<TCmdWrite> LayoutFailure;
};

} // anonymous

class TCdcChangeSenderPartition: public TActorBootstrapped<TCdcChangeSenderPartition> {

    NActors::NStructuredLog::TStructuredMessage GetLogPrefix() const {
        return YDB_LOG_CREATE_MESSAGE(
            {"actorClassName", "CdcChangeSenderPartition"},
            {"selfId", SelfId()},
            {"tabletId", DataShard.TabletId},
            {"generation", DataShard.Generation},
            {"partitionId", PartitionId},
            {"shardId", ShardId});
    }

    /// Init

    void Init() {
        auto opts = TPartitionWriterOpts()
            .WithCheckState(true)
            .WithAutoRegister(true)
            .WithSourceId(SourceId);
        Writer = RegisterWithSameMailbox(CreatePartitionWriter(SelfId(), ShardId, PartitionId, opts));
        Become(&TThis::StateInit);
    }

    STATEFN(StateInit) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorState", "StateInit"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPartitionWriter::TEvInitResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvPartitionWriter::TEvInitResult::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"eventDetails", ev->Get()->ToString()});

        const auto& result = *ev->Get();
        if (!result.IsSuccess()) {
            YDB_LOG_ERROR("CDC partition writer initialization failed",
                {"initErrorMessage", result.GetError()});
            return Leave();
        }

        const auto& info = result.GetResult().SourceIdInfo;
        Y_ENSURE(info.GetExplicit());

        MaxSeqNo = info.GetSeqNo();
        Ready();
    }

    void Ready() {
        Pending.clear();

        Send(Parent, new NChangeExchange::TEvChangeExchangePrivate::TEvReady(PartitionId));
        Become(&TThis::StateWaitingRecords);
    }

    /// WaitingRecords

    STATEFN(StateWaitingRecords) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorState", "StateWaitingRecords"});
        switch (ev->GetTypeRewrite()) {
            hFunc(NChangeExchange::TEvChangeExchange::TEvRecords, Handle);
            sFunc(TEvPartitionWriter::TEvWriteResponse, Lost);
        default:
            return StateBase(ev);
        }
    }

    void Handle(NChangeExchange::TEvChangeExchange::TEvRecords::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"eventDetails", ev->Get()->ToString()});
        NKikimrClient::TPersQueueRequest request;
        auto& partition = *request.MutablePartitionRequest();
        for (const auto& record : ev->Get()->Records) {
            if (IsChecksumRecord(*record)) {
                if (!AppendChecksumWrite(partition, static_cast<TValidatedChecksum&>(*record))) {
                    return Leave();
                }
            } else if (static_cast<i64>(record->GetOrder()) > MaxSeqNo) {
                auto& cmd = *partition.AddCmdWrite();
                Serializer->Serialize(cmd, *record);
                TrackWrite(cmd);
            }
        }

        Write(std::move(request));
    }

    bool AppendChecksumWrite(NKikimrClient::TPersQueuePartitionRequest& partition, TValidatedChecksum& checksum) {
        const auto* command = checksum.NextWrite(PartitionId, MaxSeqNo, *Serializer);
        if (!command) {
            return false; // The writer's route is stale.
        }

        if (command->GetSeqNo() > MaxSeqNo) {
            auto& cmd = *partition.AddCmdWrite();
            cmd = *command;
            TrackWrite(cmd);
            if (cmd.HasSchemaChange()) {
                InFlightCheckpoint = &checksum;
            }
        }
        return true;
    }

    /// Write

    void TrackWrite(NKikimrClient::TPersQueuePartitionRequest::TCmdWrite& cmd) {
        cmd.SetSourceId(NSourceIdEncoding::EncodeSimple(SourceId));
        cmd.SetIgnoreQuotaDeadline(true);
        Pending.push_back(cmd.GetSeqNo());
    }

    void Write(NKikimrClient::TPersQueueRequest&& request) {
        if (Pending.empty()) {
            return Ready();
        }

        auto ev = MakeHolder<TEvPartitionWriter::TEvWriteRequest>();
        ev->Record = std::move(request);
        ev->Record.MutablePartitionRequest()->SetCookie(++Cookie);

        Send(Writer, std::move(ev));
        Become(&TThis::StateWrite);
    }

    STATEFN(StateWrite) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorState", "StateWrite"});
        switch (ev->GetTypeRewrite()) {
            IgnoreFunc(TEvPartitionWriter::TEvWriteAccepted);
            hFunc(TEvPartitionWriter::TEvWriteResponse, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvPartitionWriter::TEvWriteResponse::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"eventDetails", ev->Get()->ToString()});

        const auto& result = *ev->Get();
        if (!result.IsSuccess()) {
            YDB_LOG_ERROR("CDC partition writer write failed",
                {"writeErrorMessage", result.DumpError()});
            return Leave();
        }

        const auto& response = result.Record.GetPartitionResponse();
        if (response.GetCookie() != Cookie) {
            YDB_LOG_ERROR("PersQueue write cookie mismatch",
                {"expectedCookie", Cookie},
                {"actualCookie", response.GetCookie()});
            return Leave();
        }

        if (response.CmdWriteResultSize() != Pending.size()) {
            YDB_LOG_ERROR("PersQueue write result count mismatch",
                {"expectedCount", Pending.size()},
                {"actualCount", response.CmdWriteResultSize()});
            return Leave();
        }

        for (ui32 i = 0; i < Pending.size(); ++i) {
            const auto expected = Pending.at(i);
            const auto got = response.GetCmdWriteResult(i).GetSeqNo();

            if (expected == got) {
                MaxSeqNo = Max(MaxSeqNo, got);
                continue;
            }

            YDB_LOG_ERROR("PersQueue sequence number mismatch",
                {"expectedSeqNo", expected},
                {"actualSeqNo", got});
            return Leave();
        }

        // A refresh may have invalidated the checkpoint while PQ was writing it.
        // Finish the reserved invalidation write before acknowledging the broadcast.
        if (auto checkpoint = std::exchange(InFlightCheckpoint, {})) {
            Pending.clear();
            NKikimrClient::TPersQueueRequest request;
            if (!AppendChecksumWrite(*request.MutablePartitionRequest(), *checkpoint)) {
                return Leave();
            }
            return Write(std::move(request));
        }
        Ready();
    }

    void Handle(NMon::TEvRemoteHttpInfo::TPtr& ev) {
        using namespace NChangeExchange;

        const auto tabletAppPath = AppData()->FeatureFlags.GetEnableTabletDevUiSecurePath()
            ? ETabletAppPath::Secure
            : ETabletAppPath::Plain;

        TStringStream html;

        HTML(html) {
            Header(html, "CdcStream partition change sender", DataShard.TabletId, tabletAppPath);

            SimplePanel(html, "Info", [this, tabletAppPath](IOutputStream& html) {
                HTML(html) {
                    DL_CLASS("dl-horizontal") {
                        TermDesc(html, "PartitionId", PartitionId);
                        TermDescLink(html, "ShardId", ShardId, TabletPath(ShardId, tabletAppPath));
                        TermDesc(html, "SourceId", SourceId);
                        TermDesc(html, "Writer", Writer);
                        TermDesc(html, "MaxSeqNo", MaxSeqNo);
                        TermDesc(html, "Pending", Pending.size());
                        TermDesc(html, "Cookie", Cookie);
                    }
                }
            });
        }

        Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(html.Str()));
    }

    void Disconnected() {
        YDB_LOG_DEBUG("PersQueue pipe disconnected during initialization");

        if (CurrentStateFunc() != static_cast<TReceiveFunc>(&TThis::StateInit)) {
            return Leave();
        }

        CloseWriter();
        Schedule(TDuration::MilliSeconds(100), new TEvents::TEvWakeup());
    }

    void Lost() {
        YDB_LOG_WARN("CDC stream partition change sender lost");
        Leave();
    }

    void Leave() {
        Send(Parent, new NChangeExchange::TEvChangeExchangePrivate::TEvGone(PartitionId));
        PassAway();
    }

    void CloseWriter() {
        if (const auto& writer = std::exchange(Writer, {})) {
            Send(writer, new TEvents::TEvPoisonPill());
        }
    }

    void PassAway() override {
        CloseWriter();
        TActorBootstrapped::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::CHANGE_SENDER_CDC_ACTOR_PARTITION;
    }

    explicit TCdcChangeSenderPartition(
            const TActorId& parent,
            const TDataShardId& dataShard,
            ui32 partitionId,
            ui64 shardId,
            const TUserTable::TCdcStream& stream)
        : Parent(parent)
        , DataShard(dataShard)
        , PartitionId(partitionId)
        , ShardId(shardId)
        , SourceId(ToString(DataShard.TabletId))
        , Serializer(CreateCdcStreamSerializer(stream, DataShard.TabletId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix());
        Init();
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvPartitionWriter::TEvDisconnected, Disconnected);
            hFunc(NMon::TEvRemoteHttpInfo, Handle);
            sFunc(TEvents::TEvWakeup, Init);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const TDataShardId DataShard;
    const ui32 PartitionId;
    const ui64 ShardId;
    const TString SourceId;
    THolder<IChangeRecordSerializer> Serializer;

    TActorId Writer;
    i64 MaxSeqNo = 0;
    TVector<i64> Pending;
    TIntrusivePtr<TValidatedChecksum> InFlightCheckpoint;
    ui64 Cookie = 0;

}; // TCdcChangeSenderPartition

class TMd5PartitionResolver final: public NChangeExchange::TBasePartitionResolver {
public:
    TMd5PartitionResolver(size_t partitionCount)
        : PartitionCount(partitionCount)
    {
    }

    void Visit(const TChangeRecord& record) override {
        using namespace NKikimr::NDataStreams::V1;
        const auto hashKey = HexBytesToDecimal(record.GetPartitionKey() /* MD5 */);
        SetPartitionId(ShardFromDecimal(hashKey, PartitionCount));
    }

private:
    size_t PartitionCount;
};

class TBoundaryPartitionResolver final: public NChangeExchange::TBasePartitionResolver {
public:
    TBoundaryPartitionResolver(const std::shared_ptr<NPQ::IPartitionChooser>& chooser) {
        Chooser = chooser;
    }

    void Visit(const TChangeRecord& record) override {
        auto* p = Chooser->GetPartition(record.GetPartitionKey());
        SetPartitionId(p->PartitionId);
    }

private:
    std::shared_ptr<NPQ::IPartitionChooser> Chooser;
};

class TKeyRangePartitionResolver final: public NChangeExchange::TBasePartitionResolver {
public:
    TKeyRangePartitionResolver(const TKeyDesc& keyDesc, ui64 checksumResultPartition)
        : KeyDesc(keyDesc)
        , ChecksumResultPartition(checksumResultPartition)
    {
    }

    void Visit(const TChangeRecord& record) override {
        if (record.GetKind() == TChangeRecord::EKind::CdcChecksumResult) {
            // A terminal result has no row key. Use the first partition intersecting this shard.
            SetPartitionId(ChecksumResultPartition);
            return;
        }
        SetPartitionId(NChangeExchange::ResolveSchemaBoundaryPartitionId(KeyDesc, record.GetKey()));
    }

private:
    const TKeyDesc& KeyDesc;
    const ui64 ChecksumResultPartition;
};

class TCdcChangeSenderMain
    : public TActorBootstrapped<TCdcChangeSenderMain>
    , public NChangeExchange::TChangeSender
    , public NChangeExchange::IChangeSenderIdentity
    , public NChangeExchange::IChangeSenderPathResolver
    , public NChangeExchange::IChangeSenderFactory
    , private NSchemeCache::TSchemeCacheHelpers
{
    NActors::NStructuredLog::TStructuredMessage GetLogPrefix() const {
        return YDB_LOG_CREATE_MESSAGE(
            {"actorClassName", "CdcChangeSenderMain"},
            {"selfId", SelfId()},
            {"tabletId", DataShard.TabletId});
    }

    bool IsResolvingCdcStream() const {
        return CurrentStateFunc() == static_cast<TReceiveFunc>(&TThis::StateResolveCdcStream);
    }

    bool IsResolvingTopic() const {
        return CurrentStateFunc() == static_cast<TReceiveFunc>(&TThis::StateResolveTopic);
    }

    bool IsResolving() const override {
        return IsResolvingCdcStream()
            || IsResolvingTopic();
    }

    TStringBuf CurrentStateName() const {
        if (IsResolvingCdcStream()) {
            return "ResolveCdcStream";
        } else if (IsResolvingTopic()) {
            return "ResolveTopic";
        } else {
            return "";
        }
    }

    void Retry() {
        Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
    }

    void LogCritAndRetry(const TString& error) {
        YDB_LOG_CRIT("Critical error during change exchange operation, retrying",
            {"errorMessage", error});
        Retry();
    }

    void LogWarnAndRetry(const TString& error) {
        YDB_LOG_WARN("Recoverable error during change exchange operation, retrying",
            {"errorMessage", error});
        Retry();
    }

    template <typename CheckFunc, typename FailFunc, typename T, typename... Args>
    bool Check(CheckFunc checkFunc, FailFunc failFunc, const T& subject, Args&&... args) {
        return checkFunc(CurrentStateName(), subject, std::forward<Args>(args)..., std::bind(failFunc, this, std::placeholders::_1));
    }

    bool CheckNotEmpty(const TAutoPtr<TNavigate>& result) {
        return Check(&TSchemeCacheHelpers::CheckNotEmpty<TNavigate>, &TThis::LogCritAndRetry, result);
    }

    bool CheckEntriesCount(const TAutoPtr<TNavigate>& result, ui32 expected) {
        return Check(&TSchemeCacheHelpers::CheckEntriesCount<TNavigate>, &TThis::LogCritAndRetry, result, expected);
    }

    bool CheckTableId(const TNavigate::TEntry& entry, const TTableId& expected) {
        return Check(&TSchemeCacheHelpers::CheckTableId<TNavigate::TEntry>, &TThis::LogCritAndRetry, entry, expected);
    }

    bool CheckEntrySucceeded(const TNavigate::TEntry& entry) {
        return Check(&TSchemeCacheHelpers::CheckEntrySucceeded<TNavigate::TEntry>, &TThis::LogWarnAndRetry, entry);
    }

    bool CheckEntryKind(const TNavigate::TEntry& entry, TNavigate::EKind expected) {
        return Check(&TSchemeCacheHelpers::CheckEntryKind<TNavigate::TEntry>, &TThis::LogWarnAndRetry, entry, expected);
    }

    bool CheckNotEmpty(const TIntrusiveConstPtr<TNavigate::TCdcStreamInfo>& streamInfo) {
        if (streamInfo) {
            return true;
        }

        LogCritAndRetry(TStringBuilder() << "Empty stream info at '" << CurrentStateName() << "'");
        return false;
    }

    bool CheckNotEmpty(const TIntrusiveConstPtr<TNavigate::TPQGroupInfo>& pqInfo) {
        if (pqInfo) {
            return true;
        }

        LogCritAndRetry(TStringBuilder() << "Empty pq info at '" << CurrentStateName() << "'");
        return false;
    }

    /// ResolveCdcStream

    void ResolveCdcStream() {
        auto request = MakeHolder<TNavigate>();
        request->ResultSet.emplace_back(MakeNavigateEntry(StreamPathId, TNavigate::OpList));

        Send(MakeSchemeCacheID(), new TEvNavigate(request.Release()));
        Become(&TThis::StateResolveCdcStream);
    }

    STATEFN(StateResolveCdcStream) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorState", "StateResolveCdcStream"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleCdcStream);
            sFunc(TEvents::TEvWakeup, ResolveCdcStream);
        default:
            return StateBase(ev);
        }
    }

    void HandleCdcStream(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& result = ev->Get()->Request;

        YDB_LOG_DEBUG("Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult",
            {"navigateResult", (result ? result->ToString(*AppData()->TypeRegistry) : "nullptr")});

        if (!CheckNotEmpty(result)) {
            return;
        }

        if (!CheckEntriesCount(result, 1)) {
            return;
        }

        const auto& entry = result->ResultSet.at(0);

        if (!CheckTableId(entry, StreamPathId)) {
            return;
        }

        if (!CheckEntrySucceeded(entry)) {
            return;
        }

        if (!CheckEntryKind(entry, TNavigate::KindCdcStream)) {
            return;
        }

        if (!CheckNotEmpty(entry.CdcStreamInfo)) {
            return;
        }

        if (entry.Self && entry.Self->Info.GetPathState() == NKikimrSchemeOp::EPathStateDrop) {
            YDB_LOG_DEBUG("CDC stream is planned to drop, waiting for remove sender command");

            if (AggregatedHeartbeats) {
                RemoveRecords(AggregatedHeartbeats->Clear());
            }
            RemoveRecords();
            KillSenders();
            return Become(&TThis::StatePendingRemove);
        }

        Stream = TUserTable::TCdcStream(entry.CdcStreamInfo->Description);
        if (AggregatedHeartbeats) {
            AggregatedHeartbeats->SetAggregator(Stream.AggregatorTabletId);
        }

        Y_ENSURE(entry.ListNodeEntry->Children.size() == 1);
        const auto& topic = entry.ListNodeEntry->Children.at(0);

        Y_ENSURE(topic.Kind == TNavigate::KindTopic);
        TopicPathId = topic.PathId;

        ResolveTopic();
    }

    /// ResolveTopic

    void ResolveTopic() {
        auto request = MakeHolder<TNavigate>();
        auto& entry = request->ResultSet.emplace_back(MakeNavigateEntry(TopicPathId, TNavigate::OpTopic));
        if (ValidatingChecksums.empty()) {
            ValidatingChecksums.swap(PendingChecksums);
        }
        entry.SyncVersion = !ValidatingChecksums.empty();

        Send(MakeSchemeCacheID(), new TEvNavigate(request.Release()));
        Become(&TThis::StateResolveTopic);
    }

    STATEFN(StateResolveTopic) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorState", "StateResolveTopic"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleTopic);
            sFunc(TEvents::TEvWakeup, ResolveCdcStream);
        default:
            return StateBase(ev);
        }
    }

    void HandleTopic(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& result = ev->Get()->Request;

        YDB_LOG_DEBUG("Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult",
            {"navigateResult", (result ? result->ToString(*AppData()->TypeRegistry) : "nullptr")});

        if (!CheckNotEmpty(result)) {
            return;
        }

        if (!CheckEntriesCount(result, 1)) {
            return;
        }

        const auto& entry = result->ResultSet.at(0);

        if (!CheckTableId(entry, TopicPathId)) {
            return;
        }

        if (!CheckEntrySucceeded(entry)) {
            return;
        }

        if (!CheckEntryKind(entry, TNavigate::KindTopic)) {
            return;
        }

        if (!CheckNotEmpty(entry.PQGroupInfo)) {
            return;
        }

        if (Stream.PartitioningMode == NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange && !entry.PQGroupInfo->Schema) {
            return LogCritAndRetry("Empty schema for key range partitioning");
        }

        const auto topicVersion = entry.Self->Info.GetVersion().GetGeneralVersion();
        if (TopicVersion && TopicVersion == topicVersion && Layout->TopicId == TopicPathId) {
            CreateSenders();
            return FinishTopicResolution();
        }

        const auto& pqDesc = entry.PQGroupInfo->Description;
        const auto& pqConfig = pqDesc.GetPQTabletConfig();

        const bool topicAutoPartitioning = IsTopicAutoPartitioningEnabled(pqConfig.GetPartitionStrategy().GetPartitionStrategyType());
        if (!topicAutoPartitioning && !entry.PQGroupInfo->Schema) {
            return LogWarnAndRetry("Empty schema and disabled auto-partitioning");
        }

        KeyDesc = NKikimr::TKeyDesc::CreateMiniKeyDesc(entry.PQGroupInfo->Schema);
        Y_ENSURE(entry.PQGroupInfo->Partitioning);
        KeyDesc->Partitioning = std::make_shared<TPartitioning>(entry.PQGroupInfo->Partitioning);

        const bool shouldUseKeyRangePartitioning = ShouldUseKeyRangePartitioning(Stream.PartitioningMode, entry.PQGroupInfo->Schema);
        const auto partitionIds = shouldUseKeyRangePartitioning
            ? MakeIntersectingPartitionIds(KeyDesc->GetPartitions(), ShardKeyRange, entry.PQGroupInfo->Schema)
            : NChangeExchange::MakePartitionIds(KeyDesc->GetPartitions());
        if (shouldUseKeyRangePartitioning) {
            SetPartitionResolver(new TKeyRangePartitionResolver(*KeyDesc.Get(), partitionIds.at(0)));
        } else if (topicAutoPartitioning) {
            Y_ENSURE(entry.PQGroupInfo->PartitionChooser);
            SetPartitionResolver(new TBoundaryPartitionResolver(entry.PQGroupInfo->PartitionChooser));
        } else if (NKikimrSchemeOp::ECdcStreamFormatProto == Stream.Format) {
            SetPartitionResolver(CreateDefaultPartitionResolver(*KeyDesc.Get()));
        } else {
            SetPartitionResolver(new TMd5PartitionResolver(KeyDesc->GetPartitions().size()));
        }

        Layout->Update(TopicPathId, pqDesc);
        TopicVersion = topicVersion;
        CreateSenders(partitionIds);
        FinishTopicResolution();
    }

    void FinishTopicResolution() {
        Become(&TThis::StateMain);
        if (!ValidatingChecksums.empty()) {
            const auto serializer = CreateCdcStreamSerializer(Stream, DataShard.TabletId);
            auto records = std::exchange(ValidatingChecksums, {});
            for (auto& record : records) {
                record = MakeIntrusive<TValidatedChecksum>(static_cast<const TChangeRecord&>(*record), Layout, *serializer);
            }
            ProcessRecords(std::move(records));
        }
        if (!PendingChecksums.empty() && !IsResolving()) {
            ResolveTopic();
        }
    }

    static bool IsTopicAutoPartitioningEnabled(NKikimrPQ::TPQTabletConfig::TPartitionStrategyType strategy) {
        return strategy != NKikimrPQ::TPQTabletConfig::TPartitionStrategyType::TPQTabletConfig_TPartitionStrategyType_DISABLED;
    }

    /// Main

    STATEFN(StateMain) {
        return StateBase(ev);
    }

    void Resolve() override {
        ResolveCdcStream();
    }

    bool IsResolved() const override {
        return KeyDesc && KeyDesc->Partitioning;
    }

    IActor* CreateSender(ui64 partitionId) const override {
        Y_ENSURE(Layout->PartitionToShard.contains(partitionId));
        const auto shardId = Layout->PartitionToShard.at(partitionId);
        return new TCdcChangeSenderPartition(SelfId(), DataShard, partitionId, shardId, Stream);
    }

    void Handle(NChangeExchange::TEvChangeExchange::TEvEnqueueRecords::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"eventDetails", ev->Get()->ToString()});
        if (AggregatedHeartbeats) {
            AggregatedHeartbeats->RegisterPendingRecordIds(ev->Get()->Records);
        }
        EnqueueRecords(std::move(ev->Get()->Records));
    }

    void Handle(NChangeExchange::TEvChangeExchange::TEvRecords::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"eventDetails", ev->Get()->ToString()});
        auto records = std::move(ev->Get()->Records);
        if (AggregatedHeartbeats) {
            auto [remaining, heartbeats] = AggregatedHeartbeats->BufferHeartbeats(std::move(records));
            ForgetRecords(std::move(heartbeats));
            records = std::move(remaining);
        }
        auto controls = std::partition(records.begin(), records.end(), [](const auto& record) {
            return !IsChecksumRecord(*record);
        });
        std::move(controls, records.end(), std::back_inserter(PendingChecksums));
        records.erase(controls, records.end());
        // PendingBody keeps later records behind the checksum until validation completes.
        ProcessRecords(std::move(records));
        if (!PendingChecksums.empty() && !IsResolving()) {
            ResolveTopic();
        }
    }

    void Handle(NChangeExchange::TEvChangeExchange::TEvForgetRecords::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"eventDetails", ev->Get()->ToString()});
        if (AggregatedHeartbeats) {
            AggregatedHeartbeats->RemovePendingRecordIds(ev->Get()->Records);
        }
        ForgetRecords(std::move(ev->Get()->Records));
    }

    void Handle(NChangeExchange::TEvChangeExchangePrivate::TEvReady::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"eventDetails", ev->Get()->ToString()});
        OnReady(ev->Get()->PartitionId);
    }

    void Handle(NChangeExchange::TEvChangeExchangePrivate::TEvGone::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"eventDetails", ev->Get()->ToString()});
        OnGone(ev->Get()->PartitionId);
    }

    void Handle(TEvChangeExchange::TEvRemoveSender::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"eventDetails", ev->Get()->ToString()});
        Y_ENSURE(ev->Get()->PathId == GetChangeSenderIdentity());

        if (AggregatedHeartbeats) {
            RemoveRecords(AggregatedHeartbeats->Clear());
        }
        RemoveRecords();
        PassAway();
    }

    void OnRecordsRemoved(const TVector<ui64>& orders) override {
        if (AggregatedHeartbeats) {
            AggregatedHeartbeats->RemovePendingRecordIds(orders);
        }
    }

    void HandleHeartbeatEvent(TAutoPtr<IEventHandle>& ev) {
        if (AggregatedHeartbeats) {
            RemoveRecords(AggregatedHeartbeats->HandleHeartbeatEvent(ev));
        }
    }

    void AutoRemove(NChangeExchange::TEvChangeExchange::TEvEnqueueRecords::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"eventDetails", ev->Get()->ToString()});
        RemoveRecords(std::move(ev->Get()->Records));
    }

    void Handle(NMon::TEvRemoteHttpInfo::TPtr& ev, const TActorContext& ctx) {
        RenderHtmlPage(DataShard.TabletId, ev, ctx);
    }

    void PassAway() override {
        KillSenders();
        TActorBootstrapped::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::CHANGE_SENDER_CDC_ACTOR_MAIN;
    }

    explicit TCdcChangeSenderMain(
            const TDataShardId& dataShard,
            const TPathId& streamPathId,
            const TUserTable::TCdcStream&,
            const TSerializedTableRange& shardKeyRange)
        : TActorBootstrapped()
        , TChangeSender(this, this, this, this, dataShard.ActorId)
        , StreamPathId(streamPathId)
        , DataShard(dataShard)
        , ShardKeyRange(shardKeyRange)
        , TopicVersion(0)
    {
    }

    TPathId GetChangeSenderIdentity() const override final {
        return StreamPathId;
    }

    void Bootstrap() {
        ResolveCdcStream();
    }

    STFUNC(StateBase) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(NChangeExchange::TEvChangeExchange::TEvEnqueueRecords, Handle);
            hFunc(NChangeExchange::TEvChangeExchange::TEvRecords, Handle);
            hFunc(NChangeExchange::TEvChangeExchange::TEvForgetRecords, Handle);
            hFunc(TEvChangeExchange::TEvRemoveSender, Handle);
            hFunc(NChangeExchange::TEvChangeExchangePrivate::TEvReady, Handle);
            hFunc(NChangeExchange::TEvChangeExchangePrivate::TEvGone, Handle);
            fFunc(NCdcAggregator::TEvCdcAggregatorService::TEvWriteHeartbeatResult::EventType, HandleHeartbeatEvent);
            fFunc(TEvents::TEvUndelivered::EventType, HandleHeartbeatEvent);
            fFunc(TCdcAggregatedHeartbeats::TEvRetryHeartbeat::EventType, HandleHeartbeatEvent);
            HFunc(NMon::TEvRemoteHttpInfo, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    STFUNC(StatePendingRemove) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorState", "StatePendingRemove"});
        switch (ev->GetTypeRewrite()) {
            hFunc(NChangeExchange::TEvChangeExchange::TEvEnqueueRecords, AutoRemove);
            hFunc(TEvChangeExchange::TEvRemoveSender, Handle);
            HFunc(NMon::TEvRemoteHttpInfo, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TPathId StreamPathId;
    const TDataShardId DataShard;
    const TSerializedTableRange ShardKeyRange;

    TUserTable::TCdcStream Stream;
    TPathId TopicPathId;
    ui64 TopicVersion;
    THolder<NKikimr::TKeyDesc> KeyDesc;
    const std::shared_ptr<TTopicLayout> Layout = std::make_shared<TTopicLayout>();
    TVector<NChangeExchange::IChangeRecord::TPtr> PendingChecksums;
    TVector<NChangeExchange::IChangeRecord::TPtr> ValidatingChecksums;

    std::optional<TCdcAggregatedHeartbeats> AggregatedHeartbeats;

}; // TCdcChangeSenderMain

IActor* CreateCdcStreamChangeSender(
    const TDataShardId& dataShard,
    const TPathId& streamPathId,
    const TUserTable::TCdcStream& stream,
    const TSerializedTableRange& shardKeyRange)
{
    return new TCdcChangeSenderMain(dataShard, streamPathId, stream, shardKeyRange);
}

}


#undef YDB_LOG_THIS_FILE_COMPONENT
