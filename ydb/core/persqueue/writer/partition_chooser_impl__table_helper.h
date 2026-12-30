#pragma once

#include "metadata_initializers.h"
#include "source_id_encoding.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/persqueue/public/pq_database.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/services/metadata/service.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>

#include <library/cpp/time_provider/time_provider.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/persqueue/topic_parser/topic_parser.h>
#include <ydb/core/protos/pqconfig.pb.h>


namespace NKikimr::NPQ::NPartitionChooser {

class TTableHelper {
public:
    enum class EUpdateMode { Auto, AccessTimeOnly, AccessTimeReturning, Upsert };

    TTableHelper(const NPersQueue::TTopicConverterPtr& fullConverter,
                  const NKikimrPQ::TPQTabletConfig::TTopicId* topicId = nullptr)
        : TopicName(fullConverter->GetClientsideName())
        , RelativePath(fullConverter->GetRelativePath())
        , TopicHashName(fullConverter->GetTopicForSrcIdHash())
        , TopicId(topicId ? topicId->GetId() : 0)
        , IdTxStep(topicId ? topicId->GetTxStep() : 0)
        , OwnerId(topicId ? topicId->GetOwnerId() : 0) {
    };

    std::optional<ui32> PartitionId() const {
        return PartitionId_;
    }

    std::optional<ui64> SeqNo() const {
        return SeqNo_;
    }

    [[nodiscard]] bool Initialize(const TActorContext& ctx, const TString& sourceId, bool isServerless) {
        const auto& pqConfig = AppData(ctx)->PQConfig;

        TableGeneration = pqConfig.GetTopicsAreFirstClassCitizen() ? ESourceIdTableGeneration::PartitionMapping
                                                                   : ESourceIdTableGeneration::SrcIdMeta2;

        const bool mappingByIdEnabled = TopicId != 0 && AppData(ctx)->FeatureFlags.GetEnableTopicSourceIdMappingById();

        // Relative topic names and local path IDs can coincide across serverless databases.
        const TString topicUniqueId = pqConfig.GetTopicsAreFirstClassCitizen() && !isServerless
            ? RelativePath + "+" + ToString(TopicId)
            : ToString(OwnerId) + "+" + ToString(TopicId);
        TopicKey = mappingByIdEnabled ? topicUniqueId : TopicName;
        // The fallback to the legacy name-based key is required only when the Id was
        // back-filled by an alter on a pre-existing topic (IdTxStep != 0, the sentinel 0
        // means the Id was set at create) and only during the transition window.
        LegacyKeySelectEnabled = mappingByIdEnabled && IdTxStep != 0
            && TAppData::TimeProvider->Now() - TInstant::MilliSeconds(IdTxStep) < NPQ::SourceIdMappingTtl;

        try {
            EncodedSourceId = NSourceIdEncoding::EncodeSrcId(
                        mappingByIdEnabled ? TopicKey : TopicHashName, sourceId, TableGeneration
                );
            if (LegacyKeySelectEnabled) {
                FallbackEncodedSourceId = NSourceIdEncoding::EncodeSrcId(
                            TopicHashName, sourceId, TableGeneration
                    );
            }
        } catch (yexception& e) {
            return false;
        }

        const TString path = TableGeneration == ESourceIdTableGeneration::PartitionMapping
            ? NGRpcProxy::V1::TSrcIdMetaInitManager::GetInstant()->GetStorageTablePath()
            : pqConfig.GetSourceIdTablePath();
        SetQueries(path);

        YDB_LOG_DEBUG_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "TTableHelper",
            {"selectQuery", SelectQuery});
        YDB_LOG_DEBUG_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "TTableHelper",
            {"updateQuery", UpdateQuery});
        YDB_LOG_DEBUG_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "TTableHelper",
            {"updateAccessTimeQuery", UpdateAccessTimeQuery});

        return true;
    }

    void UseLocalTable(const TString& database) {
        DatabaseOverride = database;
        LegacyKeySelectEnabled = false;
        // The local table is scoped to the topic's database.
        TableGeneration = ESourceIdTableGeneration::PartitionMapping;
        if (TopicId) {
            TopicKey = RelativePath + "+" + ToString(TopicId);
        }

        EncodedSourceId = NSourceIdEncoding::EncodeSrcId(
            TopicId ? TopicKey : TopicHashName, EncodedSourceId.OriginalSourceId, TableGeneration);
        SetQueries(LocalPartitionMappingTablePath);
    }

    void ImportRow(const TTableHelper& source) {
        PartitionId_ = source.PartitionId_;
        SeqNo_ = source.SeqNo_;
        CreateTime = source.CreateTime;
        AccessTime = source.AccessTime;
    }

    TString GetDatabaseName(const TActorContext& ctx) {
        if (DatabaseOverride) {
            return DatabaseOverride;
        }
        const auto& pqConfig = AppData(ctx)->PQConfig;
        switch (TableGeneration) {
            case ESourceIdTableGeneration::SrcIdMeta2:
                return NKikimr::NPQ::GetDatabaseFromConfig(pqConfig);
            case ESourceIdTableGeneration::PartitionMapping:
                return AppData(ctx)->TenantName;
        }
    }

    void SendInitTableRequest(const TActorContext& ctx) {
        ctx.Send(
            NMetadata::NProvider::MakeServiceId(ctx.SelfID.NodeId()),
            new NMetadata::NProvider::TEvPrepareManager(NGRpcProxy::V1::TSrcIdMetaInitManager::GetInstant())
        );
    }

    void SendCreateSessionRequest(const TActorContext& ctx) {
        auto ev = MakeCreateSessionRequest(ctx);
        ctx.Send(NKqp::MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release());
    }

    THolder<NKqp::TEvKqp::TEvCreateSessionRequest> MakeCreateSessionRequest(const TActorContext& ctx) {
        auto ev = MakeHolder<NKqp::TEvKqp::TEvCreateSessionRequest>();
        ev->Record.MutableRequest()->SetDatabase(GetDatabaseName(ctx));
        return ev;
    }

    bool Handle(NKqp::TEvKqp::TEvCreateSessionResponse::TPtr& ev, const TActorContext& /*ctx*/)  {
        const auto& record = ev->Get()->Record;

        if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
            return false;
        }

        KqpSessionId = record.GetResponse().GetSessionId();
        YDB_LOG_ENSURE(!KqpSessionId.empty());

        return true;
    }

    void CloseKqpSession(const TActorContext& ctx) {
        if (KqpSessionId) {
            auto ev = MakeCloseSessionRequest();
            ctx.Send(NKqp::MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release());

            KqpSessionId = "";
        }
        TxId.clear();
    }

    THolder<NKqp::TEvKqp::TEvCloseSessionRequest> MakeCloseSessionRequest() {
        auto ev = MakeHolder<NKqp::TEvKqp::TEvCloseSessionRequest>();
        ev->Record.MutableRequest()->SetSessionId(KqpSessionId);
        return ev;
    }

    void SendSelectRequest(const TActorContext& ctx) {
        auto ev = MakeSelectQueryRequest(ctx);
        ctx.Send(NKqp::MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release());
    }

    THolder<NKqp::TEvKqp::TEvQueryRequest> MakeSelectQueryRequest(const NActors::TActorContext& ctx) {
        SelectedPartitionId.reset();
        PartitionId_.reset();
        SeqNo_.reset();
        CreateTime = 0;
        AccessTime = 0;
        SelectPhase = ESelectPhase::Primary;
        return MakeSelectQueryRequestImpl(TopicKey, EncodedSourceId, ctx);
    }

    // The id-keyed row was not found: within the transition window retry the select with
    // the legacy name-based key, continuing the same open transaction.
    bool NeedLegacyKeySelect() const {
        return SelectPhase == ESelectPhase::Primary && LegacyKeySelectEnabled && !PartitionId_;
    }

    bool HasOpenTransaction() const {
        return !TxId.empty();
    }

    // Compare with the binding actually read under this table's primary key.
    // ImportRow may have replaced PartitionId_ with a binding from the other table.
    bool CanUpdateAccessTimeOnly(ui32 partitionId) const {
        return !TxId.empty() && SelectPhase == ESelectPhase::Primary && SelectedPartitionId == partitionId;
    }

    void SendLegacyKeySelectRequest(const TActorContext& ctx) {
        auto ev = MakeLegacyKeySelectQueryRequest(ctx);
        ctx.Send(NKqp::MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release());
    }

    THolder<NKqp::TEvKqp::TEvQueryRequest> MakeLegacyKeySelectQueryRequest(const NActors::TActorContext& ctx) {
        SelectPhase = ESelectPhase::LegacyKey;
        return MakeSelectQueryRequestImpl(TopicName, FallbackEncodedSourceId, ctx);
    }

    bool HandleSelect(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev, const TActorContext& /*ctx*/) {
        auto& record = ev->Get()->Record;

        if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
            return false;
        }

        NYdb::TResultSetParser parser(record.GetResponse().GetYdbResults(0));
        TxId = record.GetResponse().GetTxMeta().id();
        YDB_LOG_ENSURE(!TxId.empty());

        while(parser.TryNextRow()) {
            auto tt = parser.ColumnParser(0).GetOptionalUint32();

            if (tt.has_value()) { //already got partition
                auto accessTime = parser.ColumnParser(2).GetOptionalUint64().value_or(0);
                if (accessTime > AccessTime) { // AccessTime
                    PartitionId_ = *tt;
                    CreateTime = parser.ColumnParser(1).GetOptionalUint64().value_or(0);
                    AccessTime = accessTime;
                    SeqNo_ = parser.ColumnParser(3).GetOptionalUint64().value_or(0);
                }
            }
        }

        SelectedPartitionId = PartitionId_;
        if (NeedLegacyKeySelect()) {
            // The final CreateTime is defined after the fallback select.
            return true;
        }

        if (CreateTime == 0) {
            CreateTime = TAppData::TimeProvider->Now().MilliSeconds();
        }

        return true;
    }

    void SendUpdateRequest(ui32 partitionId, std::optional<ui64> seqNo, const TActorContext& ctx) {
        auto ev = MakeUpdateQueryRequest(partitionId, seqNo, ctx);
        ctx.Send(NKqp::MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release());
    }

    THolder<NKqp::TEvKqp::TEvQueryRequest> MakeUpdateQueryRequest(ui32 partitionId, std::optional<ui64> seqNo, const NActors::TActorContext& ctx, std::optional<ui64> accessTime = std::nullopt, EUpdateMode mode = EUpdateMode::Auto) {
        auto ev = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();

        ev->Record.MutableRequest()->SetIsInternalCall(true);
        ev->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        ev->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
        if (mode == EUpdateMode::AccessTimeReturning) {
            ev->Record.MutableRequest()->SetQuery(UpdateAccessTimeReturningQuery);
        } else {
            ev->Record.MutableRequest()->SetQuery(mode == EUpdateMode::Upsert || (mode == EUpdateMode::Auto && TxId)
                ? UpdateQuery : UpdateAccessTimeQuery);
        }
        ev->Record.MutableRequest()->SetDatabase(GetDatabaseName(ctx));
        // fill tx settings: set commit tx flag&  begin new serializable tx.
        ev->Record.MutableRequest()->MutableTxControl()->set_commit_tx(true);
        ev->Record.MutableRequest()->SetUsePublicResponseDataFormat(true);

        if (KqpSessionId) {
            ev->Record.MutableRequest()->SetSessionId(KqpSessionId);
        }
        if (TxId) {
            ev->Record.MutableRequest()->MutableTxControl()->set_tx_id(TxId);
            TxId = "";
        } else {
            ev->Record.MutableRequest()->MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
        }
        // keep compiled query in cache.
        ev->Record.MutableRequest()->MutableQueryCachePolicy()->set_keep_in_cache(true);

        NYdb::TParamsBuilder paramsBuilder = NYdb::TParamsBuilder();

        // Writes always target the primary key: the topic Id when present, the legacy
        // name otherwise. A row read via the name fallback is thus migrated to the id key.
        SetHashToTParamsBuilder(paramsBuilder, EncodedSourceId);

        paramsBuilder
            .AddParam("$Topic")
                .Utf8(TopicKey)
                .Build()
            .AddParam("$SourceId")
                .Utf8(EncodedSourceId.EscapedSourceId)
                .Build()
            .AddParam("$CreateTime")
                .Uint64(CreateTime)
                .Build()
            .AddParam("$AccessTime")
                .Uint64(accessTime.value_or(TAppData::TimeProvider->Now().MilliSeconds()))
                .Build()
            .AddParam("$SeqNo")
                .Uint64(seqNo.value_or(0))
                .Build()
            .AddParam("$Partition")
                .Uint32(partitionId)
                .Build();

        NYdb::TParams params = paramsBuilder.Build();

        ev->Record.MutableRequest()->MutableYdbParameters()->swap(*(NYdb::TProtoAccessor::GetProtoMapPtr(params)));

        return ev;
    }

private:
    void SetQueries(const TString& path) {
        SelectQuery = GetSelectSourceIdQueryFromPath(path, TableGeneration);
        UpdateQuery = GetUpdateSourceIdQueryFromPath(path, TableGeneration);
        UpdateAccessTimeQuery = GetUpdateAccessTimeQueryFromPath(path, TableGeneration);
        UpdateAccessTimeReturningQuery = GetUpdateAccessTimeQueryFromPath(path, TableGeneration, /*returnPartition=*/true);
    }

    TString DatabaseOverride;

    THolder<NKqp::TEvKqp::TEvQueryRequest> MakeSelectQueryRequestImpl(const TString& topicKey,
                                                                      const NPQ::NSourceIdEncoding::TEncodedSourceId& encodedSourceId,
                                                                      const NActors::TActorContext& ctx) {
        auto ev = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();

        ev->Record.MutableRequest()->SetIsInternalCall(true);
        ev->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        ev->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
        ev->Record.MutableRequest()->SetQuery(SelectQuery);

        ev->Record.MutableRequest()->SetDatabase(GetDatabaseName(ctx));
        ev->Record.MutableRequest()->SetSessionId(KqpSessionId);
        ev->Record.MutableRequest()->MutableTxControl()->set_commit_tx(false);
        if (TxId) {
            // The name-fallback select continues the transaction opened by the primary
            // select so the whole read-modify-write stays atomic and serializable.
            ev->Record.MutableRequest()->MutableTxControl()->set_tx_id(TxId);
        } else {
            // Begin a new serializable tx; it is committed later by the update query.
            ev->Record.MutableRequest()->MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
        }
        ev->Record.MutableRequest()->SetUsePublicResponseDataFormat(true);
        // keep compiled query in cache.
        ev->Record.MutableRequest()->MutableQueryCachePolicy()->set_keep_in_cache(true);

        NYdb::TParamsBuilder paramsBuilder = NYdb::TParamsBuilder();

        SetHashToTParamsBuilder(paramsBuilder, encodedSourceId);

        paramsBuilder
            .AddParam("$Topic")
                .Utf8(topicKey)
                .Build()
            .AddParam("$SourceId")
                .Utf8(encodedSourceId.EscapedSourceId)
                .Build();

        NYdb::TParams params = paramsBuilder.Build();

        ev->Record.MutableRequest()->MutableYdbParameters()->swap(*(NYdb::TProtoAccessor::GetProtoMapPtr(params)));

        return ev;
    }

    enum class ESelectPhase {
        Primary,
        LegacyKey,
    };

    const TString TopicName;
    const TString RelativePath;
    const TString TopicHashName;
    const ui64 TopicId;
    const ui64 IdTxStep;
    const ui64 OwnerId;

    // The key the mapping rows are written with: the composite topic ID or the legacy topic name.
    TString TopicKey;
    bool LegacyKeySelectEnabled = false;
    ESelectPhase SelectPhase = ESelectPhase::Primary;

    NPQ::NSourceIdEncoding::TEncodedSourceId EncodedSourceId;
    NPQ::NSourceIdEncoding::TEncodedSourceId FallbackEncodedSourceId;

    NPQ::ESourceIdTableGeneration TableGeneration;
    TString SelectQuery;
    TString UpdateQuery;
    TString UpdateAccessTimeQuery;
    TString UpdateAccessTimeReturningQuery;

    TString KqpSessionId;
    TString TxId;

    ui64 CreateTime = 0;
    ui64 AccessTime = 0;

    std::optional<ui32> PartitionId_;
    // Keep the SELECT result separate from a row imported from another table.
    std::optional<ui32> SelectedPartitionId;
    std::optional<ui64> SeqNo_;
};

} // namespace NKikimr::NPQ::NPartitionChooser
