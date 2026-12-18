#pragma once

#include "partition_chooser.h"
#include "partition_chooser_impl__partition_helper.h"
#include "partition_chooser_impl__table_helper.h"

#include <ydb/core/persqueue/public/pq_database.h>
#include <ydb/core/persqueue/writer/metadata_initializers.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/wilson_ids/wilson.h>

#include <ydb/library/aclib/aclib.h>

#include <memory>

namespace NKikimr::NPQ::NPartitionChooser {

#if defined(LOG_PREFIX)
#error "Already defined LOG_PREFIX"
#endif


#define LOG_PREFIX TStringBuilder() << "TPartitionChooser " << SelfId()                  \
                    << " (SourceId=" << SourceId                     \
                    << ", PreferedPartition=" << PreferedPartition   \
                    << ") "

using TPartitionInfo = typename IPartitionChooser::TPartitionInfo;

using namespace NActors;
using namespace NSourceIdEncoding;
using namespace Ydb::PersQueue::ErrorCode;

template<typename TDerived, typename TPipeCreator>
class TAbstractPartitionChooserActor: public TActorBootstrapped<TDerived> {
public:
    using TThis = TAbstractPartitionChooserActor<TDerived, TPipeCreator>;
    using TThisActor = TActor<TThis>;


    TAbstractPartitionChooserActor(TActorId parentId,
                                   const std::shared_ptr<IPartitionChooser>& chooser,
                                   NPersQueue::TTopicConverterPtr& fullConverter,
                                   const TString& sourceId,
                                   std::optional<ui32> preferedPartition,
                                   NWilson::TTraceId traceId,
                                   const NKikimrPQ::TPQTabletConfig::TTopicId* topicId = nullptr,
                                   const TString& database = {})
        : Parent(parentId)
        , SourceId(sourceId)
        , PreferedPartition(preferedPartition)
        , Chooser(chooser)
        , Span(TWilsonTopic::TopicDetailed, std::move(traceId), "Topic.ChoosePartition")
        , TableHelper(fullConverter, topicId)
        , PartitionHelper(Span.GetTraceId())
        , LocalDatabase(database)
    {
    }

    TActorIdentity SelfId() const {
        return TActor<TDerived>::SelfId();
    }

    [[nodiscard]] bool Initialize(const NActors::TActorContext& ctx) {
        if (TableHelper.Initialize(ctx, SourceId)) {
            MigrationEnabled = SourceId && !AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()
                && AppData(ctx)->FeatureFlags.GetEnableTopicSourceIdMappingById()
                && AppData(ctx)->FeatureFlags.GetEnablePartitionMappingTableMigrationPhase1();
            if (MigrationEnabled) {
                if (LocalDatabase.empty()) {
                    ReplyError(ErrorCode::INITIALIZING,
                        "Partition mapping migration requires a topic database", ctx);
                    return false;
                }
                if (!AppData(ctx)->FeatureFlags.GetEnablePartitionMappingTableMigrationPhase2()) {
                    SharedTableHelper = std::make_unique<TTableHelper>(TableHelper);
                }
                TableHelper.UseLocalTable(LocalDatabase);
            }
            return true;
        }
        StartIdle();
        TThis::ReplyError(ErrorCode::BAD_REQUEST, "Bad SourceId", ctx);
        return false;
    }

    void PassAway() {
        auto ctx = TActivationContext::ActorContextFor(SelfId());
        TableHelper.CloseKqpSession(ctx);
        if (SharedTableHelper) {
            SharedTableHelper->CloseKqpSession(ctx);
        }
        PartitionHelper.Close(ctx);
        TActorBootstrapped<TDerived>::PassAway();
    }

    bool NeedTable(const NActors::TActorContext& ctx) {
        const auto& pqConfig = AppData(ctx)->PQConfig;
        return SourceId && (!pqConfig.GetTopicsAreFirstClassCitizen() || pqConfig.GetUseSrcIdMetaMappingInFirstClass());
    }

protected:
    void InitTable(const NActors::TActorContext& ctx) {
        TThis::Become(&TThis::StateInitTable);
        const auto& pqConfig = AppData(ctx)->PQConfig;
        YDB_LOG_TRACE_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "InitTable",
            {"logPrefix", LOG_PREFIX},
            {"sourceId", SourceId},
            {"topicsAreFirstClassCitizen", pqConfig.GetTopicsAreFirstClassCitizen()},
            {"useSrcIdMetaMappingInFirstClass", pqConfig.GetUseSrcIdMetaMappingInFirstClass()}
        );
        if (MigrationEnabled) {
            SetLocalTablePermissions(ctx);
        } else if (SourceId && pqConfig.GetTopicsAreFirstClassCitizen() && pqConfig.GetUseSrcIdMetaMappingInFirstClass()) {
            TableHelper.SendInitTableRequest(ctx);
        } else {
            StartKqpSession(ctx);
        }
    }

    void Handle(NMetadata::NProvider::TEvManagerPrepared::TPtr&, const TActorContext& ctx) {
        StartKqpSession(ctx);
    }

    void CreateLocalTable(const TActorContext& ctx) {
        LocalTableCreationAttempted = true;
        TableHelper.CloseKqpSession(ctx);
        TThis::Become(&TThis::StateInitTable);
        auto ev = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();
        auto* request = ev->Record.MutableRequest();
        request->SetIsInternalCall(true);
        request->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        request->SetType(NKikimrKqp::QUERY_TYPE_SQL_DDL);
        request->SetKeepSession(false);
        request->SetDatabase(LocalDatabase);
        ev->Record.SetUserToken(NACLib::TSystemUsers::Metadata().SerializeAsString());
        request->SetQuery(GetCreateLocalSourceIdMetaQuery());
        ctx.Send(NKqp::MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release());
    }

    void HandleLocalTableCreated(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev, const TActorContext& ctx) {
        if (ev->Get()->Record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
            return ReplyError(ErrorCode::INITIALIZING,
                TStringBuilder() << "Cannot initialize local SourceIdMeta2: " << ev->Get()->Record.DebugString(), ctx);
        }
        SetLocalTablePermissions(ctx);
    }

    void SetLocalTablePermissions(const TActorContext& ctx) {
        TThis::Become(&TThis::StateSetLocalTablePermissions);
        SetLocalSourceIdMetaPermissions(LocalDatabase, ctx);
    }

    void HandleLocalTablePermissionsSet(TEvPartitionChooser::TEvLocalTablePermissionsSet::TPtr& ev, const TActorContext& ctx) {
        if (!LocalTableCreationAttempted && ev->Get()->Status == Ydb::StatusIds::SCHEME_ERROR) {
            return CreateLocalTable(ctx);
        }
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            return ReplyError(ErrorCode::INITIALIZING,
                TStringBuilder() << "Cannot set local SourceIdMeta2 permissions: " << ev->Get()->Error, ctx);
        }
        StartKqpSession(ctx);
    }

    STATEFN(StateSetLocalTablePermissions) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvPartitionChooser::TEvLocalTablePermissionsSet, HandleLocalTablePermissionsSet);
            SFunc(TEvents::TEvPoison, TThis::Die);
        }
    }

    STATEFN(StateInitTable) {
        TRACE_EVENT(NKikimrServices::PQ_PARTITION_CHOOSER);
        switch (ev->GetTypeRewrite()) {
            HFunc(NMetadata::NProvider::TEvManagerPrepared, Handle);
            HFunc(NKqp::TEvKqp::TEvQueryResponse, HandleLocalTableCreated);
            SFunc(TEvents::TEvPoison, TThis::Die);
        }
    }

protected:
    void StartKqpSession(const NActors::TActorContext& ctx) {
        if (NeedTable(ctx)) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "StartKqpSession",
                {"logPrefix", LOG_PREFIX});
            TThis::Become(&TThis::StateCreateKqpSession);
            TableHelper.SendCreateSessionRequest(ctx);
        } else {
            OnSelected(ctx);
        }
    }

    void Handle(NKqp::TEvKqp::TEvCreateSessionResponse::TPtr& ev, const NActors::TActorContext& ctx) {
        if (!TableHelper.Handle(ev, ctx)) {
            return ReplyError(ErrorCode::INITIALIZING, TStringBuilder() << "kqp error Marker# PQ53 : " <<  ev->Get()->Record.DebugString(), ctx);
        }

        SendSelectRequest(ctx);
    }

    void ScheduleStop() {
        TThis::Become(&TThis::StateDestroying);
    }

    STATEFN(StateCreateKqpSession) {
        TRACE_EVENT(NKikimrServices::PQ_PARTITION_CHOOSER);
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvCreateSessionResponse, Handle);
            sFunc(TEvents::TEvPoison, ScheduleStop);
        }
    }

protected:
    void SendSelectRequest(const NActors::TActorContext& ctx) {
        TThis::Become(&TThis::StateSelect);
        YDB_LOG_DEBUG_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "Select from the table",
            {"logPrefix", LOG_PREFIX});
        TableHelper.SendSelectRequest(ctx);
    }

    void HandleSelect(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev, const TActorContext& ctx) {
        if (MigrationEnabled && !LocalTableCreationAttempted
                && ev->Get()->Record.GetYdbStatus() == Ydb::StatusIds::SCHEME_ERROR) {
            CreateLocalTable(ctx);
            return;
        }
        if (MigrationEnabled && ev->Get()->Record.GetYdbStatus() == Ydb::StatusIds::ABORTED) {
            return RestartSelection(ctx);
        }
        if (!TableHelper.HandleSelect(ev, ctx)) {
            return ReplyError(ErrorCode::INITIALIZING, TStringBuilder() << "kqp error Marker# PQ50 : " <<  ev->Get()->Record.DebugString(), ctx);
        }

        if (TableHelper.NeedLegacyKeySelect()) { // LegacyKeySelect=false for /.metadata/SourceIdMeta2
            // No row for the id key: within the transition window look up the legacy
            // name-based key, continuing the same transaction. Stay in StateSelect.
            YDB_LOG_DEBUG_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "Select from the table by legacy topic name",
                {"logPrefix", LOG_PREFIX});
            TableHelper.SendLegacyKeySelectRequest(ctx);
            return;
        }

        OnTableSelected(ctx);
    }

    void OnTableSelected(const TActorContext& ctx, bool sharedTableAlreadyRead = false) {
        YDB_LOG_TRACE_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "Selected from table",
            {"logPrefix", LOG_PREFIX},
            {"partitionId", TableHelper.PartitionId()},
            {"seqNo", TableHelper.SeqNo()});
        if (TableHelper.PartitionId()) {
            Partition = Chooser->GetPartition(TableHelper.PartitionId().value());
        }
        // A missing or inactive local binding may already have an active successor in T0.
        if (SharedTableHelper && !AppData(ctx)->FeatureFlags.GetEnablePartitionMappingTableMigrationPhase2()
                && !sharedTableAlreadyRead && !Partition) {
            return StartSharedSelect(ctx);
        }
        SeqNo = TableHelper.SeqNo();

        OnSelected(ctx);
    }

    void RestartSelection(const TActorContext& ctx) {
        TableHelper.CloseKqpSession(ctx);
        if (SharedTableHelper) {
            SharedTableHelper->CloseKqpSession(ctx);
        }
        Partition = nullptr;
        SeqNo.reset();
        MigrationAccessTime.reset();
        StartKqpSession(ctx);
    }

    void StartSharedSelect(const TActorContext& ctx) {
        TThis::Become(&TThis::StateSharedCreateSession);
        SharedTableHelper->SendCreateSessionRequest(ctx);
    }

    void HandleSharedSession(NKqp::TEvKqp::TEvCreateSessionResponse::TPtr& ev, const TActorContext& ctx) {
        if (!SharedTableHelper->Handle(ev, ctx)) {
            return ReplyError(ErrorCode::INITIALIZING, "Cannot create shared partition mapping session", ctx);
        }
        TThis::Become(&TThis::StateSharedSelect);
        SharedTableHelper->SendSelectRequest(ctx);
    }

    void HandleSharedSelect(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev, const TActorContext& ctx) {
        if (ev->Get()->Record.GetYdbStatus() == Ydb::StatusIds::ABORTED) {
            return RestartSelection(ctx);
        }
        if (!SharedTableHelper->HandleSelect(ev, ctx)) {
            return ReplyError(ErrorCode::INITIALIZING,
                TStringBuilder() << "Cannot read shared partition mapping: " << ev->Get()->Record.DebugString(), ctx);
        }
        if (SharedTableHelper->NeedLegacyKeySelect()) { // we check if PathId is filled inside of ->NeedLegacyKeySelect()
            SharedTableHelper->SendLegacyKeySelectRequest(ctx);
            return;
        }
        const auto localId = TableHelper.PartitionId();
        const auto sharedId = SharedTableHelper->PartitionId();
        if (localId && sharedId && *localId != *sharedId && !IsDescendant(*localId, *sharedId)) {
            return ReplyError(ErrorCode::INITIALIZING,
                TStringBuilder() << "Shared partition " << *sharedId
                    << " is not a descendant of local partition " << *localId, ctx);
        }
        if (localId && (!sharedId || (Partition && localId == sharedId))) {
            // Restore an expired T0 row from T1. If the same active binding
            // reappeared during fallback, keep the local SeqNo and CreateTime.
            SharedTableHelper->ImportRow(TableHelper);
        } else {
            TableHelper.ImportRow(*SharedTableHelper);
        }
        OnTableSelected(ctx, /*sharedTableAlreadyRead=*/true);
    }

    bool CheckSharedCommit(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev, const TActorContext& ctx) {
        const auto status = ev->Get()->Record.GetYdbStatus();
        if (PartitionPersisted && status != Ydb::StatusIds::SUCCESS) {
            SharedTableHelper->CloseKqpSession(ctx);
            MigrationAccessTime.reset();
            StartIdle();
            return false;
        }
        if (status == Ydb::StatusIds::ABORTED) {
            RestartSelection(ctx);
            return false;
        }
        if (status != Ydb::StatusIds::SUCCESS) {
            ReplyError(ErrorCode::INITIALIZING,
                TStringBuilder() << "Cannot commit shared partition mapping: " << ev->Get()->Record.DebugString(), ctx);
            return false;
        }
        SharedTableHelper->CloseKqpSession(ctx);
        return true;
    }

    void HandleConditionalSharedUpdate(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev, const TActorContext& ctx) {
        if (!CheckSharedCommit(ev, ctx)) {
            return;
        }
        const auto& response = ev->Get()->Record.GetResponse();
        if (response.YdbResultsSize() != 1 || response.GetYdbResults(0).rows_size() == 0) {
            // T0 expired or moved. Keep Tr1 open and read T0 in a new transaction
            // before restoring the row or following a split.
            return StartSharedSelect(ctx);
        }
        SendLocalUpdateRequest(ctx);
    }

    void HandleSharedUpdate(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev, const TActorContext& ctx) {
        if (CheckSharedCommit(ev, ctx)) {
            SendLocalUpdateRequest(ctx);
        }
    }

    void HandleSharedDestroy(NKqp::TEvKqp::TEvCreateSessionResponse::TPtr& ev, const TActorContext& ctx) {
        SharedTableHelper->Handle(ev, ctx);
        TThis::Die(ctx);
    }

    void ScheduleSharedStop() {
        TThis::Become(&TThis::StateSharedDestroying);
    }

    STATEFN(StateSharedCreateSession) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvCreateSessionResponse, HandleSharedSession);
            sFunc(TEvents::TEvPoison, ScheduleSharedStop);
        }
    }

    STATEFN(StateSharedDestroying) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvCreateSessionResponse, HandleSharedDestroy);
        }
    }

    STATEFN(StateSharedSelect) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvQueryResponse, HandleSharedSelect);
            SFunc(TEvents::TEvPoison, TThis::Die);
        }
    }

    STATEFN(StateConditionalSharedUpdate) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvQueryResponse, HandleConditionalSharedUpdate);
            SFunc(TEvents::TEvPoison, TThis::Die);
        }
    }

    STATEFN(StateSharedUpdate) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvQueryResponse, HandleSharedUpdate);
            SFunc(TEvents::TEvPoison, TThis::Die);
        }
    }

    virtual bool IsDescendant(ui32, ui32) const {
        return false;
    }

    virtual void OnSelected(const NActors::TActorContext& ctx) =  0;

    STATEFN(StateSelect) {
        TRACE_EVENT(NKikimrServices::PQ_PARTITION_CHOOSER);
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvQueryResponse, HandleSelect);
            SFunc(TEvents::TEvPoison, TThis::Die);
        }
    }

protected:
    void SendUpdateRequests(const TActorContext& ctx) {
        if (NeedTable(ctx)) {
            TThis::Become(&TThis::StateUpdate);
            YDB_LOG_DEBUG_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "Update the table",
                {"logPrefix", LOG_PREFIX});
            // check EnablePartitionMappingTableMigrationPhase2 flag as well because its value could change after init
            if (SharedTableHelper && !AppData(ctx)->FeatureFlags.GetEnablePartitionMappingTableMigrationPhase2()) {
                MigrationAccessTime = TAppData::TimeProvider->Now().MilliSeconds();
                TTableHelper::EUpdateMode mode;
                if (!PartitionPersisted && !SharedTableHelper->HasOpenTransaction()) {
                    // Active T1 hit. Check that the matching T0 row still exists.
                    mode = TTableHelper::EUpdateMode::AccessTimeReturning;
                    TThis::Become(&TThis::StateConditionalSharedUpdate);
                } else {
                    mode = PartitionPersisted || SharedTableHelper->CanUpdateAccessTimeOnly(Partition->PartitionId)
                        ? TTableHelper::EUpdateMode::AccessTimeOnly : TTableHelper::EUpdateMode::Upsert;
                    TThis::Become(&TThis::StateSharedUpdate);
                }
                auto ev = SharedTableHelper->MakeUpdateQueryRequest(Partition->PartitionId, SeqNo, ctx, MigrationAccessTime, mode);
                ctx.Send(NKqp::MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release());
            } else {
                SendLocalUpdateRequest(ctx);
            }
        } else {
            ReplyResult(ctx);
        }
    }

    void SendLocalUpdateRequest(const TActorContext& ctx) {
        TThis::Become(&TThis::StateUpdate);
        const auto mode = MigrationEnabled && TableHelper.CanUpdateAccessTimeOnly(Partition->PartitionId)
            ? TTableHelper::EUpdateMode::AccessTimeOnly : TTableHelper::EUpdateMode::Auto;
        auto ev = TableHelper.MakeUpdateQueryRequest(Partition->PartitionId, SeqNo, ctx, MigrationAccessTime, mode);
        ctx.Send(NKqp::MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release());
    }

    void HandleUpdate(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev, const TActorContext& ctx) {
        auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "HandleUpdate",
            {"logPrefix", LOG_PREFIX},
            {"partitionPersisted", PartitionPersisted},
            {"status", record.GetYdbStatus()});

        if (record.GetYdbStatus() == Ydb::StatusIds::ABORTED) {
            if (!PartitionPersisted) {
                if (MigrationEnabled) {
                    RestartSelection(ctx);
                } else {
                    TableHelper.CloseKqpSession(ctx);
                    StartKqpSession(ctx);
                }
            } else if (MigrationEnabled) {
                MigrationAccessTime.reset();
                StartIdle();
            }
            return;
        }

        if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
            if (!PartitionPersisted) {
                ReplyError(ErrorCode::INITIALIZING, TStringBuilder() << "kqp error Marker# PQ51 : " <<  record, ctx);
            } else if (MigrationEnabled) {
                MigrationAccessTime.reset();
                StartIdle();
            }
            return;
        }

        if (!PartitionPersisted) {
            PartitionPersisted = true;
            // Use tx only for query after select. Updating AccessTime without transaction.
            TableHelper.CloseKqpSession(ctx);
            ReplyResult(ctx);
        }

        MigrationAccessTime.reset();
        StartIdle();
    }

    STATEFN(StateUpdate) {
        TRACE_EVENT(NKikimrServices::PQ_PARTITION_CHOOSER);
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvQueryResponse, HandleUpdate);
            SFunc(TEvents::TEvPoison, TThis::Die);
        }
    }

protected:
    void StartCheckPartitionRequest(const TActorContext &ctx) {
        TThis::Become(&TThis::StateCheckPartition);

        if (!Partition) {
            return ReplyError(TThis::PreferedPartition ? ErrorCode::WRITE_ERROR_PARTITION_INACTIVE : ErrorCode::INITIALIZING, "Partition not choosed", ctx);
        }

        PartitionHelper.Open(Partition->TabletId, ctx);
        PartitionHelper.SendCheckPartitionStatusRequest(Partition->PartitionId, "", ctx);
    }

    void Handle(NKikimr::TEvPQ::TEvCheckPartitionStatusResponse::TPtr& ev, const NActors::TActorContext& ctx) {
        PartitionHelper.Close(ctx);
        if (NKikimrPQ::ETopicPartitionStatus::Active == ev->Get()->Record.GetStatus()) {
            return SendUpdateRequests(ctx);
        }
        ReplyError(ErrorCode::INITIALIZING, TStringBuilder() << "Partition isn`t active", ctx);
    }

    STATEFN(StateCheckPartition) {
        TRACE_EVENT(NKikimrServices::PQ_PARTITION_CHOOSER);
        switch (ev->GetTypeRewrite()) {
            HFunc(NKikimr::TEvPQ::TEvCheckPartitionStatusResponse, Handle);
            HFunc(TEvTabletPipe::TEvClientConnected, HandleOwnership);
            HFunc(TEvTabletPipe::TEvClientDestroyed, HandleOwnership);
            SFunc(TEvents::TEvPoison, TThis::Die);
        }
    }

protected:
    void HandleOwnership(TEvTabletPipe::TEvClientConnected::TPtr& ev, const NActors::TActorContext& ctx) {
        auto msg = ev->Get();
        if (PartitionHelper.IsPipe(ev->Sender) && msg->Status != NKikimrProto::OK) {
            TableHelper.CloseKqpSession(ctx);
            ReplyError(ErrorCode::INITIALIZING, "Pipe closed", ctx);
        }
    }

    void HandleOwnership(TEvTabletPipe::TEvClientDestroyed::TPtr& ev, const NActors::TActorContext& ctx) {
        if (PartitionHelper.IsPipe(ev->Sender)) {
            TableHelper.CloseKqpSession(ctx);
            ReplyError(ErrorCode::INITIALIZING, "Pipe closed", ctx);
        }
    }

protected:
    void StartIdle() {
        TThis::Become(&TThis::StateIdle);
        YDB_LOG_DEBUG_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "Start idle",
            {"logPrefix", LOG_PREFIX});
    }

    void HandleIdle(TEvPartitionChooser::TEvRefreshRequest::TPtr&, const TActorContext& ctx) {
        if (PartitionPersisted) {
            SendUpdateRequests(ctx);
        }
    }

    STATEFN(StateIdle)  {
        TRACE_EVENT(NKikimrServices::PQ_PARTITION_CHOOSER);
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvPartitionChooser::TEvRefreshRequest, HandleIdle);
            SFunc(TEvents::TEvPoison, TThis::Die);
        }
    }


protected:
    void HandleDestroy(NKqp::TEvKqp::TEvCreateSessionResponse::TPtr& ev, const NActors::TActorContext& ctx) {
        TableHelper.Handle(ev, ctx);
        TThis::Die(ctx);
    }

    STATEFN(StateDestroying) {
        TRACE_EVENT(NKikimrServices::PQ_PARTITION_CHOOSER);
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvCreateSessionResponse, HandleDestroy);
        }
    }

protected:
    void ReplyResult(const NActors::TActorContext& ctx) {
        if (ResultWasSent) {
            return;
        }
        ResultWasSent = true;
        YDB_LOG_DEBUG_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "ReplyResult",
            {"logPrefix", LOG_PREFIX},
            {"partition", Partition->PartitionId},
            {"seqNo", SeqNo});
        Span.EndOk();
        Span = {};
        ctx.Send(Parent, new TEvPartitionChooser::TEvChooseResult(Partition->PartitionId, Partition->TabletId, SeqNo));
    }

    void ReplyError(ErrorCode code, TString&& errorMessage, const NActors::TActorContext& ctx) {
        YDB_LOG_INFO_COMP(NKikimrServices::PQ_PARTITION_CHOOSER, "Reply error",
            {"logPrefix", LOG_PREFIX},
            {"replyError", errorMessage});
        Span.EndError(errorMessage);
        ctx.Send(Parent, new TEvPartitionChooser::TEvChooseError(code, std::move(errorMessage)));

        TThis::Die(ctx);
    }


protected:
    const TActorId Parent;
    const TString SourceId;
    const std::optional<ui32> PreferedPartition;
    const std::shared_ptr<IPartitionChooser> Chooser;
    NWilson::TSpan Span;

    const TPartitionInfo* Partition = nullptr;

    TTableHelper TableHelper;
    TPartitionHelper<TPipeCreator> PartitionHelper;

    const TString LocalDatabase;
    bool MigrationEnabled = false;
    bool LocalTableCreationAttempted = false;
    std::unique_ptr<TTableHelper> SharedTableHelper;
    std::optional<ui64> MigrationAccessTime;

    bool PartitionPersisted = false;
    bool ResultWasSent = false;

    std::optional<ui64> SeqNo = 0;
};

#undef LOG_PREFIX

} // namespace NKikimr::NPQ::NPartitionChooser
