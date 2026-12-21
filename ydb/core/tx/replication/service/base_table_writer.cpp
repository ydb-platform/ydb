#include "base_table_writer.h"
#include "json_change_record.h"
#include "service.h"
#include "worker.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/change_exchange/change_sender.h>
#include <ydb/core/change_exchange/util.h>
#include <ydb/core/tablet_flat/base/flat_row_eggs.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/replication/common/schema_change.h>
#include <ydb/core/tx/replication/ydb_proxy/topic_message.h>
#include <ydb/core/tx/scheme_cache/helpers.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/hash.h>
#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/set.h>
#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_SERVICE

namespace NKikimr::NReplication::NService {

class TTablePartitionWriter: public TActorBootstrapped<TTablePartitionWriter> {
    NActors::NStructuredLog::TStructuredMessage GetLogPrefix() const {
         return YDB_LOG_CREATE_MESSAGE(
            {"actorClassName", "TTablePartitionWriter"},
            {"actorActivityType", ActorActivityType()},
            {"selfId", SelfId()},
            {"tabletId", TabletId});
    }

    void GetProxyServices() {
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvGetProxyServicesRequest());
        Become(&TThis::StateGetProxyServices);
    }

    STATEFN(StateGetProxyServices) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorStateFunc", "StateGetProxyServices"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvGetProxyServicesResponse, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvTxUserProxy::TEvGetProxyServicesResponse::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        LeaderPipeCache = ev->Get()->Services.LeaderPipeCache;
        Ready();
    }

    void Ready() {
        Send(Parent, new NChangeExchange::TEvChangeExchangePrivate::TEvReady(TabletId));
        Become(&TThis::StateWaitingRecords);
    }

    STATEFN(StateWaitingRecords) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorStateFunc", "StateWaitingRecords"});
        switch (ev->GetTypeRewrite()) {
            hFunc(NChangeExchange::TEvChangeExchange::TEvRecords, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(NChangeExchange::TEvChangeExchange::TEvRecords::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        auto event = MakeHolder<TEvDataShard::TEvApplyReplicationChanges>();
        auto& tableId = *event->Record.MutableTableId();
        tableId.SetOwnerId(TableId.PathId.OwnerId);
        tableId.SetTableId(TableId.PathId.LocalPathId);
        tableId.SetSchemaVersion(TableId.SchemaVersion);
        event->Record.SetDatabaseName(Database);

        TString source;

        for (auto record : ev->Get()->Records) {
            Serializer->Serialize(record, *event->Record.AddChanges());

            if (!source) {
                source = record->GetSourceId();
            } else {
                Y_ABORT_UNLESS(source == record->GetSourceId());
            }
        }

        if (source) {
            event->Record.SetSource(source);
        }

        Send(LeaderPipeCache, new TEvPipeCache::TEvForward(event.Release(), TabletId, true, ++SubscribeCookie));
        Become(&TThis::StateWaitingStatus);
    }

    STATEFN(StateWaitingStatus) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorStateFunc", "StateWaitingStatus"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDataShard::TEvApplyReplicationChangesResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvDataShard::TEvApplyReplicationChangesResult::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& record = ev->Get()->Record;
        switch (record.GetStatus()) {
        case NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_OK:
            return Ready();
        default:
            YDB_LOG_ERROR("Apply result",
                {"status", static_cast<ui32>(record.GetStatus())},
                {"reason", static_cast<ui32>(record.GetReason())},
                {"error", record.GetErrorDescription()});
            if (Binary && record.GetReason() == NKikimrTxDataShard::TEvApplyReplicationChangesResult::REASON_OUTDATED_SCHEME) {
                // The destination may have finished an index build without a source DDL.
                // Tell the parent which version must not be used for the retry.
                return Leave(false, TableId.SchemaVersion);
            }
            if (IsHardError(record.GetReason())) {
                return Leave(true);
            } else {
                return DelayedLeave();
            }
        }
    }

    static bool IsHardError(NKikimrTxDataShard::TEvApplyReplicationChangesResult::EReason reason) {
        switch (reason) {
        case NKikimrTxDataShard::TEvApplyReplicationChangesResult::REASON_SCHEME_ERROR:
        case NKikimrTxDataShard::TEvApplyReplicationChangesResult::REASON_BAD_REQUEST:
        case NKikimrTxDataShard::TEvApplyReplicationChangesResult::REASON_UNEXPECTED_ROW_OPERATION:
            return true;
        default:
            return false;
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (TabletId == ev->Get()->TabletId && ev->Cookie == SubscribeCookie) {
            DelayedLeave();
        }
    }

    void DelayedLeave() {
        static constexpr TDuration delay = TDuration::MilliSeconds(50);
        Schedule(delay, new TEvents::TEvWakeup());
    }

    void Leave(bool hardError = false, ui64 rejectedVersion = 0) {
        YDB_LOG_INFO("Leave",
            {"hardError", hardError});

        Send(Parent, new NChangeExchange::TEvChangeExchangePrivate::TEvGone(TabletId, hardError), 0, rejectedVersion);
        PassAway();
    }

    void Unlink() {
        if (LeaderPipeCache) {
            Send(LeaderPipeCache, new TEvPipeCache::TEvUnlink(TabletId));
        }
    }

    void PassAway() override {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix());
        Unlink();
        TActorBootstrapped::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_TABLE_PARTITION_WRITER;
    }

    explicit TTablePartitionWriter(
            const TActorId& parent,
            const TString& database,
            ui64 tabletId,
            const TTableId& tableId,
            bool binary,
            THolder<IChangeRecordSerializer>&& serializer)
        : Parent(parent)
        , Database(database)
        , TabletId(tabletId)
        , TableId(tableId)
        , Binary(binary)
        , Serializer(std::move(serializer))
    {}

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix());
        GetProxyServices();
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorStateFunc", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            sFunc(TEvents::TEvWakeup, Leave);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const TString Database;
    const ui64 TabletId;
    const TTableId TableId;
    const bool Binary;

    TActorId LeaderPipeCache;
    ui64 SubscribeCookie = 0;
    THolder<IChangeRecordSerializer> Serializer;

}; // TTablePartitionWriter

class TLocalTableWriter
    : public TActor<TLocalTableWriter>
    , public NChangeExchange::TChangeSender
    , public NChangeExchange::IChangeSenderIdentity
    , public NChangeExchange::IChangeSenderPathResolver
    , public NChangeExchange::IChangeSenderFactory
    , private NSchemeCache::TSchemeCacheHelpers
{
    NActors::NStructuredLog::TStructuredMessage GetLogPrefix() const {
        return YDB_LOG_CREATE_MESSAGE(
            {"actorClassName", "LocalTableWriter"},
            {"actorActivityType", ActorActivityType()},
            {"selfId", SelfId()},
            {"tablePathId", TablePathId});
    }

    static TSerializedTableRange GetFullRange(ui32 keyColumnsCount) {
        TVector<TCell> fromValues(keyColumnsCount);
        TVector<TCell> toValues;
        return TSerializedTableRange(fromValues, true, toValues, false);
    }

    void LogCritAndLeave(const TString& error) {
        YDB_LOG_CRIT(error);
        Leave(TEvWorker::TEvGone::SCHEME_ERROR, error);
    }

    void LogWarnAndRetry(const TString& error) {
        YDB_LOG_WARN(error);
        Retry();
    }

    template <typename CheckFunc, typename FailFunc, typename T, typename... Args>
    bool Check(CheckFunc checkFunc, FailFunc failFunc, const T& subject, Args&&... args) {
        return checkFunc("writer", subject, std::forward<Args>(args)..., std::bind(failFunc, this, std::placeholders::_1));
    }

    template <typename T>
    bool CheckNotEmpty(const TAutoPtr<T>& result) {
        return Check(&TSchemeCacheHelpers::CheckNotEmpty<T>, &TThis::LogCritAndLeave, result);
    }

    template <typename T>
    bool CheckEntriesCount(const TAutoPtr<T>& result, ui32 expected) {
        return Check(&TSchemeCacheHelpers::CheckEntriesCount<T>, &TThis::LogCritAndLeave, result, expected);
    }

    template <typename T>
    bool CheckTableId(const T& entry, const TTableId& expected) {
        return Check(&TSchemeCacheHelpers::CheckTableId<T>, &TThis::LogCritAndLeave, entry, expected);
    }

    template <typename T>
    bool CheckEntrySucceeded(const T& entry) {
        if (BinarySourceSchema) {
            if constexpr (std::is_same_v<T, TNavigate::TEntry>) {
                if (entry.Status == TNavigate::EStatus::PathNotTable || entry.Status == TNavigate::EStatus::AccessDenied) {
                    return Check(&TSchemeCacheHelpers::CheckEntrySucceeded<T>, &TThis::LogCritAndLeave, entry);
                }
            } else if (entry.Status == TResolve::EStatus::TypeCheckError || entry.Status == TResolve::EStatus::AccessDenied
                || entry.Status == TResolve::EStatus::PathErrorNotExist)
            {
                return Check(&TSchemeCacheHelpers::CheckEntrySucceeded<T>, &TThis::LogCritAndLeave, entry);
            }
        }
        return Check(&TSchemeCacheHelpers::CheckEntrySucceeded<T>, &TThis::LogWarnAndRetry, entry);
    }

    template <typename T>
    bool CheckEntryKind(const T& entry, TNavigate::EKind expected) {
        return Check(&TSchemeCacheHelpers::CheckEntryKind<T>, &TThis::LogCritAndLeave, entry, expected);
    }

    void Registered(TActorSystem*, const TActorId&) override {
        ChangeServer = SelfId();
    }

    void Resolve() override {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix());
        ResolveTable();
    }

    bool IsResolving() const override {
        return Resolving;
    }

    bool IsResolved() const override {
        return KeyDesc && KeyDesc->GetPartitions();
    }

    void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
        Worker = ev->Sender;
        YDB_LOG_DEBUG("Handshake",
            {"worker", Worker});

        ResolveTable();
    }

    void ResolveTable() {
        Resolving = true;
        const auto generation = ++ResolveGeneration;

        auto request = MakeHolder<TNavigate>();
        request->DatabaseName = Database;

        auto& entry = request->ResultSet.emplace_back(MakeNavigateEntry(TablePathId, TNavigate::OpTable));
        if (BinarySourceSchema) {
            entry.SyncVersion = true;
        }
        Send(MakeSchemeCacheID(), new TEvNavigate(request.Release()), 0, generation);
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        if (ev->Cookie != ResolveGeneration) {
            return;
        }

        const auto& result = ev->Get()->Request;

        YDB_LOG_DEBUG("Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult",
            {"result", (result ? result->ToString(*AppData()->TypeRegistry) : "nullptr")});

        if (!CheckNotEmpty(result)) {
            return;
        }

        if (!CheckEntriesCount(result, 1)) {
            return;
        }

        const auto& entry = result->ResultSet.at(0);

        if (!CheckTableId(entry, TablePathId)) {
            return;
        }

        if (!CheckEntrySucceeded(entry)) {
            return;
        }

        if (!CheckEntryKind(entry, TNavigate::KindTable)) {
            return;
        }

        if (!entry.Self) {
            return LogCritAndLeave("Missing destination table metadata");
        }
        const auto& version = entry.Self->Info.GetVersion();
        const ui64 schemaVersion = version.GetTableSchemaVersion();
        if (BinarySourceSchema && schemaVersion <= RejectedSchemaVersion) {
            return LogCritAndLeave(TStringBuilder() << "Missing or stale destination schema version "
                << schemaVersion << ", expected a version above " << RejectedSchemaVersion);
        }
        if (TableVersion && TableVersion == version.GetGeneralVersion()
            && (!BinarySourceSchema || (Schema && Schema->Version == schemaVersion)))
        {
            Y_ABORT_UNLESS(Initialized);
            Resolving = false;
            return CreateSenders();
        }

        if (BinarySourceSchema && Schema && !RefreshingSchema && Schema->Version == schemaVersion) {
            return ResolveKeys(entry.TableId, ev->Cookie);
        }

        auto schema = MakeIntrusive<TLightweightSchema>();
        schema->Version = schemaVersion;

        TColumnSchema destination;
        destination.Version = schema->Version;
        auto& keyNames = destination.PrimaryKey;
        for (const auto& [id, column] : entry.Columns) {
            if (BinarySourceSchema) {
                if (id != column.Id) {
                    return LogCritAndLeave("Invalid destination column metadata");
                }
                destination.Columns.push_back({id, column.Name, NScheme::TypeName(column.PType, column.PTypeMod)});
            }
            if (column.KeyOrder >= 0) {
                if (static_cast<size_t>(column.KeyOrder) >= entry.Columns.size()) {
                    return LogCritAndLeave("Invalid destination key order");
                }
                if (schema->KeyColumns.size() <= static_cast<ui32>(column.KeyOrder)) {
                    schema->KeyColumns.resize(column.KeyOrder + 1);
                    keyNames.resize(column.KeyOrder + 1);
                }

                if (keyNames[column.KeyOrder]) {
                    return LogCritAndLeave("Duplicate destination key position");
                }
                keyNames[column.KeyOrder] = column.Name;
                schema->KeyColumns[column.KeyOrder] = column.PType;
            } else if (!BinarySourceSchema) {
                auto res = schema->ValueColumns.emplace(column.Name, TLightweightSchema::TColumn{
                    .Tag = column.Id,
                    .Type = column.PType,
                });
                if (!res.second) {
                    return LogCritAndLeave(TStringBuilder() << "Duplicate destination column '" << column.Name << "'");
                }
            }
        }

        if (BinarySourceSchema) {
            // Only a drained CDC barrier can advance the source. On a partition retry
            // the unchanged source and previous mapping pin every in-flight tag.
            const auto& current = LastAppliedSchema ? *LastAppliedSchema : *BinarySourceSchema;
            const auto& source = RefreshingSchema ? PendingSchemaChange->Schema : current;
            auto mapping = BuildMapping(Schema ? Schema->Mapping.Get() : nullptr, GetSourceColumns(source), destination);
            if (const auto* error = std::get_if<TString>(&mapping)) {
                return LogCritAndLeave(*error);
            }
            schema->Mapping = MakeHolder<TColumnMapping>(std::get<TColumnMapping>(std::move(mapping)));
        } else if (RefreshingSchema) {
            Y_ABORT_UNLESS(PendingSchemaChange);

            THashMap<TString, TString> expectedColumns;
            for (const auto& column : PendingSchemaChange->Schema.GetColumns()) {
                expectedColumns.emplace(column.GetName(), column.GetType());
            }

            for (const auto& [_, column] : entry.Columns) {
                const auto expected = expectedColumns.find(column.Name);
                if (expected == expectedColumns.end()
                    || expected->second != NScheme::TypeName(column.PType, column.PTypeMod))
                {
                    return LogWarnAndRetry("Refreshed table schema does not match CDC schema record");
                }
                expectedColumns.erase(expected);
            }

            const auto& expectedPrimaryKey = PendingSchemaChange->Schema.GetPrimaryKeyColumnNames();
            bool samePrimaryKey = keyNames.size() == static_cast<size_t>(expectedPrimaryKey.size());
            for (size_t i = 0; samePrimaryKey && i < keyNames.size(); ++i) {
                samePrimaryKey = keyNames[i] == expectedPrimaryKey[i];
            }
            if (expectedColumns || !samePrimaryKey) {
                return LogWarnAndRetry("Refreshed table schema does not match CDC schema record");
            }
        }

        Schema = schema;
        Parser->SetSchema(Schema);
        ResolveKeys(entry.TableId, ev->Cookie);
    }

    void ResolveKeys(const TTableId& tableId, ui64 generation) {
        KeyDesc = MakeHolder<TKeyDesc>(
            tableId,
            GetFullRange(Schema->KeyColumns.size()).ToTableRange(),
            TKeyDesc::ERowOperation::Update,
            Schema->KeyColumns,
            TVector<TKeyDesc::TColumnOp>()
        );

        TChangeSender::SetPartitionResolver(CreateResolverFn(*KeyDesc.Get()));
        auto request = MakeHolder<TResolve>();
        request->DatabaseName = Database;
        request->ResultSet.emplace_back(std::move(KeyDesc));
        Send(MakeSchemeCacheID(), new TEvResolve(request.Release()), 0, generation);
    }

    void Handle(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr& ev) {
        if (ev->Cookie != ResolveGeneration) {
            return;
        }

        const auto& result = ev->Get()->Request;

        YDB_LOG_DEBUG("Handle TEvTxProxySchemeCache::TEvResolveKeySetResult",
            {"result", (result ? result->ToString(*AppData()->TypeRegistry) : "nullptr")});

        if (!CheckNotEmpty(result)) {
            return;
        }

        if (!CheckEntriesCount(result, 1)) {
            return;
        }

        auto& entry = result->ResultSet.at(0);

        if (!entry.KeyDescription) {
            return LogCritAndLeave("Missing destination key description");
        }
        if (!CheckTableId(entry, TablePathId)) {
            return;
        }

        if (!CheckEntrySucceeded(entry)) {
            return;
        }

        if (!entry.KeyDescription->GetPartitions()) {
            return LogWarnAndRetry("Empty partitions");
        }

        TableVersion = entry.GeneralVersion;
        KeyDesc = std::move(entry.KeyDescription);
        CreateSenders(NChangeExchange::MakePartitionIds(KeyDesc->GetPartitions()));

        if (!Initialized) {
            YDB_LOG_DEBUG("Send handshake",
                {"worker", Worker});
            Send(Worker, new TEvWorker::TEvHandshake());
            Initialized = true;
        }

        Resolving = false;

        if (RefreshingSchema) {
            RefreshingSchema = false;
            Y_ABORT_UNLESS(PendingSchemaChange);
            Send(Worker, new TEvWorker::TEvSchemaChangeApplied(PendingSchemaChange->Schema));
            LastAppliedSchema = MakeHolder<NKikimrReplication::TSchemaChange>(PendingSchemaChange->Schema);
            PendingSchemaChange.Reset();
        }
    }

    IActor* CreateSender(ui64 partitionId) const override {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix());
        const auto tableId = TTableId(TablePathId, Schema->Version);
        return new TTablePartitionWriter(SelfId(), Database, partitionId, tableId, bool(BinarySourceSchema), Serializer->Clone());
    }

    void Handle(TEvWorker::TEvData::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        Y_ABORT_UNLESS(PendingRecords.empty());
        TVector<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords::TRecordInfo> records(::Reserve(ev->Get()->Records.size()));
        TSet<TRowVersion> versionsWithoutTxId;
        TMaybe<ui64> lastOffset;

        for (auto& r : ev->Get()->Records) {
            auto offset = r.GetOffset();
            if (BinarySourceSchema) {
                if (lastOffset && offset <= *lastOffset) {
                    return LogCritAndLeave("Out-of-order binary CDC offsets");
                }
                lastOffset = offset;
            }
            if (IndexBuild && offset < BuildProgress.GetOffset()) {
                continue; // Durable apply may be ahead of the CDC checkpoint.
            }

            auto& data = r.GetData();
            auto record = Parser->Parse(ev->Get()->Source, offset, std::move(data));

            TString error;
            NKikimrReplication::TSchemaChange schema;
            switch (Parser->ParseSchemaChange(*record, schema, error)) {
            case IChangeRecordParser::ESchemaChangeResult::Error:
                return LogCritAndLeave(TStringBuilder() << "Malformed CDC record: " << error);
            case IChangeRecordParser::ESchemaChangeResult::SchemaChange:
                // The worker must replay the schema record after the barrier
                // is released.  Keep its raw topic payload in InFlightData;
                PendingSchemaChange = MakeHolder<TEvWorker::TEvSchemaChange>(schema, offset);
                break;
            case IChangeRecordParser::ESchemaChangeResult::NotSchemaChange:
                break;
            }
            if (PendingSchemaChange) {
                if (IndexBuild) {
                    return LogCritAndLeave("Schema changes during replicated index build are not supported");
                }

                break;
            }

            if (Mode == EWriteMode::Consistent) {
                const auto version = TRowVersion(record->GetStep(), record->GetTxId());

                if (record->GetKind() == NChangeExchange::IChangeRecord::EKind::CdcHeartbeat) {
                    PendingHeartbeat = version;
                    if (IndexBuild) {
                        BuildProgress.SetOffset(offset + r.GetLogicalMessageCount());
                        version.ToProto(BuildProgress.MutableHeartbeat());
                        if (!BuildProgress.HasSwitchOffset()) {
                            BuildProgress.SetSwitchOffset(BuildProgress.GetOffset());
                            break;
                        }
                    }

                    continue;
                } else if (record->GetKind() != NChangeExchange::IChangeRecord::EKind::CdcDataChange) {
                    Y_ABORT("Unexpected record kind");
                }

                if (IndexBuild && (!BuildProgress.HasSwitchOffset() || offset < BuildProgress.GetSwitchOffset())) {
                    const auto maxVersion = Max(version, TRowVersion::FromProto(BuildProgress.GetMaxVersion()));
                    maxVersion.ToProto(BuildProgress.MutableMaxVersion());
                    BuildProgress.SetOffset(offset + r.GetLogicalMessageCount());
                    records.emplace_back(record->GetOrder(), TablePathId, record->GetBodySize());
                    Y_ABORT_UNLESS(PendingRecords.emplace(record->GetOrder(), std::move(record)).second);
                    continue;
                }

                if (auto it = TxIds.upper_bound(version);
                    !IndexBuild
                    && it != TxIds.end()
                    && TRowVersion::FromProto(it->second.GetBegin()) <= version)
                {
                    record->RewriteTxId(it->second.GetTxId());
                    if (PendingTxId.empty()) {
                        records.emplace_back(record->GetOrder(), TablePathId, record->GetBodySize());
                    } else {
                        BlockedRecords.insert(record->GetOrder());
                    }
                } else {
                    versionsWithoutTxId.insert(version);
                    PendingTxId.insert(record->GetOrder());
                }
            } else {
                records.emplace_back(record->GetOrder(), TablePathId, record->GetBodySize());
            }

            if (IndexBuild) {
                BuildProgress.SetOffset(offset + r.GetLogicalMessageCount());
            }

            Y_ABORT_UNLESS(PendingRecords.emplace(record->GetOrder(), std::move(record)).second);
        }

        if (versionsWithoutTxId) {
            Send(Worker, new TEvService::TEvGetTxId(versionsWithoutTxId));
        }

        if (records) {
            EnqueueRecords(std::move(records));
        } else if (PendingTxId.empty()) {
            Y_ABORT_UNLESS(PendingRecords.empty());

            FinishBatch();
        }
    }

    void Handle(TEvWorker::TEvTerminateWriter::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        Terminating = true;
        if (IsAllSendersReadyOrUninit()) {
            Leave(TEvWorker::TEvGone::DONE);
        }
    }

    void Handle(TEvService::TEvTxIdResult::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        TVector<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords::TRecordInfo> records;
        if (IndexBuild) {
            RewritePendingTxIds(ev->Get()->Record);
            if (PendingTxId.empty()) {
                // Replies can cross in flight at C. Preserve topic order by
                // draining the batch only after both scopes have answered.
                for (const auto offset : BlockedRecords) {
                    const auto& record = PendingRecords.at(offset);
                    records.emplace_back(offset, TablePathId, record->GetBodySize());
                }
                BlockedRecords.clear();
                if (!records.empty()) {
                    EnqueueRecords(std::move(records));
                }
            }

            return;
        }

        if (ev->Get()->Record.VersionTxIdsSize() && ev->Get()->Record.GetVersionTxIds(0).HasBegin()) {
            for (const auto& kv : ev->Get()->Record.GetVersionTxIds()) {
                TxIds.emplace(TRowVersion::FromProto(kv.GetVersion()), kv);
            }
            RewritePendingTxIds(ev->Get()->Record);

            for (auto it = BlockedRecords.begin();
                it != BlockedRecords.end()
                && (PendingTxId.empty() || *it < *PendingTxId.begin());)
            {
                Y_ABORT_UNLESS(PendingRecords.contains(*it));
                records.emplace_back(*it, TablePathId, PendingRecords.at(*it)->GetBodySize());
                it = BlockedRecords.erase(it);
            }

            if (records) {
                EnqueueRecords(std::move(records));
            }

            return;
        }

        for (const auto& kv : ev->Get()->Record.GetVersionTxIds()) {
            const auto version = TRowVersion::FromProto(kv.GetVersion());
            TxIds.emplace(version, kv);

            auto pendingIt = PendingTxId.begin();
            auto blockedIt = BlockedRecords.begin();

            auto processPending = [this, &records, &version, txId = kv.GetTxId()](auto& it) -> bool {
                Y_ABORT_UNLESS(PendingRecords.contains(*it));
                auto& record = PendingRecords.at(*it);

                const auto recordVersion = TRowVersion(record->GetStep(), record->GetTxId());
                if (recordVersion >= version) {
                    return false;
                }

                record->RewriteTxId(txId);
                records.emplace_back(record->GetOrder(), TablePathId, record->GetBodySize());

                it = PendingTxId.erase(it);
                return true;
            };

            auto processBlocked = [this, &records](auto& it) {
                Y_ABORT_UNLESS(PendingRecords.contains(*it));
                auto& record = PendingRecords.at(*it);

                records.emplace_back(record->GetOrder(), TablePathId, record->GetBodySize());

                it = BlockedRecords.erase(it);
            };

            while (pendingIt != PendingTxId.end() && blockedIt != BlockedRecords.end()) {
                if (*pendingIt < *blockedIt) {
                    if (!processPending(pendingIt)) {
                        break;
                    }
                } else {
                    processBlocked(blockedIt);
                }
            }

            if (blockedIt == BlockedRecords.end()) {
                for (; pendingIt != PendingTxId.end();) {
                    if (!processPending(pendingIt)) {
                        break;
                    }
                }
            }

            if (pendingIt == PendingTxId.end()) {
                for (; blockedIt != BlockedRecords.end();) {
                    processBlocked(blockedIt);
                }
            }
        }

        if (records) {
            EnqueueRecords(std::move(records));
        }
    }

    void RewritePendingTxIds(const NKikimrReplication::TEvTxIdResult& result) {
        TMap<TRowVersion, const NKikimrReplication::TEvTxIdResult::TVersionTxId*> endToAssignment;
        for (const auto& assignment : result.GetVersionTxIds()) {
            endToAssignment.emplace(TRowVersion::FromProto(assignment.GetVersion()), &assignment);
        }

        for (auto it = PendingTxId.begin(); it != PendingTxId.end();) {
            auto& record = PendingRecords.at(*it);
            const auto version = TRowVersion(record->GetStep(), record->GetTxId());
            const auto assignment = endToAssignment.upper_bound(version);
            if (assignment != endToAssignment.end()
                && TRowVersion::FromProto(assignment->second->GetBegin()) <= version)
            {
                record->RewriteTxId(assignment->second->GetTxId());
                BlockedRecords.insert(*it);
                it = PendingTxId.erase(it);
            } else {
                ++it;
            }
        }
    }

    void Handle(NChangeExchange::TEvChangeExchange::TEvRequestRecords::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        TVector<NChangeExchange::IChangeRecord::TPtr> records(::Reserve(ev->Get()->Records.size()));

        for (const auto& record : ev->Get()->Records) {
            auto it = PendingRecords.find(record.Order);
            Y_ABORT_UNLESS(it != PendingRecords.end());
            records.emplace_back(it->second);
        }

        ProcessRecords(std::move(records));
    }

    void Handle(NChangeExchange::TEvChangeExchange::TEvRemoveRecords::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        for (const auto& record : ev->Get()->Records) {
            PendingRecords.erase(record);
        }

        if (PendingRecords.empty() && PendingTxId.empty()) {
            FinishBatch();
        }
    }

    void Handle(TEvService::TEvIndexBuildProgressResult::TPtr& ev) {
        if (IndexBuild) {
            BuildProgress.CopyFrom(ev->Get()->Record.GetProgress());
        }
    }

    void FinishBatch() {
        if (IndexBuild) {
            PendingHeartbeat = TRowVersion::Min();
            auto progress = MakeHolder<TEvService::TEvIndexBuildProgress>();
            progress->Record.MutableProgress()->CopyFrom(BuildProgress);
            Send(Worker, std::move(progress));
            return;
        }

        if (const auto maxVersion = std::exchange(PendingHeartbeat, TRowVersion::Min())) {
            TxIds.erase(TxIds.begin(), TxIds.upper_bound(maxVersion));
            Send(Worker, new TEvService::TEvHeartbeat(maxVersion));
        }
        if (PendingSchemaChange) {
            Send(Worker, new TEvWorker::TEvSchemaChange(PendingSchemaChange->Schema, PendingSchemaChange->Offset));
        } else {
            Send(Worker, new TEvWorker::TEvPoll());
        }
    }

    void Handle(TEvService::TEvSchemaChangeResult::TPtr& ev) {
        if (!ev->Get()->Record.HasSchema()) {
            return LogCritAndLeave("Unexpected schema change result");
        }

        const auto& schema = ev->Get()->Record.GetSchema();
        if (!PendingSchemaChange) {
            if (LastAppliedSchema && IsSameSchemaChange(schema, *LastAppliedSchema)) {
                return;
            }
            return LogCritAndLeave("Unexpected schema change result");
        }

        if (!IsSameSchemaChange(schema, PendingSchemaChange->Schema)) {
            return LogCritAndLeave("Unexpected schema change result");
        }

        if (RefreshingSchema) {
            return; // duplicate controller release while the refresh is in flight
        }

        RefreshingSchema = true;
        // A restarted worker may already have the post-DDL destination version.
        // Requiring a newer version would park replay forever.
        TableVersion = 0;
        // Keep the last accepted identities until BuildMapping has succeeded.
        Parser->SetSchema({});
        KeyDesc.Reset();
        KillSenders();
        ResolveTable();
    }

    void Handle(NChangeExchange::TEvChangeExchangePrivate::TEvReady::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});
        OnReady(ev->Get()->PartitionId);

        if (Terminating && IsAllSendersReadyOrUninit()) {
            Leave(TEvWorker::TEvGone::DONE);
        }
    }

    void Handle(NChangeExchange::TEvChangeExchangePrivate::TEvGone::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        if (ev->Get()->HardError) {
            Leave(TEvWorker::TEvGone::SCHEME_ERROR, "Cannot apply changes");
        } else {
            if (BinarySourceSchema && ev->Cookie > RejectedSchemaVersion) {
                RejectedSchemaVersion = ev->Cookie;
                if (Resolving && Schema->Version <= RejectedSchemaVersion) {
                    // A concurrent partition lookup may predate the rejection.
                    ResolveTable();
                }
            }
            OnGone(ev->Get()->PartitionId);
        }
    }

    void Retry() {
        Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
    }

    template <typename... Args>
    void Leave(Args&&... args) {
        YDB_LOG_INFO("Leave");

        Send(Worker, new TEvWorker::TEvGone(std::forward<Args>(args)...));
        PassAway();
    }

    void PassAway() override {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix());
        KillSenders();
        TActor::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_LOCAL_TABLE_WRITER;
    }

    explicit TLocalTableWriter(
            EWriteMode mode,
            const TString& database,
            const TPathId& tablePathId,
            THolder<IChangeRecordParser>&& parser,
            THolder<IChangeRecordSerializer>&& serializer,
            std::function<NChangeExchange::IPartitionResolverVisitor*(const NKikimr::TKeyDesc&)>&& createResolverFn,
            const NKikimrReplication::TLocalTableWriterSettings* settings)
        : TActor(&TThis::StateWork)
        , TChangeSender(this, this, this, this, TActorId())
        , Mode(mode)
        , IndexBuild(settings && settings->GetIndexBuild())
        , Database(database)
        , TablePathId(tablePathId)
        , Parser(std::move(parser))
        , Serializer(std::move(serializer))
        , CreateResolverFn(std::move(createResolverFn))
    {
        if (settings && settings->HasBinarySourceSchema()) {
            BinarySourceSchema = MakeHolder<NKikimrReplication::TSchemaChange>(settings->GetBinarySourceSchema());
        }
        if (IndexBuild) {
            BuildProgress.CopyFrom(settings->GetIndexBuildProgress());
        }
    }

    TPathId GetChangeSenderIdentity() const override final {
        return TablePathId;
    }

    STFUNC(StateWork) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorStateFunc", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvWorker::TEvHandshake, Handle);
            hFunc(TEvWorker::TEvData, Handle);
            hFunc(TEvWorker::TEvTerminateWriter, Handle);
            hFunc(TEvService::TEvTxIdResult, Handle);
            hFunc(TEvService::TEvSchemaChangeResult, Handle);
            hFunc(TEvService::TEvIndexBuildProgressResult, Handle);
            hFunc(NChangeExchange::TEvChangeExchange::TEvRequestRecords, Handle);
            hFunc(NChangeExchange::TEvChangeExchange::TEvRemoveRecords, Handle);
            hFunc(NChangeExchange::TEvChangeExchangePrivate::TEvReady, Handle);
            hFunc(NChangeExchange::TEvChangeExchangePrivate::TEvGone, Handle);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvTxProxySchemeCache::TEvResolveKeySetResult, Handle);
            sFunc(TEvents::TEvWakeup, ResolveTable);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    mutable TMaybe<TString> LogPrefix;
    const EWriteMode Mode;
    bool IndexBuild = false;
    NKikimrReplication::TIndexBuildProgress BuildProgress;
    const TString Database;
    const TPathId TablePathId;
    THolder<IChangeRecordParser> Parser;
    THolder<IChangeRecordSerializer> Serializer;
    std::function<NChangeExchange::IPartitionResolverVisitor*(const NKikimr::TKeyDesc&)> CreateResolverFn;

    TActorId Worker;
    ui64 TableVersion = 0;
    ui64 RejectedSchemaVersion = 0;
    ui64 ResolveGeneration = 0;
    THolder<TKeyDesc> KeyDesc;
    TLightweightSchema::TCPtr Schema;
    bool Resolving = false;
    bool Initialized = false;
    bool Terminating = false;
    bool RefreshingSchema = false;

    THashMap<ui64, NChangeExchange::IChangeRecord::TPtr> PendingRecords;
    TMap<TRowVersion, NKikimrReplication::TEvTxIdResult::TVersionTxId> TxIds; // key is non-inclusive right hand edge
    TSet<ui64> PendingTxId;
    TSet<ui64> BlockedRecords;
    TRowVersion PendingHeartbeat = TRowVersion::Min();
    THolder<TEvWorker::TEvSchemaChange> PendingSchemaChange;
    THolder<NKikimrReplication::TSchemaChange> LastAppliedSchema;
    THolder<NKikimrReplication::TSchemaChange> BinarySourceSchema;

}; // TLocalTableWriter

IActor* CreateLocalTableWriter(
        const TString& database,
        const TPathId& tablePathId,
        THolder<IChangeRecordParser>&& parser,
        THolder<IChangeRecordSerializer>&& serializer,
        std::function<NChangeExchange::IPartitionResolverVisitor*(const NKikimr::TKeyDesc&)>&& createResolverFn,
        EWriteMode mode, const NKikimrReplication::TLocalTableWriterSettings* settings)
{
    return new TLocalTableWriter(mode, database, tablePathId, std::move(parser), std::move(serializer), std::move(createResolverFn), settings);
}

} // namespace NKikimr::NReplication::NService
