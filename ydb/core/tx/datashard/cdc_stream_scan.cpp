#include "cdc_stream_scan.h"
#include "change_record_body_serializer.h"
#include "datashard_impl.h"
#include "incr_restore_helpers.h"
#include "stream_scan_common.h"

#include <ydb/core/protos/datashard_config.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>

#include <ydb/library/aclib/user_context.h>

#include <util/generic/maybe.h>
#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr::NDataShard {

using namespace NActors;
using namespace NTable;
using namespace NTabletFlatExecutor;

void TCdcStreamScanManager::TStats::Serialize(NKikimrTxDataShard::TEvCdcStreamScanResponse_TStats& proto) const {
    proto.SetRowsProcessed(RowsProcessed);
    proto.SetBytesProcessed(BytesProcessed);
}

void TCdcStreamScanManager::Reset() {
    Scans.clear();
    TxIdToPathId.clear();
}

bool TCdcStreamScanManager::Load(NIceDb::TNiceDb& db) {
    using Schema = TDataShard::Schema;

    auto rowset = db.Table<Schema::CdcStreamScans>().Select();
    if (!rowset.IsReady()) {
        return false;
    }

    while (!rowset.EndOfSet()) {
        const auto streamPathId = TPathId(
            rowset.GetValue<Schema::CdcStreamScans::StreamOwnerId>(),
            rowset.GetValue<Schema::CdcStreamScans::StreamPathId>()
        );

        Y_ENSURE(!Scans.contains(streamPathId));
        auto& info = Scans[streamPathId];

        info.TablePathId = TPathId(
            rowset.GetValue<Schema::CdcStreamScans::TableOwnerId>(),
            rowset.GetValue<Schema::CdcStreamScans::TablePathId>()
        );

        info.SnapshotVersion = TRowVersion(
            rowset.GetValue<Schema::CdcStreamScans::SnapshotStep>(),
            rowset.GetValue<Schema::CdcStreamScans::SnapshotTxId>()
        );

        if (rowset.HaveValue<Schema::CdcStreamScans::LastKey>()) {
            info.LastKey.ConstructInPlace();
            Y_ENSURE(TSerializedCellVec::TryParse(rowset.GetValue<Schema::CdcStreamScans::LastKey>(), *info.LastKey));
        }

        info.Stats.RowsProcessed = rowset.GetValueOrDefault<Schema::CdcStreamScans::RowsProcessed>(0);
        info.Stats.BytesProcessed = rowset.GetValueOrDefault<Schema::CdcStreamScans::BytesProcessed>(0);

        if (!rowset.Next()) {
            return false;
        }
    }

    return true;
}

void TCdcStreamScanManager::Add(NTable::TDatabase& db, const TPathId& tablePathId, const TPathId& streamPathId,
        const TRowVersion& snapshotVersion)
{
    Y_ENSURE(!Scans.contains(streamPathId));
    auto& info = Scans[streamPathId];
    info.TablePathId = tablePathId;
    info.SnapshotVersion = snapshotVersion;

    NIceDb::TNiceDb nicedb(db);
    PersistAdd(nicedb, tablePathId, streamPathId, info);
}

void TCdcStreamScanManager::Forget(NTable::TDatabase& db, const TPathId& tablePathId, const TPathId& streamPathId) {
    NIceDb::TNiceDb nicedb(db);
    PersistRemove(nicedb, tablePathId, streamPathId);
}

void TCdcStreamScanManager::Enqueue(const TPathId& streamPathId, ui64 txId, ui64 scanId, const TActorId& replyTo) {
    Y_ENSURE(Scans.contains(streamPathId));
    auto& info = Scans.at(streamPathId);
    info.TxId = txId;
    info.ScanId = scanId;
    info.ReplyTo = replyTo;
    TxIdToPathId[txId] = streamPathId;
}

void TCdcStreamScanManager::Register(ui64 txId, const TActorId& actorId) {
    Y_ENSURE(TxIdToPathId.contains(txId));
    Scans[TxIdToPathId.at(txId)].ActorId = actorId;
}

void TCdcStreamScanManager::Complete(const TPathId& streamPathId) {
    auto it = Scans.find(streamPathId);
    if (it == Scans.end()) {
        return;
    }

    CompletedScans[streamPathId] = it->second.Stats;
    TxIdToPathId.erase(it->second.TxId);
    Scans.erase(it);
}

void TCdcStreamScanManager::Complete(ui64 txId) {
    Y_ENSURE(TxIdToPathId.contains(txId));
    Complete(TxIdToPathId.at(txId));
}

void TCdcStreamScanManager::Fail(ui64 txId) {
    Y_ENSURE(TxIdToPathId.contains(txId));
    auto& info = Scans.at(TxIdToPathId.at(txId));
    TxIdToPathId.erase(txId);
    info.TxId = 0;
    info.ScanId = 0;
    info.ActorId = {};
    info.ReplyTo = {};
}

bool TCdcStreamScanManager::IsCompleted(const TPathId& streamPathId) const {
    return CompletedScans.contains(streamPathId);
}

const TCdcStreamScanManager::TStats& TCdcStreamScanManager::GetCompletedStats(const TPathId& streamPathId) const {
    Y_ENSURE(CompletedScans.contains(streamPathId));
    return CompletedScans.at(streamPathId);
}

TCdcStreamScanManager::TScanInfo* TCdcStreamScanManager::Get(const TPathId& streamPathId) {
    return Scans.FindPtr(streamPathId);
}

const TCdcStreamScanManager::TScanInfo* TCdcStreamScanManager::Get(const TPathId& streamPathId) const {
    return Scans.FindPtr(streamPathId);
}

const TPathId& TCdcStreamScanManager::GetStreamPathId(ui64 txId) const {
    return TxIdToPathId.at(txId);
}

bool TCdcStreamScanManager::Has(const TPathId& streamPathId) const {
    return Scans.contains(streamPathId);
}

bool TCdcStreamScanManager::Has(ui64 txId) const {
    return TxIdToPathId.contains(txId);
}

ui32 TCdcStreamScanManager::Size() const {
    return Scans.size();
}

void TCdcStreamScanManager::PersistAdd(NIceDb::TNiceDb& db,
        const TPathId& tablePathId, const TPathId& streamPathId, const TScanInfo& info)
{
    using Schema = TDataShard::Schema;
    db.Table<Schema::CdcStreamScans>()
        .Key(tablePathId.OwnerId, tablePathId.LocalPathId, streamPathId.OwnerId, streamPathId.LocalPathId)
        .Update(
            NIceDb::TUpdate<Schema::CdcStreamScans::SnapshotStep>(info.SnapshotVersion.Step),
            NIceDb::TUpdate<Schema::CdcStreamScans::SnapshotTxId>(info.SnapshotVersion.TxId)
        );
}

void TCdcStreamScanManager::PersistRemove(NIceDb::TNiceDb& db,
        const TPathId& tablePathId, const TPathId& streamPathId)
{
    using Schema = TDataShard::Schema;
    db.Table<Schema::CdcStreamScans>()
        .Key(tablePathId.OwnerId, tablePathId.LocalPathId, streamPathId.OwnerId, streamPathId.LocalPathId)
        .Delete();
}

void TCdcStreamScanManager::PersistProgress(NIceDb::TNiceDb& db,
        const TPathId& tablePathId, const TPathId& streamPathId, const TScanInfo& info)
{
    using Schema = TDataShard::Schema;
    db.Table<Schema::CdcStreamScans>()
        .Key(tablePathId.OwnerId, tablePathId.LocalPathId, streamPathId.OwnerId, streamPathId.LocalPathId)
        .Update(
            NIceDb::TUpdate<Schema::CdcStreamScans::LastKey>(info.LastKey->GetBuffer()),
            NIceDb::TUpdate<Schema::CdcStreamScans::RowsProcessed>(info.Stats.RowsProcessed),
            NIceDb::TUpdate<Schema::CdcStreamScans::BytesProcessed>(info.Stats.BytesProcessed)
        );
}

class TDataShard::TTxCdcStreamScanProgress
    : public TTransactionBase<TDataShard>
    , protected TChangeRecordBodySerializer
{
    TDataShard::TEvPrivate::TEvCdcStreamScanProgress::TPtr Request;
    THolder<TDataShard::TEvPrivate::TEvCdcStreamScanContinue> Response;
    TVector<IDataShardChangeCollector::TChange> ChangeRecords;
    bool Reschedule = false;
    bool KeyedOperation = false;

    static TVector<TUpdateOp> MakeUpdates(TArrayRef<const TCell> cells, TArrayRef<const TTag> tags, TUserTable::TCPtr table) {
        TVector<TUpdateOp> updates(Reserve(cells.size()));

        Y_ENSURE(cells.size() == tags.size());
        for (TPos pos = 0; pos < cells.size(); ++pos) {
            const auto tag = tags.at(pos);
            auto it = table->Columns.find(tag);
            Y_ENSURE(it != table->Columns.end());
            updates.emplace_back(tag, ECellOp::Set, TRawTypeValue(cells.at(pos).AsRef(), it->second.Type.GetTypeId()));
        }

        return updates;
    }

    static TRowState MakeRow(TArrayRef<const TCell> cells) {
        TRowState row(cells.size());

        row.Touch(ERowOp::Upsert);
        for (TPos pos = 0; pos < cells.size(); ++pos) {
            row.Set(pos, ECellOp::Set, cells.at(pos));
        }

        return row;
    }

    ui64 TabletID() const {
        return Self->TabletID();
    }

public:
    explicit TTxCdcStreamScanProgress(TDataShard* self, TDataShard::TEvPrivate::TEvCdcStreamScanProgress::TPtr ev)
        : TBase(self)
        , Request(ev)
    {
    }

    TTxType GetTxType() const override { return TXTYPE_CDC_STREAM_SCAN_PROGRESS; }
    bool IsKeyedOperation() const override { return KeyedOperation; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        auto& ev = *Request->Get();
        if (Self->DatabaseReadOnly.GetStage() >= NKikimrTxDataShard::TDatabaseReadOnlyState::DRAIN_CDC) {
            return true;
        }
        const auto& tablePathId = ev.TablePathId;
        const auto& streamPathId = ev.StreamPathId;
        const auto& readVersion = ev.ReadVersion;
        const auto& valueTags = ev.ValueTags;

        YDB_LOG_DEBUG_CTX(ctx, "[CdcStreamScan] Processing CDC stream scan progress batch",
            {"tabletId", TabletID()},
            {"streamPathId", streamPathId},
            {"rowCount", ev.Rows.size()});

        if (!Self->GetUserTables().contains(tablePathId.LocalPathId)) {
            YDB_LOG_WARN_CTX(ctx, "[CdcStreamScan] CDC stream scan skipped: unknown table",
                {"tabletId", TabletID()},
                {"tablePathId", tablePathId});
            return true;
        }

        auto table = Self->GetUserTables().at(tablePathId.LocalPathId);

        auto it = table->CdcStreams.find(streamPathId);
        if (it == table->CdcStreams.end()) {
            YDB_LOG_WARN_CTX(ctx, "[CdcStreamScan] CDC stream scan skipped: unknown stream",
                {"tabletId", TabletID()},
                {"streamPathId", streamPathId});
            return true;
        }

        ChangeRecords.clear();

        if (!ev.ReservationCookie) {
            ev.ReservationCookie = Self->ReserveChangeQueueCapacity(ev.Rows.size());
        }

        if (!ev.ReservationCookie) {
            YDB_LOG_INFO_CTX(ctx, "[CdcStreamScan] CDC stream scan rescheduled: failed to reserve change queue capacity",
                {"tabletId", TabletID()});
            Reschedule = true;
            return true;
        }

        if (Self->GetFreeChangeQueueCapacity(ev.ReservationCookie) < ev.Rows.size()) {
            YDB_LOG_INFO_CTX(ctx, "[CdcStreamScan] CDC stream scan rescheduled: insufficient change queue capacity",
                {"tabletId", TabletID()});
            Reschedule = true;
            return true;
        }

        // Index delivery is intentionally stopped by READ_ONLY. Its backlog
        // must not consume the bounded capacity reserved for the finite CDC scan.
        const bool overflow = Self->IsDatabaseReadOnly()
            ? Self->GetDatabaseReadOnlyCdcQueueUsage().second >= AppData()->DataShardConfig.GetChangesQueueBytesLimit()
            : Self->CheckChangesQueueOverflow(ev.ReservationCookie);
        if (overflow) {
            YDB_LOG_INFO_CTX(ctx, "[CdcStreamScan] CDC stream scan rescheduled: change queue overflow",
                {"tabletId", TabletID()});
            Reschedule = true;
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        bool pageFault = false;

        for (const auto& [k, v] : ev.Rows) {
            const auto key = NStreamScan::MakeKey(k.GetCells(), table->KeyColumnTypes);
            const auto& keyTags = table->KeyColumnIds;

            TRowState row(0);
            TSelectStats stats;
            auto ready = txc.DB.Select(table->LocalTid, key, {}, row, stats, 0, readVersion);
            if (ready == EReady::Page) {
                pageFault = true;
            }

            if (pageFault || ready == EReady::Gone || stats.InvisibleRowSkips) {
                continue;
            }

            NKikimrChangeExchange::TDataChange body;
            switch (it->second.Mode) {
                case NKikimrSchemeOp::ECdcStreamModeKeysOnly:
                    SerializeUpdates(body, ERowOp::Upsert, key, keyTags, {});
                    break;
                case NKikimrSchemeOp::ECdcStreamModeUpdate:
                    SerializeUpdates(body, ERowOp::Upsert, key, keyTags, MakeUpdates(v.GetCells(), valueTags, table));
                    break;
                case NKikimrSchemeOp::ECdcStreamModeRestoreIncrBackup:
                    if (auto updates = NIncrRestoreHelpers::MakeRestoreUpdates(v.GetCells(), valueTags, table->Columns); updates) {
                        SerializeUpdates(body, ERowOp::Upsert, key, keyTags, *updates);
                    } else {
                        SerializeUpdates(body, ERowOp::Erase, key, keyTags, {});
                    }
                    break;
                case NKikimrSchemeOp::ECdcStreamModeNewImage:
                case NKikimrSchemeOp::ECdcStreamModeNewAndOldImages: {
                    const auto newImage = MakeRow(v.GetCells());
                    SerializeImages(body, ERowOp::Upsert, key, keyTags, nullptr, &newImage, valueTags);
                    break;
                }
                case NKikimrSchemeOp::ECdcStreamModeOldImage: {
                    const auto oldImage = MakeRow(v.GetCells());
                    SerializeImages(body, ERowOp::Upsert, key, keyTags, &oldImage, nullptr, valueTags);
                    break;
                }
                default:
                    Y_ENSURE(false, "Invalid stream mode: " << static_cast<ui32>(it->second.Mode));
            }

            auto recordPtr = TChangeRecordBuilder(TChangeRecord::EKind::CdcDataChange)
                .WithOrder(Self->AllocateChangeRecordOrder(db))
                .WithGroup(0)
                .WithStep(readVersion.Step)
                .WithTxId(readVersion.TxId)
                .WithPathId(streamPathId)
                .WithTableId(tablePathId)
                .WithSchemaVersion(table->GetTableSchemaVersion())
                .WithBody(body.SerializeAsString())
                .WithSource(TChangeRecord::ESource::InitialScan)
                .WithUserCtx(NACLib::TUserContextBuilder().WithUserSID(BUILTIN_ACL_CDC_INITIAL_SCAN).Build())
                .Build();

            const auto& record = *recordPtr;
            Self->PersistChangeRecord(db, record);

            ChangeRecords.push_back(IDataShardChangeCollector::TChange{
                .Order = record.GetOrder(),
                .Group = record.GetGroup(),
                .Step = record.GetStep(),
                .TxId = record.GetTxId(),
                .PathId = record.GetPathId(),
                .BodySize = record.GetBodySize(),
                .TableId = record.GetTableId(),
                .SchemaVersion = record.GetSchemaVersion(),
            });
        }

        if (pageFault) {
            return false;
        }

        if (ev.Rows) {
            const auto& [key, _] = ev.Rows.back();

            auto* info = Self->CdcStreamScanManager.Get(streamPathId);
            Y_ENSURE(info);

            info->LastKey = key;
            info->Stats = ev.Stats;
            Self->CdcStreamScanManager.PersistProgress(db, tablePathId, streamPathId, *info);
            KeyedOperation = true;
        }

        Response = MakeHolder<TDataShard::TEvPrivate::TEvCdcStreamScanContinue>();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Response) {
            YDB_LOG_INFO_CTX(ctx, "[CdcStreamScan] Enqueuing CDC stream scan change records",
                {"tabletId", TabletID()},
                {"changeRecordsCount", ChangeRecords.size()},
                {"streamPathId", Request->Get()->StreamPathId});

            Self->EnqueueChangeRecords(std::move(ChangeRecords), Request->Get()->ReservationCookie);
            ctx.Send(Request->Sender, Response.Release());
        } else if (Reschedule) {
            YDB_LOG_INFO_CTX(ctx, "[CdcStreamScan] CDC stream scan progress rescheduled",
                {"tabletId", TabletID()},
                {"streamPathId", Request->Get()->StreamPathId});

            // re-schedule tx
            ctx.TActivationContext::Schedule(TDuration::Seconds(1), Request->Forward(ctx.SelfID));
        }
    }

}; // TTxCdcStreamScanProgress

class TCdcStreamScan: public NActors::TActorWithExceptionHandler<IActorCallback>, public IScan {
    using TStats = TCdcStreamScanManager::TStats;

    using TLimits = NStreamScan::TLimits;
    using TBuffer = NStreamScan::TBuffer;

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TDataShard::TEvPrivate::TEvCdcStreamScanContinue, Handle);
        }
    }

    void Progress() {
        Stats.RowsProcessed += Buffer.Rows();
        Stats.BytesProcessed += Buffer.Bytes();

        Send(DataShardActorId, new TDataShard::TEvPrivate::TEvCdcStreamScanProgress(
            TablePathId, StreamPathId, ReadVersion, ValueTags, std::move(Buffer.Flush()), Stats
        ));
    }

    void Handle(TDataShard::TEvPrivate::TEvCdcStreamScanContinue::TPtr&) {
        Driver->Touch(NoMoreData ? EScan::Final : EScan::Feed);
    }

public:
    explicit TCdcStreamScan(const TDataShard* const self, ui64 txId,
            const TPathId& tablePathId, const TPathId& streamPathId, const TRowVersion& readVersion,
            const TVector<TTag>& valueTags, const TMaybe<TSerializedCellVec>& lastKey,
            const TStats& stats, const TLimits& limits)
        : TActorWithExceptionHandler(static_cast<TReceiveFunc>(&TCdcStreamScan::StateWork), NKikimrServices::TActivity::CDC_STREAM_SCAN_ACTOR)
        , DataShardActorId(self->SelfId())
        , TxId(txId)
        , TablePathId(tablePathId)
        , StreamPathId(streamPathId)
        , ReadVersion(readVersion)
        , ValueTags(valueTags)
        , LastKey(lastKey)
        , Limits(limits)
        , Driver(nullptr)
        , NoMoreData(false)
        , Stats(stats)
    {
    }

    void Describe(IOutputStream& o) const override {
        o << "CdcStreamScan {"
          << " TxId: " << TxId
          << " TablePathId: " << TablePathId
          << " StreamPathId: " << StreamPathId
        << " }";
    }

    IScan::TInitialState Prepare(IDriver* driver, TIntrusiveConstPtr<TScheme> scheme) override {
        TlsActivationContext->AsActorContext().RegisterWithSameMailbox(this);
        Driver = driver;
        Y_ENSURE(!LastKey || LastKey->GetCells().size() == scheme->Tags(true).size());
        return {EScan::Feed, {}};
    }

    void Registered(TActorSystem* sys, const TActorId&) override {
        sys->Send(DataShardActorId, new TDataShard::TEvPrivate::TEvCdcStreamScanRegistered(TxId, SelfId()));
    }

    EScan Seek(TLead& lead, ui64) override {
        if (LastKey) {
            lead.To(ValueTags, LastKey->GetCells(), ESeek::Upper);
        } else {
            lead.To(ValueTags, {}, ESeek::Lower);
        }

        return EScan::Feed;
    }

    EScan Feed(TArrayRef<const TCell> key, const TRow& row) override {
        Buffer.AddRow(key, *row);
        if (Buffer.Bytes() < Limits.BatchMaxBytes) {
            if (Buffer.Rows() < Limits.BatchMaxRows) {
                return EScan::Feed;
            }
        } else {
            if (Buffer.Rows() < Limits.BatchMinRows) {
                return EScan::Feed;
            }
        }

        Progress();
        return EScan::Sleep;
    }

    EScan Exhausted() override {
        NoMoreData = true;

        if (!Buffer) {
            return EScan::Final;
        }

        Progress();
        return EScan::Sleep;
    }

    TAutoPtr<IDestructable> Finish(EStatus) override {
        PassAway();
        return nullptr;
    }

    bool OnUnhandledException(const std::exception& exc) override {
        if (!Driver) {
            return false;
        }
        Driver->Throw(exc);
        return true;
    }

private:
    const TActorId DataShardActorId;
    const ui64 TxId;
    const TPathId TablePathId;
    const TPathId StreamPathId;
    const TRowVersion ReadVersion;
    const TVector<TTag> ValueTags;
    const TMaybe<TSerializedCellVec> LastKey;
    const TLimits Limits;

    IDriver* Driver;
    bool NoMoreData;
    TBuffer Buffer;
    TStats Stats;

}; // TCdcStreamScan

class TDataShard::TTxCdcStreamScanRun: public TTransactionBase<TDataShard> {
    TEvDataShard::TEvCdcStreamScanRequest::TPtr Request;
    THolder<IEventHandle> Response; // response to sender or forward to scanner

    template <typename... Args>
    THolder<IEventHandle> MakeResponse(const TActorContext& ctx, Args&&... args) const {
        return MakeHolder<IEventHandle>(Request->Sender, ctx.SelfID, new TEvDataShard::TEvCdcStreamScanResponse(
            Request->Get()->Record, Self->TabletID(), std::forward<Args>(args)...
        ));
    }

    ui64 TabletID() const {
        return Self->TabletID();
    }

public:
    explicit TTxCdcStreamScanRun(TDataShard* self, TEvDataShard::TEvCdcStreamScanRequest::TPtr ev)
        : TBase(self)
        , Request(ev)
    {
    }

    TTxType GetTxType() const override { return TXTYPE_CDC_STREAM_SCAN_RUN; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext&, const TActorContext& ctx) override {
        const auto& record = Request->Get()->Record;
        if (Self->DatabaseReadOnly.GetStage() >= NKikimrTxDataShard::TDatabaseReadOnlyState::DRAIN_CDC) {
            Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::BAD_REQUEST,
                "Database is frozen for CDC scan generation");
            return true;
        }

        YDB_LOG_DEBUG_CTX(ctx, "[CdcStreamScan] Handling CDC stream scan request",
            {"tabletId", TabletID()},
            {"requestRecord", record.ShortDebugString()});

        const auto tablePathId = TPathId::FromProto(record.GetTablePathId());
        if (!Self->GetUserTables().contains(tablePathId.LocalPathId)) {
            Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::BAD_REQUEST,
                TStringBuilder() << "Unknown table"
                    << ": tablePathId# " << tablePathId);
            return true;
        }

        auto table = Self->GetUserTables().at(tablePathId.LocalPathId);
        if (record.GetTableSchemaVersion() != table->GetTableSchemaVersion()) {
            Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::SCHEME_ERROR,
                TStringBuilder() << "Schema version mismatch"
                    << ": tablePathId# " << tablePathId
                    << ", got# " << record.GetTableSchemaVersion()
                    << ", expected# " << table->GetTableSchemaVersion());
            return true;
        }

        const auto streamPathId = TPathId::FromProto(record.GetStreamPathId());
        auto it = table->CdcStreams.find(streamPathId);
        if (it == table->CdcStreams.end()) {
            Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::SCHEME_ERROR,
                TStringBuilder() << "Unknown stream"
                    << ": tablePathId# " << tablePathId
                    << ", streamPathId# " << streamPathId);
            return true;
        }

        if (it->second.State != NKikimrSchemeOp::ECdcStreamStateScan) {
            Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::SCHEME_ERROR,
                TStringBuilder() << "Unexpected stream state"
                    << ": tablePathId# " << tablePathId
                    << ", streamPathId# " << streamPathId
                    << ", state# " << it->second.State);
            return true;
        }

        if (auto* info = Self->CdcStreamScanManager.Get(streamPathId)) {
            if (info->ScanId) {
                // Keep the current subscriber even while the scan is queued or its
                // actor has exited but ScanComplete has not been processed yet.
                info->ReplyTo = Request->Sender;
                Response = MakeResponse(ctx, info->ActorId
                    ? NKikimrTxDataShard::TEvCdcStreamScanResponse::IN_PROGRESS
                    : NKikimrTxDataShard::TEvCdcStreamScanResponse::ACCEPTED);
                info->Stats.Serialize(
                    *Response->Get<TEvDataShard::TEvCdcStreamScanResponse>()->Record.MutableStats());
                return true;
            }
        } else if (Self->CdcStreamScanManager.IsCompleted(streamPathId)) {
            Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE);
            Self->CdcStreamScanManager.GetCompletedStats(streamPathId).Serialize(
                *Response->Get<TEvDataShard::TEvCdcStreamScanResponse>()->Record.MutableStats());
            return true;
        } else if (Self->CdcStreamScanManager.Size()) {
            Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::OVERLOADED);
            return true;
        }

        if (!record.HasSnapshotStep()) {
            Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::BAD_REQUEST,
                "SnapshotStep was not specified");
            return true;
        }

        if (!record.HasSnapshotTxId()) {
            Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::BAD_REQUEST,
                "SnapshotTxId was not specified");
            return true;
        }

        const TSnapshotKey snapshotKey(tablePathId, record.GetSnapshotStep(), record.GetSnapshotTxId());
        if (!Self->SnapshotManager.FindAvailable(snapshotKey)) {
            Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::BAD_REQUEST,
                TStringBuilder() << "Snapshot was not found"
                    << ": key# " << snapshotKey.ToTuple());
            return true;
        }

        TVector<TTag> valueTags;
        if (it->second.Mode != NKikimrSchemeOp::ECdcStreamModeKeysOnly) {
            valueTags.reserve(table->Columns.size() - 1);
            for (const auto& [tag, column] : table->Columns) {
                if (!column.IsKey && !column.IsBuildInProgress) {
                    valueTags.push_back(tag);
                }
            }
        }

        const auto* info = Self->CdcStreamScanManager.Get(streamPathId);
        Y_ENSURE(info);

        auto* appData = AppData(ctx);
        const auto& taskName = appData->DataShardConfig.GetCdcInitialScanTaskName();
        const auto taskPrio = appData->DataShardConfig.GetCdcInitialScanTaskPriority();

        ui64 readAheadLo = appData->DataShardConfig.GetCdcInitialScanReadAheadLo();
        if (ui64 readAheadLoOverride = Self->GetCdcInitialScanReadAheadLoOverride(); readAheadLoOverride > 0) {
            readAheadLo = readAheadLoOverride;
        }

        ui64 readAheadHi = appData->DataShardConfig.GetCdcInitialScanReadAheadHi();
        if (ui64 readAheadHiOverride = Self->GetCdcInitialScanReadAheadHiOverride(); readAheadHiOverride > 0) {
            readAheadHi = readAheadHiOverride;
        }

        const auto snapshotVersion = TRowVersion(snapshotKey.Step, snapshotKey.TxId);
        Y_ENSURE(info->SnapshotVersion == snapshotVersion);

        // Note: cdc stream is added with a schema transaction and those wait for volatile txs
        Y_ENSURE(!Self->GetVolatileTxManager().HasVolatileTxsAtSnapshot(snapshotVersion));

        const ui64 localTxId = Self->NextTieBreakerIndex++;
        auto scan = MakeHolder<TCdcStreamScan>(Self, localTxId,
            tablePathId, streamPathId, snapshotVersion, valueTags, info->LastKey, info->Stats, record.GetLimits());
        const ui64 scanId = Self->QueueScan(table->LocalTid, scan.Release(), localTxId,
            TScanOptions()
                .SetResourceBroker(taskName, taskPrio)
                .SetReadAhead(readAheadLo, readAheadHi)
                .SetSnapshotRowVersion(snapshotVersion)
        );
        Self->CdcStreamScanManager.Enqueue(streamPathId, localTxId, scanId, Request->Sender);

        YDB_LOG_INFO_CTX(ctx, "[CdcStreamScan] Starting CDC stream scan",
            {"tabletId", TabletID()},
            {"streamPathId", streamPathId});

        Response = MakeResponse(ctx, NKikimrTxDataShard::TEvCdcStreamScanResponse::ACCEPTED);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Response) {
            ctx.Send(Response.Release());
        }
    }

}; // TTxCdcStreamScanRun

void TDataShard::Handle(TEvDataShard::TEvCdcStreamScanRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxCdcStreamScanRun(this, ev), ctx);
}

void TDataShard::Handle(TEvPrivate::TEvCdcStreamScanRegistered::TPtr& ev, const TActorContext& ctx) {
    if (!CdcStreamScanManager.Has(ev->Get()->TxId)) {
        YDB_LOG_WARN_CTX(ctx, "[CdcStreamScan] Ignoring CDC stream scan registration for unknown transaction",
            {"tabletId", TabletID()},
            {"txId", ev->Get()->TxId});
        return;
    }

    CdcStreamScanManager.Register(ev->Get()->TxId, ev->Get()->ActorId);
}

void TDataShard::Handle(TEvPrivate::TEvCdcStreamScanProgress::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxCdcStreamScanProgress(this, ev), ctx);
}

}


#undef YDB_LOG_THIS_FILE_COMPONENT
