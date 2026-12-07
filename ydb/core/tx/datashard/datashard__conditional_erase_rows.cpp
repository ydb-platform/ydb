#include "datashard_distributed_erase.h"
#include "datashard_impl.h"
#include "erase_rows_condition.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/tablet_flat/flat_row_state.h>
#include <ydb/core/protos/datashard_config.pb.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/vector.h>
#include <util/stream/output.h>
#include <util/string/builder.h>
#include <yql/essentials/parser/pg_wrapper/postgresql/src/backend/catalog/pg_type_d.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

using namespace NActors;
using namespace NTable;

using TLimits = NKikimrTxDataShard::TEvConditionalEraseRowsRequest::TLimits;

class IEraserOps {
protected:
    struct TKey {
        TTag Tag = Max<TTag>();
        TPos Pos = Max<TPos>();
    };

    virtual TVector<TKey> MakeKeyOrder(TIntrusiveConstPtr<IScan::TScheme> scheme) const = 0;
    virtual TActorId CreateEraser() = 0;
    virtual void CloseEraser() = 0;
};

class TCondEraseScan: public NActors::TActorWithExceptionHandler<IActorCallback>, public IScan, public IEraserOps {
    struct TDataShardId {
        TActorId ActorId;
        ui64 TabletId;
    };

    class TSerializedKeys {
    public:
        explicit TSerializedKeys(
                ui32 bytesLimit = 500 * 1024,
                ui32 maxCount = 50000)
            : BytesLimit(bytesLimit)
            , MaxCount(maxCount)
            , Size(0)
        {
        }

        void Add(TString key) {
            Size += key.size();
            Keys.emplace_back(std::move(key));
        }

        void Clear() {
            Keys.clear();
            Size = 0;
        }

        TVector<TString>& GetKeys() {
            return Keys;
        }

        ui32 Count() const {
            return Keys.size();
        }

        ui32 Bytes() const {
            return Size;
        }

        bool CheckLimits() const {
            // The byte limit is strict: once it is reached we stop accumulating
            // keys, even if BatchMinKeys has not been reached yet. Otherwise a
            // batch of large keys (e.g. the indexed text column) could grow far
            // beyond the limit.
            return Size < BytesLimit && Count() < MaxCount;
        }

        // A single row is always accepted: it cannot be split any further.
        // Every next row must fit into the batch without exceeding the limits,
        // otherwise it starts the next batch.
        bool WouldExceed(ui32 extraBytes) const {
            return Count() > 0 && (Size + extraBytes > BytesLimit || Count() + 1 > MaxCount);
        }

        explicit operator bool() const {
            return Count();
        }

    private:
        const ui32 BytesLimit;
        const ui32 MaxCount;

        TVector<TString> Keys;
        ui32 Size;
    };

    struct TStats {
        TStats()
            : RowsProcessed(0)
            , RowsErased(0)
        {
            auto counters = GetServiceCounters(AppData()->Counters, "tablets")->GetSubgroup("subsystem", "erase_rows");

            MonProcessed = counters->GetCounter("Processed", true);
            MonErased = counters->GetCounter("Erased", true);
        }

        void IncProcessed() {
            ++RowsProcessed;
            *MonProcessed += 1;
        }

        void IncErased() {
            ++RowsErased;
            *MonErased += 1;
        }

        void ToProto(NKikimrTxDataShard::TEvConditionalEraseRowsResponse::TStats& stats) const {
            stats.SetRowsProcessed(RowsProcessed);
            stats.SetRowsErased(RowsErased);
        }

    private:
        ui64 RowsProcessed;
        ui64 RowsErased;
        ::NMonitoring::TDynamicCounters::TCounterPtr MonProcessed;
        ::NMonitoring::TDynamicCounters::TCounterPtr MonErased;
    };

    static TVector<TCell> MakeKeyCells(const TVector<TKey>& keyOrder, const TRow& row) {
        TVector<TCell> keyCells;

        for (const auto& key : keyOrder) {
            Y_ENSURE(key.Pos != Max<TPos>());
            Y_ENSURE(key.Pos < row.Size());
            keyCells.push_back(row.Get(key.Pos));
        }

        return keyCells;
    }

    static THolder<TEvDataShard::TEvEraseRowsRequest> MakeEraseRowsRequest(const TTableId& tableId,
            IEraseRowsCondition* condition, const TVector<TKey>& keyOrder, TVector<TString>& keys)
    {
        auto request = MakeHolder<TEvDataShard::TEvEraseRowsRequest>();

        request->Record.SetTableId(tableId.PathId.LocalPathId);
        request->Record.SetSchemaVersion(tableId.SchemaVersion);

        for (const auto& key : keyOrder) {
            Y_ENSURE(key.Tag != Max<TTag>());
            request->Record.AddKeyColumnIds(key.Tag);
        }

        for (TString& key : keys) {
            request->Record.AddKeyColumns(std::move(key));
        }

        condition->AddToRequest(request->Record);

        return request;
    }

    void SendEraseRowsRequest() {
        Send(CreateEraser(), MakeEraseRowsRequest(TableId, Condition.Get(), KeyOrder, SerializedKeys.GetKeys()));
        SerializedKeys.Clear();
    }

    void Reply(EStatus status = EStatus::Done) {
        auto response = MakeHolder<TEvDataShard::TEvConditionalEraseRowsResponse>();
        response->Record.SetTabletID(DataShard.TabletId);

        if (status != EStatus::Done) {
            response->Record.SetStatus(status == EStatus::Exception
                ? NKikimrTxDataShard::TEvConditionalEraseRowsResponse::ERASE_ERROR
                : NKikimrTxDataShard::TEvConditionalEraseRowsResponse::ABORTED);
        } else if (!Success) {
            response->Record.SetStatus(NKikimrTxDataShard::TEvConditionalEraseRowsResponse::ERASE_ERROR);
        } else if (!NoMoreData) {
            response->Record.SetStatus(NKikimrTxDataShard::TEvConditionalEraseRowsResponse::PARTIAL);
        } else {
            response->Record.SetStatus(NKikimrTxDataShard::TEvConditionalEraseRowsResponse::OK);
        }

        response->Record.SetErrorDescription(Error);
        Stats.ToProto(*response->Record.MutableStats());

        Send(ReplyTo, std::move(response));
    }

    void Handle(TEvDataShard::TEvEraseRowsResponse::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        Success = (record.GetStatus() == NKikimrTxDataShard::TEvEraseRowsResponse::OK);
        Error = record.GetErrorDescription();

        CloseEraser();

        if (NoMoreData || !Success) {
            Driver->Touch(EScan::Final);
        } else {
            Reply();
            Driver->Touch(EScan::Feed);
        }
    }

    void Handle(TEvDataShard::TEvConditionalEraseRowsRequest::TPtr& ev) {
        ReplyTo = ev->Sender;
        Reply();
    }

public:
    explicit TCondEraseScan(TDataShard* ds, const TActorId& replyTo,
        const TString& databaseName, const TTableId& tableId, ui64 txId,
        THolder<IEraseRowsCondition> condition, const TLimits& limits
    )
        : TActorWithExceptionHandler(static_cast<TReceiveFunc>(&TCondEraseScan::StateWork), NKikimrServices::TActivity::CONDITIONAL_ERASE_ROWS_SCAN_ACTOR)
        , DatabaseName(databaseName)
        , TableId(tableId)
        , DataShard{ds->SelfId(), ds->TabletID()}
        , ReplyTo(replyTo)
        , TxId(txId)
        , Condition(std::move(condition))
        , Driver(nullptr)
        , SerializedKeys(limits.GetBatchMaxBytes(), limits.GetBatchMaxKeys())
        , NoMoreData(false)
        , Success(true)
    {
    }

    void Describe(IOutputStream& o) const override {
        o << "CondEraseScan {"
          << " TableId: " << TableId
          << " TxId: " << TxId
        << " }";
    }

    IScan::TInitialState Prepare(IDriver* driver, TIntrusiveConstPtr<TScheme> scheme) override {
        TlsActivationContext->AsActorContext().RegisterWithSameMailbox(this);

        Driver = driver;
        Scheme = std::move(scheme);
        KeyOrder = MakeKeyOrder(Scheme); // fill tags

        // fill scan tags & positions in KeyOrder
        ScanTags = Condition->Tags();
        Y_ENSURE(ScanTags.size() == 1, "Multi-column conditions are not supported");

        THashMap<TTag, TPos> tagToPos;

        for (TPos pos = 0; pos < ScanTags.size(); ++pos) {
            Y_ENSURE(tagToPos.emplace(ScanTags.at(pos), pos).second);
        }

        for (auto& key : KeyOrder) {
            auto it = tagToPos.find(key.Tag);
            if (it == tagToPos.end()) {
                it = tagToPos.emplace(key.Tag, ScanTags.size()).first;
                ScanTags.push_back(key.Tag);
            }

            key.Pos = it->second;
        }

        Condition->Prepare(Scheme, 0);

        return {EScan::Feed, {}};
    }

    void Registered(TActorSystem* sys, const TActorId&) override {
        sys->Send(DataShard.ActorId, new TDataShard::TEvPrivate::TEvConditionalEraseRowsRegistered(TxId, SelfId()));
    }

    EScan Seek(TLead& lead, ui64) override {
        lead.To(ScanTags, {}, ESeek::Lower);
        return EScan::Feed;
    }

    EScan Feed(TArrayRef<const TCell>, const TRow& row) override {
        Stats.IncProcessed();
        if (!Condition->Check(row)) {
            return EScan::Feed;
        }

        Stats.IncErased();
        TString serializedKey = TSerializedCellVec::Serialize(MakeKeyCells(KeyOrder, row));
        if (SerializedKeys.WouldExceed(serializedKey.size())) {
            // Send the current batch and keep this row for the next one.
            SendEraseRowsRequest();
            SerializedKeys.Add(std::move(serializedKey));
            return EScan::Sleep;
        }

        SerializedKeys.Add(std::move(serializedKey));
        if (SerializedKeys.CheckLimits()) {
            return EScan::Feed;
        }

        SendEraseRowsRequest();
        return EScan::Sleep;
    }

    EScan Exhausted() override {
        NoMoreData = true;

        if (!SerializedKeys) {
            return EScan::Final;
        }

        SendEraseRowsRequest();
        return EScan::Sleep;
    }

    TAutoPtr<IDestructable> Finish(EStatus status) override {
        Reply(status);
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

    void PassAway() override {
        CloseEraser();
        IActor::PassAway();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDataShard::TEvEraseRowsResponse, Handle);
            hFunc(TEvDataShard::TEvConditionalEraseRowsRequest, Handle);
        }
    }

protected:
    TVector<TKey> MakeKeyOrder(TIntrusiveConstPtr<IScan::TScheme> scheme) const override {
        TVector<TKey> keyOrder;

        for (const auto& col : scheme->Cols) {
            if (!col.IsKey()) {
                continue;
            }

            if (keyOrder.size() < (col.Key + 1)) {
                keyOrder.resize(col.Key + 1);
            }

            keyOrder[col.Key].Tag = col.Tag;
        }

        return keyOrder;
    }

    TActorId CreateEraser() override {
        return DataShard.ActorId;
    }

    void CloseEraser() override {
        // nop
    }

protected:
    const TString DatabaseName;
    const TTableId TableId;

private:
    const TDataShardId DataShard;
    TActorId ReplyTo;
    const ui64 TxId;
    THolder<IEraseRowsCondition> Condition;

    IDriver* Driver;
    TIntrusiveConstPtr<TScheme> Scheme;
    TVector<TKey> KeyOrder;
    TVector<TTag> ScanTags;
    TSerializedKeys SerializedKeys;

    TStats Stats;
    bool NoMoreData;
    bool Success;
    TString Error;

}; // TCondEraseScan

class TIndexedCondEraseScan: public TCondEraseScan {
public:
    explicit TIndexedCondEraseScan(
            TDataShard* ds, const TActorId& replyTo,
            const TString& databaseName, const TTableId& tableId, ui64 txId,
            THolder<IEraseRowsCondition> condition, const TLimits& limits, TIndexes indexes,
            TVectorIndexes vectorIndexes, TFulltextIndexes fulltextIndexes)
        : TCondEraseScan(ds, replyTo, databaseName, tableId, txId, std::move(condition), limits)
        , Indexes(std::move(indexes))
        , VectorIndexes(std::move(vectorIndexes))
        , FulltextIndexes(std::move(fulltextIndexes))
    {
    }

protected:
    // Enrich key with indexed columns
    TVector<TKey> MakeKeyOrder(TIntrusiveConstPtr<IScan::TScheme> scheme) const override {
        auto keyOrder = TCondEraseScan::MakeKeyOrder(scheme);

        THashSet<TTag> keys;
        for (const auto& key : keyOrder) {
            keys.insert(key.Tag);
        }

        auto addColumn = [&](ui32 mainColumnId) {
            if (keys.contains(mainColumnId)) {
                return;
            }

            const TColInfo* col = scheme->ColInfo(mainColumnId);
            Y_ENSURE(col);
            Y_ENSURE(col->Tag == mainColumnId);

            keyOrder.emplace_back().Tag = col->Tag;
            keys.insert(col->Tag);
        };

        for (const auto& [_, keyMap] : Indexes) {
            for (const auto& [indexColumnId, mainColumnId] : keyMap) {
                Y_UNUSED(indexColumnId);
                addColumn(mainColumnId);
            }
        }

        for (const auto& index : VectorIndexes) {
            if (!index.EmbeddingColumnId) {
                continue;
            }

            addColumn(index.EmbeddingColumnId);
            for (const ui32 columnId : index.PrefixColumnIds) {
                addColumn(columnId);
            }
        }

        for (const auto& index : FulltextIndexes) {
            addColumn(index.TextColumnId);
            for (const ui32 columnId : index.PrefixColumnIds) {
                addColumn(columnId);
            }
            addColumn(index.DocIdColumnId);
        }

        return keyOrder;
    }

    TActorId CreateEraser() override {
        Y_ENSURE(!Eraser);
        Eraser = this->Register(CreateDistributedEraser(
            this->SelfId(), DatabaseName, TableId, Indexes, VectorIndexes, FulltextIndexes));
        return Eraser;
    }

    void CloseEraser() override {
        if (!Eraser) {
            return;
        }

        this->Send(std::exchange(Eraser, TActorId()), new TEvents::TEvPoisonPill());
    }

private:
    const TIndexes Indexes;
    const TVectorIndexes VectorIndexes;
    const TFulltextIndexes FulltextIndexes;

    TActorId Eraser;

}; // TIndexedCondEraseScan

static TLimits IndexedLimits(const TLimits& orig, const TVectorIndexes& vectorIndexes) {
    ui32 maxOverlap = 1;
    for (auto& index: vectorIndexes) {
        if (index.OverlapClusters > maxOverlap) {
            maxOverlap = index.OverlapClusters;
        }
    }
    if (maxOverlap > 1) {
        TLimits limits = orig;
        limits.SetBatchMaxBytes(orig.GetBatchMaxBytes() / maxOverlap);
        return limits;
    }
    return orig;
}

IScan* CreateCondEraseScan(
        TDataShard* ds, const TActorId& replyTo, const TString& databaseName, const TTableId& tableId, ui64 txId,
        THolder<IEraseRowsCondition> condition, const TLimits& limits, TIndexes indexes, TVectorIndexes vectorIndexes,
        TFulltextIndexes fulltextIndexes)
{
    Y_ENSURE(ds);
    Y_ENSURE(condition.Get());

    if (!indexes && vectorIndexes.empty() && fulltextIndexes.empty()) {
        return new TCondEraseScan(ds, replyTo, databaseName, tableId, txId, std::move(condition), limits);
    } else {
        auto indexedLimits = IndexedLimits(limits, vectorIndexes);
        return new TIndexedCondEraseScan(ds, replyTo, databaseName, tableId, txId, std::move(condition),
            indexedLimits, std::move(indexes), std::move(vectorIndexes), std::move(fulltextIndexes));
    }
}

static TIndexes GetIndexes(const NKikimrTxDataShard::TEvConditionalEraseRowsRequest& record) {
    TIndexes result;
    if (!record.IndexesSize()) {
        return result;
    }

    for (const auto& index : record.GetIndexes()) {
        TKeyMap keyMap(Reserve(index.KeyMapSize()));
        for (const auto& kv : index.GetKeyMap()) {
            keyMap.emplace_back(kv.GetIndexColumnId(), kv.GetMainColumnId());
        }

        result.emplace(TTableId(index.GetOwnerId(), index.GetPathId(), index.GetSchemaVersion()), std::move(keyMap));
    }

    return result;
}

static TVectorIndexes GetVectorIndexes(const NKikimrTxDataShard::TEvConditionalEraseRowsRequest& record) {
    TVectorIndexes result;
    result.reserve(record.VectorIndexesSize());

    for (const auto& index : record.GetVectorIndexes()) {
        TVectorIndexDescription description;
        description.TableId = TTableId(index.GetOwnerId(), index.GetPathId(), index.GetSchemaVersion());
        description.ParentColumnId = index.GetParentColumnId();
        description.EmbeddingColumnId = index.GetEmbeddingColumnId();
        description.PrefixColumnIds.assign(index.GetPrefixColumnIds().begin(), index.GetPrefixColumnIds().end());
        description.PrefixColumnNames.assign(index.GetPrefixColumnNames().begin(), index.GetPrefixColumnNames().end());
        description.LevelTablePath = index.GetLevelTablePath();
        description.PrefixTablePath = index.GetPrefixTablePath();
        description.Settings = index.GetSettings();
        description.OverlapClusters = index.GetOverlapClusters();
        description.OverlapRatio = index.GetOverlapRatio();

        description.KeyMap.reserve(index.KeyMapSize());
        for (const auto& kv : index.GetKeyMap()) {
            description.KeyMap.emplace_back(kv.GetIndexColumnId(), kv.GetMainColumnId());
        }

        result.push_back(std::move(description));
    }

    return result;
}

static void FillFulltextAuxTable(const NKikimrTxDataShard::TEvConditionalEraseRowsRequest::TFulltextAuxTable& src,
        std::optional<TFulltextAuxTable>& dst) {
    TFulltextAuxTable table;
    table.TableId = TTableId(src.GetOwnerId(), src.GetPathId(), src.GetSchemaVersion());
    table.KeyColumnIds.assign(src.GetKeyColumnIds().begin(), src.GetKeyColumnIds().end());
    table.ValueColumnIds.assign(src.GetValueColumnIds().begin(), src.GetValueColumnIds().end());
    dst = std::move(table);
}

static TFulltextIndexes GetFulltextIndexes(const NKikimrTxDataShard::TEvConditionalEraseRowsRequest& record) {
    TFulltextIndexes result;
    result.reserve(record.FulltextIndexesSize());

    for (const auto& index : record.GetFulltextIndexes()) {
        TFulltextIndexDescription description;
        description.TableId = TTableId(index.GetOwnerId(), index.GetPathId(), index.GetSchemaVersion());
        description.KeyColumnIds.assign(index.GetKeyColumnIds().begin(), index.GetKeyColumnIds().end());
        description.AddedColumnId = index.GetAddedColumnId();
        description.SegmentColumnId = index.GetSegmentColumnId();
        description.TextColumnId = index.GetTextColumnId();
        description.PrefixColumnIds.assign(index.GetPrefixColumnIds().begin(), index.GetPrefixColumnIds().end());
        description.DocIdColumnId = index.GetDocIdColumnId();
        description.DocIdTypeId = index.GetDocIdTypeId();
        description.TextTypeId = index.GetTextTypeId();
        description.Settings = index.GetSettings();
        description.WithFreq = index.GetWithFreq();
        if (index.HasDocsTable()) {
            FillFulltextAuxTable(index.GetDocsTable(), description.DocsTable);
        }
        if (index.HasStatsTable()) {
            FillFulltextAuxTable(index.GetStatsTable(), description.StatsTable);
        }
        description.GenSequencePath = index.GetGenSequencePath();

        result.push_back(std::move(description));
    }

    return result;
}

static bool CheckUnit(bool isDateType, NKikimrSchemeOp::TTTLSettings::EUnit unit, TString& error) {
    switch (unit) {
    case NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS:
    case NKikimrSchemeOp::TTTLSettings::UNIT_MILLISECONDS:
    case NKikimrSchemeOp::TTTLSettings::UNIT_MICROSECONDS:
    case NKikimrSchemeOp::TTTLSettings::UNIT_NANOSECONDS:
        if (isDateType) {
            error = "Unit cannot be specified for date type column";
            return false;
        } else {
            return true;
        }
    case NKikimrSchemeOp::TTTLSettings::UNIT_AUTO:
        if (isDateType) {
            return true;
        } else {
            error = "Unit should be specified for integral type column";
            return false;
        }
    default:
        error = TStringBuilder() << "Unknown unit: " << static_cast<ui32>(unit);
        return false;
    }
}

static bool CheckUnit(NScheme::TTypeInfo type, NKikimrSchemeOp::TTTLSettings::EUnit unit, TString& error) {
    switch (type.GetTypeId()) {
    case NScheme::NTypeIds::Date:
    case NScheme::NTypeIds::Datetime:
    case NScheme::NTypeIds::Timestamp:
    case NScheme::NTypeIds::Date32:
    case NScheme::NTypeIds::Datetime64:
    case NScheme::NTypeIds::Timestamp64:
        return CheckUnit(true, unit, error);

    case NScheme::NTypeIds::Uint32:
    case NScheme::NTypeIds::Uint64:
    case NScheme::NTypeIds::DyNumber:
        return CheckUnit(false, unit, error);

    case NScheme::NTypeIds::Pg:
        switch (NPg::PgTypeIdFromTypeDesc(type.GetPgTypeDesc())) {
            case DATEOID:
            case TIMESTAMPOID:
                return CheckUnit(true, unit, error);
            case INT4OID:
            case INT8OID:
                return CheckUnit(false, unit, error);
            default:
                error = "Unsupported PG type";
                return false;
        }
        break;

    default:
        error = TStringBuilder() << "Unsupported type: " << static_cast<ui32>(type.GetTypeId());
        return false;
    }
}

void TDataShard::Handle(TEvDataShard::TEvConditionalEraseRowsRequest::TPtr& ev, const TActorContext& ctx) {
    using TEvRequest = TEvDataShard::TEvConditionalEraseRowsRequest;
    using TEvResponse = TEvDataShard::TEvConditionalEraseRowsResponse;

    const auto& record = ev->Get()->Record;

    auto response = MakeHolder<TEvResponse>();
    response->Record.SetTabletID(TabletID());

    if (IsUserTableWriteBlocked()) {
        response->Record.SetStatus(TEvResponse::ProtoRecordType::BAD_REQUEST);
        response->Record.SetErrorDescription("Database or table is frozen for writes");
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
        return;
    }

    auto badRequest = [&record = response->Record](const TString& error) {
        record.SetStatus(TEvResponse::ProtoRecordType::BAD_REQUEST);
        record.SetErrorDescription(error);
    };

    const ui64 localPathId = record.GetTableId();
    if (GetUserTables().contains(localPathId)) {
        auto condition = record.GetConditionCase();

        if (condition && InFlightCondErase) {
            if (InFlightCondErase.Condition == condition && InFlightCondErase.IsActive()) {
                ctx.Send(ev->Forward(InFlightCondErase.ActorId));
            } else {
                if (InFlightCondErase.Condition != condition) {
                    response->Record.SetStatus(TEvResponse::ProtoRecordType::OVERLOADED);
                }

                ctx.Send(ev->Sender, std::move(response));
            }

            return;
        }

        TUserTable::TCPtr userTable = GetUserTables().at(localPathId);
        if (record.GetSchemaVersion() && userTable->GetTableSchemaVersion()
            && record.GetSchemaVersion() != userTable->GetTableSchemaVersion()) {

            response->Record.SetStatus(TEvResponse::ProtoRecordType::SCHEME_ERROR);
            response->Record.SetErrorDescription(TStringBuilder() << "Schema version mismatch"
                << ": got " << record.GetSchemaVersion()
                << ", expected " << userTable->GetTableSchemaVersion());
            ctx.Send(ev->Sender, std::move(response));
            return;
        }

        ui64 localTxId = 0;
        THolder<IScan> scan;

        switch (condition) {
            case TEvRequest::ProtoRecordType::kExpiration: {
                const ui32 columnId = record.GetExpiration().GetColumnId();
                auto column = userTable->Columns.find(columnId);

                if (column != userTable->Columns.end()) {
                    TString error;
                    if (!CheckUnit(column->second.Type, record.GetExpiration().GetColumnUnit(), error)) {
                        badRequest(error);
                    } else if (record.VectorIndexesSize() && !AppData()->FeatureFlags.GetEnableVectorIndexTtl()) {
                        badRequest("EnableVectorIndexTtl is disabled");
                    } else if (record.FulltextIndexesSize() && !AppData()->FeatureFlags.GetEnableFulltextIndexTtl()) {
                        badRequest("EnableFulltextIndexTtl is disabled");
                    } else {
                        localTxId = NextTieBreakerIndex++;
                        const auto tableId = TTableId(PathOwnerId, localPathId, record.GetSchemaVersion());
                        scan.Reset(CreateCondEraseScan(this, ev->Sender, record.GetDatabaseName(), tableId, localTxId,
                            THolder(CreateEraseRowsCondition(record)), record.GetLimits(), GetIndexes(record),
                            GetVectorIndexes(record), GetFulltextIndexes(record)));
                    }
                } else {
                    badRequest(TStringBuilder() << "Unknown column id: " << columnId);
                }
                break;
            }

            default:
                badRequest(TStringBuilder() << "Unknown condition: " << (ui32)condition);
                break;
        }

        if (scan) {
            const ui32 localTableId = userTable->LocalTid;
            Y_ENSURE(Executor()->Scheme().GetTableInfo(localTableId));

            auto* appData = AppData(ctx);
            const auto& taskName = appData->DataShardConfig.GetTtlTaskName();
            const auto taskPrio = appData->DataShardConfig.GetTtlTaskPriority();

            ui64 readAheadLo = appData->DataShardConfig.GetTtlReadAheadLo();
            if (ui64 readAheadLoOverride = GetTtlReadAheadLoOverride(); readAheadLoOverride > 0) {
                readAheadLo = readAheadLoOverride;
            }

            ui64 readAheadHi = appData->DataShardConfig.GetTtlReadAheadHi();
            if (ui64 readAheadHiOverride = GetTtlReadAheadHiOverride(); readAheadHiOverride > 0) {
                readAheadHi = readAheadHiOverride;
            }

            const ui64 scanId = QueueScan(localTableId, scan.Release(), localTxId,
                TScanOptions()
                    .SetResourceBroker(taskName, taskPrio)
                    .SetReadAhead(readAheadLo, readAheadHi)
                    .SetReadPrio(TScanOptions::EReadPrio::Low)
            );
            InFlightCondErase.Enqueue(localTxId, scanId, condition);
        }
    } else {
        badRequest(TStringBuilder() << "Unknown table id: " << localPathId);
    }

    ctx.Send(ev->Sender, std::move(response));
}

void TDataShard::Handle(TEvPrivate::TEvConditionalEraseRowsRegistered::TPtr& ev, const TActorContext& ctx) {
    if (!InFlightCondErase || InFlightCondErase.TxId != ev->Get()->TxId) {
        YDB_LOG_WARN_CTX(ctx, "Unknown conditional erase actor registered",
            {"tabletId", TabletID()});
        return;
    }

    InFlightCondErase.ActorId = ev->Get()->ActorId;
}

} // NDataShard
} // NKikimr

Y_DECLARE_OUT_SPEC(, NKikimrTxDataShard::TEvEraseRowsResponse::EStatus, stream, value) {
    stream << NKikimrTxDataShard::TEvEraseRowsResponse_EStatus_Name(value);
}

Y_DECLARE_OUT_SPEC(, NKikimrTxDataShard::TEvConditionalEraseRowsResponse::EStatus, stream, value) {
    stream << NKikimrTxDataShard::TEvConditionalEraseRowsResponse_EStatus_Name(value);
}


#undef YDB_LOG_THIS_FILE_COMPONENT
