#include "build_index_scan_manager.h"
#include "common_helper.h"

#include "../datashard_impl.h"
#include "../const.h"
#include "../range_ops.h"
#include "../scan_common.h"
#include "../upload_stats.h"
#include "../buffer_data.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/datashard_config.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tablet_flat/flat_row_state.h>

#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>
#include <ydb/core/tx/sequenceproxy/public/events.h>

#include <yql/essentials/public/issue/yql_issue_message.h>

#include <ydb/library/generated_columns/row_program.h>

#include <ydb/core/ydb_convert/ydb_convert.h>
#include <ydb/core/ydb_convert/table_description.h>

#include <util/generic/algorithm.h>
#include <util/generic/bitops.h>
#include <util/string/builder.h>

#include <deque>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BUILD_INDEX

namespace NKikimr::NDataShard {

static std::shared_ptr<NTxProxy::TUploadTypes> BuildTypes(const TUserTable& tableInfo,
    const NKikimrIndexBuilder::TColumnBuildSettings& buildSettings)
{
    Y_ENSURE(buildSettings.columnSize() > 0);
    auto result = std::make_shared<NTxProxy::TUploadTypes>();
    result->reserve(tableInfo.KeyColumnIds.size() + buildSettings.columnSize());

    for (const auto& keyColId : tableInfo.KeyColumnIds) {
        const auto& it = tableInfo.Columns.at(keyColId);
        Ydb::Type type;
        NScheme::ProtoFromTypeInfo(it.Type, type);
        if (type.has_pg_type()) {
            type.mutable_pg_type()->set_type_modifier(it.TypeMod);
        }
        result->emplace_back(it.Name, type);
    }
    for (size_t i = 0; i < buildSettings.columnSize(); i++) {
        const auto& column = buildSettings.column(i);
        const auto& type = column.default_from_literal().type();
        result->emplace_back(column.GetColumnName(), type.has_optional_type() ? type.optional_type().item() : type);
    }
    return result;
}

static std::shared_ptr<NTxProxy::TUploadTypes> BuildTypes(const TUserTable& tableInfo,
    TProtoColumnsCRef indexColumns, TProtoColumnsCRef dataColumns)
{
    auto types = GetAllTypes(tableInfo);

    auto result = std::make_shared<NTxProxy::TUploadTypes>();
    result->reserve(indexColumns.size() + dataColumns.size());

    for (const auto& colName : indexColumns) {
        Ydb::Type type;
        NScheme::ProtoFromTypeInfo(types.at(colName), type);
        result->emplace_back(colName, type);
    }
    for (const auto& colName : dataColumns) {
        Ydb::Type type;
        NScheme::ProtoFromTypeInfo(types.at(colName), type);
        result->emplace_back(colName, type);
    }
    return result;
}

bool BuildExtraColumns(TVector<TCell>& cells, const NKikimrIndexBuilder::TColumnBuildSettings& buildSettings,
    TString& err, TMemoryPool& valueDataPool)
{
    cells.clear();
    cells.reserve(buildSettings.columnSize());
    for (size_t i = 0; i < buildSettings.columnSize(); i++) {
        const auto& column = buildSettings.column(i);

        auto& back = cells.emplace_back();

        if (!column.default_from_sequence().empty()) {
            // Sequence-default columns are filled per-row in Feed() from TEvNextValResult.
            continue;
        }

        NScheme::TTypeInfo typeInfo;
        i32 typeMod = -1;
        Ydb::StatusIds::StatusCode status;

        if (column.default_from_literal().type().has_pg_type()) {
            typeMod = column.default_from_literal().type().pg_type().typmod();
        }

        TString unusedtm;
        if (!ExtractColumnTypeInfo(typeInfo, unusedtm, column.default_from_literal().type(), status, err)) {
            return false;
        }

        if (!CellFromProtoVal(typeInfo, typeMod, &column.default_from_literal().value(), false, back, err, valueDataPool)) {
            return false;
        }
    }

    return true;
}

template <NKikimrServices::TActivity::EType Activity>
class TBuildScanUpload: public NActors::TActorWithExceptionHandler<TActor<TBuildScanUpload<Activity>>>, public NTable::IScan {
    using TThis = TBuildScanUpload<Activity>;
    using TBase = NActors::TActorWithExceptionHandler<TActor<TThis>>;

protected:
    const TIndexBuildScanSettings ScanSettings;

    const ui64 BuildIndexId;
    const TString DatabaseName;
    const TString TargetTable;
    const TScanRecord::TSeqNo SeqNo;

    const ui64 DataShardId;
    const TActorId ProgressActorId;

    TTags ScanTags;                                             // first: columns we scan, order as in IndexTable
    std::shared_ptr<NTxProxy::TUploadTypes> UploadColumnsTypes; // columns types we upload to indexTable
    NTxProxy::EUploadRowsMode UploadMode;

    const TTags KeyColumnIds;
    const TVector<NScheme::TTypeInfo> KeyTypes;

    const TSerializedTableRange TableRange;
    const TSerializedTableRange RequestedRange;

    IDriver* Driver = nullptr;

    TBufferData ReadBuf;
    TBufferData WriteBuf;
    TSerializedCellVec LastUploadedKey;
    NKikimrIndexBuilder::TMeteringStats AcknowledgedMetering;

    TActorId Uploader;
    ui32 RetryCount = 0;

    TUploadMonStats Stats = TUploadMonStats("tablets", "build_index_upload");
    TUploadStatus UploadStatus;

    const bool DisableChangeCollection;
    std::optional<NTxProxy::TColumnBuildTarget> ColumnBuild;

    TBuildScanUpload(ui64 buildIndexId,
                     const TString& databaseName,
                     const TString& target,
                     const TScanRecord::TSeqNo& seqNo,
                     ui64 dataShardId,
                     const TActorId& progressActorId,
                     const TSerializedTableRange& range,
                     const TUserTable& tableInfo,
                     const TIndexBuildScanSettings& scanSettings,
                     bool disableChangeCollection)
        : TBase(&TThis::StateWork)
        , ScanSettings(scanSettings)
        , BuildIndexId(buildIndexId)
        , DatabaseName(databaseName)
        , TargetTable(target)
        , SeqNo(seqNo)
        , DataShardId(dataShardId)
        , ProgressActorId(progressActorId)
        , KeyColumnIds(tableInfo.KeyColumnIds)
        , KeyTypes(tableInfo.KeyColumnTypes)
        , TableRange(tableInfo.Range)
        , RequestedRange(range)
        , DisableChangeCollection(disableChangeCollection) {
    }

    EScan FlushIfNeeded() {
        if (!ReadBuf.HasReachedLimits(ScanSettings)) {
            return EScan::Feed;
        }

        if (!WriteBuf.IsEmpty()) {
            return EScan::Sleep;
        }

        ReadBuf.FlushTo(WriteBuf);

        Upload();

        return EScan::Feed;
    }

public:
    static constexpr auto ActorActivityType() {
        return Activity;
    }

    ~TBuildScanUpload() override = default;

    TInitialState Prepare(IDriver* driver, TIntrusiveConstPtr<TScheme>) override {
        TActivationContext::AsActorContext().RegisterWithSameMailbox(this);

        YDB_LOG_INFO("Scan actor prepared",
            {"debug", Debug()});

        Driver = driver;

        return {EScan::Feed, {}};
    }

    EScan Seek(TLead& lead, ui64 seq) override {
        YDB_LOG_TRACE("Seek",
            {"seekSequence", seq},
            {"debug", Debug()});
        if (seq) {
            if (!WriteBuf.IsEmpty()) {
                return EScan::Sleep;
            }

            if (!ReadBuf.IsEmpty()) {
                ReadBuf.FlushTo(WriteBuf);
                Upload();
                return EScan::Sleep;
            }

            if (UploadStatus.IsNone()) {
                UploadStatus.StatusCode = Ydb::StatusIds::SUCCESS;
                UploadStatus.Issues.AddIssue(NYql::TIssue("Shard or requested range is empty"));
            }

            return EScan::Final;
        }

        auto scanRange = Intersect(KeyTypes, RequestedRange.ToTableRange(), TableRange.ToTableRange());

        if (scanRange.From) {
            auto seek = scanRange.InclusiveFrom ? NTable::ESeek::Lower : NTable::ESeek::Upper;
            lead.To(ScanTags, scanRange.From, seek);
        } else {
            lead.To(ScanTags, {}, NTable::ESeek::Lower);
        }

        if (scanRange.To) {
            lead.Until(scanRange.To, scanRange.InclusiveTo);
        }

        return EScan::Feed;
    }

    TAutoPtr<IDestructable> Finish(const std::exception& exc) final
    {
        UploadStatus.Issues.AddIssue(NYql::TIssue(TStringBuilder()
            << "Scan failed " << exc.what()));
        return Finish(EStatus::Exception);
    }

    TAutoPtr<IDestructable> Finish(EStatus status) override {
        if (Uploader) {
            this->Send(Uploader, new TEvents::TEvPoisonPill);
            Uploader = {};
        }

        TAutoPtr<TEvDataShard::TEvBuildIndexProgressResponse> progress = new TEvDataShard::TEvBuildIndexProgressResponse;
        FillScanResponseCommonFields(*progress, BuildIndexId, DataShardId, SeqNo);

        if (status == EStatus::Exception) {
            progress->Record.SetStatus(NKikimrIndexBuilder::EBuildStatus::BUILD_ERROR);
        } else if (status != EStatus::Done) {
            progress->Record.SetStatus(NKikimrIndexBuilder::EBuildStatus::ABORTED);
        } else if (!UploadStatus.IsSuccess()) {
            progress->Record.SetStatus(NKikimrIndexBuilder::EBuildStatus::BUILD_ERROR);
        } else {
            progress->Record.SetStatus(NKikimrIndexBuilder::EBuildStatus::DONE);
        }

        UploadStatusToMessage(progress->Record);

        if (ColumnBuild) {
            // Durable terminal replies repair missing or reordered transient progress.
            progress->Record.MutableMeteringStats()->CopyFrom(AcknowledgedMetering);
            if (!LastUploadedKey.GetBuffer().empty()) {
                progress->Record.SetLastKeyAck(LastUploadedKey.GetBuffer());
            }
        }

        if (progress->Record.GetStatus() == NKikimrIndexBuilder::DONE) {
            YDB_LOG_NOTICE("Scan completed successfully",
                {"debug", Debug()},
                {"progressRecord", progress->Record.ShortDebugString()});
        } else {
            YDB_LOG_ERROR("Scan failed",
                {"debug", Debug()},
                {"progressRecord", progress->Record.ShortDebugString()});
        }
        this->Send(ProgressActorId, progress.Release());

        Driver = nullptr;
        this->PassAway();
        return nullptr;
    }

    bool OnUnhandledException(const std::exception& exc) override {
        if (!Driver) {
            return false;
        }
        Driver->Throw(exc);
        return true;
    }

    void UploadStatusToMessage(NKikimrTxDataShard::TEvBuildIndexProgressResponse& msg) {
        msg.SetUploadStatus(UploadStatus.StatusCode);
        NYql::IssuesToMessage(UploadStatus.Issues, msg.MutableIssues());
    }

    void Describe(IOutputStream& out) const override {
        out << Debug();
    }

    TString Debug() const {
        return TStringBuilder() << "TBuildIndexScan TabletId: " << DataShardId << " Id: " << BuildIndexId
            << ", requested range: " << DebugPrintRange(KeyTypes, RequestedRange.ToTableRange(), *AppData()->TypeRegistry)
            << ", last acked point: " << DebugPrintPoint(KeyTypes, LastUploadedKey.GetCells(), *AppData()->TypeRegistry)
            << " " << Stats.ToString()
            << " " << UploadStatus.ToString();
    }

    EScan PageFault() override {
        YDB_LOG_TRACE("Page fault, flushing read buffer to upload buffer",
            {"readBufferEmpty", ReadBuf.IsEmpty()},
            {"writeBufferEmpty", WriteBuf.IsEmpty()},
            {"debug", Debug()});

        if (!ReadBuf.IsEmpty() && WriteBuf.IsEmpty()) {
            ReadBuf.FlushTo(WriteBuf);
            Upload();
        }

        return EScan::Feed;
    }

protected:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTxUserProxy::TEvUploadRowsResponse, Handle);
            CFunc(TEvents::TSystem::Wakeup, HandleWakeup);
            default:
                YDB_LOG_ERROR("Unexpected event in scan actor",
                    {"eventType", ev->GetTypeRewrite()},
                    {"eventDetails", ev->ToString()});
        }
    }

    virtual void HandleWakeup(const NActors::TActorContext& /*ctx*/) {
        YDB_LOG_DEBUG("Retrying row upload",
            {"debug", Debug()});

        if (!WriteBuf.IsEmpty()) {
            RetryUpload();
        }
    }

    void Handle(TEvTxUserProxy::TEvUploadRowsResponse::TPtr& ev, const TActorContext& ctx) {
        YDB_LOG_DEBUG("Received row upload response",
            {"debug", Debug()},
            {"uploaderActorId", Uploader},
            {"senderActorId", ev->Sender});

        if (Uploader) {
            Y_ENSURE(Uploader == ev->Sender,
                       "Mismatch"
                           << " Uploader: " << Uploader.ToString()
                           << " ev->Sender: " << ev->Sender.ToString());
            // The uploader has replied and is about to die, so a new one may be
            // registered for the next batch.
            Uploader = {};
        } else {
            Y_ENSURE(Driver == nullptr);
            return;
        }

        UploadStatus.StatusCode = ev->Get()->Status;
        UploadStatus.Issues.AddIssues(ev->Get()->Issues);

        if (UploadStatus.IsSuccess()) {
            HandleSuccessfulUpload();
            return;
        }

        if (RetryCount < ScanSettings.GetMaxBatchRetries() && UploadStatus.IsRetriable()) {
            YDB_LOG_NOTICE("Row upload failed with retriable error",
                {"debug", Debug()});

            ctx.Schedule(GetRetryWakeupTimeoutBackoff(RetryCount), new TEvents::TEvWakeup());
            return;
        }

        YDB_LOG_NOTICE("Row upload failed, aborting scan",
            {"debug", Debug()});

        Driver->Touch(EScan::Final);
    }

    void HandleSuccessfulUpload() {
        Stats.Aggr(WriteBuf.GetRows(), WriteBuf.GetRowCellBytes());
        LastUploadedKey = WriteBuf.ExtractLastKey();

        //send progress
        TAutoPtr<TEvDataShard::TEvBuildIndexProgressResponse> progress = new TEvDataShard::TEvBuildIndexProgressResponse;
        FillScanResponseCommonFields(*progress, BuildIndexId, DataShardId, SeqNo);

        // TODO(mbkkt) ReleaseBuffer isn't possible, we use LastUploadedKey for logging
        progress->Record.SetLastKeyAck(LastUploadedKey.GetBuffer());
        progress->Record.SetRowsDelta(WriteBuf.GetRows());
        // TODO: use GetRowCellBytes method?
        progress->Record.SetBytesDelta(WriteBuf.GetBufferBytes());
        if (const auto& readBytes = WriteBuf.GetReadBytes()) {
            AcknowledgedMetering.SetUploadRows(AcknowledgedMetering.GetUploadRows() + WriteBuf.GetRows());
            AcknowledgedMetering.SetUploadBytes(AcknowledgedMetering.GetUploadBytes() + WriteBuf.GetBufferBytes());
            AcknowledgedMetering.SetReadRows(AcknowledgedMetering.GetReadRows() + WriteBuf.GetRows());
            AcknowledgedMetering.SetReadBytes(AcknowledgedMetering.GetReadBytes() + *readBytes);
            progress->Record.MutableMeteringStats()->CopyFrom(AcknowledgedMetering);
        }

        WriteBuf.Clear();

        progress->Record.SetStatus(NKikimrIndexBuilder::EBuildStatus::IN_PROGRESS);
        UploadStatusToMessage(progress->Record);

        this->Send(ProgressActorId, progress.Release());

        if (ReadBuf.HasReachedLimits(ScanSettings)) {
            ReadBuf.FlushTo(WriteBuf);
            Upload();
        }

        Driver->Touch(EScan::Feed);
    }

    void RetryUpload() {
        Upload(true);
    }

    void Upload(bool isRetry = false) {
        if (Uploader) {
            // Only one upload may be in flight: WriteBuf is not cleared until the
            // current uploader replies, and a late reply from a superseded uploader
            // would trip the sender check in Handle().
            YDB_LOG_DEBUG("Upload already in flight, skipping",
                {"uploaderActorId", Uploader},
                {"isRetry", isRetry},
                {"debug", Debug()});
            return;
        }

        if (isRetry) {
            ++RetryCount;
        } else {
            RetryCount = 0;
        }

        YDB_LOG_DEBUG("Uploading row batch",
            {"lastKey", DebugPrintPoint(KeyTypes, WriteBuf.GetLastKey().GetCells(), *AppData()->TypeRegistry)},
            {"debug", Debug()});

        IActor* actor;
        if (ColumnBuild) {
            actor = NTxProxy::CreateUploadColumnBuild(this->SelfId(), DatabaseName, TargetTable,
                UploadColumnsTypes, WriteBuf.GetRowsData(), *ColumnBuild);
        } else {
            actor = NTxProxy::CreateUploadRowsInternal(this->SelfId(), DatabaseName, TargetTable,
                UploadColumnsTypes, WriteBuf.GetRowsData(), UploadMode,
                true /*writeToPrivateTable*/, true /*writeToIndexImplTable*/,
                DisableChangeCollection);
        }

        Uploader = this->Register(actor, TMailboxType::HTSwap, AppData()->BatchPoolId);
    }
};

class TBuildIndexScan final: public TBuildScanUpload<NKikimrServices::TActivity::BUILD_INDEX_SCAN_ACTOR> {
    const NTable::TPos TargetDataColumnPos; // position of first data column in target table

public:
    TBuildIndexScan(ui64 buildIndexId,
                    const TString& databaseName,
                    const TString& target,
                    const TScanRecord::TSeqNo& seqNo,
                    ui64 dataShardId,
                    const TActorId& progressActorId,
                    const TSerializedTableRange& range,
                    TProtoColumnsCRef targetIndexColumns,
                    TProtoColumnsCRef targetDataColumns,
                    const TUserTable& tableInfo,
                    const TIndexBuildScanSettings& scanSettings)
        : TBuildScanUpload(buildIndexId, databaseName, target, seqNo, dataShardId, progressActorId, range, tableInfo, scanSettings, false)
        , TargetDataColumnPos(targetIndexColumns.size()) {
        ScanTags = BuildTags(tableInfo, targetIndexColumns, targetDataColumns);
        UploadColumnsTypes = BuildTypes(tableInfo, targetIndexColumns, targetDataColumns);
        UploadMode = NTxProxy::EUploadRowsMode::WriteToTableShadow;
    }

    EScan Feed(TArrayRef<const TCell> key, const TRow& row) final {
        const auto rowCells = *row;
        ReadBuf.AddRow(rowCells.Slice(0, TargetDataColumnPos), rowCells.Slice(TargetDataColumnPos), key);
        return FlushIfNeeded();
    }
};

class TGeneratedColumnScan final
    : public TBuildScanUpload<NKikimrServices::TActivity::BUILD_COLUMNS_SCAN_ACTOR>
{
    struct TInputColumn {
        size_t Position;
        bool Key;
    };

    const NKikimrConfig::TGeneratedColumnBuildConfig Config;
    const ui64 MaxSerializedKeyBytes = NLimits::MaxWriteKeySize + sizeof(ui16) + KeyTypes.size() * sizeof(ui32);

    struct TProgram {
        TString Bytecode;
        TVector<NGeneratedColumns::TRowColumn> InputSchema;
        NGeneratedColumns::TRowColumn OutputSchema;
        TVector<TInputColumn> InputColumns;
        std::unique_ptr<NGeneratedColumns::IRowProgram> Evaluator;
    };

    TVector<TProgram> Programs;
    TVector<TCell> InputCells;

public:
    TGeneratedColumnScan(ui64 buildIndexId,
                         const TString& databaseName,
                         const TString& target,
                         const TScanRecord::TSeqNo& seqNo,
                         ui64 dataShardId,
                         const TActorId& progressActorId,
                         const TSerializedTableRange& range,
                         const NKikimrIndexBuilder::TColumnBuildSettings& columnBuildSettings,
                         const TUserTable& tableInfo,
                         const TColumnsTags& tags,
                         const TIndexBuildScanSettings& scanSettings)
        : TBuildScanUpload(buildIndexId, databaseName, target, seqNo, dataShardId, progressActorId, range, tableInfo, scanSettings, true)
        , Config(AppData()->DataShardConfig.GetGeneratedColumnBuild()) {
        ColumnBuild = NTxProxy::TColumnBuildTarget{buildIndexId, {}, dataShardId};

        if (!Config.GetMaxInputRowBytes() || !Config.GetMaxResultRowBytes()
            || Config.GetProgramMemoryLimitBytes() < static_cast<ui64>(columnBuildSettings.columnSize())) {
            SetBuildError("Generated column build limits must be positive for every program");
            return;
        }

        ui64 bytecodeBytes = 0;
        THashMap<NTable::TTag, size_t> scanPositions;
        Programs.reserve(columnBuildSettings.columnSize());
        for (const auto& column : columnBuildSettings.column()) {
            bytecodeBytes += column.GetGeneratedProgram().size();
            if (bytecodeBytes > Config.GetMaxProgramBytes()) {
                SetBuildError("Generated column programs exceed the configured byte limit");
                return;
            }

            const auto id = column.GetColumnId();
            ColumnBuild->ColumnIds.push_back(id);
            auto& program = Programs.emplace_back();
            program.Bytecode = column.GetGeneratedProgram();
            program.OutputSchema = MakeColumnSchema(tableInfo.Columns.at(id));
            for (const auto& name : column.default_from_expression().GetDependencyColumnNames()) {
                const auto inputId = tags.at(name);
                program.InputSchema.push_back(MakeColumnSchema(tableInfo.Columns.at(inputId)));
                const size_t keyPosition = FindIndex(KeyColumnIds, inputId);
                if (keyPosition < KeyColumnIds.size()) {
                    program.InputColumns.push_back({keyPosition, true});
                } else {
                    const auto [it, inserted] = scanPositions.emplace(inputId, ScanTags.size());
                    if (inserted) {
                        ScanTags.push_back(inputId);
                    }
                    program.InputColumns.push_back({it->second, false});
                }
            }
        }

        UploadColumnsTypes = BuildTypes(tableInfo, columnBuildSettings);
    }

    EScan Seek(TLead& lead, ui64 seq) override {
        if (!Programs.back().Evaluator && (!UploadStatus.IsNone() || !PreparePrograms())) {
            return EScan::Final;
        }

        return TBuildScanUpload::Seek(lead, seq);
    }

    bool ReportPreparationError(NKikimrTxDataShard::TEvBuildIndexProgressResponse& response) {
        if (UploadStatus.IsNone()) {
            return false;
        }

        response.SetStatus(NKikimrIndexBuilder::BUILD_ERROR);
        UploadStatusToMessage(response);
        return true;
    }

private:
    bool PreparePrograms() {
        const TAlignedPagePoolCounters counters(AppData()->Counters, "generated_column_backfill");
        const auto memoryLimit = Config.GetProgramMemoryLimitBytes() / Programs.size();
        for (auto& program : Programs) {
            auto result = NGeneratedColumns::PrepareRowProgram(program.Bytecode, program.InputSchema,
                program.OutputSchema, *AppData()->FunctionRegistry, memoryLimit, &counters);
            program.Bytecode = {};

            if (!result.Program) {
                UploadStatus.StatusCode = Ydb::StatusIds::BAD_REQUEST;
                UploadStatus.Issues.AddIssues(result.Issues);
                return false;
            }

            program.Evaluator = std::move(result.Program);
            InputCells.reserve(program.InputColumns.size());
        }
        return true;
    }

    EScan Feed(TArrayRef<const TCell> key, const TRow& row) final {
        const auto cells = *row;
        const auto inputLimit = Config.GetMaxInputRowBytes();
        const auto keyBytes = TSerializedCellVec::SerializedSize(key);
        if (keyBytes > MaxSerializedKeyBytes) {
            SetBuildError("Generated column input exceeds the maximum supported row key size");
            return EScan::Final;
        }

        const auto inputBytes = keyBytes
            + (cells.empty() ? 0 : TSerializedCellVec::SerializedSize(cells));
        if (inputBytes > inputLimit) {
            SetBuildError(TStringBuilder() << "Generated column input exceeds the backfill row limit of " << inputLimit << " bytes");
            return EScan::Final;
        }

        try {
            auto result = Evaluate(key, cells, keyBytes);
            const auto uploadCellBytes = CountRowCellBytes(key, {}) + result.CellBytes;
            const auto readCellBytes = CountRowCellBytes(key, cells);
            ReadBuf.AddRow(TSerializedCellVec(key), std::move(result.Serialized), uploadCellBytes, readCellBytes);
        } catch (const TMemoryLimitExceededException&) {
            SetBuildError("Generated column evaluation exceeded its memory limit");
            return EScan::Final;
        } catch (...) {
            SetBuildError(TStringBuilder() << "Scan failed " << CurrentExceptionMessage());
            return EScan::Final;
        }

        return FlushIfNeeded();
    }

private:
    static NGeneratedColumns::TRowColumn MakeColumnSchema(const TUserTable::TUserColumn& column) {
        return {column.Name, column.Type, column.NotNull, column.TypeMod};
    }

    NGeneratedColumns::TRowProgramValue Evaluate(TConstArrayRef<TCell> key, TConstArrayRef<TCell> cells, ui64 keyBytes) {
        const auto limit = Config.GetMaxResultRowBytes();
        Y_ENSURE(keyBytes < limit, "Generated column result exceeds the backfill result limit of " << limit << " bytes");

        const auto evaluate = [&](TProgram& program, ui64 budget) {
            InputCells.clear();
            for (const auto& column : program.InputColumns) {
                InputCells.push_back((column.Key ? key : cells)[column.Position]);
            }
            return program.Evaluator->Evaluate(InputCells, budget);
        };

        ui64 remaining = limit - keyBytes;
        if (Programs.size() == 1) {
            return evaluate(Programs.front(), remaining);
        }

        TVector<TString> buffers;
        TVector<TCell> output;
        buffers.reserve(Programs.size());
        output.reserve(Programs.size());
        ui64 cellBytes = 0;
        for (auto& program : Programs) {
            auto result = evaluate(program, remaining);
            // The final vector has one cell-count header shared by all results.
            remaining -= result.Serialized.size() - sizeof(ui16);
            cellBytes += result.CellBytes;
            buffers.push_back(std::move(result.Serialized));
            output.push_back(TSerializedCellVec::ExtractCell(buffers.back(), 0));
        }
        return {TSerializedCellVec::Serialize(output), cellBytes};
    }

    void SetBuildError(const TString& issue) {
        UploadStatus.StatusCode = Ydb::StatusIds::BAD_REQUEST;
        UploadStatus.Issues.AddIssue(issue);
    }
};

class TBuildColumnsScan final: public TBuildScanUpload<NKikimrServices::TActivity::BUILD_COLUMNS_SCAN_ACTOR> {
    TVector<TCell> Value;
    TString ValueSerialized;
    ui32 SequenceRetryCount = 0;

    struct TSequenceColumn {
        size_t ColumnIdx;
        TString SequencePath;
        bool BitReverse = false;
        std::deque<ui64> Buffer;
        ui32 InFlight = 0;
        ui64 LastValue = 0; // stable storage for the TCell::Make pointer
    };
    TVector<TSequenceColumn> SequenceColumns;
    bool ScanWaitingForSequences = false;

    // When Feed cannot make progress because the sequence buffer is empty, we copy
    // the current row's key here and return EScan::Sleep. The flat-scan framework
    // calls Iter->Next() before each Feed, so on resume the iterator has already
    // advanced past this row. We drain PendingKeys from HandleNextVal (or below in
    // Feed if values are now available) so the row is not lost.
    //
    // Multiple keys can pile up if the scan is woken from a non-sequence source
    // (e.g. TEvUploadRowsResponse) while the sequence buffer is still empty: every
    // such wake-up advances Iter past another row, and each must be remembered.
    std::deque<TSerializedCellVec> PendingKeys;

    // True iff Exhausted() was called while PendingKeys was non-empty. We returned
    // Sleep instead of Reset so the scan would not finalize before those rows had
    // a chance to be written. Cleared and the driver re-touched once the queue is
    // drained.
    bool ExhaustedWaitingForDrain = false;

    static constexpr ui32 SequenceBatchTarget = 256;

public:
    TBuildColumnsScan(ui64 buildIndexId,
                      const TString& databaseName,
                      const TString& target,
                      const TScanRecord::TSeqNo& seqNo,
                      ui64 dataShardId,
                      const TActorId& progressActorId,
                      const TSerializedTableRange& range,
                      const NKikimrIndexBuilder::TColumnBuildSettings& columnBuildSettings,
                      const TUserTable& tableInfo,
                      const TIndexBuildScanSettings& scanSettings)
        : TBuildScanUpload(buildIndexId, databaseName, target, seqNo, dataShardId, progressActorId, range, tableInfo, scanSettings, true) {
        Y_ENSURE(columnBuildSettings.columnSize() > 0);
        UploadColumnsTypes = BuildTypes(tableInfo, columnBuildSettings);
        UploadMode = NTxProxy::EUploadRowsMode::UpsertIfExists;

        TMemoryPool valueDataPool(256);
        TString err;
        Y_ENSURE(BuildExtraColumns(Value, columnBuildSettings, err, valueDataPool));

        for (size_t i = 0; i < static_cast<size_t>(columnBuildSettings.columnSize()); ++i) {
            const auto& column = columnBuildSettings.column(i);
            if (!column.default_from_sequence().empty()) {
                SequenceColumns.push_back({
                    .ColumnIdx = i,
                    .SequencePath = column.default_from_sequence(),
                    // __ydb_row_id is never created by the user and it's always bitreverse
                    .BitReverse = column.bit_reverse_sequence_value()
                        || column.GetColumnName() == NKikimr::NTableIndex::NFulltext::RowIdColumn,
                });
            }
        }

        ValueSerialized = TSerializedCellVec::Serialize(Value);
        Y_ENSURE(TSerializedCellVec::TryParseCells(ValueSerialized, Value));
    }

    TInitialState Prepare(IDriver* driver, TIntrusiveConstPtr<TScheme> scheme) override {
        auto state = TBuildScanUpload::Prepare(driver, scheme);
        if (SequenceColumns.empty()) {
            return state;
        }

        // Switch to a StateWork that also handles TEvNextValResult.
        this->Become(&TBuildColumnsScan::SequenceStateFunc);
        ScanWaitingForSequences = true;
        TopUpSequenceRequests();
        return {EScan::Sleep, {}};
    }

    EScan Exhausted() override {
        // If Feed had to defer rows because the sequence buffer was empty, the
        // iterator may exhaust before those rows are written. Returning Reset
        // here (the default) would land in Seek(seq > 0) → Final and lose them.
        // Wait until HandleNextVal drains the queue.
        if (!PendingKeys.empty()) {
            ExhaustedWaitingForDrain = true;
            ScanWaitingForSequences = true;
            return EScan::Sleep;
        }
        return TBuildScanUpload<NKikimrServices::TActivity::BUILD_COLUMNS_SCAN_ACTOR>::Exhausted();
    }

    EScan Feed(TArrayRef<const TCell> key, const TRow&) final {
        if (!SequenceColumns.empty()) {
            // Drain any keys deferred from earlier sleeps before processing this row.
            DrainPendingIfReady();

            for (auto& s : SequenceColumns) {
                if (s.Buffer.empty()) {
                    // Buffer is empty — Iter will advance past this row before
                    // Feed is called again, so queue the key for later processing.
                    PendingKeys.emplace_back(key);
                    ScanWaitingForSequences = true;
                    return EScan::Sleep;
                }
            }
            for (auto& s : SequenceColumns) {
                s.LastValue = s.Buffer.front();
                s.Buffer.pop_front();
                Value[s.ColumnIdx] = TCell::Make<ui64>(s.LastValue);
            }
            TopUpSequenceRequests();
            TString valueSerialized = TSerializedCellVec::Serialize(Value);
            ReadBuf.AddRow(key, Value, std::move(valueSerialized), key);
            return FlushIfNeeded();
        }
        auto valueSerializedCopy = ValueSerialized;
        ReadBuf.AddRow(key, Value, std::move(valueSerializedCopy), key);
        return FlushIfNeeded();
    }

private:
    STFUNC(SequenceStateFunc) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NSequenceProxy::TEvSequenceProxy::TEvNextValResult, HandleNextVal);
            CFunc(TEvents::TSystem::Wakeup, HandleWakeup);
            default:
                this->StateWork(ev);
        }
    }

    // If rows were deferred via PendingKeys when Feed had to sleep, consume sequence
    // values for them now and add them to ReadBuf. Drains greedily until either the
    // queue is empty or any sequence column's buffer runs out.
    void DrainPendingIfReady() {
        while (!PendingKeys.empty()) {
            for (auto& s : SequenceColumns) {
                if (s.Buffer.empty()) {
                    return;
                }
            }
            for (auto& s : SequenceColumns) {
                s.LastValue = s.Buffer.front();
                s.Buffer.pop_front();
                Value[s.ColumnIdx] = TCell::Make<ui64>(s.LastValue);
            }
            TopUpSequenceRequests();
            auto pendingKey = std::move(PendingKeys.front());
            PendingKeys.pop_front();
            TConstArrayRef<TCell> pendingKeyCells = pendingKey.GetCells();
            TString pendingSerialized = TSerializedCellVec::Serialize(Value);
            ReadBuf.AddRow(
                pendingKeyCells,
                Value,
                std::move(pendingSerialized),
                pendingKeyCells);
        }
    }

    void TopUpSequenceRequests() {
        for (size_t i = 0; i < SequenceColumns.size(); ++i) {
            auto& seqCol = SequenceColumns[i];
            ui32 total = static_cast<ui32>(seqCol.Buffer.size()) + seqCol.InFlight;
            while (total < SequenceBatchTarget) {
                this->Send(NSequenceProxy::MakeSequenceProxyServiceID(),
                    new NSequenceProxy::TEvSequenceProxy::TEvNextVal(DatabaseName, seqCol.SequencePath),
                    0, i);
                ++seqCol.InFlight;
                ++total;
            }
        }
    }

    void HandleWakeup(const NActors::TActorContext& ctx) override {
        if (!SequenceColumns.empty()) {
            TopUpSequenceRequests();
        }
        TBuildScanUpload<NKikimrServices::TActivity::BUILD_COLUMNS_SCAN_ACTOR>::HandleWakeup(ctx);
    }

    void HandleNextVal(NSequenceProxy::TEvSequenceProxy::TEvNextValResult::TPtr& ev, const NActors::TActorContext& ctx) {
        const size_t colIdx = ev->Cookie;
        Y_ENSURE(colIdx < SequenceColumns.size());
        auto& seqCol = SequenceColumns[colIdx];
        if (seqCol.InFlight > 0) {
            --seqCol.InFlight;
        }

        if (ev->Get()->Status == Ydb::StatusIds::UNAVAILABLE) {
            // Retry UNAVAILABLE errors
            ctx.Schedule(GetRetryWakeupTimeoutBackoff(SequenceRetryCount++), new TEvents::TEvWakeup());
            return;
        }
        SequenceRetryCount = 0;

        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            UploadStatus.StatusCode = ev->Get()->Status;
            UploadStatus.Issues.AddIssues(ev->Get()->Issues);
            UploadStatus.Issues.AddIssue(NYql::TIssue(TStringBuilder()
                << "Failed to allocate sequence value for build scan, sequence: " << seqCol.SequencePath));
            if (Driver) {
                Driver->Touch(EScan::Final);
            }
            return;
        }

        ui64 val = static_cast<ui64>(ev->Get()->Value);
        if (seqCol.BitReverse) {
            // The bit-reverse flag is set only for __ydb_row_id; apply the shared row-id layout (spread
            // bucket in the high bits, dense counter in the low bits) so backfilled values match those
            // produced by the online-insert sequencer (kqp_sequencer_actor.cpp). The spread keeps writes
            // to the unique index / posting / docs tables distributed instead of hot-spotting on a tail.
            val = NTableIndex::NFulltext::RowIdFromSeq(val);
        }
        seqCol.Buffer.push_back(val);

        // Drain any pending row first so we don't lose it when the scan resumes
        // (Iter will advance past it on the next Process iteration).
        DrainPendingIfReady();

        if (ScanWaitingForSequences) {
            bool shouldWake = false;
            if (ExhaustedWaitingForDrain && PendingKeys.empty()) {
                // We held the scan in Exhausted-Sleep because rows were queued;
                // now that the queue is empty, let the scan finalize via
                // Seek(seq > 0) which will flush ReadBuf and upload.
                ExhaustedWaitingForDrain = false;
                shouldWake = true;
            } else if (!ExhaustedWaitingForDrain) {
                bool allReady = true;
                for (auto& s : SequenceColumns) {
                    if (s.Buffer.empty()) {
                        allReady = false;
                        break;
                    }
                }
                shouldWake = allReady;
            }
            if (shouldWake) {
                ScanWaitingForSequences = false;
                if (Driver) {
                    Driver->Touch(EScan::Feed);
                }
            }
        }
    }
};

TAutoPtr<NTable::IScan> CreateBuildIndexScan(
    ui64 buildIndexId,
    const TString& databaseName,
    const TString& target,
    const TScanRecord::TSeqNo& seqNo,
    ui64 dataShardId,
    const TActorId& progressActorId,
    const TSerializedTableRange& range,
    TProtoColumnsCRef targetIndexColumns,
    TProtoColumnsCRef targetDataColumns,
    const NKikimrIndexBuilder::TColumnBuildSettings& columnsToBuild,
    const TUserTable& tableInfo,
    const TIndexBuildScanSettings& scanSettings) {
    if (columnsToBuild.columnSize() > 0) {
        return new TBuildColumnsScan(
            buildIndexId, databaseName, target, seqNo, dataShardId, progressActorId, range, columnsToBuild, tableInfo, scanSettings);
    }
    return new TBuildIndexScan(
        buildIndexId, databaseName, target, seqNo, dataShardId, progressActorId, range,
        targetIndexColumns, targetDataColumns, tableInfo, scanSettings);
}

static bool IsGeneratedColumnBuild(const NKikimrIndexBuilder::TColumnBuildSettings& settings) {
    return AnyOf(settings.column(), [](const auto& column) {
        return column.has_default_from_expression() || column.HasGeneratedProgram();
    });
}

class TDataShard::TTxHandleSafeBuildIndexScan: public NTabletFlatExecutor::TTransactionBase<TDataShard> {
public:
    TTxHandleSafeBuildIndexScan(TDataShard* self, TEvDataShard::TEvBuildIndexCreateRequest::TPtr&& ev)
        : TTransactionBase(self)
        , Ev(std::move(ev)) {
    }

    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        auto& request = Ev->Get()->Record;
        const ui64 buildId = request.GetId();
        const ui64 seqNoGeneration = request.GetSeqNoGeneration();
        const ui64 seqNoRound = request.GetSeqNoRound();
        if (!Self->HandleSafe(Ev, ctx)) {
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        const auto& scans = Self->BuildIndexScanManager.GetScans();
        if (const auto* old = scans.FindPtr(buildId)) {
            if (old->SeqNoGeneration != seqNoGeneration || old->SeqNoRound != seqNoRound) {
                Self->BuildIndexScanManager.PersistRemove(db, buildId, old->SeqNoGeneration, old->SeqNoRound);
                Self->PendingBuildIndexFinalResponses.erase(buildId);
            }
        }
        Self->BuildIndexScanManager.PersistAdd(db, buildId, seqNoGeneration, seqNoRound,
            static_cast<ui32>(EBuildIndexEventType::SecondaryIndexProgressResponse));

        return true;
    }

    void Complete(const TActorContext&) override {
        // nothing
    }

private:
    TEvDataShard::TEvBuildIndexCreateRequest::TPtr Ev;
};

class TDataShard::TTxHandleBuildIndexScanProgress: public NTabletFlatExecutor::TTransactionBase<TDataShard> {
public:
    TTxHandleBuildIndexScanProgress(TDataShard* self, TEvDataShard::TEvBuildIndexProgressResponse::TPtr&& ev)
        : TTransactionBase(self)
        , Ev(std::move(ev)) {
    }

    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        auto& record = Ev->Get()->Record;
        BuildId = record.GetId();
        const ui64 seqNoGeneration = record.GetRequestSeqNoGeneration();
        const ui64 seqNoRound = record.GetRequestSeqNoRound();

        const auto& scans = Self->BuildIndexScanManager.GetScans();
        if (const auto* info = scans.FindPtr(BuildId)) {
            if (info->SeqNoGeneration == seqNoGeneration && info->SeqNoRound == seqNoRound) {
                ShouldSkip = false;
                NIceDb::TNiceDb db(txc.DB);
                TString serialized;
                Y_ENSURE(record.SerializeToString(&serialized));
                Self->BuildIndexScanManager.PersistMarkFinalResponse(db, BuildId, seqNoGeneration, seqNoRound,
                    serialized);
            }
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (!ShouldSkip) {
            auto copy = MakeHolder<TEvDataShard::TEvBuildIndexProgressResponse>();
            copy->Record = Ev->Get()->Record;
            Self->PendingBuildIndexFinalResponses[BuildId] = std::move(copy);
            Self->SendPendingBuildIndexFinalResponses(ctx);
        }
    }

private:
    TEvDataShard::TEvBuildIndexProgressResponse::TPtr Ev;
    ui64 BuildId = 0;
    bool ShouldSkip = true;
};

void TDataShard::Handle(TEvDataShard::TEvBuildIndexProgressResponse::TPtr& ev, const TActorContext& ctx) {
    const auto status = ev->Get()->Record.GetStatus();
    if (status == NKikimrIndexBuilder::EBuildStatus::IN_PROGRESS) {
        if (!StateReportPipe) {
            NTabletPipe::TClientConfig clientConfig;
            clientConfig.RetryPolicy = SchemeShardPipeRetryPolicy;
            StateReportPipe = ctx.Register(
                NTabletPipe::CreateClient(ctx.SelfID, CurrentSchemeShardId, clientConfig));
        }
        NTabletPipe::SendData(ctx, StateReportPipe, ev->Release().Release());
        return;
    }
    Execute(new TTxHandleBuildIndexScanProgress(this, std::move(ev)));
}

void TDataShard::Handle(TEvDataShard::TEvBuildIndexCreateRequest::TPtr& ev, const TActorContext&) {
    Execute(new TTxHandleSafeBuildIndexScan(this, std::move(ev)));
}

static TString ValidateGeneratedColumnBuild(const TUserTable& table,
    const NKikimrIndexBuilder::TColumnBuildSettings& settings, ui64 buildId, const TColumnsTags& tags)
{
    TVector<ui32> columnIds;
    for (const auto& column : settings.column()) {
        const auto& expression = column.default_from_expression();
        if (!expression.GetStored() || expression.GetWritable() || column.has_default_from_sequence()
            || column.bit_reverse_sequence_value() || column.default_from_literal().has_value()
            || column.GetGeneratedProgram().empty())
        {
            return "Generated-column builds require a STORED expression and program for every column";
        }
        columnIds.push_back(column.GetColumnId());
    }
    if (settings.GetBuildIndexId() != buildId || !table.MatchesGeneratedColumnBuild(columnIds, buildId)) {
        return "Generated-column build is no longer active for these columns";
    }

    NKikimrSchemeOp::TTableDescription schema;
    table.GetSchema(schema);
    for (const auto& setting : settings.column()) {
        const ui32 id = setting.GetColumnId();
        if (table.Columns.at(id).Name != setting.GetColumnName()) {
            return "Generated-column build target name does not match the table schema";
        }
        const auto* description = FindIfPtr(schema.GetColumns(), [id](const auto& column) {
            return column.GetId() == id;
        });
        if (!description || !description->HasDefaultFromExpression()) {
            return "Generated-column build dependencies do not match the table schema";
        }

        const auto& dependencies = setting.default_from_expression().GetDependencyColumnNames();
        const auto& schemaDependencies = description->GetDefaultFromExpression().GetDependencyColumnNames();
        if (!std::equal(dependencies.begin(), dependencies.end(), schemaDependencies.begin(), schemaDependencies.end())) {
            return "Generated-column build dependencies do not match the table schema";
        }

        THashSet<NTable::TTag> inputs;
        for (const auto& name : dependencies) {
            const auto* tag = tags.FindPtr(name);
            const auto* column = tag ? table.Columns.FindPtr(*tag) : nullptr;
            if (!column || column->IsStoredGenerated || column->IsBuildInProgress || !inputs.insert(*tag).second) {
                return TStringBuilder() << "Invalid generated column dependency: " << name;
            }
        }
    }

    return {};
}

bool TDataShard::HandleSafe(TEvDataShard::TEvBuildIndexCreateRequest::TPtr& ev, const TActorContext& ctx)
{
    auto& request = ev->Get()->Record;
    const ui64 buildIndexId = request.GetId();
    const auto& columns = request.GetColumnBuildSettings();
    const bool generated = IsGeneratedColumnBuild(columns);

    // Use the local current view: generated backfill has no durable scheme snapshot.
    // Concurrent writers maintain STORED values during the build; FillIfUnset only
    // protects those values and cannot repair dependency updates leaving the target Empty.
    const TRowVersion rowVersion = generated ? TRowVersion::Max() : TRowVersion(request.GetSnapshotStep(), request.GetSnapshotTxId());
    TScanRecord::TSeqNo seqNo = {request.GetSeqNoGeneration(), request.GetSeqNoRound()};

    try {
        auto response = MakeHolder<TEvDataShard::TEvBuildIndexProgressResponse>();
        FillScanResponseCommonFields(*response, buildIndexId, TabletID(), seqNo);

        YDB_LOG_NOTICE("Starting secondary index build scan",
            {"tabletId", TabletID()},
            {"buildId", buildIndexId},
            {"generation", seqNo.Generation},
            {"round", seqNo.Round},
            {"generatedColumns", generated ? columns.columnSize() : 0},
            {"rowVersion", rowVersion});

        // Note: it's very unlikely that we have volatile txs before this snapshot
        if (!generated && VolatileTxManager.HasVolatileTxsAtSnapshot(rowVersion)) {
            VolatileTxManager.AttachWaitingSnapshotEvent(rowVersion, std::unique_ptr<IEventHandle>(ev.Release()));
            return false;
        }

        auto badRequest = [&](const TString& error) {
            response->Record.SetStatus(NKikimrIndexBuilder::EBuildStatus::BAD_REQUEST);
            auto issue = response->Record.AddIssues();
            issue->set_severity(NYql::TSeverityIds::S_ERROR);
            issue->set_message(error);
        };

        auto trySendBadRequest = [&] {
            if (response->Record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::BAD_REQUEST) {
                YDB_LOG_ERROR("Rejecting invalid secondary index build scan request",
                    {"tabletId", TabletID()},
                    {"buildId", buildIndexId},
                    {"responseRecord", response->Record.ShortDebugString()});
                ctx.Send(ev->Sender, std::move(response));
                return true;
            } else {
                return false;
            }
        };

        // 1. Validating table and path existence
        const auto tableId = TTableId(request.GetOwnerId(), request.GetPathId());
        if (request.GetTabletId() != TabletID()) {
            badRequest(TStringBuilder() << "Wrong shard " << request.GetTabletId() << " this is " << TabletID());
        }
        if (generated && request.GetOwnerId() != GetPathOwnerId()) {
            badRequest(TStringBuilder() << "Wrong table owner " << request.GetOwnerId() << ", expected " << GetPathOwnerId());
        }
        if (!IsStateActive()) {
            badRequest(TStringBuilder() << "Shard " << TabletID() << " is " << State << " and not ready for requests");
        }
        if (!GetUserTables().contains(tableId.PathId.LocalPathId)) {
            badRequest(TStringBuilder() << "Unknown table id: " << tableId.PathId.LocalPathId);
        }
        if (trySendBadRequest()) {
            return false;
        }

        const auto& userTable = *GetUserTables().at(tableId.PathId.LocalPathId);

        // 2. Validating request fields
        const auto tags = GetAllTags(userTable);
        if (generated) {
            if (const auto error = ValidateGeneratedColumnBuild(userTable, columns, buildIndexId, tags); !error.empty()) {
                badRequest(error);
            }
        } else if (AnyOf(userTable.Columns, [buildIndexId](const auto& entry) {
            return entry.second.IsStoredGenerated && entry.second.MatchesActiveBuild(buildIndexId);
        })) {
            badRequest("Generated-column build requires generated column settings");
        } else if (!request.HasSnapshotStep() || !request.HasSnapshotTxId()) {
            badRequest(TStringBuilder() << "Missing snapshot");
        } else {
            const TSnapshotKey snapshotKey(tableId.PathId, rowVersion.Step, rowVersion.TxId);
            if (!SnapshotManager.FindAvailable(snapshotKey)) {
                badRequest(TStringBuilder() << "Unknown snapshot for path id " << tableId.PathId.OwnerId << ":" << tableId.PathId.LocalPathId
                    << ", snapshot step is " << snapshotKey.Step << ", snapshot tx is " << snapshotKey.TxId);
            }
        }

        TSerializedTableRange requestedRange;
        requestedRange.Load(request.GetKeyRange());
        auto scanRange = Intersect(userTable.KeyColumnTypes, requestedRange.ToTableRange(), userTable.Range.ToTableRange());
        if (scanRange.IsEmptyRange(userTable.KeyColumnTypes)) {
            badRequest(TStringBuilder() << " requested range doesn't intersect with table range"
                << " requestedRange: " << DebugPrintRange(userTable.KeyColumnTypes, requestedRange.ToTableRange(), *AppData()->TypeRegistry)
                << " tableRange: " << DebugPrintRange(userTable.KeyColumnTypes, userTable.Range.ToTableRange(), *AppData()->TypeRegistry)
                << " scanRange: " << DebugPrintRange(userTable.KeyColumnTypes, scanRange, *AppData()->TypeRegistry));
        }

        if (!request.GetTargetName()) {
            badRequest(TStringBuilder() << "Empty target table name");
        }

        for (auto column : request.GetIndexColumns()) {
            if (!tags.contains(column)) {
                badRequest(TStringBuilder() << "Unknown index column: " << column);
            }
        }
        for (auto column : request.GetDataColumns()) {
            if (!tags.contains(column)) {
                badRequest(TStringBuilder() << "Unknown data column: " << column);
            }
        }

        if (trySendBadRequest()) {
            return false;
        }

        // 3. Creating scan
        if (generated) {
            if (const auto* active = GetScanManager().Get(buildIndexId); active && active->SeqNo == seqNo) {
                return true;
            }

            auto scan = MakeHolder<TGeneratedColumnScan>(buildIndexId, request.GetDatabaseName(),
                request.GetTargetName(), seqNo, request.GetTabletId(), SelfId(),
                requestedRange, columns, userTable, tags, request.GetScanSettings());
            if (scan->ReportPreparationError(response->Record)) {
                ctx.Send(ev->Sender, std::move(response));
                return false;
            }

            StartScan(this, TAutoPtr<NTable::IScan>(scan.Release()), buildIndexId, seqNo, rowVersion, userTable.LocalTid);
            return true;
        }

        TAutoPtr<NTable::IScan> scan = CreateBuildIndexScan(buildIndexId,
            request.GetDatabaseName(),
            request.GetTargetName(),
            seqNo,
            request.GetTabletId(),
            SelfId(),
            requestedRange,
            request.GetIndexColumns(),
            request.GetDataColumns(),
            request.GetColumnBuildSettings(),
            userTable,
            request.GetScanSettings());

        StartScan(this, std::move(scan), buildIndexId, seqNo, rowVersion, userTable.LocalTid);
        return true;
    } catch (const std::exception& exc) {
        FailScan<TEvDataShard::TEvBuildIndexProgressResponse>(buildIndexId, TabletID(), ev->Sender, seqNo, exc, "TBuildIndexScan");
        return false;
    }
}

}


#undef YDB_LOG_THIS_FILE_COMPONENT
