#include "kmeans_helper.h"
#include "../datashard_impl.h"
#include "../scan_common.h"
#include "../upload_stats.h"
#include "../buffer_data.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/scheme/scheme_tablecell.h>

#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>

#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/ydb_convert.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BUILD_INDEX

namespace NKikimr::NDataShard {
using namespace NKMeans;

/*
 * TFilterKMeansScan copies rows from an intermediate build table with more than
 * <OverlapClusters> overlapping clusters to another build or posting table with
 * UP TO <OverlapClusters> overlapping clusters.
 * This is needed because, when overlapping clusters in the index are enabled,
 * at levels > 1, rows are first added to <OverlapClusters^2> nearest clusters,
 * and we need to select only <OverlapClusters> of them.
 *
 * This scan takes a BUILD table and writes output to BUILD or POSTING table.
 * (!) Please note that the scan uses the source table in a different form than other scans:
 * __ydb_parent column is expected to be in the end of its primary key rather than
 * the beginning.
 *
 * Source columns: <PK columns>, __ydb_parent, __ydb_foreign, __ydb_distance, <data columns>
 * Build destination columns: __ydb_parent, <PK columns>, __ydb_foreign, <data columns in the same order>
 * Posting destination columns: __ydb_parent, <PK columns>, <data columns in the same order>
 *
 * Request:
 * - The client sends TEvFilterKMeansRequest with:
 *   - Upload mode (MAIN_TO_BUILD, MAIN_TO_POSTING, BUILD_TO_BUILD or BUILD_TO_POSTING)
 *     determining input and output layouts
 *   - Name of the target table for row results ("posting" or "build")
 *   - SkipFirstKey, SkipLastKey
 *
 * Execution Flow:
 * - TFilterKMeansScan scans the whole input shard
 * - If SkipFirstKey is specified in the request:
 *   - Rows with <PK columns> equal to the beginning of the table range are copied to the response protobuf.
 * - If SkipLastKey is specified in the request:
 *   - Rows with <PK columns> equal to the end of the table range are copied to the response protobuf.
 * - For all other input rows, namely, for every primary key combination:
 *   - Top <OverlapClusters> rows with minimal __ydb_distance are selected, except
 *     rows with __ydb_distance[i] larger than __ydb_distance[0]*OverlapRatio
 *   - Selected rows are copied to the output table
 */

class TFilterKMeansScan: public NActors::TActorWithExceptionHandler<TActor<TFilterKMeansScan>>, public NTable::IScan {
protected:
    using EState = NKikimrTxDataShard::EKMeansState;

    EState UploadState;

    IDriver* Driver = nullptr;

    TLead Lead;

    ui64 TabletId = 0;
    ui64 BuildId = 0;

    ui64 ReadRows = 0;
    ui64 ReadBytes = 0;

    TBatchRowsUploader Uploader;

    TBufferData* OutputBuf = nullptr;

    const ui32 OverlapClusters = 0;
    const double OverlapRatio = 0;
    bool OutForeign = false;
    std::optional<size_t> ForeignPos;

    struct TCandidate {
        TCell Parent;
        TCell Distance;
        TCell Foreign;
        size_t DataIndex;
    };

    struct TKeyGroup {
        TSerializedCellVec Key;
        TVector<TOwnedCellVec> Data;
        THashMap<TConstArrayRef<TCell>, size_t, TCellVectorsHash, TCellVectorsEquals> DataIndices;
        TVector<TCandidate> Candidates;
    };

    TKeyGroup FirstKeyRows;
    TKeyGroup LastKeyRows;
    TKeyGroup CurrentRows;
    TKeyGroup PendingRows;
    TVector<std::pair<TClusterId, double>> PendingOrder;
    size_t PendingPos = 0;

    ui32 RetryCount = 0;

    const TIndexBuildScanSettings ScanSettings;
    bool SkipFirstKey = false;
    bool SkipLastKey = false;
    const bool AcceptCompactBorders;

    TTags ScanTags;

    TUploadStatus UploadStatus;

    TActorId ResponseActorId;
    TAutoPtr<TEvDataShard::TEvFilterKMeansResponse> Response;

    bool IsExhausted = false;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType()
    {
        return NKikimrServices::TActivity::FILTER_KMEANS_SCAN_ACTOR;
    }

    TFilterKMeansScan(ui64 tabletId, const TUserTable& table,
        const NKikimrTxDataShard::TEvFilterKMeansRequest& request,
        const TActorId& responseActorId, TAutoPtr<TEvDataShard::TEvFilterKMeansResponse>&& response)
        : TActorWithExceptionHandler(&TThis::StateWork)
        , UploadState(request.GetUpload())
        , TabletId(tabletId)
        , BuildId(request.GetId())
        , Uploader(request.GetDatabaseName(), request.GetScanSettings())
        , OverlapClusters(request.GetOverlapClusters() ? request.GetOverlapClusters() : 1)
        , OverlapRatio(request.GetOverlapRatio())
        , ScanSettings(request.GetScanSettings())
        , SkipFirstKey(request.GetSkipFirstKey())
        , SkipLastKey(request.GetSkipLastKey())
        , AcceptCompactBorders(request.GetAcceptCompactBorders())
        , ResponseActorId(responseActorId)
        , Response(std::move(response))
    {
        YDB_LOG_INFO("Scan actor created",
            {"debug", Debug()});

        OutForeign = (request.GetUpload() == NKikimrTxDataShard::UPLOAD_BUILD_TO_BUILD);

        TTags scanTags;
        scanTags.push_back(UINT32_MAX); // Distance column will be put here

        auto outputTypes = std::make_shared<NTxProxy::TUploadTypes>();
        Ydb::Type type;
        {
            type.set_type_id(NTableIndex::NKMeans::ClusterIdType);
            outputTypes->emplace_back(NTableIndex::NKMeans::ParentColumn, type);
        }

        for (const auto& it : table.Columns) {
            if (it.second.IsKey) {
                if (it.second.Name != NTableIndex::NKMeans::ParentColumn) {
                    NScheme::ProtoFromTypeInfo(it.second.Type, type);
                    outputTypes->emplace_back(it.second.Name, type);
                }
            }
        }

        for (const auto& it : table.Columns) {
            if (it.second.IsKey) {
                continue;
            } else if (it.second.Name == NTableIndex::NKMeans::DistanceColumn) {
                // The only special column we need is __ydb_distance
                scanTags[0] = it.first;
            } else if (it.second.Name == NTableIndex::NKMeans::IsForeignColumn) {
                // __ydb_foreign is copied to data, but only in BUILD_TO_BUILD mode
                if (OutForeign) {
                    ForeignPos = scanTags.size() - 1;
                    scanTags.push_back(it.first);
                    NScheme::ProtoFromTypeInfo(it.second.Type, type);
                    outputTypes->emplace_back(it.second.Name, type);
                }
            } else {
                // All other columns are simply copied to data
                scanTags.push_back(it.first);
                NScheme::ProtoFromTypeInfo(it.second.Type, type);
                outputTypes->emplace_back(it.second.Name, type);
            }
        }

        Lead.To({}, NTable::ESeek::Lower);
        Lead.SetTags(scanTags);
        OutputBuf = Uploader.AddDestination(request.GetOutputName(), outputTypes);
    }

    TInitialState Prepare(IDriver* driver, TIntrusiveConstPtr<TScheme>) final
    {
        TActivationContext::AsActorContext().RegisterWithSameMailbox(this);
        YDB_LOG_INFO("Scan actor prepared",
            {"debug", Debug()});

        Driver = driver;
        Uploader.SetOwner(SelfId());

        return {EScan::Feed, {}};
    }

    TAutoPtr<IDestructable> Finish(const std::exception& exc) final
    {
        Uploader.AddIssue(exc);
        return Finish(EStatus::Exception);
    }

    TAutoPtr<IDestructable> Finish(EStatus status) final
    {
        auto& record = Response->Record;
        record.MutableMeteringStats()->SetReadRows(ReadRows);
        record.MutableMeteringStats()->SetReadBytes(ReadBytes);
        record.MutableMeteringStats()->SetCpuTimeUs(Driver->GetTotalCpuTimeUs());

        Uploader.Finish(record, status);

        if (record.GetStatus() == NKikimrIndexBuilder::DONE) {
            if (AcceptCompactBorders) {
                SerializeCompactBorder(FirstKeyRows, record);
                SerializeCompactBorder(LastKeyRows, record);
            } else {
                SerializeBorder(FirstKeyRows, record.MutableFirstKeyRows());
                SerializeBorder(LastKeyRows, record.MutableLastKeyRows());
            }
            YDB_LOG_NOTICE("Scan completed successfully",
                {"debug", Debug()},
                {"responseRecord", ToShortDebugString(Response->Record)});
        } else {
            YDB_LOG_ERROR("Scan failed",
                {"debug", Debug()},
                {"responseRecord", ToShortDebugString(Response->Record)});
        }
        Send(ResponseActorId, Response.Release());

        Driver = nullptr;
        this->PassAway();
        return nullptr;
    }

    bool OnUnhandledException(const std::exception& exc) final
    {
        if (!Driver) {
            return false;
        }
        Driver->Throw(exc);
        return true;
    }

    void Describe(IOutputStream& out) const final
    {
        out << Debug();
    }

    EScan PageFault() final
    {
        YDB_LOG_TRACE("Page fault",
            {"debug", Debug()});
        return EScan::Feed;
    }

    EScan Seek(TLead& lead, ui64 seq) final
    {
        YDB_LOG_TRACE("Seek",
            {"seekSequence", seq},
            {"debug", Debug()});

        if (IsExhausted) {
            return Uploader.CanFinish()
                ? EScan::Final
                : EScan::Sleep;
        }

        lead = Lead;

        return EScan::Feed;
    }

    EScan Feed(TArrayRef<const TCell> key, const TRow& row) final
    {
        ++ReadRows;
        ReadBytes += CountRowCellBytes(key, *row);

        Feed(key, *row);

        return !PendingOrder.empty() || Uploader.ShouldWaitUpload() ? EScan::Sleep : EScan::Feed;
    }

    EScan Exhausted() final
    {
        YDB_LOG_TRACE("Scan range exhausted",
            {"debug", Debug()});

        IsExhausted = true;
        if (!CurrentRows.Candidates.empty()) {
            FinishKey(true);
        }

        return PendingOrder.empty() ? EScan::Reset : EScan::Sleep;
    }

protected:
    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTxUserProxy::TEvUploadRowsResponse, Handle);
            CFunc(TEvents::TSystem::Wakeup, HandleWakeup);
            default:
                YDB_LOG_ERROR("Unexpected event in scan actor",
                    {"eventType", ev->GetTypeRewrite()},
                    {"eventDetails", ev->ToString()},
                    {"debug", Debug()});
        }
    }

    void HandleWakeup(const NActors::TActorContext& /*ctx*/)
    {
        YDB_LOG_DEBUG("Retrying row upload",
            {"debug", Debug()});

        Uploader.RetryUpload();
    }

    void Handle(TEvTxUserProxy::TEvUploadRowsResponse::TPtr& ev, const TActorContext& ctx)
    {
        YDB_LOG_DEBUG("Received row upload response",
            {"debug", Debug()},
            {"senderActorId", ev->Sender});

        if (!Driver) {
            return;
        }

        Uploader.Handle(ev);

        if (Uploader.GetUploadStatus().IsSuccess()) {
            if (WritePendingRows() && !Uploader.ShouldWaitUpload()) {
                Driver->Touch(EScan::Feed);
            }
            return;
        }

        if (auto retryAfter = Uploader.GetRetryAfter(); retryAfter) {
            YDB_LOG_NOTICE("Row upload failed with retriable error",
                {"debug", Debug()},
                {"uploadStatus", Uploader.GetUploadStatus()});
            ctx.Schedule(*retryAfter, new TEvents::TEvWakeup());
            return;
        }

        YDB_LOG_NOTICE("Row upload failed, aborting scan",
            {"debug", Debug()},
            {"uploadStatus", Uploader.GetUploadStatus()});

        Driver->Touch(EScan::Final);
    }

    TString Debug() const
    {
        return TStringBuilder() << "TFilterKMeansScan TabletId: " << TabletId << " Id: " << BuildId
            << " " << Uploader.Debug();
    }

    void Feed(TArrayRef<const TCell> key, TArrayRef<const TCell> row)
    {
        const auto pk = key.Slice(0, key.size() - 1);
        if (SkipFirstKey) {
            if (FirstKeyRows.Candidates.empty() || TCellVectorsEquals{}(pk, FirstKeyRows.Key.GetCells())) {
                AddCandidate(FirstKeyRows, pk, key.back(), row);
                return;
            }
            SkipFirstKey = false;
        }
        if (!CurrentRows.Candidates.empty() && !TCellVectorsEquals{}(pk, CurrentRows.Key.GetCells())) {
            FinishKey(false);
        }
        AddCandidate(CurrentRows, pk, key.back(), row);
    }

    void AddCandidate(TKeyGroup& group, TConstArrayRef<TCell> pk, TCell parent, TConstArrayRef<TCell> row)
    {
        if (group.Candidates.empty()) {
            group.Key = TSerializedCellVec(pk);
        }
        const auto values = row.Slice(1);
        TVector<TCell> data(values.begin(), values.end());
        TCell foreign;
        if (ForeignPos) {
            foreign = data.at(*ForeignPos);
            data.erase(data.begin() + *ForeignPos);
        }

        // Postings for the same source key normally carry identical values.
        // Keep the per-posting cells separate and share the repeated payload.
        size_t dataIndex;
        if (!group.Data.empty() && TCellVectorsEquals{}(data, group.Data.back())) {
            dataIndex = group.Data.size() - 1;
        } else if (const auto* existing = group.DataIndices.FindPtr(data)) {
            dataIndex = *existing;
        } else {
            dataIndex = group.Data.size();
            group.Data.emplace_back(data);
            // TOwnedCellVec keeps its cell buffer stable as the vector grows.
            group.DataIndices.emplace(group.Data.back(), dataIndex);
        }
        group.Candidates.push_back({parent, row.front(), foreign, dataIndex});
    }

    void FinishKey(bool last)
    {
        if (last && SkipLastKey) {
            LastKeyRows = std::exchange(CurrentRows, {});
            return;
        }
        Y_DEBUG_ABORT_UNLESS(PendingOrder.empty());
        PendingRows = std::exchange(CurrentRows, {});
        PendingOrder.reserve(PendingRows.Candidates.size());
        for (size_t i = 0; i < PendingRows.Candidates.size(); ++i) {
            PendingOrder.emplace_back(i, PendingRows.Candidates[i].Distance.AsValue<double>());
        }
        NKikimr::NKMeans::FilterOverlapRows(PendingOrder, OverlapClusters, OverlapRatio);
        WritePendingRows();
    }

    bool WritePendingRows()
    {
        if (PendingOrder.empty()) {
            return true;
        }

        const auto key = PendingRows.Key.GetCells();
        TVector<TCell> pk(1, TCell{});
        pk.insert(pk.end(), key.begin(), key.end());
        TVector<TCell> data;
        while (PendingPos < PendingOrder.size()) {
            const auto& row = PendingRows.Candidates[PendingOrder[PendingPos].first];
            pk[0] = row.Parent;
            data.clear();
            AppendData(PendingRows, row, data);
            if (TryAddUploadRow(*OutputBuf, ScanSettings, pk, data)) {
                ++PendingPos;
            } else if (!Uploader.TryFlushRows(*OutputBuf)) {
                return false;
            }
        }
        PendingRows = {};
        PendingOrder.clear();
        PendingPos = 0;
        return true;
    }

    void AppendData(const TKeyGroup& group, const TCandidate& row, TVector<TCell>& cells) const
    {
        const auto& data = group.Data[row.DataIndex];
        const size_t start = cells.size();
        cells.insert(cells.end(), data.begin(), data.end());
        if (ForeignPos) {
            cells.insert(cells.begin() + start + *ForeignPos, row.Foreign);
        }
    }

    void SerializeBorder(const TKeyGroup& group, google::protobuf::RepeatedPtrField<TProtoStringType>* rows) const
    {
        if (group.Candidates.empty()) {
            return;
        }
        const auto key = group.Key.GetCells();
        TVector<TCell> cells(key.begin(), key.end());
        for (const auto& row : group.Candidates) {
            cells.resize(key.size());
            cells.push_back(row.Parent);
            cells.push_back(row.Distance);
            AppendData(group, row, cells);
            *rows->Add() = TSerializedCellVec::Serialize(cells);
        }
    }

    static void SerializeCompactBorder(const TKeyGroup& group, NKikimrTxDataShard::TEvFilterKMeansResponse& record)
    {
        if (group.Candidates.empty()) {
            return;
        }
        auto& border = *record.AddCompactBorders();
        border.SetSourceKey(group.Key.GetBuffer());
        for (const auto& data : group.Data) {
            *border.AddPayloads() = TSerializedCellVec::Serialize(data);
        }
        for (const auto& row : group.Candidates) {
            auto& candidate = *border.AddCandidates();
            candidate.SetParent(row.Parent.AsValue<ui64>());
            if (!row.Distance.IsNull()) {
                candidate.SetDistance(row.Distance.AsValue<double>());
            }
            if (!row.Foreign.IsNull()) {
                candidate.SetForeign(row.Foreign.AsValue<bool>());
            }
            candidate.SetPayloadIndex(row.DataIndex);
        }
    }
};

class TDataShard::TTxHandleSafeFilterKMeansScan final: public NTabletFlatExecutor::TTransactionBase<TDataShard> {
public:
    TTxHandleSafeFilterKMeansScan(TDataShard* self, TEvDataShard::TEvFilterKMeansRequest::TPtr&& ev)
        : TTransactionBase(self)
        , Ev(std::move(ev))
    {
    }

    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext&, const TActorContext& ctx) final
    {
        Self->HandleSafe(Ev, ctx);
        return true;
    }

    void Complete(const TActorContext&) final
    {
    }

private:
    TEvDataShard::TEvFilterKMeansRequest::TPtr Ev;
};

void TDataShard::Handle(TEvDataShard::TEvFilterKMeansRequest::TPtr& ev, const TActorContext&)
{
    Execute(new TTxHandleSafeFilterKMeansScan(this, std::move(ev)));
}

void TDataShard::HandleSafe(TEvDataShard::TEvFilterKMeansRequest::TPtr& ev, const TActorContext& ctx)
{
    auto& request = ev->Get()->Record;
    ApplyDefaultIndexBuildScanSettings(*request.MutableScanSettings(), false, AppData()->SchemeShardConfig);
    const ui64 id = request.GetId();
    auto rowVersion = request.HasSnapshotStep() || request.HasSnapshotTxId()
        ? TRowVersion(request.GetSnapshotStep(), request.GetSnapshotTxId())
        : GetMvccTxVersion(EMvccTxMode::ReadOnly);
    TScanRecord::TSeqNo seqNo = {request.GetSeqNoGeneration(), request.GetSeqNoRound()};

    try {
        auto response = MakeHolder<TEvDataShard::TEvFilterKMeansResponse>();
        FillScanResponseCommonFields(*response, id, TabletID(), seqNo);

        YDB_LOG_NOTICE("Starting filter K-means scan",
            {"tabletId", TabletID()},
            {"request", request.ShortDebugString()},
            {"rowVersion", rowVersion});

        // Note: it's very unlikely that we have volatile txs before this snapshot
        if (VolatileTxManager.HasVolatileTxsAtSnapshot(rowVersion)) {
            VolatileTxManager.AttachWaitingSnapshotEvent(rowVersion, std::unique_ptr<IEventHandle>(ev.Release()));
            return;
        }

        auto badRequest = [&](const TString& error) {
            response->Record.SetStatus(NKikimrIndexBuilder::EBuildStatus::BAD_REQUEST);
            auto issue = response->Record.AddIssues();
            issue->set_severity(NYql::TSeverityIds::S_ERROR);
            issue->set_message(error);
        };
        auto trySendBadRequest = [&] {
            if (response->Record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::BAD_REQUEST) {
                YDB_LOG_ERROR("Rejecting invalid filter K-means scan request",
                    {"tabletId", TabletID()},
                    {"request", request.ShortDebugString()},
                    {"responseRecord", ToShortDebugString(response->Record)});
                ctx.Send(ev->Sender, std::move(response));
                return true;
            } else {
                return false;
            }
        };

        // 1. Validating table and path existence
        if (request.GetTabletId() != TabletID()) {
            badRequest(TStringBuilder() << "Wrong shard " << request.GetTabletId() << " this is " << TabletID());
        }
        if (!IsStateActive() || IsUserTableWriteBlocked()) {
            badRequest(TStringBuilder() << "Shard " << TabletID() << " is " << State << " and not ready for requests");
        }
        const auto pathId = TPathId::FromProto(request.GetPathId());
        const auto* userTableIt = GetUserTables().FindPtr(pathId.LocalPathId);
        if (!userTableIt) {
            badRequest(TStringBuilder() << "Unknown table id: " << pathId.LocalPathId);
        }
        if (trySendBadRequest()) {
            return;
        }
        const auto& userTable = **userTableIt;

        // 2. Validating request fields
        if (request.HasSnapshotStep() || request.HasSnapshotTxId()) {
            const TSnapshotKey snapshotKey(pathId, rowVersion.Step, rowVersion.TxId);
            if (!SnapshotManager.FindAvailable(snapshotKey)) {
                badRequest(TStringBuilder() << "Unknown snapshot for path id " << pathId.OwnerId << ":" << pathId.LocalPathId
                    << ", snapshot step is " << snapshotKey.Step << ", snapshot tx is " << snapshotKey.TxId);
            }
        }

        if (request.GetUpload() != NKikimrTxDataShard::UPLOAD_BUILD_TO_BUILD
            && request.GetUpload() != NKikimrTxDataShard::UPLOAD_BUILD_TO_POSTING)
        {
            badRequest("Wrong upload");
        }

        if (request.GetOverlapClusters() <= 1) {
            badRequest("OverlapClusters should be > 1");
        }
        if (request.GetOverlapRatio() < 0) {
            badRequest("OverlapRatio should be >= 0");
        }

        if (!request.GetOutputName()) {
            badRequest(TStringBuilder() << "Empty output table name");
        }

        if (trySendBadRequest()) {
            return;
        }

        TAutoPtr<NTable::IScan> scan = new TFilterKMeansScan(
            TabletID(), userTable, request, ev->Sender, std::move(response)
        );

        StartScan(this, std::move(scan), id, seqNo, rowVersion, userTable.LocalTid);
    } catch (const std::exception& exc) {
        FailScan<TEvDataShard::TEvFilterKMeansResponse>(id, TabletID(), ev->Sender, seqNo, exc, "TFilterKMeansScan");
    }
}

}


#undef YDB_LOG_THIS_FILE_COMPONENT
