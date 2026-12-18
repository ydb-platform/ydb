#include "kmeans_helper.h"
#include <ydb/core/base/kmeans_clusters.h>
#include "../datashard_impl.h"
#include "../range_ops.h"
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
 * TPrefixKMeansScan executes a "prefix-aware" K-means clustering job across a single table shard.
 * It performs clustering separately for each distinct prefix (based on specified prefix length).
 * It scans a BUILD table shard, while the output rows go to the BUILD or POSTING table.
 *
 * Request:
 * - The client sends TEvPrefixKMeansRequest with:
 *   - Child: base ID from which new cluster IDs are assigned within this request.
 *     - Each prefix group processed will be assigned cluster IDs starting at Child + 1.
 *     - For a request with K clusters per prefix, the IDs used for the first prefix group are
 *       (Child + 1) to (Child + K), and the parent ID for these is Child.
 *     - The next prefix group will increment the parent/child cluster ID range accordingly,
 *       allowing consistent hierarchical labeling.
 *   - The embedding column name and optional data columns used during clustering
 *   - K (number of clusters per prefix group), random seed, and vector dimensionality
 *   - Upload mode (BUILD_TO_BUILD or BUILD_TO_POSTING), determining output layout
 *   - Names of target tables for centroids ("level"), row results ("posting" or "build"),
 *     and the prefix mapping ("prefix")
 *
 * Execution Flow:
 * - TPrefixKMeansScan iterates over the table shard in key order, processing one prefix group at a time:
 *   - SAMPLE: Samples embeddings to initialize cluster centers for this prefix group
 *   - KMEANS: Performs iterative refinement of cluster centroids
 *   - UPLOAD: Writes results to designated tables:
 *     - Level: centroid vectors with assigned cluster IDs
 *     - Output: rows annotated with cluster IDs and optional data columns
 *     - Prefix: records the (prefix key, parent cluster ID) mapping
 */

class TPrefixKMeansScan: public NActors::TActorWithExceptionHandler<TActor<TPrefixKMeansScan>>, public NTable::IScan {
protected:
    using EState = NKikimrTxDataShard::EKMeansState;

    NTableIndex::NKMeans::TClusterId Parent = 0;
    NTableIndex::NKMeans::TClusterId Child = 0;

    EState State;
    const EState UploadState;

    NKMeans::TSampler Sampler;

    IDriver* Driver = nullptr;

    TLead Lead;

    ui64 TabletId = 0;
    ui64 BuildId = 0;

    ui64 ReadRows = 0;
    ui64 ReadBytes = 0;
    TString InvalidEmbeddingError;

    TBatchRowsUploader Uploader;

    TBufferData* LevelBuf = nullptr;
    TBufferData* PrefixBuf = nullptr;

    ui32 Dimensions = 0;
    ui32 K = 0;
    const ui32 MaxClusters = 0;
    const bool Adaptive = false;
    const ui32 AdaptiveLevels = 0;
    NTable::TPos EmbeddingPos = 0;
    NTable::TPos DataPos = 1;
    const ui32 OverlapClusters = 0;
    const double OverlapRatio = 0;
    bool OutForeign = false;

    const TIndexBuildScanSettings ScanSettings;

    TTags ScanTags;

    TActorId ResponseActorId;
    TAutoPtr<TEvDataShard::TEvPrefixKMeansResponse> Response;

    // FIXME: save PrefixRows as std::vector<std::pair<TSerializedCellVec, TSerializedCellVec>> to avoid parsing
    const ui32 PrefixColumns;
    // for PrefixKMeans, original table's primary key columns are passed separately,
    // because the prefix table contains them in a different order if they are both in PK and in the prefix
    ui32 DataColumnCount;
    TSerializedCellVec Prefix;
    TBufferData PrefixRows;
    bool IsFirstPrefixFeed = true;
    bool IsPrefixRowsValid = true;

    bool IsExhausted = false;
    bool PendingPrefixMapping = false;
    std::optional<size_t> NextCachedRow;
    std::optional<NTable::TPos> NextLevelRow;

    TVector<NScheme::TTypeInfo> KeyTypes;
    TSerializedCellVec LastAckedKey;
    TSerializedCellVec PendingCheckpointKey;
    ui64 NextCheckpointAtBytes = 0;
    std::unique_ptr<IClusters> Clusters;
    Ydb::Table::VectorIndexSettings DeferredSettings;
    ui32 DeferredRounds = 0;
    TPostingWriter PostingWriter{Uploader, ScanSettings};

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType()
    {
        return NKikimrServices::TActivity::LOCAL_KMEANS_SCAN_ACTOR;
    }

    TPrefixKMeansScan(ui64 tabletId, const TUserTable& table, const NKikimrTxDataShard::TEvPrefixKMeansRequest& request,
        const TActorId& responseActorId, TAutoPtr<TEvDataShard::TEvPrefixKMeansResponse>&& response,
        std::unique_ptr<IClusters>&& clusters)
        : TActorWithExceptionHandler{&TThis::StateWork}
        , Parent{request.GetChild()}
        , Child{Parent + 1}
        , State{EState::SAMPLE}
        , UploadState{request.GetUpload()}
        , Sampler(request.GetK(), request.GetSeed())
        , TabletId(tabletId)
        , BuildId{request.GetId()}
        , Uploader(request.GetDatabaseName(), request.GetScanSettings())
        , Dimensions(request.GetSettings().vector_dimension())
        , K(request.GetK())
        , MaxClusters(request.GetK())
        , Adaptive(request.GetAdaptive())
        , AdaptiveLevels(request.GetLevels() ? request.GetLevels() : 1)
        , OverlapClusters(request.GetOverlapClusters() ? request.GetOverlapClusters() : 1)
        , OverlapRatio(request.GetOverlapRatio())
        , ScanSettings(request.GetScanSettings())
        , ResponseActorId{responseActorId}
        , Response{std::move(response)}
        , PrefixColumns{request.GetPrefixColumns()}
        , KeyTypes(table.KeyColumnTypes)
        , Clusters(std::move(clusters))
        , DeferredSettings(request.GetSettings())
        , DeferredRounds(request.GetNeedsRounds())
    {
        YDB_LOG_INFO("Scan actor created",
            {"debug", Debug()});
        NextCheckpointAtBytes = ScanSettings.GetMaxCheckpointBytes();

        const bool toBuild = request.GetUpload() == NKikimrTxDataShard::UPLOAD_BUILD_TO_BUILD;
        OutForeign = OverlapClusters > 1 && request.GetOverlapOutForeign();

        const auto& embedding = request.GetEmbeddingColumn();
        const auto dataColumns = MakeUploadDataColumns(table, embedding, request.GetDataColumns(),
            request.GetIndexType(), request.GetSourcePrimaryKeyColumns());
        TVector<TString> data{dataColumns.begin(), dataColumns.end()};
        for (auto & col: request.GetSourcePrimaryKeyColumns()) {
            data.push_back(col);
        }
        ScanTags = MakeScanTags(table, embedding, {data.begin(), data.end()}, toBuild, EmbeddingPos, DataPos);
        // tags: __ydb_foreign [embedding] data... sourcePK...
        // Intermediate outputs and HNSW postings retain embeddings.
        DataColumnCount = ScanTags.size() - request.GetSourcePrimaryKeyColumns().size() - DataPos;
        Lead.To(ScanTags, {}, NTable::ESeek::Lower);
        if (request.HasKeyRange()) {
            TSerializedTableRange resumeRange;
            resumeRange.Load(request.GetKeyRange());
            auto scanRange = Intersect(KeyTypes, resumeRange.ToTableRange(), table.GetTableRange());
            Lead = CreateLeadFrom(scanRange);
            Lead.SetTags(ScanTags);
        }
        {
            Ydb::Type type;
            auto levelTypes = std::make_shared<NTxProxy::TUploadTypes>(3);
            type.set_type_id(NTableIndex::NKMeans::ClusterIdType);
            (*levelTypes)[0] = {NTableIndex::NKMeans::ParentColumn, type};
            (*levelTypes)[1] = {NTableIndex::NKMeans::IdColumn, type};
            type.set_type_id(Ydb::Type::STRING);
            (*levelTypes)[2] = {NTableIndex::NKMeans::CentroidColumn, type};
            LevelBuf = Uploader.AddDestination(request.GetLevelName(), std::move(levelTypes));
        }
        {
            auto outputTypes = MakeOutputTypes(table, UploadState, embedding,
                dataColumns, request.GetSourcePrimaryKeyColumns(), OutForeign);
            PostingWriter.SetOutput(Uploader.AddDestination(request.GetOutputName(), std::move(outputTypes)));
        }
        {
            auto types = GetAllTypes(table);

            auto prefixTypes = std::make_shared<NTxProxy::TUploadTypes>();
            prefixTypes->reserve(1 + PrefixColumns);

            Ydb::Type type;
            type.set_type_id(NTableIndex::NKMeans::ClusterIdType);
            prefixTypes->emplace_back(NTableIndex::NKMeans::IdColumn, type);

            auto addType = [&](const auto& column) {
                auto it = types.find(column);
                if (it != types.end()) {
                    NScheme::ProtoFromTypeInfo(it->second, type);
                    prefixTypes->emplace_back(it->first, type);
                    types.erase(it);
                }
            };
            for (const auto& column : table.KeyColumnIds | std::views::take(PrefixColumns)) {
                addType(table.Columns.at(column).Name);
            }

            PrefixBuf = Uploader.AddDestination(request.GetPrefixName(), std::move(prefixTypes));
        }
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

        if (LastAckedKey.GetBuffer()) {
            record.SetLastKeyAck(LastAckedKey.GetBuffer());
        }

        Uploader.Finish(record, status);

        if (InvalidEmbeddingError) {
            record.SetStatus(NKikimrIndexBuilder::EBuildStatus::BUILD_ERROR);
            auto* issue = record.AddIssues();
            issue->set_severity(NYql::TSeverityIds::S_ERROR);
            issue->set_message(InvalidEmbeddingError);
        }

        if (Response->Record.GetStatus() == NKikimrIndexBuilder::DONE) {
            YDB_LOG_NOTICE("Scan completed successfully",
                {"debug", Debug()},
                {"responseRecord", Response->Record.ShortDebugString()});
        } else {
            YDB_LOG_ERROR("Scan failed",
                {"debug", Debug()},
                {"responseRecord", Response->Record.ShortDebugString()});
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

        if (PostingWriter.HasPending() || !WritePrefixMapping() || (NextCachedRow && !ReplayPrefixRows(*NextCachedRow))) {
            return EScan::Sleep;
        }

        if (NextLevelRow && !FormLevelRows(*NextLevelRow)) {
            return EScan::Sleep;
        }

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

        if (Prefix && !TCellVectorsEquals{}(Prefix.GetCells(), key.subspan(0, PrefixColumns))) {
            if (!FinishPrefix()) {
                // Seek again to replay the prefix or finish its level uploads.
                return EScan::Reset;
            }
        }

        if (!Prefix) {
            Prefix = TSerializedCellVec{key.subspan(0, PrefixColumns)};
        }

        if (IsFirstPrefixFeed && IsPrefixRowsValid) {
            PrefixRows.AddRow(key, *row);
            if (HasReachedPrefixCacheLimits(PrefixRows, ScanSettings)) {
                PrefixRows.Clear();
                IsPrefixRowsValid = false;
            }
        }

        Feed(key, *row);

        if (InvalidEmbeddingError) {
            return EScan::Final;
        }

        return PostingWriter.HasPending() || Uploader.ShouldWaitUpload() ? EScan::Sleep : EScan::Feed;
    }

    EScan Exhausted() final
    {
        YDB_LOG_TRACE("Scan range exhausted",
            {"debug", Debug()});

        if (!FinishPrefix() && !NextCachedRow && !NextLevelRow) {
            return EScan::Reset;
        }

        IsExhausted = true;

        // call Seek to wait uploads
        return EScan::Reset;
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

        bool batchUploaded = Uploader.Handle(ev);

        if (Uploader.GetUploadStatus().IsSuccess()) {
            if (!PostingWriter.Resume()) {
                return;
            }
            if (batchUploaded && PendingCheckpointKey.GetBuffer() && Uploader.AllFlushed()
                && Uploader.GetUploadBytes() >= NextCheckpointAtBytes)
            {
                NextCheckpointAtBytes = Uploader.GetUploadBytes() + ScanSettings.GetMaxCheckpointBytes();;
                LastAckedKey = PendingCheckpointKey;
                PendingCheckpointKey = {};

                auto progress = MakeHolder<TEvDataShard::TEvPrefixKMeansResponse>();
                auto& rec = progress->Record;
                rec.SetId(BuildId);
                rec.SetTabletId(TabletId);
                rec.SetRequestSeqNoGeneration(Response->Record.GetRequestSeqNoGeneration());
                rec.SetRequestSeqNoRound(Response->Record.GetRequestSeqNoRound());
                rec.SetStatus(NKikimrIndexBuilder::EBuildStatus::IN_PROGRESS);
                rec.SetLastKeyAck(LastAckedKey.GetBuffer());
                Send(ResponseActorId, progress.Release());
            }
            Driver->Touch(EScan::Feed);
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

    void StartNewPrefix() {
        Parent = Child + MaxClusters;
        Child = Parent + 1;
        K = MaxClusters;
        State = EState::SAMPLE;
        Lead.Valid = true;
        Lead.Key = TSerializedCellVec(Prefix.GetCells());
        Lead.Relation = NTable::ESeek::Upper;
        Prefix = {};
        IsFirstPrefixFeed = true;
        IsPrefixRowsValid = true;
        PrefixRows.Clear();
        Sampler.Finish();
        if (Clusters) {
            Clusters->Clear();
        }
    }

    TString Debug() const
    {
        return TStringBuilder() << "TPrefixKMeansScan TabletId: " << TabletId << " Id: " << BuildId
            << " State: " << State
            << " Parent: " << Parent << " Child: " << Child
            << " " << Sampler.Debug()
            << " " << (Clusters ? Clusters->Debug() : "Clusters: null")
            << " " << Uploader.Debug();
    }

    bool FinishPrefix()
    {
        if (FinishPrefixImpl()) {
            YDB_LOG_TRACE("Prefix K-means iteration finished",
                {"debug", Debug()});
            return FormLevelRows(0);
        }

        IsFirstPrefixFeed = false;
        if (!IsPrefixRowsValid) {
            YDB_LOG_TRACE("Prefix K-means iteration incomplete, rescan required",
                {"debug", Debug()});
            return false;
        }

        YDB_LOG_TRACE("Prefix K-means iteration incomplete, replaying cached rows",
            {"cachedPrefixRowCount", PrefixRows.GetRows()},
            {"debug", Debug()});
        return ReplayPrefixRows(0);
    }

    bool ReplayPrefixRows(size_t pos)
    {
        if (!WritePrefixMapping()) {
            NextCachedRow = pos;
            return false;
        }

        const auto& rows = *PrefixRows.GetRowsData();
        for (;; pos = 0) {
            for (; pos < rows.size(); ++pos) {
                if (State == UploadState && Uploader.ShouldWaitUpload()) {
                    NextCachedRow = pos;
                    return false;
                }
                const auto& [key, value] = rows[pos];
                TSerializedCellVec row(value);
                Feed(key.GetCells(), row.GetCells());
                if (PostingWriter.HasPending()) {
                    NextCachedRow = pos + 1;
                    return false;
                }
            }
            NextCachedRow.reset();
            if (FinishPrefixImpl()) {
                YDB_LOG_TRACE("Prefix K-means iteration finished after replay",
                    {"debug", Debug()});
                return FormLevelRows(0);
            }
        }
    }

    bool FinishPrefixImpl()
    {
        if (State == EState::SAMPLE) {
            State = EState::KMEANS;
            const ui64 prefixRowCount = Sampler.GetTotalSeen();
            auto rows = Sampler.Finish().second;
            if (rows.size() == 0) {
                // We don't need to do anything,
                // because this datashard doesn't have valid embeddings for this prefix
                return true;
            }
            if (Adaptive && prefixRowCount > 0) {
                K = ::NKikimr::NKMeans::ComputeAdaptiveK(prefixRowCount, AdaptiveLevels, OverlapClusters, MaxClusters);
            }
            if (rows.size() > K) {
                rows.resize(K);
            }
            if (rows.size() < K) {
                // if this datashard have less than K valid embeddings for this parent
                // lets make single centroid for it
                rows.resize(1);
            }
            PendingPrefixMapping = true;
            // Set clusters
            bool ok = Clusters->SetClusters(std::move(rows));
            Y_ENSURE(ok);
            Clusters->SetRound(1);
            return false; // do KMEANS
        }

        if (State == EState::KMEANS) {
            if (Clusters->NextRound()) {
                State = UploadState;
                return false; // do UPLOAD_*
            } else {
                return false; // recompute KMEANS
            }
        }

        if (State == UploadState) {
            return true;
        }

        Y_ENSURE(false);
        return true;
    }

    bool WritePrefixMapping()
    {
        if (!PendingPrefixMapping) {
            return true;
        }

        const auto cells = Prefix.GetCells();
        TVector<TCell> key(::Reserve(cells.size() + 1));
        key.insert(key.end(), cells.begin(), cells.end());
        key.push_back(TCell::Make(Parent));
        while (!TryAddUploadRow(*PrefixBuf, ScanSettings, key, {})) {
            if (!Uploader.TryFlushRows(*PrefixBuf)) {
                return false;
            }
        }
        PendingPrefixMapping = false;
        return true;
    }

    void Feed(TArrayRef<const TCell> key, TArrayRef<const TCell> row)
    {
        switch (State) {
            case EState::SAMPLE:
                FeedSample(row);
                break;
            case EState::KMEANS:
                FeedKMeans(row);
                break;
            case EState::UPLOAD_BUILD_TO_BUILD:
                FeedBuildToBuild(key, row);
                break;
            case EState::UPLOAD_BUILD_TO_POSTING:
                FeedBuildToPosting(key, row);
                break;
            default:
                Y_ENSURE(false);
        }
    }

    void FeedSample(TArrayRef<const TCell> row)
    {
        if (row.at(EmbeddingPos).IsNull() || row.at(EmbeddingPos).Size() == 0) {
            return;
        }

        const auto embedding = row.at(EmbeddingPos).AsRef();

        if (!Clusters) {
            TString error;
            TStringBuf embeddingBuf(embedding.data(), embedding.size());
            Clusters = NKikimr::NKMeans::CreateClustersAutoDetect(DeferredSettings, embeddingBuf, DeferredRounds, error);
            if (!Clusters) {
                InvalidEmbeddingError = error;
                return;
            }
            Dimensions = DeferredSettings.vector_dimension();
        }

        if (!Clusters->IsExpectedFormat(embedding)) {
            if (!embedding.empty()) {
                InvalidEmbeddingError = Clusters->FormatError(embedding);
            }
            return;
        }

        Sampler.Add([&embedding](){
            return TString(embedding.data(), embedding.size());
        });
    }

    void FeedKMeans(TArrayRef<const TCell> row)
    {
        if (row.at(EmbeddingPos).IsNull()) {
            return;
        }
        if (auto pos = Clusters->FindCluster(row, EmbeddingPos); pos) {
            Clusters->AggregateToCluster(*pos, row.at(EmbeddingPos).AsRef());
        }
    }

    void FeedFinal(TArrayRef<const TCell> row, TArrayRef<const TCell> sourcePk,
        TArrayRef<const TCell> dataColumns, TArrayRef<const TCell> origKey, bool isPostingLevel)
    {
        if (row.at(EmbeddingPos).IsNull() || row.at(EmbeddingPos).Size() == 0) {
            return;
        }
        const auto embedding = row.at(EmbeddingPos).AsRef();
        if (!Clusters->IsExpectedFormat(embedding)) {
            if (!embedding.empty()) {
                InvalidEmbeddingError = Clusters->FormatError(embedding);
            }
            return;
        }
        auto& matches = PostingWriter.GetMatches();
        Clusters->FindClusters(row.at(EmbeddingPos).AsBuf(), matches, OverlapClusters, OverlapRatio);
        std::optional<bool> firstForeign;
        if (OutForeign) {
            firstForeign = false;
        }
        PostingWriter.WriteRow(Child, sourcePk, dataColumns, origKey, isPostingLevel, firstForeign);
    }

    void FeedBuildToBuild(TArrayRef<const TCell> key, TArrayRef<const TCell> row)
    {
        FeedFinal(row, row.Slice(DataPos+DataColumnCount), row.Slice(DataPos, DataColumnCount), key, false);
    }

    void FeedBuildToPosting(TArrayRef<const TCell> key, TArrayRef<const TCell> row)
    {
        FeedFinal(row, row.Slice(DataPos+DataColumnCount), row.Slice(DataPos, DataColumnCount), key, true);
    }

    bool FormLevelRows(NTable::TPos pos)
    {
        const bool isPostingLevel = UploadState == NKikimrTxDataShard::UPLOAD_BUILD_TO_POSTING;

        if (Clusters) {
            const auto& centroids = Clusters->GetClusters();
            while (pos < centroids.size()) {
                if (TryAddRowToLevel(*LevelBuf, ScanSettings, Parent, Child + pos, centroids[pos], isPostingLevel)) {
                    ++pos;
                } else if (!Uploader.TryFlushRows(*LevelBuf)) {
                    NextLevelRow = pos;
                    return false;
                }
            }
        }
        NextLevelRow.reset();
        PendingCheckpointKey = Prefix;
        StartNewPrefix();
        return true;
    }
};

class TDataShard::TTxHandleSafePrefixKMeansScan final: public NTabletFlatExecutor::TTransactionBase<TDataShard> {
public:
    TTxHandleSafePrefixKMeansScan(TDataShard* self, TEvDataShard::TEvPrefixKMeansRequest::TPtr&& ev)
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
    TEvDataShard::TEvPrefixKMeansRequest::TPtr Ev;
};

void TDataShard::Handle(TEvDataShard::TEvPrefixKMeansRequest::TPtr& ev, const TActorContext&)
{
    Execute(new TTxHandleSafePrefixKMeansScan(this, std::move(ev)));
}

void TDataShard::HandleSafe(TEvDataShard::TEvPrefixKMeansRequest::TPtr& ev, const TActorContext& ctx)
{
    auto& request = ev->Get()->Record;
    ApplyDefaultIndexBuildScanSettings(*request.MutableScanSettings(), false, AppData()->SchemeShardConfig);
    const ui64 id = request.GetId();
    TRowVersion rowVersion = GetMvccTxVersion(EMvccTxMode::ReadOnly);
    TScanRecord::TSeqNo seqNo = {request.GetSeqNoGeneration(), request.GetSeqNoRound()};

    try {
        auto response = MakeHolder<TEvDataShard::TEvPrefixKMeansResponse>();
        FillScanResponseCommonFields(*response, id, TabletID(), seqNo);

        YDB_LOG_NOTICE("Starting prefix K-means scan",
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
                YDB_LOG_ERROR("Rejecting invalid prefix K-means scan request",
                    {"tabletId", TabletID()},
                    {"request", request.ShortDebugString()},
                    {"responseRecord", response->Record.ShortDebugString()});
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
        if (request.GetUpload() != NKikimrTxDataShard::UPLOAD_BUILD_TO_BUILD
            && request.GetUpload() != NKikimrTxDataShard::UPLOAD_BUILD_TO_POSTING)
        {
            badRequest("Wrong upload");
        }

        if (request.GetK() == 0) {
            badRequest("Should be requested at least one cluster");
        }

        if (!request.GetLevelName()) {
            badRequest(TStringBuilder() << "Empty level table name");
        }
        if (!request.GetOutputName()) {
            badRequest(TStringBuilder() << "Empty output table name");
        }
        if (!request.GetPrefixName()) {
            badRequest(TStringBuilder() << "Empty prefix table name");
        }

        auto tags = GetAllTags(userTable);
        if (!tags.contains(request.GetEmbeddingColumn())) {
            badRequest(TStringBuilder() << "Unknown embedding column: " << request.GetEmbeddingColumn());
        }
        for (auto dataColumn : request.GetDataColumns()) {
            if (!tags.contains(dataColumn)) {
                badRequest(TStringBuilder() << "Unknown data column: " << dataColumn);
            }
        }
        if (request.GetPrefixColumns() <= 0) {
            badRequest("Should be requested on at least one prefix column");
        }
        if (request.GetPrefixColumns() > userTable.KeyColumnIds.size()) {
            badRequest(TStringBuilder() << "Should not be requested on more than " << userTable.KeyColumnIds.size() << " prefix columns");
        }
        if (request.GetSourcePrimaryKeyColumns().size() == 0) {
            badRequest("Request should include source primary key columns");
        }
        for (auto pkColumn : request.GetSourcePrimaryKeyColumns()) {
            if (!tags.contains(pkColumn)) {
                badRequest(TStringBuilder() << "Unknown source primary key column: " << pkColumn);
            }
        }

        if (trySendBadRequest()) {
            return;
        }

        // 3. Validating vector index settings
        TString error;
        auto clusters = NKikimr::NKMeans::CreateClusters(request.GetSettings(), request.GetNeedsRounds(), error);
        if (!clusters && !NKikimr::NKMeans::ValidateSettingsPartial(request.GetSettings(), error)) {
            badRequest(error);
            auto sent = trySendBadRequest();
            Y_ENSURE(sent);
            return;
        }
        TAutoPtr<NTable::IScan> scan = new TPrefixKMeansScan(
            TabletID(), userTable, request, ev->Sender, std::move(response), std::move(clusters)
        );

        StartScan(this, std::move(scan), id, seqNo, rowVersion, userTable.LocalTid);
    } catch (const std::exception& exc) {
        FailScan<TEvDataShard::TEvPrefixKMeansResponse>(id, TabletID(), ev->Sender, seqNo, exc, "TPrefixKMeansScan");
    }
}

}


#undef YDB_LOG_THIS_FILE_COMPONENT
