#pragma once

#include "index_utils.h"

#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BUILD_INDEX

namespace NKikimr {
namespace NSchemeShard {
using namespace NTableIndex;

struct TIndexBuildShardStatus {
    TSerializedTableRange Range;
    TString LastKeyAck;
    ui64 SeqNoRound = 0;
    size_t Index = 0; // used only in prefixed vector index: a unique number of shard in the list

    // Used in fulltext index build:
    ui64 DocCount = 0;
    ui64 TotalDocLength = 0;
    TString FirstToken;
    TString LastToken;
    NTableIndex::NFulltext::TDocCount FirstTokenRows = 0;
    NTableIndex::NFulltext::TDocCount LastTokenRows = 0;

    TString FirstPrefix;
    NTableIndex::NFulltext::TDocCount FirstPrefixDocCount = 0;
    NTableIndex::NFulltext::TDocCount FirstPrefixSumDocLength = 0;
    TString LastPrefix;
    NTableIndex::NFulltext::TDocCount LastPrefixDocCount = 0;
    NTableIndex::NFulltext::TDocCount LastPrefixSumDocLength = 0;

    NKikimrIndexBuilder::EBuildStatus Status = NKikimrIndexBuilder::EBuildStatus::INVALID;

    Ydb::StatusIds::StatusCode UploadStatus = Ydb::StatusIds::STATUS_CODE_UNSPECIFIED;
    TString DebugMessage;

    // Volatile high water for the current generated scan round; durable Processed spans all rounds.
    TMeteringStats ReceivedMetering = TMeteringStatsHelper::ZeroValue();
    TMeteringStats Processed = TMeteringStatsHelper::ZeroValue();

    TIndexBuildShardStatus(TSerializedTableRange range, TString lastKeyAck);

    TString ToString(TShardIdx shardIdx = InvalidShardIdx) const {
        TStringBuilder result;

        result << "TShardStatus {";

        if (shardIdx) {
            result << " ShardIdx: " << shardIdx;
        }
        result << " Status: " << NKikimrIndexBuilder::EBuildStatus_Name(Status);
        result << " UploadStatus: " << Ydb::StatusIds::StatusCode_Name(UploadStatus);
        result << " DebugMessage: " << DebugMessage;
        result << " SeqNoRound: " << SeqNoRound;
        result << " Processed: " << Processed.ShortDebugString();

        result << " }";

        return result;
    }
};

struct TValidateColumnConstraintShardStatus : TIndexBuildShardStatus {
    using TIndexBuildShardStatus::TIndexBuildShardStatus;
    NKikimrSetColumnConstraint::EValidateStatus ValidateStatus = NKikimrSetColumnConstraint::EValidateStatus::INVALID;
};

// TODO(???) [thank you, mbkkt]
// Separate it to 4 classes:
// > TBuildColumnsInfo
// > TBuildSecondaryInfo
// > TBuildVectorInfo
// > TSetColumnConstraintOperationInfo
// with single base TBuildInfo
struct TIndexBuildInfo: public TSimpleRefCount<TIndexBuildInfo> {
    using TPtr = TIntrusivePtr<TIndexBuildInfo>;

    virtual ~TIndexBuildInfo() = default;

    struct THnswBuildStatus {
        bool ShardReady = false;
        bool StatisticsReady = false;
        bool Building = false;
        bool Finished = false;
        bool Released = false;
        TString FallbackReason;
    };
    THashMap<ui64, THnswBuildStatus> HnswBuildStatuses;
    TInstant HnswProbeSentAt;
    enum class EHnswPhase : ui32 { Partitioning = 0, Building = 1, Releasing = 2 };
    EHnswPhase HnswPhase = EHnswPhase::Partitioning;
    TInstant HnswWaitStartedAt;
    ui64 HnswProbeRound = 0;
    TActorId HnswProbeReplyTo;
    bool HnswProgressScheduled = false;
    TPathId HnswPostingPathId;
    THashSet<ui64> HnswProbeTablets;

    enum class EState: ui32 {
        Invalid = 0,
        AlterMainTable = 5,
        CreateBuildSequence = 6,
        // Fulltext rowid auto-provisioning: parent fulltext build spawns + awaits child builds for the
        // __ydb_row_id column and the unique index on it, under the parent's shared lock.
        ProvisioningRowIdColumn = 7,
        ProvisioningRowIdUniqueIndex = 8,
        Locking = 10,
        GatheringStatistics = 20,
        Initiating = 30,
        Filling = 40,
        DropBuild = 45,
        CreateBuild = 46,
        LockBuild = 47,
        Applying = 50,
        Unlocking = 60,
        AlterSequence = 61,
        PrepareValidation = 62,
        AlterIndexTable = 63,
        // Vector index consistent build: take a main table snapshot and switch the
        // index to WriteOnly.
        PrepareVectorIndex = 64,
        Done = 200,

        Cancellation_Applying = 350,
        Cancellation_Unlocking = 360,
        Cancellation_DroppingColumns = 370,
        Cancelled = 400,

        Rejection_Applying = 500,
        Rejection_Unlocking = 510,
        Rejection_DroppingColumns = 520,
        Rejected = 550
    };

    enum class ESubState: ui32 {
        // Common
        None = 0,

        // Filling
        UniqIndexValidation = 100,
        PrepareValidation = 101,
        UniqConsistentValidation = 102,

        // Fulltext
        FulltextIndexStats = 200,
        FulltextIndexDictionary = 201,
        FulltextIndexBorders = 202,
        // Compact rowid-mode prepass: build the transient "row-id source" table (main re-keyed by the
        // dense seq) that the posting scan then reads so doc ids arrive ascending and densely packed.
        FulltextRowIdSrc = 203,
        FulltextIndexPrefixBorders = 204,

        RebuildReplacing = 300,
    };

    struct TColumnBuildInfo {
        TString ColumnName;
        ui32 ColumnId = 0;
        Ydb::TypedValue DefaultFromLiteral;
        bool NotNull = false;
        TString FamilyName;
        TString DefaultFromSequence;
        bool BitReverseSequenceValue = false;
        TMaybe<NKikimrSchemeOp::TDefaultExpressionColumnDescription> DefaultFromExpression;
        TString GeneratedProgram;

        TColumnBuildInfo(const TString& name, const TString& serializedLiteral, bool notNull, const TString& familyName)
            : ColumnName(name)
            , NotNull(notNull)
            , FamilyName(familyName)
        {
            Y_ENSURE(DefaultFromLiteral.ParseFromString(serializedLiteral));
        }

        TColumnBuildInfo(const TString& name, const Ydb::TypedValue& defaultFromLiteral, bool notNull, const TString& familyName)
            : ColumnName(name)
            , DefaultFromLiteral(defaultFromLiteral)
            , NotNull(notNull)
            , FamilyName(familyName)
        {
        }

        struct FromSequenceTag {};
        TColumnBuildInfo(FromSequenceTag, const TString& name, const Ydb::Type& columnType,
                         const TString& sequencePath, bool bitReverse, bool notNull, const TString& familyName)
            : ColumnName(name)
            , NotNull(notNull)
            , FamilyName(familyName)
            , DefaultFromSequence(sequencePath)
            , BitReverseSequenceValue(bitReverse)
        {
            *DefaultFromLiteral.mutable_type() = columnType;
        }

        bool IsFromSequence() const {
            return !DefaultFromSequence.empty();
        }

        bool FillAlterColumnDescription(NKikimrSchemeOp::TColumnDescription& column) const;

        void SerializeToProto(NKikimrIndexBuilder::TColumnBuildSetting* setting, const TString& tablePath) const {
            setting->SetColumnName(ColumnName);
            if (ColumnId) {
                setting->SetColumnId(ColumnId);
            }
            if (IsFromSequence()) {
                setting->set_default_from_sequence(JoinPath({tablePath, DefaultFromSequence}));
                setting->set_bit_reverse_sequence_value(BitReverseSequenceValue);
                if (DefaultFromLiteral.has_type()) {
                    *setting->mutable_default_from_literal()->mutable_type() = DefaultFromLiteral.type();
                }
            } else {
                setting->mutable_default_from_literal()->CopyFrom(DefaultFromLiteral);
            }

            if (DefaultFromExpression && !DefaultFromLiteral.has_value()) {
                *setting->mutable_default_from_expression() = *DefaultFromExpression;
            }

            setting->SetNotNull(NotNull);
            setting->SetFamily(FamilyName);
        }
    };

    enum class EBuildKind : ui32 {
        BuildKindUnspecified = 0,
        BuildSecondaryIndex = 10,
        BuildVectorIndex = 11,
        BuildPrefixedVectorIndex = 12,
        BuildSecondaryUniqueIndex = 13,
        BuildColumns = 20,
        BuildFulltext = 30,
    };

    TActorId CreateSender;
    ui64 SenderCookie = 0;

    TIndexBuildId Id;
    TString Uid;
    TMaybe<TString> UserSID;

    TPathId DomainPathId;
    TPathId TablePathId;
    // Schema version resolved by KQP before compiling a STORED expression.
    // Zero for builds created without a schema guard.
    ui64 ExpectedTableSchemaVersion = 0;
    NKikimrSchemeOp::EIndexType IndexType = NKikimrSchemeOp::EIndexTypeInvalid;

    EBuildKind BuildKind = EBuildKind::BuildKindUnspecified;
    bool IsRebuild = false;

    TString IndexName;
    // Empty for builds started before online rebuilds were supported.
    TString RebuildIndexName;

    const TString& GetBuildIndexName() const {
        return RebuildIndexName.empty() ? IndexName : RebuildIndexName;
    }

    TVector<TString> IndexColumns;
    TVector<TString> DataColumns;
    TVector<TString> FillIndexColumns;
    TVector<TString> FillDataColumns;

    NKikimrIndexBuilder::TIndexBuildScanSettings ScanSettings;

    TVector<TColumnBuildInfo> BuildColumns;

    TString TargetName;
    TVector<NKikimrSchemeOp::TTableDescription> ImplTableDescriptions;

    size_t IndexPartitions = 0;
    size_t IndexHistogramFields = 0;
    std::shared_ptr<TEqHeightHistogram> IndexHistogram;

    std::variant<std::monostate,
        NKikimrSchemeOp::TVectorIndexKmeansTreeDescription,
        NKikimrSchemeOp::THnswIndexDescription,
        NKikimrSchemeOp::TFulltextIndexDescription> SpecializedIndexDescription;

    const Ydb::Table::KMeansTreeSettings* TryGetVectorSettings() const {
        if (IndexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
            if (const auto* description = std::get_if<NKikimrSchemeOp::THnswIndexDescription>(&SpecializedIndexDescription)) {
                return &description->GetSettings();
            }
        } else if (IndexType == NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree) {
            if (const auto* description = std::get_if<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(&SpecializedIndexDescription)) {
                return &description->GetSettings();
            }
        }
        return nullptr;
    }

    void RestoreSpecializedIndexDescription(const NKikimrSchemeOp::TIndexCreationConfig& config);

    const Ydb::Table::KMeansTreeSettings& GetVectorSettings() const {
        if (IndexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
            return std::get<NKikimrSchemeOp::THnswIndexDescription>(SpecializedIndexDescription).GetSettings();
        }
        return std::get<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(SpecializedIndexDescription).GetSettings();
    }

    Ydb::Table::KMeansTreeSettings& MutableVectorSettings() {
        if (IndexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
            return *std::get<NKikimrSchemeOp::THnswIndexDescription>(SpecializedIndexDescription).MutableSettings();
        }
        return *std::get<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(SpecializedIndexDescription).MutableSettings();
    }

    Ydb::Table::VectorIndexSettings GetKMeansVectorSettings() const {
        auto settings = GetVectorSettings().settings();
        if (IndexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
            // Routing uses KMeans without changing the persisted HNSW settings.
            settings.clear_m();
            settings.clear_ef_construction();
            settings.clear_min_rows();
            settings.clear_delta_rows();
        }
        return settings;
    }

    struct TKMeans {
        // TODO(mbkkt) move to TVectorIndexKmeansTreeDescription
        ui32 K = 0;
        ui32 Levels = 0;
        ui32 Rounds = 0;
        ui32 OverlapClusters = 0;
        double OverlapRatio = 0;
        bool IsPrefixed = false;
        bool Adaptive = false;

        // progress
        enum EState : ui32 {
            Sample = 0,
            ReshuffleLegacy, // deprecated, should not be used in new code
            MultiLocal,
            Recompute,
            Filter,
            FilterBorders,
            RebuildDrop,    // dropping old impl tables for rebuild
            RebuildCreate,  // creating new impl tables for rebuild
            Reshuffle,
            UploadClusters, // new version of Sample+Upload which runs after Reshuffle
            Delta,
        };
        ui32 Level = 1;
        ui32 Round = 0;
        bool IsEmpty = false;
        bool NeedVectorAutodetect = false;

        EState State = Sample;

        bool AlterPrefixSequenceDone = false;

        NTableIndex::NKMeans::TClusterId ParentBegin = 0;  // included
        NTableIndex::NKMeans::TClusterId Parent = ParentBegin;

        NTableIndex::NKMeans::TClusterId ChildBegin = 1;  // included
        NTableIndex::NKMeans::TClusterId Child = ChildBegin;

        struct TFilterBorderGroup {
            struct TCandidate {
                ui64 Parent;
                double Distance;
                TCell Foreign;
                size_t PayloadIndex;
            };

            THashMap<TString, size_t> PayloadIndices;
            TVector<TString> Payloads;
            TVector<TCandidate> Candidates;

            size_t AddPayload(TString data) {
                const auto [it, inserted] = PayloadIndices.emplace(data, Payloads.size());
                if (inserted) {
                    Payloads.emplace_back(std::move(data));
                }
                return it->second;
            }
        };

        TVector<TString> FilterBorderRows;
        TMap<TString, TFilterBorderGroup> CompactFilterBorders;
        TMap<std::pair<ui32, TShardIdx>, ui32> StoredCompactFilterBorders;
        TMeteringStats BorderUploadMetering;

        void AddCompactFilterBorder(NKikimrTxDataShard::TKMeansFilterBorder& border);
        void EraseStoredCompactFilterBorders(NIceDb::TNiceDb& db, TIndexBuildId buildId) const;

        ui64 TableSize = 0;

        ui64 ParentEnd() const noexcept;
        ui64 ChildEnd() const noexcept;

        ui64 ParentCount() const noexcept;
        ui64 ChildCount() const noexcept;

        TString DebugString() const;

        bool NeedsAnotherLevel() const noexcept;
        bool NeedsAnotherParent() const noexcept;
        bool NextParent() noexcept;
        bool NextLevel() noexcept;
        void PrefixIndexDone(ui64 shards);

        void Set(ui32 level,
            NTableIndex::NKMeans::TClusterId parentBegin, NTableIndex::NKMeans::TClusterId parent,
            NTableIndex::NKMeans::TClusterId childBegin, NTableIndex::NKMeans::TClusterId child,
            ui32 state, ui64 tableSize, ui32 round, bool isEmpty);

        NKikimrTxDataShard::EKMeansState GetUpload() const;

        TString WriteTo(bool needsBuildTable = false) const;
        TString ReadFrom() const;
        int NextBuildIndex() const;
        const char* NextBuildSuffix() const;

        std::pair<NTableIndex::NKMeans::TClusterId, NTableIndex::NKMeans::TClusterId> RangeToBorders(const TSerializedTableRange& range) const;

        TString RangeToDebugStr(const TSerializedTableRange& range) const;

    private:
        void NextLevel(ui64 childCount) noexcept;
    };
    TKMeans KMeans;

    EState State = EState::Invalid;
    ESubState SubState = ESubState::None;
private:
    TString Issue;
public:
    TInstant StartTime = TInstant::Zero();
    TInstant EndTime = TInstant::Zero();
    bool IsBroken = false;

    TSet<TActorId> Subscribers;

    bool CancelRequested = false;

    bool AlterMainTableTxDone = false;
    bool LockTxDone = false;
    bool InitiateTxDone = false;
    bool ApplyTxDone = false;
    bool UnlockTxDone = false;
    bool DropColumnsTxDone = false;
    TInstant CleanupRetryAt;
    ui32 CleanupRetryCount = 0;
    bool CleanupRetryReady = false;
    bool CleanupAllocationPending = false;
    bool CreateBuildSequenceTxDone = false;
    bool TxIdAllocationRequested = false;

    bool BillingEventIsScheduled = false;

    TTxId AlterMainTableTxId = TTxId();
    TTxId LockTxId = TTxId();
    TTxId InitiateTxId = TTxId();
    TTxId ApplyTxId = TTxId();
    TTxId UnlockTxId = TTxId();
    TTxId DropColumnsTxId = TTxId();
    TTxId CreateBuildSequenceTxId = TTxId();

    NKikimrScheme::EStatus AlterMainTableTxStatus = NKikimrScheme::StatusSuccess;
    NKikimrScheme::EStatus LockTxStatus = NKikimrScheme::StatusSuccess;
    NKikimrScheme::EStatus InitiateTxStatus = NKikimrScheme::StatusSuccess;
    NKikimrScheme::EStatus ApplyTxStatus = NKikimrScheme::StatusSuccess;
    NKikimrScheme::EStatus UnlockTxStatus = NKikimrScheme::StatusSuccess;
    NKikimrScheme::EStatus DropColumnsTxStatus = NKikimrScheme::StatusSuccess;
    NKikimrScheme::EStatus CreateBuildSequenceTxStatus = NKikimrScheme::StatusSuccess;

    // Fulltext rowid auto-provisioning (parent fulltext build): when a fulltext index is built on a
    // custom-PK table without the rowid infrastructure, the parent build first spawns child builds -
    // a BuildColumns child for the __ydb_row_id column (NeedColumn) and/or a BuildSecondaryUniqueIndex child
    // for the unique index on __ydb_row_id (NeedUniqueIndex) - that run under the parent's shared lock,
    // before the fulltext index itself is built. The child build ids are remembered for await + resume.
    bool FulltextNeedsRowIdColumn = false;
    bool FulltextNeedsUniqueIndex = false;
    // Name of the auto-provisioned unique index (NFulltext::RowIdUniqueIndexName); persisted for
    // restart determinism and so rollback targets the right child.
    TString AutoUniqueIndexName;
    TIndexBuildId RowIdColumnBuildId = TIndexBuildId();   // child BuildColumns id (0 if none/not yet spawned)
    TIndexBuildId RowIdUniqueBuildId = TIndexBuildId();   // child BuildSecondaryUniqueIndex id

    // Set on a spawned child build: links it back to the parent fulltext build so the child wakes the
    // parent (Progress) when it reaches a terminal state. The child is otherwise a fully normal build.
    TIndexBuildId ParentBuildId = TIndexBuildId();

    TStepId SnapshotStep;
    TTxId SnapshotTxId;

    // Vector index consistent build: main table snapshot taken after the levels are
    // built. Delta scans apply main table changes in (SnapshotTxId, DeltaSnapshotTxId].
    TTxId DeltaSnapshotTxId;
    TStepId DeltaSnapshotStep;

    TDuration ReBillPeriod = TDuration::Seconds(10);

    TMap<TShardIdx, TIndexBuildShardStatus> Shards;
    TDeque<TShardIdx> ToUploadShards;
    THashSet<TShardIdx> InProgressShards;
    std::vector<TShardIdx> DoneShards;
    ui32 MaxInProgressShards = 32;

    THashSet<TTxId> DependencyTxIds; // volatile set of concurrent tx(s)

    TMeteringStats Processed = TMeteringStatsHelper::ZeroValue();
    TMeteringStats Billed = TMeteringStatsHelper::ZeroValue();

    struct TSample {
        struct TRow {
            ui64 P = 0;
            TString Row;

            explicit TRow(ui64 p, TString&& row)
                : P{p}
                , Row{std::move(row)}
            {
            }

            bool operator<(const TRow& other) const {
                return P < other.P;
            }
        };
        using TRows = TVector<TRow>;

        TRows Rows;
        ui64 MaxProbability = std::numeric_limits<ui64>::max();
        enum class EState {
            Collect = 0,
            Upload,
            Done,
        };
        EState State = EState::Collect;

        TString DebugString() const {
            return TStringBuilder()
                << "{ "
                << "State = " << State
                << ", Rows = " << Rows.size()
                << ", MaxProbability = " << MaxProbability
                << " }";
        }

        bool MakeWeakTop(ui64 k) {
            // 2 * k is needed to make it linear, 2 * N at all.
            // x * k approximately is x / (x - 1) * N, but with larger x more memory used
            if (Rows.size() < 2 * k) {
                return false;
            }
            MakeTop(k);
            return true;
        }

        void MakeStrictTop(ui64 k) {
            // The idea is send to shards smallest possible max probability
            // Even if only single element was pushed from last time,
            // we want to account it and decrease max possible probability.
            // to potentially decrease counts of serialized and sent by network rows
            if (Rows.size() < k) {
                return;
            }
            if (Rows.size() == k) {
                if (Y_UNLIKELY(MaxProbability == std::numeric_limits<ui64>::max())) {
                    MaxProbability = std::max_element(Rows.begin(), Rows.end())->P;
                }
                return;
            }
            MakeTop(k);
        }

        void Clear() {
            Rows.clear();
            MaxProbability = std::numeric_limits<ui64>::max();
            State = EState::Collect;
        }

        void Add(ui64 probability, TString data) {
            Rows.emplace_back(probability, std::move(data));
            MaxProbability = std::max(probability + 1, MaxProbability + 1) - 1;
        }

    private:
        void MakeTop(ui64 k) {
            Y_ENSURE(k > 0);
            auto kth = Rows.begin() + k - 1;
            // TODO(mbkkt) use floyd rivest
            std::nth_element(Rows.begin(), kth, Rows.end());
            Rows.erase(kth + 1, Rows.end());
            Y_ENSURE(kth->P < MaxProbability);
            MaxProbability = kth->P;
        }
    };
    TSample Sample;

    std::unique_ptr<NKikimr::NKMeans::IClusters> Clusters;

    TString DebugString() const {
        auto result = TStringBuilder() << BuildKind << " " << State << "/" << SubState << " ";

        if (IsBuildVectorIndex()) {
            result << KMeans.DebugString() << ", "
                << "{ Rows = " << Sample.Rows.size()
                << ", Sample = " << Sample.State
                << ", Clusters = " << (Clusters ? Clusters->GetClusters().size() : 0) << " }, ";
        }

        result
            << "{ Done = " << DoneShards.size()
            << ", ToUpload = " << ToUploadShards.size()
            << ", InProgress = " << InProgressShards.size() << " }";

        return result;
    }

    static bool IsValidState(EState value);
    static bool IsValidSubState(ESubState value);
    static bool IsValidBuildKind(EBuildKind value);

    struct TClusterShards {
        NTableIndex::NKMeans::TClusterId From = std::numeric_limits<NTableIndex::NKMeans::TClusterId>::max();
        std::vector<TShardIdx> Shards;
    };
    TMap<NTableIndex::NKMeans::TClusterId, TClusterShards> Cluster2Shards; // To => { From, Shards }

    void AddParent(const TSerializedTableRange& range, TShardIdx shard);

    template<class TRow>
    void AddBuildColumnInfo(const TRow& row) {
        TString columnName = row.template GetValue<Schema::BuildColumnOperationSettings::ColumnName>();
        TString defaultFromLiteral = row.template GetValue<Schema::BuildColumnOperationSettings::DefaultFromLiteral>();
        bool notNull = row.template GetValue<Schema::BuildColumnOperationSettings::NotNull>();
        TString familyName = row.template GetValue<Schema::BuildColumnOperationSettings::FamilyName>();
        TString defaultFromSequence = row.template GetValueOrDefault<Schema::BuildColumnOperationSettings::DefaultFromSequence>(TString{});
        bool bitReverseSequenceValue = row.template GetValueOrDefault<Schema::BuildColumnOperationSettings::BitReverseSequenceValue>(false);
        auto& column = BuildColumns.emplace_back(columnName, defaultFromLiteral, notNull, familyName);
        column.ColumnId = row.template GetValueOrDefault<Schema::BuildColumnOperationSettings::BuildColumnId>();
        column.DefaultFromSequence = defaultFromSequence;
        column.BitReverseSequenceValue = bitReverseSequenceValue;

        const auto expression = row.template GetValueOrDefault<Schema::BuildColumnOperationSettings::DefaultFromExpression>(TString{});
        if (!expression.empty()) {
            Y_ENSURE(column.DefaultFromExpression.ConstructInPlace().ParseFromString(expression));
        }
        column.GeneratedProgram = row.template GetValueOrDefault<Schema::BuildColumnOperationSettings::GeneratedProgram>();
    }

    template<class TRowSetType>
    void AddIndexColumnInfo(const TRowSetType& row) {

        TString columnName =
            row.template GetValue<Schema::IndexBuildColumns::ColumnName>();
        EIndexColumnKind columnKind =
            row.template GetValueOrDefault<Schema::IndexBuildColumns::ColumnKind>(
                EIndexColumnKind::KeyColumn);
        ui32 columnNo = row.template GetValue<Schema::IndexBuildColumns::ColumnNo>();

        Y_ENSURE(columnNo == (IndexColumns.size() + DataColumns.size()),
                   "Unexpected non contiguous column number# "
                       << columnNo << " indexColumns# "
                       << IndexColumns.size() << " dataColumns# "
                       << DataColumns.size());

        switch (columnKind) {
        case EIndexColumnKind::KeyColumn:
            IndexColumns.push_back(columnName);
            break;
        case EIndexColumnKind::DataColumn:
            DataColumns.push_back(columnName);
            break;
        default:
            Y_ENSURE(false, "Unknown column kind# " << (int)columnKind);
            break;
        }
    }

    template<class TRow>
    static void FillFromRow(const TRow& row, TIndexBuildInfo* indexInfo) {
        Y_ENSURE(indexInfo); // TODO: pass by ref

        TIndexBuildId id = row.template GetValue<Schema::IndexBuild::Id>();
        TString uid = row.template GetValue<Schema::IndexBuild::Uid>();

        // note: essential fields go first to be filled if an error occurs
        indexInfo->Id = id;
        indexInfo->Uid = uid;

        indexInfo->Issue =
            row.template GetValueOrDefault<Schema::IndexBuild::Issue>();

        indexInfo->State = TIndexBuildInfo::EState(
            row.template GetValue<Schema::IndexBuild::State>());
        if (!IsValidState(indexInfo->State)) {
            indexInfo->IsBroken = true;
            indexInfo->AddIssue(TStringBuilder() << "Unknown build state: " << ui32(indexInfo->State));
            indexInfo->State = TIndexBuildInfo::EState::Invalid;
        }
        indexInfo->SubState = TIndexBuildInfo::ESubState(
            row.template GetValueOrDefault<Schema::IndexBuild::SubState>(ui32(TIndexBuildInfo::ESubState::None)));
        if (!IsValidSubState(indexInfo->SubState)) {
            indexInfo->IsBroken = true;
            indexInfo->AddIssue(TStringBuilder() << "Unknown build sub-state: " << ui32(indexInfo->SubState));
            indexInfo->SubState = TIndexBuildInfo::ESubState::None;
        }

        // note: please note that here we specify BuildSecondaryIndex as operation default,
        // because previously this table was dedicated for build secondary index operations only.
        indexInfo->BuildKind = TIndexBuildInfo::EBuildKind(
            row.template GetValueOrDefault<Schema::IndexBuild::BuildKind>(
                ui32(TIndexBuildInfo::EBuildKind::BuildSecondaryIndex)));
        if (!IsValidBuildKind(indexInfo->BuildKind)) {
            indexInfo->IsBroken = true;
            indexInfo->AddIssue(TStringBuilder() << "Unknown build kind: " << ui32(indexInfo->BuildKind));
            indexInfo->BuildKind = TIndexBuildInfo::EBuildKind::BuildKindUnspecified;
        }

        indexInfo->DomainPathId =
            TPathId(row.template GetValue<Schema::IndexBuild::DomainOwnerId>(),
                    row.template GetValue<Schema::IndexBuild::DomainLocalId>());

        indexInfo->TablePathId =
            TPathId(row.template GetValue<Schema::IndexBuild::TableOwnerId>(),
                    row.template GetValue<Schema::IndexBuild::TableLocalId>());

        indexInfo->ExpectedTableSchemaVersion = row.template GetValueOrDefault<Schema::IndexBuild::ExpectedTableSchemaVersion>();
        indexInfo->TargetName = row.template GetValueOrDefault<Schema::IndexBuild::ColumnBuildTargetName>();
        indexInfo->IndexName = row.template GetValue<Schema::IndexBuild::IndexName>();
        indexInfo->RebuildIndexName = row.template GetValueOrDefault<Schema::IndexBuild::RebuildIndexName>();
        indexInfo->IndexType = row.template GetValue<Schema::IndexBuild::IndexType>();

        indexInfo->CancelRequested =
            row.template GetValueOrDefault<Schema::IndexBuild::CancelRequest>(false);
        if (row.template HaveValue<Schema::IndexBuild::UserSID>()) {
            indexInfo->UserSID = row.template GetValue<Schema::IndexBuild::UserSID>();
        }
        indexInfo->StartTime = TInstant::Seconds(row.template GetValueOrDefault<Schema::IndexBuild::StartTime>());
        indexInfo->EndTime = TInstant::Seconds(row.template GetValueOrDefault<Schema::IndexBuild::EndTime>());

        indexInfo->LockTxId =
            row.template GetValueOrDefault<Schema::IndexBuild::LockTxId>(
                indexInfo->LockTxId);
        indexInfo->LockTxStatus =
            row.template GetValueOrDefault<Schema::IndexBuild::LockTxStatus>(
                indexInfo->LockTxStatus);
        indexInfo->LockTxDone =
            row.template GetValueOrDefault<Schema::IndexBuild::LockTxDone>(
                indexInfo->LockTxDone);

        indexInfo->InitiateTxId =
            row.template GetValueOrDefault<Schema::IndexBuild::InitiateTxId>(
                indexInfo->InitiateTxId);
        indexInfo->InitiateTxStatus =
            row.template GetValueOrDefault<Schema::IndexBuild::InitiateTxStatus>(
                indexInfo->InitiateTxStatus);
        indexInfo->InitiateTxDone =
            row.template GetValueOrDefault<Schema::IndexBuild::InitiateTxDone>(
                indexInfo->InitiateTxDone);

        indexInfo->ScanSettings.SetMaxBatchRows(
            row.template GetValue<Schema::IndexBuild::MaxBatchRows>());
        indexInfo->ScanSettings.SetMaxBatchBytes(
            row.template GetValue<Schema::IndexBuild::MaxBatchBytes>());
        indexInfo->MaxInProgressShards =
            row.template GetValue<Schema::IndexBuild::MaxShards>();
        indexInfo->ScanSettings.SetMaxBatchRetries(
            row.template GetValueOrDefault<Schema::IndexBuild::MaxRetries>(
                indexInfo->ScanSettings.GetMaxBatchRetries()));

        indexInfo->ApplyTxId =
            row.template GetValueOrDefault<Schema::IndexBuild::ApplyTxId>(
                indexInfo->ApplyTxId);
        indexInfo->ApplyTxStatus =
            row.template GetValueOrDefault<Schema::IndexBuild::ApplyTxStatus>(
                indexInfo->ApplyTxStatus);
        indexInfo->HnswWaitStartedAt = TInstant::MicroSeconds(
            row.template GetValueOrDefault<Schema::IndexBuild::HnswWaitStartedAt>(0));
        indexInfo->HnswProbeRound = row.template GetValueOrDefault<Schema::IndexBuild::HnswProbeRound>(0);
        indexInfo->HnswPhase = EHnswPhase(row.template GetValueOrDefault<Schema::IndexBuild::HnswPhase>());
        indexInfo->ApplyTxDone =
            row.template GetValueOrDefault<Schema::IndexBuild::ApplyTxDone>(
                indexInfo->ApplyTxDone);

        indexInfo->UnlockTxId =
            row.template GetValueOrDefault<Schema::IndexBuild::UnlockTxId>(
                indexInfo->UnlockTxId);
        indexInfo->UnlockTxStatus =
            row.template GetValueOrDefault<Schema::IndexBuild::UnlockTxStatus>(
                indexInfo->UnlockTxStatus);
        indexInfo->UnlockTxDone =
            row.template GetValueOrDefault<Schema::IndexBuild::UnlockTxDone>(
                indexInfo->UnlockTxDone);

        indexInfo->AlterMainTableTxId =
            row.template GetValueOrDefault<Schema::IndexBuild::AlterMainTableTxId>(
                indexInfo->AlterMainTableTxId);
        indexInfo->AlterMainTableTxStatus =
            row.template GetValueOrDefault<Schema::IndexBuild::AlterMainTableTxStatus>(
                indexInfo->AlterMainTableTxStatus);
        indexInfo->AlterMainTableTxDone =
            row.template GetValueOrDefault<Schema::IndexBuild::AlterMainTableTxDone>(
                indexInfo->AlterMainTableTxDone);

        indexInfo->DropColumnsTxId =
            row.template GetValueOrDefault<Schema::IndexBuild::DropColumnsTxId>(
                indexInfo->DropColumnsTxId);
        indexInfo->DropColumnsTxStatus =
            row.template GetValueOrDefault<Schema::IndexBuild::DropColumnsTxStatus>(
                indexInfo->DropColumnsTxStatus);
        indexInfo->DropColumnsTxDone =
            row.template GetValueOrDefault<Schema::IndexBuild::DropColumnsTxDone>(
                indexInfo->DropColumnsTxDone);

        indexInfo->CreateBuildSequenceTxId =
            row.template GetValueOrDefault<Schema::IndexBuild::CreateBuildSequenceTxId>(
                indexInfo->CreateBuildSequenceTxId);
        indexInfo->CreateBuildSequenceTxStatus =
            row.template GetValueOrDefault<Schema::IndexBuild::CreateBuildSequenceTxStatus>(
                indexInfo->CreateBuildSequenceTxStatus);
        indexInfo->CreateBuildSequenceTxDone =
            row.template GetValueOrDefault<Schema::IndexBuild::CreateBuildSequenceTxDone>(
                indexInfo->CreateBuildSequenceTxDone);

        indexInfo->FulltextNeedsRowIdColumn =
            row.template GetValueOrDefault<Schema::IndexBuild::FulltextNeedsRowIdColumn>(
                indexInfo->FulltextNeedsRowIdColumn);
        indexInfo->FulltextNeedsUniqueIndex =
            row.template GetValueOrDefault<Schema::IndexBuild::FulltextNeedsUniqueIndex>(
                indexInfo->FulltextNeedsUniqueIndex);
        indexInfo->AutoUniqueIndexName =
            row.template GetValueOrDefault<Schema::IndexBuild::AutoUniqueIndexName>(
                indexInfo->AutoUniqueIndexName);
        indexInfo->RowIdColumnBuildId =
            row.template GetValueOrDefault<Schema::IndexBuild::RowIdColumnBuildId>(
                indexInfo->RowIdColumnBuildId);
        indexInfo->RowIdUniqueBuildId =
            row.template GetValueOrDefault<Schema::IndexBuild::RowIdUniqueBuildId>(
                indexInfo->RowIdUniqueBuildId);
        indexInfo->ParentBuildId =
            row.template GetValueOrDefault<Schema::IndexBuild::ParentBuildId>(
                indexInfo->ParentBuildId);

        indexInfo->IsRebuild =
            row.template GetValueOrDefault<Schema::IndexBuild::IsRebuild>(false);

        indexInfo->Billed.SetUploadRows(row.template GetValueOrDefault<Schema::IndexBuild::UploadRowsBilled>(0));
        indexInfo->Billed.SetUploadBytes(row.template GetValueOrDefault<Schema::IndexBuild::UploadBytesBilled>(0));
        indexInfo->Billed.SetReadRows(row.template GetValueOrDefault<Schema::IndexBuild::ReadRowsBilled>(0));
        indexInfo->Billed.SetReadBytes(row.template GetValueOrDefault<Schema::IndexBuild::ReadBytesBilled>(0));
        indexInfo->Billed.SetCpuTimeUs(row.template GetValueOrDefault<Schema::IndexBuild::CpuTimeUsBilled>(0));

        indexInfo->Processed.SetUploadRows(row.template GetValueOrDefault<Schema::IndexBuild::UploadRowsProcessed>(0));
        indexInfo->Processed.SetUploadBytes(row.template GetValueOrDefault<Schema::IndexBuild::UploadBytesProcessed>(0));
        indexInfo->Processed.SetReadRows(row.template GetValueOrDefault<Schema::IndexBuild::ReadRowsProcessed>(0));
        indexInfo->Processed.SetReadBytes(row.template GetValueOrDefault<Schema::IndexBuild::ReadBytesProcessed>(0));
        indexInfo->Processed.SetCpuTimeUs(row.template GetValueOrDefault<Schema::IndexBuild::CpuTimeUsProcessed>(0));

        // Restore the operation details, including absent or mismatched descriptions.
        NKikimrSchemeOp::TIndexCreationConfig creationConfig;
        if (row.template HaveValue<Schema::IndexBuild::CreationConfig>()) {
            Y_ENSURE(creationConfig.ParseFromString(row.template GetValue<Schema::IndexBuild::CreationConfig>()));

            auto& descriptions = *creationConfig.MutableIndexImplTableDescriptions();
            indexInfo->ImplTableDescriptions.reserve(descriptions.size());
            for (auto& description : descriptions) {
                indexInfo->ImplTableDescriptions.emplace_back(std::move(description));
            }
        }
        indexInfo->RestoreSpecializedIndexDescription(creationConfig);

        YDB_LOG_DEBUG("Restored index build",
            {"buildId", indexInfo->Id},
            {"indexInfo", *indexInfo},
        );
    }

    template<class TRow>
    void AddShardStatus(const TRow& row) {
        TShardIdx shardIdx =
            TShardIdx(row.template GetValue<
                          Schema::IndexBuildShardStatus::OwnerShardIdx>(),
                      row.template GetValue<
                          Schema::IndexBuildShardStatus::LocalShardIdx>());

        NKikimrTx::TKeyRange range =
            row.template GetValue<Schema::IndexBuildShardStatus::Range>();
        TString lastKeyAck =
            row.template GetValue<Schema::IndexBuildShardStatus::LastKeyAck>();

        TSerializedTableRange bound{range};
        YDB_LOG_DEBUG("AddShardStatus",
            {"buildId", Id},
            {"shardIdx", shardIdx},
        );
        if (BuildKind == TIndexBuildInfo::EBuildKind::BuildVectorIndex &&
            KMeans.State != TIndexBuildInfo::TKMeans::Delta &&
            KMeans.State != TIndexBuildInfo::TKMeans::Filter &&
            KMeans.State != TIndexBuildInfo::TKMeans::FilterBorders)
        {
            AddParent(bound, shardIdx);
        }
        Shards.emplace(
            shardIdx, TIndexBuildShardStatus(std::move(bound), std::move(lastKeyAck)));
        TIndexBuildShardStatus &shardStatus = Shards.at(shardIdx);

        shardStatus.Status =
            row.template GetValue<Schema::IndexBuildShardStatus::Status>();

        shardStatus.DebugMessage = row.template GetValueOrDefault<
            Schema::IndexBuildShardStatus::Message>();
        shardStatus.UploadStatus = row.template GetValueOrDefault<
            Schema::IndexBuildShardStatus::UploadStatus>(
            Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);

        shardStatus.Processed.SetUploadRows(row.template GetValueOrDefault<Schema::IndexBuildShardStatus::UploadRowsProcessed>(0));
        shardStatus.Processed.SetUploadBytes(row.template GetValueOrDefault<Schema::IndexBuildShardStatus::UploadBytesProcessed>(0));
        shardStatus.Processed.SetReadRows(row.template GetValueOrDefault<Schema::IndexBuildShardStatus::ReadRowsProcessed>(0));
        shardStatus.Processed.SetReadBytes(row.template GetValueOrDefault<Schema::IndexBuildShardStatus::ReadBytesProcessed>(0));
        shardStatus.Processed.SetCpuTimeUs(row.template GetValueOrDefault<Schema::IndexBuildShardStatus::CpuTimeUsProcessed>(0));
        Processed += shardStatus.Processed;

        shardStatus.DocCount = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::DocCount>(0);
        shardStatus.TotalDocLength = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::TotalDocLength>(0);
        shardStatus.FirstToken = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::FirstToken>();
        shardStatus.FirstTokenRows = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::FirstTokenRows>();
        shardStatus.LastToken = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::LastToken>();
        shardStatus.LastTokenRows = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::LastTokenRows>();

        shardStatus.FirstPrefix = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::FirstPrefix>();
        shardStatus.FirstPrefixDocCount = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::FirstPrefixDocCount>();
        shardStatus.FirstPrefixSumDocLength = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::FirstPrefixSumDocLength>();
        shardStatus.LastPrefix = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::LastPrefix>();
        shardStatus.LastPrefixDocCount = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::LastPrefixDocCount>();
        shardStatus.LastPrefixSumDocLength = row.template GetValueOrDefault<Schema::IndexBuildShardStatus::LastPrefixSumDocLength>();
    }

    bool IsCancellationRequested() const {
        return CancelRequested;
    }

    TString InvalidBuildKind() const {
        return TStringBuilder() << "Invalid index build kind " << static_cast<int>(BuildKind)
            << " for index type " << static_cast<int>(IndexType);
    }

    bool IsBuildSecondaryIndex() const {
        return BuildKind == EBuildKind::BuildSecondaryIndex;
    }

    bool IsBuildSecondaryUniqueIndex() const {
        return BuildKind == EBuildKind::BuildSecondaryUniqueIndex;
    }

    bool IsBuildSimpleIndex() const {
        return BuildKind == EBuildKind::BuildSecondaryIndex ||
            BuildKind == EBuildKind::BuildSecondaryUniqueIndex;
    }

    bool IsBuildPrefixedVectorIndex() const {
        return BuildKind == EBuildKind::BuildPrefixedVectorIndex;
    }

    bool IsBuildVectorIndex() const {
        return BuildKind == EBuildKind::BuildVectorIndex || IsBuildPrefixedVectorIndex();
    }

    bool IsBuildFulltextIndex() const {
        return BuildKind == EBuildKind::BuildFulltext;
    }

    bool IsBuildFulltextRelevance() const {
        return BuildKind == EBuildKind::BuildFulltext && (
            IndexType == NKikimrSchemeOp::EIndexType::EIndexTypeGlobalFulltextRelevance ||
            IndexType == NKikimrSchemeOp::EIndexType::EIndexTypeGlobalFulltextCompactRelevance);
    }

    bool IsBuildFulltextPrefixedRelevance() const {
        return IsBuildFulltextRelevance() && IndexColumns.size() > 1;
    }

    bool IsBuildFulltextCompact() const {
        return BuildKind == EBuildKind::BuildFulltext && NTableIndex::IsCompactFulltextIndex(IndexType);
    }

    // A compact fulltext build that uses __ydb_row_id as the doc id: it runs a prepass building the
    // transient row-id source table, then the posting scan reads that (__ydb_row_id-ordered) table.
    bool IsBuildFulltextCompactRowId() const {
        if (!IsBuildFulltextCompact()) {
            return false;
        }
        const auto* desc = std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(&SpecializedIndexDescription);
        return desc && desc->GetUseRowIdAsDocId();
    }

    bool IsBuildIndex() const {
        return IsBuildSecondaryIndex() || IsBuildSecondaryUniqueIndex() || IsBuildVectorIndex() || IsBuildFulltextIndex();
    }

    bool IsBuildColumns() const {
        return BuildKind == EBuildKind::BuildColumns;
    }

    bool HasColumnExpressions() const {
        return IsBuildColumns() && AnyOf(BuildColumns, [](const auto& column) {
            return column.DefaultFromExpression.Defined();
        });
    }

    bool IsBuildGeneratedColumn() const {
        return IsBuildColumns() && BuildColumns.size() == 1 && BuildColumns.front().DefaultFromExpression
            && !BuildColumns.front().DefaultFromLiteral.has_value();
    }

    bool HasFromSequenceBuildColumn() const {
        for (const auto& col : BuildColumns) {
            if (col.IsFromSequence()) {
                return true;
            }
        }
        return false;
    }

    // True when this fulltext build still has rowid infrastructure to auto-provision (via sequential
    // child builds) before it can build the fulltext index itself.
    bool IsFulltextProvisioning() const {
        return IsBuildFulltextIndex() && (FulltextNeedsRowIdColumn || FulltextNeedsUniqueIndex);
    }

    virtual bool IsSetColumnConstraint() const {
        return false;
    }


    bool IsPreparing() const {
        return State == EState::AlterMainTable ||
               State == EState::CreateBuildSequence ||
               State == EState::ProvisioningRowIdColumn ||
               State == EState::ProvisioningRowIdUniqueIndex ||
               State == EState::Locking ||
               State == EState::GatheringStatistics ||
               State == EState::Initiating;
    }

    bool IsTransferring() const {
        return State == EState::Filling ||
               State == EState::DropBuild ||
               State == EState::CreateBuild ||
               State == EState::LockBuild ||
               State == EState::AlterSequence;
    }

    bool IsApplying() const {
        return State == EState::Applying ||
               State == EState::Unlocking;
    }

    virtual bool IsDone() const {
        return State == EState::Done;
    }

    bool IsCancelled() const {
        return State == EState::Cancelled || State == EState::Rejected;
    }

    virtual bool IsFinished() const {
        return IsDone() || IsCancelled();
    }

    bool IsValidatingUniqueIndex() const {
        return SubState == ESubState::UniqIndexValidation || SubState == ESubState::UniqConsistentValidation;
    }

    bool IsFlatRelevanceFulltext() const {
        if (BuildKind != EBuildKind::BuildFulltext) {
            return false;
        }
        return IndexType == NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance;
    }

    void AddNotifySubscriber(const TActorId& actorID) {
        Y_ENSURE(!IsFinished());
        Subscribers.insert(actorID);
    }

    const TString& GetIssue() const {
        return Issue;
    }

    bool AddIssue(TString issue) {
        if (Issue.Contains(issue)) { // deduplication
            return false;
        }

        if (Issue) {
            // TODO: store as list?
            Issue += "; ";
        }
        Issue += issue;
        return true;
    }

    float CalcProgressPercent() const {
        const auto total = Shards.size();
        const auto done = DoneShards.size();
        if (IsBuildVectorIndex()) {
            const auto inProgress = InProgressShards.size();
            const auto toUpload = ToUploadShards.size();
            // A broken restored description may leave the tree shape unknown.
            if (!KMeans.Level || !KMeans.Levels) {
                return 0.f;
            }
            if (!KMeans.NeedsAnotherLevel() && !KMeans.NeedsAnotherParent()
                && toUpload == 0 && inProgress == 0) {
                return 100.f;
            }
            const float shardProgress = total > 0 ? static_cast<float>(done) / total : 0.f;
            const bool hasFilterPass = KMeans.OverlapClusters > 1 && KMeans.Levels > 1;
            float levelProgress;
            if (hasFilterPass) {
                if (KMeans.State == TKMeans::Filter || KMeans.State == TKMeans::FilterBorders) {
                    levelProgress = 0.5f + 0.5f * shardProgress;
                } else {
                    levelProgress = 0.5f * shardProgress;
                }
            } else {
                levelProgress = shardProgress;
            }
            return 100.f * (KMeans.Level - 1 + levelProgress) / static_cast<float>(KMeans.Levels);
        }
        if (IsFlatRelevanceFulltext()) {
            const float shardProgress = total > 0 ? static_cast<float>(done) / total : 0.f;
            switch (SubState) {
            case ESubState::None:
                return 50.f * shardProgress;
            case ESubState::FulltextIndexStats:
                return 50.f;
            case ESubState::FulltextIndexDictionary:
                return 50.f + 50.f * shardProgress;
            case ESubState::FulltextIndexBorders:
                return 100.f;
            default:
                return 0.f;
            }
        }
        if (Shards) {
            return (100.f * done) / total;
        }
        // No shards - no progress
        return 0.f;
    }

    std::vector<ui32> GetSecondaryIndexKeyTags(TSchemeShard* ss) const;
    void FillIndexPresharding(TSchemeShard* ss, NKikimrSchemeOp::TTableDescription& implDesc) const;
    bool HasPartitionSettings() const;
    void SerializeToProto(TSchemeShard* ss, NKikimrIndexBuilder::TColumnBuildSettings* to) const;
    void SerializeToProto(TSchemeShard* ss, NKikimrSchemeOp::TIndexBuildConfig* to) const;

};

struct TSetColumnConstraintOperationInfo: public TIndexBuildInfo {
    enum class EOperationState: ui32 {
        Invalid = 0,
        Locking = 10,
        LockingNullWrites = 20,
        Validating = 30,
        Finishing = 40,
        Unlocking = 60,
        Done = 200
    };

    EOperationState OperationState = EOperationState::Invalid;
    std::vector<TString> SetNotNullColumns;

    TTxId LockNullWritesTxId = TTxId();
    NKikimrScheme::EStatus LockNullWritesTxStatus = NKikimrScheme::StatusSuccess;
    bool LockNullWritesTxDone = false;

    TTxId UnlockNullWritesTxId = TTxId();
    NKikimrScheme::EStatus UnlockNullWritesTxStatus = NKikimrScheme::StatusSuccess;
    bool UnlockNullWritesTxDone = false;

    bool NeedToCalculateValidationShards = true;
    THashMap<TShardIdx, TValidateColumnConstraintShardStatus> ValidationShards;

    TDeque<TShardIdx> ToValidateShards;
    THashSet<TShardIdx> InProgressValidationShards;
    THashSet<TShardIdx> DoneValidationShards;

    constexpr static ui32 MaxInProgressValidationShards = 10;

    bool ValidationFailed = false;  // true if any shard found NULL values
    bool IsCancelled = false;
    TString CancellationReason;

    bool IsDone() const override {
        return OperationState == EOperationState::Done;
    }

    bool IsFinished() const override {
        return IsDone();
    }

    bool IsCloseToCompletion() const {
        return OperationState == EOperationState::Done
            || OperationState == EOperationState::Unlocking
            || OperationState == EOperationState::Finishing;
    }

    bool IsSetColumnConstraint() const override {
        return true;
    }

    void MarkAsCancelled(TString&& reason) {
        if (!IsCancelled) {
            IsCancelled = true;
            CancellationReason = std::move(reason);
        }
    }
};

}

}

Y_DECLARE_OUT_SPEC(inline, NKikimr::NSchemeShard::TIndexBuildShardStatus, stream, value) {
    stream << value.ToString();
}

Y_DECLARE_OUT_SPEC(inline, NKikimr::NSchemeShard::TIndexBuildInfo, o, info) {
    o << "TBuildInfo{";
    o << " IndexBuildId: " << info.Id;
    o << ", Uid: " << info.Uid;
    o << ", DomainPathId: " << info.DomainPathId;
    o << ", TablePathId: " << info.TablePathId;
    o << ", IndexType: " << NKikimrSchemeOp::EIndexType_Name(info.IndexType);
    o << ", IndexName: " << info.IndexName;
    for (const auto& x: info.IndexColumns) {
        o << ", IndexColumn: " << x;
    }
    for (const auto& x: info.DataColumns) {
        o << ", DataColumns: " << x;
    }

    o << ", State: " << info.State;
    o << ", SubState: " << info.SubState;
    o << ", IsBroken: " << info.IsBroken;
    o << ", IsCancellationRequested: " << info.CancelRequested;

    o << ", Issue: " << info.GetIssue();
    o << ", SubscribersCount: " << info.Subscribers.size();

    o << ", CreateSender: " << info.CreateSender.ToString();

    o << ", AlterMainTableTxId: " << info.AlterMainTableTxId;
    o << ", AlterMainTableTxStatus: " <<  NKikimrScheme::EStatus_Name(info.AlterMainTableTxStatus);
    o << ", AlterMainTableTxDone: " << info.AlterMainTableTxDone;

    o << ", LockTxId: " << info.LockTxId;
    o << ", LockTxStatus: " << NKikimrScheme::EStatus_Name(info.LockTxStatus);
    o << ", LockTxDone: " << info.LockTxDone;

    o << ", InitiateTxId: " << info.InitiateTxId;
    o << ", InitiateTxStatus: " << NKikimrScheme::EStatus_Name(info.InitiateTxStatus);
    o << ", InitiateTxDone: " << info.InitiateTxDone;

    o << ", SnapshotStepId: " << info.SnapshotStep;

    o << ", ApplyTxId: " << info.ApplyTxId;
    o << ", ApplyTxStatus: " << NKikimrScheme::EStatus_Name(info.ApplyTxStatus);
    o << ", ApplyTxDone: " << info.ApplyTxDone;

    o << ", DropColumnsTxId: " << info.DropColumnsTxId;
    o << ", DropColumnsTxStatus: " << NKikimrScheme::EStatus_Name(info.DropColumnsTxStatus);
    o << ", DropColumnsTxDone: " << info.DropColumnsTxDone;

    o << ", UnlockTxId: " << info.UnlockTxId;
    o << ", UnlockTxStatus: " << NKikimrScheme::EStatus_Name(info.UnlockTxStatus);
    o << ", UnlockTxDone: " << info.UnlockTxDone;

    o << ", ToUploadShards: " << info.ToUploadShards.size();
    o << ", DoneShards: " << info.DoneShards.size();

    for (const auto& x: info.InProgressShards) {
        o << ", ShardsInProgress: " << x;
    }

    o << ", Processed: " << info.Processed;
    o << ", Billed: " << info.Billed;

    o << "}";
}

#undef YDB_LOG_THIS_FILE_COMPONENT
