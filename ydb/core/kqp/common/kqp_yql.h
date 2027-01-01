#pragma once

#include <ydb/core/kqp/expr_nodes/kqp_expr_nodes.h>
#include <ydb/library/yql/dq/expr_nodes/dq_expr_nodes.h>
#include <yql/essentials/ast/yql_pos_handle.h>
#include <yql/essentials/ast/yql_expr.h>

namespace NYql {

const TStringBuf KqpEffectTag = "KqpEffect";

enum class EPhysicalQueryType {
    Unspecified,
    Data,
    Scan,
    GenericQuery,
    GenericScript,
};

struct TKqpPhyQuerySettings {
    static constexpr std::string_view TypeSettingName = "type"sv;
    std::optional<EPhysicalQueryType> Type;

    static TKqpPhyQuerySettings Parse(const NNodes::TKqpPhysicalQuery& node);
    NNodes::TCoNameValueTupleList BuildNode(TExprContext& ctx, TPositionHandle pos) const;
};

enum class EPhysicalTxType {
    Unspecified,
    Compute,
    Data,
    Scan,
    Generic
};

struct TKqpPhyTxSettings {
    static constexpr TStringBuf TypeSettingName = "type";
    std::optional<EPhysicalTxType> Type;

    static constexpr std::string_view WithEffectsSettingName = "with_effects"sv;
    bool WithEffects = false;

    static TKqpPhyTxSettings Parse(const NNodes::TKqpPhysicalTx& node);
    NNodes::TCoNameValueTupleList BuildNode(TExprContext& ctx, TPositionHandle pos) const;
};

constexpr TStringBuf KqpReadRangesSourceName = "KqpReadRangesSource";
constexpr TStringBuf KqpFullTextSourceName = "KqpFullTextSource";
constexpr TStringBuf KqpSysViewSourceName = "KqpSysViewSource";
constexpr TStringBuf KqpTableSinkName = "KqpTableSink";
constexpr TStringBuf KqpTableTruncateSinkName = "KqpTableTruncateSink";

NNodes::TMaybeNode<NNodes::TKqpTableTruncateSettings> GetTableTruncateSettings(const NNodes::TKqpPhysicalTx& tx);

enum class EStreamLookupStrategyType {
    Unspecified,
    LookupRows,
    LookupUniqueRows,
    LookupJoinRows,
    LookupSemiJoinRows,
    LockAndLookupRows,
};

struct TKqpStreamLookupSettings {
    static constexpr TStringBuf StrategySettingName = "Strategy";
    static constexpr TStringBuf AllowNullKeysSettingName = "AllowNullKeysPrefixSize";
    static constexpr TStringBuf VectorTopColumnSettingName = "VectorTopColumn";
    static constexpr TStringBuf VectorTopIndexSettingName = "VectorTopIndex";
    static constexpr TStringBuf VectorTopLimitSettingName = "VectorTopLimit";
    static constexpr TStringBuf VectorTopTargetSettingName = "VectorTopTarget";
    static constexpr TStringBuf VectorTopDistinctSettingName = "VectorTopDistinct";
    static constexpr TStringBuf KeepRowsOrderSettingName = "KeepRowsOrder";
    static constexpr TStringBuf MaxRowsProcessingSettingName = "MaxRowsProcessing";

    // stream lookup strategy types
    static constexpr std::string_view LookupStrategyName = "LookupRows"sv;
    static constexpr std::string_view LookupUniqueStrategyName = "LookupUniqueRows"sv;
    static constexpr std::string_view LookupJoinStrategyName = "LookupJoinRows"sv;
    static constexpr std::string_view LookupSemiJoinStrategyName = "LookupSemiJoinRows"sv;
    static constexpr std::string_view LockAndLookupStrategyName = "LockAndLookupRows"sv;

    TMaybe<ui32> AllowNullKeysPrefixSize;
    bool LookupJoinUniqueKeys = false;
    // The join lookup must emit its result in the order of its input rows. Set only where a plan relies on it.
    bool KeepRowsOrder = false;
    // Input rows per fetch for this lookup instead of the node-wide MaxRowsProcessingStreamLookup.
    TMaybe<ui64> MaxRowsProcessing;
    EStreamLookupStrategyType Strategy = EStreamLookupStrategyType::Unspecified;

    // VectorTopColumn must be a fixed string, but Target and Limit may be calculated in runtime
    // Vector index settings are not needed here because we know them from the indexImpl table name or index name
    TString VectorTopColumn;
    TString VectorTopIndex;
    TExprNode::TPtr VectorTopTarget;
    TExprNode::TPtr VectorTopLimit;

    bool VectorTopDistinct = false;

    NNodes::TCoNameValueTupleList BuildNode(TExprContext& ctx, TPositionHandle pos) const;
    static TKqpStreamLookupSettings Parse(const NNodes::TKqlStreamLookupTable& node);
    static TKqpStreamLookupSettings Parse(const NNodes::TKqlStreamLookupIndex& node);
    static TKqpStreamLookupSettings Parse(const NNodes::TKqpCnStreamLookup& node);
    static TKqpStreamLookupSettings Parse(const NNodes::TCoNameValueTupleList& node);
    static bool HasVectorTopColumn(const NNodes::TKqlStreamLookupTable& node);
    static bool HasVectorTopColumn(const NNodes::TCoNameValueTupleList& node);
};

struct TKqpDeleteRowsIndexSettings {
    bool SkipLookup = false;
    static constexpr TStringBuf SkipLookupSettingName = "SkipLookup";

    NNodes::TCoNameValueTupleList BuildNode(TExprContext& ctx, TPositionHandle pos) const;
    static TKqpDeleteRowsIndexSettings Parse(const NNodes::TKqlDeleteRowsIndex& node);
};

enum class ERequestSorting {
    NONE = 0,
    ASC,
    DESC
};

template <ERequestSorting DefaultValue = ERequestSorting::NONE>
class TSortingOperator {
private:
    ERequestSorting Sorting = DefaultValue;
public:
    void SetSorting(const ERequestSorting sorting) {
        Sorting = sorting;
    }
    ERequestSorting GetSorting() const {
        return Sorting;
    }

    bool IsSorted() const {
        return Sorting != ERequestSorting::NONE;
    }

    bool IsReverse() const {
        return Sorting == ERequestSorting::DESC;
    }
};

struct TKqpReadTableFullTextIndexSettings: public TSortingOperator<ERequestSorting::NONE> {
public:
    static constexpr TStringBuf ItemsLimitSettingName = "ItemsLimit";
    static constexpr TStringBuf SkipLimitSettingName = "SkipLimit";
    static constexpr TStringBuf BFactorSettingName = "B";
    static constexpr TStringBuf K1FactorSettingName = "K1";
    static constexpr TStringBuf DefaultOperatorSettingName = "DefaultOperator";
    static constexpr TStringBuf MinimumShouldMatchSettingName = "MinimumShouldMatch";
    static constexpr TStringBuf ModeSettingName = "Mode";
    static constexpr TStringBuf TokensSettingName = "Tokens";
    static constexpr TStringBuf PrefixColumnSettingName = "PrefixColumn";
    static constexpr TStringBuf AllowProbeSettingName = "AllowProbe";

    TExprNode::TPtr ItemsLimit;
    TExprNode::TPtr SkipLimit;
    TExprNode::TPtr BFactor;
    TExprNode::TPtr K1Factor;
    TExprNode::TPtr DefaultOperator;
    TExprNode::TPtr MinimumShouldMatch;
    TExprNode::TPtr Mode;
    TExprNode::TPtr Tokens;
    // All skipped posting terms are guaranteed to be checked by residual filters.
    bool AllowProbe = false;
    // Equality bindings for the index prefix columns: (column name, value expr).
    // Value is a parameter or literal resolved at execution; ordered as the index prefix columns.
    TVector<std::pair<TString, TExprNode::TPtr>> PrefixColumns;

    void AddPrefixColumn(const TString& name, const TExprNode::TPtr& value) { PrefixColumns.emplace_back(name, value); }
    void SetItemsLimit(const TExprNode::TPtr& expr) { ItemsLimit = expr; }
    void SetSkipLimit(const TExprNode::TPtr& expr) { SkipLimit = expr; }
    void SetBFactor(const TExprNode::TPtr& expr) { BFactor = expr; }
    void SetK1Factor(const TExprNode::TPtr& expr) { K1Factor = expr; }
    void SetDefaultOperator(const TExprNode::TPtr& expr) { DefaultOperator = expr; }
    void SetMinimumShouldMatch(const TExprNode::TPtr& expr) { MinimumShouldMatch = expr; }
    void SetMode(const TExprNode::TPtr& expr) { Mode = expr; }
    void SetTokens(const TExprNode::TPtr& expr) { Tokens = expr; }

    static TKqpReadTableFullTextIndexSettings Parse(const NNodes::TCoNameValueTupleList& node);
    NNodes::TCoNameValueTupleList BuildNode(TExprContext& ctx, TPositionHandle pos) const;
};

struct TKqpReadTableSettings: public TSortingOperator<ERequestSorting::NONE> {
public:
    static constexpr TStringBuf SkipNullKeysSettingName = "SkipNullKeys";
    static constexpr TStringBuf ItemsLimitSettingName = "ItemsLimit";
    static constexpr TStringBuf ReverseSettingName = "Reverse";
    static constexpr TStringBuf SortedSettingName = "Sorted";
    static constexpr TStringBuf RequireSortedReadSettingName = "RequireSortedRead";
    static constexpr TStringBuf SequentialSettingName = "Sequential";
    static constexpr TStringBuf ForcePrimaryName = "ForcePrimary";
    static constexpr TStringBuf GroupByFieldNames = "GroupByFieldNames";
    static constexpr TStringBuf TabletIdName = "TabletId";
    static constexpr TStringBuf PointPrefixLenSettingName = "PointPrefixLen";
    static constexpr TStringBuf IndexSelectionDebugInfoSettingName = "IndexSelectionDebugInfo";
    static constexpr TStringBuf SamplingRateSettingName = "SamplingRate";
    static constexpr TStringBuf SamplingSeedSettingName = "SamplingSeed";
    static constexpr TStringBuf SamplingMemtableStrideSettingName = "SamplingMemtableStride";
    static constexpr TStringBuf VectorTopKColumnSettingName = "VectorTopKColumn";
    static constexpr TStringBuf VectorTopKMetricSettingName = "VectorTopKMetric";
    static constexpr TStringBuf VectorTopKTargetSettingName = "VectorTopKTarget";
    static constexpr TStringBuf VectorTopKLimitSettingName = "VectorTopKLimit";

    struct TSampling {
        double Rate = 1.0;
        ui64 Seed = 0;
        ui32 MemtableStride = 64;

        bool operator == (const TSampling&) const = default;
    };

    TMaybe<TSampling> Sampling;
    TVector<TString> SkipNullKeys;
    TExprNode::TPtr ItemsLimit;
    TMaybe<ui64> SequentialInFlight;
    TMaybe<ui64> TabletId;
    bool ForcePrimary = false;
    bool RequireSortedRead = false;
    ui64 PointPrefixLen = 0;
    THashMap<TString, TString> IndexSelectionInfo;

    // Vector top-K pushdown settings for brute force vector search
    TString VectorTopKColumn;
    TString VectorTopKMetric;
    TExprNode::TPtr VectorTopKTarget;
    TExprNode::TPtr VectorTopKLimit;

    void AddSkipNullKey(const TString& key);
    void SetItemsLimit(const TExprNode::TPtr& expr) { ItemsLimit = expr; }

    bool operator == (const TKqpReadTableSettings&) const = default;

    static TKqpReadTableSettings Parse(const NNodes::TKqlReadTableBase& node);
    static TKqpReadTableSettings Parse(const NNodes::TKqlReadTableRangesBase& node);
    static TKqpReadTableSettings Parse(const NNodes::TCoNameValueTupleList& node);
    NNodes::TCoNameValueTupleList BuildNode(TExprContext& ctx, TPositionHandle pos) const;
};

struct TKqpUpsertRowsSettings {
    static constexpr TStringBuf InplaceSettingName = "Inplace";
    static constexpr TStringBuf IsUpdateSettingName = "IsUpdate";
    static constexpr TStringBuf IsConditionalUpdateSettingName = "IsConditionalUpdate";
    static constexpr TStringBuf AllowInconsistentWritesSettingName = "AllowInconsistentWrites";
    static constexpr TStringBuf ModeSettingName = "Mode";

    bool Inplace = false;
    bool IsUpdate = false;
    bool IsConditionalUpdate = false;
    bool AllowInconsistentWrites = false;
    TString Mode = "";

    void SetInplace() { Inplace = true; }
    void SetIsUpdate() { IsUpdate = true; }
    void SetIsConditionalUpdate() { IsConditionalUpdate = true; }
    void SetAllowInconsistentWrites() { AllowInconsistentWrites = true; }
    void SetMode(TStringBuf mode) { Mode = mode; }

    static TKqpUpsertRowsSettings Parse(const NNodes::TCoNameValueTupleList& settingsList);
    NNodes::TCoNameValueTupleList BuildNode(TExprContext& ctx, TPositionHandle pos) const;
};

struct TKqpDeleteRowsSettings {
    static constexpr TStringBuf IsConditionalDeleteSettingName = "IsConditionalDelete";

    bool IsConditionalDelete = false;

    void SetIsConditionalDelete() { IsConditionalDelete = true; }

    static TKqpDeleteRowsSettings Parse(const NNodes::TCoNameValueTupleList& settingsList);
    NNodes::TCoNameValueTupleList BuildNode(TExprContext& ctx, TPositionHandle pos) const;
};

struct TKqpReadTableExplainPrompt {
    static constexpr TStringBuf UsedKeyColumnsName = "UsedKeyColumns";
    static constexpr TStringBuf ExpectedMaxRangesName = "ExpectedMaxRanges";
    static constexpr TStringBuf PointPrefixLenName = "PointPrefixLen";
    static constexpr TStringBuf IndexSelectionDebugInfoSettingName = "IndexSelectionDebugInfo";

    TVector<TString> UsedKeyColumns;
    TMaybe<ui64> ExpectedMaxRanges;
    ui64 PointPrefixLen = 0;
    THashMap<TString, TString> IndexSelectionInfo;

    void SetUsedKeyColumns(TVector<TString> columns) {
        UsedKeyColumns = columns;
    }

    void SetExpectedMaxRanges(size_t count) {
        ExpectedMaxRanges = count;
    }

    void SetPointPrefixLen(size_t len) {
        PointPrefixLen = len;
    }

    NNodes::TCoNameValueTupleList BuildNode(TExprContext& ctx, TPositionHandle pos) const;
    static TKqpReadTableExplainPrompt Parse(const NNodes::TKqlReadTableRangesBase& node);
    static TKqpReadTableExplainPrompt Parse(const NNodes::TCoNameValueTupleList& node);
};

// Callers without a query configuration retain the original allocation strategy.
TString KqpExprToPrettyString(const TExprNode& expr, TExprContext& ctx, bool enableCompilerOptimizations = false);
TString KqpExprToPrettyString(const NNodes::TExprBase& expr, TExprContext& ctx, bool enableCompilerOptimizations = false);

TString PrintKqpStageOnly(const NNodes::TDqStageBase& stage, TExprContext& ctx);

class IGraphTransformer;
struct TTypeAnnotationContext;
TAutoPtr<IGraphTransformer> GetDqIntegrationPeepholeTransformer(bool beforeDqTransforms, TIntrusivePtr<TTypeAnnotationContext> typesCtx);

} // namespace NYql
