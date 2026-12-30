#pragma once

#include "kqp_opt_constant_expr.h"

#include <ydb/core/kqp/opt/cbo/kqp_statistics.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>

#include <optional>

namespace NKikimr::NKqp {

using namespace NYql::NNodes;
using NYql::TExprNode;

enum class EInequalityPredicateType : ui8 { Less, LessOrEqual, Greater, GreaterOrEqual, Equal, NotEqual };

enum class ELogicalOperator : ui8 { And, Or, Leaf };

struct TPredicateRange {
    TMaybe<TExprBase> Left;
    TMaybe<TString> LeftBound;
    bool LeftInclusive = false;

    TMaybe<TExprBase> Right;
    TMaybe<TString> RightBound;
    bool RightInclusive = false;
};

enum class EPredicateKind : ui8 {
    Comparison,   // column vs constant (=, <, <=, >, >=);
    TwoColumns,   // column vs column
    StringMatch,  // StartsWith, EndsWith, StringContains, Find
    Regex,        // Re2 UDF
    BoolLiteral,  // TRUE / FALSE
    NonAttribute, // neither side is a column
    NonConstant,  // column vs a non-constant expression
    Parameter,    // column vs an expression with parameters
    ParameterSet, // column IN a list parameter, the list size is unknown
    MergedRanges, // comparisons on one attribute, the column is in the union of Ranges
    NullCheck,    // IS NOT NULL on a column, IS NULL under NOT
    Unknown,      // a predicate the builder does not recognize; kept so that an Or or a key match does not lose it
};

// Predicate tree. ComputeImpl builds it with no selectivities, only what is needed to compute them later;
// Normalize returns a tree of the same type with the comparisons on one attribute merged into MergedRanges leaves.
struct TTreeNode {
    ELogicalOperator Operator;

    // For And / Or
    TVector<std::shared_ptr<TTreeNode>> Children;

    // For Leaf
    EPredicateKind Kind = EPredicateKind::NonAttribute;
    TMaybe<TExprBase> Left;  // attribute side (for Comparison after the operand swap)
    TMaybe<TExprBase> Right; // value side
    EInequalityPredicateType Sign = EInequalityPredicateType::Equal;
    bool UnderNot = false;      // StringMatch / Regex / TwoColumns: the predicate is negated
    bool ContainString = false; // StringMatch: StringContains / Find
    bool BoolValue = true;      // BoolLiteral: value with NOT applied
    TString Attribute;          // full attribute name, e.g. "alias.column"
    TString Column;
    TString ColumnType;
    TMaybe<TString> TableAlias;
    TPredicateRange Range;      // Comparison with a literal value
    bool DistinctPreserved = true; // no many-to-one cast on the attribute side, so the column's NDV and histogram apply

    // For MergedRanges
    TVector<TPredicateRange> Ranges;                   // disjoint, sorted; empty when an And intersection is empty
    TVector<std::shared_ptr<TTreeNode>> MergedLeaves;  // the merged Comparison leaves

    TString ToString(ui32 indent = 0) const;
};

struct TColumnStatisticsUsedMembers {
    struct TColumnStatisticsUsedMember {
        enum _ : ui32 {
            EEquality,
            EInequality,
            EParameterEquality
        };

        TColumnStatisticsUsedMember(TCoMember member, ui32 predicateType)
            : Member(std::move(member))
            , PredicateType(predicateType)
        {}

        TCoMember Member;
        ui32 PredicateType;
    };

    void AddEquality(const TCoMember& member) {
        Data.emplace_back(std::move(member), TColumnStatisticsUsedMember::EEquality);
    }

    void AddInequality(const TCoMember& member) {
        Data.emplace_back(std::move(member), TColumnStatisticsUsedMember::EInequality);
    }

    void AddParameterEquality(const TCoMember& member) {
        Data.emplace_back(std::move(member), TColumnStatisticsUsedMember::EParameterEquality);
    }

    TVector<TColumnStatisticsUsedMember> Data{};
};

namespace NPredicateTree {

TMaybe<TString> IsAttribute(const TExprBase& input);

// False when the attribute expression goes through a SafeCast that can map distinct values to one
bool PreservesDistinctValues(const TExprBase& input);

// Precision and scale of a (possibly optional) Decimal type
bool GetDecimalParams(const NYql::TTypeAnnotationNode* type, ui8& precision, ui8& scale);

EInequalityPredicateType GetOppositePredicateType(EInequalityPredicateType predicate);

EInequalityPredicateType GetOppositeRangeDirection(EInequalityPredicateType predicate);

TMaybe<TString> ExtractLiteral(TExprBase maybeLiteral);

void CollectTableAliases(const std::shared_ptr<TTreeNode>& node, TSet<TString>& tableAliases);

} // namespace NPredicateTree

// Builds the predicate tree from a predicate expression and normalizes it.
class TPredicateTreeBuilder {
public:
    TPredicateTreeBuilder(
        std::shared_ptr<TOptimizerStatistics> stats,
        bool collectColumnsStatUsedMembers = false,
        bool collectMemberEqualities = false,
        bool collectConstantMembers = false
    )
        : TPredicateTreeBuilder({}, std::move(stats), collectColumnsStatUsedMembers, collectMemberEqualities, collectConstantMembers)
    {}

    TPredicateTreeBuilder(
        TUdfFoldingCheck canFoldUdfs,
        std::shared_ptr<TOptimizerStatistics> stats,
        bool collectColumnsStatUsedMembers = false,
        bool collectMemberEqualities = false,
        bool collectConstantMembers = false
    )
        : Stats(std::move(stats))
        , CanFoldUdfs(std::move(canFoldUdfs))
        , CollectColumnsStatUsedMembers(collectColumnsStatUsedMembers)
        , CollectMemberEqualities(collectMemberEqualities)
        , CollectConstantMembers(collectConstantMembers)
    {}

    bool IsConstant(const TExprBase& expr) const {
        return IsConstantExpr(expr.Ptr(), true, CanFoldUdfs);
    }

    bool IsConstantWithParams(const TExprBase& expr) const {
        return IsConstantExprWithParams(expr.Ptr(), CanFoldUdfs);
    }

    // Builds the predicate tree and collects members as configured.
    std::shared_ptr<TTreeNode> Build(const TExprBase& input);

    // Returns a tree where the comparisons of every And / Or node on one attribute are merged into a MergedRanges leaf.
    // The input tree is not modified and its leaves are shared.
    static std::shared_ptr<TTreeNode> Normalize(const std::shared_ptr<TTreeNode>& node);

    TColumnStatisticsUsedMembers GetColumnStatsUsedMembers() {
        Y_ENSURE(CollectColumnsStatUsedMembers);
        return ColumnStatsUsedMembers;
    }

    TVector<std::pair<TCoMember, TCoMember>> GetMemberEqualities() {
        return MemberEqualities;
    }

    TVector<TCoMember> GetConstantMembers() {
        return ConstantMembers;
    }

protected:
    std::shared_ptr<TTreeNode> ComputeImpl(
        const TExprBase& input,
        bool underNot,
        bool collectConstantMembers
    );

    std::shared_ptr<TTreeNode> ConvertEqualityToRange(
        const TExprBase& left,
        const TExprBase& right,
        bool underNot,
        bool collectConstantMembers
    );

    std::shared_ptr<TTreeNode> ProcessSetPredicate(
        const TExprBase& left,
        const TExprNode::TPtr list,
        bool underNot,
        bool collectConstantMembers
    );

    std::shared_ptr<TTreeNode> ConvertInequalityToRange(
        const TExprBase& left,
        const TExprBase& right,
        bool underNot,
        bool collectConstantMembers,
        EInequalityPredicateType inequalitySign
    );

    std::shared_ptr<TTreeNode> ProcessBoolLiteralPredicate(
        bool value,
        bool underNot,
        bool collectConstantMembers
    );

    std::shared_ptr<TTreeNode> ProcessRegexPredicate(
        const TExprBase* input,
        bool underNot,
        bool collectConstantMembers
    );

    std::shared_ptr<TTreeNode> ProcessNullCheckPredicate(
        const TExprBase& column,
        bool underNot,
        bool collectMembers
    );

    std::shared_ptr<TTreeNode> ProcessStringPredicate(
        const TExprBase& left,
        const TExprBase& right,
        bool underNot,
        bool collectConstantMembers,
        bool containString
    );

    std::shared_ptr<TTreeNode> CreateLeafNode(
        EPredicateKind kind,
        const TExprBase* left = nullptr,
        const TExprBase* right = nullptr,
        EInequalityPredicateType sign = EInequalityPredicateType::Equal,
        bool underNot = false
    );

    void CollectColumnStatsUsedMember(const TExprBase& attribute, ui32 predicateType);

private:
    std::shared_ptr<TOptimizerStatistics> Stats;
    TUdfFoldingCheck CanFoldUdfs;

    bool CollectColumnsStatUsedMembers = false;
    TColumnStatisticsUsedMembers ColumnStatsUsedMembers{};

    bool CollectMemberEqualities = false;
    TVector<std::pair<TCoMember, TCoMember>> MemberEqualities{};

    bool CollectConstantMembers = false;
    TVector<TCoMember> ConstantMembers{};
};

// The key ranges the extractor would build for a key, predicted on the normalized predicate tree, so that the
// candidates can be scored and costed without building their ranges.
struct TKeyRangeMatch {
    size_t PointPrefixLen = 0;
    size_t UsedPrefixLen = 0;
    TMaybe<size_t> ExpectedMaxRanges;
    bool HasResidual = true;

    // The part of the predicate the ranges enforce, null if none
    std::shared_ptr<TTreeNode> Consumed;
    // The part of the predicate pinning the first len key columns, for len up to PointPrefixLen.
    // Also null where the conjuncts would misstate the rows of the points: several conjuncts intersected on a column,
    // or disjuncts sharing points.
    TVector<std::shared_ptr<TTreeNode>> PointConsumed;
    // The ranges as tuples over the used key prefix when every bound is a literal
    std::optional<TVector<TVector<TPredicateRange>>> Tuples;
    // Points of the point prefix; an upper bound when disjuncts overlap
    size_t PointRanges = 0;
};

TKeyRangeMatch MatchKey(const std::shared_ptr<TTreeNode>& node, const TVector<TString>& keyColumns, const TMaybe<size_t>& maxRanges);

std::shared_ptr<TTreeNode> PointPrefixConsumed(const TKeyRangeMatch& match, size_t len);

TString RangesToString(const TKeyRangeMatch& match);

} // namespace NKikimr::NKqp
