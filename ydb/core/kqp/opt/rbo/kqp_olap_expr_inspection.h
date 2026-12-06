#pragma once

#include <ydb/core/kqp/common/kqp_yql.h>

#include <yql/essentials/ast/yql_expr.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <functional>
#include <optional>

namespace NKikimr::NKqp::NOpt {

struct TOlapFilterInspection {
    // The columns the operations read.
    THashSet<TString> Columns;
    // The columns the projections write, in program order. A projection either overwrites a column it reads or adds
    // a column to the program row.
    TVector<TString> ProjectionColumns;
    bool HasOlapFilter = false;
    bool HasOlapApply = false;
    bool HasOlapProjections = false;
    bool RequiresAllInputColumns = false;
};

struct TOlapFormatOptions {
    // Maps column atoms in the program (e.g. IU ids in the new RBO) to display names.
    const THashMap<TString, TString>* ColumnNames = nullptr;
    // Wrap conditions evaluated through KqpOlapApply (a YQL lambda compiled into the shard program)
    // as OlapApply(...), to tell them apart from native SSA comparisons.
    bool MarkApply = false;
};

class TOlapFilterInspector {
public:
    static TOlapFilterInspection Inspect(const NYql::TExprNode::TPtr& node);
    static TOlapFilterInspection InspectLambda(const NYql::TExprNode::TPtr& lambda);
    // Renames row-member names only (e.g. ID spellings to storage names);
    // not an IU binding API.
    static NYql::TExprNode::TPtr RenameColumns(
        const NYql::TExprNode::TPtr& node,
        const THashMap<TString, TString>& renameMap,
        NYql::TExprContext& ctx);
    static TString Format(const NYql::NNodes::TKqpOlapFilter& filter, const TOlapFormatOptions& options = {});
};

TOlapFilterInspection InspectOlapExpression(const NYql::TExprNode::TPtr& node);
TOlapFilterInspection InspectOlapProcessLambda(const NYql::TExprNode::TPtr& lambda);

TString FormatOlapFilter(const NYql::NNodes::TKqpOlapFilter& filter, const TOlapFormatOptions& options = {});

// Double-quoted string literal for plans; quotes and non-printable / non-UTF-8 bytes are escaped.
TString QuoteExplainString(TStringBuf value);

// True when the text cannot be embedded in a LIKE pattern as is: `%`, `_` and `\` would change its meaning.
bool HasLikeMetacharacters(TStringBuf value);

// Temporal literal atoms hold the epoch offset (Date: days, Datetime: seconds, Timestamp: microseconds).
// Returns e.g. Date("1994-01-01"); a value that is not a non-negative integer is kept as is.
TString FormatTemporalLiteral(TStringBuf type, TStringBuf value);

// Renders Apply(Udf("Re2.Match"|"Re2.Grep", <pattern>), value) as `value [I]LIKE "p"` (pattern from Re2.PatternFromLike),
// `value MATCH "p"` (Re2.Match) or `value REGEXP "p"` (Re2.Grep). formatValue renders the matched value;
// returns nullopt when the shape is not recognized or an option has no infix YQL form.
std::optional<TString> TryFormatRe2Match(
    const NYql::TExprNode::TPtr& node,
    const std::function<std::optional<TString>(const NYql::TExprNode::TPtr&)>& formatValue,
    bool negated = false);

} // namespace NKikimr::NKqp::NOpt
