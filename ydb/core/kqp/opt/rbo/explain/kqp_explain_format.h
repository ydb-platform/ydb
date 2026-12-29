#pragma once

#include "../kqp_info_unit.h"

#include <yql/essentials/ast/yql_expr.h>

#include <optional>

namespace NKikimr::NKqp {

class TExplainContext;
struct TPhysicalOpProps;
enum class EJoinAlgoType;

TString GetJoinAlgoName(EJoinAlgoType joinAlgo);
TString GetExplainJoinAlgoName(const TPhysicalOpProps& props);

namespace NExplain {

// The range printer needs exact endpoints. Scalar expressions can preview long values.
TString QuoteText(TStringBuf value);
TString QuoteValue(TStringBuf value);
TString QuoteIdentifier(TStringBuf name);
TString FormatParameter(TStringBuf name);
TString FormatDisplayColumn(const TInfoUnitRegistry& registry, TInfoUnitId id);
TString FormatColumn(const TInfoUnitRegistry& registry, TInfoUnitId id);

std::optional<TString> FormatLiteral(const NYql::TExprNode::TPtr& node, TExplainContext& explain);
bool IsExactIntegerConversion(const NYql::TExprNode& input, TStringBuf target);

} // namespace NExplain
} // namespace NKikimr::NKqp
