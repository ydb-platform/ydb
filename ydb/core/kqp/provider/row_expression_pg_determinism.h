#pragma once

namespace NYql {

class TExprNode;

bool IsRowPgScalarCallable(const TExprNode& node);
bool IsDeterministicRowPgOperation(const TExprNode& node);

} // namespace NYql
