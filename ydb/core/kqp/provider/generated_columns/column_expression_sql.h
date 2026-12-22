#pragma once

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/sql/settings/translation_settings.h>

#include <functional>

namespace NYql {

// The caller supplies its SQL dialect and module bindings. Each stored expression
// is translated in LIMITED_VIEW mode with ANSI IN semantics.
struct TColumnExpressionSql {
    NSQLTranslation::TTranslationSettings Settings;
    bool IsAmbiguityError = false;
    IModuleResolver::TPtr Modules;
    // Schema requests supply standalone text without the surrounding CREATE grammar.
    bool CheckStandaloneGeneratedExpression = false;
    bool EnforceMemoryBudget = false;
    // Cooperative phase boundaries only; synchronous parsers are not preempted.
    std::function<bool()> DeadlineExpired = {};

    bool IsDeadlineExpired() const {
        return DeadlineExpired && DeadlineExpired();
    }
};

} // namespace NYql
