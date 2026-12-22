#pragma once

#include <yql/essentials/sql/settings/translator.h>

namespace NKikimr::NKqp {

    // The DDL retains the original SQL next to this placeholder.
    inline constexpr TStringBuf DefaultTableRowCallable = "KqpDefaultTableRow";

    NSQLTranslation::TTranslatorPtr MakeKqpSqlV1Translator(bool isAmbiguityError, bool enableRemoteEmbedderAlias = true);

    NSQLTranslation::TTranslatorPtr MakeKqpDefaultExpressionTranslator(bool isAmbiguityError);

} // namespace NKikimr::NKqp
