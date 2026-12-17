#pragma once

#include <yql/essentials/sql/settings/translator.h>

namespace NKikimr::NKqp {

    struct TKqpSqlParseInfo : NYql::TStmtParseInfo {
        // Only collect source information when requested. Count the raw token, including escapes.
        bool CollectSourceInfo = false;
        size_t FirstPragmaLiteralBytes = 0;
    };

    // Optional output must outlive the translator.
    NSQLTranslation::TTranslatorPtr MakeKqpSqlV1Translator(bool isAmbiguityError, bool enableRemoteEmbedderAlias = true,
        TKqpSqlParseInfo* parseInfo = nullptr);

} // namespace NKikimr::NKqp
