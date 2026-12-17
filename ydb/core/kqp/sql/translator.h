#pragma once

#include <yql/essentials/sql/settings/translator.h>

namespace NKikimr::NKqp {

    // Optional output for a leading PRAGMA assignment. Counts the original string token,
    // including delimiters and escapes. The output must outlive the translator.
    NSQLTranslation::TTranslatorPtr MakeKqpSqlV1Translator(bool isAmbiguityError, bool enableRemoteEmbedderAlias = true,
        size_t* firstPragmaLiteralBytes = nullptr);

} // namespace NKikimr::NKqp
