#pragma once

#include <yql/essentials/sql/settings/translator.h>

namespace NKikimr::NKqp {

    NSQLTranslation::TTranslatorPtr MakeKqpSqlV1Translator(bool isAmbiguityError, bool enableRemoteEmbedderAlias = true);

    void RestoreKqpGeneratedColumnPositions(NYql::TAstNode& root, const TString& query,
        const NSQLTranslation::TTranslationSettings& settings, NSQLTranslation::ITranslator& translator);

} // namespace NKikimr::NKqp
