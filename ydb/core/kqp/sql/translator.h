#pragma once

#include <yql/essentials/sql/settings/translator.h>

#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>

namespace NKikimr::NKqp {

    NSQLTranslation::TTranslatorPtr MakeKqpSqlV1Translator(bool isAmbiguityError, bool enableRemoteEmbedderAlias = true);

    // The query text after its first statement if that statement is `PRAGMA ydb.TableBindings`.
    // Requests that differ only in their table bindings share this text.
    TMaybe<TStringBuf> TableBindingsQueryBody(TStringBuf sql);

} // namespace NKikimr::NKqp
