#pragma once

#include <yql/essentials/sql/settings/translator.h>

#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>

namespace NKikimr::NKqp {

    NSQLTranslation::TTranslatorPtr MakeKqpSqlV1Translator(bool isAmbiguityError, bool enableRemoteEmbedderAlias = true);

    struct TTableBindingsPragma {
        TString Value;
        // The query text after the pragma. Requests that differ only in their table bindings share it.
        TStringBuf Rest;
    };

    // The leading `PRAGMA ydb.TableBindings = '<value>';` statement of the query, if there is one.
    TMaybe<TTableBindingsPragma> SplitTableBindings(TStringBuf sql);

} // namespace NKikimr::NKqp
