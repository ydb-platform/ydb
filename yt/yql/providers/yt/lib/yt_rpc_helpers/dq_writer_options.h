#pragma once

#include <library/cpp/yson/node/node.h>

#include <util/datetime/base.h>

#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>

namespace NYql::NDqs {

    // Launch and socket settings are not part of the query-local options.
    NYT::TNode MakeDqWriterOptions(bool useRpcWriter, TMaybe<TDuration> writerTimeout = Nothing());
    NYT::TNode ParseDqWriterOptions(TStringBuf serialized);

    namespace NDetail {
        NYT::TNode GetFullResultWriterOptions(const NYT::TNode& params);
    } // namespace NDetail

} // namespace NYql::NDqs
