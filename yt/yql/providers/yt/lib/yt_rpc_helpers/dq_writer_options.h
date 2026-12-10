#pragma once

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

namespace NYql::NDqs {

    // Query-local transport selection. Launch/socket configuration is deliberately
    // not part of this document and is never changed by parsing query options.
    TString SerializeDqWriterOptions(bool useRpcWriter);
    bool ParseDqWriterOptions(TStringBuf serialized);

} // namespace NYql::NDqs
