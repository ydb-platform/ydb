#include "changefeed.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

namespace NKikimr {

bool IsYdbJsonChangefeedFormat(NKikimrSchemeOp::ECdcStreamFormat format) {
    return format == NKikimrSchemeOp::ECdcStreamFormatJson
        || format == NKikimrSchemeOp::ECdcStreamFormatInteroperableJson;
}

} // namespace NKikimr
