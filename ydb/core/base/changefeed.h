#pragma once

namespace NKikimrSchemeOp {
    enum ECdcStreamFormat : int;
}

namespace Ydb::Table {
    enum ChangefeedFormat_Format : int;
}

namespace NKikimr {

bool IsYdbJsonChangefeedFormat(NKikimrSchemeOp::ECdcStreamFormat format);

} // namespace NKikimr
