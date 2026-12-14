#pragma once

namespace NKikimrSchemeOp {
    enum ECdcStreamFormat : int;
}

namespace NKikimr {

bool IsYdbJsonChangefeedFormat(NKikimrSchemeOp::ECdcStreamFormat format);

} // namespace NKikimr
