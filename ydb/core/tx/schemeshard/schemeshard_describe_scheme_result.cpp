#include "schemeshard_describe_scheme_result.h"
#include "schemeshard.h"

#include <ydb/library/protobuf_printer/security_printer.h>

#include <util/stream/str.h>

namespace NKikimr::NSchemeShard {

TString FormatDescribeResult(const NKikimrScheme::TEvDescribeSchemeResult& record) {
    class TSingleLinePrinter : public TSecurityTextFormatPrinter<NKikimrScheme::TEvDescribeSchemeResult> {
    public:
        TSingleLinePrinter() {
            SetSingleLineMode(true);
        }
    };

    static const TSingleLinePrinter printer;
    TString result;
    printer.PrintToString(record, &result);
    return result;
}

TString TEvSchemeShard::TEvDescribeSchemeResult::ToString() const {
    TStringStream str;
    str << ToStringHeader()
        << " PreSerializedData size# " << PreSerializedData.size()
        << " Record# " << FormatDescribeResult(Record);
    return str.Str();
}

} // namespace NKikimr::NSchemeShard
