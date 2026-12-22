#include "yt_convert_helpers.h"

#include <yt/cpp/mapreduce/common/helpers.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/yson/string.h>
#include <yt/yt/core/ytree/convert.h>

#include <util/stream/str.h>

namespace NYql::NDqs {

NYT::NYPath::TRichYPath ConvertYPathFromOld(const NYT::TRichYPath& richYPath) {
    TStringStream ss;
    NYT::PathToNode(richYPath).Save(&ss);
    NYT::NYPath::TRichYPath path;
    NYT::NYPath::Deserialize(path, NYT::NYTree::ConvertToNode(NYT::NYson::TYsonString(ss.Str())));
    return path;
}

} // namespace NYql::NDqs
