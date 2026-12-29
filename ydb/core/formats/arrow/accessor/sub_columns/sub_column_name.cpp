#include "json_value_path.h"
#include "sub_column_name.h"

namespace NKikimr::NArrow::NAccessor::NSubColumns {

TCanonicalSubColumnName TCanonicalSubColumnName::Parse(TStringBuf path) {
    return TCanonicalSubColumnName(ToSubcolumnName(path));
}

bool TCanonicalSubColumnName::HasArrayAccess() const {
    // Members are always quoted, so an unquoted bracket is an array access.
    bool quoted = false;
    for (size_t i = 0; i < Value.size(); ++i) {
        if (quoted && Value[i] == '\\') {
            ++i;
        } else if (Value[i] == '"') {
            quoted = !quoted;
        } else if (!quoted && Value[i] == '[') {
            return true;
        }
    }
    return false;
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
