#pragma once

#include <yql/essentials/public/issue/yql_issue.h>

namespace NKikimr::NMiniKQL {

class TTerminateException: public NYql::TErrorException {
public:
    TTerminateException();
};

} // namespace NKikimr::NMiniKQL
