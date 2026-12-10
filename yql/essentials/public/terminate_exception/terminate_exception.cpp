#include "terminate_exception.h"

#include <yql/essentials/public/issue/protos/issue_id.pb.h>

namespace NKikimr::NMiniKQL {

TTerminateException::TTerminateException()
    : TErrorException(NYql::TIssuesIds::CORE_RUNTIME_ERROR)
{
}

} // namespace NKikimr::NMiniKQL
