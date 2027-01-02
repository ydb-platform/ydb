#pragma once

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>

#include <ydb/library/actors/interconnect/interconnect_stream.h>

namespace NYdb::NBS::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

using TSocketPtr = TIntrusivePtr<NInterconnect::TStreamSocket>;
using TSocketResult = TResultOrError<TSocketPtr>;
using TSocketFuture = NThreading::TFuture<TSocketResult>;

}   // namespace NYdb::NBS::NIcV2
