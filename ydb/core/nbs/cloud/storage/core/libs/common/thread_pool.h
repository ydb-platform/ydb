#pragma once

#include "public.h"

#include <util/datetime/base.h>
#include <util/generic/string.h>

namespace NYdb::NBS {

////////////////////////////////////////////////////////////////////////////////

ITaskQueuePtr CreateThreadPool(
    const TString& threadName,
    size_t numThreads,
    TString memoryTagScope);

ITaskQueuePtr CreateThreadPool(
    const TString& threadName,
    size_t numThreads);

ITaskQueuePtr CreateThreadPool(
    const TString& threadName,
    size_t numThreads,
    TDuration spinTimeout);

ITaskQueuePtr CreateLongRunningTaskExecutor(const TString& threadName);

}   // namespace NYdb::NBS
