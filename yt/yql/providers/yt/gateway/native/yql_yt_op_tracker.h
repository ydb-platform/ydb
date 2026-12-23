#pragma once

#include <yt/yql/providers/yt/gateway/lib/op_tracker.h>

#include <yql/essentials/core/yql_execution.h>

#include <yt/cpp/mapreduce/interface/fwd.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/event.h>
#include <util/system/mutex.h>
#include <util/system/thread.h>

#include <atomic>
#include <functional>

namespace NYql {

namespace NNative {

class TRetriableStartError {
public:
    void AppendAlert(TOperationProgress& progress, const TString& status = {});

private:
    TMutex Mutex_;
    TString Message_;
};

THashMap<TString, i64> GetProgressDataStatistics(
    const NYT::TJobStatistics& operationStatistic,
    const NYT::TOperationAttributes& attributes,
    bool final);

class TOperationTracker: public IOperationTracker {
public:
    TOperationTracker();
    ~TOperationTracker();

    void Stop() override;

    NThreading::TFuture<void> MakeOperationWaiter(const NYT::IOperationPtr& operation, TMaybe<ui32> publicId,
        const TString& ytServer, const TString& ytClusterName, const TOperationProgressWriter& progressWriter,
        const TStatWriter& statWriter, std::function<void(NYT::TOperationId)> onOperationStarted,
        bool isExternalProgress, bool enableProgressDataStatistics) override;
private:
    static void* Tracker(void* param);

    void Tracker();

private:
    TMutex Mutex_;
    TVector<std::function<bool()>> RunningOperations_;
    std::atomic<bool> Running_{false};
    TManualEvent StopEvent_;
    TThread Thread_;
};

} // NNative

} // NYql
