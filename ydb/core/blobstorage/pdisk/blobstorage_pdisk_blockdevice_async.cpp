#include "blobstorage_pdisk_blockdevice.h"
#include <ydb/library/pdisk_io/buffers.h>
#include "blobstorage_pdisk_completion_impl.h"
#include "blobstorage_pdisk_impl.h"
#include "blobstorage_pdisk_log_cache.h"
#include "blobstorage_pdisk_mon.h"
#include "blobstorage_pdisk_thread.h"
#include "blobstorage_pdisk_util_atomicblockcounter.h"
#include "blobstorage_pdisk_util_countedqueuemanyone.h"
#include "blobstorage_pdisk_util_countedqueueoneone.h"
#include "blobstorage_pdisk_util_flightcontrol.h"
#include "blobstorage_pdisk_util_idlecounter.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/blobstorage/lwtrace_probes/blobstorage_probes.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/yverify_stream/yverify_stream.h>
#include <ydb/library/actors/util/affinity.h>
#include <ydb/library/pdisk_io/aio.h>
#include <ydb/library/pdisk_io/spdk_state.h>
#include <ydb/library/pdisk_io/wcache.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/util/thread.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <util/generic/deque.h>
#include <util/generic/bitops.h>
#include <util/system/file.h>
#include <util/system/mutex.h>
#include <util/system/sanitizers.h>
#include <util/system/spinlock.h>
#include <util/system/thread.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_PDISK

#include <optional>
#include <utility>

namespace NKikimr {
namespace NPDisk {

LWTRACE_USING(BLOBSTORAGE_PROVIDER);

constexpr ui64 MaxWaitingNoops = 256;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TRealBlockDevice
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
class TRealBlockDevice : public IBlockDevice {
    ////////////////////////////////////////////////////////
    // TCompletionThread
    ////////////////////////////////////////////////////////
    class TCompletionThread : public TPDiskSimpleThread {
    public:
        TCompletionThread(TRealBlockDevice &device, TString name)
            : TPDiskSimpleThread(device.ThreadAffinity)
            , Device(device)
            , Name(name)
        {}

        void *DoThreadProc() override {
            ::TThread::SetCurrentThreadName(Name.data());
            auto prevCycleEnd = HPNow();
            bool isWorking = true;
            bool stateError = false;

            auto cpuCounter = Device.Mon.PDiskGroup->GetCounter(Name + "CPU", true);

            while(isWorking) {
                TAtomicBase actionCount = Queue.GetWaitingSize();

                if (actionCount > 0) {
                    for (TAtomicBase idx = 0; idx < actionCount; ++idx) {
                        TCompletionAction *action = Queue.Pop();
                        if (action == nullptr) {
                            isWorking = false;
                        } else {
                            if (!stateError && action->CanHandleResult()) {
                                action->Exec(Device.PCtx->ActorSystem);
                            } else {
                                TString errorReason = action->ErrorReason;

                                action->Release(Device.PCtx->ActorSystem);

                                if (!stateError) {
                                    stateError = true;
                                    Device.BecomeErrorState(TStringBuilder()
                                            << " CompletionAction error, operation info# " << errorReason);
                                }
                            }
                        }
                    }
                } else {
                    *cpuCounter = ThreadCPUTime();
                    Queue.ProducedWaitI();
                }

                const auto cycleEnd = HPNow();
                if (actionCount > 0) {
                    *Device.Mon.DeviceCompletionThreadBusyTimeNs += HPNanoSeconds(cycleEnd - prevCycleEnd);
                }
                prevCycleEnd = cycleEnd;
            }
            return nullptr;
        }

        void Schedule(TCompletionAction *action) {
            Queue.Push(action);
        }

        size_t GetQueuedActions() {
            return Queue.GetWaitingSize();
        }

    private:
        TCountedQueueManyOne<TCompletionAction, 4 << 10> Queue;
        TRealBlockDevice& Device;
        TString Name;
    };

    class TCompletionThreads {

    public:
        std::vector<std::unique_ptr<TCompletionThread>> Threads;

        TCompletionThreads(TRealBlockDevice &device, size_t threadsCount, ui32 maxQueuedActions)
            : Device(device)
            , MaxQueuedActions(maxQueuedActions)
        {
            for (size_t i = 0; i < threadsCount; ++i) {
                Threads.push_back(std::make_unique<TCompletionThread>(device, TStringBuilder() << "PdCmpl_" << i));
                Threads.back()->Start();
            }
        }

        // Schedule action execution
        // pass action = nullptr to quit
        void Schedule(TCompletionAction *action) noexcept {
            if (!action) {
                StopWork();
                return;
            }

            if (!action->ShouldBeExecutedInCompletionThread || Threads.empty()) {
                ExecuteActionInPlace(action);
                return;
            }

            while (true) {
                auto min_it = Threads.begin();
                auto minQueueSize = (*min_it)->GetQueuedActions();
                auto totalSize = minQueueSize;
                for (auto it = Threads.begin() + 1; it != Threads.end(); ++it) {
                    auto queueSize = (*it)->GetQueuedActions();
                    totalSize += queueSize;
                    if (queueSize < minQueueSize) {
                        minQueueSize = queueSize;
                        min_it = it;
                    }
                }
                if (totalSize >= MaxQueuedActions) {
                    // We have a risk to run out of buffers from BufferPool, so MaxQueuedActions is expected
                    // to counter that
                    Device.Mon.L7.Set(true, AtomicGetAndIncrement(SeqnoL7));
                    Sleep(TDuration::MilliSeconds(1));
                    Device.Mon.L7.Set(false, AtomicGetAndIncrement(SeqnoL7));
                    continue;
                }

                Y_VERIFY(min_it != Threads.end());
                if (action->CanBeExecutedInAdditionalCompletionThread) {
                    (*min_it)->Schedule(action);
                } else {
                    // actions which are supposed to be executed from single thread always will be executer in 0 thread
                    // scheduled here to pass MaxQueuedActions check above
                    Threads[0]->Schedule(action);
                }

                return;
            }
        }

        void ExecuteActionInPlace(TCompletionAction *action) {
            if (action->CanHandleResult()) {
                action->Exec(Device.PCtx->ActorSystem);
            } else {
                TString errorReason = action->ErrorReason;

                action->Release(Device.PCtx->ActorSystem);

                if (!Device.QuitCounter.IsBlocked()) {
                    Device.BecomeErrorState(TStringBuilder()
                            << " CompletionAction error, operation info# " << errorReason);
                }
            }
        }

        // This hack make it possible to execute some completion action beside of device but in ComplitionThread
        void ScheduleHackForLogReader(TCompletionAction *action) noexcept {
            action->Result = EIoResult::Ok;
            if (Threads.empty()) {
                action->Exec(Device.PCtx->ActorSystem);
            } else {
                Threads[0]->Schedule(action);
            }
            return;
        }

        void StopWork() {
            for (auto& thread : Threads) {
                thread->Schedule(nullptr);
            }
        }

        void Join() {
            for (auto& thread : Threads) {
                thread->Join();
            }
            Threads.clear();
        }

    private:
        TRealBlockDevice &Device;
        const size_t MaxQueuedActions;
        TAtomic SeqnoL7 = 1;
    };

    class TSubmitThreadBase : public TPDiskSimpleThread {
    protected:
        TRealBlockDevice &Device;
        std::shared_ptr<TPDiskCtx> &PCtx;
        TCountedQueueOneOne<IAsyncIoOperation*, 4 << 10> OperationsToBeSubmit;
        static constexpr TAtomicBase SubmitInFlightBytesMax = 1ull << 15;
        TMutex SubmitMtx;
        TCondVar SubmitCondVar;
        TAtomicBlockCounter SubmitQuitCounter;

    public:
        TAtomic SubmitInFlightBytes = 0;

    public:
        TSubmitThreadBase(TRealBlockDevice &device)
            : TPDiskSimpleThread(device.ThreadAffinity)
            , Device(device)
            , PCtx(device.PCtx)
        {}

        virtual ~TSubmitThreadBase() = default;

        // Schedule op execution
        // pass op = nullptr to quit
        void Schedule(IAsyncIoOperation *op) noexcept {
            if (!op) {
                SubmitQuitCounter.Increment();
                SubmitQuitCounter.BlockA();
                OperationsToBeSubmit.Push(op);
                return;
            }
            if (!SubmitQuitCounter.Increment()) {
                Device.FreeOperation(op);
                return;
            }
            ui64 size = op->GetSize();
            OperationsToBeSubmit.Push(op);
            NHPTimer::STime start;
            if (AtomicGetAndAdd(SubmitInFlightBytes, size) > SubmitInFlightBytesMax) {
                TGuard<TMutex> guard(SubmitMtx);
                start = HPNow();
                while (AtomicGet(SubmitInFlightBytes) > SubmitInFlightBytesMax) {
                    if (SubmitCondVar.WaitT(SubmitMtx, TDuration::Seconds(1))) {
                        return;
                    } else {
                        YDB_LOG_P_LOG(PRI_WARN, "Exceed 1 second deadline in SubmitThreadQueue",
                            {"marker", "BPD01"},
                            {"PDiskId", Device.PCtx->PDiskId},
                            {"path", Device.Path},
                            {"totalTimeInWaitingSec", NHPTimer::GetSeconds(HPNow() - start)},
                            {"submitInFlightBytes", AtomicGet(SubmitInFlightBytes)},
                            {"submitInFlightBytesMax", SubmitInFlightBytesMax});
                    }
                }
            }
        }
    };

    ////////////////////////////////////////////////////////
    // TSubmitThread
    ////////////////////////////////////////////////////////
    class TSubmitThread : public TSubmitThreadBase {
    public:
        TSubmitThread(TRealBlockDevice &device)
            : TSubmitThreadBase(device)
        {}

    private:
        void* DoThreadProc() override {
            ::TThread::SetCurrentThreadName("PdSbmEv");
            Exec();
            return nullptr;
        }

    public:
        void ReleaseOp(IAsyncIoOperation *op) {
            Device.DecrementMonInFlight(op->GetType(), op->GetSize());
            Device.FreeOperation(op);
            Device.QuitCounter.Decrement();
            Device.IdleCounter.Decrement();
        }

        void Submit(IAsyncIoOperation *op) {
            TCompletionAction *action = static_cast<TCompletionAction*>(op->GetCookie());
            const ui64 opSize = op->GetSize();

            if (!Device.QuitCounter.Increment()) {
                Device.FreeOperation(op);
                TGuard<TMutex> guard(SubmitMtx);
                SubmitCondVar.Signal();
                return;
            }

            double blockedMs = 0;
            action->OperationIdx = Device.FlightControl.Schedule(blockedMs, opSize);

            *Device.Mon.DeviceWaitTimeMs += blockedMs;

            if (action->FlushAction) {
                action->FlushAction->OperationIdx = action->OperationIdx;
            }

            Device.IdleCounter.Increment();
            Device.IncrementMonInFlight(op->GetType(), opSize);

            EIoResult ret = EIoResult::TryAgain;
            while (ret == EIoResult::TryAgain) {
                action->SubmitTime = HPNow();
                if (action->FlushAction) {
                    action->FlushAction->SubmitTime = action->SubmitTime;
                }

                if (op->GetType() == IAsyncIoOperation::EType::PWrite) {
                    PDISK_FAIL_INJECTION(1);
                }
                ret = Device.IoContext->Submit(op, Device.SharedCallback.Get());

                if (ret == EIoResult::Ok) {
                    return;
                }
                if (Device.QuitCounter.IsBlocked()) {
                    ReleaseOp(op);
                    return;
                }
            }
            // IoError happend
            ReleaseOp(op);
            Device.BecomeErrorState(TStringBuilder() << " Submit error, reason# " << ret);
        }

        void Exec() {
            auto prevCycleEnd = HPNow();
            while(!SubmitQuitCounter.IsBlocked() || SubmitQuitCounter.Get()) {
                TAtomicBase ops = OperationsToBeSubmit.GetWaitingSize();
                if (ops > 0) {
                    for (TAtomicBase idx = 0; idx < ops; ++idx) {
                        IAsyncIoOperation *op = OperationsToBeSubmit.Pop();
                        SubmitQuitCounter.Decrement();
                        if (op) {
                            ui64 size = op->GetSize(); // op may be deleted after submit
                            Submit(op);
                            TGuard<TMutex> guard(SubmitMtx);
                            if (AtomicSub(SubmitInFlightBytes, size) <= SubmitInFlightBytesMax) {
                                SubmitCondVar.Signal();
                            }
                        }
                    }
                } else {
                    *Device.Mon.SubmitThreadCPU = ThreadCPUTime();
                    OperationsToBeSubmit.ProducedWaitI();
                }
                auto cycleEnd = HPNow();
                // LWPROBE(PDiskDeviceSubmitThreadIdle, Device.GetPDiskId(), ops,
                //         HPMilliSecondsFloat(cycleEnd - prevCycleEnd));
                if (ops) {
                    *Device.Mon.DeviceSubmitThreadBusyTimeNs += HPNanoSeconds(cycleEnd - prevCycleEnd);
                }
                prevCycleEnd = cycleEnd;
            }
            Y_VERIFY_S(OperationsToBeSubmit.GetWaitingSize() == 0, PCtx->PDiskLogPrefix);
        }
    };

    ////////////////////////////////////////////////////////
    // TGetThread
    ////////////////////////////////////////////////////////
    class TGetThread : public TPDiskSimpleThread {
    private:
        TRealBlockDevice &Device;

    public:
        TGetThread(TRealBlockDevice &device)
            : TPDiskSimpleThread(device.ThreadAffinity)
            , Device(device)
        {}

    private:
        void* DoThreadProc() override {
            ::TThread::SetCurrentThreadName("PdGetEv");
            Exec();
            return nullptr;
        }

    public:
        void Exec() {
            bool isOk = SetHighestThreadPriority();
            // TODO: ckeck isOk
            Y_UNUSED(isOk);

            TAsyncIoOperationResult events[MaxEvents];

            while(!Device.QuitCounter.IsBlocked() || Device.QuitCounter.Get()) {
                i64 ret = Device.IoContext->GetEvents(1, MaxEvents, events, TDuration::MilliSeconds(WaitTimeoutMs));
                if (ret == -static_cast<i64>(EIoResult::InterruptedSystemCall)) {
                    Device.Mon.DeviceInterruptedSystemCalls->Inc();
                } else if (ret < 0) {
                    Device.BecomeErrorState(TStringBuilder() << " Get error, reason# " << (EIoResult)-ret);
                }
            }
        }
    };


    class TSharedCallback : public ICallback {
        ui64 NextPossibleNoop = 0;
        ui64 EndOffset = 0;
        NHPTimer::STime PrevEventGotAtCycle = HPNow();
        NHPTimer::STime PrevEstimationAtCycle = HPNow();
        ui64 PrevEstimatedCostNs = 0;
        ui64 PrevActualCostNs = 0;

        // Per-window accumulators for the merged (cross-source) device
        // overestimation ratio; reset every ~15s window (see Exec below).
        ui64 MergedEstimatedNs = 0;
        ui64 MergedActualNs = 0;

        TCompletionAction* WaitingNoops[MaxWaitingNoops] = {nullptr};
        // The first failed completion that its action cannot handle, that is one that moves the device to the error
        // state (failed reads are handled per request and are not counted). Flush actions released after it fail too:
        // a chunk or log write answers through the flush action of its last buffer only, so an earlier failed buffer
        // of the same write has no other way to fail it.
        TString FailedCompletionReason;
        TRealBlockDevice &Device;
        std::shared_ptr<TPDiskCtx> &PCtx;

    public:
        TSharedCallback(TRealBlockDevice &device)
            : Device(device)
            , PCtx(device.PCtx)
        {}

        // Whether the merged (cross-source) overestimation metric should be published
        // via the legacy DeviceOverestimationRatio/DeviceNonperformanceMs sensors.
        // Backed by an ICB control (default: enabled) so it can be toggled at runtime,
        // without a cluster restart, in case the merged metric misbehaves.
        bool UseDeviceOverestimationRatioMerged() const {
            if (PCtx && PCtx->ActorSystem) {
                if (auto *appData = PCtx->ActorSystem->AppData<TAppData>()) {
                    if (appData->Icb) {
                        if (auto control = appData->Icb->PDiskControls.UseDeviceOverestimationRatioMerged.AtomicLoad()) {
                            return control->Get() != 0;
                        }
                    }
                }
            }
            return true;
        }

        void FillCompletionAction(TCompletionAction *action, IAsyncIoOperation *op, EIoResult result) {
            action->TraceId = std::move(*op->GetTraceIdPtr());
            action->SetResult(result);
            if (result != EIoResult::Ok) {
                // Previously seen errors: OutOfMemory, IOError;
                action->SetErrorReason(TStringBuilder()
                        << " type# " << op->GetType()
                        << " offset# " << op->GetOffset()
                        << " size# " << op->GetSize()
                        << " Result# " << result);
                YDB_LOG_P_LOG(PRI_ERROR, "IAsyncIoOperation error",
                    {"marker", "BPD01"},
                    {"reason", action->ErrorReason});
                ++*Device.Mon.DeviceIoErrors;
            }
        }

        void Exec(TAsyncIoOperationResult *event) {
            IAsyncIoOperation *op = event->Operation;
            // Add up the execution time of all the events
            NHPTimer::STime eventGotAtCycle = HPNow();
            AtomicSet(Device.Mon.LastDoneOperationTimestamp, eventGotAtCycle);

            TCompletionAction *completionAction = static_cast<TCompletionAction*>(op->GetCookie());
            FillCompletionAction(completionAction, op, event->Result);
            if (event->Result != EIoResult::Ok && !completionAction->CanHandleResult() && !FailedCompletionReason) {
                FailedCompletionReason = completionAction->ErrorReason;
            }
            completionAction->GetTime = eventGotAtCycle;
            LWTRACK(PDiskDeviceGetFromDevice, completionAction->Orbit);
            if (completionAction->FlushAction) {
                completionAction->FlushAction->GetTime = eventGotAtCycle;
                LWTRACK(PDiskDeviceGetFromDevice, completionAction->FlushAction->Orbit);
            }

            const ui64 opSize = op->GetSize();
            if (opSize && event->Result == EIoResult::Ok) {
                Device.Mon.DeviceIoCompletionGeneration->fetch_add(1, std::memory_order_relaxed);
            }
            Device.QuitCounter.Decrement();
            Device.IdleCounter.Decrement();
            Device.DecrementMonInFlight(op->GetType(), opSize);
            Device.FlightControl.MarkComplete(completionAction->OperationIdx, opSize);

            NHPTimer::STime startCycle = Max(completionAction->SubmitTime, (i64)PrevEventGotAtCycle);
            NHPTimer::STime durationCycles = (eventGotAtCycle > startCycle) ? eventGotAtCycle - startCycle : 0;
            NHPTimer::STime totalExecutionCycles = durationCycles;
            NHPTimer::STime totalCostNs = completionAction->CostNs;

            bool isSeekExpected = (completionAction->SubmitTime
                + (NHPTimer::STime)Device.SeekCostNs / (NHPTimer::STime)SeekCostNsToCyclesApproxDivisor
                >= PrevEventGotAtCycle);

            if (opSize == 0) { // Special case for flush operation, which is a read operation with 0 bytes size
                if (op->GetType() == IAsyncIoOperation::EType::PRead) {
                    Y_VERIFY_S(WaitingNoops[completionAction->OperationIdx % MaxWaitingNoops] == nullptr,
                        PCtx->PDiskLogPrefix);
                    WaitingNoops[completionAction->OperationIdx % MaxWaitingNoops] = completionAction;
                } else {
                    Y_DEBUG_ABORT_S(PCtx->PDiskLogPrefix << "Threre must not be writes of size 0 in TRealBlockDevice");
                }
            } else {
                if ((ui64)op->GetOffset() != EndOffset) {
                    isSeekExpected = true;
                }
                EndOffset = op->GetOffset() + opSize;

                // Feed the merged (cross-source) device overestimation aggregator with
                // a raw sample. BaseCostNs intentionally excludes any seek cost: the
                // aggregator recomputes seek-expected based on its own merged,
                // completion-ordered stream (which may include samples from IO_URING
                // sources sharing the same physical device).
                {
                    TDeviceIoSample sample;
                    sample.SubmitCycles = (ui64)completionAction->SubmitTime;
                    sample.CompleteCycles = (ui64)eventGotAtCycle;
                    sample.Offset = (ui64)op->GetOffset();
                    sample.Size = opSize;
                    sample.IsWrite = (op->GetType() != IAsyncIoOperation::EType::PRead);
                    sample.BaseCostNs = completionAction->CostNs;
                    Device.Mon.DeviceOverestimationMerged->Push(sample);
                }

                double duration = HPMilliSecondsFloat(HPNow() - completionAction->SubmitTime);
                if (op->GetType() == IAsyncIoOperation::EType::PRead) {
                    NSan::Unpoison(op->GetData(), opSize);
                    REQUEST_VALGRIND_MAKE_MEM_DEFINED(op->GetData(), opSize);
                    Device.Mon.DeviceReadDuration.Increment(duration);
                    LWPROBE(PDiskDeviceReadDuration, Device.GetPDiskId(), duration, opSize);
                } else {
                    Device.Mon.DeviceWriteDuration.Increment(duration);
                    LWPROBE(PDiskDeviceWriteDuration, Device.GetPDiskId(), duration, opSize);
                }
                YDB_LOG_P_LOG(PRI_TRACE, "Iop is done",
                    {"marker", "BPD01"},
                    {"type", op->GetType()},
                    {"duration", duration},
                    {"offset", op->GetOffset()},
                    {"size", opSize});
                if (completionAction->FlushAction) {
                    ui64 idx = completionAction->FlushAction->OperationIdx;
                    Y_VERIFY_S(WaitingNoops[idx % MaxWaitingNoops] == nullptr, PCtx->PDiskLogPrefix);
                    WaitingNoops[idx % MaxWaitingNoops] = completionAction->FlushAction;
                    completionAction->FlushAction = nullptr;
                }
                Device.CompletionThreads->Schedule(completionAction);
                auto seqnoL6 = AtomicGetAndIncrement(Device.Mon.SeqnoL6);
                Device.Mon.L6.Set(duration > Device.Reordering, seqnoL6);
            }

            if (isSeekExpected) {
                Device.Mon.DeviceExpectedSeeks->Inc();
                totalCostNs += Device.SeekCostNs;
            }

            Device.IoContext->DestroyAsyncIoOperation(op);
            ui64 firstIncompleteIdx = Device.FlightControl.FirstIncompleteIdx();
            while (NextPossibleNoop < firstIncompleteIdx) {
                ui64 i = NextPossibleNoop % MaxWaitingNoops;
                if (WaitingNoops[i] && WaitingNoops[i]->OperationIdx == NextPossibleNoop) {
                    LWTRACK(PDiskDeviceGetFromWaiting, WaitingNoops[i]->Orbit);
                    double durationMs = HPMilliSecondsFloat(HPNow() - WaitingNoops[i]->GetTime);
                    Device.Mon.DeviceFlushDuration.Increment(durationMs);
                    if (FailedCompletionReason && WaitingNoops[i]->Result == EIoResult::Ok) {
                        WaitingNoops[i]->SetResult(EIoResult::IOError);
                        WaitingNoops[i]->SetErrorReason(TStringBuilder() << " an earlier device operation failed,"
                                << FailedCompletionReason);
                    }
                    Device.CompletionThreads->Schedule(WaitingNoops[i]);
                    WaitingNoops[i] = nullptr;
                }
                ++NextPossibleNoop;
            }
            *Device.Mon.DeviceEstimatedCostNs += totalCostNs;
            *Device.Mon.DeviceActualCostNs += HPNanoSeconds(totalExecutionCycles);

            if (PrevEstimationAtCycle > eventGotAtCycle) {
                PrevEstimationAtCycle = eventGotAtCycle;
            }
            if (HPMilliSeconds(eventGotAtCycle - PrevEstimationAtCycle) >= OverestimationWindowMs) {
                ui64 estimated = (*Device.Mon.DeviceEstimatedCostNs - PrevEstimatedCostNs);
                ui64 actual = (*Device.Mon.DeviceActualCostNs - PrevActualCostNs + OverestimationActualCostBiasNs);
                const TOverestimationRatioResult ratioResult = ComputeOverestimationRatio(estimated, actual);

                PrevEstimatedCostNs = *Device.Mon.DeviceEstimatedCostNs;
                PrevActualCostNs = *Device.Mon.DeviceActualCostNs;
                PrevEstimationAtCycle = eventGotAtCycle;
                *Device.Mon.GetThreadCPU = ThreadCPUTime();

                // Merge this window's samples (this PDisk block device thread plus
                // any samples received from IO_URING sources sharing this physical
                // device) and derive the same overestimation ratio for the merged
                // stream. See blobstorage_pdisk_device_overestimation.h.
                auto windowResult = Device.Mon.DeviceOverestimationMerged->ComputeAndReset(Device.SeekCostNs);
                MergedEstimatedNs += windowResult.EstimatedNs;
                MergedActualNs += windowResult.ActualNs + OverestimationActualCostBiasNs;
                const TOverestimationRatioResult mergedRatioResult =
                    ComputeOverestimationRatio(MergedEstimatedNs, MergedActualNs);
                *Device.Mon.DeviceOverestimationRatioMerged = mergedRatioResult.OverestimationRatio;
                *Device.Mon.DeviceNonperformanceMsMerged = mergedRatioResult.NonperformanceMs;
                *Device.Mon.DeviceOverestimationDroppedSamples = Device.Mon.DeviceOverestimationMerged->GetDroppedSamples();
                // Reset accumulators each window (unlike the legacy PDisk-only
                // counters above, which are cumulative device-lifetime counters we
                // diff against Prev*): this makes MergedEstimatedNs/MergedActualNs
                // pure per-window sums, matching windowResult's own semantics.
                MergedEstimatedNs = 0;
                MergedActualNs = 0;

                // The DeviceOverestimationRatio/DeviceNonperformanceMs sensors are the
                // ones referenced by dashboards/alerts. By default (ICB control enabled)
                // we publish the merged (cross-source) metric there instead of the
                // legacy PDisk-only computation, since it accounts for IO_URING sources
                // (DDisk / PersistentBuffer) sharing the same physical device. Disabling
                // the control (no cluster restart required) reverts to the old behavior
                // in case the new metric misbehaves.
                const TOverestimationRatioResult& publishedResult = SelectPublishedOverestimationResult(
                        UseDeviceOverestimationRatioMerged(), ratioResult, mergedRatioResult);
                *Device.Mon.DeviceOverestimationRatio = publishedResult.OverestimationRatio;
                *Device.Mon.DeviceNonperformanceMs = publishedResult.NonperformanceMs;
            }

            PrevEventGotAtCycle = eventGotAtCycle;
        }

        void Destroy() {
            // There are no Schedule() calls in progress
            for (ui64 idx = 0; idx < MaxWaitingNoops; ++idx) {
                if (WaitingNoops[idx]) {
                    WaitingNoops[idx]->Release(Device.PCtx->ActorSystem);
                }
            }
            // Stop the completion thread
            Device.CompletionThreads->Schedule(nullptr);
        }
    };

    ////////////////////////////////////////////////////////
    // TSubmitGetThread
    ////////////////////////////////////////////////////////
    class TSubmitGetThread : public TSubmitThreadBase {
        NHPTimer::STime OpScheduleFailedTime = 0;

    public:
        TSubmitGetThread(TRealBlockDevice &device)
            : TSubmitThreadBase(device)
        {}

        static int ThreadProcSpdk(void* _this) {
            auto *thread = static_cast<TSubmitGetThread*>(_this);
            TAffinityGuard affinityGuard;
            if (thread->Device.ThreadAffinity) {
                affinityGuard.SetCpuMask(*thread->Device.ThreadAffinity);
            }
            thread->Run();
            return 0;
        }

    private:
        void* DoThreadProc() override {
            Run();
            return nullptr;
        }

        void Run() {
            ::TThread::SetCurrentThreadName("PdSbmGet");
            Exec();
        }

    public:
        void ReleaseOp(IAsyncIoOperation *op) {
            Device.DecrementMonInFlight(op->GetType(), op->GetSize());
            Device.FreeOperation(op);
            Device.QuitCounter.Decrement();
            Device.IdleCounter.Decrement();
        }

        bool Submit(IAsyncIoOperation *op, i64 *inFlight) {
            TCompletionAction *action = static_cast<TCompletionAction*>(op->GetCookie());
            const ui64 opSize = op->GetSize();

            action->OperationIdx = Device.FlightControl.TrySchedule(opSize);
            if (action->OperationIdx == 0) {
                if (OpScheduleFailedTime == 0) {
                    // If failed to schedule, remember the time to use it when scheduling succeeds.
                    OpScheduleFailedTime = HPNow();
                }
                return false;
            }

            if (OpScheduleFailedTime != 0) {
                // Scheduling failed previously, calculate how much time operation had to wait for scheduling.
                *Device.Mon.DeviceWaitTimeMs += HPMilliSecondsFloat(OpScheduleFailedTime - HPNow());

                OpScheduleFailedTime = 0;
            }

            if (!Device.QuitCounter.Increment()) {
                Device.FreeOperation(op);
                TGuard<TMutex> guard(SubmitMtx);
                SubmitCondVar.Signal();
                (*inFlight)--;
                return true;
            }
            Device.IdleCounter.Increment();

            if (action->FlushAction) {
                action->FlushAction->OperationIdx = action->OperationIdx;
            }

            if (opSize == 0) {
                TAsyncIoOperationResult result;
                result.Operation = op;
                result.Result = EIoResult::Ok;
                Device.SharedCallback->Exec(&result);
                (*inFlight)--;
                return true;
            }

            Device.IncrementMonInFlight(op->GetType(), opSize);

            EIoResult ret = EIoResult::TryAgain;
            while (ret == EIoResult::TryAgain) {
                action->SubmitTime = HPNow();
                if (action->FlushAction) {
                    action->FlushAction->SubmitTime = action->SubmitTime;
                }
                ret = Device.IoContext->Submit(op, Device.SharedCallback.Get());
                if (ret == EIoResult::Ok) {
                    return true;
                }
                if (Device.QuitCounter.IsBlocked()) {
                    ReleaseOp(op);
                    (*inFlight)--;
                    return true;
                }
            }
            ReleaseOp(op);
            (*inFlight)--;
            Device.BecomeErrorState(TStringBuilder() << " SpdkSubmit error, reason# " << ret);
            return true;
        }

        void Exec() {
            i64 inFlight = 0;
            bool isExiting = false;

            TAsyncIoOperationResult events[MaxEvents];

            while(!SubmitQuitCounter.IsBlocked() || SubmitQuitCounter.Get()) {
                // Submit events
                TAtomicBase ops = OperationsToBeSubmit.GetWaitingSize();
                if (inFlight < (i64)Device.DeviceInFlight && ops > 0) {
                    for (TAtomicBase idx = 0; idx < ops; ++idx) {
                        IAsyncIoOperation *op = OperationsToBeSubmit.Head();
                        if (op) {
                            const ui64 opSize = op->GetSize();
                            if (isExiting) {
                                OperationsToBeSubmit.Pop();
                                SubmitQuitCounter.Decrement();
                                Device.FreeOperation(op);
                            } else if (Submit(op, &inFlight)) {
                                OperationsToBeSubmit.Pop();
                                SubmitQuitCounter.Decrement();
                                ++inFlight;
                                TGuard<TMutex> guard(SubmitMtx);
                                AtomicSub(SubmitInFlightBytes, opSize);
                                SubmitCondVar.Signal();
                            } else {
                                break;
                            }
                        } else {
                            OperationsToBeSubmit.Pop();
                            SubmitQuitCounter.Decrement();
                            isExiting = true;
                        }
                    }
                } else if (inFlight == 0) {
                    if (isExiting) {
                        break;
                    } else {
                        OperationsToBeSubmit.ProducedWaitI();
                    }
                }

                // Get events
                do {
                    i64 ret = Device.IoContext->GetEvents(0, MaxEvents, events, TDuration::MilliSeconds(WaitTimeoutMs));
                    // TODO Stop working here in case of error
                    if (ret < 0) {
                        Device.BecomeErrorState(TStringBuilder() << " error in IoContext->GetEvents, reason# "
                                << (EIoResult)-ret);
                    }
                    inFlight -= ret;
                    Y_VERIFY_S(inFlight >= 0, PCtx->PDiskLogPrefix << "Error in inFlight# " << inFlight);
                } while (inFlight == (i64)Device.DeviceInFlight || isExiting && inFlight > 0);
            }

            Y_VERIFY_S(OperationsToBeSubmit.GetWaitingSize() == 0, PCtx->PDiskLogPrefix);
        }
    };

    ////////////////////////////////////////////////////////
    // TTrimThread
    ////////////////////////////////////////////////////////
    class TTrimThread : public TPDiskSimpleThread {
        TCountedQueueOneOne<IAsyncIoOperation*, 4 << 10> TrimOperations;
        TRealBlockDevice &Device;
        std::shared_ptr<TPDiskCtx> &PCtx;

    public:
        TTrimThread(TRealBlockDevice &device)
            : TPDiskSimpleThread(device.ThreadAffinity)
            , Device(device)
            , PCtx(device.PCtx)
        {}

    private:
        void* DoThreadProc() override {
            ::TThread::SetCurrentThreadName("PdTrim");
            Exec();
            return nullptr;
        }

    public:
        void Exec() {
            while(true) {
                TAtomicBase actionCount = TrimOperations.GetWaitingSize();
                if (actionCount > 0) {
                    for (TAtomicBase idx = 0; idx < actionCount; ++idx) {
                        IAsyncIoOperation *op = TrimOperations.Pop();
                        if (op == nullptr) {
                            return;
                        }
                        Y_VERIFY_S(op->GetType() == IAsyncIoOperation::EType::PTrim, PCtx->PDiskLogPrefix);
                        auto *completion = static_cast<TCompletionAction*>(op->GetCookie());
                        if (Device.IsTrimEnabled) {
                            Device.IdleCounter.Increment();
                            NHPTimer::STime startTime = HPNow();
                            Device.IsTrimEnabled = Device.IoContext->DoTrim(op);
                            NHPTimer::STime endTime = HPNow();
                            Device.IdleCounter.Decrement();
                            const double duration = HPMilliSecondsFloat(endTime - startTime);
                            Device.Mon.DeviceTrimDuration.Increment(duration);
                            *Device.Mon.DeviceEstimatedCostNs += completion->CostNs;
                            if (Device.PCtx->ActorSystem && Device.IsTrimEnabled) {
                                YDB_LOG_P_LOG(PRI_DEBUG, "Trim is done",
                                    {"marker", "BPD01"},
                                    {"reqId", op->GetReqId()},
                                    {"trimDurationMs", HPMilliSeconds(endTime - startTime)},
                                    {"path", Device.Path},
                                    {"offset", op->GetOffset()},
                                    {"size", op->GetSize()});
                            }
                            LWPROBE(PDiskDeviceTrimDuration, Device.GetPDiskId(), duration, op->GetOffset());
                        }
                        completion->SetResult(EIoResult::Ok);
                        completion->Exec(Device.PCtx->ActorSystem);
                        Device.IoContext->DestroyAsyncIoOperation(op);
                    }
                } else {
                    *Device.Mon.TrimThreadCPU = ThreadCPUTime();
                    TrimOperations.ProducedWaitI();
                }
            }
        }

        // Schedule action execution
        // pass action = nullptr to quit
        void Schedule(IAsyncIoOperation *op) noexcept {
            TrimOperations.Push(op);
        }
    };


protected:
    std::shared_ptr<TPDiskCtx> PCtx;
    TPDiskMon &Mon;
    TString Path;

private:
    THolder<TCompletionThreads> CompletionThreads;
    THolder<TTrimThread> TrimThread;
    THolder<TGetThread> GetEventsThread;
    THolder<TSubmitGetThread> SpdkSubmitGetThread;

    THolder<TSharedCallback> SharedCallback;
    THolder<TSubmitThreadBase> SubmitThread;

    bool IsFileOpened;
    bool IsInitialized;
    ui64 Reordering;
    ui64 SeekCostNs;
    bool IsTrimEnabled;
    const ui32 MaxQueuedCompletionActions; // for all threads
    const ui32 CompletionThreadsCount;

    TIdleCounter IdleCounter; // Includes reads, writes and trims

    TDeviceMode::TFlags Flags;
    TIntrusivePtr<TSectorMap> SectorMap;
    std::unique_ptr<IAsyncIoContext> IoContext;
    ISpdkState *SpdkState = nullptr;

    static constexpr int WaitTimeoutMs = 1;
    static constexpr int MaxEvents = 32;

    ui64 DeviceInFlight;
    ui64 PDiskBufferSize;
    TFlightControlFace FlightControl;
    TAtomicBlockCounter QuitCounter;
    TString LastWarning;
    bool ReadOnly;
    const std::optional<TCpuMask> ThreadAffinity;
    TDeque<IAsyncIoOperation*> Trash;
    TMutex TrashMutex;

    std::optional<TDriveData> DriveData;

public:
    TRealBlockDevice(const TString &path, TPDiskMon &mon, ui64 reorderingCycles,
            ui64 seekCostNs, ui64 deviceInFlight, TDeviceMode::TFlags flags, ui32 maxQueuedCompletionActions,
            ui32 completionThreadsCount, TIntrusivePtr<TSectorMap> sectorMap, ui64 pDiskBufferSize, bool readOnly,
            bool useBytesFlightControl,
            std::optional<TCpuMask> threadAffinity)
        : Mon(mon)
        , Path(path)
        , CompletionThreads(nullptr)
        , TrimThread(nullptr)
        , GetEventsThread(nullptr)
        , SharedCallback(nullptr)
        , SubmitThread(nullptr)
        , IsFileOpened(false)
        , IsInitialized(false)
        , Reordering(reorderingCycles)
        , SeekCostNs(seekCostNs)
        , IsTrimEnabled(true)
        , MaxQueuedCompletionActions(maxQueuedCompletionActions)
        , CompletionThreadsCount(completionThreadsCount)
        , IdleCounter(Mon.IdleLight)
        , Flags(flags)
        , SectorMap(sectorMap)
        , DeviceInFlight(FastClp2(deviceInFlight))
        , PDiskBufferSize(pDiskBufferSize)
        , FlightControl(DeviceInFlight, useBytesFlightControl, 2ull * PDiskBufferSize)
        , LastWarning(IsPowerOf2(deviceInFlight) ? "" : "Device inflight must be a power of 2")
        , ReadOnly(readOnly)
        , ThreadAffinity(std::move(threadAffinity))
    {
        Y_VERIFY(PDiskBufferSize > 0);
        if (sectorMap) {
            DriveData = TDriveData();
            DriveData->Path = path;
            DriveData->SerialNumber = sectorMap->Serial;
            DriveData->FirmwareRevision = "rev 1.0";
            DriveData->ModelNumber = "SectorMap";
        }
    }

protected:
    void Initialize(std::shared_ptr<TPDiskCtx> pCtx) override {
        PCtx = std::move(pCtx);
        Y_VERIFY(PCtx);
        FlightControl.Initialize(PCtx->PDiskLogPrefix);

        TString errStr = TDeviceMode::Validate(Flags);
        Y_ENSURE(!errStr, PCtx->PDiskLogPrefix << " Error in device flags: " << errStr);

        Y_VERIFY_S(PCtx->ActorSystem->AppData<TAppData>(), PCtx->PDiskLogPrefix);
        Y_VERIFY_S(PCtx->ActorSystem->AppData<TAppData>()->IoContextFactory, PCtx->PDiskLogPrefix);
        auto *factory = PCtx->ActorSystem->AppData<TAppData>()->IoContextFactory;
        IoContext = factory->CreateAsyncIoContext(Path, PCtx->PDiskId, Flags, SectorMap);
        if (Flags & TDeviceMode::UseSpdk) {
            SpdkState = factory->CreateSpdkState();
        }

        while (true) {
            EIoResult ret = IoContext->Setup(MaxEvents, Flags & TDeviceMode::LockFile);
            if (ret == EIoResult::Ok) {
                IsFileOpened = true;
                break;
            } else if (ret == EIoResult::FileOpenError || ret == EIoResult::FileLockError) {
                IsFileOpened = false;
                if (ret == EIoResult::FileOpenError) {
                    LastWarning = "got EIoResult::FileOpenError from IoContext->Setup";
                } else if (ret == EIoResult::FileLockError) {
                    LastWarning = "got EIoResult::FileLockError from IoContext->Setup";
                }
                break;
            } else if (ret == EIoResult::TryAgain) {
                continue;
            } else {
                Y_FAIL_S(IoContext->GetPDiskInfo() << " Error initing IoContext: " << ret);
            }
        }

        IoContext->InitializeMonitoring(Mon);
        //IoContext->InitializeMonitoring(Mon.DeviceOperationPoolTotalAllocations, Mon.DeviceOperationPoolFreeObjectsMin);
        if (!LastWarning.empty() && PCtx->ActorSystem) {
            YDB_LOG_P_LOG(PRI_WARN, LastWarning,
                {"marker", "BPD01"});
        }
        if (IsFileOpened) {
            IoContext->SetActorSystem(PCtx->ActorSystem);
            CompletionThreads = MakeHolder<TCompletionThreads>(*this, CompletionThreadsCount, MaxQueuedCompletionActions);
            TrimThread = MakeHolder<TTrimThread>(*this);
            SharedCallback = MakeHolder<TSharedCallback>(*this);
            if (Flags & TDeviceMode::UseSpdk) {
                SpdkSubmitGetThread = MakeHolder<TSubmitGetThread>(*this);
                SpdkState->LaunchThread(TSubmitGetThread::ThreadProcSpdk, SpdkSubmitGetThread.Get());
            } else {
                if (Flags & TDeviceMode::UseSubmitGetThread) {
                    SubmitThread = MakeHolder<TSubmitGetThread>(*this);
                    SubmitThread->Start();
                } else {
                    SubmitThread = MakeHolder<TSubmitThread>(*this);
                    SubmitThread->Start();
                    GetEventsThread = MakeHolder<TGetThread>(*this);
                    GetEventsThread->Start();
                }
            }
            TrimThread->Start();
            IsInitialized = true;
        }
    }

    bool IsGood() override {
        return IsFileOpened && IsInitialized;
    }

    int GetLastErrno() override {
        return IoContext->GetLastErrno();
    }

    TString DebugInfo() override {
        TStringStream str;
        str << " Path# " << Path.Quote();
        str << " IsFileOpened# " << IsFileOpened;
        str << " IsInitialized# " << IsInitialized;
        str << " LastWarning# " << LastWarning.Quote();
        str << " LastErrno# " << IoContext->GetLastErrno();
        return str.Str();
    }

    void IncrementMonInFlight(IAsyncIoOperation::EType type, ui32 size) {
        switch (type) {
            case IAsyncIoOperation::EType::PWrite:
                (*Mon.DeviceInFlightBytesWrite) += size;
                Mon.DeviceInFlightWrites->Inc();
                Mon.MaxDeviceInFlightWrites.Collect(*Mon.DeviceInFlightWrites);
                break;
            case IAsyncIoOperation::EType::PRead:
                (*Mon.DeviceInFlightBytesRead) += size;
                Mon.DeviceInFlightReads->Inc();
                Mon.MaxDeviceInFlightReads.Collect(*Mon.DeviceInFlightReads);
                break;
            default:
                break;
        }
        Mon.DeviceTakeoffs->Inc();
    }

    void DecrementMonInFlight(IAsyncIoOperation::EType type, ui32 size) {
        switch (type) {
            case IAsyncIoOperation::EType::PWrite:
                (*Mon.DeviceInFlightBytesWrite) -= size;
                Mon.DeviceInFlightWrites->Dec();
                (*Mon.DeviceBytesWritten) += size;
                Mon.DeviceWrites->Inc();
                Mon.DeviceWritesSizes.Increment(size);
                break;
            case IAsyncIoOperation::EType::PRead:
                (*Mon.DeviceInFlightBytesRead) -= size;
                Mon.DeviceInFlightReads->Dec();
                (*Mon.DeviceBytesRead) += size;
                Mon.DeviceReads->Inc();
                break;
            default:
                break;
        }
        Mon.DeviceLandings->Inc();
    }

    void FreeOperation(IAsyncIoOperation *op) {
        TCompletionAction *action = static_cast<TCompletionAction*>(op->GetCookie());

        if (action->FlushAction) {
            action->FlushAction->Release(PCtx->ActorSystem);
        }
        action->Release(PCtx->ActorSystem);
        {
            TGuard<TMutex> guard(TrashMutex);
            Trash.push_back(op);
        }
    }

    void Submit(IAsyncIoOperation *op) {
        if (QuitCounter.IsBlocked()) {
            FreeOperation(op);
            return;
        }

        const ui64 size = op->GetSize();
        const ui64 type = static_cast<ui64>(op->GetType());
        LWPROBE(PDiskDeviceOperationSizeAndType, GetPDiskId(), size, type);

        if (Flags & TDeviceMode::UseSpdk) {
            SpdkSubmitGetThread->Schedule(op);
        } else {
            SubmitThread->Schedule(op);
        }
    }

    void PreadSync(void *data, ui32 size, ui64 offset, TReqId reqId, NWilson::TTraceId *traceId) override {
        TSignalEvent doneEvent;
        PreadAsync(data, size, offset, new TCompletionSignal(&doneEvent), reqId, traceId);
        doneEvent.WaitI();
    }

    void PwriteSync(const void *data, ui64 size, ui64 offset, TReqId reqId, NWilson::TTraceId *traceId) override {
        TSignalEvent doneEvent;
        PwriteAsync(data, size, offset, new TCompletionSignal(&doneEvent), reqId, traceId);
        doneEvent.WaitI();
    }

    void TrimSync(ui64 size, ui64 offset) override {
        Y_VERIFY_S(!ReadOnly, PCtx->PDiskLogPrefix);
        IAsyncIoOperation* op = IoContext->CreateAsyncIoOperation(nullptr, {}, nullptr);
        IoContext->PreparePTrim(op, size, offset);
        IsTrimEnabled = IoContext->DoTrim(op);
        IoContext->DestroyAsyncIoOperation(op);
    }

    void PreadAsync(void *data, ui32 size, ui64 offset, TCompletionAction *completionAction, TReqId reqId,
            NWilson::TTraceId *traceId) override {
        Y_VERIFY_S(completionAction, PCtx->PDiskLogPrefix);
        if (!IsInitialized) {
            completionAction->Release(PCtx->ActorSystem);
            return;
        }
        if (data && size) {
            Y_VERIFY_S(intptr_t(data) % 512 == 0, PCtx->PDiskLogPrefix);
            REQUEST_VALGRIND_CHECK_MEM_IS_ADDRESSABLE(data, size);
        }

        IAsyncIoOperation* op = IoContext->CreateAsyncIoOperation(completionAction, reqId, traceId);
        IoContext->PreparePRead(op, data, size, offset);
        Submit(op);
    }

    void PwriteAsync(const void *data, ui64 size, ui64 offset, TCompletionAction *completionAction, TReqId reqId,
            NWilson::TTraceId *traceId) override {
        Y_VERIFY_S(completionAction, PCtx->PDiskLogPrefix);
        Y_VERIFY_S(!ReadOnly, PCtx->PDiskLogPrefix);
        if (!IsInitialized) {
            completionAction->Release(PCtx->ActorSystem);
            return;
        }
        if (data && size) {
            Y_VERIFY_S(intptr_t(data) % 512 == 0, PCtx->PDiskLogPrefix);
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(data, size);
        }

        IAsyncIoOperation* op = IoContext->CreateAsyncIoOperation(completionAction, reqId, traceId);
        IoContext->PreparePWrite(op, const_cast<void*>(data), size, offset);
        Submit(op);
    }

    void FlushAsync(TCompletionAction *completionAction, TReqId reqId) override {
        Y_VERIFY_S(completionAction, PCtx->PDiskLogPrefix);
        Y_VERIFY_S(!ReadOnly, PCtx->PDiskLogPrefix);
        if (!IsInitialized) {
            completionAction->Release(PCtx->ActorSystem);
            return;
        }

        IAsyncIoOperation* op = IoContext->CreateAsyncIoOperation(completionAction, reqId, nullptr);
        IoContext->PreparePRead(op, nullptr, 0, 0);
        Submit(op);
    }

    void NoopAsync(TCompletionAction *completionAction, TReqId /*reqId*/) override {
        Y_VERIFY_S(completionAction, PCtx->PDiskLogPrefix);
        if (!IsInitialized) {
            completionAction->Release(PCtx->ActorSystem);
            return;
        }
        if (QuitCounter.IsBlocked()) {
            completionAction->Release(PCtx->ActorSystem);
            return;
        }

        completionAction->SetResult(EIoResult::Ok);
        CompletionThreads->Schedule(completionAction);
    }

    void NoopAsyncHackForLogReader(TCompletionAction *completionAction, TReqId /*reqId*/) override {
        Y_VERIFY_S(completionAction, PCtx->PDiskLogPrefix);
        if (!IsInitialized) {
            completionAction->Release(PCtx->ActorSystem);
            return;
        }
        if (QuitCounter.IsBlocked()) {
            completionAction->Release(PCtx->ActorSystem);
            return;
        }

        completionAction->SetResult(EIoResult::Ok);
        CompletionThreads->ScheduleHackForLogReader(completionAction);
    }

    void TrimAsync(ui64 size, ui64 offset, TCompletionAction *completionAction, TReqId reqId) override {
        Y_VERIFY_S(completionAction, PCtx->PDiskLogPrefix);
        if (!IsInitialized || QuitCounter.IsBlocked()) {
            completionAction->Release(PCtx ? PCtx->ActorSystem : nullptr);
            return;
        }

        IAsyncIoOperation* op = IoContext->CreateAsyncIoOperation(completionAction, reqId, nullptr);
        IoContext->PreparePTrim(op, size, offset);
        TrimThread->Schedule(op);
    }

    bool GetIsTrimEnabled() override {
        return IsTrimEnabled;
    }

    TDriveData GetDriveData() override {
        if (!DriveData) {
            TStringStream details;
            if (DriveData = ::NKikimr::NPDisk::GetDriveData(Path, &details)) {
                YDB_LOG_P_LOG(PRI_NOTICE, "Gathered DriveData",
                    {"marker", "BPD01"},
                    {"data", DriveData->ToString(false)},
                    {"details", details.Str()});
            } else {
                YDB_LOG_P_LOG(PRI_WARN, "Error on gathering DriveData",
                    {"marker", "BPD01"},
                    {"details", details.Str()});
            }
        }
        return DriveData.value_or(TDriveData());
    }

    void SetWriteCache(bool isEnable) override {
        if (TFileHandle *handle = IoContext->GetFileHandle()) {
            TStringStream details;
            EWriteCacheResult res = NKikimr::NPDisk::SetWriteCache(*handle, Path, isEnable, &details);
            if (res != WriteCacheResultOk) {
                YDB_LOG_P_LOG(PRI_WARN, "Error on setting write cache",
                    {"marker", "BPD01"},
                    {"details", details.Str()});
            }
        }
    }

    ui32 GetPDiskId() override {
        return PCtx->PDiskId;
    }

    TFileHandle DuplicateFd() override {
        TFileHandle *handle = IoContext->GetFileHandle();
        if (!handle) {
            return {};
        }
        return TFileHandle(handle->Duplicate());
    }

    virtual ~TRealBlockDevice() {
        Stop();
        while (Trash.size() > 0) {
            IAsyncIoOperation *op = Trash.front();
            Trash.pop_front();
            IoContext->DestroyAsyncIoOperation(op);
        }
    }

    void BecomeErrorState(const TString& info) {
        // Block only B flag so device will not be working but when Stop() will be called AFlag will be toggled
        QuitCounter.BlockB();
        TString fullInfo = TStringBuilder() << IoContext->GetPDiskInfo() << info;
        if (PCtx) {
            PCtx->ActorSystem->Send(PCtx->PDiskActor, NActors::NewEvent<TEvDeviceError>(fullInfo));
        } else {
            Y_FAIL_S(fullInfo);
        }
    }

    void Stop() override {
        TAtomicBlockCounter::TResult res;
        QuitCounter.BlockA(res);
        if (res.PrevA ^ res.A) { // res.ToggledA()
            if (IsInitialized) {
                Y_VERIFY_S(TrimThread, PCtx->PDiskLogPrefix);
                Y_VERIFY_S(CompletionThreads, PCtx->PDiskLogPrefix);
                TrimThread->Schedule(nullptr); // Stop the Trim thread
                if (Flags & TDeviceMode::UseSpdk) {
                    Y_VERIFY_S(SpdkSubmitGetThread, PCtx->PDiskLogPrefix);
                    SpdkSubmitGetThread->Schedule(nullptr); // Stop the SpdkSubmitGetEvents thread
                    SpdkState->WaitAllThreads();
                } else {
                    Y_VERIFY_S(SubmitThread, PCtx->PDiskLogPrefix);
                    SubmitThread->Schedule(nullptr); // Stop the SubminEvents thread
                    SubmitThread->Join();

                    if (!(Flags & TDeviceMode::UseSubmitGetThread)) {
                        Y_VERIFY_S(GetEventsThread, PCtx->PDiskLogPrefix);
                        GetEventsThread->Join();
                    }
                }
                SharedCallback->Destroy();
                TrimThread->Join();
                CompletionThreads->Join();
                IsInitialized = false;
            } else {
                Y_VERIFY_S(SubmitThread.Get() == nullptr, PCtx->PDiskLogPrefix);
                Y_VERIFY_S(GetEventsThread.Get() == nullptr, PCtx->PDiskLogPrefix);
                Y_VERIFY_S(TrimThread.Get() == nullptr, PCtx->PDiskLogPrefix);
                Y_VERIFY_S(CompletionThreads.Get() == nullptr, PCtx->PDiskLogPrefix);
            }
            if (IsFileOpened) {
                EIoResult ret = IoContext->Destroy();
                if (ret != EIoResult::Ok) {
                    BecomeErrorState(TStringBuilder() << " Error in IoContext desctruction, reason# " << ret);
                }
                IsFileOpened = false;
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TCachedBlockDevice
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
class TCachedBlockDevice : public TRealBlockDevice {

    class TCachedReadCompletion : public TCompletionAction {
        TCachedBlockDevice &CachedBlockDevice;
        void *Data;
        ui32 Size;
        ui64 Offset;
        TReqId ReqId;

    public:
        TCachedReadCompletion(TCachedBlockDevice &cachedBlockDevice, void *data, ui32 size, ui64 offset, TReqId reqId)
            : CachedBlockDevice(cachedBlockDevice)
            , Data(data)
            , Size(size)
            , Offset(offset)
            , ReqId(reqId)
        {}

        ui64 GetOffset() {
            return Offset;
        }

        ui32 GetSize() {
            return Size;
        }

        void* GetData() {
            return Data;
        }

        TVector<ui64>& GetBadOffsets() {
            return BadOffsets;
        }

        void Exec(TActorSystem *actorSystem) override {
            if (actorSystem) {
                YDB_LOG_DEBUG_CTX(*actorSystem, "Exec TCachedReadCompletion",
                    {"marker", "BPD01"},
                    {"reqId", ReqId},
                    {"offset", Offset});
            }
            CachedBlockDevice.ExecRead(this, actorSystem);
        }

        void Release(TActorSystem *actorSystem) override {
            if (actorSystem) {
                YDB_LOG_DEBUG_CTX(*actorSystem, "Release TCachedReadCompletion",
                    {"marker", "BPD01"},
                    {"reqId", ReqId},
                    {"offset", Offset});
            }
            CachedBlockDevice.ReleaseRead(this, actorSystem);
        }
    };

    struct TRead {
        void *Data;
        ui32 Size;
        ui64 Offset;
        TCompletionAction *CompletionAction;
        TReqId ReqId;
        NWilson::TTraceId *TraceId;

        TRead(void *data, ui32 size, ui64 offset, TCompletionAction *completionAction, TReqId reqId,
                NWilson::TTraceId *traceId)
            : Data(data)
            , Size(size)
            , Offset(offset)
            , CompletionAction(completionAction)
            , ReqId(reqId)
            , TraceId(traceId)
        {
        }
    };

    static constexpr ui64 MaxCount = 500ull;
    static constexpr ui64 MaxReadsInFly = 2;

    TMutex CacheMutex;
    TLogCache Cache; // cache records MUST NOT cross chunk boundaries
    TMultiMap<ui64, TRead> ReadsForOffset;
    TMap<ui64, std::shared_ptr<TCachedReadCompletion>> CurrentReads;
    ui64 ReadsInFly;
    TPDisk * const PDisk;

    void UpdateReads() {
        auto nextIt = ReadsForOffset.begin();
        for (auto it = ReadsForOffset.begin(); it != ReadsForOffset.end(); it = nextIt) {
            nextIt++;
            TRead &read = it->second;
            const TLogCache::TCacheRecord* cached = Cache.Find(read.Offset);
            if (cached) {
                if (read.Size <= cached->Data.Size()) {
                    memcpy(read.Data, cached->Data.GetData(), read.Size);
                    Mon.DeviceReadCacheHits->Inc();
                    Y_VERIFY_S(read.CompletionAction, PCtx->PDiskLogPrefix);
                    for (size_t i = 0; i < cached->BadOffsets.size(); ++i) {
                        read.CompletionAction->RegisterBadOffset(cached->BadOffsets[i]);
                    }
                    NoopAsyncHackForLogReader(read.CompletionAction, read.ReqId);
                    ReadsForOffset.erase(it);
                }
            }
        }
        if (ReadsInFly >= MaxReadsInFly) {
            return;
        }

        for (auto it = ReadsForOffset.begin(); it != ReadsForOffset.end(); it++) {
            TRead &read = it->second;
            auto currentIt = CurrentReads.find(read.Offset);
            if (currentIt == CurrentReads.end()) {
                auto ptr = std::make_shared<TCachedReadCompletion>(*this, read.Data, read.Size, read.Offset, read.ReqId);
                CurrentReads[read.Offset] = ptr;
                PCtx->ActorSystem->Send(PCtx->PDiskActor, NActors::NewEvent<TEvReadLogContinue>(read.Data, read.Size, read.Offset, ptr, read.ReqId));
                ReadsInFly++;
                if (ReadsInFly >= MaxReadsInFly) {
                    return;
                }
            }
        }
    }

public:
    TCachedBlockDevice(const TString &path, TPDiskMon &mon, ui64 reorderingCycles,
            ui64 seekCostNs, ui64 deviceInFlight, TDeviceMode::TFlags flags, ui32 maxQueuedCompletionActions,
            ui32 completionThreadsCount, TIntrusivePtr<TSectorMap> sectorMap, ui64 pDiskBufferSize,
            TPDisk * const pdisk, bool readOnly, bool useBytesFlightControl,
            std::optional<TCpuMask> threadAffinity = std::nullopt)
        : TRealBlockDevice(path, mon, reorderingCycles, seekCostNs, deviceInFlight, flags,
                maxQueuedCompletionActions, completionThreadsCount, sectorMap, pDiskBufferSize, readOnly,
                useBytesFlightControl,
                std::move(threadAffinity))
        , ReadsInFly(0)
        , PDisk(pdisk)
    {}

    void ExecRead(TCachedReadCompletion *completion, TActorSystem *) {
        Y_ASSERT(PDisk);
        TStackVec<TCompletionAction*, 32> pendingActions;
        {
            TGuard<TMutex> guard(CacheMutex);
            ui64 offset = completion->GetOffset();
            auto currentReadIt = CurrentReads.find(offset);
            Y_VERIFY_S(currentReadIt != CurrentReads.end(), PCtx->PDiskLogPrefix);
            auto range = ReadsForOffset.equal_range(offset);

            ui64 chunkIdx = offset / PDisk->Format.ChunkSize;
            Y_VERIFY_S(chunkIdx < PDisk->ChunkState.size(), PCtx->PDiskLogPrefix);
            if (TChunkState::DATA_COMMITTED == PDisk->ChunkState[chunkIdx].CommitState) {
                if ((offset % PDisk->Format.ChunkSize) + completion->GetSize() > PDisk->Format.ChunkSize) {
                    // TODO: split buffer if crossing chunk boundary instead of completely discarding it
                    YDB_LOG_P_LOG(PRI_INFO, "Skip caching log read due to chunk boundary crossing",
                        {"marker", "BPD01"});
                } else {
                    if (Cache.Size() >= MaxCount) {
                        Cache.Pop();
                    }
                    const char* dataPtr = static_cast<const char*>(completion->GetData());
                    Cache.Insert(
                        TLogCache::TCacheRecord(
                            completion->GetOffset(),
                            TRcBuf(TString(dataPtr, dataPtr + completion->GetSize())),
                            completion->GetBadOffsets()));
                }
            }

            auto nextIt = range.first;
            for (auto it = range.first; it != range.second; it = nextIt) {
                nextIt++;
                TRead &read = it->second;
                if (read.Size <= completion->GetSize()) {
                    if (read.Data != completion->GetData()) {
                        memcpy(read.Data, completion->GetData(), read.Size);
                        Mon.DeviceReadCacheHits->Inc();
                    } else {
                        Mon.DeviceReadCacheMisses->Inc();
                    }
                    Y_VERIFY_S(read.CompletionAction, PCtx->PDiskLogPrefix);
                    for (ui64 badOffset : completion->GetBadOffsets()) {
                        read.CompletionAction->RegisterBadOffset(badOffset);
                    }
                    pendingActions.push_back(read.CompletionAction);
                    ReadsForOffset.erase(it);
                }
            }
            CurrentReads.erase(currentReadIt);
            ReadsInFly--;
            UpdateReads();
        }

        for (size_t i = 0; i < pendingActions.size(); ++i) {
            pendingActions[i]->Exec(PCtx->ActorSystem);
        }

        {
            TGuard<TMutex> guard(CacheMutex);
            if (ReadsInFly == 0) {
                ClearCache();
            }
        }
    }

    void ReleaseRead(TCachedReadCompletion *completion, TActorSystem *) {
        TGuard<TMutex> guard(CacheMutex);

        if (!completion->CanHandleResult()) {
            // If error, notify all underlying reads of that error.
            // Notice that reads' CompletionActions are not released here.
            // This should happen on device stop.
            ui64 offset = completion->GetOffset();
            auto range = ReadsForOffset.equal_range(offset);

            for (auto it = range.first; it != range.second; ++it) {
                TRead &read = it->second;

                Y_VERIFY_S(read.CompletionAction, PCtx->PDiskLogPrefix);

                read.CompletionAction->SetResult(completion->Result);
                read.CompletionAction->SetErrorReason(completion->ErrorReason);
            }
        }

        auto it = CurrentReads.find(completion->GetOffset());
        Y_VERIFY_S(it != CurrentReads.end(), PCtx->PDiskLogPrefix);
        CurrentReads.erase(it);
        ReadsInFly--;
    }

    virtual ~TCachedBlockDevice() {
        Stop();
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // cache related methods implementation
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    // Can be called from completion Exec
    virtual void CachedPreadAsync(void *data, ui32 size, ui64 offset, TCompletionAction *completionAction,
            TReqId reqId, NWilson::TTraceId *traceId) override {
        TGuard<TMutex> guard(CacheMutex);
        ReadsForOffset.emplace(offset, TRead(data, size, offset, completionAction, reqId, traceId));
        UpdateReads();
    }

    virtual void ClearCache() override {
        TGuard<TMutex> guard(CacheMutex);
        Cache.Clear();
    }

    virtual void EraseCacheRange(ui64 begin, ui64 end) override {
        TGuard<TMutex> guard(CacheMutex);
        Cache.EraseRange(begin, end);
    }

    void Stop() override {
        TRealBlockDevice::Stop();
        CurrentReads.clear();
        for (auto it = ReadsForOffset.begin(); it != ReadsForOffset.end(); ++it) {
            if (it->second.CompletionAction) {
                it->second.CompletionAction->Release(PCtx->ActorSystem);
            }
        }
        ReadsForOffset.clear();
    }
};

IBlockDevice* CreateRealBlockDevice(const TString &path, TPDiskMon &mon, ui64 reorderingCycles,
        ui64 seekCostNs, ui64 deviceInFlight, TDeviceMode::TFlags flags, ui32 maxQueuedCompletionActions,
        ui32 completionThreadsCount, TIntrusivePtr<TSectorMap> sectorMap, ui64 pDiskBufferSize,
        TPDisk * const pdisk, bool readOnly, bool useBytesFlightControl,
        std::optional<TCpuMask> threadAffinity) {
    return new TCachedBlockDevice(path, mon, reorderingCycles, seekCostNs, deviceInFlight, flags,
            maxQueuedCompletionActions, completionThreadsCount, sectorMap, pDiskBufferSize, pdisk, readOnly,
            useBytesFlightControl,
            std::move(threadAffinity));
}

IBlockDevice* CreateRealBlockDeviceWithDefaults(const TString &path, TPDiskMon &mon, TDeviceMode::TFlags flags,
        TIntrusivePtr<TSectorMap> sectorMap, TActorSystem *actorSystem,
        TPDisk * const pdisk, bool readOnly, bool useBytesFlightControl,
        std::optional<TCpuMask> threadAffinity) {
    THolder<IBlockDevice> device(CreateRealBlockDevice(path, mon, 0, 0, 4, flags, 8, 1, sectorMap, 512ull << 10,
            pdisk, readOnly, useBytesFlightControl, std::move(threadAffinity)));
    device->Initialize(std::make_shared<TPDiskCtx>(actorSystem));
    return device.Release();
}

} // NPDisk
} // NKikimr
