#pragma once
#include <ydb/library/signals/owner.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NKikimr::NColumnShard {

class TCSInitialization: public TCommonCountersOwner {
private:
    using TBase = TCommonCountersOwner;

<<<<<<< HEAD
    const NMonitoring::THistogramPtr HistogramTabletInitializationMs;
=======
    const NMonitoring::THistogramPtr HistogramMediatorTimeInitializationDurationMs;
>>>>>>> ea0b19ff42a (CS: initialize mediator time properly (#61110))
    const NMonitoring::THistogramPtr HistogramTxInitDurationMs;
    const NMonitoring::THistogramPtr HistogramTxUpdateSchemaDurationMs;
    const NMonitoring::THistogramPtr HistogramTxInitSchemaDurationMs;
    const NMonitoring::THistogramPtr HistogramActivateExecutorFromActivationDurationMs;
    const NMonitoring::THistogramPtr HistogramSwitchToWorkFromActivationDurationMs;
    const NMonitoring::THistogramPtr HistogramSwitchToWorkFromCreateDurationMs;

public:
    void OnMediatorTimeReady(const TDuration duration) const {
        HistogramMediatorTimeInitializationDurationMs->Collect(duration.MilliSeconds());
    }

    void OnTxInitFinished(const TDuration d) const {
        HistogramTxInitDurationMs->Collect(d.MilliSeconds());
    }

    void OnTxUpdateSchemaFinished(const TDuration d) const {
        HistogramTxUpdateSchemaDurationMs->Collect(d.MilliSeconds());
    }

    void OnTxInitSchemaFinished(const TDuration d) const {
        HistogramTxInitSchemaDurationMs->Collect(d.MilliSeconds());
    }

    void OnActivateExecutor(const TDuration fromCreate) const {
        HistogramActivateExecutorFromActivationDurationMs->Collect(fromCreate.MilliSeconds());
    }

    void OnSwitchToWork(const TDuration fromStart, const TDuration fromCreate) const {
        HistogramSwitchToWorkFromActivationDurationMs->Collect(fromStart.MilliSeconds());
        HistogramSwitchToWorkFromCreateDurationMs->Collect(fromCreate.MilliSeconds());
    }

    TCSInitialization(TCommonCountersOwner& owner)
        : TBase(owner, "stage", "initialization")
<<<<<<< HEAD
        , HistogramTabletInitializationMs(TBase::GetHistogram("TabletInitializationMs", NMonitoring::ExponentialHistogram(15, 2, 32)))
=======
        , HistogramMediatorTimeInitializationDurationMs(
              TBase::GetHistogram("MediatorTimeInitializationDurationMs", NMonitoring::ExponentialHistogram(20, 2, 1)))
>>>>>>> ea0b19ff42a (CS: initialize mediator time properly (#61110))
        , HistogramTxInitDurationMs(TBase::GetHistogram("TxInitDurationMs", NMonitoring::ExponentialHistogram(15, 2, 32)))
        , HistogramTxUpdateSchemaDurationMs(TBase::GetHistogram("TxInitDurationMs", NMonitoring::ExponentialHistogram(15, 2, 32)))
        , HistogramTxInitSchemaDurationMs(TBase::GetHistogram("TxInitSchemaDurationMs", NMonitoring::ExponentialHistogram(15, 2, 32)))
        , HistogramActivateExecutorFromActivationDurationMs(
              TBase::GetHistogram("ActivateExecutorFromActivationDurationMs", NMonitoring::ExponentialHistogram(15, 2, 32)))
        , HistogramSwitchToWorkFromActivationDurationMs(
              TBase::GetHistogram("SwitchToWorkFromActivationDurationMs", NMonitoring::ExponentialHistogram(15, 2, 32)))
        , HistogramSwitchToWorkFromCreateDurationMs(
              TBase::GetHistogram("SwitchToWorkFromCreateDurationMs", NMonitoring::ExponentialHistogram(15, 2, 32)))
    {
    }
};

}   // namespace NKikimr::NColumnShard
