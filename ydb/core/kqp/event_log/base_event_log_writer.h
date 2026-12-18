#pragma once

#include "log_column.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/struct_log/log_sink.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type_fwd.h>

#include <util/datetime/base.h>

#include <functional>
#include <memory>
#include <mutex>

namespace NKikimr::NKqp::NEventLog {

class TBaseEventLogWriter : public NActors::NStructuredLog::ILogSink,
    public std::enable_shared_from_this<TBaseEventLogWriter>   {
public:
    using TFilterFunction = std::function<bool(const NActors::NStructuredLog::TLogMessage&)>;
    using TMessageTextFunction = std::function<TString(const NActors::NStructuredLog::TLogMessage&)>;

    TBaseEventLogWriter(TVector<std::shared_ptr<TEventLogColumn>>&& columns,
        ui32 maxBatchSize,
        const TDuration& flushInterval,
        TFilterFunction filter,
        TMessageTextFunction messageTextWriter = {});

    const TVector<std::shared_ptr<TEventLogColumn>>& GetColumns() const {
        return Columns;
    }

    void Write(const NActors::NStructuredLog::TLogMessage&) override;

    void Stop() override {
        State.store(TState(TStateKind::Stop));

        std::lock_guard<std::recursive_mutex> guard(BatchMutex);
        if (CurrentBatchSize != 0 || DropRecordCount.load() !=0 ) {
            DropRecordCount += CurrentBatchSize;
            YDB_LOG_ERROR_COMP(KQP_COLUMNSHARD_LOG, "Event writer stoped and drop pending records",
                {"count", DropRecordCount.load()});
        }
    }

    virtual void Flush();

    unsigned GetCurrentBatchSize() const {
        std::lock_guard<std::recursive_mutex> guard(BatchMutex);
        return CurrentBatchSize;
    }

    enum class TStateKind : std::uint8_t {
        Started = 1,
        StorageCreating = 2,
        StorageCreateError = 3,
        StorageStructureChanged = 4,
        Working = 5,
        Stop = 6,
    };

    TStateKind GetStateKind() const {
        return State.load().Kind;
    }

    virtual bool IsAlive() const {
        return GetStateKind() != TStateKind::Stop;
    };

private:
    static inline char HexDigit(unsigned char value) {
        return static_cast<char>(value < 10 ? '0' + value : 'a' + value - 10);
    }

    static TString ConvertToUTF8(const TString& value);

protected:
    virtual void CreateOrUpdateStorage() = 0;
    virtual void WriteBatch(std::shared_ptr<arrow::RecordBatch> batch) = 0;

    std::shared_ptr<arrow::RecordBatch> CreateCurrentBatch();

    void ResetColumns();

    const TVector<std::shared_ptr<TEventLogColumn>> Columns;
    const ui32 MaxBatchSize;
    const TDuration FlushInterval;
    TFilterFunction Filter;
    TMessageTextFunction MessageTextWriter;
    std::shared_ptr<TDBLogMessageErrorColumn> ErrorColumn;
    std::optional<std::size_t> ErrorColumnIndex;

    struct TState {
        TStateKind Kind {TStateKind::Started};
        std::uint8_t CreateAttemptCount{5};

        TState() = default;
        TState(TStateKind kind): Kind(kind) {};
    };
    std::atomic<TState> State {TState(TStateKind::Started)};
    unsigned CurrentBatchSize {0};
    bool CheckFlushActorCreate {true};
    mutable std::recursive_mutex BatchMutex;

    std::atomic<ui64> DropRecordCount{0};
};

class TBaseEventLogAutoFlushActor : public NActors::TActorBootstrapped<TBaseEventLogAutoFlushActor> {
public:
    TBaseEventLogAutoFlushActor(std::shared_ptr<TBaseEventLogWriter> writer, TDuration flushInterval, bool once = false);

    void Bootstrap();

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NActors::TEvents::TEvWakeup, HandleWakeup);
        }
    }

private:
    void HandleWakeup(NActors::TEvents::TEvWakeup::TPtr& ev, const NActors::TActorContext& ctx);
    void ScheduleNextFlush();

    const std::shared_ptr<TBaseEventLogWriter> Writer;
    const TDuration FlushInterval;
    const bool Once;
};

} // namespace NKikimr::NKqp::NEventLog
