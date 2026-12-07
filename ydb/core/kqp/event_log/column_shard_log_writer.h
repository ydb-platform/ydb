#pragma once

#include "base_event_log_writer.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type_fwd.h>

#include <optional>

namespace NKikimr::NKqp {

namespace NEventLog {

class TRetryWriteBatchActor;

class TBaseColumnShardLogWriter : public TBaseEventLogWriter {
    friend class TRetryWriteBatchActor;

public:
    static TStringBuf GetSinkDestinationName() {
        return "local-db";
    }

    struct TDatabaseSettings {
        TString DatabasePath;
        TString StoreName;
        TString TableName;
        ui32 StoreShardsCount = 5;
        ui32 TableShardsCount = 5;
        TDuration FlushTimeout;
        std::optional<ui32> FlushBatchSize;

        ui32 MaxBatchSize = 1000000;
        ui8 MaxWriteAttempts = 10;
        ui8 MaxActiveWrites = 10;
        TDuration TryCreateTimeout;
        TDuration WriteRetryTimeout = TDuration::Seconds(1);
    };

    TBaseColumnShardLogWriter(
        TDatabaseSettings settings,
        TVector<std::shared_ptr<TEventLogColumn>>&& columns,
        TFilterFunction filter);

    const TDatabaseSettings& GetDatabaseSettings() const {
        return Settings;
    }

    void Write(const NActors::NStructuredLog::TLogMessage&) override;

protected:
    TString GetCreateStoreQuery();
    TString GetCreateTableQuery();

    TString GetStorePath() const;
    TString GetTablePath() const;

    void CreateSession();
    void CloseSession(const TString& sessionId);
    void ExecuteSchemeQuery(const TString& sessionId, const TString& query, std::function<void()> handle);
    void CreateStorage(const TString& sessionId);
    void CreateTable(const TString& sessionId);
    void CreateOrUpdateStorage() override;
    void SetTryCreateAgainState();
    void SetCreateErrorState();

    void WriteBatch(std::shared_ptr<arrow::RecordBatch> batch) override;

    // Write batch queue
    struct TWriteBatch {
        std::shared_ptr<arrow::RecordBatch> Data;
        ui16 AttemptNum {0};
    };
    std::atomic<unsigned> ActiveWriteCount{0};
    void ProcessWriteBatch(const TWriteBatch& batch);

    static TDatabaseSettings ValidateSettings(TDatabaseSettings settings);

    const TDatabaseSettings Settings;
private:
    struct TValidatedSettingsTag {};

    TBaseColumnShardLogWriter(
        TDatabaseSettings settings,
        TVector<std::shared_ptr<TEventLogColumn>>&& columns,
        TFilterFunction filter,
        TValidatedSettingsTag);
};

template <typename TLogClass>
class TColumnShardLogWriter : public TBaseColumnShardLogWriter {
public:
    TColumnShardLogWriter(TDatabaseSettings settings) :
        TBaseColumnShardLogWriter(settings, std::move(TLogClass::GetColumns()), std::move(TLogClass::CreateFilter()))
    {}
};

class TRetryWriteBatchActor : public NActors::TActorBootstrapped<TRetryWriteBatchActor> {
public:
    TRetryWriteBatchActor(
        std::shared_ptr<TBaseColumnShardLogWriter> writer,
        TDuration retryTimeout,
        TBaseColumnShardLogWriter::TWriteBatch writeBatch);

    void Bootstrap();

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NActors::TEvents::TEvWakeup, HandleWakeup);
        }
    }

private:
    void HandleWakeup(NActors::TEvents::TEvWakeup::TPtr&, const NActors::TActorContext&);
    void RetryWrite();

    const std::shared_ptr<TBaseColumnShardLogWriter> Writer;
    const TDuration RetryTimeout;
    const TBaseColumnShardLogWriter::TWriteBatch WriteBatch;
};

} // namespace NEventLog
} // namespace NKikimr::NKqp
