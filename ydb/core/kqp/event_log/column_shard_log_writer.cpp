#include "column_shard_log_writer.h"

#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>

#include <ydb/public/api/protos/ydb_table.pb.h>

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/wrappers/fake_storage.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>

#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT KQP_COLUMNSHARD_LOG

namespace NKikimr::NKqp::NEventLog {

namespace {

using TEvCreateSessionRequest = NGRpcService::TGrpcRequestOperationCall<
    Ydb::Table::CreateSessionRequest,
    Ydb::Table::CreateSessionResponse>;
using TEvExecuteSchemeQueryRequest = NGRpcService::TGrpcRequestOperationCall<
    Ydb::Table::ExecuteSchemeQueryRequest,
    Ydb::Table::ExecuteSchemeQueryResponse>;
using TEvDescribeTableRequest = NGRpcService::TGrpcRequestOperationCall<
    Ydb::Table::DescribeTableRequest,
    Ydb::Table::DescribeTableResponse>;
using TEvDeleteSessionRequest = NGRpcService::TGrpcRequestOperationCall<
    Ydb::Table::DeleteSessionRequest,
    Ydb::Table::DeleteSessionResponse>;

} // namespace

TBaseColumnShardLogWriter::TDatabaseSettings TBaseColumnShardLogWriter::ValidateSettings(TDatabaseSettings settings) {
    if (!settings.FlushTimeout && settings.FlushBatchSize.has_value() && settings.MaxBatchSize < settings.FlushBatchSize.value()) {
        YDB_LOG_WARN("TBaseColumnShardLogWriter: If flush timeout disabled, then max batch size must great or equal FlushBatchSize",
            {"storeName", settings.StoreName},
            {"tableName", settings.TableName},
            {"flushBatchSize", settings.FlushBatchSize.value()},
            {"maxBatchSize", settings.MaxBatchSize});
        settings.MaxBatchSize = settings.FlushBatchSize.value();
    }
    return settings;
}

TBaseColumnShardLogWriter::TBaseColumnShardLogWriter(
    TDatabaseSettings settings,
    TVector<std::shared_ptr<TEventLogColumn>>&& columns,
    TFilterFunction filter)
    : TBaseColumnShardLogWriter(
        ValidateSettings(std::move(settings)),
        std::move(columns),
        std::move(filter),
        TValidatedSettingsTag{})
{
}

TBaseColumnShardLogWriter::TBaseColumnShardLogWriter(
    TDatabaseSettings settings,
    TVector<std::shared_ptr<TEventLogColumn>>&& columns,
    TFilterFunction filter,
    TValidatedSettingsTag)
    : TBaseEventLogWriter(std::move(columns), settings.MaxBatchSize, settings.FlushTimeout, std::move(filter))
    , Settings(std::move(settings))
{
    if (!Settings.FlushBatchSize.has_value() && !Settings.FlushTimeout) {
        YDB_LOG_ERROR("TBaseColumnShardLogWriter: batching settings are not specified. Each record will be saved separately",
            {"storeName", Settings.StoreName},
            {"tableName", Settings.TableName});
    }
}

void TBaseColumnShardLogWriter::Write(const NActors::NStructuredLog::TLogMessage& message) {
    TBaseEventLogWriter::Write(message);

    if (Settings.FlushBatchSize.has_value() && GetCurrentBatchSize() >= Settings.FlushBatchSize.value()) {
        Flush();
    } else if (!Settings.FlushBatchSize.has_value() && !Settings.FlushTimeout) {
        Flush();
    }
    return;
}

TString TBaseColumnShardLogWriter::GetCreateStoreQuery() {
    TStringBuilder sb;
    sb << " CREATE TABLESTORE IF NOT EXISTS `" << Settings.DatabasePath << "/" << Settings.StoreName << "` (";

    for (const auto& column : Columns) {
        sb << "`" << column->Name << "` " << column->Type;

        if (column->Settings.IsNotNull || column->Settings.IsPK) {
            sb << " NOT NULL";
        }

        if (column->Settings.IsDictionary) {
            sb << " ENCODING(DICT)";
        }
        sb << ", ";
    }
    sb << " PRIMARY KEY(";
    bool first = true;
    for (const auto& column : Columns) {
        if (!column->Settings.IsPK) continue;

        if (!first) {
            sb << ", ";
        } else {
            first = false;
        }
        sb << "`" << column->Name << "`";
    }
    sb << ") ) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = " << Settings.StoreShardsCount << ");";
    return sb;
}

TString TBaseColumnShardLogWriter::GetCreateTableQuery() {

    TStringBuilder sb;

    sb << " CREATE TABLE IF NOT EXISTS `" << Settings.DatabasePath << "/" << Settings.StoreName << "/" << Settings.TableName<< "` (";
    for (const auto& column : Columns) {
        sb << "`" << column->Name << "` " << column->Type;

        if (column->Settings.IsNotNull || column->Settings.IsPK) {
            sb << " NOT NULL";
        }

        if (column->Settings.IsDictionary) {
            sb << " ENCODING(DICT)";
        }
        sb << ", ";
    }
    sb << " PRIMARY KEY(";
    bool first = true;
    for (const auto& column : Columns) {
        if (!column->Settings.IsPK) continue;

        if (!first) {
            sb << ", ";
        } else {
            first = false;
        }
        sb << "`" << column->Name << "`";
    }
    sb << ") ) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = " << Settings.TableShardsCount << ");";
    return sb;
}

TString TBaseColumnShardLogWriter::GetStorePath() const {
    return TStringBuilder() << Settings.DatabasePath << "/" << Settings.StoreName;
}

TString TBaseColumnShardLogWriter::GetTablePath() const {
    return TStringBuilder() << Settings.DatabasePath << "/" << Settings.StoreName << "/" << Settings.TableName;
}

void TBaseColumnShardLogWriter::CreateSession() {
    YDB_LOG_DEBUG("TBaseColumnShardLogWriter: Create session");
    Ydb::Table::CreateSessionRequest request;

    auto pThis = std::dynamic_pointer_cast<TBaseColumnShardLogWriter>(shared_from_this());
    auto future = NRpcService::DoLocalRpc<TEvCreateSessionRequest>(
        std::move(request), Settings.DatabasePath, Nothing(), TActivationContext::ActorSystem(), true);
    future.Subscribe([pThis](const NThreading::TFuture<Ydb::Table::CreateSessionResponse> f) {
        YDB_LOG_DEBUG("TBaseColumnShardLogWriter: Create session response");

        if (pThis->State.load().Kind == TStateKind::Stop) {
            return ;
        }

        const auto response = f.GetValueSync();
        if (response.operation().status() != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Can't create session",
                {"storeName", pThis->Settings.StoreName},
                {"tableName", pThis->Settings.TableName});
            pThis->SetTryCreateAgainState();
            return;
        }

        Ydb::Table::CreateSessionResult result;
        if (!response.operation().result().UnpackTo(&result)) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Can't unpack session description",
                {"storeName", pThis->Settings.StoreName},
                {"tableName", pThis->Settings.TableName});
            pThis->SetTryCreateAgainState();
            return;
        }

        const TString sessionId = result.session_id();
        if (sessionId.empty()) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Received empty session id",
                {"storeName", pThis->Settings.StoreName},
                {"tableName", pThis->Settings.TableName});
            pThis->SetTryCreateAgainState();
            return;
        }

        YDB_LOG_DEBUG("TBaseColumnShardLogWriter: Session is created",
            {"sessionId", sessionId});
        pThis->CreateStorage(sessionId);
    });
}

void TBaseColumnShardLogWriter::CloseSession(const TString& sessionId) {
    if (sessionId.empty()) {
        return;
    }

    YDB_LOG_DEBUG("TBaseColumnShardLogWriter: Close session",
        {"sessionId", sessionId});
    Ydb::Table::DeleteSessionRequest request;
    request.set_session_id(sessionId);

    auto pThis = std::dynamic_pointer_cast<TBaseColumnShardLogWriter>(shared_from_this());
    auto future = NRpcService::DoLocalRpc<TEvDeleteSessionRequest>(
        std::move(request), Settings.DatabasePath, Nothing(), TActivationContext::ActorSystem(), true);
    future.Subscribe([pThis, sessionId](const NThreading::TFuture<Ydb::Table::DeleteSessionResponse> f) {
        if (pThis->State.load().Kind == TStateKind::Stop) {
            return;
        }

        const auto response = f.GetValueSync();
        if (response.operation().status() != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Can't close session",
                {"sessionId", sessionId},
                {"storeName", pThis->Settings.StoreName},
                {"tableName", pThis->Settings.TableName},
                {"issue", response.operation().issues()},
                {"status", response.operation().status()});
            return;
        }

        YDB_LOG_DEBUG("TBaseColumnShardLogWriter: Session is closed",
            {"sessionId", sessionId});
    });
}

void TBaseColumnShardLogWriter::ExecuteSchemeQuery(const TString& sessionId, const TString& query, std::function<void()> handle) {
    Ydb::Table::ExecuteSchemeQueryRequest request;
    request.set_session_id(sessionId);
    request.set_yql_text(query);

    auto pThis = std::dynamic_pointer_cast<TBaseColumnShardLogWriter>(shared_from_this());
    auto future = NRpcService::DoLocalRpc<TEvExecuteSchemeQueryRequest>(
        std::move(request), Settings.DatabasePath, Nothing(), TActivationContext::ActorSystem(), true);
    future.Subscribe([pThis, query, handle, sessionId](const NThreading::TFuture<Ydb::Table::ExecuteSchemeQueryResponse> f) {
        if (pThis->State.load().Kind == TStateKind::Stop) {
            return ;
        }

        const auto response = f.GetValueSync();
        if (response.operation().status() == Ydb::StatusIds::UNAVAILABLE) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Received UNAVAILABLE status, try later",
                {"sessionId", sessionId},
                {"storeName", pThis->Settings.StoreName},
                {"tableName", pThis->Settings.TableName},
                {"query", query},
                {"issue", response.operation().issues()});
            pThis->CloseSession(sessionId);
            pThis->SetTryCreateAgainState();
            return ;
        }

        if (response.operation().status() != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Failed to execute query",
                {"sessionId", sessionId},
                {"storeName", pThis->Settings.StoreName},
                {"tableName", pThis->Settings.TableName},
                {"query", query},
                {"issue", response.operation().issues()},
                {"status", response.operation().status()});
            pThis->CloseSession(sessionId);
            pThis->SetCreateErrorState();
            return;
        }

        YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Success query execution",
            {"sessionId", sessionId},
            {"storeName", pThis->Settings.StoreName},
            {"tableName", pThis->Settings.TableName},
            {"query", query});
        handle();
    });
}

void TBaseColumnShardLogWriter::CreateStorage(const TString& sessionId) {
    YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Try to create storage",
        {"sessionId", sessionId},
        {"storeName", Settings.StoreName},
        {"tableName", Settings.TableName});

    const auto storeQuery = GetCreateStoreQuery();
    auto pThis = std::dynamic_pointer_cast<TBaseColumnShardLogWriter>(shared_from_this());
    ExecuteSchemeQuery(sessionId, storeQuery,
        [pThis, sessionId]() {
            if (pThis->State.load().Kind == TStateKind::Stop) {
                return ;
            }
            pThis->CreateTable(sessionId);
        });
}

void TBaseColumnShardLogWriter::CreateTable(const TString& sessionId) {
    YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Try to create table",
        {"sessionId", sessionId},
        {"storeName", Settings.StoreName},
        {"tableName", Settings.TableName});

    const auto tableQuery = GetCreateTableQuery();
    auto pThis = std::dynamic_pointer_cast<TBaseColumnShardLogWriter>(shared_from_this());
    ExecuteSchemeQuery(sessionId, tableQuery,
        [pThis, sessionId]() {
            if (pThis->State.load().Kind == TStateKind::Stop) {
                return ;
            }

            YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Table created. Start to write log messages",
                {"sessionId", sessionId},
                {"storeName", pThis->Settings.StoreName},
                {"tableName", pThis->Settings.TableName});
            pThis->CloseSession(sessionId);

            auto oldState = pThis->State.load();
            oldState.Kind = TStateKind::StorageCreating;
            if (pThis->State.compare_exchange_strong(oldState, TState{TStateKind::Working})) {
                pThis->Flush();
            }
        });
}

void TBaseColumnShardLogWriter::CreateOrUpdateStorage() {
    YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Check storage and table are exists",
        {"storeName", Settings.StoreName},
        {"tableName", Settings.TableName});
    Ydb::Table::DescribeTableRequest request;
    request.set_path(GetTablePath());

    auto pThis = std::dynamic_pointer_cast<TBaseColumnShardLogWriter>(shared_from_this());
    auto future = NRpcService::DoLocalRpc<TEvDescribeTableRequest>(
        std::move(request), Settings.DatabasePath, Nothing(), TActivationContext::ActorSystem(), true);
    future.Subscribe([pThis](const NThreading::TFuture<Ydb::Table::DescribeTableResponse> f) {
        YDB_LOG_CREATE_CONTEXT(
            {"storeName", pThis->Settings.StoreName},
            {"tableName", pThis->Settings.TableName});
        if (pThis->State.load().Kind == TStateKind::Stop) {
            return ;
        }

        const auto response = f.GetValueSync();
        if (response.operation().status() == Ydb::StatusIds::UNAVAILABLE) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Received UNAVAILABLE status, try later");
            pThis->SetTryCreateAgainState();
            return ;
        }

        if (response.operation().status() != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Storage and table seem to be absent. Try create it",
                {"issues", response.operation().issues()},
                {"status", response.operation().status()});
            pThis->CreateSession();
            return;
        }
        YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Storage and table seem to be existed.");

        Ydb::Table::DescribeTableResult tableDescription;
        if (!response.operation().result().UnpackTo(&tableDescription)) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Can't unpack table description");
            pThis->SetTryCreateAgainState();
            return ;
        }

        if (tableDescription.columns().empty()) {
            YDB_LOG_NOTICE("TBaseColumnShardLogWriter: There are no table columns. Try create it");
            pThis->CreateSession();
        } else {
            YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Check columns");

            std::set<std::string> existedNames;
            for(auto& column: tableDescription.columns()) {
                existedNames.insert(column.name());
            }

            std::set<std::string> requiredNames;
            for(auto& column: pThis->GetColumns()) {
                requiredNames.insert(column->Name);
            }

            if (existedNames != requiredNames) {
                YDB_LOG_ERROR("TBaseColumnShardLogWriter: Table structure is changed");
                pThis->State.store(TState{TStateKind::StorageStructureChanged});
                return;
            }

            auto expected = pThis->State.load();
            expected.Kind = TStateKind::StorageCreating;
            pThis->State.compare_exchange_strong(expected, TState{TStateKind::Working});
            pThis->Flush();
        }
    });
}

void TBaseColumnShardLogWriter::SetTryCreateAgainState() {
    auto state = State.load();
    if (state.Kind == TStateKind::Stop) {
        return ;
    }

    if (state.CreateAttemptCount == 0 || !Settings.TryCreateTimeout) {
        YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Can't create/initialize storage");
        return ;
    }

    state.CreateAttemptCount--;
    state.Kind = TStateKind::Started;
    State.store(state);

    YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Schedule retry create store and table");
    NActors::TActivationContext::Register(
        new TBaseEventLogAutoFlushActor(shared_from_this(), Settings.TryCreateTimeout, true));
}

void TBaseColumnShardLogWriter::SetCreateErrorState() {
    auto oldState = State.load();
    auto newState = oldState;
    if (newState.CreateAttemptCount != 0) {
        newState.CreateAttemptCount--;
        newState.Kind = TStateKind::Started;
    } else {
        YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Can't create/initialize storage");
        newState.Kind = TStateKind::StorageCreateError;
    }
    State.compare_exchange_strong(oldState, newState);
}

void TBaseColumnShardLogWriter::WriteBatch(std::shared_ptr<arrow::RecordBatch> batch)  {
    TWriteBatch writeBatch;
    writeBatch.Data = batch;

    ProcessWriteBatch(writeBatch);
}

void TBaseColumnShardLogWriter::ProcessWriteBatch(const TWriteBatch& writeBatch) {
    unsigned activeCount;
    if (writeBatch.AttemptNum == 0) {
        do {
            activeCount = ActiveWriteCount.load();
            if (activeCount >= Settings.MaxActiveWrites) {
                YDB_LOG_ERROR("TBaseColumnShardLogWriter: Max active writes reached, chunk cancelled",
                    {"maxActiveWriteCount", Settings.MaxActiveWrites});
                return ;
            }
        } while (!ActiveWriteCount.compare_exchange_strong(activeCount, activeCount + 1));
    }

    auto data = NKikimr::NArrow::SerializeBatchNoCompression(writeBatch.Data);
    TString serializedSchema = NKikimr::NArrow::SerializeSchema(*(writeBatch.Data->schema()));

    Ydb::Table::BulkUpsertRequest request;
    request.mutable_arrow_batch_settings()->set_schema(serializedSchema);
    request.set_data(data);
    request.set_table(Sprintf("%s/%s/%s", Settings.DatabasePath.c_str(), Settings.StoreName.c_str(), Settings.TableName.c_str()));

    auto pThis = std::dynamic_pointer_cast<TBaseColumnShardLogWriter>(shared_from_this());
    using TEvBulkUpsertRequest = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::BulkUpsertRequest, Ydb::Table::BulkUpsertResponse>;
    auto future = NRpcService::DoLocalRpc<TEvBulkUpsertRequest>(std::move(request), Settings.DatabasePath, Nothing(), TActivationContext::ActorSystem(), true);
    future.Subscribe([pThis, writeBatch](const NThreading::TFuture<Ydb::Table::BulkUpsertResponse> f) {
        if (pThis->State.load().Kind == TStateKind::Stop) {
            return ;
        }

        auto op = f.GetValueSync().operation();
        if (op.status() != Ydb::StatusIds::SUCCESS) {
            auto newWriteBatch = writeBatch;
            newWriteBatch.AttemptNum++;
            if (newWriteBatch.AttemptNum < pThis->Settings.MaxWriteAttempts) {
                NActors::TActivationContext::Register(new TRetryWriteBatchActor(
                    pThis, pThis->Settings.WriteRetryTimeout, std::move(newWriteBatch)));
            } else {
                YDB_LOG_ERROR("TBaseColumnShardLogWriter: Max write attempts reached, chunk cancelled",
                    {"maxActiveWriteCount", pThis->Settings.MaxWriteAttempts});
                pThis->ActiveWriteCount--;
            }
        } else {
            pThis->ActiveWriteCount--;
        }
    });
}

TRetryWriteBatchActor::TRetryWriteBatchActor(
    std::shared_ptr<TBaseColumnShardLogWriter> writer,
    TDuration retryTimeout,
    TBaseColumnShardLogWriter::TWriteBatch writeBatch)
    : Writer(std::move(writer))
    , RetryTimeout(std::move(retryTimeout))
    , WriteBatch(std::move(writeBatch))
{
}

void TRetryWriteBatchActor::Bootstrap() {
    Become(&TThis::StateWork);
    if (RetryTimeout > TDuration::Zero()) {
        Schedule(RetryTimeout, new NActors::TEvents::TEvWakeup());
    } else {
        RetryWrite();
        PassAway();
    }
}

void TRetryWriteBatchActor::HandleWakeup(NActors::TEvents::TEvWakeup::TPtr&, const NActors::TActorContext&) {
    RetryWrite();
    PassAway();
}

void TRetryWriteBatchActor::RetryWrite() {
    if (Writer && Writer->IsAlive()) {
        Writer->ProcessWriteBatch(WriteBatch);
    }
}

} // namespace NKikimr::NKqp::NEventLog
