#include "column_shard_log_writer.h"

#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>

#include <ydb/public/api/protos/ydb_query.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <ydb/core/base/appdata.h>

#include <ydb/library/actors/core/log.h>

#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT KQP_COLUMNSHARD_LOG

namespace NKikimr::NKqp::NEventLog {

namespace {

using TEvExecuteQueryRequest = NGRpcService::TGrpcRequestNoOperationCall<
    Ydb::Query::ExecuteQueryRequest,
    Ydb::Query::ExecuteQueryResponsePart>;
using TEvDescribeTableRequest = NGRpcService::TGrpcRequestOperationCall<
    Ydb::Table::DescribeTableRequest,
    Ydb::Table::DescribeTableResponse>;

constexpr ui64 DefaultExecuteQueryStreamBufferBytes = 8 << 20;

template <typename TRpc, typename... TRpcActorArgs>
NRpcService::TStreamReadProcessorPtr<typename TRpc::TResponse> DoLocalRpcStream(
    typename TRpc::TRequest&& proto,
    const TString& database,
    const TMaybe<TString>& token,
    NActors::TActorSystem* actorSystem,
    bool internalCall,
    TRpcActorArgs... args)
{
    using TResponsePart = typename TRpc::TResponse;
    using TCbWrapper = std::function<void(const TResponsePart&)>;
    using TLocalRpcStreamCtx = NRpcService::TStreamReadProcessor<TResponsePart>;

    class TLocalRpcStreamRequest final: public TRpc {
    public:
        TLocalRpcStreamRequest(TLocalRpcStreamCtx* ctx, bool internalCallFlag)
            : TRpc(ctx, [](std::unique_ptr<NGRpcService::IRequestNoOpCtx>, const NGRpcService::IFacilityProvider&) {
            })
            , InternalCall(internalCallFlag)
        {
        }

        bool IsInternalCall() const override {
            return InternalCall;
        }

    private:
        const bool InternalCall;
    };

    auto localRpcCtx = std::make_shared<NRpcService::TLocalRpcCtx<TRpc, TCbWrapper>>(
        std::move(proto), [](const TResponsePart&) {}, database, token, Nothing(), internalCall);
    auto localRpcStreamCtx = MakeIntrusive<TLocalRpcStreamCtx>(std::move(localRpcCtx));
    auto localRpcRequest = std::make_unique<TLocalRpcStreamRequest>(localRpcStreamCtx.Get(), internalCall);
    if (token && !token->empty()) {
        localRpcRequest->SetInternalToken(MakeIntrusive<NACLib::TUserToken>(*token));
    }
    auto actor = TRpc::CreateRpcActor(localRpcRequest.release(), args...);
    actorSystem->Register(
        actor,
        NActors::TMailboxType::HTSwap,
        actorSystem->AppData<TAppData>()->UserPoolId);

    return localRpcStreamCtx;
}

} // namespace

TBaseColumnShardLogWriter::TDatabaseSettings TBaseColumnShardLogWriter::ValidateSettings(TDatabaseSettings settings) {
    if (!settings.FlushTimeout && settings.FlushBatchSize.has_value() && settings.MaxBatchSize < settings.FlushBatchSize.value()) {
        YDB_LOG_WARN("TBaseColumnShardLogWriter: If flush timeout disabled, then max batch size must great or equal FlushBatchSize",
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
    TFilterFunction filter,
    TMessageTextFunction messageTextWriter)
    : TBaseColumnShardLogWriter(
        ValidateSettings(std::move(settings)),
        std::move(columns),
        std::move(filter),
        std::move(messageTextWriter),
        TValidatedSettingsTag{})
{
}

TBaseColumnShardLogWriter::TBaseColumnShardLogWriter(
    TDatabaseSettings settings,
    TVector<std::shared_ptr<TEventLogColumn>>&& columns,
    TFilterFunction filter,
    TMessageTextFunction messageTextWriter,
    TValidatedSettingsTag)
    : TBaseEventLogWriter(
          std::move(columns),
          settings.MaxBatchSize,
          settings.FlushTimeout,
          std::move(filter),
          std::move(messageTextWriter))
    , Settings(ValidateSettings(settings))
{
}

void TBaseColumnShardLogWriter::Write(const NActors::NStructuredLog::TLogMessage& message) {
    TBaseEventLogWriter::Write(message);

    if (Settings.FlushBatchSize.has_value() && GetCurrentBatchSize() >= Settings.FlushBatchSize.value()) {
        Flush();
    } else if (!Settings.FlushBatchSize.has_value() && !Settings.FlushTimeout) {
        Flush();
    }
}

TString TBaseColumnShardLogWriter::GetCreateTableQuery() {

    TStringBuilder sb;

    sb << " CREATE TABLE IF NOT EXISTS `" << GetTablePath() << "` (";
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

TString TBaseColumnShardLogWriter::GetTablePath() const {
    return TStringBuilder() << Settings.DatabasePath << "/" << Settings.TableName;
}

void TBaseColumnShardLogWriter::ExecuteQuery(
    const TString& query,
    std::function<void()> onSuccess)
{
    YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Execute query",
        {"tableName", Settings.TableName},
        {"query", query});

    Ydb::Query::ExecuteQueryRequest request;
    request.set_exec_mode(Ydb::Query::EXEC_MODE_EXECUTE);
    request.mutable_query_content()->set_syntax(Ydb::Query::SYNTAX_YQL_V1);
    request.mutable_query_content()->set_text(query);

    auto stream = DoLocalRpcStream<TEvExecuteQueryRequest>(
        std::move(request),
        Settings.DatabasePath,
        Nothing(),
        TActivationContext::ActorSystem(),
        true,
        DefaultExecuteQueryStreamBufferBytes);
    ReadExecuteQueryStream(std::move(stream), query, std::move(onSuccess));
}

void TBaseColumnShardLogWriter::ReadExecuteQueryStream(
    NRpcService::TStreamReadProcessorPtr<Ydb::Query::ExecuteQueryResponsePart> stream,
    const TString& query,
    std::function<void()> onSuccess)
{
    YDB_LOG_INFO("TBaseColumnShardLogWriter: Read execute query stream",
        {"tableName", Settings.TableName},
        {"query", query});
    auto pThis = std::dynamic_pointer_cast<TBaseColumnShardLogWriter>(shared_from_this());

    if (GetStateKind() == TStateKind::Stop) {
        return;
    }

    if (!stream->HasData() && stream->IsFinished()) {
        onSuccess();
        return;
    }

    stream->Read([pThis, query, onSuccess = std::move(onSuccess), stream](
        Ydb::Query::ExecuteQueryResponsePart&& part) {
        if (pThis->GetStateKind() == TStateKind::Stop) {
            return;
        }

        const auto status = part.status();
        if (status == Ydb::StatusIds::UNAVAILABLE || status == Ydb::StatusIds::OVERLOADED) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Received UNAVAILABLE status, try later",
                {"tableName", pThis->Settings.TableName},
                {"query", query},
                {"issue", part.issues()});
            pThis->SetTryCreateAgainState(status != Ydb::StatusIds::OVERLOADED);
            return;
        }

        if (status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Failed to execute query",
                {"tableName", pThis->Settings.TableName},
                {"query", query},
                {"issue", part.issues()},
                {"status", status});
            pThis->SetCreateErrorState();
            return;
        }

        if (stream->HasData() || !stream->IsFinished()) {
            pThis->ReadExecuteQueryStream(stream, query, std::move(onSuccess));
            return;
        }

        YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Success query execution",
            {"tableName", pThis->Settings.TableName},
            {"query", query});
        onSuccess();
    });
}

void TBaseColumnShardLogWriter::CreateTable() {
    YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Try to create table",
        {"tableName", Settings.TableName});

    const auto tableQuery = GetCreateTableQuery();
    auto pThis = std::dynamic_pointer_cast<TBaseColumnShardLogWriter>(shared_from_this());
    ExecuteQuery(tableQuery,
        [pThis]() {
            if (pThis->State.load().Kind == TStateKind::Stop) {
                return ;
            }

            YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Table created. Start to write log messages",
                {"tableName", pThis->Settings.TableName});

            auto oldState = pThis->State.load();
            oldState.Kind = TStateKind::StorageCreating;
            if (pThis->State.compare_exchange_strong(oldState, TState{TStateKind::Working})) {
                pThis->Flush();
            }
        });
}

void TBaseColumnShardLogWriter::CreateOrUpdateStorage() {
    YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Check storage and table are exists",
        {"tableName", Settings.TableName});
    Ydb::Table::DescribeTableRequest request;
    request.set_path(GetTablePath());

    auto pThis = std::dynamic_pointer_cast<TBaseColumnShardLogWriter>(shared_from_this());
    auto future = NRpcService::DoLocalRpc<TEvDescribeTableRequest>(
        std::move(request), Settings.DatabasePath, Nothing(), TActivationContext::ActorSystem(), true);
    future.Subscribe([pThis](const NThreading::TFuture<Ydb::Table::DescribeTableResponse> f) {
        YDB_LOG_CREATE_CONTEXT(
            {"tableName", pThis->Settings.TableName});
        if (pThis->State.load().Kind == TStateKind::Stop) {
            return ;
        }

        const auto response = f.GetValueSync();
        if (response.operation().status() == Ydb::StatusIds::UNAVAILABLE ||
            response.operation().status() == Ydb::StatusIds::OVERLOADED) {
            YDB_LOG_ERROR("TBaseColumnShardLogWriter: Received UNAVAILABLE status, try later");
            pThis->SetTryCreateAgainState(response.operation().status() != Ydb::StatusIds::OVERLOADED);
            return ;
        }

        if (response.operation().status() != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Storage and table seem to be absent. Try create it",
                {"issues", response.operation().issues()},
                {"status", response.operation().status()});
            pThis->CreateTable();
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
            pThis->CreateTable();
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

void TBaseColumnShardLogWriter::SetTryCreateAgainState(bool nextAttempt /*=true*/) {
    auto state = State.load();
    if (state.Kind == TStateKind::Stop) {
        return ;
    }

    if (state.CreateAttemptCount == 0 || !Settings.TryCreateTimeout) {
        YDB_LOG_NOTICE("TBaseColumnShardLogWriter: Can't create/initialize storage");
        return ;
    }

    if (nextAttempt) {
        state.CreateAttemptCount--;
    }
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
    request.set_table(GetTablePath());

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
