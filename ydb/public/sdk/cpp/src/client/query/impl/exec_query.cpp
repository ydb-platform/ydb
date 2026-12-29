#define INCLUDE_YDB_INTERNAL_H
#include "exec_query.h"
#include "client_session.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/make_request/make.h>
#include <ydb/public/sdk/cpp/src/client/impl/session/kqp_session_common.h>
#include <ydb/public/sdk/cpp/src/client/impl/session/session_pool.h>
#include <ydb/public/sdk/cpp/src/client/common_client/impl/client.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <ydb/public/api/grpc/ydb_query_v1.grpc.pb.h>

#include <library/cpp/threading/future/core/coroutine_traits.h>

namespace NYdb::inline Dev::NQuery {

using namespace NThreading;

static void SetTxSettings(const TTxSettings& txSettings, Ydb::Query::TransactionSettings* proto) {
    switch (txSettings.GetMode()) {
        case TTxSettings::TS_SERIALIZABLE_RW:
            proto->mutable_serializable_read_write();
            break;
        case TTxSettings::TS_ONLINE_RO:
            proto->mutable_online_read_only()->set_allow_inconsistent_reads(
                txSettings.OnlineSettings_.AllowInconsistentReads_);
            break;
        case TTxSettings::TS_STALE_RO:
            proto->mutable_stale_read_only();
            break;
        case TTxSettings::TS_SNAPSHOT_RO:
            proto->mutable_snapshot_read_only();
            break;
        case TTxSettings::TS_SNAPSHOT_RW:
            proto->mutable_snapshot_read_write();
            break;
        case TTxSettings::TS_READ_COMMITTED_RW:
            proto->mutable_read_committed_read_write();
            break;
        case TTxSettings::TS_STRICT_SERIALIZABLE_RW:
            proto->mutable_strict_serializable_read_write();
            break;
        default:
            throw TContractViolation("Unexpected transaction mode.");
    }
}

// Buffered VALUE reads consume a part before starting the next read. Keep the
// input message reusable and accumulate the rows separately on the same arena.
struct TValueResultBuffer {
    using TResponse = Ydb::Query::ExecuteQueryResponsePart;

    std::shared_ptr<google::protobuf::Arena> Arena = std::make_shared<google::protobuf::Arena>();
    TResponse* const Response = google::protobuf::Arena::CreateMessage<TResponse>(Arena.get());
    Ydb::ResultSet* Result = nullptr;
    size_t RepeatedSchemaBytes = 0;

    static bool CanAppend(const Ydb::ResultSet& proto, uint64_t index) {
        return index == 0 && (proto.format() == Ydb::ResultSet::FORMAT_VALUE ||
                              proto.format() == Ydb::ResultSet::FORMAT_UNSPECIFIED);
    }

    TResultSet Wrap(Ydb::ResultSet& proto) const {
        return TResultSet(proto, Arena);
    }
};

class TExecuteQueryIterator::TReaderImpl {
public:
    using TSelf = TExecuteQueryIterator::TReaderImpl;
    using TResponse = Ydb::Query::ExecuteQueryResponsePart;
    using TStreamProcessorPtr = NYdbGrpc::IStreamRequestReadProcessor<TResponse>::TPtr;
    using TReadCallback = NYdbGrpc::IStreamRequestReadProcessor<TResponse>::TReadCallback;
    using TGRpcStatus = NYdbGrpc::TGrpcStatus;
    using TBatchReadResult = std::pair<TResponse, TGRpcStatus>;

    TReaderImpl(TStreamProcessorPtr streamProcessor, const std::string& endpoint, const std::optional<TSession>& session)
        : StreamProcessor_(streamProcessor)
        , Finished_(false)
        , Endpoint_(endpoint)
        , Session_(session)
    {}

    ~TReaderImpl() {
        StreamProcessor_->Cancel();
    }

    void SetValueBuffer(std::shared_ptr<TValueResultBuffer> buffer) {
        ValueBuffer_ = std::move(buffer);
    }

    void Cancel() {
        StreamProcessor_->Cancel();
    }

    bool IsFinished() const {
        return Finished_;
    }

    TAsyncExecuteQueryPart DoReadNext(std::shared_ptr<TSelf> self) {
        auto promise = NThreading::NewPromise<TExecuteQueryPart>();
        auto* response = ValueBuffer_ ? ValueBuffer_->Response : &Response_;
        // Capture self - guarantee no dtor call during the read
        auto readCb = [self, promise, response](TGRpcStatus&& grpcStatus) mutable {
            if (!grpcStatus.Ok()) {
                self->Finished_ = true;
                promise.SetValue({TStatus(TPlainStatus(grpcStatus, self->Endpoint_)), {}, {}});
            } else {
                NYdb::NIssue::TIssues issues;
                NYdb::NIssue::IssuesFromMessage(response->issues(), issues);
                EStatus clientStatus = static_cast<EStatus>(response->status());
                TPlainStatus plainStatus{clientStatus, std::move(issues), self->Endpoint_, {}};
                TStatus status{std::move(plainStatus)};

                std::optional<TExecStats> stats;
                std::optional<TTransaction> tx;
                std::optional<NScheme::TVirtualTimestamp> commitTimestamp;
                if (response->has_exec_stats()) {
                    stats = TExecStats(std::move(*response->mutable_exec_stats()));
                }

                if (response->has_tx_meta() && !response->tx_meta().id().empty() && self->Session_.has_value()) {
                    tx = TTransaction(self->Session_.value(), response->tx_meta().id());
                }

                if (response->has_commit_timestamp()) {
                    commitTimestamp = NScheme::TVirtualTimestamp(response->commit_timestamp());
                }

                if (response->has_result_set()) {
                    const auto index = response->result_set_index();
                    promise.SetValue({std::move(status),
                                      self->ExtractResultSet(*response->mutable_result_set(), index),
                                      index,
                                      std::move(stats),
                                      std::move(tx),
                                      std::move(commitTimestamp)});
                } else {
                    promise.SetValue({std::move(status), std::move(stats), std::move(tx), std::move(commitTimestamp)});
                }
            }
        };

        StreamProcessor_->Read(response, readCb);
        return promise.GetFuture();
    }

    TAsyncExecuteQueryPart ReadNext(std::shared_ptr<TSelf> self) {
        if (!Session_)
            return DoReadNext(std::move(self));

        return NSessionPool::InjectSessionStatusInterception(
            Session_->SessionImpl_,
            DoReadNext(std::move(self)),
            false, // no need to ping stream session
            TDuration::Zero());
    }

private:
    TResultSet ExtractResultSet(Ydb::ResultSet& proto, uint64_t index) {
        if (ValueBuffer_ && TValueResultBuffer::CanAppend(proto, index)) {
            auto part = ValueBuffer_->Wrap(proto);
            if (ValueBuffer_->Result && !proto.columns().empty()) {
                // Clear() can discard the nested result without freeing its schema on
                // the arena. Once we reach the budget, decode future parts on the heap.
                constexpr size_t RepeatedSchemaBudget = 1024 * 1024;
                ValueBuffer_->RepeatedSchemaBytes += proto.columns().SpaceUsedExcludingSelfLong();
                if (ValueBuffer_->RepeatedSchemaBytes >= RepeatedSchemaBudget) {
                    ValueBuffer_.reset();
                }
            }
            return part;
        }

        // A different result set needs an independent lifetime. Moving to a
        // heap message copies this part once before we switch subsequent reads.
        TResultSet part(std::move(proto));
        ValueBuffer_.reset();
        return part;
    }

    TStreamProcessorPtr StreamProcessor_;
    TResponse Response_;
    std::shared_ptr<TValueResultBuffer> ValueBuffer_;
    bool Finished_;
    std::string Endpoint_;
    std::optional<TSession> Session_;
};

TAsyncExecuteQueryPart TExecuteQueryIterator::ReadNext() {
    if (!ReaderImpl_) {
        RaiseError("Attempt to read a stream result part on an invalid stream. ");
    }

    if (ReaderImpl_->IsFinished()) {
        RaiseError("Attempt to read a stream result part on a finished stream. ");
    }

    return ReaderImpl_->ReadNext(ReaderImpl_);
}

void TExecuteQueryIterator::Cancel() {
    if (ReaderImpl_) {
        ReaderImpl_->Cancel();
    }
}

using TExecuteQueryProcessorPtr = TExecuteQueryIterator::TReaderImpl::TStreamProcessorPtr;

struct TExecuteQueryBuffer : public TThrRefBase, TNonCopyable {
    using TPtr = TIntrusivePtr<TExecuteQueryBuffer>;

    TExecuteQueryBuffer(TExecuteQueryIterator&& iterator)
        : Promise_(NewPromise<TExecuteQueryResult>())
        , Iterator_(std::move(iterator)) {}

    TPromise<TExecuteQueryResult> Promise_;
    TExecuteQueryIterator Iterator_;
    std::vector<NYdb::NIssue::TIssue> Issues_;
    std::vector<Ydb::ResultSet> ResultSets_;
    std::shared_ptr<TValueResultBuffer> ValueBuffer_;
    std::optional<TExecStats> Stats_;
    std::optional<TTransaction> Tx_;
    std::optional<NScheme::TVirtualTimestamp> CommitTimestamp_;
    std::vector<std::string> ArrowSchemas_;
    std::vector<std::vector<std::string>> BytesData_;
    std::vector<bool> ResultSetSeen_;

    void Next() {
        TPtr self(this);

        Iterator_.ReadNext().Subscribe([self](TAsyncExecuteQueryPart partFuture) mutable {
            auto part = partFuture.ExtractValue();

            if (const auto& st = part.GetStats()) {
                self->Stats_ = st;
            }

            if (const auto& ct = part.GetCommitTimestamp()) {
                self->CommitTimestamp_ = ct;
            }

            if (!part.IsSuccess()) {
                std::optional<TExecStats> stats;
                std::swap(self->Stats_, stats);

                if (part.EOS()) {
                    std::vector<NYdb::NIssue::TIssue> issues;
                    std::vector<Ydb::ResultSet> resultProtos;
                    std::optional<TTransaction> tx;
                    std::optional<NScheme::TVirtualTimestamp> commitTimestamp;
                    std::vector<std::string> arrowSchemas;
                    std::vector<std::vector<std::string>> bytesData;

                    std::swap(self->Issues_, issues);
                    std::swap(self->ResultSets_, resultProtos);
                    std::swap(self->Tx_, tx);
                    std::swap(self->CommitTimestamp_, commitTimestamp);
                    std::swap(self->ArrowSchemas_, arrowSchemas);
                    std::swap(self->BytesData_, bytesData);

                    std::vector<TResultSet> resultSets;
                    if (self->ValueBuffer_ && self->ValueBuffer_->Result) {
                        resultSets.push_back(self->ValueBuffer_->Wrap(*self->ValueBuffer_->Result));
                    }
                    for (size_t i = 0; i < resultProtos.size(); ++i) {
                        auto proto = std::move(resultProtos[i]);
                        auto arrowSchema = arrowSchemas.size() > i ? std::move(arrowSchemas[i]) : std::string();
                        auto data = bytesData.size() > i ? std::move(bytesData[i]) : std::vector<std::string>();

                        resultSets.emplace_back(std::move(proto), std::move(arrowSchema), std::move(data));
                    }

                    self->Promise_.SetValue(TExecuteQueryResult(
                        TStatus(EStatus::SUCCESS, NYdb::NIssue::TIssues(std::move(issues))),
                        std::move(resultSets),
                        std::move(stats),
                        std::move(tx),
                        std::move(commitTimestamp)
                    ));
                } else {
                    self->Promise_.SetValue(TExecuteQueryResult(std::move(part), {}, std::move(stats), {}));  // No commit timestamp on error
                }

                return;
            }

            self->Issues_.insert(self->Issues_.end(), part.GetIssues().begin(), part.GetIssues().end());

            if (part.HasResultSet()) {
                self->CollectResultSet(part.ExtractResultSet(), part.GetResultSetIndex());
            }

            if (const auto& tx = part.GetTransaction()) {
                self->Tx_ = tx;
            }

            self->Next();
        });
    }

private:
    void CollectResultSet(TResultSet&& inRs, uint64_t resultSetIndex) {
        auto& inRsProto = inRs.MutableProto();
        if (ValueBuffer_) {
            auto& result = ValueBuffer_->Result;
            if (TValueResultBuffer::CanAppend(inRsProto, resultSetIndex)) {
                if (!result) {
                    result = google::protobuf::Arena::CreateMessage<Ydb::ResultSet>(ValueBuffer_->Arena.get());
                    *result = std::move(inRsProto);
                } else {
                    // After the schema budget is exhausted only new rows cross arenas.
                    CollectYdbValues(*result, inRsProto);
                }
                return;
            }

            // The first non-VALUE or interleaved part switched the reader to the heap.
            if (result) {
                ResultSets_.push_back(*result);
                ResultSetSeen_.push_back(true);
            }
            ValueBuffer_.reset();
        }

        // TODO: Use result sets metadata
        if (ResultSets_.size() <= resultSetIndex) {
            ResultSets_.resize(resultSetIndex + 1);
            ResultSetSeen_.resize(resultSetIndex + 1);
        }

        auto& resultSet = ResultSets_[resultSetIndex];

        switch (inRsProto.format()) {
            case Ydb::ResultSet::FORMAT_UNSPECIFIED:
            case Ydb::ResultSet::FORMAT_VALUE: {
                if (!ResultSetSeen_[resultSetIndex]) {
                    resultSet = std::move(inRsProto);
                } else {
                    CollectYdbValues(resultSet, inRsProto);
                }
                break;
            }
            case Ydb::ResultSet::FORMAT_ARROW: {
                resultSet.set_format(inRsProto.format());
                CollectArrowBytes(resultSet, std::move(inRs), resultSetIndex);
                break;
            }
            default:
                break;
        }
        ResultSetSeen_[resultSetIndex] = true;
    }

    void CollectYdbValues(Ydb::ResultSet& resultSet, Ydb::ResultSet& inRsProto) {
        if (resultSet.columns().empty()) {
            resultSet.mutable_columns()->CopyFrom(inRsProto.columns());
        }

        resultSet.mutable_rows()->Reserve(resultSet.mutable_rows()->size() + inRsProto.rows_size());
        for (auto& row : *inRsProto.mutable_rows()) {
            *resultSet.mutable_rows()->Add() = std::move(row);
        }
    }

    void CollectArrowBytes(Ydb::ResultSet& resultSet, TResultSet&& part, uint64_t index) {
        if (resultSet.columns().empty()) {
            resultSet.mutable_columns()->CopyFrom(part.GetProto().columns());
        }
        resultSet.set_truncated(resultSet.truncated() || part.Truncated());

        if (ArrowSchemas_.size() <= index) {
            ArrowSchemas_.resize(index + 1);
            BytesData_.resize(index + 1);
        }

        std::move(part).AppendArrowDataTo(ArrowSchemas_[index], BytesData_[index]);
    }
};

class TExecQueryInternal {
public:
    static TFuture<std::pair<TPlainStatus, TExecuteQueryProcessorPtr>> ExecuteQueryCommon(
        const std::shared_ptr<TGRpcConnectionsImpl>& connections, const TDbDriverStatePtr& driverState,
        const std::string& query, const TTxControl& txControl, const ::google::protobuf::Map<TStringType, Ydb::TypedValue>* params,
        const TExecuteQuerySettings& settings, const std::optional<TSession>& session)
    {
        auto rpcSettings = TRpcRequestSettings::Make(settings);
        if (session.has_value()) {
            rpcSettings.TryUpdateDeadline(session->GetPropagatedDeadline());
            rpcSettings.PreferredEndpoint = TEndpointKey(GetNodeIdFromSession(session->GetId()));
        }

        auto request = MakeRequest<Ydb::Query::ExecuteQueryRequest>();
        request.set_exec_mode(::Ydb::Query::ExecMode(settings.ExecMode_));
        request.set_stats_mode(::Ydb::Query::StatsMode(settings.StatsMode_));
        request.set_collect_affected_rows(settings.CollectAffectedRows_);
        request.set_pool_id(TStringType{settings.ResourcePool_});
        request.mutable_query_content()->set_text(TStringType{query});
        request.mutable_query_content()->set_syntax(::Ydb::Query::Syntax(settings.Syntax_));
        request.set_schema_inclusion_mode(::Ydb::Query::SchemaInclusionMode(settings.SchemaInclusionMode_));
        request.set_result_set_format(::Ydb::ResultSet::Format(settings.Format_));
        if (session.has_value()) {
            request.set_session_id(TStringType{session->GetId()});
        } else if ((std::holds_alternative<TTxSettings>(txControl.Tx_) && !txControl.CommitTx_) ||
                    std::holds_alternative<TTransaction>(txControl.Tx_) ||
                    std::holds_alternative<std::string>(txControl.Tx_)) {
            throw TContractViolation("Interactive tx must use explisit session");
        }

        if (settings.ConcurrentResultSets_) {
            request.set_concurrent_result_sets(*settings.ConcurrentResultSets_);
        }

        if (settings.OutputChunkMaxSize_) {
            request.set_response_part_limit_bytes(*settings.OutputChunkMaxSize_);
        }

        if (settings.StatsCollectPeriod_) {
            request.set_stats_period_ms(settings.StatsCollectPeriod_->count());
        }

        if (settings.ArrowFormatSettings_) {
            auto formatSettings = request.mutable_arrow_format_settings();
            if (settings.ArrowFormatSettings_->CompressionCodec_) {
                auto codec = formatSettings->mutable_compression_codec();
                auto type = settings.ArrowFormatSettings_->CompressionCodec_->Type_;
                codec->set_type(::Ydb::Formats::ArrowFormatSettings::CompressionCodec::Type(type));

                if (settings.ArrowFormatSettings_->CompressionCodec_->Level_) {
                    codec->set_level(*settings.ArrowFormatSettings_->CompressionCodec_->Level_);
                }
            }
        }

        if (txControl.HasTx()) {
            auto requestTxControl = request.mutable_tx_control();
            requestTxControl->set_commit_tx(txControl.CommitTx_);

            if (auto* tx = std::get_if<TTransaction>(&txControl.Tx_)) {
                requestTxControl->set_tx_id(TStringType{tx->GetId()});
            } else if (auto* txId = std::get_if<std::string>(&txControl.Tx_)) {
                requestTxControl->set_tx_id(TStringType{*txId});
            } else if (auto* txSettings = std::get_if<TTxSettings>(&txControl.Tx_)) {
                SetTxSettings(*txSettings, requestTxControl->mutable_begin_tx());
            } else {
                Y_DEBUG_ABORT("Unexpected tx control type");
            }
        } else {
            Y_ASSERT(!txControl.CommitTx_);
        }

        if (params) {
            *request.mutable_parameters() = *params;
        }

        auto promise = NewPromise<std::pair<TPlainStatus, TExecuteQueryProcessorPtr>>();

        connections->StartReadStream<
            Ydb::Query::V1::QueryService,
            Ydb::Query::ExecuteQueryRequest,
            Ydb::Query::ExecuteQueryResponsePart>
        (
            std::move(request),
            [promise] (TPlainStatus status, TExecuteQueryProcessorPtr processor) mutable {
                promise.SetValue(std::make_pair(status, processor));
            },
            &Ydb::Query::V1::QueryService::Stub::AsyncExecuteQuery,
            driverState,
            rpcSettings
        );

        return promise.GetFuture();
    }

};

TAsyncExecuteQueryIterator TExecQueryImpl::StreamExecuteQuery(const std::shared_ptr<TGRpcConnectionsImpl>& connections,
    const TDbDriverStatePtr& driverState, const std::string& query, const TTxControl& txControl,
    const std::optional<TParams>& params, const TExecuteQuerySettings& settings, const std::optional<TSession>& session)
{
    TPlainStatus plainStatus;
    TExecuteQueryProcessorPtr processor;

    auto sessionCopy = session;

    if (auto* txPtr = std::get_if<TTransaction>(&txControl.Tx_); txPtr && txControl.CommitTx_) {
        auto queryCopy = query;
        auto txControlCopy = txControl;
        auto paramsCopy = params;
        auto settingsCopy = settings;

        auto tx = *txPtr;
        auto precommitStatus = co_await tx.Precommit();

        if (!precommitStatus.IsSuccess()) {
            co_return TExecuteQueryIterator(nullptr, std::move(precommitStatus));
        }

        std::tie(plainStatus, processor) = co_await TExecQueryInternal::ExecuteQueryCommon(
            connections, driverState, queryCopy, txControlCopy, paramsCopy ? &paramsCopy->GetProtoMap() : nullptr, settingsCopy, sessionCopy);

        if (!plainStatus.Ok()) {
            co_await tx.ProcessFailure();

            co_return TExecuteQueryIterator(nullptr, std::move(plainStatus));
        }
    } else {
        std::tie(plainStatus, processor) = co_await AsExtractingAwaitable(TExecQueryInternal::ExecuteQueryCommon(
            connections, driverState, query, txControl, params ? &params->GetProtoMap() : nullptr, settings, sessionCopy));
    }

    co_return TExecuteQueryIterator(
        processor
            ? std::make_shared<TExecuteQueryIterator::TReaderImpl>(processor, plainStatus.Endpoint, sessionCopy)
            : nullptr,
        std::move(plainStatus)
    );
}

TAsyncExecuteQueryResult TExecQueryImpl::ExecuteQuery(const std::shared_ptr<TGRpcConnectionsImpl>& connections,
    const TDbDriverStatePtr& driverState, const std::string& query, const TTxControl& txControl,
    const std::optional<TParams>& params, const TExecuteQuerySettings& settings, const std::optional<TSession>& session)
{
    auto syncSettings = settings;
    syncSettings.ConcurrentResultSets(true);

    // Do not retain query plans or periodic statistics with the rows.
    const bool useArena = (settings.Format_ == TResultSet::EFormat::Unspecified || settings.Format_ == TResultSet::EFormat::Value) &&
                          settings.StatsMode_ == EStatsMode::None && !settings.StatsCollectPeriod_ && !settings.CollectAffectedRows_;
    return StreamExecuteQuery(connections, driverState, query, txControl, params, syncSettings, session)
        .Apply([useArena](TAsyncExecuteQueryIterator itFuture) {
            auto it = itFuture.ExtractValue();

            if (!it.IsSuccess()) {
                return MakeFuture<TExecuteQueryResult>(std::move(it));
            }

            auto reader = it.ReaderImpl_;
            auto buffer = MakeIntrusive<TExecuteQueryBuffer>(std::move(it));
            if (useArena && reader) {
                buffer->ValueBuffer_ = std::make_shared<TValueResultBuffer>();
                reader->SetValueBuffer(buffer->ValueBuffer_);
            }
            buffer->Next();

            return buffer->Promise_.GetFuture();
        });
}

} // namespace NYdb::NQuery
