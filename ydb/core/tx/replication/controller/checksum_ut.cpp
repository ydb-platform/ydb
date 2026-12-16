#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/change_exchange/change_exchange.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/replication/checksum/checksum.h>
#include <ydb/core/tx/replication/controller/private_events.h>
#include <ydb/core/tx/replication/controller/protos/checksum.pb.h>
#include <ydb/core/tx/replication/controller/replica_checksum_table_proto.h>
#include <ydb/core/tx/replication/service/json_change_record.h>
#include <ydb/core/tx/replication/ut_helpers/test_replication.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/string/escape.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(ChecksumBarrier) {
    using namespace NTestHelpers;

    TFeatureFlags ChecksumFlags() {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChecksumTable(true);
        flags.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        return flags;
    }

    auto CreateChecksumSource(TTestEnv & env, TMaybe<ui32> partitions = Nothing()) {
        CreateSourceTable(env, "source", partitions);
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        return std::pair(std::move(client), std::move(session));
    }

    void CreateSourceFeed(TTestEnv & env, NYdb::NTable::TSession & session, const TString& name = "feed",
        NYdb::NTable::EChangefeedMode mode = NYdb::NTable::EChangefeedMode::Updates,
        NYdb::NTable::EChangefeedFormat format = NYdb::NTable::EChangefeedFormat::Json) {
        const auto settings = NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(NYdb::NTable::TChangefeedDescription(name, mode, format));
        const auto result = env.RunCall([&] {
            return session.AlterTable("/Root/source", settings).GetValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    bool ParseChecksumControl(const TString& body, NKikimrReplication::TSchemaChange& control,
            Ydb::Table::ChangefeedFormat::Format format = Ydb::Table::ChangefeedFormat::FORMAT_JSON) {
        const auto record = NService::TChangeRecordBuilder().WithStreamFormat(format).WithBody(body).Build();
        using EKind = NService::TChangeRecord::EKind;
        const auto kind = record->GetKind();
        if (kind != EKind::CdcChecksumCheckpoint && kind != EKind::CdcChecksumResult) {
            return false;
        }
        TString error;
        UNIT_ASSERT_C(record->TryGetSchemaChange(control, error), error);
        return true;
    }

    NKikimrReplication::TSchemaChange Checkpoint(ui64 step = 100, ui64 txId = 10) {
        NKikimrReplication::TSchemaChange control;
        control.MutableVersion()->SetStep(step);
        control.MutableVersion()->SetTxId(txId);
        control.SetSourceSchemaVersion(1);
        auto* checksum = control.MutableChecksumCheckpoint();
        checksum->MutableMeta()->SetSnapshotStep(step);
        checksum->MutableMeta()->SetSnapshotTxId(txId);
        return control;
    }

    NKikimrChangeExchange::TCdcChecksumResult& SetResult(NKikimrReplication::TSchemaChange & schema, Ydb::StatusIds::StatusCode status) {
        auto metadata = schema.GetChecksumCheckpoint().GetMeta();
        auto* result = schema.MutableChecksumResult();
        *result->MutableMeta() = std::move(metadata);
        result->SetStatus(status);
        return *result;
    }

    TString Publish(NYdb::NTable::TSession & session, TStringBuf path, TStringBuf feed, ui64 count, TStringBuf algorithm = {}) {
        TStringBuilder sql;
        sql << "CHECKSUM TABLE `" << path << "` WITH (";
        if (!algorithm.empty()) {
            sql << "ALGORITHM = '" << algorithm << "', ";
        }
        sql << "PUBLISH_TO_CHANGEFEEDS = (\"" << EscapeC(TString(feed)) << "\"))";
        const auto result = session.ExecuteDataQuery(sql, NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& row = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(row.ColumnsCount(), 4);
        NYdb::TResultSetParser parser(row);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("count").GetUint64(), count);
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("algorithm").GetUtf8(), algorithm.empty() ? TStringBuf("CityHash64") : algorithm);
        return TString(parser.ColumnParser("hash").GetString());
    }

    Y_UNIT_TEST(PublishOnAnOrdinaryJsonFeed) {
        TEnv env{ ChecksumFlags() };
        auto [client, session] = CreateChecksumSource(env);

        CreateSourceFeed(env, session);
        const TString sql = "CHECKSUM TABLE source WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))";
        const auto denied = session.ExecuteDataQuery(sql, NYdb::NTable::TTxControl::BeginTx()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(denied.GetStatus(), NYdb::EStatus::BAD_REQUEST, denied.GetIssues().ToString());
        const auto multi = session.ExecuteDataQuery("SELECT 1; " + sql, NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT(!multi.IsSuccess());
        auto another = CreateTableSession(env, client);
        auto a = session.ExecuteDataQuery(sql, NYdb::NTable::TTxControl::BeginTx().CommitTx());
        auto b = another.ExecuteDataQuery(sql, NYdb::NTable::TTxControl::BeginTx().CommitTx());
        const auto firstResult = a.GetValueSync();
        const auto secondResult = b.GetValueSync();
        UNIT_ASSERT_C(firstResult.IsSuccess(), firstResult.GetIssues().ToString());
        UNIT_ASSERT_C(secondResult.IsSuccess(), secondResult.GetIssues().ToString());
    }

    Y_UNIT_TEST(SelectsOnlyNamedChangefeeds) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChangefeedDebeziumJsonFormat(true);
        auto [client, session] = CreateChecksumSource(env);
        for (const TString name : { "audit,EU", "orders", "untouched" }) {
            CreateSourceFeed(env, session, name, NYdb::NTable::EChangefeedMode::NewImage);
        }
        CreateSourceFeed(env, session, "debezium", NYdb::NTable::EChangefeedMode::NewImage, NYdb::NTable::EChangefeedFormat::DebeziumJson);

        TVector<NKikimrTxUserProxy::TTransaction> proposals;
        auto observed = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](TEvTxUserProxy::TEvProposeTransaction::TPtr& ev) {
            const auto& tx = ev->Get()->Record.GetTransaction();
            if (tx.GetCreateVolatileSnapshot().HasChecksumCheckpoint() || tx.HasPublishChecksumResult()) {
                proposals.push_back(tx);
            }
        });
        auto publish = [&](const TString& feeds) {
            return env.RunCall([&] {
                return session
                    .ExecuteDataQuery(
                        "CHECKSUM TABLE source WITH (PUBLISH_TO_CHANGEFEEDS = (" + feeds + "))", NYdb::NTable::TTxControl::BeginTx().CommitTx())
                    .GetValueSync();
            });
        };
        for (const TString list : { "'orders', 'missing'", "'audit,eu'", "'orders', 'debezium'" }) {
            const auto rejected = publish(list);
            UNIT_ASSERT_C(!rejected.IsSuccess(), list);
            UNIT_ASSERT(proposals.empty());
        }
        const auto published = publish("'orders', 'audit,EU'");
        UNIT_ASSERT_C(published.IsSuccess(), published.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 2);
        UNIT_ASSERT(proposals[0].GetCreateVolatileSnapshot().HasChecksumCheckpoint());
        UNIT_ASSERT(proposals[1].HasPublishChecksumResult());
        for (const auto& proposal : proposals) {
            const bool checkpoint = proposal.HasCreateVolatileSnapshot();
            const auto& meta = checkpoint
                ? proposal.GetCreateVolatileSnapshot().GetChecksumCheckpoint().GetMeta()
                : proposal.GetPublishChecksumResult().GetResult().GetMeta();
            THashSet<TPathId> feeds;
            for (const auto& pathId : meta.GetStreamPathIds()) {
                feeds.insert(TPathId::FromProto(pathId));
            }
            UNIT_ASSERT_VALUES_EQUAL(meta.StreamPathIdsSize(), 2);
            UNIT_ASSERT(feeds.contains(env.GetPathId("/Root/source/audit,EU")));
            UNIT_ASSERT(feeds.contains(env.GetPathId("/Root/source/orders")));
        }
    }

    using TSourceRecord = std::pair<TString, ui64>;   // PQ producer ID and DataShard change-record order

    auto ObserveRemovedSourceRecords(TTestEnv & env, const TString& tablePath, THashSet<TSourceRecord> & removed) {
        auto& runtime = env.GetRuntime();
        THashMap<TActorId, TString> producers;
        const auto table = env.GetDescription(tablePath);
        for (const auto& partition : table.GetPathDescription().GetTablePartitions()) {
            const auto tablet = partition.GetDatashardId();
            producers.emplace(ResolveTablet(runtime, tablet), NPQ::NSourceIdEncoding::EncodeSimple(ToString(tablet)));
        }
        return runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRemoveRecords>([producers = std::move(producers), &removed](auto& ev) {
            if (const auto* producer = producers.FindPtr(ev->Recipient)) {
                for (const auto order : ev->Get()->Records) {
                    removed.emplace(*producer, order);
                }
            }
        });
    }

    TVector<NKikimrReplication::TSchemaChange> ReadChecksumRecords(TTestEnv & env, const TString& feedPath, ui32 partition, ui64 tablet,
            Ydb::Table::ChangefeedFormat::Format format = Ydb::Table::ChangefeedFormat::FORMAT_JSON) {
        auto request = MakeHolder<TEvPersQueue::TEvRequest>();
        auto* part = request->Record.MutablePartitionRequest();
        part->SetPartition(partition);
        part->SetTopic(feedPath);
        auto* cmd = part->MutableCmdRead();
        cmd->SetClientId(NPQ::CLIENTID_WITHOUT_CONSUMER);
        cmd->SetCount(1000);
        cmd->SetOffset(0);
        const auto response = env.Send<TEvPersQueue::TEvResponse>(tablet, request.Release());
        const auto& reply = response->Get()->Record;
        UNIT_ASSERT_C(reply.GetPartitionResponse().HasCmdReadResult(), reply.ShortDebugString());
        TVector<NKikimrReplication::TSchemaChange> result;
        for (const auto& message : reply.GetPartitionResponse().GetCmdReadResult().GetResult()) {
            NKikimrPQClient::TDataChunk chunk;
            UNIT_ASSERT(chunk.ParseFromString(message.GetData()));
            NKikimrReplication::TSchemaChange control;
            if (ParseChecksumControl(chunk.GetData(), control, format)) {
                result.emplace_back(std::move(control));
            }
        }
        return result;
    }

    void CheckPublishedResult(const NKikimrReplication::TSchemaChange& record, TRowVersion version, const TString& hash) {
        UNIT_ASSERT(record.HasChecksumResult());
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(record.GetVersion()), version);
        UNIT_ASSERT_VALUES_EQUAL(record.GetChecksumResult().GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(record.GetChecksumResult().GetChecksum().GetHash(), hash);
    }

    void CheckResultOnEveryPartition(TTestEnv & env, const TString& feedPath, const TString& hash, size_t expectedPartitions,
            Ydb::Table::ChangefeedFormat::Format format = Ydb::Table::ChangefeedFormat::FORMAT_JSON) {
        const auto topic = env.GetDescription(feedPath + "/streamImpl").GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(topic.PartitionsSize(), expectedPartitions);
        for (const auto& partition : topic.GetPartitions()) {
            env.GetRuntime().WaitFor("checkpoint and result in topic partition", [&] {
                const auto records = ReadChecksumRecords(env, feedPath, partition.GetPartitionId(), partition.GetTabletId(), format);
                if (records.empty()) {
                    return false;
                }
                UNIT_ASSERT(records.front().HasChecksumCheckpoint());
                const auto version = TRowVersion::FromProto(records.front().GetVersion());
                for (size_t i = 1; i < records.size(); ++i) {
                    CheckPublishedResult(records[i], version, hash);
                }
                return records.size() > 1;
            }, TDuration::Seconds(30));
        }
    }

    Y_UNIT_TEST_TWIN(ResultIsDeliveredToEveryPartition, Interoperable) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChangefeedInteroperableJsonFormat(Interoperable);
        const auto format = Interoperable ? Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON : Ydb::Table::ChangefeedFormat::FORMAT_JSON;
        auto [client, session] = CreateChecksumSource(env, 2);
        CreateSourceFeed(env, session, "feed", NYdb::NTable::EChangefeedMode::Updates,
            Interoperable ? NYdb::NTable::EChangefeedFormat::InteroperableJson : NYdb::NTable::EChangefeedFormat::Json);

        THashSet<TActorId> checkpointPartitions;
        THashSet<TActorId> resultPartitions;
        TMaybe<TSourceRecord> terminalRecord;
        THashSet<TSourceRecord> removed;
        auto removals = ObserveRemovedSourceRecords(env, "/Root/source", removed);
        auto writes = runtime.AddObserver<TEvPQ::TEvWrite>([&](TEvPQ::TEvWrite::TPtr& ev) {
            for (const auto& msg : ev->Get()->Msgs) {
                NKikimrPQClient::TDataChunk chunk;
                NKikimrReplication::TSchemaChange control;
                if (!chunk.ParseFromString(msg.Data) || !ParseChecksumControl(chunk.GetData(), control, format)) {
                    continue;
                }
                if (control.HasChecksumCheckpoint()) {
                    UNIT_ASSERT(msg.SchemaChangeVersion);
                    checkpointPartitions.insert(ev->GetRecipientRewrite());
                } else {
                    UNIT_ASSERT(!msg.SchemaChangeVersion);
                    resultPartitions.insert(ev->GetRecipientRewrite());
                    terminalRecord.ConstructInPlace(msg.SourceId, msg.SeqNo);
                }
            }
        });
        constexpr size_t overloads = 10;
        size_t attempts = 0;
        TString payload;
        TActorId proxy;
        TVector<TDuration> retryDelays;
        TTestActorRuntimeBase::TScheduledEventFilter previousFilter;
        previousFilter = runtime.SetScheduledEventFilter([&](auto& runtime, auto& ev, TDuration delay, TInstant& deadline) {
            if (ev->GetRecipientRewrite() == proxy && ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType) {
                retryDelays.push_back(delay);
            }
            return previousFilter(runtime, ev, delay, deadline);
        });
        Y_DEFER {
            runtime.SetScheduledEventFilter(previousFilter);
        };
        auto overload = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            const auto* request = dynamic_cast<const TEvDataShard::TEvPublishChecksumResult*>(ev->Get()->Ev.Get());
            if (request) {
                if (payload.empty()) {
                    payload = request->Record.GetResult().SerializeAsString();
                }
                UNIT_ASSERT_VALUES_EQUAL(request->Record.GetResult().SerializeAsString(), payload);
                proxy = ev->Sender;
                if (++attempts <= overloads) {
                    runtime.EnableScheduleForActor(ev->Sender);
                    auto reply = MakeHolder<TEvDataShard::TEvPublishChecksumResultResponse>();
                    reply->Record.SetStatus(Ydb::StatusIds::OVERLOADED);
                    runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, reply.Release(), 0, ev->Cookie));
                    ev.Reset();
                }
            }
        });
        const auto hash = env.RunCall([&] {
            return Publish(session, "/Root/source", "feed", 0);
        });
        runtime.WaitFor("checksum result acknowledgement", [&] {
            return terminalRecord && removed.contains(*terminalRecord);
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(checkpointPartitions.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(resultPartitions, checkpointPartitions);
        CheckResultOnEveryPartition(env, "/Root/source/feed", hash, 2, format);
        UNIT_ASSERT_VALUES_EQUAL(attempts, overloads + 1);
        UNIT_ASSERT_VALUES_EQUAL(retryDelays.size(), overloads);
        auto upper = TDuration::MilliSeconds(10);
        for (const auto delay : retryDelays) {
            UNIT_ASSERT_C(delay >= upper / 2 && delay <= upper, delay << " outside backoff range for " << upper);
            upper = Min(upper * 2, TDuration::Seconds(1));
        }

        // Keep overloading a fresh publication until its own deadline expires during backoff.
        attempts = 0;
        runtime.EnableScheduleForActor(runtime.GetLocalServiceId(MakeTxProxyID()));
        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        request->Record.SetDatabaseName("/Root");
        request->Record.SetExecTimeoutPeriod(100);
        auto* publish = request->Record.MutableTransaction()->MutablePublishChecksumResult();
        publish->SetTablePath("/Root/source");
        UNIT_ASSERT(publish->MutableResult()->ParseFromString(payload));
        const auto reply = env.Send<TEvTxUserProxy::TEvProposeTransactionStatus>(MakeTxProxyID(), request.Release());
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NTxProxy::TResultStatus::ExecTimeout);
        UNIT_ASSERT(attempts > 1 && attempts <= overloads);
        const auto attemptsAtTimeout = attempts;
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(attempts, attemptsAtTimeout);
    }

    void CreateKeyRangeChecksumFeed(TTestEnv & env, NYdb::NTable::TSession & session, const TString& name = "feed") {
        auto& runtime = env.GetRuntime();
        const auto feed =
            NYdb::NTable::TChangefeedDescription(name, NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json)
                .WithVirtualTimestamps()
                .WithResolvedTimestamps(TDuration::Seconds(1))
                .AddAttribute("__async_replication", R"({"supports_key_range_autopartitioning":true})");
        const auto created =
            runtime.WaitFuture(session.AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(feed)));
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto stream = env.GetDescription("/Root/source/" + name);
        UNIT_ASSERT_VALUES_EQUAL(
            stream.GetPathDescription().GetCdcStreamDescription().GetPartitioningMode(), NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange);
    }

    Y_UNIT_TEST(PublishToHashAndKeyRangeFeedsTogether) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        auto [client, session] = CreateChecksumSource(env, 2);
        CreateKeyRangeChecksumFeed(env, session);
        CreateSourceFeed(env, session, "audit");

        TVector<NKikimrTxDataShard::TEvPublishChecksumResult> requests;
        auto sends = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            if (const auto* request = dynamic_cast<const TEvDataShard::TEvPublishChecksumResult*>(ev->Get()->Ev.Get())) {
                requests.push_back(request->Record);
            }
        });
        THashSet<TActorId> checkpoints;
        THashSet<TActorId> results;
        THashMap<ui64, TActorId> rows;
        TString resultHash;
        auto writes = runtime.AddObserver<TEvPQ::TEvWrite>([&](auto& ev) {
            const auto partition = ev->GetRecipientRewrite();
            for (const auto& msg : ev->Get()->Msgs) {
                NKikimrPQClient::TDataChunk chunk;
                NJson::TJsonValue json;
                if (!chunk.ParseFromString(msg.Data) || !NJson::ReadJsonTree(chunk.GetData(), &json)) {
                    continue;
                }
                if (json.Has("checksum_checkpoint")) {
                    UNIT_ASSERT(msg.SchemaChangeVersion);
                    checkpoints.insert(partition);
                } else if (json.Has("checksum_result")) {
                    UNIT_ASSERT(!msg.SchemaChangeVersion);
                    UNIT_ASSERT(msg.ChoosePartitionKey.empty());
                    UNIT_ASSERT_VALUES_EQUAL(json["checksum_result"]["status"].GetString(), "SUCCESS");
                    resultHash = json["checksum_result"]["hash"].GetString();
                    results.insert(partition);
                } else if (json.Has("key") && !msg.ChoosePartitionKey.empty()) {
                    rows[json["key"][0].GetUInteger()] = partition;
                }
            }
        });
        TBlockEvents<TEvDataShard::TEvPublishChecksumResultResponse> acknowledgements(runtime);
        auto query = session.ExecuteDataQuery(
            "CHECKSUM TABLE source WITH (PUBLISH_TO_CHANGEFEEDS = ('feed', 'audit'))", NYdb::NTable::TTxControl::BeginTx().CommitTx());
        runtime.WaitFor("first shard enqueued the result", [&] {
            return !acknowledgements.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
        UNIT_ASSERT(!requests.front().GetKeyRangeFeedsOnly());
        UNIT_ASSERT_VALUES_EQUAL(requests.front().GetResult().GetMeta().StreamPathIdsSize(), 2);
        acknowledgements.Stop().Unblock();
        const auto published = runtime.WaitFuture(query);
        UNIT_ASSERT_C(published.IsSuccess(), published.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 2);
        UNIT_ASSERT(requests.back().GetKeyRangeFeedsOnly());
        auto expected = requests.front().GetResult();
        expected.MutableMeta()->ClearStreamPathIds();
        env.GetPathId("/Root/source/feed").ToProto(expected.MutableMeta()->AddStreamPathIds());
        UNIT_ASSERT_VALUES_EQUAL(requests.back().GetResult().SerializeAsString(), expected.SerializeAsString());
        NYdb::TResultSetParser row(published.GetResultSet(0));
        UNIT_ASSERT(row.TryNextRow());
        const TString hash(row.ColumnParser("hash").GetString());
        const auto write = runtime.WaitFuture(session.ExecuteDataQuery(
            "UPSERT INTO source (key, value) VALUES (1u, 'left'u), (3000000000u, 'right'u)", NYdb::NTable::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        runtime.WaitFor("checksum in both feeds and subsequent rows on both key ranges", [&] {
            return results.size() == 4 && checkpoints.size() == 4 && rows.size() == 2;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(results, checkpoints);
        UNIT_ASSERT_VALUES_EQUAL(resultHash, hash);
        UNIT_ASSERT_VALUES_UNEQUAL(rows.at(1), rows.at(3000000000u));
        UNIT_ASSERT(checkpoints.contains(rows.at(1)) && checkpoints.contains(rows.at(3000000000u)));
        CheckResultOnEveryPartition(env, "/Root/source/feed", hash, 2);
        CheckResultOnEveryPartition(env, "/Root/source/audit", hash, 2);

        requests.clear();
        const auto auditHash = env.RunCall([&] {
            return Publish(session, "/Root/source", "audit", 2);
        });
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
        UNIT_ASSERT(!requests.front().GetKeyRangeFeedsOnly());
        const auto audit = env.GetDescription("/Root/source/audit/streamImpl").GetPathDescription().GetPersQueueGroup();
        for (const auto& partition : audit.GetPartitions()) {
            runtime.WaitFor("both results in the hash partition", [&] {
                const auto records = ReadChecksumRecords(env, "/Root/source/audit", partition.GetPartitionId(), partition.GetTabletId());
                if (records.empty() || !records.back().HasChecksumResult() ||
                    records.back().GetChecksumResult().GetChecksum().GetRowCount() != 2) {
                    return false;
                }
                // Both producers have passed the second checkpoint. Only the first shard should have written the first hash-feed result.
                UNIT_ASSERT_VALUES_EQUAL(records.size(), 4);
                UNIT_ASSERT(records[2].HasChecksumCheckpoint());
                CheckPublishedResult(records[3], TRowVersion::FromProto(records[2].GetVersion()), auditHash);
                return true;
            }, TDuration::Seconds(30));
        }
    }

    Y_UNIT_TEST(RetryOnlyFailedShardDuringResultFanout) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        auto [client, session] = CreateChecksumSource(env, 3);
        CreateKeyRangeChecksumFeed(env, session);

        TActorId proxy;
        ui64 retryShard = 0;
        size_t attempts = 0;
        THashSet<ui64> healthyCookies;
        TBlockEvents<TEvDataShard::TEvPublishChecksumResultResponse> healthyReplies(runtime, [&](const auto& ev) {
            return ev->Recipient == proxy && healthyCookies.contains(ev->Cookie);
        });
        TBlockEvents<TEvents::TEvWakeup> retries(runtime, [&](const auto& ev) {
            return ev->Recipient == proxy && ev->Get()->Tag == 1;
        });
        auto sends = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            const auto* request = dynamic_cast<const TEvDataShard::TEvPublishChecksumResult*>(ev->Get()->Ev.Get());
            if (!request || !request->Record.GetKeyRangeFeedsOnly()) {
                return;
            }
            const auto shard = ev->Get()->TabletId;
            if (!retryShard) {
                retryShard = shard;
                proxy = ev->Sender;
                runtime.EnableScheduleForActor(proxy);
            }
            if (shard != retryShard) {
                healthyCookies.insert(ev->Cookie);
                return;
            }
            if (++attempts <= 2) {
                auto reply = MakeHolder<TEvDataShard::TEvPublishChecksumResultResponse>();
                reply->Record.SetStatus(attempts == 1 ? Ydb::StatusIds::OVERLOADED : Ydb::StatusIds::UNAVAILABLE);
                runtime.Send(new IEventHandle(proxy, ev->Recipient, reply.Release(), 0, ev->Cookie));
                ev.Reset();
            }
        });

        auto query = session.ExecuteDataQuery(
            "CHECKSUM TABLE source WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))", NYdb::NTable::TTxControl::BeginTx().CommitTx());
        runtime.WaitFor("healthy acknowledgement and overload retry", [&] {
            return !healthyReplies.empty() && !retries.empty();
        }, TDuration::Seconds(30));
        retries.Unblock(1);
        runtime.WaitFor("unavailable shard retry", [&] {
            return attempts == 2 && !retries.empty();
        }, TDuration::Seconds(30));
        healthyReplies.Stop().Unblock();
        retries.Stop().Unblock();

        const auto published = runtime.WaitFuture(query);
        UNIT_ASSERT_C(published.IsSuccess(), published.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(attempts, 3);
        UNIT_ASSERT_VALUES_EQUAL(healthyCookies.size(), 1);
    }

    Y_UNIT_TEST_QUAD(DropSelectedFeedAfterRevalidation, DropKeyRange, DuringFanout) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        auto [client, session] = CreateChecksumSource(env, 2);
        CreateKeyRangeChecksumFeed(env, session);
        if (DropKeyRange) {
            CreateKeyRangeChecksumFeed(env, session, "audit");
        } else {
            CreateSourceFeed(env, session, "audit");
        }
        auto ddl = CreateTableSession(env, client);

        TBlockEvents<TEvDataShard::TEvPublishChecksumResult> enqueue(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetKeyRangeFeedsOnly() == DuringFanout;
        });
        auto query = session.ExecuteDataQuery(
            "CHECKSUM TABLE source WITH (PUBLISH_TO_CHANGEFEEDS = ('feed', 'audit'))", NYdb::NTable::TTxControl::BeginTx().CommitTx());
        runtime.WaitFor("result enqueue after feed revalidation", [&] {
            return !enqueue.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(enqueue.front()->Get()->Record.GetResult().GetStatus(), Ydb::StatusIds::SUCCESS);

        const auto dropped =
            runtime.WaitFuture(ddl.AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendDropChangefeeds("audit")));
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        enqueue.Stop().Unblock();

        const auto published = runtime.WaitFuture(query);
        UNIT_ASSERT_C(published.IsSuccess(), published.GetIssues().ToString());
        NYdb::TResultSetParser row(published.GetResultSet(0));
        UNIT_ASSERT(row.TryNextRow());
        CheckResultOnEveryPartition(env, "/Root/source/feed", TString(row.ColumnParser("hash").GetString()), 2);
    }

    Y_UNIT_TEST(DroppedFeedPublishesFailureToEverySurvivingKeyRange) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        auto [client, session] = CreateChecksumSource(env, 2);
        CreateKeyRangeChecksumFeed(env, session);
        CreateKeyRangeChecksumFeed(env, session, "audit");
        auto ddl = CreateTableSession(env, client);

        TBlockEvents<NChecksum::TEvResult> scan(runtime);
        auto query = session.ExecuteDataQuery(
            "CHECKSUM TABLE source WITH (PUBLISH_TO_CHANGEFEEDS = ('feed', 'audit'))", NYdb::NTable::TTxControl::BeginTx().CommitTx());
        runtime.WaitFor("checksum scan before feed revalidation", [&] {
            return !scan.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(scan.front()->Get()->Status, Ydb::StatusIds::SUCCESS);
        const auto dropped =
            runtime.WaitFuture(ddl.AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendDropChangefeeds("audit")));
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        scan.Stop().Unblock();

        const auto published = runtime.WaitFuture(query);
        UNIT_ASSERT_VALUES_EQUAL_C(published.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED, published.GetIssues().ToString());
        const TString path = "/Root/source/feed";
        const auto topic = env.GetDescription(path + "/streamImpl").GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(topic.PartitionsSize(), 2);
        for (const auto& partition : topic.GetPartitions()) {
            runtime.WaitFor("terminal failure in surviving partition", [&] {
                const auto records = ReadChecksumRecords(env, path, partition.GetPartitionId(), partition.GetTabletId());
                if (records.size() < 2) {
                    return false;
                }
                UNIT_ASSERT(records.front().HasChecksumCheckpoint());
                const auto& terminal = records.back();
                UNIT_ASSERT(terminal.HasChecksumResult());
                UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(terminal.GetVersion()), TRowVersion::FromProto(records.front().GetVersion()));
                UNIT_ASSERT_VALUES_EQUAL(terminal.GetChecksumResult().GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
                UNIT_ASSERT(!terminal.GetChecksumResult().HasChecksum());
                return true;
            }, TDuration::Seconds(30));
        }
    }

    void RepartitionSource(TTestEnv & env, NKikimrSchemeOp::TSplitMergeTablePartitions partitions) {
        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto* modify = request->Record.MutableTransaction()->MutableModifyScheme();
        modify->SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);
        partitions.SetTablePath("/Root/source");
        *modify->MutableSplitMergeTablePartitions() = std::move(partitions);
        const auto response = env.Send<TEvTxUserProxy::TEvProposeTransactionStatus>(MakeTxProxyID(), request.Release());
        UNIT_ASSERT_VALUES_EQUAL_C(
            response->Get()->Record.GetStatus(), NTxProxy::TResultStatus::ExecInProgress, response->Get()->Record.DebugString());
        env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(
            env.GetSchemeshardId("/Root/source"), new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(response->Get()->Record.GetTxId()));
    }

    Y_UNIT_TEST(DropSelectedFeedAfterLostAckAndSourceMerge) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        SetSplitMergePartCountLimit(&runtime, -1);
        auto [client, session] = CreateChecksumSource(env, 2);
        const auto allowMerge =
            runtime.WaitFuture(session.ExecuteSchemeQuery("ALTER TABLE source SET (AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1)"));
        UNIT_ASSERT_C(allowMerge.IsSuccess(), allowMerge.GetIssues().ToString());
        CreateKeyRangeChecksumFeed(env, session);
        CreateKeyRangeChecksumFeed(env, session, "audit");
        auto ddl = CreateTableSession(env, client);

        const auto table = env.GetDescription("/Root/source");
        NKikimrSchemeOp::TSplitMergeTablePartitions merge;
        for (const auto& partition : table.GetPathDescription().GetTablePartitions()) {
            merge.AddSourceTabletId(partition.GetDatashardId());
        }
        UNIT_ASSERT_VALUES_EQUAL(merge.SourceTabletIdSize(), 2);

        TBlockEvents<TEvDataShard::TEvPublishChecksumResultResponse> replies(runtime);
        auto query = session.ExecuteDataQuery(
            "CHECKSUM TABLE source WITH (PUBLISH_TO_CHANGEFEEDS = ('feed', 'audit'))", NYdb::NTable::TTxControl::BeginTx().CommitTx());
        runtime.WaitFor("first shard committed the result", [&] {
            return !replies.empty();
        }, TDuration::Seconds(30));
        const auto& ack = replies.Stop().front();
        UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        const auto proxy = ack->Recipient;
        runtime.EnableScheduleForActor(proxy);
        TBlockEvents<TEvents::TEvWakeup> retry(runtime, [proxy](const auto& ev) {
            return ev->Recipient == proxy && ev->Get()->Tag == 1;
        });
        runtime.Send(
            new IEventHandle(proxy, ack->Sender, new TEvPipeCache::TEvDeliveryProblem(merge.GetSourceTabletId(0), false), 0, ack->Cookie));
        runtime.WaitFor("retry after lost first acknowledgement", [&] {
            return !retry.empty();
        }, TDuration::Seconds(30));

        RepartitionSource(env, std::move(merge));
        const auto dropped =
            runtime.WaitFuture(ddl.AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendDropChangefeeds("audit")));
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        retry.Stop().Unblock();

        const auto published = runtime.WaitFuture(query);
        UNIT_ASSERT_C(published.IsSuccess(), published.GetIssues().ToString());
        NYdb::TResultSetParser row(published.GetResultSet(0));
        UNIT_ASSERT(row.TryNextRow());
        CheckResultOnEveryPartition(env, "/Root/source/feed", TString(row.ColumnParser("hash").GetString()), 2);
    }

    void CheckResultRetryAfterLostReply(bool merge) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        // Allow the explicit split before the first periodic shard stats report.
        SetSplitMergePartCountLimit(&runtime, -1);
        auto [client, session] = CreateChecksumSource(env);
        CreateSourceFeed(env, session);

        THashSet<std::pair<TString, ui64>> terminalWrites;
        bool rowDelivered = false;
        auto writes = runtime.AddObserver<TEvPQ::TEvWrite>([&](TEvPQ::TEvWrite::TPtr& ev) {
            for (const auto& msg : ev->Get()->Msgs) {
                NKikimrPQClient::TDataChunk chunk;
                NJson::TJsonValue json;
                if (chunk.ParseFromString(msg.Data) && NJson::ReadJsonTree(chunk.GetData(), &json)) {
                    if (json.Has("checksum_result")) {
                        terminalWrites.emplace(msg.SourceId, msg.SeqNo);
                    }
                    rowDelivered |= json.Has("key");
                }
            }
        });
        TEvPipeCache::TEvForward::TPtr first, retry;
        bool holdRetry = false;
        TVector<ui64> attempts;
        TString payload;
        auto forwards = runtime.AddObserver<TEvPipeCache::TEvForward>([&](TEvPipeCache::TEvForward::TPtr& ev) {
            const auto* request = dynamic_cast<const TEvDataShard::TEvPublishChecksumResult*>(ev->Get()->Ev.Get());
            if (!request) {
                return;
            }
            attempts.push_back(ev->Get()->TabletId);
            if (attempts.size() == 1) {
                runtime.EnableScheduleForActor(ev->Sender);
                payload = request->Record.GetResult().SerializeAsString();
                first = ev.Release();
            } else {
                UNIT_ASSERT_VALUES_EQUAL(request->Record.GetResult().SerializeAsString(), payload);
                if (holdRetry) {
                    holdRetry = false;
                    retry = ev.Release();
                }
            }
        });
        auto query = session.ExecuteDataQuery(
            "CHECKSUM TABLE source WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))", NYdb::NTable::TTxControl::BeginTx().CommitTx());
        runtime.WaitFor("result routed to original source shard", [&] {
            return bool(first);
        }, TDuration::Seconds(30));

        NKikimrSchemeOp::TSplitMergeTablePartitions split;
        split.AddSourceTabletId(attempts.front());
        split.AddSplitBoundary()->MutableKeyPrefix()->AddTuple()->MutableOptional()->SetUint32(10);
        RepartitionSource(env, std::move(split));

        size_t acknowledgements = 0;
        auto replies =
            runtime.AddObserver<TEvDataShard::TEvPublishChecksumResultResponse>([&](TEvDataShard::TEvPublishChecksumResultResponse::TPtr& ev) {
                if (ev->Get()->Record.GetStatus() == Ydb::StatusIds::SUCCESS && ++acknowledgements == 1) {
                    UNIT_ASSERT_UNEQUAL(attempts.front(), attempts.back());
                    // The child committed, but its pipe disconnected before the acknowledgement.
                    holdRetry = true;
                    runtime.Send(new IEventHandle(
                        ev->Recipient, ev->Sender, new TEvPipeCache::TEvDeliveryProblem(attempts.back(), false), 0, ev->Cookie));
                    ev.Reset();
                }
            });
        runtime.Send(first.Release());
        runtime.WaitFor("retry after lost result acknowledgement", [&] {
            return bool(retry);
        }, TDuration::Seconds(30));
        const auto publishingShard = retry->Get()->TabletId;
        if (merge) {
            // Deliver the unmarked sibling's snapshot first to exercise merge order.
            TEvDataShard::TEvSplitTransferSnapshot::TPtr delayed;
            bool siblingReceived = false;
            auto transfers = runtime.AddObserver<TEvDataShard::TEvSplitTransferSnapshot>([&](auto& ev) {
                if (ev->Get()->Record.GetSrcTabletId() != publishingShard) {
                    siblingReceived = true;
                    if (delayed) {
                        runtime.Send(delayed.Release());
                    }
                } else if (!siblingReceived) {
                    delayed = ev.Release();
                }
            });
            NKikimrSchemeOp::TSplitMergeTablePartitions children;
            const auto description = env.GetDescription("/Root/source");
            for (const auto& part : description.GetPathDescription().GetTablePartitions()) {
                children.AddSourceTabletId(part.GetDatashardId());
            }
            UNIT_ASSERT_VALUES_EQUAL(children.SourceTabletIdSize(), 2);
            RepartitionSource(env, std::move(children));
            UNIT_ASSERT(siblingReceived);
        } else {
            RebootTablet(runtime, publishingShard, env.GetSender());
        }
        runtime.Send(retry.Release());
        const auto result = runtime.WaitFuture(query);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(acknowledgements, 2);
        UNIT_ASSERT_VALUES_EQUAL(attempts.back() != publishingShard, merge);

        // This row follows every result enqueue on the same changefeed partition.
        const auto write = runtime.WaitFuture(
            session.ExecuteDataQuery("UPSERT INTO source (key, value) VALUES (1u, 'after'u)", NYdb::NTable::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        runtime.WaitFor("row following the terminal result", [&] {
            return rowDelivered;
        }, TDuration::Seconds(30));
        if (!merge) {
            UNIT_ASSERT_VALUES_EQUAL(terminalWrites.size(), 1);
        }
        NYdb::TResultSetParser row(result.GetResultSet(0));
        UNIT_ASSERT(row.TryNextRow());
        CheckResultOnEveryPartition(env, "/Root/source/feed", TString(row.ColumnParser("hash").GetString()), 1);
    }

    Y_UNIT_TEST(ResultRetriesAfterSourceShardSplitAndLostReply) {
        CheckResultRetryAfterLostReply(false);
    }

    Y_UNIT_TEST(ResultRetryAfterSourceShardMerge) {
        CheckResultRetryAfterLostReply(true);
    }

    Y_UNIT_TEST(FailureAfterCheckpointPublishesTerminalStatus) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        auto [client, session] = CreateChecksumSource(env);
        CreateSourceFeed(env, session);

        for (const bool cancel : { true, false }) {
            auto publishingSession = CreateTableSession(env, client);
            NChecksum::TEvSnapshot::TPtr checkpoint;
            auto paused = runtime.AddObserver<NChecksum::TEvSnapshot>([&](NChecksum::TEvSnapshot::TPtr& ev) {
                // The previous publication can still acknowledge its terminal record.
                if (ev->Get()->Snapshot) {
                    checkpoint = ev.Release();
                }
            });
            NKikimrChangeExchange::TCdcChecksumResult terminal;
            auto proposals = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](TEvTxUserProxy::TEvProposeTransaction::TPtr& ev) {
                const auto& control = ev->Get()->Record.GetTransaction();
                if (control.HasPublishChecksumResult()) {
                    terminal = control.GetPublishChecksumResult().GetResult();
                }
            });
            auto query = publishingSession.ExecuteDataQuery(
                "CHECKSUM TABLE source WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))", NYdb::NTable::TTxControl::BeginTx().CommitTx());
            runtime.WaitFor("published checkpoint", [&] {
                return bool(checkpoint);
            }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(checkpoint->Get()->Status, Ydb::StatusIds::SUCCESS);
            const auto snapshot = checkpoint->Get()->Snapshot;
            if (cancel) {
                const auto publisher = checkpoint->Recipient;
                bool cancelled = false;
                auto poison = runtime.AddObserver<TEvents::TEvPoison>([&](TEvents::TEvPoison::TPtr& ev) {
                    cancelled |= ev->Recipient == publisher;
                });
                auto close = publishingSession.Close();
                runtime.WaitFor("executor cancelled the publisher", [&] {
                    return cancelled;
                }, TDuration::Seconds(30));
                const auto closed = runtime.WaitFuture(close);
                UNIT_ASSERT_C(closed.IsSuccess(), closed.GetIssues().ToString());
            } else {
                // Recreate the same logical column with a new physical tag while the checkpoint is paused.
                for (const auto* ddl : { "ALTER TABLE source DROP COLUMN value", "ALTER TABLE source ADD COLUMN value Utf8" }) {
                    const auto altered = env.RunCall([&] {
                        return session.ExecuteSchemeQuery(ddl).GetValueSync();
                    });
                    UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
                }
            }
            paused.Remove();
            runtime.Send(checkpoint.Release());
            const auto result = runtime.WaitFuture(query);
            const auto status = cancel ? NYdb::EStatus::CANCELLED : NYdb::EStatus::PRECONDITION_FAILED;
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), status, result.GetIssues().ToString());
            runtime.WaitFor("terminal checksum record", [&] {
                return terminal.HasStatus();
            }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(terminal.GetStatus(), static_cast<Ydb::StatusIds::StatusCode>(status));
            UNIT_ASSERT_VALUES_EQUAL(terminal.GetMeta().GetSnapshotStep(), snapshot.Step);
            UNIT_ASSERT_VALUES_EQUAL(terminal.GetMeta().GetSnapshotTxId(), snapshot.TxId);
            UNIT_ASSERT(!terminal.HasChecksum());
        }
    }

    Y_UNIT_TEST(SchemaChangeAfterVerifiedScanPublishesOriginalResult) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        auto [client, session] = CreateChecksumSource(env);
        const auto write = runtime.WaitFuture(
            session.ExecuteDataQuery("UPSERT INTO source (key, value) VALUES (1u, 'before'u)", NYdb::NTable::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        CreateSourceFeed(env, session);

        auto ddlSession = CreateTableSession(env, client);
        TBlockEvents<TEvDataShard::TEvPublishChecksumResult> enqueue(runtime);
        auto query = session.ExecuteDataQuery(
            "CHECKSUM TABLE source WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))", NYdb::NTable::TTxControl::BeginTx().CommitTx());
        runtime.WaitFor("verified checksum ready to enqueue", [&] {
            return !enqueue.empty();
        }, TDuration::Seconds(30));
        const auto& verified = enqueue.front()->Get()->Record.GetResult();
        UNIT_ASSERT_VALUES_EQUAL(verified.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(verified.GetChecksum().GetRowCount(), 1);
        const TString hash = verified.GetChecksum().GetHash();
        const auto altered = runtime.WaitFuture(ddlSession.ExecuteSchemeQuery("ALTER TABLE source DROP COLUMN value"));
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
        enqueue.Stop().Unblock();

        const auto published = runtime.WaitFuture(query);
        UNIT_ASSERT_C(published.IsSuccess(), published.GetIssues().ToString());
        NYdb::TResultSetParser row(published.GetResultSet(0));
        UNIT_ASSERT(row.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(row.ColumnParser("hash").GetString(), hash);
        CheckResultOnEveryPartition(env, "/Root/source/feed", hash, 1);
    }

    Y_UNIT_TEST(CheckpointAcknowledgedAfterDeadlinePublishesTerminalTimeout) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        auto [client, session] = CreateChecksumSource(env);
        CreateSourceFeed(env, session);

        TBlockEvents<TEvDataShard::TEvProposeTransactionResult> committed(runtime, [](const auto& ev) {
            return ev->Get()->GetTxKind() == NKikimrTxDataShard::TX_KIND_SNAPSHOT && ev->Get()->IsComplete();
        });
        NKikimrChangeExchange::TCdcChecksumResult terminal;
        auto writes = runtime.AddObserver<TEvPQ::TEvWrite>([&](auto& ev) {
            for (const auto& msg : ev->Get()->Msgs) {
                NKikimrPQClient::TDataChunk chunk;
                NKikimrReplication::TSchemaChange control;
                if (chunk.ParseFromString(msg.Data) && ParseChecksumControl(chunk.GetData(), control) && control.HasChecksumResult()) {
                    terminal = control.GetChecksumResult();
                }
            }
        });

        const auto deadline = runtime.GetCurrentTime() + TDuration::Seconds(10);
        NChecksum::TSettings settings;
        settings.Database = "/Root";
        settings.Path = "/Root/source";
        settings.Deadline = deadline;
        runtime.EnableScheduleForActor(runtime.GetLocalServiceId(MakeTxProxyID()));
        const auto publisher = runtime.Register(NChecksum::PublishChecksum(env.GetSender(), std::move(settings), { "feed" }));
        runtime.EnableScheduleForActor(publisher);
        runtime.WaitFor("committed checkpoint", [&] {
            return !committed.empty();
        }, TDuration::Seconds(5));
        const auto& ack = committed.front()->Get()->Record;
        const TRowVersion version(ack.GetStep(), ack.GetTxId());

        runtime.SimulateSleep(deadline - runtime.GetCurrentTime() + TDuration::MilliSeconds(1));
        const auto reply = runtime.GrabEdgeEvent<NChecksum::TEvResult>(env.GetSender(), TDuration::Seconds(1));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT(!terminal.HasStatus());

        committed.Stop().Unblock();
        runtime.WaitFor("terminal timeout on the feed", [&] {
            return terminal.HasStatus();
        }, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(terminal.GetStatus(), Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion(terminal.GetMeta().GetSnapshotStep(), terminal.GetMeta().GetSnapshotTxId()), version);
        UNIT_ASSERT(!terminal.HasChecksum());
    }

    Y_UNIT_TEST(ScanTimeoutPublishesTerminalRecord) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        auto [client, session] = CreateChecksumSource(env);
        CreateSourceFeed(env, session);

        for (const bool scanTimesOutFirst : { true, false }) {
            const auto deadline = runtime.GetCurrentTime() + TDuration::Seconds(10);
            NChecksum::TSettings settings;
            settings.Database = "/Root";
            settings.Path = "/Root/source";
            settings.Deadline = deadline;
            TInstant retainUntil;
            auto proposals = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](auto& ev) {
                const auto& tx = ev->Get()->Record.GetTransaction();
                if (tx.GetCreateVolatileSnapshot().HasChecksumCheckpoint()) {
                    retainUntil = TInstant::MicroSeconds(tx.GetCreateVolatileSnapshot().GetChecksumCheckpoint().GetDeadlineUs());
                } else if (tx.HasPublishChecksumResult()) {
                    const auto budget = TDuration::MilliSeconds(ev->Get()->Record.GetExecTimeoutPeriod());
                    UNIT_ASSERT(budget && runtime.GetCurrentTime() + budget <= retainUntil);
                }
            });
            const auto publisher = runtime.Register(NChecksum::PublishChecksum(env.GetSender(), std::move(settings), { "feed" }));
            TRowVersion version = TRowVersion::Min();
            auto checkpoint = runtime.AddObserver<NChecksum::TEvSnapshot>([&](auto& ev) {
                if (ev->Recipient == publisher && ev->Get()->Snapshot) {
                    version = ev->Get()->Snapshot;
                }
            });
            TActorId scan;
            auto pauseScan = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](auto& ev) {
                const auto& entries = ev->Get()->Request->ResultSet;
                if (version && !scan && entries.size() == 1 && entries.front().Path == TVector<TString>{ "Root", "source" } &&
                    entries.front().Access == (NACLib::DescribeSchema | NACLib::SelectRow)) {
                    scan = ev->Sender;
                    ev.Reset();
                }
            });
            TEvPipeCache::TEvForward::TPtr pending;
            auto pauseResult = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
                if (dynamic_cast<const TEvDataShard::TEvPublishChecksumResult*>(ev->Get()->Ev.Get())) {
                    pending = ev.Release();
                }
            });
            NKikimrChangeExchange::TCdcChecksumResult terminal;
            auto writes = runtime.AddObserver<TEvPQ::TEvWrite>([&](auto& ev) {
                for (const auto& msg : ev->Get()->Msgs) {
                    NKikimrPQClient::TDataChunk chunk;
                    NKikimrReplication::TSchemaChange control;
                    if (chunk.ParseFromString(msg.Data) && ParseChecksumControl(chunk.GetData(), control) && control.HasChecksumResult()) {
                        terminal = control.GetChecksumResult();
                    }
                }
            });
            runtime.WaitFor("scan at the published checkpoint", [&] {
                return bool(scan);
            }, TDuration::Seconds(5));
            UNIT_ASSERT(retainUntil > deadline);
            runtime.AdvanceCurrentTime(deadline - runtime.GetCurrentTime() + TDuration::MilliSeconds(1));
            runtime.Send(new IEventHandle(scanTimesOutFirst ? scan : publisher, env.GetSender(), new TEvents::TEvWakeup()));
            runtime.WaitFor("timeout record routed to DataShard", [&] {
                return bool(pending);
            }, TDuration::Seconds(5));
            if (scanTimesOutFirst) {
                // The query deadline fires while the scan failure is being enqueued.
                runtime.Send(new IEventHandle(publisher, env.GetSender(), new TEvents::TEvWakeup()));
            }
            const auto reply = runtime.GrabEdgeEvent<NChecksum::TEvResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, Ydb::StatusIds::TIMEOUT);

            pauseResult.Remove();
            runtime.Send(pending.Release());
            runtime.WaitFor("terminal timeout on the feed", [&] {
                return terminal.HasStatus();
            }, TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(terminal.GetStatus(), Ydb::StatusIds::TIMEOUT);
            UNIT_ASSERT_VALUES_EQUAL(TRowVersion(terminal.GetMeta().GetSnapshotStep(), terminal.GetMeta().GetSnapshotTxId()), version);
            UNIT_ASSERT(!terminal.HasChecksum());
        }
    }

    void SplitChecksumTopic(TTestEnv & env, const TString& streamPath, ui32 partition, const TString& boundary) {
        auto split = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& modify = *split->Record.MutableTransaction()->MutableModifyScheme();
        modify.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup);
        modify.SetWorkingDir(streamPath);
        modify.SetAllowAccessToPrivatePaths(true);
        modify.MutableAlterPersQueueGroup()->SetName("streamImpl");
        auto& part = *modify.MutableAlterPersQueueGroup()->AddSplit();
        part.SetPartition(partition);
        part.SetSplitBoundary(boundary);
        const auto response = env.Send<TEvTxUserProxy::TEvProposeTransactionStatus>(MakeTxProxyID(), split.Release());
        UNIT_ASSERT_VALUES_EQUAL_C(
            response->Get()->Record.GetStatus(), NTxProxy::TResultStatus::ExecInProgress, response->Get()->Record.DebugString());
        env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(
            env.GetSchemeshardId(streamPath), new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(response->Get()->Record.GetTxId()));
    }

    Y_UNIT_TEST_TWIN(KeyRangeResultDeliveryAcrossTopicSplit, ParentCommitted) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        SetSplitMergePartCountLimit(&runtime, -1);
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        auto [client, session] = CreateChecksumSource(env);
        CreateKeyRangeChecksumFeed(env, session);
        const TString path = "/Root/source/feed";
        const auto initialTopic = env.GetDescription(path + "/streamImpl").GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(initialTopic.PartitionsSize(), 1);
        const auto parent = initialTopic.GetPartitions(0);

        // Both DataShards publish to the parent. After the topic splits, each intersects one child.
        NKikimrSchemeOp::TSplitMergeTablePartitions split;
        split.AddSourceTabletId(env.GetDescription("/Root/source").GetPathDescription().GetTablePartitions(0).GetDatashardId());
        split.AddSplitBoundary()->MutableKeyPrefix()->AddTuple()->MutableOptional()->SetUint32(10);
        RepartitionSource(env, std::move(split));

        TVector<TEvPersQueue::TEvRequest::TPtr> delayedWrites;
        TMaybe<TSourceRecord> lostAck;
        THashSet<TSourceRecord> parentWrites;
        THashSet<TSourceRecord> removed;
        auto removals = ObserveRemovedSourceRecords(env, "/Root/source", removed);
        auto writes = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            const auto& part = ev->Get()->Record.GetPartitionRequest();
            if (static_cast<ui32>(part.GetPartition()) != parent.GetPartitionId()) {
                return;
            }
            for (const auto& cmd : part.GetCmdWrite()) {
                NKikimrPQClient::TDataChunk chunk;
                NKikimrReplication::TSchemaChange control;
                if (!cmd.HasData() || !chunk.ParseFromString(cmd.GetData()) || !ParseChecksumControl(chunk.GetData(), control) ||
                    !control.HasChecksumResult()) {
                    continue;
                }
                parentWrites.emplace(cmd.GetSourceId(), cmd.GetSeqNo());
                if (!ParentCommitted) {
                    delayedWrites.emplace_back(ev.Release());
                }
                return;
            }
        });
        auto acks = runtime.AddObserver<NPQ::TEvPartitionWriter::TEvWriteResponse>([&](auto& ev) {
            if (ParentCommitted && ev->Get()->IsSuccess()) {
                for (const auto& ack : ev->Get()->Record.GetPartitionResponse().GetCmdWriteResult()) {
                    const TSourceRecord record{ ack.GetSourceId(), ack.GetSeqNo() };
                    if (parentWrites.contains(record) && (!lostAck || *lostAck == record)) {
                        lostAck = record;
                        ev.Reset();
                        return;
                    }
                }
            }
        });
        const auto hash = env.RunCall([&] {
            return Publish(session, "/Root/source", "feed", 0);
        });
        runtime.WaitFor("both source shards attempted the parent result", [&] {
            return parentWrites.size() == 2 && (!ParentCommitted || (lostAck && AnyOf(parentWrites, [&](const auto& record) {
                return record != *lostAck && removed.contains(record);
            })));
        }, TDuration::Seconds(30));
        const auto before = ReadChecksumRecords(env, path, parent.GetPartitionId(), parent.GetTabletId());
        UNIT_ASSERT(!before.empty());
        UNIT_ASSERT(before.front().HasChecksumCheckpoint());
        const auto original = TRowVersion::FromProto(before.front().GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(before.size() > 1, ParentCommitted);
        for (size_t i = 1; i < before.size(); ++i) {
            CheckPublishedResult(before[i], original, hash);
        }
        SplitChecksumTopic(env, path, parent.GetPartitionId(), TSerializedCellVec::Serialize(TVector<TCell>{ TCell::Make<ui32>(10) }));
        writes.Remove();
        acks.Remove();
        for (auto& ev : delayedWrites) {
            runtime.Send(ev.Release());
        }
        // Recover outstanding broadcasts from the DataShard queues.
        RebootTablet(runtime, parent.GetTabletId(), env.GetSender());
        const auto shards = env.GetDescription("/Root/source").GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        for (const auto& shard : shards) {
            RebootTablet(runtime, shard.GetDatashardId(), env.GetSender());
        }
        const auto topic = env.GetDescription(path + "/streamImpl").GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(topic.PartitionsSize(), 3);
        const auto write = runtime.WaitFuture(
            session.ExecuteDataQuery("UPSERT INTO source (key, value) VALUES (1u, 'after'u)", NYdb::NTable::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto secondHash = env.RunCall([&] {
            return Publish(session, "/Root/source", "feed", 1);
        });
        for (const auto& partition : topic.GetPartitions()) {
            if (partition.GetPartitionId() == parent.GetPartitionId()) {
                continue;
            }
            runtime.WaitFor("both publications settled on child", [&] {
                const auto records = ReadChecksumRecords(env, path, partition.GetPartitionId(), partition.GetTabletId());
                bool originalResult = false;
                bool subsequentResult = false;
                TRowVersion nextCheckpoint = TRowVersion::Min();
                for (const auto& record : records) {
                    const auto version = TRowVersion::FromProto(record.GetVersion());
                    if (record.HasChecksumCheckpoint()) {
                        if (version > original) {
                            nextCheckpoint = version;
                        }
                        continue;
                    }
                    if (version == original) {
                        originalResult = true;
                        CheckPublishedResult(record, original, hash);
                    } else {
                        subsequentResult = true;
                        CheckPublishedResult(record, nextCheckpoint, secondHash);
                    }
                }
                return subsequentResult && (ParentCommitted || originalResult);
            }, TDuration::Seconds(30));
        }
    }

    Y_UNIT_TEST(CheckpointAcrossTopicSplit) {
        auto flags = ChecksumFlags();
        flags.FeatureFlags.SetEnableTopicAutopartitioningForReplication(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags, true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        THashSet<ui64> workers;
        auto starts = runtime.AddObserver<TEvService::TEvRunWorker>([&](auto& ev) {
            workers.insert(TWorkerId::Parse(ev->Get()->Record.GetWorker()).WorkerId());
        });
        const auto info = StartReplication(env, 1, "root@builtin", false, false, NKikimrSchemeOp::EIndexTypeGlobal, false, true, {}, 2);
        runtime.WaitFor("both original workers", [&] {
            return workers.contains(0) && workers.contains(1);
        }, TDuration::Minutes(1));
        const auto description = DescribeReplication(env, info);
        const TString feed = description->Get()->Record.GetTargets(0).GetSrcStreamName();
        const TString feedPath = "/Root/table1/" + feed;
        runtime.WaitFor("initial scan complete", [&] {
            return env.GetDescription(feedPath).GetPathDescription().GetCdcStreamDescription().GetState() ==
                   NKikimrSchemeOp::ECdcStreamStateReady;
        }, TDuration::Minutes(1));
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        auto write = [&](const TString& values) {
            const auto response = env.RunCall([&] {
                return session
                    .ExecuteDataQuery("UPSERT INTO table1 (key, value) VALUES " + values, NYdb::NTable::TTxControl::BeginTx().CommitTx())
                    .GetValueSync();
            });
            UNIT_ASSERT_C(response.IsSuccess(), response.GetIssues().ToString());
        };
        write("(1u, 'before'), (4000000000u, 'before')");

        // Hold one producer's vote so the parent splits before it can emit the checkpoint.
        TVector<TEvPersQueue::TEvRequest::TPtr> delayedWrites;
        TString firstProducer;
        auto writes = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            const auto& part = ev->Get()->Record.GetPartitionRequest();
            if (part.GetPartition() != 0) {
                return;
            }
            const auto cmd = FindIf(part.GetCmdWrite(), [](const auto& write) {
                return write.HasSchemaChange();
            });
            if (cmd == part.GetCmdWrite().end()) {
                return;
            }
            if (firstProducer.empty()) {
                firstProducer = cmd->GetSourceId();
            }
            if (cmd->GetSourceId() != firstProducer) {
                delayedWrites.emplace_back(ev.Release());
            }
        });

        THashSet<ui64> reported;
        auto reports = runtime.AddObserver<TEvService::TEvSchemaChangeReport>([&](auto& ev) {
            const auto& report = ev->Get()->Record;
            if (report.HasWorker() && report.GetSchema().HasChecksumCheckpoint()) {
                reported.insert(TWorkerId::Parse(report.GetWorker()).WorkerId());
            }
        });

        const auto publishedHash = env.RunCall([&] {
            return Publish(session, "/Root/table1", feed, 2);
        });
        runtime.WaitFor("checkpoint held across the split", [&] {
            return reported.contains(1) && !delayedWrites.empty();
        }, TDuration::Seconds(30));
        SplitChecksumTopic(env, feedPath, 0, TString(1, '\x40'));
        write("(1u, 'after'), (2u, 'after'), (4000000000u, 'after'), (4000000001u, 'after')");
        writes.Remove();
        for (auto& ev : delayedWrites) {
            runtime.Send(ev.Release());
        }
        auto waitForMatch = [&](const TString& hash, ui64 count) {
            runtime.WaitFor("destination checksum at the published snapshot", [&] {
                const auto desc = DescribeReplication(env, info);
                UNIT_ASSERT_C(!desc->Get()->Record.GetState().HasError(), desc->Get()->Record.DebugString());
                const auto& status = desc->Get()->Record.GetTargets(0).GetChecksumStatus();
                UNIT_ASSERT_C(!status.has_finished_at() || status.status() == Ydb::StatusIds::SUCCESS, status.DebugString());
                for (const auto& result : status.last_results()) {
                    if (result.source().hash() == hash) {
                        UNIT_ASSERT_C(result.matches(), status.DebugString());
                        UNIT_ASSERT_VALUES_EQUAL(result.destination().row_count(), count);
                        UNIT_ASSERT_VALUES_EQUAL(result.destination().hash(), hash);
                        return true;
                    }
                }
                return false;
            }, TDuration::Minutes(2));
        };
        waitForMatch(publishedHash, 2);
        UNIT_ASSERT(!reported.contains(0) && reported.contains(2) && reported.contains(3));
        const auto after = env.RunCall([&] {
            return Publish(session, "/Root/table1", feed, 4);
        });
        waitForMatch(after, 4);
    }

    void ReportAndCompleteChecksum(
        TTestEnv & env, ui64 controllerId, const TWorkerId& worker, const NKikimrReplication::TSchemaChange& control) {
        env.SendAsync(controllerId, MakeSchemaChangeReport(worker, control));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, controllerId, worker, control);
    }

    Y_UNIT_TEST(SourceFailureReleasesCollectingCheckpoint) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartReplication(env);
        const auto controller = ResolveTablet(runtime, info.ControllerId);
        TBlockEvents<TEvents::TEvWakeup> holdTimer(runtime, [&](const auto& ev) {
            return ev->Recipient == controller;
        });
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        const auto second = RegisterSecondWorkerAndCompleteSet(env, info.ControllerId, worker);
        auto control = Checkpoint();
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, control));
        const auto pending = DescribeReplication(env, info);
        UNIT_ASSERT(pending->Get()->Record.GetTargets(0).HasChecksumStatus());
        const auto& pendingStatus = pending->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT_VALUES_EQUAL(pendingStatus.status(), Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
        UNIT_ASSERT(!pendingStatus.has_finished_at());
        UNIT_ASSERT(!pendingStatus.last_results_size());
        // A failure reported by the second worker releases the first from its checkpoint.
        auto failure = control;
        SetResult(failure, Ydb::StatusIds::PRECONDITION_FAILED);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(second, failure));
        const auto grabReply = [&](const TWorkerId& id) {
            return runtime.GrabEdgeEventIf<TEvService::TEvSchemaChangeResult>(env.GetSender(), [&](const auto& ev) {
                return TWorkerId::Parse(ev->Get()->Record.GetWorker()) == id;
            }, TDuration::Seconds(10));
        };
        const auto resultReply = grabReply(second);
        UNIT_ASSERT(resultReply);
        UNIT_ASSERT(resultReply->Get()->Record.GetSchema().HasChecksumResult());
        const auto checkpointReply = grabReply(worker);
        UNIT_ASSERT(checkpointReply);
        UNIT_ASSERT(checkpointReply->Get()->Record.GetSchema().HasChecksumCheckpoint());
        CompleteSchemaChange(env, info.ControllerId, worker, control);
        const auto described = DescribeReplication(env, info);
        const auto& result = described->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT_VALUES_EQUAL(result.status(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT(!result.last_results_size());
    }

    Y_UNIT_TEST(SourceFailureBeforeCheckpointReport) {
        TEnv env{ ChecksumFlags() };
        const auto info = StartReplication(env);
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        RegisterSecondWorkerAndCompleteSet(env, info.ControllerId, worker);

        const auto checkpoint = Checkpoint();
        auto failure = checkpoint;
        SetResult(failure, Ydb::StatusIds::PRECONDITION_FAILED);
        ReportAndCompleteChecksum(env, info.ControllerId, worker, failure);
        ReportAndCompleteChecksum(env, info.ControllerId, worker, checkpoint);

        const auto described = DescribeReplication(env, info);
        const auto& status = described->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT(status.has_finished_at());
        UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT(!status.last_results_size());
    }

    Y_UNIT_TEST(SourceFailureDuringSnapshotAcquisition) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartReplication(env);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, { worker });
        env.SendAsync(info.ControllerId, new TEvPrivate::TEvCompleteWorkerSet(worker.ReplicationId(), worker.TargetId()));

        const auto controller = ResolveTablet(runtime, info.ControllerId);
        TBlockEvents<NChecksum::TEvSnapshot> holdSnapshot(runtime, [&](const auto& ev) {
            return ev->Recipient == controller;
        });
        const auto checkpoint = Checkpoint();
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, checkpoint));
        runtime.WaitFor("destination snapshot", [&] {
            return !holdSnapshot.empty();
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(holdSnapshot.front()->Get()->Status, Ydb::StatusIds::SUCCESS);
        const auto snapshot = holdSnapshot.front()->Get()->Snapshot;

        auto failure = checkpoint;
        SetResult(failure, Ydb::StatusIds::CANCELLED);
        ReportAndCompleteChecksum(env, info.ControllerId, worker, failure);
        const auto status = DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(status.has_finished_at());
        UNIT_ASSERT_VALUES_EQUAL(status.last_results_size(), 0);

        bool discarded = false;
        auto observeDiscard = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](auto& ev) {
            const auto& discard = ev->Get()->Record.GetTransaction().GetDiscardVolatileSnapshot();
            discarded |= discard.GetSnapshotStep() == snapshot.Step && discard.GetSnapshotTxId() == snapshot.TxId;
        });
        holdSnapshot.Stop().Unblock();
        const auto release = runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender(), TDuration::Seconds(10));
        UNIT_ASSERT(release);
        UNIT_ASSERT(release->Get()->Record.GetSchema().HasChecksumCheckpoint());
        CompleteSchemaChange(env, info.ControllerId, worker, checkpoint);
        runtime.WaitFor("discard of late destination snapshot", [&] {
            return discarded;
        }, TDuration::Seconds(30));
        const auto described = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(described->Get()->Record.GetTargets(0).GetChecksumStatus().SerializeAsString(), status.SerializeAsString());
    }

    Y_UNIT_TEST(RecoverPartiallyCollectedCheckpoint) {
        TEnv env{ ChecksumFlags() };
        const auto info = StartReplication(env);
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto first = TWorkerId::Parse(run->Get()->Record.GetWorker());
        const auto second = RegisterSecondWorkerAndCompleteSet(env, info.ControllerId, first);
        auto checkpoint = Checkpoint();
        auto result = checkpoint;
        auto* digest = SetResult(result, Ydb::StatusIds::SUCCESS).MutableChecksum();
        digest->SetRowCount(0);
        digest->SetHash("0000000000000000");
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(first, checkpoint));
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(first, checkpoint));
        constexpr ui32 CollectingPhase = 1;
        UNIT_ASSERT_VALUES_EQUAL(ReadSchemaBarrierPhase(env, info.ControllerId, first), CollectingPhase);
        RestartController(env, info.ControllerId);

        AttachWorkers(env, info.ControllerId, { first, second });
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(second, checkpoint));
        for (const auto& worker : { first, second }) {
            env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            CompleteSchemaChange(env, info.ControllerId, worker, checkpoint);
        }
        for (const auto& worker : { first, second }) {
            ReportAndCompleteChecksum(env, info.ControllerId, worker, result);
        }
        UNIT_ASSERT(WaitFor([&] {
            const auto description = DescribeReplication(env, info);
            const auto& status = description->Get()->Record.GetTargets(0).GetChecksumStatus();
            if (!status.last_results_size()) {
                UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
                return false;
            }
            UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(status.last_results_size(), 1);
            UNIT_ASSERT(status.last_results(0).matches());
            return true;
        }));

        const auto saved = DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetChecksumStatus().SerializeAsString();

        // Recover an Altering barrier whose checksum attempt is already finished.
        ReadControllerQuery(env.GetRuntime(), info.ControllerId, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Targets key '('('SchemaBarrierPhase (Uint8 '2))
                '('WorkerSetComplete (Bool 'false))))))
        ))", first.ReplicationId(), first.TargetId()));
        RestartController(env, info.ControllerId);
        WaitForAppliedSchemaBarrier(env, info.ControllerId, first);

        AttachWorkers(env, info.ControllerId, { first, second });
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(first, checkpoint, false, true));
        const auto completion = env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(
            env.GetSender(), TDuration::Seconds(10));
        UNIT_ASSERT(completion);
        UNIT_ASSERT(completion->Get()->Record.GetCompleted());

        const auto replayed = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(replayed->Get()->Record.GetTargets(0).GetChecksumStatus().SerializeAsString(), saved);
    }

    Y_UNIT_TEST_TWIN(ReplicaCheckWritesOnlyStateTransitions, SourceFirst) {
        const auto now = TInstant::Seconds(10);
        const TRowVersion version(100, 1);
        const TRowVersion snapshot(200, 2);
        TReplicaChecksumTable check(version, now + TDuration::Hours(1));
        const TReplicaChecksumMetadata meta;
        const NChecksum::TTableChecksum digest{ 3, "0000000000000042" };
        const TReplicaChecksumSourceResult source{ meta, Ydb::StatusIds::SUCCESS, digest, {} };

        check.RegisterCheckpoint(meta, now);
        check.RegisterDstSnapshotVersion(snapshot, now);
        if (SourceFirst) {
            check.RegisterSrcResult(source, now);
        } else {
            check.RegisterDstResult({ Ydb::StatusIds::SUCCESS, digest, {} }, now);
            UNIT_ASSERT(check.ReleaseSnapshotIfReady() == snapshot);
        }
        const auto pending = check.ExtractChanges();
        UNIT_ASSERT(pending.Updated && !pending.Finished);

        const auto checkState = TReplicaChecksumTableProtoConverter::SerializeCheck(check);
        check = TReplicaChecksumTableProtoConverter::RestoreCheck(version, checkState);
        check.RegisterCheckpoint(meta, now);
        check.RegisterDstSnapshotVersion(snapshot, now);
        if (SourceFirst) {
            check.RegisterSrcResult(source, now);
            UNIT_ASSERT(!check.ExtractChanges().Updated);
            check.RegisterDstResult({ Ydb::StatusIds::SUCCESS, digest, {} }, now);
        } else {
            UNIT_ASSERT(!check.ReleaseSnapshotIfReady());
            UNIT_ASSERT(!check.ExtractChanges().Updated);
            check.RegisterSrcResult(source, now);
        }
        const auto finished = check.ExtractChanges();
        UNIT_ASSERT(finished.Updated && finished.Finished);
        UNIT_ASSERT(check.GetVerdict() == EChecksumVerdict::Match);

        check.Fail(Ydb::StatusIds::PRECONDITION_FAILED, "late failure", now);
        UNIT_ASSERT(!check.ExtractChanges().Updated);
        if (SourceFirst) {
            UNIT_ASSERT(check.ReleaseSnapshotIfReady() == snapshot);
            const auto released = check.ExtractChanges();
            UNIT_ASSERT(released.Updated && !released.Finished);
        }
        const auto comparison = TReplicaChecksumTableProtoConverter::SerializeComparison(check);
        const auto history = TReplicaChecksumTableProtoConverter::RestoreComparison(version, comparison);
        UNIT_ASSERT(history.GetVerdict() == EChecksumVerdict::Match);
        UNIT_ASSERT(history.GetDstSnapshotVersion() == snapshot);
        UNIT_ASSERT(history.GetDstChecksum() == digest);
        UNIT_ASSERT(history.GetSrcChecksum() == digest);
        UNIT_ASSERT(!history.HasRetainedSnapshot());
    }

    Y_UNIT_TEST(ConflictingSourceResultAfterRestart) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        const auto info = StartReplication(env);
        auto& runtime = env.GetRuntime();
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, { worker });
        env.SendAsync(info.ControllerId, new TEvPrivate::TEvCompleteWorkerSet(worker.ReplicationId(), worker.TargetId()));
        TBlockEvents<NChecksum::TEvResult> holdLocalResult(runtime);
        auto control = Checkpoint();
        ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        auto& source = SetResult(control, Ydb::StatusIds::SUCCESS);
        source.MutableMeta()->SetTableSchemaVersion(1);
        source.MutableChecksum()->SetHash("0000000000000000");
        ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        const auto pending = DescribeReplication(env, info);
        UNIT_ASSERT(!pending->Get()->Record.GetTargets(0).GetChecksumStatus().has_finished_at());

        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, { worker });
        source.MutableMeta()->SetTableSchemaVersion(2);
        ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        const auto failed = DescribeReplication(env, info);
        const auto& status = failed->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_VALUES_EQUAL(status.issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(status.issues(0).message(), "Conflicting duplicate checksum result");
        UNIT_ASSERT_VALUES_EQUAL(status.last_results_size(), 0);
    }

    Y_UNIT_TEST_TWIN(StateSwitchAbortsDestinationScan, Done) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto info = StartReplication(env);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        env.SendAsync(info.ControllerId, new TEvPrivate::TEvCompleteWorkerSet(worker.ReplicationId(), worker.TargetId()));

        auto control = Checkpoint();
        ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        SetResult(control, Ydb::StatusIds::SUCCESS).MutableChecksum()->SetHash("0000000000000000");
        ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        runtime.WaitFor("first completed comparison", [&] {
            return DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetChecksumStatus().last_results_size() == 1;
        }, TDuration::Seconds(10));

        const auto controller = ResolveTablet(runtime, info.ControllerId);
        TBlockEvents<NChecksum::TEvResult> holdScan(runtime, [&](const auto& ev) { return ev->Recipient == controller; });
        control = Checkpoint(100, 20);
        ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        SetResult(control, Ydb::StatusIds::SUCCESS).MutableChecksum()->SetHash("0000000000000000");
        ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        runtime.WaitFor("destination scan", [&] { return !holdScan.empty(); }, TDuration::Seconds(10));

        auto request = MakeHolder<TEvController::TEvAlterReplication>();
        info.PathId.ToProto(request->Record.MutablePathId());
        request->Record.MutableConfig()->CopyFrom(info.Config);
        request->Record.MutableConfig()->MutableSrcConnectionParams()->MutableOAuthToken()->SetToken("root@builtin");
        request->Record.MutableOperationId()->SetTxId(1000);
        if (Done) {
            request->Record.MutableSwitchState()->MutableDone()->SetFailoverMode(NKikimrReplication::TReplicationState::TDone::FAILOVER_MODE_FORCE);
        } else {
            request->Record.MutableSwitchState()->MutablePaused();
        }
        const auto reply = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(10)));
        env.SendAsync(info.ControllerId, new TEvService::TEvWorkerStatus(worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED));
        runtime.WaitFor("replication state switch", [&] {
            const auto description = DescribeReplication(env, info);
            const auto& state = description->Get()->Record.GetState();
            return Done ? state.HasDone() : state.HasPaused();
        }, TDuration::Seconds(30));

        holdScan.Stop().Unblock();
        RestartController(env, info.ControllerId);
        const auto description = DescribeReplication(env, info);
        const auto& status = description->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT(status.has_finished_at());
        UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::ABORTED);
        UNIT_ASSERT_VALUES_EQUAL(status.last_results_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(status.last_results(0).source_snapshot().tx_id(), 10);
    }

    Y_UNIT_TEST(DisabledControlsAdvanceWithoutAlteringSchema) {
        TEnv env;
        const auto info = StartReplication(env);
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        auto control = Checkpoint();
        ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        SetResult(control, Ydb::StatusIds::CANCELLED);
        ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 2);
        const auto described = DescribeReplication(env, info);
        UNIT_ASSERT(!described->Get()->Record.GetState().HasError());
        UNIT_ASSERT_VALUES_EQUAL(described->Get()->Record.GetTargets(0).GetChecksumStatus().status(), Ydb::StatusIds::UNSUPPORTED);
    }

    Y_UNIT_TEST_TWIN(RowEmptyComparison, matches) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        const auto info = StartReplication(env);
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, { worker });
        env.SendAsync(info.ControllerId, new TEvPrivate::TEvCompleteWorkerSet(worker.ReplicationId(), worker.TargetId()));
        auto expectCounters = [&](ui64 inProgress, ui64 ok, ui64 mismatches, ui64 failures) {
            const auto response = env.Send<TEvTablet::TEvGetCountersResponse>(
                info.ControllerId, new TEvTablet::TEvGetCounters());
            const auto& app = response->Get()->Record.GetTabletCounters().GetAppCounters();
            THashMap<TString, ui64> counters;
            for (const auto& counter : app.GetSimpleCounters()) {
                counters.emplace(counter.GetName(), counter.GetValue());
            }
            for (const auto& counter : app.GetCumulativeCounters()) {
                counters.emplace(counter.GetName(), counter.GetValue());
            }
            UNIT_ASSERT_VALUES_EQUAL(counters.at("ReplicationController/TableChecksumInProgress"), inProgress);
            UNIT_ASSERT_VALUES_EQUAL(counters.at("ReplicationController/TableChecksumOk"), ok);
            UNIT_ASSERT_VALUES_EQUAL(counters.at("ReplicationController/TableChecksumMismatch"), mismatches);
            UNIT_ASSERT_VALUES_EQUAL(counters.at("ReplicationController/TableChecksumFailures"), failures);
        };
        expectCounters(0, 0, 0, 0);
        auto control = Checkpoint();
        ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        // A new attempt may reach the destination before an earlier result.
        // It owns the latest status, but must not hide a completed comparison.
        // Distinct checkpoints can share a plan step; the transaction ID is part of the identity.
        auto next = Checkpoint(100, 20);
        ReportAndCompleteChecksum(env, info.ControllerId, worker, next);
        expectCounters(2, 0, 0, 0);
        // Deliver the source result after workers are released. The local read
        // is free to finish on either side of this arrival.
        auto result = control;
        auto* digest = SetResult(result, Ydb::StatusIds::SUCCESS).MutableChecksum();
        digest->SetRowCount(matches ? 0 : 1);
        digest->SetHash("0000000000000000");
        ReportAndCompleteChecksum(env, info.ControllerId, worker, result);
        UNIT_ASSERT(WaitFor([&] {
            const auto description = DescribeReplication(env, info);
            const auto& status = description->Get()->Record.GetTargets(0).GetChecksumStatus();
            if (!status.last_results_size()) {
                UNIT_ASSERT_C(status.status() == Ydb::StatusIds::STATUS_CODE_UNSPECIFIED, status.DebugString());
                return false;
            }
            UNIT_ASSERT_VALUES_EQUAL(status.last_results(0).matches(), matches);
            UNIT_ASSERT_VALUES_EQUAL(status.last_results_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(status.last_results(0).source_snapshot().tx_id(), 10);
            UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
            return true;
        }));
        expectCounters(1, matches, !matches, 0);
        auto failure = next;
        SetResult(failure, Ydb::StatusIds::ABORTED);
        ReportAndCompleteChecksum(env, info.ControllerId, worker, failure);
        // Offset replay of the old result cannot replace a newer failure or
        // erase the last completed comparison.
        ReportAndCompleteChecksum(env, info.ControllerId, worker, result);
        const auto description = DescribeReplication(env, info);
        const auto& status = description->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::ABORTED);
        UNIT_ASSERT_VALUES_EQUAL(status.last_results_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(status.last_results(0).source_snapshot().tx_id(), 10);
        UNIT_ASSERT_VALUES_EQUAL(status.last_results(0).matches(), matches);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 2);
        expectCounters(0, matches, !matches, 1);

        // A newer pending attempt still exposes the last completed comparison.
        auto waiting = Checkpoint(100, 30);
        RegisterSecondWorkerAndCompleteSet(env, info.ControllerId, worker);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, waiting));
        const auto pending = DescribeReplication(env, info);
        const auto& pendingStatus = pending->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT_VALUES_EQUAL(pendingStatus.status(), Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
        UNIT_ASSERT(!pendingStatus.has_finished_at());
        UNIT_ASSERT_VALUES_EQUAL(pendingStatus.last_results_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pendingStatus.last_results(0).SerializeAsString(), status.last_results(0).SerializeAsString());
    }

    void CheckHistoryRetention(TMaybe<ui32> configuredLimit) {
        TEnv env(ChecksumFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        auto& config = runtime.GetAppData().ReplicationConfig;
        UNIT_ASSERT_VALUES_EQUAL(config.GetChecksumHistoryLimit(), 10);
        if (configuredLimit) {
            config.SetChecksumHistoryLimit(*configuredLimit);
        }
        const ui32 limit = config.GetChecksumHistoryLimit();
        const ui32 count = limit && limit < 10 ? limit + 2 : 11;
        const auto info = StartReplication(env);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, { worker });
        env.SendAsync(info.ControllerId, new TEvPrivate::TEvCompleteWorkerSet(worker.ReplicationId(), worker.TargetId()));
        auto readStatus = [&] {
            return DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetChecksumStatus();
        };

        struct TStoredCheckpoint {
            NKikimrReplicationController::TReplicaChecksumTable ReplicaChecksumTable;
            bool HasResult = false;
        };

        auto readCheckpoints = [&] {
            const auto reply = ReadControllerQuery(runtime, info.ControllerId, Sprintf(R"((
                (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('TargetId (Uint64 '%lu) (Uint64 '%lu))
                    '('SourceStep (Null) (Void)) '('SourceTxId (Null) (Void))))
                (return (AsList (SetResult 'Rows (SelectRange 'ChecksumResults range '('ReplicaChecksumTable 'Result) '())))))
            )", worker.ReplicationId(), worker.ReplicationId(), worker.TargetId(), worker.TargetId()));
            TVector<TStoredCheckpoint> checkpoints;
            for (const auto& row : reply.GetValue().GetStruct(0).GetOptional().GetStruct(0).GetList()) {
                auto& checkpoint = checkpoints.emplace_back();
                if (row.GetStruct(0).HasOptional()) {
                    UNIT_ASSERT(checkpoint.ReplicaChecksumTable.ParseFromString(row.GetStruct(0).GetOptional().GetBytes()));
                }
                checkpoint.HasResult = row.GetStruct(1).HasOptional();
            }
            return checkpoints;
        };
        auto report = [&](const NKikimrReplication::TSchemaChange& control) {
            ReportAndCompleteChecksum(env, info.ControllerId, worker, control);
        };
        const TVector<std::pair<TString, ui32>> algorithms = {
            {"CityHash64", 16}, {"CityHash128", 32}, {"Sha256", 64},
        };
        TVector<NKikimrReplication::TSchemaChange> results;
        for (ui32 txId = 1; txId <= count; ++txId) {
            auto control = Checkpoint(100, txId);
            const auto& [algorithm, digits] = algorithms[(txId - 1) % algorithms.size()];
            control.MutableChecksumCheckpoint()->MutableMeta()->SetAlgorithm(algorithm);
            report(control);
            auto* digest = SetResult(control, Ydb::StatusIds::SUCCESS).MutableChecksum();
            digest->SetHash(TString(digits, txId == count - 1 ? 'F' : '0'));
            digest->SetRowCount(txId < count - 1 ? 1 : 0);
            results.push_back(control);
        }

        // Finish and release all local reads before any source result, then recover.
        UNIT_ASSERT(WaitFor([&] {
            const auto rows = readCheckpoints();
            return rows.size() == count && AllOf(rows, [](const auto& row) {
                return !row.HasResult && row.ReplicaChecksumTable.GetLocalStatus() == Ydb::StatusIds::SUCCESS && row.ReplicaChecksumTable.GetDestinationSnapshotReleased();
            });
        }));
        const auto local = readCheckpoints();
        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, { worker });
        for (ui32 txId = count; txId > 0; --txId) {
            report(results[txId - 1]);
            const auto status = readStatus();
            const ui32 finished = count - txId + 1;
            UNIT_ASSERT_VALUES_EQUAL(status.last_results_size(), limit ? Min(limit, finished) : finished);
            for (int i = 0; i < status.last_results_size(); ++i) {
                const auto& result = status.last_results(i);
                const ui32 id = count - i;
                UNIT_ASSERT_VALUES_EQUAL(result.source_snapshot().plan_step(), 100);
                UNIT_ASSERT_VALUES_EQUAL(result.source_snapshot().tx_id(), id);
                UNIT_ASSERT_VALUES_EQUAL(result.algorithm(), algorithms[(id - 1) % algorithms.size()].first);
                UNIT_ASSERT_VALUES_EQUAL(result.matches(), id == count);
                const auto& source = results.at(id - 1).GetChecksumResult().GetChecksum();
                UNIT_ASSERT_VALUES_EQUAL(result.source().row_count(), source.GetRowCount());
                UNIT_ASSERT_VALUES_EQUAL(result.source().hash(), source.GetHash());
                const auto& destination = local.at(id - 1).ReplicaChecksumTable.GetDestinationChecksum();
                UNIT_ASSERT_VALUES_EQUAL(result.destination().row_count(), destination.GetRowCount());
                UNIT_ASSERT_VALUES_EQUAL(result.destination().hash(), destination.GetHash());
                UNIT_ASSERT(result.has_finished_at());
                const auto& snapshot = local.at(id - 1).ReplicaChecksumTable.GetDestinationSnapshot();
                UNIT_ASSERT(result.has_destination_snapshot());
                UNIT_ASSERT_VALUES_EQUAL(result.destination_snapshot().plan_step(), snapshot.GetStep());
                UNIT_ASSERT_VALUES_EQUAL(result.destination_snapshot().tx_id(), snapshot.GetTxId());
            }
        }
        const auto history = readStatus();
        auto failure = Checkpoint(100, count + 1);
        report(failure);
        SetResult(failure, Ydb::StatusIds::ABORTED).AddIssues()->set_message("Source checksum aborted");
        report(failure);
        const auto failed = readStatus();
        UNIT_ASSERT_VALUES_EQUAL(failed.status(), Ydb::StatusIds::ABORTED);
        UNIT_ASSERT(failed.has_finished_at());
        UNIT_ASSERT_VALUES_EQUAL(failed.issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(failed.issues(0).message(), "Source checksum aborted");
        UNIT_ASSERT_VALUES_EQUAL(failed.last_results_size(), history.last_results_size());
        for (int i = 0; i < history.last_results_size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(failed.last_results(i).SerializeAsString(), history.last_results(i).SerializeAsString());
        }
        const auto counters = env.Send<TEvTablet::TEvGetCountersResponse>(info.ControllerId, new TEvTablet::TEvGetCounters());
        THashMap<TString, ui64> values;
        for (const auto& counter : counters->Get()->Record.GetTabletCounters().GetAppCounters().GetSimpleCounters()) {
            values.emplace(counter.GetName(), counter.GetValue());
        }
        UNIT_ASSERT_VALUES_EQUAL(values.at("ReplicationController/TableChecksumOk"), 1);
        UNIT_ASSERT_VALUES_EQUAL(values.at("ReplicationController/TableChecksumMismatch"), 0);
        const auto saved = failed.SerializeAsString();
        report(results.front());
        RestartController(env, info.ControllerId);
        UNIT_ASSERT_VALUES_EQUAL(readStatus().SerializeAsString(), saved);

        config.SetChecksumHistoryLimit(2);
        RestartController(env, info.ControllerId);
        const auto trimmed = readStatus();
        UNIT_ASSERT_VALUES_EQUAL(trimmed.last_results_size(), limit == 1 ? 1 : 2);
        const auto trimmedStatus = trimmed.SerializeAsString();
        config.SetChecksumHistoryLimit(0);
        RestartController(env, info.ControllerId);
        UNIT_ASSERT_VALUES_EQUAL(readStatus().SerializeAsString(), trimmedStatus);
        env.SendAsync(info.ControllerId, new TEvents::TEvWakeup());
        UNIT_ASSERT(WaitFor([&] {
            const auto remaining = readCheckpoints();
            return remaining.size() == static_cast<size_t>(trimmed.last_results_size()) + 1 &&
                   remaining.back().ReplicaChecksumTable.GetCheckpoint().GetMeta().GetSnapshotTxId() == count + 1 && !remaining.back().HasResult &&
                   AllOf(remaining.begin(), remaining.end() - 1, [](const auto& row) {
                       return !row.ReplicaChecksumTable.HasCheckpoint() && row.HasResult;
                   });
        }));
        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, { worker });
        report(Checkpoint(100, 1));
        report(results.back());
        UNIT_ASSERT_VALUES_EQUAL(readStatus().SerializeAsString(), trimmedStatus);
        UNIT_ASSERT_VALUES_EQUAL(readCheckpoints().size(), trimmed.last_results_size() + 1);

        // A newer attempt makes the previous failure eligible for collection.
        failure.MutableVersion()->SetTxId(count + 2);
        failure.MutableChecksumResult()->MutableMeta()->SetSnapshotTxId(count + 2);
        report(failure);
        env.SendAsync(info.ControllerId, new TEvents::TEvWakeup());
        UNIT_ASSERT(WaitFor([&] {
            const auto remaining = readCheckpoints();
            return remaining.size() == static_cast<size_t>(trimmed.last_results_size()) + 1 && !remaining.back().ReplicaChecksumTable.HasCheckpoint() &&
                   remaining.back().ReplicaChecksumTable.GetSourceResult().GetMeta().GetSnapshotTxId() == count + 2;
        }));
    }

    Y_UNIT_TEST(HistoryDefaultLimit) {
        CheckHistoryRetention(Nothing());
    }

    Y_UNIT_TEST(HistorySingleResult) {
        CheckHistoryRetention(1);
    }

    Y_UNIT_TEST(HistoryUnlimited) {
        CheckHistoryRetention(0);
    }

    Y_UNIT_TEST(MissingSnapshotTableReportsSchemeError) {
        TEnv env;
        env.GetRuntime().Register(NChecksum::CreateSnapshot(env.GetSender(), "/Root", "/Root/missing",
            TInstant::Now() + TDuration::Minutes(1)));
        const auto result = env.GetRuntime().GrabEdgeEvent<NChecksum::TEvSnapshot>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, Ydb::StatusIds::SCHEME_ERROR);
    }

    void CheckCdcPublicationWithData(bool global, bool autoPartition = false) {
        auto flags = ChecksumFlags();
        flags.FeatureFlags.SetEnableTopicAutopartitioningForReplication(autoPartition);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        const auto info =
            StartReplication(env, 2, "root@builtin", global, false, NKikimrSchemeOp::EIndexTypeGlobal, false, true, {}, 2, TDuration::Hours(1));
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        TString feed;
        UNIT_ASSERT_C(WaitFor([&] {
            const auto description = DescribeReplication(env, info);
            UNIT_ASSERT_C(!description->Get()->Record.GetState().HasError(), description->Get()->Record.DebugString());
            UNIT_ASSERT(!description->Get()->Record.GetState().HasPaused());
            if (description->Get()->Record.TargetsSize() != 2 ||
                env.GetDescription("/Root/replica1").GetSchemeStatus() != NKikimrScheme::StatusSuccess ||
                env.GetDescription("/Root/replica2").GetSchemeStatus() != NKikimrScheme::StatusSuccess) {
                return false;
            }
            for (const auto& item : description->Get()->Record.GetTargets()) {
                if (item.GetSrcPath() == "/Root/table1") {
                    feed = item.GetSrcStreamName();
                }
                const auto stream = env.GetDescription(item.GetSrcPath() + "/" + item.GetSrcStreamName());
                if (stream.GetPathDescription().GetCdcStreamDescription().GetState() != NKikimrSchemeOp::ECdcStreamStateReady) {
                    return false;
                }
            }
            return true;
        }, 600), "Replication destinations and initial scans were not ready");

        const auto topic = env.GetDescription("/Root/table1/" + feed + "/streamImpl").GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(topic.GetPQTabletConfig().GetPartitionStrategy().GetPartitionStrategyType()),
            static_cast<int>(autoPartition || global ? NKikimrPQ::TPQTabletConfig::CAN_SPLIT : NKikimrPQ::TPQTabletConfig::DISABLED));

        const auto write = [&](ui32 key, const char* value) {
            // Touch both source shards and both tables in one transaction.
            const auto query = Sprintf(R"(
                UPSERT INTO `/Root/table1` (key, value) VALUES (%uu, '%s'), (%uu, '%s');
                UPSERT INTO `/Root/table2` (key, value) VALUES (%uu, '%s'), (%uu, '%s');
            )", key, value, Max<ui32>() - key, value, key, value, Max<ui32>() - key, value);
            UNIT_ASSERT_C(WaitFor([&] {
                const auto result = session.ExecuteDataQuery(query,
                    NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
                if (result.IsSuccess()) {
                    return true;
                }
                UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::ABORTED ||
                    result.GetStatus() == NYdb::EStatus::OVERLOADED, result.GetIssues().ToString());
                return false;
            }, 600), "Source transaction failed");
        };

        TRowVersion previousSnapshot = TRowVersion::Min();
        for (ui32 round = 1; round <= 2; ++round) {
            write(round, "before");
            const auto algorithm = round == 1 ? "CityHash128" : "Sha256";
            const auto publishedHash = Publish(session, "/Root/table1", feed, round * 2, algorithm);

            // Later writes must not enter the retained destination snapshot.
            write(round + 1, "after");
            UNIT_ASSERT_C(WaitFor([&] {
                const auto description = DescribeReplication(env, info);
                UNIT_ASSERT_C(!description->Get()->Record.GetState().HasError(), description->Get()->Record.DebugString());
                bool finished = false;
                for (const auto& item : description->Get()->Record.GetTargets()) {
                    if (item.GetDstPath() == "/Root/replica2") {
                        UNIT_ASSERT(!item.HasChecksumStatus());
                        continue;
                    }
                    if (!item.HasChecksumStatus()) {
                        continue;
                    }
                    const auto& status = item.GetChecksumStatus();
                    if (global) {
                        UNIT_ASSERT_VALUES_EQUAL_C(status.status(), Ydb::StatusIds::UNSUPPORTED, status.DebugString());
                        UNIT_ASSERT(!status.last_results_size());
                        UNIT_ASSERT_STRING_CONTAINS(status.DebugString(), "GLOBAL");
                        // Both rounds report UNSUPPORTED. Wait for this round's failure.
                        const auto counters = env.Send<TEvTablet::TEvGetCountersResponse>(info.ControllerId, new TEvTablet::TEvGetCounters());
                        const auto& app = counters->Get()->Record.GetTabletCounters().GetAppCounters();
                        finished = AnyOf(app.GetCumulativeCounters(), [round](const auto& counter) {
                            return counter.GetName() == "ReplicationController/TableChecksumFailures" && counter.GetValue() == round;
                        });
                        continue;
                    }
                    UNIT_ASSERT_C(status.status() == Ydb::StatusIds::STATUS_CODE_UNSPECIFIED ||
                        status.status() == Ydb::StatusIds::SUCCESS, status.DebugString());
                    if (status.last_results_size() < static_cast<int>(round)) {
                        continue;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(status.last_results_size(), round);
                    const auto& result = status.last_results(0);
                    const TRowVersion sourceSnapshot(result.source_snapshot().plan_step(), result.source_snapshot().tx_id());
                    UNIT_ASSERT(sourceSnapshot > previousSnapshot);
                    UNIT_ASSERT(result.destination_snapshot().plan_step() != 0);
                    UNIT_ASSERT_VALUES_EQUAL(result.algorithm(), algorithm);
                    UNIT_ASSERT_C(result.matches(), status.DebugString());
                    UNIT_ASSERT_VALUES_EQUAL(result.destination().row_count(), round * 2);
                    UNIT_ASSERT_VALUES_EQUAL(result.source().hash(), publishedHash);
                    UNIT_ASSERT_VALUES_EQUAL(result.destination().hash(), publishedHash);
                    previousSnapshot = sourceSnapshot;
                    finished = true;
                }
                return finished;
            }, 600), "CDC checkpoint did not finish: " << DescribeReplication(env, info)->Get()->Record.DebugString());
            if (global) {
                const auto read = session
                                      .ExecuteDataQuery("SELECT key FROM replica1; SELECT key FROM replica2;",
                                          NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SnapshotRO()).CommitTx())
                                      .GetValueSync();
                UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(read.GetResultSet(0).RowsCount(), read.GetResultSet(1).RowsCount());
            }
            if (autoPartition && round == 1) {
                SplitChecksumTopic(env, "/Root/table1/" + feed, 0, TString(1, '\x40'));
            }
        }
    }

    Y_UNIT_TEST(RowCdcPublicationWithData) {
        CheckCdcPublicationWithData(false);
    }

    Y_UNIT_TEST(RowSyncIndexChecksums) {
        auto flags = ChecksumFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAccessToIndexImplTables(true);
        TEnv source(flags);
        flags.FeatureFlags.SetEnableAccessToIndexImplTables(false);
        TEnv destination(flags);
        auto& runtime = destination.GetRuntime();
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), runtime.Register(CreateReplicationService()));
        auto sourceClient = CreateTableClient(source);
        auto sourceSession = CreateTableSession(source, sourceClient);
        auto destinationClient = CreateTableClient(destination);
        auto destinationSession = CreateTableSession(destination, destinationClient);
        const auto scheme = [](NYdb::NTable::TSession& session, const TString& query) {
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(sourceSession, R"(
            CREATE TABLE source (
                key Uint32, value Utf8, code Uint32, PRIMARY KEY (key),
                INDEX by_value GLOBAL SYNC ON (value),
                INDEX by_code GLOBAL UNIQUE SYNC ON (code)
            );
        )");
        scheme(destinationSession, Sprintf(R"(
            CREATE ASYNC REPLICATION replication FOR `/Root/source` AS `/Root/replica` WITH (
                CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", INITIAL_SCAN = TRUE
            );
        )", source.GetEndpoint().c_str()));
        TReplicationTestInfo info;
        info.ControllerId = destination.GetDescription("/Root/replication").GetPathDescription().GetReplicationDescription().GetControllerId();
        info.PathId = destination.GetPathId("/Root/replication");

        const TString byValue = "/Root/source/by_value";
        const TString byCode = "/Root/source/by_code";
        ui64 droppedTarget = 0;
        THashMap<TString, TString> feeds;
        UNIT_ASSERT_C(WaitFor([&] {
            const auto description = DescribeReplication(destination, info);
            const auto& record = description->Get()->Record;
            UNIT_ASSERT_C(!record.GetState().HasError(), record.DebugString());
            for (const auto& item : record.GetTargets()) {
                const auto& index = item.GetSrcPath();
                if (index == byValue) {
                    droppedTarget = item.GetId();
                }
                if ((index == byValue || index == byCode) && item.HasSrcStreamName()) {
                    const auto stream = source.GetDescription(index + "/indexImplTable/" + item.GetSrcStreamName());
                    if (stream.GetPathDescription().GetCdcStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateReady) {
                        feeds[index] = item.GetSrcStreamName();
                    }
                }
            }
            return feeds.size() == 2;
        }, 600), DescribeReplication(destination, info)->Get()->Record.DebugString());

        const auto write = [&](const TString& query) {
            const auto result = sourceSession.ExecuteDataQuery(query, NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        write("UPSERT INTO source (key, value, code) VALUES (1u, 'old'u, 10u)");
        write("UPDATE source SET value = 'new'u, code = 11u WHERE key = 1u");
        const auto valueHash = Publish(sourceSession, byValue + "/indexImplTable", feeds.at(byValue), 1);
        write("UPSERT INTO source (key, value, code) VALUES (2u, 'new'u, 20u)");
        const auto codeHash = Publish(sourceSession, byCode + "/indexImplTable", feeds.at(byCode), 2);
        write("DELETE FROM source WHERE key = 1u");

        UNIT_ASSERT_C(WaitFor([&] {
            const auto description = DescribeReplication(destination, info);
            const auto& record = description->Get()->Record;
            UNIT_ASSERT_C(!record.GetState().HasError(), record.DebugString());
            size_t finished = 0;
            for (const auto& item : record.GetTargets()) {
                if (item.GetSrcPath() == "/Root/source") {
                    UNIT_ASSERT(!item.HasChecksumStatus());
                    continue;
                }
                const auto& status = item.GetChecksumStatus();
                UNIT_ASSERT_C(status.status() == Ydb::StatusIds::STATUS_CODE_UNSPECIFIED || status.status() == Ydb::StatusIds::SUCCESS,
                    status.DebugString());
                if (!status.last_results_size()) {
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(status.last_results_size(), 1);
                const auto& result = status.last_results(0);
                const bool isByValue = item.GetSrcPath() == byValue;
                UNIT_ASSERT(isByValue || item.GetSrcPath() == byCode);
                UNIT_ASSERT_C(result.matches(), status.DebugString());
                UNIT_ASSERT_VALUES_EQUAL(result.destination().row_count(), isByValue ? 1 : 2);
                UNIT_ASSERT_VALUES_EQUAL(result.destination().hash(), isByValue ? valueHash : codeHash);
                ++finished;
            }
            return finished == 2;
        }, 600), DescribeReplication(destination, info)->Get()->Record.DebugString());

        const auto publicRead = destinationSession.ExecuteDataQuery(
            R"(CHECKSUM TABLE `/Root/replica/by_value/indexImplTable` WITH (ALGORITHM = "CityHash64");)",
            NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SnapshotRO()).CommitTx()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(publicRead.GetStatus(), NYdb::EStatus::SCHEME_ERROR, publicRead.GetIssues().ToString());

        const auto countDroppedTargetMembers = [&] {
            const auto result = ReadControllerQuery(runtime, info.ControllerId, Sprintf(R"((
                (let range '('('ReplicationId (Uint64 '1) (Uint64 '1)) '('TargetId (Uint64 '%lu) (Uint64 '%lu)) '('WorkerId (Null) (Void))))
                (return (AsList (SetResult 'Rows (SelectRange 'SchemaBarrierWorkers range '('WorkerId) '())))))
            )", droppedTarget, droppedTarget));
            return result.GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize();
        };
        UNIT_ASSERT(countDroppedTargetMembers() > 0);
        scheme(sourceSession, "ALTER TABLE source DROP INDEX by_value");
        UNIT_ASSERT_C(WaitFor([&] {
            const auto description = DescribeReplication(destination, info);
            const auto& record = description->Get()->Record;
            UNIT_ASSERT_C(!record.GetState().HasError(), record.DebugString());
            return record.TargetsSize() == 2 && AllOf(record.GetTargets(), [&](const auto& item) {
                return item.GetId() != droppedTarget;
            });
        }, 600), DescribeReplication(destination, info)->Get()->Record.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(countDroppedTargetMembers(), 0);

        const auto previous = ResolveTablet(runtime, info.ControllerId);
        destination.SendAsync(info.ControllerId, new TEvents::TEvPoisonPill());
        UNIT_ASSERT(WaitFor([&] {
            InvalidateTabletResolverCache(runtime, info.ControllerId);
            return ResolveTablet(runtime, info.ControllerId) != previous;
        }));
        const auto restarted = DescribeReplication(destination, info);
        const auto& record = restarted->Get()->Record;
        UNIT_ASSERT_C(!record.GetState().HasError(), record.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(record.TargetsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(countDroppedTargetMembers(), 0);
        const auto sibling = FindIf(record.GetTargets(), [&](const auto& item) {
            return item.GetSrcPath() == byCode;
        });
        UNIT_ASSERT(sibling != record.GetTargets().end());
        UNIT_ASSERT_VALUES_EQUAL(sibling->GetChecksumStatus().last_results_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sibling->GetChecksumStatus().last_results(0).destination().hash(), codeHash);
    }

    Y_UNIT_TEST(RowAutoPartitionedCdcPublicationWithData) {
        CheckCdcPublicationWithData(false, true);
    }

    Y_UNIT_TEST(GlobalSkipsPublishedChecksumsWithData) {
        CheckCdcPublicationWithData(true);
    }
}

} // namespace NKikimr::NReplication::NController
