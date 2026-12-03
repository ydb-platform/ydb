#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/change_exchange/change_exchange.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/replication/checksum/checksum.h>
#include <ydb/core/tx/replication/service/json_change_record.h>
#include <ydb/core/tx/replication/ut_helpers/test_replication.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <ydb/library/testlib/helpers.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/generic/set.h>
#include <util/string/builder.h>
#include <util/string/escape.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(ChecksumBarrier) {
    using namespace NTestHelpers;

    bool ParseChecksumControl(const TString& body, NKikimrReplication::TSchemaChange& control) {
        const auto record = NService::TChangeRecordBuilder().WithBody(body).Build();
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
        checksum->SetPartitionCount(1);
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
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChecksumTable(true);
        flags.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TEnv env(flags);
        CreateSourceTable(env, "source");
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);

        const auto altered = session.AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings()
            .AppendAddChangefeeds(NYdb::NTable::TChangefeedDescription("feed",
                NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json))).GetValueSync();
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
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
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChecksumTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        runtime.GetAppData().FeatureFlags.SetEnableChangefeedDebeziumJsonFormat(true);
        CreateSourceTable(env, "source");
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        auto addFeed = [&](const TString& name, NYdb::NTable::EChangefeedFormat format) {
            const auto created = env.RunCall([&] {
                return session
                    .AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(
                                                    NYdb::NTable::TChangefeedDescription(name, NYdb::NTable::EChangefeedMode::NewImage, format)))
                    .GetValueSync();
            });
            UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        };
        for (const TString name : { "audit,EU", "orders", "untouched" }) {
            addFeed(name, NYdb::NTable::EChangefeedFormat::Json);
        }
        addFeed("debezium", NYdb::NTable::EChangefeedFormat::DebeziumJson);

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
            THashSet<TString> names;
            for (const auto& feed : meta.GetStreams()) {
                names.insert(feed.GetName());
                UNIT_ASSERT_VALUES_EQUAL(!feed.GetPartitionIds().empty(), checkpoint);
            }
            UNIT_ASSERT_VALUES_EQUAL(meta.StreamsSize(), 2);
            UNIT_ASSERT(names.contains("audit,EU") && names.contains("orders"));
        }
    }

    using TSourceRecord = std::pair<TString, ui64>;   // PQ producer ID and DataShard change-record order

    auto ObserveRemovedSourceRecords(TTestEnv & env, THashSet<TSourceRecord> & removed) {
        auto& runtime = env.GetRuntime();
        THashMap<TActorId, TString> producers;
        const auto table = env.GetDescription("/Root/source");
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

    Y_UNIT_TEST(ResultIsDeliveredToOnePartition) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChecksumTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        CreateSourceTable(env, "source", 2);
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto altered = env.RunCall([&] {
            return session
                .AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(NYdb::NTable::TChangefeedDescription(
                                                "feed", NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json)))
                .GetValueSync();
        });
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());

        THashMap<TActorId, size_t> layoutLookups;
        auto navigations = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](auto& ev) {
            using TNavigate = NSchemeCache::TSchemeCacheNavigate;
            for (const auto& entry : ev->Get()->Request->ResultSet) {
                if (entry.Operation == TNavigate::OpTopic && entry.RequestType == TNavigate::TEntry::ERequestType::ByTableId &&
                    entry.SyncVersion) {
                    ++layoutLookups[ev->Sender];
                }
            }
        });
        THashSet<TActorId> checkpointPartitions;
        THashSet<TActorId> resultPartitions;
        TMaybe<TSourceRecord> terminalRecord;
        THashSet<TSourceRecord> removed;
        auto removals = ObserveRemovedSourceRecords(env, removed);
        auto writes = runtime.AddObserver<TEvPQ::TEvWrite>([&](TEvPQ::TEvWrite::TPtr& ev) {
            for (const auto& msg : ev->Get()->Msgs) {
                NKikimrPQClient::TDataChunk chunk;
                NKikimrReplication::TSchemaChange control;
                if (!chunk.ParseFromString(msg.Data) || !ParseChecksumControl(chunk.GetData(), control)) {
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
                    payload = request->Record.SerializeAsString();
                }
                UNIT_ASSERT_VALUES_EQUAL(request->Record.SerializeAsString(), payload);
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
        env.RunCall([&] {
            return Publish(session, "/Root/source", "feed", 0);
        });
        runtime.WaitFor("checksum result acknowledgement", [&] {
            return terminalRecord && removed.contains(*terminalRecord);
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(checkpointPartitions.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(resultPartitions.size(), 1);
        UNIT_ASSERT(checkpointPartitions.contains(*resultPartitions.begin()));
        // Two broadcasting DataShards each validate once, and one also publishes the terminal result.
        UNIT_ASSERT_VALUES_EQUAL(layoutLookups.size(), 2);
        size_t lookups = 0;
        for (const auto& [_, count] : layoutLookups) {
            lookups += count;
        }
        UNIT_ASSERT(lookups >= 2 && lookups <= 3);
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

    void CreateKeyRangeChecksumFeed(TTestEnv & env, NYdb::NTable::TSession & session) {
        auto& runtime = env.GetRuntime();
        const auto feed =
            NYdb::NTable::TChangefeedDescription("feed", NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json)
                .WithVirtualTimestamps()
                .WithResolvedTimestamps(TDuration::Seconds(1))
                .AddAttribute("__async_replication", R"({"supports_key_range_autopartitioning":true})");
        const auto created =
            runtime.WaitFuture(session.AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(feed)));
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto stream = env.GetDescription("/Root/source/feed");
        UNIT_ASSERT_VALUES_EQUAL(
            stream.GetPathDescription().GetCdcStreamDescription().GetPartitioningMode(), NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange);
    }

    Y_UNIT_TEST(KeyRangeFeedDeliversChecksumResultToOnePartition) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChecksumTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        CreateSourceTable(env, "source", 2);
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        CreateKeyRangeChecksumFeed(env, session);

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
                    UNIT_ASSERT_VALUES_EQUAL(json["checksum_checkpoint"]["partition_count"].GetUInteger(), 2);
                    checkpoints.insert(partition);
                } else if (json.Has("checksum_result")) {
                    UNIT_ASSERT(!msg.SchemaChangeVersion);
                    UNIT_ASSERT(msg.ChoosePartitionKey.empty());
                    UNIT_ASSERT_VALUES_EQUAL(json["checksum_result"]["status"].GetString(), "SUCCESS");
                    resultHash = json["checksum_result"]["hash"].GetString();
                    results.insert(partition);
                } else if (json.Has("key")) {
                    UNIT_ASSERT(!msg.ChoosePartitionKey.empty());
                    rows[json["key"][0].GetUInteger()] = partition;
                }
            }
        });
        const auto hash = env.RunCall([&] {
            return Publish(session, "/Root/source", "feed", 0);
        });
        const auto write = runtime.WaitFuture(session.ExecuteDataQuery(
            "UPSERT INTO source (key, value) VALUES (1u, 'left'u), (3000000000u, 'right'u)", NYdb::NTable::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        runtime.WaitFor("checksum and subsequent rows on both key ranges", [&] {
            return !results.empty() && checkpoints.size() == 2 && rows.size() == 2;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(resultHash, hash);
        UNIT_ASSERT_VALUES_UNEQUAL(rows.at(1), rows.at(3000000000u));
        UNIT_ASSERT(checkpoints.contains(rows.at(1)) && checkpoints.contains(rows.at(3000000000u)));
        UNIT_ASSERT(results.contains(rows.at(1)));
    }

    void CheckResultRetryAfterLostReply(bool merge) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        // Allow the explicit split before the first periodic shard stats report.
        SetSplitMergePartCountLimit(&runtime, -1);
        runtime.GetAppData().FeatureFlags.SetEnableChecksumTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        CreateSourceTable(env, "source");
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto created = env.RunCall([&] {
            return session
                .AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(NYdb::NTable::TChangefeedDescription(
                                                "feed", NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json)))
                .GetValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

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
                payload = request->Record.SerializeAsString();
                first = ev.Release();
            } else {
                UNIT_ASSERT_VALUES_EQUAL(request->Record.SerializeAsString(), payload);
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

        auto repartition = [&](NKikimrSchemeOp::TSplitMergeTablePartitions partitions) {
            auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
            auto* modify = request->Record.MutableTransaction()->MutableModifyScheme();
            modify->SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);
            partitions.SetTablePath("/Root/source");
            *modify->MutableSplitMergeTablePartitions() = std::move(partitions);
            const auto response = env.Send<TEvTxUserProxy::TEvProposeTransactionStatus>(MakeTxProxyID(), request.Release());
            UNIT_ASSERT_VALUES_EQUAL_C(
                response->Get()->Record.GetStatus(), NTxProxy::TResultStatus::ExecInProgress, response->Get()->Record.DebugString());
            env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(env.GetSchemeshardId("/Root/source"),
                new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(response->Get()->Record.GetTxId()));
        };
        NKikimrSchemeOp::TSplitMergeTablePartitions split;
        split.AddSourceTabletId(attempts.front());
        split.AddSplitBoundary()->MutableKeyPrefix()->AddTuple()->MutableOptional()->SetUint32(10);
        repartition(std::move(split));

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
            repartition(std::move(children));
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
        UNIT_ASSERT_VALUES_EQUAL(terminalWrites.size(), 1);
    }

    Y_UNIT_TEST(ResultRetriesAfterSourceShardSplitAndLostReply) {
        CheckResultRetryAfterLostReply(false);
    }

    Y_UNIT_TEST(ResultRetryAfterSourceShardMerge) {
        CheckResultRetryAfterLostReply(true);
    }

    Y_UNIT_TEST(FailureAfterCheckpointPublishesTerminalStatus) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChecksumTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        CreateSourceTable(env, "source");
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto altered = env.RunCall([&] {
            return session
                .AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(NYdb::NTable::TChangefeedDescription(
                                                "feed", NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json)))
                .GetValueSync();
        });
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());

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

    Y_UNIT_TEST(CheckpointAcknowledgedAfterDeadlinePublishesTerminalTimeout) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChecksumTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        CreateSourceTable(env, "source");
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto feed =
            NYdb::NTable::TChangefeedDescription("feed", NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json);
        const auto created =
            runtime.WaitFuture(session.AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(feed)));
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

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
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChecksumTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        CreateSourceTable(env, "source");
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto created = env.RunCall([&] {
            return session
                .AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(NYdb::NTable::TChangefeedDescription(
                                                "feed", NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json)))
                .GetValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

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

    void CheckKeyRangeSplitDuringWrite(bool holdCheckpoint) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChecksumTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        CreateSourceTable(env, "source", 2);
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        CreateKeyRangeChecksumFeed(env, session);

        TEvPersQueue::TEvRequest::TPtr delayed;
        bool hold = true;
        TMaybe<TRowVersion> firstCheckpoint;
        TMaybe<i64> survivingCheckpointSeqNo;
        TMaybe<TSourceRecord> otherCheckpoint;
        THashSet<TSourceRecord> removed;
        auto removals = ObserveRemovedSourceRecords(env, removed);
        bool sawInvalidation = false;
        bool sawResult = false;
        auto writes = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            const auto& part = ev->Get()->Record.GetPartitionRequest();
            for (const auto& cmd : part.GetCmdWrite()) {
                NKikimrPQClient::TDataChunk chunk;
                NJson::TJsonValue json;
                if (!chunk.ParseFromString(cmd.HasSchemaChange() ? cmd.GetSchemaChange().GetData() : cmd.GetData()) ||
                    !NJson::ReadJsonTree(chunk.GetData(), &json)) {
                    continue;
                }
                if (part.GetPartition() == 0 && json.Has("checksum_checkpoint") && !survivingCheckpointSeqNo) {
                    UNIT_ASSERT(cmd.HasSchemaChange());
                    survivingCheckpointSeqNo = cmd.GetSeqNo();
                }
                if (hold && part.GetPartition() == 0 && json.Has(holdCheckpoint ? "checksum_checkpoint" : "key")) {
                    delayed = ev.Release();
                    return;
                }
                if (!firstCheckpoint && part.GetPartition() == 1 && json.Has("checksum_checkpoint")) {
                    firstCheckpoint = TRowVersion(cmd.GetSchemaChange().GetStep(), cmd.GetSchemaChange().GetTxId());
                    otherCheckpoint.ConstructInPlace(cmd.GetSourceId(), cmd.GetSeqNo());
                }
                NKikimrReplication::TSchemaChange control;
                if (part.GetPartition() == 0 && firstCheckpoint && json.Has("checksum_result") &&
                    ParseChecksumControl(chunk.GetData(), control) &&
                    *firstCheckpoint == TRowVersion::FromProto(control.GetVersion())) {
                    const auto& result = control.GetChecksumResult();
                    if (result.GetStatus() == Ydb::StatusIds::SUCCESS) {
                        UNIT_ASSERT_C(sawInvalidation, "Successful result overtook the invalidation");
                        sawResult = true;
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
                        UNIT_ASSERT(!cmd.HasSchemaChange());
                        UNIT_ASSERT(survivingCheckpointSeqNo);
                        UNIT_ASSERT_VALUES_EQUAL(cmd.GetSeqNo(), *survivingCheckpointSeqNo + 1);
                        UNIT_ASSERT(!sawInvalidation);
                        sawInvalidation = true;
                    }
                }
            }
        });
        THashMap<size_t, THashSet<TActorId>> layouts;
        auto lookups = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>([&](auto& ev) {
            using TNavigate = NSchemeCache::TSchemeCacheNavigate;
            for (const auto& entry : ev->Get()->Request->ResultSet) {
                if (entry.Operation == TNavigate::OpTopic && entry.RequestType == TNavigate::TEntry::ERequestType::ByTableId &&
                    entry.SyncVersion && entry.PQGroupInfo) {
                    const auto count = CountIf(entry.PQGroupInfo->Description.GetPartitions(), [](const auto& p) {
                        return p.GetStatus() == NKikimrPQ::ETopicPartitionStatus::Active;
                    });
                    layouts[count].insert(ev->Recipient);
                }
            }
        });
        const auto write = runtime.WaitFuture(
            session.ExecuteDataQuery("UPSERT INTO source (key, value) VALUES (1u, 'hold'u)", NYdb::NTable::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        if (!holdCheckpoint) {
            runtime.WaitFor("surviving partition busy with row", [&] {
                return bool(delayed);
            }, TDuration::Seconds(30));
        }
        env.RunCall([&] {
            return Publish(session, "/Root/source", "feed", 1);
        });
        runtime.WaitFor("both shards validated and the other range acknowledged its checkpoint", [&] {
            return delayed && layouts[2].size() == 2 && otherCheckpoint && removed.contains(*otherCheckpoint);
        }, TDuration::Seconds(30));

        const TVector<TCell> boundary{ TCell::Make<ui32>(3000000000u) };
        SplitChecksumTopic(env, "/Root/source/feed", 1, TSerializedCellVec::Serialize(boundary));
        // A second publication refreshes both senders while the first checkpoint is outstanding.
        env.RunCall([&] {
            return Publish(session, "/Root/source", "feed", 1);
        });
        runtime.WaitFor("both senders observed the split", [&] {
            return layouts[3] == layouts[2];
        }, TDuration::Seconds(30));
        hold = false;
        runtime.Send(delayed.Release());
        runtime.WaitFor("surviving partition sent the invalidation and the terminal result", [&] {
            return sawResult;
        }, TDuration::Seconds(30));
    }

    Y_UNIT_TEST(QueuedKeyRangeCheckpointSeesSplitOnAnotherPartition) {
        CheckKeyRangeSplitDuringWrite(false);
    }

    Y_UNIT_TEST(InFlightKeyRangeCheckpointSeesSplitOnAnotherPartition) {
        CheckKeyRangeSplitDuringWrite(true);
    }

    void CheckLostCheckpointAckOnSurvivingKeyRange(bool reboot) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChecksumTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        CreateSourceTable(env, "source", 2);
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        CreateKeyRangeChecksumFeed(env, session);

        enum class EWrite {
            Checkpoint,
            Invalidation,
            Result
        };
        using TAck = NPQ::TEvPartitionWriter::TEvWriteResponse;
        THashMap<std::pair<TActorId, ui64>, std::pair<ui32, EWrite>> requests;
        TMaybe<i64> checkpointSeqNo;
        TMaybe<i64> invalidationSeqNo;
        TMaybe<TSourceRecord> otherCheckpoint;
        TMaybe<TRowVersion> version;
        TAck::TPtr lostCheckpointAck;
        TAck::TPtr lostInvalidationAck;
        THashSet<TSourceRecord> removed;
        auto removals = ObserveRemovedSourceRecords(env, removed);
        bool resultDelivered = false;
        auto writes = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            const auto& part = ev->Get()->Record.GetPartitionRequest();
            for (const auto& cmd : part.GetCmdWrite()) {
                NKikimrPQClient::TDataChunk chunk;
                NKikimrReplication::TSchemaChange control;
                if (!chunk.ParseFromString(cmd.HasSchemaChange() ? cmd.GetSchemaChange().GetData() : cmd.GetData()) ||
                    !ParseChecksumControl(chunk.GetData(), control)) {
                    continue;
                }
                EWrite kind;
                if (control.HasChecksumCheckpoint()) {
                    kind = EWrite::Checkpoint;
                    if (part.GetPartition() == 0) {
                        const TRowVersion checkpoint(cmd.GetSchemaChange().GetStep(), cmd.GetSchemaChange().GetTxId());
                        if (checkpointSeqNo) {
                            UNIT_ASSERT(reboot && lostCheckpointAck && !invalidationSeqNo);
                            UNIT_ASSERT_VALUES_EQUAL(*checkpointSeqNo, cmd.GetSeqNo());
                            UNIT_ASSERT_VALUES_EQUAL(*version, checkpoint);
                        }
                        checkpointSeqNo = cmd.GetSeqNo();
                        version = checkpoint;
                    }
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(part.GetPartition(), 0);
                    UNIT_ASSERT(!cmd.HasSchemaChange());
                    const auto& result = control.GetChecksumResult();
                    UNIT_ASSERT(version && *version == TRowVersion(result.GetMeta().GetSnapshotStep(), result.GetMeta().GetSnapshotTxId()));
                    if (result.GetStatus() == Ydb::StatusIds::PRECONDITION_FAILED) {
                        kind = EWrite::Invalidation;
                        UNIT_ASSERT(!invalidationSeqNo);
                        UNIT_ASSERT_VALUES_EQUAL(cmd.GetSeqNo(), *checkpointSeqNo + 1);
                        invalidationSeqNo = cmd.GetSeqNo();
                    } else {
                        kind = EWrite::Result;
                        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), Ydb::StatusIds::SUCCESS);
                        UNIT_ASSERT_C(invalidationSeqNo && cmd.GetSeqNo() > *invalidationSeqNo, "Successful result overtook invalidation");
                    }
                }
                requests[{ ev->Sender, part.GetCookie() }] = { part.GetPartition(), kind };
            }
        });
        auto acks = runtime.AddObserver<TAck>([&](auto& ev) {
            const auto& part = ev->Get()->Record.GetPartitionResponse();
            auto it = requests.find(std::make_pair(ev->Sender, part.GetCookie()));
            if (!ev->Get()->IsSuccess() || it == requests.end()) {
                return;
            }
            const auto [partition, kind] = it->second;
            requests.erase(it);
            const auto& ack = part.GetCmdWriteResult(part.CmdWriteResultSize() - 1);
            if (kind == EWrite::Checkpoint && partition == 1) {
                otherCheckpoint.ConstructInPlace(ack.GetSourceId(), ack.GetSeqNo());
            } else if (kind == EWrite::Checkpoint) {
                if (!lostCheckpointAck) {
                    lostCheckpointAck = ev.Release();
                }
            } else if (kind == EWrite::Invalidation) {
                UNIT_ASSERT(!ack.GetAlreadyWritten());
                lostInvalidationAck = ev.Release();
            } else {
                UNIT_ASSERT(!ack.GetAlreadyWritten());
                resultDelivered = true;
            }
        });
        env.RunCall([&] {
            return Publish(session, "/Root/source", "feed", 0);
        });
        runtime.WaitFor("only the surviving range has a pending checkpoint", [&] {
            return lostCheckpointAck && otherCheckpoint && removed.contains(*otherCheckpoint);
        }, TDuration::Seconds(30));

        const TVector<TCell> boundary{ TCell::Make<ui32>(3000000000u) };
        SplitChecksumTopic(env, "/Root/source/feed", 1, TSerializedCellVec::Serialize(boundary));
        const auto retry = [&](const TAck::TPtr& ack) {
            if (reboot) {
                const auto topic = env.GetDescription("/Root/source/feed/streamImpl");
                const auto& partitions = topic.GetPathDescription().GetPersQueueGroup().GetPartitions();
                const auto survivor = FindIf(partitions, [](const auto& p) {
                    return p.GetPartitionId() == 0;
                });
                UNIT_ASSERT(survivor != partitions.end());
                RebootTablet(runtime, survivor->GetTabletId(), env.GetSender());
            } else {
                runtime.Send(new IEventHandle(
                    ack->Recipient, ack->Sender, new TAck("", "", TAck::EErrorCode::PartitionDisconnected, "lost acknowledgement", {})));
            }
        };
        retry(lostCheckpointAck);
        runtime.WaitFor("invalidation persisted on the surviving range", [&] {
            return bool(lostInvalidationAck);
        }, TDuration::Seconds(30));
        retry(lostInvalidationAck);
        runtime.WaitFor("later result delivered after retrying the invalidation", [&] {
            return resultDelivered;
        }, TDuration::Seconds(30));
    }

    Y_UNIT_TEST(LostCheckpointAckOnSurvivingKeyRange) {
        CheckLostCheckpointAckOnSurvivingKeyRange(false);
    }

    Y_UNIT_TEST(LostCheckpointAckAfterSurvivingTabletReboot) {
        CheckLostCheckpointAckOnSurvivingKeyRange(true);
    }

    enum class ESplitCheckpointStage {
        Captured,
        Delivering,
        Published,
        LostAcknowledgement,
    };

    void CheckPartitionSplit(ESplitCheckpointStage stage) {
        TEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableChecksumTable(true);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        CreateSourceTable(env, "source", 2);
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);
        const auto created = env.RunCall([&] {
            return session
                .AlterTable("/Root/source", NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(
                                                NYdb::NTable::TChangefeedDescription(
                                                    "feed", NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json)
                                                    .AddAttribute("__async_replication", R"({"supports_topic_autopartitioning":true})")))
                .GetValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto original = env.GetDescription("/Root/source/feed/streamImpl").GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(original.PartitionsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(original.GetPQTabletConfig().GetPartitionStrategy().GetPartitionStrategyType()),
            static_cast<int>(NKikimrPQ::TPQTabletConfig::CAN_SPLIT));

        THashSet<TSourceRecord> checkpoints;
        THashSet<TSourceRecord> removed;
        auto removals = ObserveRemovedSourceRecords(env, removed);
        THashSet<ui32> resultPartitions;
        THashMap<std::pair<TActorId, ui64>, ui32> resultWrites;
        TSet<TRowVersion> invalidated;
        TRowVersion resultVersion = TRowVersion::Min();
        TMaybe<TSourceRecord> terminalRecord;
        auto writes = runtime.AddObserver<TEvPQ::TEvWrite>([&](TEvPQ::TEvWrite::TPtr& ev) {
            for (const auto& msg : ev->Get()->Msgs) {
                NKikimrPQClient::TDataChunk chunk;
                NKikimrReplication::TSchemaChange control;
                if (!chunk.ParseFromString(msg.Data) || !ParseChecksumControl(chunk.GetData(), control)) {
                    continue;
                }
                if (control.HasChecksumCheckpoint()) {
                    checkpoints.emplace(msg.SourceId, msg.SeqNo);
                } else {
                    const auto& result = control.GetChecksumResult();
                    UNIT_ASSERT(!msg.SchemaChangeVersion);
                    const TRowVersion version(result.GetMeta().GetSnapshotStep(), result.GetMeta().GetSnapshotTxId());
                    if (result.GetStatus() == Ydb::StatusIds::PRECONDITION_FAILED) {
                        invalidated.insert(version);
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), Ydb::StatusIds::SUCCESS);
                        terminalRecord.ConstructInPlace(msg.SourceId, msg.SeqNo);
                        resultVersion = version;
                    }
                }
            }
        });
        auto resultRequests = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            const auto& request = ev->Get()->Record.GetPartitionRequest();
            for (const auto& cmd : request.GetCmdWrite()) {
                NKikimrPQClient::TDataChunk chunk;
                NJson::TJsonValue json;
                if (cmd.HasData() && chunk.ParseFromString(cmd.GetData()) && NJson::ReadJsonTree(chunk.GetData(), &json) &&
                    json.Has("checksum_result") && json["checksum_result"]["status"].GetString() == "SUCCESS") {
                    resultWrites[{ ev->Sender, request.GetCookie() }] = request.GetPartition();
                }
            }
        });
        auto resultAcks = runtime.AddObserver<TEvPersQueue::TEvResponse>([&](auto& ev) {
            const auto& response = ev->Get()->Record.GetPartitionResponse();
            const auto it = resultWrites.find(std::make_pair(ev->GetRecipientRewrite(), response.GetCookie()));
            if (it != resultWrites.end() && response.CmdWriteResultSize()) {
                resultPartitions.insert(it->second);
            }
        });
        TEvTxUserProxy::TEvProposeTransaction::TPtr captured;
        auto capture = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](TEvTxUserProxy::TEvProposeTransaction::TPtr& ev) {
            const auto& tx = ev->Get()->Record.GetTransaction();
            if (stage == ESplitCheckpointStage::Captured && tx.GetCreateVolatileSnapshot().HasChecksumCheckpoint()) {
                captured = ev.Release();
            }
        });
        TVector<TEvPersQueue::TEvRequest::TPtr> delayedWrites;
        auto delay = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](TEvPersQueue::TEvRequest::TPtr& ev) {
            const auto& part = ev->Get()->Record.GetPartitionRequest();
            if (stage == ESplitCheckpointStage::Delivering && part.GetPartition() == 0 && AnyOf(part.GetCmdWrite(), [](const auto& cmd) {
                    return cmd.HasSchemaChange();
                })) {
                delayedWrites.emplace_back(ev.Release());
            }
        });
        TVector<NPQ::TEvPartitionWriter::TEvWriteResponse::TPtr> lostAcks;
        THashSet<TActorId> checkpointAcknowledgements;
        auto loseAck = runtime.AddObserver<NPQ::TEvPartitionWriter::TEvWriteResponse>([&](auto& ev) {
            const auto& part = ev->Get()->Record.GetPartitionResponse();
            if (ev->Get()->IsSuccess() && AnyOf(part.GetCmdWriteResult(), [&](const auto& result) {
                    return checkpoints.contains(TSourceRecord(result.GetSourceId(), result.GetSeqNo()));
                })) {
                checkpointAcknowledgements.insert(ev->Recipient);
                if (stage == ESplitCheckpointStage::LostAcknowledgement) {
                    lostAcks.emplace_back(ev.Release());
                }
            }
        });

        NChecksum::TSettings settings;
        settings.Database = "/Root";
        settings.Path = "/Root/source";
        settings.Deadline = runtime.GetCurrentTime() + TDuration::Hours(1);
        const auto publisher = runtime.Register(NChecksum::PublishChecksum(env.GetSender(), std::move(settings), { "feed" }));
        NChecksum::TEvSnapshot::TPtr snapshot;
        auto pauseScan = runtime.AddObserver<NChecksum::TEvSnapshot>([&](NChecksum::TEvSnapshot::TPtr& ev) {
            if (ev->Recipient == publisher) {
                snapshot = ev.Release();
            }
        });
        runtime.WaitFor("checkpoint split stage", [&] {
            switch (stage) {
                case ESplitCheckpointStage::Captured:
                    return bool(captured);
                case ESplitCheckpointStage::Delivering:
                    return snapshot && !delayedWrites.empty() && !checkpoints.empty();
                case ESplitCheckpointStage::Published:
                    return snapshot && checkpointAcknowledgements.size() == 4;
                case ESplitCheckpointStage::LostAcknowledgement:
                    return snapshot && lostAcks.size() == 4;
            }
            return false;
        }, TDuration::Seconds(30));

        SplitChecksumTopic(env, "/Root/source/feed", 0, TString(1, '\x40'));
        const auto split = env.GetDescription("/Root/source/feed/streamImpl").GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(split.PartitionsSize(), 4);

        if (stage == ESplitCheckpointStage::LostAcknowledgement) {
            THashSet<ui64> tablets;
            for (const auto& partition : original.GetPartitions()) {
                if (tablets.insert(partition.GetTabletId()).second) {
                    RebootTablet(runtime, partition.GetTabletId(), env.GetSender());
                }
            }
            loseAck.Remove();
            for (const auto& ack : lostAcks) {
                // Force retry without delivering the lost success acknowledgement.
                runtime.Send(new IEventHandle(ack->Recipient, ack->Sender,
                    new NPQ::TEvPartitionWriter::TEvWriteResponse(
                        "", "", NPQ::TEvPartitionWriter::TEvWriteResponse::EErrorCode::PartitionDisconnected, "test restart", {})));
            }
        }
        capture.Remove();
        delay.Remove();
        if (captured) {
            runtime.Send(captured.Release());
        }
        for (auto& write : delayedWrites) {
            runtime.Send(write.Release());
        }
        runtime.WaitFor("source snapshot enqueue", [&] {
            return bool(snapshot);
        }, TDuration::Seconds(30));
        pauseScan.Remove();
        runtime.Send(snapshot.Release());
        const auto result = runtime.GrabEdgeEvent<NChecksum::TEvResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, Ydb::StatusIds::SUCCESS, result->Get()->Issues.ToString());
        runtime.WaitFor("terminal result delivered after split", [&] {
            return terminalRecord && removed.contains(*terminalRecord);
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(resultPartitions.size(), 1);
        // A lost acknowledgement leaves publication pending, so a retry can emit a layout failure.
        UNIT_ASSERT_VALUES_EQUAL(invalidated.contains(resultVersion), stage != ESplitCheckpointStage::Published);

        // A later attempt captures the children and completes normally.
        const auto firstVersion = resultVersion;
        resultPartitions.clear();
        resultWrites.clear();
        terminalRecord.Clear();
        env.RunCall([&] {
            return Publish(session, "/Root/source", "feed", 0);
        });
        runtime.WaitFor("next checksum result", [&] {
            return resultVersion > firstVersion && terminalRecord && removed.contains(*terminalRecord);
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(resultPartitions.size(), 1);
        UNIT_ASSERT(!invalidated.contains(resultVersion));
    }

    Y_UNIT_TEST(SplitAfterMembershipCapture) {
        CheckPartitionSplit(ESplitCheckpointStage::Captured);
    }
    Y_UNIT_TEST(SplitDuringCheckpointDelivery) {
        CheckPartitionSplit(ESplitCheckpointStage::Delivering);
    }
    Y_UNIT_TEST(SplitAfterCheckpointPublication) {
        CheckPartitionSplit(ESplitCheckpointStage::Published);
    }
    Y_UNIT_TEST(SplitAfterLostCheckpointAcknowledgement) {
        CheckPartitionSplit(ESplitCheckpointStage::LostAcknowledgement);
    }

    Y_UNIT_TEST(ChildInvalidationReleasesSurvivingCheckpointWorker) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChecksumTable(true);
        flags.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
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
        auto client = CreateTableClient(env);
        auto session = CreateTableSession(env, client);

        TVector<TEvPersQueue::TEvRequest::TPtr> delayed;
        auto hold = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            const auto& part = ev->Get()->Record.GetPartitionRequest();
            if (part.GetPartition() == 0 && AnyOf(part.GetCmdWrite(), [](const auto& cmd) {
                    return cmd.HasSchemaChange();
                })) {
                delayed.emplace_back(ev.Release());
            }
        });
        bool survivorWaiting = false;
        bool childReportedFailure = false;
        bool survivorCompleted = false;
        auto reports = runtime.AddObserver<TEvService::TEvSchemaChangeReport>([&](auto& ev) {
            const auto& report = ev->Get()->Record;
            if (!report.HasWorker()) {
                return;
            }
            const auto partition = TWorkerId::Parse(report.GetWorker()).WorkerId();
            if (partition == 1 && report.GetSchema().HasChecksumCheckpoint()) {
                survivorWaiting = true;
                if (report.GetCompleted()) {
                    UNIT_ASSERT(childReportedFailure);
                    survivorCompleted = true;
                }
            } else if (partition > 1 && report.GetSchema().GetChecksumResult().GetStatus() == Ydb::StatusIds::PRECONDITION_FAILED) {
                childReportedFailure = true;
            }
        });
        env.RunCall([&] {
            return Publish(session, "/Root/table1", feed, 0);
        });
        runtime.WaitFor("surviving worker at checkpoint while other partition has no checkpoint", [&] {
            return survivorWaiting && !delayed.empty();
        }, TDuration::Minutes(1));
        SplitChecksumTopic(env, "/Root/table1/" + feed, 0, TString(1, '\x40'));
        hold.Remove();
        for (auto& write : delayed) {
            runtime.Send(write.Release());
        }
        runtime.WaitFor("child invalidation released the surviving worker", [&] {
            return survivorCompleted;
        }, TDuration::Minutes(2));
        const auto finished = DescribeReplication(env, info);
        const auto& status = finished->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT(status.has_finished_at());
        UNIT_ASSERT(!status.last_results_size());
    }

    Y_UNIT_TEST(CheckpointWaitsForFutureWorkers) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChecksumTable(true);
        flags.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TEnv env(flags);
        const auto info = StartReplication(env);
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, { worker });
        auto control = Checkpoint();
        control.MutableChecksumCheckpoint()->SetPartitionCount(2);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, control));
        const auto pending = DescribeReplication(env, info);
        UNIT_ASSERT(pending->Get()->Record.GetTargets(0).HasChecksumStatus());
        const auto& pendingStatus = pending->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT_VALUES_EQUAL(pendingStatus.status(), Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
        UNIT_ASSERT(!pendingStatus.has_finished_at());
        UNIT_ASSERT(!pendingStatus.last_results_size());
        // A missing worker is not a failed comparison. A terminal source failure
        // must still release the worker that has already reached the checkpoint.
        auto failure = control;
        SetResult(failure, Ydb::StatusIds::PRECONDITION_FAILED);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, failure));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, control);
        const auto described = DescribeReplication(env, info);
        const auto& result = described->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT_VALUES_EQUAL(result.status(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT(!result.last_results_size());
    }

    Y_UNIT_TEST(CheckpointCompletesWhenFutureWorkerRegisters) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChecksumTable(true);
        flags.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TEnv env(flags);
        const auto info = StartReplication(env);
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto first = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, { first });
        auto checkpoint = Checkpoint();
        checkpoint.MutableChecksumCheckpoint()->SetPartitionCount(2);
        auto result = checkpoint;
        auto* digest = SetResult(result, Ydb::StatusIds::SUCCESS).MutableChecksum();
        digest->SetRowCount(0);
        digest->SetHash("0000000000000000");
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(first, checkpoint));
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(first, checkpoint));
        constexpr ui32 CollectingPhase = 1;
        UNIT_ASSERT_VALUES_EQUAL(ReadSchemaBarrierPhase(env, info.ControllerId, first), CollectingPhase);
        RestartController(env, info.ControllerId);

        const auto second = RegisterSecondWorkerAndCompleteSet(env, info.ControllerId, first);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(second, checkpoint));
        for (const auto& worker : { first, second }) {
            env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            CompleteSchemaChange(env, info.ControllerId, worker, checkpoint);
        }
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(second, result));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, second, result);
        UNIT_ASSERT(WaitFor([&] {
            const auto description = DescribeReplication(env, info);
            const auto& status = description->Get()->Record.GetTargets(0).GetChecksumStatus();
            if (!status.last_results_size()) {
                UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
                return false;
            }
            UNIT_ASSERT_VALUES_EQUAL(status.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(status.last_results(0).matches());
            return true;
        }));

        const auto saved = DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetChecksumStatus().SerializeAsString();
        // The second worker delivered success. A later split reported by the first cannot reopen this comparison.
        auto invalidation = checkpoint;
        SetResult(invalidation, Ydb::StatusIds::PRECONDITION_FAILED);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(first, invalidation));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, first, invalidation);
        UNIT_ASSERT_VALUES_EQUAL(DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetChecksumStatus().SerializeAsString(), saved);

        // Recover an Altering barrier whose checksum attempt is already finished.
        ReadControllerQuery(env.GetRuntime(), info.ControllerId, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Targets key '('('SchemaBarrierPhase (Uint8 '2))))))
        ))", first.ReplicationId(), first.TargetId()));
        RestartController(env, info.ControllerId);
        WaitForAppliedSchemaBarrier(env, info.ControllerId, first);
        const auto replayed = DescribeReplication(env, info);
        UNIT_ASSERT_VALUES_EQUAL(replayed->Get()->Record.GetTargets(0).GetChecksumStatus().SerializeAsString(), saved);
    }

    Y_UNIT_TEST(DisabledControlsAdvanceWithoutAlteringSchema) {
        TEnv env;
        const auto info = StartReplication(env);
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        AttachWorkers(env, info.ControllerId, {worker});
        auto control = Checkpoint();
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, control));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, control);
        SetResult(control, Ydb::StatusIds::CANCELLED);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, control));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, control);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica1").GetPathDescription().GetTable().ColumnsSize(), 2);
        const auto described = DescribeReplication(env, info);
        UNIT_ASSERT(!described->Get()->Record.GetState().HasError());
        UNIT_ASSERT_VALUES_EQUAL(described->Get()->Record.GetTargets(0).GetChecksumStatus().status(), Ydb::StatusIds::UNSUPPORTED);
    }

    Y_UNIT_TEST_TWIN(RowEmptyComparison, matches) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChecksumTable(true);
        flags.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TEnv env(flags, true, ERuntimeMode::Simulated);
        const auto info = StartReplication(env);
        const auto run = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender());
        const auto worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        RegisterSecondWorkerAndCompleteSet(env, info.ControllerId, worker);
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
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, control));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, control);
        // A new attempt may reach the destination before an earlier result.
        // It owns the latest status, but must not hide a completed comparison.
        // Distinct checkpoints can share a plan step; the transaction ID is part of the identity.
        auto next = Checkpoint(100, 20);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, next));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, next);
        expectCounters(2, 0, 0, 0);
        // Deliver the source result after workers are released. The local read
        // is free to finish on either side of this arrival.
        auto result = control;
        auto* digest = SetResult(result, Ydb::StatusIds::SUCCESS).MutableChecksum();
        digest->SetRowCount(matches ? 0 : 1);
        digest->SetHash("0000000000000000");
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, result));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, result);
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
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, failure));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, failure);
        // Offset replay of the old result cannot replace a newer failure or
        // erase the last completed comparison.
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, result));
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
        CompleteSchemaChange(env, info.ControllerId, worker, result);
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
        waiting.MutableChecksumCheckpoint()->SetPartitionCount(2);
        env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, waiting));
        const auto pending = DescribeReplication(env, info);
        const auto& pendingStatus = pending->Get()->Record.GetTargets(0).GetChecksumStatus();
        UNIT_ASSERT_VALUES_EQUAL(pendingStatus.status(), Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
        UNIT_ASSERT(!pendingStatus.has_finished_at());
        UNIT_ASSERT_VALUES_EQUAL(pendingStatus.last_results_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pendingStatus.last_results(0).SerializeAsString(), status.last_results(0).SerializeAsString());
    }

    void CheckHistoryRetention(TMaybe<ui32> configuredLimit) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChecksumTable(true);
        flags.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        TEnv env(flags, true, ERuntimeMode::Simulated);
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
        const auto second = RegisterSecondWorkerAndCompleteSet(env, info.ControllerId, worker);
        auto readStatus = [&] {
            return DescribeReplication(env, info)->Get()->Record.GetTargets(0).GetChecksumStatus();
        };

        struct TStoredCheckpoint {
            NKikimrReplication::TCdcChecksumAttempt Attempt;
            bool HasResult = false;
        };

        auto readCheckpoints = [&] {
            const auto reply = ReadControllerQuery(runtime, info.ControllerId, Sprintf(R"((
                (let range '('('ReplicationId (Uint64 '%lu) (Uint64 '%lu)) '('TargetId (Uint64 '%lu) (Uint64 '%lu))
                    '('SourceStep (Null) (Void)) '('SourceTxId (Null) (Void))))
                (return (AsList (SetResult 'Rows (SelectRange 'ChecksumResults range '('Attempt 'Result) '())))))
            )", worker.ReplicationId(), worker.ReplicationId(), worker.TargetId(), worker.TargetId()));
            TVector<TStoredCheckpoint> checkpoints;
            for (const auto& row : reply.GetValue().GetStruct(0).GetOptional().GetStruct(0).GetList()) {
                auto& checkpoint = checkpoints.emplace_back();
                if (row.GetStruct(0).HasOptional()) {
                    UNIT_ASSERT(checkpoint.Attempt.ParseFromString(row.GetStruct(0).GetOptional().GetBytes()));
                }
                checkpoint.HasResult = row.GetStruct(1).HasOptional();
            }
            return checkpoints;
        };
        auto report = [&](const NKikimrReplication::TSchemaChange& control) {
            env.SendAsync(info.ControllerId, MakeSchemaChangeReport(worker, control));
            runtime.GrabEdgeEvent<TEvService::TEvSchemaChangeResult>(env.GetSender());
            CompleteSchemaChange(env, info.ControllerId, worker, control);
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
            digest->SetHash(TString(digits, '0'));
            digest->SetRowCount(txId == count ? 0 : 1);
            results.push_back(control);
        }

        // Finish and release all local reads before any source result, then recover.
        UNIT_ASSERT(WaitFor([&] {
            const auto rows = readCheckpoints();
            return rows.size() == count && AllOf(rows, [](const auto& row) {
                return !row.HasResult && row.Attempt.GetLocalStatus() == Ydb::StatusIds::SUCCESS && row.Attempt.GetDestinationSnapshotReleased();
            });
        }));
        const auto local = readCheckpoints();
        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, { worker, second });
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
                const auto& snapshot = local.at(id - 1).Attempt.GetDestinationSnapshot();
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
                   remaining.back().Attempt.GetCheckpoint().GetMeta().GetSnapshotTxId() == count + 1 && !remaining.back().HasResult &&
                   AllOf(remaining.begin(), remaining.end() - 1, [](const auto& row) {
                       return !row.Attempt.HasCheckpoint() && row.HasResult;
                   });
        }));
        RestartController(env, info.ControllerId);
        AttachWorkers(env, info.ControllerId, { worker, second });
        report(Checkpoint(100, 1));
        auto invalidation = Checkpoint(100, count);
        SetResult(invalidation, Ydb::StatusIds::PRECONDITION_FAILED);
        report(invalidation);
        UNIT_ASSERT_VALUES_EQUAL(readStatus().SerializeAsString(), trimmedStatus);
        UNIT_ASSERT_VALUES_EQUAL(readCheckpoints().size(), trimmed.last_results_size() + 1);

        // A newer attempt makes the previous failure eligible for collection.
        failure.MutableVersion()->SetTxId(count + 2);
        failure.MutableChecksumResult()->MutableMeta()->SetSnapshotTxId(count + 2);
        report(failure);
        env.SendAsync(info.ControllerId, new TEvents::TEvWakeup());
        UNIT_ASSERT(WaitFor([&] {
            const auto remaining = readCheckpoints();
            return remaining.size() == static_cast<size_t>(trimmed.last_results_size()) + 1 && !remaining.back().Attempt.HasCheckpoint() &&
                   remaining.back().Attempt.GetSourceResult().GetMeta().GetSnapshotTxId() == count + 2;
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
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChecksumTable(true);
        flags.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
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
            static_cast<int>(autoPartition ? NKikimrPQ::TPQTabletConfig::CAN_SPLIT : NKikimrPQ::TPQTabletConfig::DISABLED));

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
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChecksumTable(true);
        flags.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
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
