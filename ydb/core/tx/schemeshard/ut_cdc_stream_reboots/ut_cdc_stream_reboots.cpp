#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/test_with_reboots.h>

#include <contrib/libs/protobuf/src/google/protobuf/text_format.h>

#include <util/generic/algorithm.h>
#include <util/generic/map.h>

using namespace NSchemeShardUT_Private;

Y_UNIT_TEST_SUITE(TCdcStreamWithRebootsTests) {
    void CreateStream(TTestWithReboots& t, const TMaybe<NKikimrSchemeOp::ECdcStreamState>& state = Nothing(), bool vt = false, bool onIndex = false,
        bool userSIDs = false,
        bool traceIds = false)
    {
        t.GetTestEnvOptions()
            .EnableChangefeedInitialScan(true)
            .EnableChangefeedsOnIndexTables(true);

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                runtime.GetAppData().DisableCdcAutoSwitchingToReadyStateForTests = true;
                if (!onIndex) {
                    TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                        Name: "Table"
                        Columns { Name: "key" Type: "Uint64" }
                        Columns { Name: "value" Type: "Uint64" }
                        KeyColumnNames: ["key"]
                    )");
                } else {
                    TestCreateIndexedTable(runtime, ++t.TxId, "/MyRoot", R"(
                        TableDescription {
                          Name: "Table"
                          Columns { Name: "key" Type: "Uint64" }
                          Columns { Name: "indexed" Type: "Uint64" }
                          KeyColumnNames: ["key"]
                        }
                        IndexDescription {
                          Name: "Index"
                          KeyColumnNames: ["indexed"]
                        }
                    )");
                }
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            NKikimrSchemeOp::TCdcStreamDescription streamDesc;
            streamDesc.SetName("Stream");
            streamDesc.SetMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly);
            streamDesc.SetFormat(NKikimrSchemeOp::ECdcStreamFormatProto);
            streamDesc.SetVirtualTimestamps(vt);
            streamDesc.SetUserSIDs(userSIDs);
            streamDesc.SetTraceIds(traceIds);

            if (state) {
                streamDesc.SetState(*state);
            }

            TString strDesc;
            const bool ok = google::protobuf::TextFormat::PrintToString(streamDesc, &strDesc);
            UNIT_ASSERT_C(ok, "protobuf serialization failed");

            const TString path = !onIndex ? "/MyRoot" : "/MyRoot/Table/Index";
            const TString tableName = !onIndex ? "Table": "indexImplTable";

            TestCreateCdcStream(runtime, ++t.TxId, path, Sprintf(R"(
                TableName: "%s"
                StreamDescription { %s }
            )", tableName.c_str(), strDesc.c_str()));
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            TestDescribeResult(DescribePrivatePath(runtime, path + "/" + tableName + "/Stream"), {
                NLs::PathExist,
                NLs::StreamVirtualTimestamps(vt),
                NLs::StreamUserSIDs(userSIDs),
                NLs::StreamTraceIds(traceIds),
            });
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamSimple, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateStream(t);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamOnIndexTable, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateStream(t, {}, false, true);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamExplicitReady, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateStream(t, NKikimrSchemeOp::ECdcStreamStateReady);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamOnIndexTableExplicitReady, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateStream(t, NKikimrSchemeOp::ECdcStreamStateReady, false, true);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamWithInitialScan, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateStream(t, NKikimrSchemeOp::ECdcStreamStateScan);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamOnIndexTableWithInitialScan, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateStream(t, NKikimrSchemeOp::ECdcStreamStateScan, false, true);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamWithVirtualTimestamps, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateStream(t, {}, true);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamOnIndexTableWithVirtualTimestamps, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateStream(t, {}, true, true);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamOnIndexTableWithUserSIDs, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateStream(t, {}, true, true, true);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamOnIndexTableWithTraceIds, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateStream(t, {}, true, true, true, true);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamWithAwsRegion, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.GetTestEnvOptions().EnableChangefeedDynamoDBStreamsFormat(true);

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusAccepted}, AlterUserAttrs({{"__document_api_version", "1"}}));
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream"
                  Mode: ECdcStreamModeNewAndOldImages
                  Format: ECdcStreamFormatDynamoDBStreamsJson
                  AwsRegion: "ru-central1"
                }
            )");
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
                    NLs::PathExist,
                    NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeNewAndOldImages),
                    NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson),
                    NLs::StreamAwsRegion("ru-central1"),
                });
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamWithResolvedTimestamps, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                  ResolvedTimestampsIntervalMs: 1000
                }
            )");
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
                    NLs::StreamResolvedTimestamps(TDuration::MilliSeconds(1000)),
                });
            }
        });
    }

    const TString KeyRangeStream = R"(
        TableName: "Table"
        StreamDescription {
          Name: "Stream"
          Mode: ECdcStreamModeUpdate
          Format: ECdcStreamFormatJson
          VirtualTimestamps: true
          ResolvedTimestampsIntervalMs: 1000
          UserAttributes {
            Key: "__async_replication"
            Value: "{\"id\":\"1\",\"path\":\"/Root/replica\",\"supports_key_range_autopartitioning\":true}"
          }
        }
    )";

    void CheckKeyRangeStream(TTestActorRuntime& runtime) {
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::StreamPartitioningMode(NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange),
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamWithKeyRangePartitioning, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.GetTestEnvOptions().EnableCdcKeyRangePartitioning(true);

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", KeyRangeStream);
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                CheckKeyRangeStream(runtime);
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamWithSchemaChanges, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatJson
                  SchemaChanges: true
                }
            )");
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
                    NLs::StreamSchemaChanges(true),
                });
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(DisableStream, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", R"(
                    TableName: "Table"
                    StreamDescription {
                      Name: "Stream"
                      Mode: ECdcStreamModeKeysOnly
                      Format: ECdcStreamFormatProto
                    }
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
                    NLs::PathExist,
                    NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly),
                    NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
                    NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
                });
            }

            auto request = AlterCdcStreamRequest(++t.TxId, "/MyRoot", R"(
                TableName: "Table"
                StreamName: "Stream"
                Disable {}
            )");
            t.TestEnv->ReliablePropose(runtime, request, {
                NKikimrScheme::StatusAccepted,
                NKikimrScheme::StatusMultipleModifications,
            });
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
                NLs::PathExist,
                NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly),
                NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
                NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateDisabled),
            });
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(GetReadyStream, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.GetTestEnvOptions().EnableChangefeedInitialScan(true);

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                runtime.GetAppData().DisableCdcAutoSwitchingToReadyStateForTests = true;

                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", R"(
                    TableName: "Table"
                    StreamDescription {
                      Name: "Stream"
                      Mode: ECdcStreamModeKeysOnly
                      Format: ECdcStreamFormatProto
                      State: ECdcStreamStateScan
                    }
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
                    NLs::PathExist,
                    NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly),
                    NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
                    NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateScan),
                });
            }

            const auto lockTxId = t.TxId;
            auto request = AlterCdcStreamRequest(++t.TxId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamName: "Stream"
                GetReady {
                  LockTxId: %lu
                }
            )", lockTxId));
            request->Record.MutableTransaction(0)->MutableLockGuard()->SetOwnerTxId(lockTxId);

            t.TestEnv->ReliablePropose(runtime, request, {
                NKikimrScheme::StatusAccepted,
                NKikimrScheme::StatusMultipleModifications,
            });
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
                NLs::PathExist,
                NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly),
                NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
                NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
            });
        });
    }

    void DropStream(TTestWithReboots& t, const TMaybe<NKikimrSchemeOp::ECdcStreamState>& state = Nothing(), bool onIndex = false) {
        t.GetTestEnvOptions()
            .EnableChangefeedInitialScan(true)
            .EnableChangefeedsOnIndexTables(true);

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            const TString path = !onIndex ? "/MyRoot" : "/MyRoot/Table/Index";
            const TString tableName = !onIndex ? "Table": "indexImplTable";

            {
                TInactiveZone inactive(activeZone);
                runtime.GetAppData().DisableCdcAutoSwitchingToReadyStateForTests = true;

                if (!onIndex) {
                    TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                        Name: "Table"
                        Columns { Name: "key" Type: "Uint64" }
                        Columns { Name: "value" Type: "Uint64" }
                        KeyColumnNames: ["key"]
                    )");
                } else {
                    TestCreateIndexedTable(runtime, ++t.TxId, "/MyRoot", R"(
                        TableDescription {
                          Name: "Table"
                          Columns { Name: "key" Type: "Uint64" }
                          Columns { Name: "indexed" Type: "Uint64" }
                          KeyColumnNames: ["key"]
                        }
                        IndexDescription {
                          Name: "Index"
                          KeyColumnNames: ["indexed"]
                        }
                    )");
                }
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                NKikimrSchemeOp::TCdcStreamDescription streamDesc;
                streamDesc.SetName("Stream");
                streamDesc.SetMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly);
                streamDesc.SetFormat(NKikimrSchemeOp::ECdcStreamFormatProto);

                if (state) {
                    streamDesc.SetState(*state);
                }

                TString strDesc;
                const bool ok = google::protobuf::TextFormat::PrintToString(streamDesc, &strDesc);
                UNIT_ASSERT_C(ok, "protobuf serialization failed");

                TestCreateCdcStream(runtime, ++t.TxId, path, Sprintf(R"(
                    TableName: "%s"
                    StreamDescription { %s }
                )", tableName.c_str(), strDesc.c_str()));
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            TestDropCdcStream(runtime, ++t.TxId, path, Sprintf(R"(
                TableName: "%s"
                StreamName: "Stream"
            )", tableName.c_str()));
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            TestDescribeResult(DescribePrivatePath(runtime, path + "/" + tableName + "/Stream"), {NLs::PathNotExist});
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(DropStreamSimple, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        DropStream(t);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(DropStreamOnIndexTable, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        DropStream(t, {}, true);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(DropStreamExplicitReady, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        DropStream(t, NKikimrSchemeOp::ECdcStreamStateReady);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(DropStreamOnIndexTableExplicitReady, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        DropStream(t, NKikimrSchemeOp::ECdcStreamStateReady, true);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(DropStreamCreatedWithInitialScan, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        DropStream(t, NKikimrSchemeOp::ECdcStreamStateScan);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(DropStreamOnIndexTableCreatedWithInitialScan, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        DropStream(t, NKikimrSchemeOp::ECdcStreamStateScan, true);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(DropMultipleStreams, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", R"(
                    TableName: "Table"
                    StreamDescription {
                      Name: "Stream1"
                      Mode: ECdcStreamModeKeysOnly
                      Format: ECdcStreamFormatProto
                    }
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", R"(
                    TableName: "Table"
                    StreamDescription {
                      Name: "Stream2"
                      Mode: ECdcStreamModeKeysOnly
                      Format: ECdcStreamFormatProto
                    }
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                // Verify both streams exist
                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream1"), {NLs::PathExist});
                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream2"), {NLs::PathExist});
            }

            // Drop both streams in one go
            auto request = DropCdcStreamRequest(++t.TxId, "/MyRoot", R"(
                TableName: "Table"
                StreamName: "Stream1"
                StreamName: "Stream2"
            )");
            t.TestEnv->ReliablePropose(runtime, request, {
                NKikimrScheme::StatusAccepted,
                NKikimrScheme::StatusMultipleModifications,
            });
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                // Verify both streams are deleted
                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream1"), {NLs::PathNotExist});
                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream2"), {NLs::PathNotExist});
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateDropRecreate, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            {
                auto request = CreateCdcStreamRequest(++t.TxId, "/MyRoot", R"(
                    TableName: "Table"
                    StreamDescription {
                      Name: "Stream"
                      Mode: ECdcStreamModeKeysOnly
                      Format: ECdcStreamFormatProto
                    }
                )");
                t.TestEnv->ReliablePropose(runtime, request, {
                    NKikimrScheme::StatusAccepted,
                    NKikimrScheme::StatusAlreadyExists,
                    NKikimrScheme::StatusMultipleModifications,
                });
            }
            t.TestEnv->TestWaitNotification(runtime, t.TxId);
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathExist});

            {
                auto request = DropCdcStreamRequest(++t.TxId, "/MyRoot", R"(
                    TableName: "Table"
                    StreamName: "Stream"
                )");
                t.TestEnv->ReliablePropose(runtime, request, {
                    NKikimrScheme::StatusAccepted,
                    NKikimrScheme::StatusMultipleModifications,
                });
            }
            t.TestEnv->TestWaitNotification(runtime, t.TxId);
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathNotExist});

            {
                auto request = CreateCdcStreamRequest(++t.TxId, "/MyRoot", R"(
                    TableName: "Table"
                    StreamDescription {
                      Name: "Stream"
                      Mode: ECdcStreamModeKeysOnly
                      Format: ECdcStreamFormatProto
                    }
                )");
                t.TestEnv->ReliablePropose(runtime, request, {
                    NKikimrScheme::StatusAccepted,
                    NKikimrScheme::StatusAlreadyExists,
                    NKikimrScheme::StatusMultipleModifications,
                });
            }
            t.TestEnv->TestWaitNotification(runtime, t.TxId);
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {NLs::PathExist});
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(Attributes, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            auto request = CreateCdcStreamRequest(++t.TxId, "/MyRoot", R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                  UserAttributes { Key: "key" Value: "value" }
                }
            )");
            t.TestEnv->ReliablePropose(runtime, request, {
                NKikimrScheme::StatusAccepted,
                NKikimrScheme::StatusAlreadyExists,
                NKikimrScheme::StatusMultipleModifications,
            });
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
                    NLs::UserAttrsHas({
                        {"key", "value"},
                    })
                });
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(RacySplitAndDropTable, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", R"(
                    TableName: "Table"
                    StreamDescription {
                      Name: "Stream"
                      Mode: ECdcStreamModeKeysOnly
                      Format: ECdcStreamFormatProto
                    }
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
                runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_TRACE);
            }

            TestSplitTable(runtime, ++t.TxId, "/MyRoot/Table", Sprintf(R"(
                SourceTabletId: %lu
                SplitBoundary {
                    KeyPrefix {
                        Tuple { Optional { Uint64: 2 } }
                    }
                }
            )", TTestTxConfig::FakeHiveTablets));
            TestDropTable(runtime, ++t.TxId, "/MyRoot", "Table");
            t.TestEnv->TestWaitNotification(runtime, {t.TxId - 1, t.TxId});

            {
                TInactiveZone inactive(activeZone);
                TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
                    NLs::PathNotExist,
                });
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(InitialScan, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.GetTestEnvOptions().EnableChangefeedInitialScan(true);

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);

                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                for (ui64 i = 1; i < 10; ++i) {
                    NKikimrMiniKQL::TResult result;
                    TString error;
                    NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, TTestTxConfig::FakeHiveTablets, Sprintf(R"(
                        (
                            (let key '( '('key (Uint64 '%lu) ) ) )
                            (let row '( '('value (Uint64 '%lu) ) ) )
                            (return (AsList (UpdateRow '__user__Table key row) ))
                        )
                    )", i, 10 * i), result, error);

                    UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, error);
                    UNIT_ASSERT_VALUES_EQUAL(error, "");
                }

                TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", R"(
                    TableName: "Table"
                    StreamDescription {
                      Name: "Stream"
                      Mode: ECdcStreamModeKeysOnly
                      Format: ECdcStreamFormatProto
                      State: ECdcStreamStateScan
                    }
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            NKikimrSchemeOp::ECdcStreamState state;
            do {
                state = DescribePrivatePath(runtime, "/MyRoot/Table/Stream")
                    .GetPathDescription().GetCdcStreamDescription().GetState();
            } while (state != NKikimrSchemeOp::ECdcStreamStateReady);
        });
    }

    bool CheckPartitionRegistrations(TTestActorRuntime& runtime,
            const NKikimrSchemeOp::TPersQueueGroupDescription::TPartition& partition,
            const TMap<TString, NKikimrPQ::TMessageGroupInfo::EState>& expected)
    {
        auto request = MakeHolder<TEvPersQueue::TEvRequest>();
        auto& record = *request->Record.MutablePartitionRequest();
        record.SetPartition(partition.GetPartitionId());
        auto& cmd = *record.MutableCmdGetMaxSeqNo();
        for (const auto& [sourceId, _] : expected) {
            cmd.AddSourceId(sourceId);
        }

        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, partition.GetTabletId(), sender, request.Release());
        auto response = runtime.GrabEdgeEvent<TEvPersQueue::TEvResponse>(sender);
        const auto& result = response->Get()->Record.GetPartitionResponse().GetCmdGetMaxSeqNoResult().GetSourceIdInfo();
        UNIT_ASSERT_VALUES_EQUAL(result.size(), expected.size());
        for (const auto& item : result) {
            if (item.GetState() != expected.at(item.GetSourceId())) {
                return false;
            }
        }
        return true;
    }

<<<<<<< HEAD
    struct TItem {
        TString Path;
        ui32 ExpectedPartitionCount;
    };

    void CheckRegistrations(TTestActorRuntime& runtime, const TItem& table, const TItem& topic,
            const google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TTablePartition>* initialTablePartitions = nullptr)
=======
    void CreateCompressedStream(TTestWithReboots& t, const TMaybe<i32>& compressionLevel) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            NKikimrSchemeOp::TCdcStreamDescription streamDesc;
            streamDesc.SetName("Stream");
            streamDesc.SetMode(NKikimrSchemeOp::ECdcStreamModeUpdate);
            streamDesc.SetFormat(NKikimrSchemeOp::ECdcStreamFormatJson);
            streamDesc.SetCompression(NKikimrSchemeOp::ECdcStreamCompressionZstd);
            if (compressionLevel) {
                streamDesc.SetCompressionLevel(*compressionLevel);
            }

            TString strDesc;
            UNIT_ASSERT_C(google::protobuf::TextFormat::PrintToString(streamDesc, &strDesc),
                "protobuf serialization failed");

            TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                StreamDescription { %s }
            )", strDesc.c_str()));
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            }

            const auto describe = DescribePrivatePath(runtime, "/MyRoot/Table/Stream");
            const auto& persisted = describe.GetPathDescription().GetCdcStreamDescription();
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(persisted.GetCompression()),
                static_cast<ui32>(NKikimrSchemeOp::ECdcStreamCompressionZstd));
            UNIT_ASSERT_VALUES_EQUAL(persisted.GetCompressionLevel(), compressionLevel.GetOrElse(3));
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamWithZstdDefaultLevel, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateCompressedStream(t, Nothing());
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(CreateStreamWithZstdExplicitLevel, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        CreateCompressedStream(t, 7);
    }

    void CheckRegistrations(TTestActorRuntime& runtime, ui32 tablePartitionCount,
            const TVector<TVector<ui32>>& shardsByPartition, const TVector<ui64>& retiredShards = {})
>>>>>>> 1aba3c668ab (fix schemeshard: skip unfinished CDC streams when initializing split and merge destinations)
    {
        const auto table = DescribePath(runtime, "/MyRoot/Table", true, true);
        const auto& shards = table.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), tablePartitionCount);

        const auto topic = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl");
        const auto& partitions = topic.GetPathDescription().GetPersQueueGroup().GetPartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), shardsByPartition.size());

        for (const auto& partition : partitions) {
            const auto& registered = shardsByPartition.at(partition.GetPartitionId());
            TMap<TString, NKikimrPQ::TMessageGroupInfo::EState> expected;
            for (const auto tabletId : retiredShards) {
                expected.emplace(NPQ::NSourceIdEncoding::EncodeSimple(ToString(tabletId)), NKikimrPQ::TMessageGroupInfo::STATE_UNKNOWN);
            }
            for (ui32 index = 0; index < tablePartitionCount; ++index) {
                const auto sourceId = NPQ::NSourceIdEncoding::EncodeSimple(ToString(shards.Get(index).GetDatashardId()));
                const auto state = IsIn(registered, index)
                    ? NKikimrPQ::TMessageGroupInfo::STATE_REGISTERED
                    : NKikimrPQ::TMessageGroupInfo::STATE_UNKNOWN;
                UNIT_ASSERT(expected.emplace(sourceId, state).second);
            }
            const auto deadline = runtime.GetCurrentTime() + TDuration::Seconds(60);
            while (!CheckPartitionRegistrations(runtime, partition, expected)) {
                UNIT_ASSERT_C(runtime.GetCurrentTime() < deadline, "Wrong registrations in partition " << partition.GetPartitionId());
                runtime.SimulateSleep(TDuration::Seconds(1));
            }
        }
    }

<<<<<<< HEAD
    void SplitTable(TTestWithReboots& t, const TString& cdcStreamDesc) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
=======
    void SplitTable(TTestWithReboots& t, const TString& cdcStreamDesc, bool withNeighbor = false) {
        RunWithoutDefaultDirectory(t, [&](TTestActorRuntime& runtime, bool& activeZone) {
>>>>>>> 1aba3c668ab (fix schemeshard: skip unfinished CDC streams when initializing split and merge destinations)
            NKikimrScheme::TEvDescribeSchemeResult initialTableDesc;
            {
                TInactiveZone inactive(activeZone);

                TestCreateTable(runtime, ++t.TxId, "/MyRoot", Sprintf(R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint32" }
                    Columns { Name: "value" Type: "Uint32" }
                    KeyColumnNames: ["key"]
                    UniformPartitionsCount: %u
                )", withNeighbor ? 2u : 1u));
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
                initialTableDesc = DescribePath(runtime, "/MyRoot/Table", true, true);

                TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", cdcStreamDesc);
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            TestSplitTable(runtime, ++t.TxId, "/MyRoot/Table", Sprintf(R"(
                SourceTabletId: %lu
                SplitBoundary {
                    KeyPrefix {
                        Tuple { Optional { Uint32: 2 } }
                    }
                }
            )", initialTableDesc.GetPathDescription().GetTablePartitions(0).GetDatashardId()));
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                if (t.GetTestEnvOptions().EnableCdcKeyRangePartitioning_.value_or(false)) {
                    CheckKeyRangeStream(runtime);
                }
                UploadRow(runtime, "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});
                const auto parent = initialTableDesc.GetPathDescription().GetTablePartitions(0).GetDatashardId();
                if (withNeighbor) {
                    UploadRow(runtime, "/MyRoot/Table", 1, {1}, {2}, {TCell::Make(2u)}, {TCell::Make(2u)});
                    UploadRow(runtime, "/MyRoot/Table", 2, {1}, {2}, {TCell::Make(Max<ui32>())}, {TCell::Make(Max<ui32>())});
                    CheckRegistrations(runtime, 3, {{0, 1}, {2}}, {parent});
                } else {
                    UploadRow(runtime, "/MyRoot/Table", 1, {1}, {2}, {TCell::Make(Max<ui32>())}, {TCell::Make(Max<ui32>())});
                    CheckRegistrations(runtime, 2, {{0, 1}}, {parent});
                }
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(SplitTableSimple, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        SplitTable(t, R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(SplitTableResolvedTimestamps, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        SplitTable(t, R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              ResolvedTimestampsIntervalMs: 1000
            }
        )");
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(SplitTableKeyRange, 2, 1, false, WithNeighbor) {
        t.GetTestEnvOptions().EnableCdcKeyRangePartitioning(true);
        SplitTable(t, KeyRangeStream, WithNeighbor);
    }

    void MergeTable(TTestWithReboots& t, const TString& cdcStreamDesc) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            NKikimrScheme::TEvDescribeSchemeResult initialTableDesc;
            {
                TInactiveZone inactive(activeZone);

                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint32" }
                    Columns { Name: "value" Type: "Uint32" }
                    KeyColumnNames: ["key"]
                    UniformPartitionsCount: 2
                    PartitionConfig {
                      PartitioningPolicy {
                        MinPartitionsCount: 1
                      }
                    }
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
                initialTableDesc = DescribePath(runtime, "/MyRoot/Table", true, true);

                TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", cdcStreamDesc);
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            const auto& parents = initialTableDesc.GetPathDescription().GetTablePartitions();
            TestSplitTable(runtime, ++t.TxId, "/MyRoot/Table", Sprintf(R"(
                SourceTabletId: %lu
                SourceTabletId: %lu
            )", parents.Get(0).GetDatashardId(), parents.Get(1).GetDatashardId()));
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                UploadRow(runtime, "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});
                UploadRow(runtime, "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(Max<ui32>())}, {TCell::Make(Max<ui32>())});
                if (t.GetTestEnvOptions().EnableCdcKeyRangePartitioning_.value_or(false)) {
                    CheckKeyRangeStream(runtime);
                }
                CheckRegistrations(runtime, 1, {{0}, {0}}, {parents.Get(0).GetDatashardId(), parents.Get(1).GetDatashardId()});
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(MergeTableSimple, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        MergeTable(t, R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(MergeTableResolvedTimestamps, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        MergeTable(t, R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
              ResolvedTimestampsIntervalMs: 1000
            }
        )");
    }

<<<<<<< HEAD
    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(RacySplitTableAndCreateStream, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
=======
    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(MergeTableKeyRange, 2, 1, false) {
        t.GetTestEnvOptions().EnableCdcKeyRangePartitioning(true);
        MergeTable(t, KeyRangeStream);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(RacySplitTableAndCreateStream, 2, 1, false, KeyRange) {
        t.GetTestEnvOptions().EnableCdcKeyRangePartitioning(KeyRange);
        RunWithoutDefaultDirectory(t, [&](TTestActorRuntime& runtime, bool& activeZone) {
>>>>>>> 1aba3c668ab (fix schemeshard: skip unfinished CDC streams when initializing split and merge destinations)
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            AsyncSplitTable(runtime, ++t.TxId, "/MyRoot/Table", Sprintf(R"(
                SourceTabletId: %lu
                SplitBoundary {
                    KeyPrefix {
                        Tuple { Optional { Uint64: 2 } }
                    }
                }
            )", TTestTxConfig::FakeHiveTablets));

            AsyncCreateCdcStream(runtime, ++t.TxId, "/MyRoot", KeyRange ? KeyRangeStream : TString(R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                }
            )"));

            t.TestEnv->TestWaitNotification(runtime, {t.TxId - 1, t.TxId});

            {
                TInactiveZone inactive(activeZone);
                if (KeyRange) {
                    CheckKeyRangeStream(runtime);
                }
                CheckRegistrations(runtime, 2, {{0, 1}});
            }
        });
    }

    void PqTransactions(TTestWithReboots& t) {
        t.GetTestEnvOptions()
            .EnableChangefeedInitialScan(true);

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Uint64" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);
            }

            TestCreateCdcStream(runtime, ++t.TxId, "/MyRoot", R"(
                TableName: "Table"
                StreamDescription {
                  Name: "Stream"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                  State: ECdcStreamStateScan
                }
            )");
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                NKikimrSchemeOp::ECdcStreamState state;
                do {
                    runtime.SimulateSleep(TDuration::Seconds(1));
                    state = DescribePrivatePath(runtime, "/MyRoot/Table/Stream")
                        .GetPathDescription().GetCdcStreamDescription().GetState();
                } while (state != NKikimrSchemeOp::ECdcStreamStateReady);
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(WithPqTransactions, 2 /*rebootBuckets*/, 1 /*pipeResetBuckets*/, false /*killOnCommit*/) {
        PqTransactions(t);
    }

} // TCdcStreamWithRebootsTests
