#include <ydb/public/api/protos/ydb_export.pb.h>
#include <ydb/public/api/protos/ydb_coordination.pb.h>
#include <ydb/public/api/protos/ydb_import.pb.h>
#include <ydb/public/api/protos/ydb_rate_limiter.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <ydb/core/backup/common/checksum.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/tx/tx_allocator_client/actor_client.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/grpc_services/rpc_export_base.h>
#include <ydb/core/kesus/tablet/events.h>
#include <ydb/core/metering/metering.h>
#include <ydb/core/protos/s3_settings.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tablet_flat/shared_cache_events.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/shard_reader.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/schemeshard_billing_helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard_export_helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard_export_tablet_request.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/local_indexes.h>
#include <ydb/core/tx/schemeshard/ut_helpers/mon_helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/schemeshard_counters.h>
#include <ydb/core/tx/schemeshard/ut_helpers/ut_backup_restore_common.h>
#include <ydb/core/wrappers/s3_wrapper.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/public/lib/value/value.h>

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/public/issue/protos/issue_severity.pb.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/hook/hook.h>

#include <ydb/library/testlib/backup_test_enums/backup_test_enums.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/testlib/parquet_helpers/parquet_helpers.h>

#include <arrow/api.h>

#include <util/string/builder.h>
#include <util/folder/tempdir.h>
#include <util/generic/algorithm.h>
#include <util/stream/file.h>
#include <util/stream/str.h>
#include <util/string/cast.h>
#include <util/string/printf.h>
#include <util/system/env.h>

#include <exception>
#include <stdexcept>

using namespace NSchemeShardUT_Private;
using namespace NKikimr::NWrappers::NTestHelpers;

using TTablesWithAttrs = TVector<std::pair<TString, TMap<TString, TString>>>;

using namespace NKikimr::Tests;

namespace {

    using NKikimr::EBackupTestDataFormat;
    namespace TEvKesus = NKikimr::NKesus::TEvKesus;

    template <typename TRpc>
    typename TRpc::TResponse CallOperationRpc(TTestBasicRuntime& runtime,
            typename TRpc::TRequest request, const TString& userSID = {})
    {
        TMaybe<TString> token;
        if (userSID) {
            token = NACLib::TUserToken(userSID, TVector<TString>{}).SerializeAsString();
        }
        auto future = NKikimr::NRpcService::DoLocalRpc<TRpc>(
            std::move(request), "/MyRoot", token, runtime.GetActorSystem(0));
        runtime.WaitFor("operation RPC response", [&] { return future.HasValue() || future.HasException(); });
        return future.GetValueSync();
    }

    const char* ExportDataFormatSettings(EBackupTestDataFormat format) {
        switch (format) {
            case EBackupTestDataFormat::Csv:
                return "ydb_dump {}";
            case EBackupTestDataFormat::Parquet:
                return "parquet {}";
        }
        Y_ABORT("Unexpected backup test data format");
    }

    TString ExportDataFileExtension(EBackupTestDataFormat format) {
        return NKikimr::NDataShard::NBackupRestoreTraits::DataFileExtension(
            ToDataFormat(format), ECompressionCodec::None);
    }

    // Both flags are inert for CSV, so every format-parametrized test sets them.
    void EnableParquetFormats(TTestBasicRuntime& runtime) {
        runtime.GetAppData().FeatureFlags.SetEnableExportInParquet(true);
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
    }

    Y_TEST_HOOK_BEFORE_RUN(InitAwsAPI) {
        NKikimr::InitAwsAPI();
    }

    Y_TEST_HOOK_AFTER_RUN(ShutdownAwsAPI) {
        NKikimr::ShutdownAwsAPI();
    }

    void Run(TTestBasicRuntime& runtime, TTestEnv& env, const std::variant<TVector<TString>, TTablesWithAttrs>& tablesVar, const TString& request,
            Ydb::StatusIds::StatusCode expectedStatus = Ydb::StatusIds::SUCCESS,
            const TString& dbName = "/MyRoot", bool serverless = false, const TString& userSID = "", const TString& peerName = "",
            const TVector<TString>& cdcStreams = {}, bool checkAutoDropping = false,
            const TVector<TString>& columnTables = {}) {

        TTablesWithAttrs tables;

        if (std::holds_alternative<TVector<TString>>(tablesVar)) {
            for (const auto& table : std::get<TVector<TString>>(tablesVar)) {
                tables.emplace_back(table, TMap<TString, TString>{});
            }
        } else {
            tables = std::get<TTablesWithAttrs>(tablesVar);
        }

        ui64 txId = 100;

        ui64 schemeshardId = TTestTxConfig::SchemeShard;
        if (dbName != "/MyRoot") {
            TestCreateExtSubDomain(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s"
            )", TStringBuf(serverless ? "/MyRoot/Shared" : dbName).RNextTok('/').data()));
            env.TestWaitNotification(runtime, txId);

            const auto describeResult = DescribePath(runtime, serverless ? "/MyRoot/Shared" : dbName);
            const auto subDomainPathId = describeResult.GetPathId();

            TestAlterExtSubDomain(runtime, ++txId, "/MyRoot", Sprintf(R"(
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
                Name: "%s"
                StoragePools {
                  Name: "name_User_kind_hdd-1"
                  Kind: "common"
                }
                StoragePools {
                  Name: "name_User_kind_hdd-2"
                  Kind: "external"
                }
            )", TStringBuf(serverless ? "/MyRoot/Shared" : dbName).RNextTok('/').data()));
            env.TestWaitNotification(runtime, txId);

            if (serverless) {
                const auto attrs = AlterUserAttrs({
                    {"cloud_id", "CLOUD_ID_VAL"},
                    {"folder_id", "FOLDER_ID_VAL"},
                    {"database_id", "DATABASE_ID_VAL"}
                });

                TestCreateExtSubDomain(runtime, ++txId, "/MyRoot", Sprintf(R"(
                    Name: "%s"
                    ResourcesDomainKey {
                        SchemeShard: %lu
                        PathId: %lu
                    }
                )", TStringBuf(dbName).RNextTok('/').data(), TTestTxConfig::SchemeShard, subDomainPathId), attrs);
                env.TestWaitNotification(runtime, txId);

                TestAlterExtSubDomain(runtime, ++txId, "/MyRoot", Sprintf(R"(
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    ExternalSchemeShard: true
                    ExternalHive: false
                    Name: "%s"
                    StoragePools {
                      Name: "name_User_kind_hdd-1"
                      Kind: "common"
                    }
                    StoragePools {
                      Name: "name_User_kind_hdd-2"
                      Kind: "external"
                    }
                )", TStringBuf(dbName).RNextTok('/').data()));
                env.TestWaitNotification(runtime, txId);
            }

            TestDescribeResult(DescribePath(runtime, dbName), {
                NLs::PathExist,
                NLs::ExtractTenantSchemeshard(&schemeshardId)
            });
        }

        for (const auto& [table, attrs] : tables) {
            TVector<std::pair<TString, TString>> attrsVec;
            attrsVec.assign(attrs.begin(), attrs.end());
            const auto userAttrs = AlterUserAttrs(attrsVec);
            TestCreateTable(runtime, schemeshardId, ++txId, dbName, table, {
                NKikimrScheme::StatusAccepted,
                NKikimrScheme::StatusAlreadyExists,
            }, userAttrs);
            env.TestWaitNotification(runtime, txId, schemeshardId);
        }

        for (const auto& table : columnTables) {
            TestCreateColumnTable(runtime, schemeshardId, ++txId, dbName, table);
            env.TestWaitNotification(runtime, txId, schemeshardId);
        }

        for (const auto& cdcStream : cdcStreams) {
            TestCreateCdcStream(runtime, schemeshardId, ++txId, dbName, cdcStream);
            env.TestWaitNotification(runtime, txId, schemeshardId);
        }

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);

        const auto initialStatus = expectedStatus == Ydb::StatusIds::PRECONDITION_FAILED
            ? expectedStatus
            : Ydb::StatusIds::SUCCESS;
        TestExport(runtime, schemeshardId, ++txId, dbName, request, userSID, peerName, initialStatus);
        env.TestWaitNotification(runtime, txId, schemeshardId);

        if (initialStatus != Ydb::StatusIds::SUCCESS) {
            return;
        }

        const ui64 exportId = txId;
        TestGetExport(runtime, schemeshardId, exportId, dbName, expectedStatus);

        if (!runtime.GetAppData().FeatureFlags.GetEnableExportAutoDropping() && checkAutoDropping) {
          auto desc = DescribePath(runtime, "/MyRoot");
          Cerr << "desc: " << desc.GetPathDescription().ChildrenSize()<< Endl;
          UNIT_ASSERT(desc.GetPathDescription().ChildrenSize() > 1);

          bool foundExportDir = false;
          bool foundOriginalTable = false;

          for (size_t i = 0; i < desc.GetPathDescription().ChildrenSize(); ++i) {
              const auto& child = desc.GetPathDescription().GetChildren(i);
              const auto& name = child.GetName();

              if (name.StartsWith("Table")) {
                  foundOriginalTable = true;
              } else if (name.StartsWith("export-")) {
                  foundExportDir = true;
                  auto exportDirDesc = DescribePath(runtime, "/MyRoot/" + name);
                  UNIT_ASSERT(exportDirDesc.GetPathDescription().ChildrenSize() >= 1);
                  UNIT_ASSERT_EQUAL(exportDirDesc.GetPathDescription().GetChildren(0).GetName(), "0");
              }
          }

          UNIT_ASSERT(foundExportDir);
          UNIT_ASSERT(foundOriginalTable);
        } else if (checkAutoDropping) {
          auto desc = DescribePath(runtime, "/MyRoot");
          Cerr << "desc: " << desc.GetPathDescription().ChildrenSize()<< Endl;
          for (size_t i = 0; i < desc.GetPathDescription().ChildrenSize(); ++i) {
              const auto& child = desc.GetPathDescription().GetChildren(i);
              const auto& name = child.GetName();
              UNIT_ASSERT(!name.StartsWith("export-"));
          }
        }

        TestForgetExport(runtime, schemeshardId, ++txId, dbName, exportId);
        env.TestWaitNotification(runtime, exportId, schemeshardId);

        TestGetExport(runtime, schemeshardId, exportId, dbName, Ydb::StatusIds::NOT_FOUND);
    }

    const Ydb::Table::PartitioningSettings& GetPartitioningSettings(
        const Ydb::Table::CreateTableRequest& tableDescription
    ) {
        UNIT_ASSERT_C(tableDescription.has_partitioning_settings(), tableDescription.DebugString());
        return tableDescription.partitioning_settings();
    }

    const Ydb::Table::PartitioningSettings& GetIndexTablePartitioningSettings(
        const Ydb::Table::CreateTableRequest& tableDescription
    ) {
        UNIT_ASSERT_C(tableDescription.indexes_size(), tableDescription.DebugString());

        const auto& index = tableDescription.indexes(0);
        UNIT_ASSERT_C(index.has_global_index(), index.DebugString());
        UNIT_ASSERT_C(index.global_index().has_settings(), index.DebugString());

        const auto& settings = index.global_index().settings();
        UNIT_ASSERT_C(settings.has_partitioning_settings(), settings.DebugString());
        return settings.partitioning_settings();
    }

    // It might be an overkill to convert expectedString to expectedProto and back to .DebugString(),
    // but it allows us to ignore whitespace differences when comparing the protobufs.
    auto CreateProtoComparator(TString&& expectedString) {
        return [expectedString = std::move(expectedString)](const auto& proto) {
            std::decay_t<decltype(proto)> expectedProto;
            UNIT_ASSERT_C(
                google::protobuf::TextFormat::ParseFromString(expectedString, &expectedProto),
                expectedString
            );
            UNIT_ASSERT_STRINGS_EQUAL(proto.DebugString(), expectedProto.DebugString());
        };
    }

    void CheckTableScheme(const TString& scheme, auto&& fieldGetter, auto&& fieldChecker) {
        Ydb::Table::CreateTableRequest proto;
        UNIT_ASSERT_C(
            google::protobuf::TextFormat::ParseFromString(scheme, &proto),
            scheme
        );
        fieldChecker(fieldGetter(proto));
    }

    void CheckPermissions(const TString& permissions, auto&& fieldChecker) {
        Ydb::Scheme::ModifyPermissionsRequest proto;
        UNIT_ASSERT_C(
            google::protobuf::TextFormat::ParseFromString(permissions, &proto),
            permissions
        );
        fieldChecker(proto);
    }

    NJson::TJsonValue ParseCompletionMarker(const TString& content) {
        NJson::TJsonValue marker;
        UNIT_ASSERT_C(NJson::ReadJsonTree(content, &marker), content);
        UNIT_ASSERT_C(marker.IsMap(), content);
        UNIT_ASSERT_C(marker["version"].IsInteger(), content);
        UNIT_ASSERT_VALUES_EQUAL(marker["version"].GetInteger(), 1);
        UNIT_ASSERT_C(marker["export_id"].IsString(), content);
        return marker;
    }

    class TExportFixture : public NUnitTest::TBaseFixture {
    public:
        void ViewExportWithOptionalSqlBackup(bool enableSqlBackup) {
            Env();
            auto& runtime = Runtime();
            runtime.GetAppData().FeatureFlags.SetEnableViewExport(true);
            UNIT_ASSERT(runtime.GetAppData().SqlBackupProvider);
            if (!enableSqlBackup) {
                runtime.GetAppData().SqlBackupProvider = nullptr;
            }

            ui64 txId = 100;
            TestCreateView(runtime, ++txId, "/MyRoot", R"(
                Name: "View" QueryText: "SELECT 1"
            )");
            Env().TestWaitNotification(runtime, txId);

            TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items { source_path: "/MyRoot/View" destination_prefix: "view" }
                }
            )", S3Port()));
            Env().TestWaitNotification(runtime, txId);

            const auto result = TestGetExport(runtime, txId, "/MyRoot",
                enableSqlBackup ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::CANCELLED);
            if (!enableSqlBackup) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetResponse().GetEntry().DebugString(),
                    "SQL object import/export is not supported");
            }
        }

        void RunS3(const TVector<TString>& tables, const TString& requestTpl, Ydb::StatusIds::StatusCode expectedStatus = Ydb::StatusIds::SUCCESS, bool checkS3FilesExistence = true) {
            auto requestStr = Sprintf(requestTpl.c_str(), S3Port());
            NKikimrExport::TCreateExportRequest request;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(requestStr, &request));

            Env(); // Init test env
            Runtime().GetAppData().FeatureFlags.SetEnableEncryptedExport(true);

            Run(Runtime(), Env(), tables, requestStr, expectedStatus, "/MyRoot", false);

            auto calcPath = [&](const TString& targetPath, const TString& file) {
                TString canonPath = (targetPath.StartsWith("/") || targetPath.empty()) ? targetPath : TString("/") + targetPath;
                TString result = canonPath;
                result += '/';
                result += file;
                if (request.GetExportToS3Settings().has_encryption_settings()) {
                    result += ".enc";
                }
                return result;
            };

            if (expectedStatus == Ydb::StatusIds::SUCCESS && checkS3FilesExistence) {
                for (auto& path : GetExportTargetPaths(requestStr)) {
                    UNIT_ASSERT_C(HasS3File(calcPath(path, "metadata.json")), calcPath(path, "metadata.json"));
                    UNIT_ASSERT_C(HasS3File(calcPath(path, "scheme.pb")), calcPath(path, "scheme.pb"));
                    TString prefix = "/" + NBackup::NormalizeItemPrefix(NBackup::NormalizeItemPath(path));
                    if (!prefix.EndsWith('/')) {
                        prefix += '/';
                    }
                    UNIT_ASSERT_C(HasS3File(prefix + "data_complete.json"), prefix);
                }
                TString prefix = "/" + NKikimr::NSchemeShard::GetExportCompletionPrefix(request.GetExportToS3Settings());
                if (!prefix.EndsWith('/')) {
                    prefix += '/';
                }
                UNIT_ASSERT_C(HasS3File(prefix + "export_complete.json"), prefix);
            }
        }

        bool HasS3File(const TString& path) {
            auto it = S3Mock().GetData().find(path);
            return it != S3Mock().GetData().end();
        }

        template <class T>
        void CheckHasAllS3Files(std::initializer_list<T> paths) {
            for (const T& path : paths) {
                UNIT_ASSERT_C(HasS3File(path), "Path \"" << path << "\" is expected to exist in S3");
            }
        }

        template <class T>
        void CheckNoSuchS3Files(std::initializer_list<T> paths) {
            for (const T& path : paths) {
                UNIT_ASSERT_C(!HasS3File(path), "Path \"" << path << "\" is expected not to exist in S3");
            }
        }

        template <class T>
        void CheckNoS3Prefix(std::initializer_list<T> prefixes) {
            for (const T& prefix : prefixes) {
                for (auto&& [fileName, _] : S3Mock().GetData()) {
                    UNIT_ASSERT_C(!fileName.StartsWith(prefix), "S3 path \"" << fileName << "\" has prefix \"" << prefix << "\", which is not expected prefix");
                }
            }
        }

        TString GetS3FileContent(const TString& path) {
            auto it = S3Mock().GetData().find(path);
            if (it != S3Mock().GetData().end()) {
                return it->second;
            }
            return {};
        }

        NKikimrExport::TCreateExportRequest PrepareSchemaMappingCollisionExport() {
            Env();
            Runtime().GetAppData().FeatureFlags.SetEnableEncryptedExport(true);
            ui64 txId = 100;
            TestMkDir(Runtime(), ++txId, "/MyRoot", "Tab");
            Env().TestWaitNotification(Runtime(), txId);
            TestMkDir(Runtime(), ++txId, "/MyRoot/Tab", "MyRoot");
            Env().TestWaitNotification(Runtime(), txId);
            for (const TString& parent : {TString("/MyRoot"), TString("/MyRoot/Tab/MyRoot")}) {
                TestCreateTable(Runtime(), ++txId, parent, R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Utf8" }
                    KeyColumnNames: ["key"]
                )");
                Env().TestWaitNotification(Runtime(), txId);
            }

            NKikimrExport::TCreateExportRequest request;
            auto& settings = *request.MutableExportToS3Settings();
            settings.set_endpoint(TStringBuilder() << "localhost:" << S3Port());
            settings.set_scheme(Ydb::Export::ExportToS3Settings::HTTP);
            settings.set_source_path("/MyRoot/Tab");
            settings.set_destination_prefix("backup");
            auto* item = settings.add_items();
            item->set_source_path("/MyRoot/Table");
            item->set_destination_prefix("a");
            item = settings.add_items();
            item->set_source_path("/MyRoot/Tab/MyRoot/Table");
            item->set_destination_prefix("b");
            return request;
        }

        ui64 StartCompletionMarkerExport(bool autoDropping = true, ui32 partitions = 2) {
            Env();
            Runtime().GetAppData().FeatureFlags.SetEnableExportAutoDropping(autoDropping);
            TestCreateTable(Runtime(), 100, "/MyRoot", Sprintf(R"(
                Name: "Table"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
                UniformPartitionsCount: %u
            )", partitions));
            Env().TestWaitNotification(Runtime(), 100);
            TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    number_of_retries: 2
                    items { source_path: "/MyRoot/Table" destination_prefix: "backup/table" }
                }
            )", S3Port()));
            return 101;
        }

        NKikimrExport::TListExportsResponse ListExports(ui64 pageSize = 10, const TString& pageToken = {}) {
            return TestListExports(Runtime(), "/MyRoot", pageSize, pageToken);
        }

        void CheckExportsHiddenWhileForgetting(bool cancelled) {
            using namespace NKikimr::NWrappers::NExternalStorage;
            Env();
            Runtime().GetAppData().FeatureFlags.SetEnableExportAutoDropping(false);
            ui64 txId = 100;
            TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
                Name: "Table"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            Env().TestWaitNotification(Runtime(), txId);

            TVector<ui64> exportIds;
            for (ui32 i = 0; i < 5; ++i) {
                // Do not recapture marker requests released by earlier cancelled exports.
                const TString markerKey = Sprintf("backup%u/data_complete.json", i);
                TBlockEvents<TEvPutObjectRequest> markers(Runtime(), [cancelled, markerKey](auto& ev) {
                    return cancelled && TString(ev->Get()->Request.GetKey()) == markerKey;
                });
                const ui64 exportId = ++txId;
                TestExport(Runtime(), exportId, "/MyRoot", Sprintf(R"(
                    ExportToS3Settings {
                        endpoint: "localhost:%d"
                        scheme: HTTP
                        items { source_path: "/MyRoot/Table" destination_prefix: "backup%u" }
                    }
                )", S3Port(), i));
                if (cancelled) {
                    Runtime().WaitFor("table marker upload", [&] { return !markers.empty(); });
                    TestCancelExport(Runtime(), ++txId, "/MyRoot", exportId);
                }
                Env().TestWaitNotification(Runtime(), exportId);
                TestGetExport(Runtime(), exportId, "/MyRoot",
                    cancelled ? Ydb::StatusIds::CANCELLED : Ydb::StatusIds::SUCCESS);
                markers.Stop().Unblock();
                exportIds.push_back(exportId);
            }

            const auto before = ListExports();
            UNIT_ASSERT_VALUES_EQUAL(before.EntriesSize(), 5);
            for (ui32 i = 0; i < exportIds.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(before.GetEntries(i).GetId(), exportIds[4 - i]);
                UNIT_ASSERT_VALUES_EQUAL(before.GetEntries(i).GetStatus(),
                    cancelled ? Ydb::StatusIds::CANCELLED : Ydb::StatusIds::SUCCESS);
            }

            TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(Runtime(), [](auto& ev) {
                return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropTable;
            });
            // Hide the newest export and one between visible exports to exercise both pagination loops.
            for (ui32 i : {4, 2}) {
                TestForgetExport(Runtime(), ++txId, "/MyRoot", exportIds[i]);
            }
            Runtime().WaitFor("export cleanup blocked", [&] { return drops.size() == 2; });

            const auto firstPage = ListExports(2);
            UNIT_ASSERT_VALUES_EQUAL(firstPage.EntriesSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(firstPage.GetEntries(0).GetId(), exportIds[3]);
            UNIT_ASSERT_VALUES_EQUAL(firstPage.GetEntries(1).GetId(), exportIds[1]);
            UNIT_ASSERT_VALUES_EQUAL(firstPage.GetNextPageToken(), "2");
            const auto secondPage = ListExports(2, firstPage.GetNextPageToken());
            UNIT_ASSERT_VALUES_EQUAL(secondPage.EntriesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(secondPage.GetEntries(0).GetId(), exportIds[0]);
            UNIT_ASSERT_VALUES_EQUAL(secondPage.GetNextPageToken(), "0");

            for (ui32 i : {3, 1, 0}) {
                TestForgetExport(Runtime(), ++txId, "/MyRoot", exportIds[i]);
            }
            const auto empty = ListExports();
            UNIT_ASSERT_VALUES_EQUAL(empty.EntriesSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(empty.GetNextPageToken(), "0");

            drops.Stop().Unblock();
            for (ui64 exportId : exportIds) {
                Env().TestWaitNotification(Runtime(), exportId);
                TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
            }
        }

        ui64 StartCompletionMarkerExportWithDeleteBacklog(TBlockEvents<TEvHive::TEvDeleteTabletReply>& initial) {
            THashSet<ui64> offline;
            auto states = Runtime().AddObserver<TEvDataShard::TEvStateChanged>([&](const auto& ev) {
                if (ev->Get()->Record.GetState() == NKikimr::NDataShard::TShardState::Offline) {
                    offline.insert(ev->Get()->Record.GetTabletId());
                }
            });
            const auto id = StartCompletionMarkerExport(true, 3);
            Runtime().WaitFor("All backup shards reported Offline", [&] {
                return offline.size() == 3 && !initial.empty();
            });
            // Offline notifications commit separately. Hold the first acknowledgement
            // while the remaining two deletions enter the queue behind the occupied slot.
            Runtime().SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL(initial.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(initial.front()->Get()->Record.ShardLocalIdxSize(), 1);
            return id;
        }

        void CheckPacedDeleteRetries(bool loseReply, bool missingStatus, bool disableBeforeRecovery = false) {
            Env();
            Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
            Runtime().GetAppData().SchemeShardConfig.SetMaxBackupDeleteBatchesInFlightPerHive(1);
            TBlockEvents<TEvHive::TEvDeleteTabletReply> initial(Runtime(), [](const auto& ev) {
                return ev->Cookie != 0;
            });
            const auto id = StartCompletionMarkerExportWithDeleteBacklog(initial);
            TVector<NKikimrHive::TEvDeleteTablet> sent;
            auto requests = Runtime().AddObserver<TEvHive::TEvDeleteTablet>([&](const auto& ev) {
                if (ev->Cookie) {
                    sent.push_back(ev->Get()->Record);
                }
            });
            TBlockEvents<TEvHive::TEvDeleteTabletReply> first(Runtime(), [](const auto& ev) {
                return ev->Cookie && ev->Get()->Record.ShardLocalIdxSize() == 2;
            });
            initial.Stop().Unblock();
            Runtime().WaitFor("Hive accepted both backup shard deletions", [&] { return !first.empty(); });
            UNIT_ASSERT_VALUES_EQUAL(sent.size(), 1);
            const auto original = sent.front();
            UNIT_ASSERT_VALUES_EQUAL(original.ShardLocalIdxSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(original.TabletIDSize(), 2);
            UNIT_ASSERT_UNEQUAL(original.GetTabletID(0), original.GetTabletID(1));
            first.Stop();
            if (loseReply) {
                if (disableBeforeRecovery) {
                    Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(false);
                }
                // A new SchemeShard has only the persistent origin, shard and tablet IDs.
                RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
            } else {
                auto& reply = first.front()->Get()->Record;
                if (missingStatus) {
                    // An absent proto2 status reads as OK; it does not confirm deletion.
                    reply.ClearStatus();
                } else {
                    reply.SetShardLocalIdx(1, reply.GetShardLocalIdx(0));
                }
            }
            first.Unblock();
            Runtime().WaitFor("resubmitted unacknowledged delete identities", [&] {
                return sent.size() >= (loseReply && !disableBeforeRecovery ? 2u : 3u);
            });
            THashMap<ui64, ui64> originalIds;
            for (size_t n = 0; n < 2; ++n) {
                originalIds[original.GetShardLocalIdx(n)] = original.GetTabletID(n);
            }
            THashSet<ui64> retried;
            for (size_t n = 1; n < sent.size(); ++n) {
                const auto& req = sent[n];
                UNIT_ASSERT(!req.HasTxId_Deprecated());
                if (!loseReply || disableBeforeRecovery) {
                    UNIT_ASSERT_VALUES_EQUAL(req.ShardLocalIdxSize(), 1);
                }
                UNIT_ASSERT_VALUES_EQUAL(req.GetShardOwnerId(), original.GetShardOwnerId());
                for (size_t pos = 0; pos < req.ShardLocalIdxSize(); ++pos) {
                    UNIT_ASSERT_VALUES_EQUAL(originalIds.at(req.GetShardLocalIdx(pos)), req.GetTabletID(pos));
                    retried.insert(req.GetShardLocalIdx(pos));
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(retried.size(), 2);
            Env().TestWaitNotification(Runtime(), id);
            TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::SUCCESS);
            CheckCompletionMarkerContents(id);
        }

        void CheckCompletionMarkerContents(ui64 exportId) {
            for (const auto* path : {"/backup/table/data_complete.json", "/backup/table/export_complete.json"}) {
                const auto marker = ParseCompletionMarker(GetS3FileContent(path));
                UNIT_ASSERT_VALUES_EQUAL_C(marker["export_id"].GetString(), ToString(exportId), path);
            }
        }

        void RebootDuringMarkerUpload(bool operationMarker, bool afterPut) {
            using namespace NKikimr::NWrappers::NExternalStorage;
            Env();
            const TString fileName = operationMarker ? "export_complete.json" : "data_complete.json";
            size_t dataRequests = 0;
            size_t markerRequests = 0;
            auto observer = Runtime().AddObserver<TEvPutObjectRequest>([&](auto& ev) {
                const TString key(ev->Get()->Request.GetKey());
                dataRequests += key.EndsWith(".csv");
                markerRequests += key.EndsWith(fileName);
            });
            TBlockEvents<TEvPutObjectRequest> requests(Runtime(), [&](auto& ev) {
                return !afterPut && TString(ev->Get()->Request.GetKey()).EndsWith(fileName);
            });
            TBlockEvents<NKikimr::NSchemeShard::TEvPrivate::TEvExportCompletionUploadResult> results(Runtime(), [&](auto& ev) {
                return afterPut && ((ev->Get()->ItemIdx == Max<ui32>()) == operationMarker);
            });
            const ui64 exportId = StartCompletionMarkerExport();
            Runtime().WaitFor("completion marker publication", [&] {
                return afterPut ? !results.empty() : !requests.empty();
            });
            UNIT_ASSERT_VALUES_EQUAL(dataRequests, 2);
            const TString path = "/backup/table/" + fileName;
            UNIT_ASSERT_VALUES_EQUAL(HasS3File(path), afterPut);
            const auto status = TestGetExport(Runtime(), exportId, "/MyRoot");
            UNIT_ASSERT_VALUES_EQUAL(status.GetResponse().GetEntry().GetProgress(), Ydb::Export::ExportProgress::PROGRESS_TRANSFER_DATA);

            requests.Stop();
            results.Stop();
            RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
            Env().TestWaitNotification(Runtime(), exportId);
            TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
            CheckCompletionMarkerContents(exportId);
            UNIT_ASSERT_VALUES_EQUAL(dataRequests, 2);
            UNIT_ASSERT_VALUES_EQUAL(markerRequests, 2);

            // A result from the uploader that died with the previous SchemeShard
            // must not change the recovered operation.
            results.Unblock();
            TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        }

        void CompletionMarkerUploadFailure(
            bool operationMarker,
            bool retryable,
            size_t failures,
            bool success)
        {
            using namespace NKikimr::NWrappers::NExternalStorage;
            Runtime().AuditLogBackends = CreateTestAuditLogBackends(AuditLines);
            Env();
            size_t attempts = 0;
            const TString fileName = operationMarker ? "export_complete.json" : "data_complete.json";
            auto observer = Runtime().AddObserver<TEvPutObjectRequest>([&](auto& ev) {
                const TString key(ev->Get()->Request.GetKey());
                if (!key.EndsWith(fileName) || ++attempts > failures) {
                    return;
                }
                Aws::Client::AWSError<Aws::S3::S3Errors> error(
                    retryable ? Aws::S3::S3Errors::SLOW_DOWN : Aws::S3::S3Errors::ACCESS_DENIED,
                    retryable ? "SlowDown" : "AccessDenied", "Injected marker upload failure", retryable);
                error.SetResponseCode(retryable ? Aws::Http::HttpResponseCode::SERVICE_UNAVAILABLE
                    : Aws::Http::HttpResponseCode::FORBIDDEN);
                Runtime().Send(new IEventHandle(ev->Sender, ev->Recipient,
                    new TEvPutObjectResponse(key, TEvPutObjectResponse::TOutcome(std::move(error)))), 0, true);
                ev.Reset();
            });
            const ui64 exportId = StartCompletionMarkerExport();
            Env().TestWaitNotification(Runtime(), exportId);
            const auto status = TestGetExport(Runtime(), exportId, "/MyRoot",
                success ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(attempts, success ? failures + 1 : (retryable ? 3 : 1));
            if (success) {
                CheckCompletionMarkerContents(exportId);
            } else {
                UNIT_ASSERT(!HasS3File("/backup/table/export_complete.json"));
                UNIT_ASSERT_VALUES_EQUAL(HasS3File("/backup/table/data_complete.json"), operationMarker);
                const auto& entry = status.GetResponse().GetEntry();
                UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
                UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Injected marker upload failure");
                UNIT_ASSERT_VALUES_EQUAL(entry.GetIssues(0).severity(), ui32(NYql::TSeverityIds::S_ERROR));

                const auto list = ListExports();
                UNIT_ASSERT_VALUES_EQUAL(list.EntriesSize(), 1);
                const auto& listed = list.GetEntries(0);
                UNIT_ASSERT_VALUES_EQUAL(listed.GetId(), exportId);
                UNIT_ASSERT_VALUES_EQUAL(listed.GetStatus(), Ydb::StatusIds::CANCELLED);
                UNIT_ASSERT_VALUES_EQUAL(listed.IssuesSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(listed.GetIssues(0).message(), entry.GetIssues(0).message());

                Runtime().WaitFor("export end audit record", [&] {
                    return AnyOf(AuditLines, [](const auto& line) { return line.find("operation=EXPORT END") != std::string::npos; });
                }, TDuration::Seconds(10));
                const auto line = FindAuditLine(AuditLines, "operation=EXPORT END");
                UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR");
                UNIT_ASSERT_STRING_CONTAINS(line, "reason=" + entry.GetIssues(0).message());
            }
        }

        ui64 ExportWithRetryInjection(ui64 txId, const TString& compression = "", const TString& encryptionBlock = "", ui64 minWriteBatchSize = 1, const TString& formatBlock = "") {
            TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_DEBUG);

            if (encryptionBlock) {
                Runtime().GetAppData().FeatureFlags.SetEnableEncryptedExport(true);
            }
            if (formatBlock.Contains("parquet")) {
                Runtime().GetAppData().FeatureFlags.SetEnableExportInParquet(true);
            }

            THolder<IEventHandle> injectResult;
            auto prevObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                switch (ev->GetTypeRewrite()) {
                    case TEvDataShard::EvProposeTransaction: {
                        auto& record = ev->Get<TEvDataShard::TEvProposeTransaction>()->Record;
                        if (record.GetTxKind() != NKikimrTxDataShard::ETransactionKind::TX_KIND_SCHEME) {
                            return TTestActorRuntime::EEventAction::PROCESS;
                        }

                        NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
                        UNIT_ASSERT(schemeTx.ParseFromString(record.GetTxBody()));

                        if (schemeTx.HasBackup()) {
                            schemeTx.MutableBackup()->MutableScanSettings()->SetRowsBatchSize(1);
                            schemeTx.MutableBackup()->MutableS3Settings()->MutableLimits()->SetMinWriteBatchSize(minWriteBatchSize);
                            record.SetTxBody(schemeTx.SerializeAsString());
                        }

                        return TTestActorRuntime::EEventAction::PROCESS;
                    }

                    case NWrappers::NExternalStorage::EvUploadPartResponse: {
                        if (injectResult) {
                            return TTestActorRuntime::EEventAction::PROCESS;
                        }

                        auto response = MakeHolder<NWrappers::NExternalStorage::TEvUploadPartResponse>(
                            std::nullopt,
                            Aws::Utils::Outcome<Aws::S3::Model::UploadPartResult, Aws::S3::S3Error>(
                                Aws::Client::AWSError<Aws::S3::S3Errors>(Aws::S3::S3Errors::SLOW_DOWN, true)
                            )
                        );
                        injectResult = MakeHolder<IEventHandle>(ev->Recipient, ev->Sender, response.Release(), ev->Flags, ev->Cookie);
                        return TTestActorRuntime::EEventAction::DROP;
                    }

                    default: {
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }
                }
            });

            TString compressionLine;
            if (compression) {
                compressionLine = Sprintf(R"(compression: "%s")", compression.c_str());
            }

            TString extraSettings;
            if (compressionLine || encryptionBlock || formatBlock) {
                extraSettings = compressionLine + "\n" + encryptionBlock + "\n" + formatBlock;
            }

            const auto exportId = ++txId;
            TestExport(Runtime(), exportId, "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                  endpoint: "localhost:%d"
                  scheme: HTTP
                  number_of_retries: 10
                  items {
                    source_path: "/MyRoot/Table"
                    destination_prefix: ""
                  }
                  %s
                }
            )", S3Port(), extraSettings.c_str()));

            if (!injectResult) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&injectResult](IEventHandle&) -> bool {
                    return bool(injectResult);
                });
                Runtime().DispatchEvents(opts);
            }

            Runtime().SetObserverFunc(prevObserver);
            Runtime().Send(injectResult.Release(), 0, true);

            Env().TestWaitNotification(Runtime(), exportId);
            TestGetExport(Runtime(), exportId, "/MyRoot");

            return txId;
        }

        void TearDown(NUnitTest::TTestContext&) override {
            if (S3ServerMock) {
                S3ServerMock = Nothing();
                S3ServerPort = 0;
            }
        }

        using TDelayFunc = std::function<bool(TAutoPtr<IEventHandle>&)>;

        void Cancel(const TVector<TString>& tables, const TString& request, TDelayFunc delayFunc) {
            std::vector<std::string> auditLines;
            Runtime().AuditLogBackends = std::move(CreateTestAuditLogBackends(auditLines));

            Env(); // Init test env
            ui64 txId = 100;

            for (const auto& table : tables) {
                TestCreateTable(Runtime(), ++txId, "/MyRoot", table);
                Env().TestWaitNotification(Runtime(), txId);
            }

            TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
            TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);

            THolder<IEventHandle> delayed;
            auto prevObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                if (delayFunc(ev)) {
                    delayed.Reset(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });

            TestExport(Runtime(), ++txId, "/MyRoot", request);
            const ui64 exportId = txId;

            // Check audit record for export start
            {
                auto line = FindAuditLine(auditLines, "operation=EXPORT START");
                UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
                UNIT_ASSERT_STRING_CONTAINS(line, "operation=EXPORT START");
                UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", exportId));
                UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=");  // can't check the value
                UNIT_ASSERT_STRING_CONTAINS(line, "subject={none}");
                UNIT_ASSERT_STRING_CONTAINS(line, "database=/MyRoot");
                UNIT_ASSERT_STRING_CONTAINS(line, "status=SUCCESS");
                UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=SUCCESS");
                UNIT_ASSERT(!line.contains("reason"));
                UNIT_ASSERT(!line.contains("start_time"));
                UNIT_ASSERT(!line.contains("end_time"));
            }

            if (!delayed) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&delayed](IEventHandle&) -> bool {
                    return bool(delayed);
                });
                Runtime().DispatchEvents(opts);
            }

            Runtime().SetObserverFunc(prevObserver);

            TestCancelExport(Runtime(), ++txId, "/MyRoot", exportId);
            Runtime().Send(delayed.Release(), 0, true);
            Env().TestWaitNotification(Runtime(), exportId);

            // Check audit record for export end
            //
            {
                auto line = FindAuditLine(auditLines, "operation=EXPORT END");
                UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
                UNIT_ASSERT_STRING_CONTAINS(line, "operation=EXPORT END");
                UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", exportId));
                UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=");  // can't check the value
                UNIT_ASSERT_STRING_CONTAINS(line, "subject={none}");
                UNIT_ASSERT_STRING_CONTAINS(line, "database=/MyRoot");
                UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR");
                UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=CANCELLED");
                UNIT_ASSERT_STRING_CONTAINS(line, "reason=Cancelled");
                UNIT_ASSERT_STRING_CONTAINS(line, "start_time=");
                UNIT_ASSERT_STRING_CONTAINS(line, "end_time=");
            }

            TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);

            TestForgetExport(Runtime(), ++txId, "/MyRoot", exportId);
            Env().TestWaitNotification(Runtime(), exportId);

            TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        }

        void CancelUponTransferringShouldSucceed(const TVector<TString>& tables, const TString& request) {
            Cancel(tables, Sprintf(request.c_str(), S3Port()), [](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                    return false;
                }

                return ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record
                    .GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpBackup;
            });
        }

        void CancelShouldSucceed(TDelayFunc delayFunc) {
            Cancel({
                R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Utf8" }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: ["key"]
                )",
            }, Sprintf(R"(
                ExportToS3Settings {
                  endpoint: "localhost:%d"
                  scheme: HTTP
                  items {
                    source_path: "/MyRoot/Table"
                    destination_prefix: ""
                  }
                }
            )", S3Port()), delayFunc);
        }

        void DropCopiesBeforeTransferring(ui32 tablesCount) {
            Env(); // Init test env
            ui64 txId = 100;

            for (ui32 i = 1; i <= tablesCount; ++i) {
                TestCreateTable(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
                    Name: "Table%d"
                    Columns { Name: "key" Type: "Utf8" }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: ["key"]
                )", i));
                Env().TestWaitNotification(Runtime(), txId);
            }

            TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
            TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);

            bool dropNotification = false;
            THolder<IEventHandle> delayed;
            auto prevObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                switch (ev->GetTypeRewrite()) {
                case TEvSchemeShard::EvModifySchemeTransaction:
                    break;
                case TEvSchemeShard::EvNotifyTxCompletionResult:
                    if (dropNotification) {
                        delayed.Reset(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    return TTestActorRuntime::EEventAction::PROCESS;
                default:
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

                const auto* msg = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>();
                if (msg->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables) {
                    dropNotification = true;
                }

                return TTestActorRuntime::EEventAction::PROCESS;
            });

            TStringBuilder items;
            for (ui32 i = 1; i <= tablesCount; ++i) {
                items << "items {"
                    << " source_path: \"/MyRoot/Table" << i << "\""
                    << " destination_prefix: \"\""
                << " }";
            }

            TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                  endpoint: "localhost:%d"
                  scheme: HTTP
                  %s
                }
            )", S3Port(), items.c_str()));
            const ui64 exportId = txId;

            if (!delayed) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&delayed](IEventHandle&) -> bool {
                    return bool(delayed);
                });
                Runtime().DispatchEvents(opts);
            }

            Runtime().SetObserverFunc(prevObserver);

            for (ui32 i = 0; i < tablesCount; ++i) {
                TestDropTable(Runtime(), ++txId, Sprintf("/MyRoot/export-%" PRIu64, exportId), ToString(i));
                Env().TestWaitNotification(Runtime(), txId);
            }

            Runtime().Send(delayed.Release(), 0, true);
            Env().TestWaitNotification(Runtime(), exportId);

            TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);

            TestForgetExport(Runtime(), ++txId, "/MyRoot", exportId);
            Env().TestWaitNotification(Runtime(), exportId);

            TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        }

        void RebootDuringFinish(bool rejectUploadParts, Ydb::StatusIds::StatusCode expectedStatus) {
            S3Settings().WithRejectUploadParts(rejectUploadParts);

            Env(); // Init test env
            ui64 txId = 100;

            TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
                Name: "Table"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            Env().TestWaitNotification(Runtime(), txId);

            UpdateRow(Runtime(), "Table", 1, "valueA");
            UpdateRow(Runtime(), "Table", 2, "valueB");

            TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::S3_WRAPPER, NActors::NLog::PRI_TRACE);
            TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
            TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);

            TMaybe<ui64> backupTxId;
            TMaybe<ui64> tabletId;
            bool delayed = false;

            auto prevObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                switch (ev->GetTypeRewrite()) {
                    case TEvDataShard::EvProposeTransaction: {
                        auto& record = ev->Get<TEvDataShard::TEvProposeTransaction>()->Record;
                        if (record.GetTxKind() != NKikimrTxDataShard::ETransactionKind::TX_KIND_SCHEME) {
                            return TTestActorRuntime::EEventAction::PROCESS;
                        }

                        NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
                        UNIT_ASSERT(schemeTx.ParseFromString(record.GetTxBody()));

                        if (schemeTx.HasBackup()) {
                            backupTxId = record.GetTxId();
                            // hijack
                            schemeTx.MutableBackup()->MutableScanSettings()->SetRowsBatchSize(1);
                            schemeTx.MutableBackup()->MutableS3Settings()->MutableLimits()->SetMinWriteBatchSize(1);
                            record.SetTxBody(schemeTx.SerializeAsString());
                        }

                        return TTestActorRuntime::EEventAction::PROCESS;
                    }

                    case TEvDataShard::EvProposeTransactionResult: {
                        if (!backupTxId) {
                            return TTestActorRuntime::EEventAction::PROCESS;
                        }

                        const auto& record = ev->Get<TEvDataShard::TEvProposeTransactionResult>()->Record;
                        if (record.GetTxId() != *backupTxId) {
                            return TTestActorRuntime::EEventAction::PROCESS;
                        }

                        tabletId = record.GetOrigin();
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }

                    case NWrappers::NExternalStorage::EvCompleteMultipartUploadRequest:
                    case NWrappers::NExternalStorage::EvAbortMultipartUploadRequest:
                        delayed = true;
                        return TTestActorRuntime::EEventAction::DROP;

                    default:
                        return TTestActorRuntime::EEventAction::PROCESS;
                }
            });

            TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                  endpoint: "localhost:%d"
                  scheme: HTTP
                  items {
                    source_path: "/MyRoot/Table"
                    destination_prefix: ""
                  }
                }
            )", S3Port()));
            const ui64 exportId = txId;

            if (!delayed || !tabletId) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&delayed, &tabletId](IEventHandle&) -> bool {
                    return delayed && tabletId;
                });
                Runtime().DispatchEvents(opts);
            }

            Runtime().SetObserverFunc(prevObserver);

            RebootTablet(Runtime(), *tabletId, Runtime().AllocateEdgeActor());
            Env().TestWaitNotification(Runtime(), exportId);

            TestGetExport(Runtime(), exportId, "/MyRoot", expectedStatus);

            TestForgetExport(Runtime(), ++txId, "/MyRoot", exportId);
            Env().TestWaitNotification(Runtime(), exportId);

            TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        }

        void ShouldCheckQuotas(const TSchemeLimits& limits, Ydb::StatusIds::StatusCode expectedFailStatus) {
            const TString userSID = "user@builtin";
            EnvOptions().SystemBackupSIDs({userSID});
            Env(); // Init test env

            SetSchemeshardSchemaLimits(Runtime(), limits);

            const TVector<TString> tables = {
                R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Utf8" }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: ["key"]
                )",
            };
            const TString request = Sprintf(R"(
                ExportToS3Settings {
                  endpoint: "localhost:%d"
                  scheme: HTTP
                  items {
                    source_path: "/MyRoot/Table"
                    destination_prefix: ""
                  }
                }
            )", S3Port());

            Run(Runtime(), Env(), tables, request, expectedFailStatus);
            Run(Runtime(), Env(), tables, request, Ydb::StatusIds::SUCCESS, "/MyRoot", false, userSID);
        }

        ui64 CreateExportKesus(bool enableExport = true) {
            if (enableExport) {
                TControlBoard::SetValue(1, Runtime().GetAppData().Icb->BackupControls.S3Controls.EnableKesusExport);
            }
            TestCreateKesus(Runtime(), 100, "/MyRoot", R"(
                Name: "Coordination"
                Config {
                    self_check_period_millis: 1234
                    session_grace_period_millis: 5678
                    read_consistency_mode: CONSISTENCY_MODE_STRICT
                    attach_consistency_mode: CONSISTENCY_MODE_RELAXED
                    rate_limiter_counters_mode: RATE_LIMITER_COUNTERS_MODE_DETAILED
                }
            )");
            Env().TestWaitNotification(Runtime(), 100);
            return DescribePath(Runtime(), "/MyRoot/Coordination").GetPathDescription().GetKesus().GetKesusTabletId();
        }

        template <typename TResult, typename TRequest>
        void SendKesusRequest(ui64 tabletId, THolder<TRequest> request) {
            const auto sender = Runtime().AllocateEdgeActor();
            Runtime().SendToPipe(tabletId, sender, request.Release(), 0, GetPipeConfigWithRetries());
            const auto response = Runtime().GrabEdgeEventRethrow<TResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS,
                response->Get()->Record.DebugString());
        }

        static NKikimrKesus::TStreamingQuoterResource MakeExportKesusResource(const TString& path, bool root = true) {
            NKikimrKesus::TStreamingQuoterResource resource;
            resource.SetResourcePath(path);
            auto* config = resource.MutableHierarchicalDRRResourceConfig();
            if (root) {
                config->SetMaxUnitsPerSecond(100);
                config->SetMaxBurstSizeCoefficient(1.5);
                config->SetPrefetchCoefficient(0.4);
                config->SetPrefetchWatermark(0.6);
                auto* metering = resource.MutableAccountingConfig();
                metering->SetReportPeriodMs(5000);
                metering->SetAccountPeriodMs(1000);
                metering->SetCollectPeriodSec(30);
                metering->SetProvisionedUnitsPerSecond(25);
            }
            return resource;
        }

        void AddExportKesusResource(ui64 tabletId, const NKikimrKesus::TStreamingQuoterResource& resource) {
            auto request = MakeHolder<TEvKesus::TEvAddQuoterResource>();
            *request->Record.MutableResource() = resource;
            SendKesusRequest<TEvKesus::TEvAddQuoterResourceResult>(tabletId, std::move(request));
        }

        void AddExportKesusResource(ui64 tabletId, const TString& path, bool root = true) {
            AddExportKesusResource(tabletId, MakeExportKesusResource(path, root));
        }

        void DeleteExportKesusResource(ui64 tabletId, const TString& path) {
            auto request = MakeHolder<TEvKesus::TEvDeleteQuoterResource>();
            request->Record.SetResourcePath(path);
            SendKesusRequest<TEvKesus::TEvDeleteQuoterResourceResult>(tabletId, std::move(request));
        }

        void SetExportKesusResourceLimit(ui64 tabletId, const TString& path, double limit) {
            auto request = MakeHolder<TEvKesus::TEvUpdateQuoterResource>();
            request->Record.MutableResource()->SetResourcePath(path);
            request->Record.MutableResource()->MutableHierarchicalDRRResourceConfig()->SetMaxUnitsPerSecond(limit);
            SendKesusRequest<TEvKesus::TEvUpdateQuoterResourceResult>(tabletId, std::move(request));
        }

        void AddExportKesusSemaphore(ui64 tabletId, const TString& name, ui64 limit, const TString& data = {}) {
            SendKesusRequest<TEvKesus::TEvCreateSemaphoreResult>(tabletId,
                MakeHolder<TEvKesus::TEvCreateSemaphore>("/MyRoot/Coordination", name, limit, data));
        }

        void DeleteExportKesusSemaphore(ui64 tabletId, const TString& name) {
            SendKesusRequest<TEvKesus::TEvDeleteSemaphoreResult>(tabletId,
                MakeHolder<TEvKesus::TEvDeleteSemaphore>("/MyRoot/Coordination", name, false));
        }

        template <typename TReadFile>
        static TVector<Ydb::RateLimiter::Resource> ReadExportedKesusResources(
            const NBackup::TMetadata& metadata, const TReadFile& readFile)
        {
            UNIT_ASSERT(metadata.GetRateLimiterResources());
            TVector<Ydb::RateLimiter::Resource> resources;
            for (const auto& entry : *metadata.GetRateLimiterResources()) {
                UNIT_ASSERT_VALUES_EQUAL(entry.ExportPrefix,
                    Sprintf("rate_limiter_resources/%03u", ui32(resources.size() + 1)));
                Ydb::RateLimiter::CreateResourceRequest request;
                UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(
                    readFile(entry.ExportPrefix + "/create_rate_limiter.pb"), &request), entry.ExportPrefix);
                UNIT_ASSERT(request.coordination_node_path().empty());
                UNIT_ASSERT(request.resource().resource_path().empty());
                auto& resource = resources.emplace_back(std::move(*request.mutable_resource()));
                resource.set_resource_path(entry.ResourcePath);
            }
            return resources;
        }

        TVector<Ydb::RateLimiter::Resource> ReadExportedKesusResources() {
            const auto metadata = NBackup::TMetadata::Deserialize(GetS3FileContent("/coordination/metadata.json"));
            return ReadExportedKesusResources(metadata, [&](const TString& path) {
                return GetS3FileContent("/coordination/" + path);
            });
        }

        template <typename TReadFile>
        static TVector<Ydb::Coordination::SessionRequest::CreateSemaphore> ReadExportedKesusSemaphores(
            const NBackup::TMetadata& metadata, const TReadFile& readFile)
        {
            UNIT_ASSERT(metadata.GetSemaphores());
            TVector<Ydb::Coordination::SessionRequest::CreateSemaphore> semaphores;
            for (const auto& entry : *metadata.GetSemaphores()) {
                UNIT_ASSERT_VALUES_EQUAL(entry.ExportPrefix, Sprintf("semaphores/%03u", ui32(semaphores.size() + 1)));
                auto& semaphore = semaphores.emplace_back();
                UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(
                    readFile(entry.ExportPrefix + "/create_semaphore.pb"), &semaphore), entry.ExportPrefix);
                UNIT_ASSERT_VALUES_EQUAL(semaphore.name(), entry.Name);
                UNIT_ASSERT_VALUES_EQUAL(semaphore.req_id(), 0);
            }
            return semaphores;
        }

        TVector<Ydb::Coordination::SessionRequest::CreateSemaphore> ReadExportedKesusSemaphores() {
            const auto metadata = NBackup::TMetadata::Deserialize(GetS3FileContent("/coordination/metadata.json"));
            return ReadExportedKesusSemaphores(metadata, [&](const TString& path) {
                return GetS3FileContent("/coordination/" + path);
            });
        }

        static void CheckExportedKesusSemaphore(const Ydb::Coordination::SessionRequest::CreateSemaphore& semaphore,
            const TString& name, ui64 limit, const TString& data = {})
        {
            UNIT_ASSERT_VALUES_EQUAL(semaphore.name(), name);
            UNIT_ASSERT_VALUES_EQUAL_C(semaphore.limit(), limit, name);
            UNIT_ASSERT_VALUES_EQUAL_C(semaphore.data(), data, name);
        }

        static void CheckExportedKesusResource(const Ydb::RateLimiter::Resource& resource, bool root) {
            if (root) {
                UNIT_ASSERT_VALUES_EQUAL(resource.hierarchical_drr().max_units_per_second(), 100);
                UNIT_ASSERT_VALUES_EQUAL(resource.hierarchical_drr().max_burst_size_coefficient(), 1.5);
                UNIT_ASSERT_VALUES_EQUAL(resource.hierarchical_drr().prefetch_coefficient(), 0.4);
                UNIT_ASSERT_VALUES_EQUAL(resource.hierarchical_drr().prefetch_watermark(), 0.6);
                UNIT_ASSERT_VALUES_EQUAL(resource.metering_config().report_period_ms(), 5000);
                UNIT_ASSERT_VALUES_EQUAL(resource.metering_config().meter_period_ms(), 1000);
                UNIT_ASSERT_VALUES_EQUAL(resource.metering_config().collect_period_sec(), 30);
                UNIT_ASSERT_VALUES_EQUAL(resource.metering_config().provisioned_units_per_second(), 25);
            } else {
                // Inherited settings must remain unset, rather than becoming explicit limits.
                UNIT_ASSERT_VALUES_EQUAL(resource.hierarchical_drr().max_units_per_second(), 0);
            }
        }

        void TestKesusExport(bool isFs, bool empty, bool encrypted) {
            EnvOptions().EnablePermissionsExport(true).EnableChecksumsExport(true);
            Env();
            Runtime().GetAppData().FeatureFlags.SetEnableFsBackups(true);
            Runtime().GetAppData().FeatureFlags.SetEnableEncryptedExport(true);
            const ui64 tabletId = CreateExportKesus();
            if (!empty) {
                // Insert in a different order from the required order in the backup.
                AddExportKesusResource(tabletId, "z");
                AddExportKesusResource(tabletId, "a");
                AddExportKesusResource(tabletId, "a/z", false);
                AddExportKesusResource(tabletId, "a/a", false);
                auto grandchild = MakeExportKesusResource("a/a/grandchild", false);
                grandchild.MutableHierarchicalDRRResourceConfig()->SetImmediatelyFillUpTo(-123);
                grandchild.MutableHierarchicalDRRResourceConfig()->MutableReplicatedBucket()->SetReportIntervalMs(321);
                AddExportKesusResource(tabletId, grandchild);
                AddExportKesusResource(tabletId, "semaphores");
                // Valid resource paths must not be interpreted as filesystem paths.
                AddExportKesusResource(tabletId, ".");
                AddExportKesusResource(tabletId, "..");
                AddExportKesusResource(tabletId, "../escaped", false);
                AddExportKesusResource(tabletId, "a/create_rate_limiter.pb", false);
                AddExportKesusResource(tabletId, "metadata.json");
                AddExportKesusResource(tabletId, "rate_limiter_resources");
                AddExportKesusSemaphore(tabletId, "/absolute/name", Max<ui64>());
                AddExportKesusSemaphore(tabletId, "../binary", 3, TString("a\0\xffz", 4));
            }

            size_t semaphoreRequests = 0;
            auto requests = Runtime().AddObserver<TEvKesus::TEvDescribeSemaphores>([&](auto&) {
                ++semaphoreRequests;
            });

            TTempDir tempDir;
            NKikimrExport::TCreateExportRequest request;
            auto configure = [encrypted](auto* settings) {
                settings->add_items()->set_source_path("/MyRoot/Coordination");
                if (encrypted) {
                    settings->mutable_encryption_settings()->set_encryption_algorithm("AES-128-GCM");
                    settings->mutable_encryption_settings()->mutable_symmetric_key()->set_key("0123456789012345");
                }
            };
            TString prefix;
            if (isFs) {
                auto* settings = request.MutableExportToFsSettings();
                configure(settings);
                settings->set_base_path(tempDir.Path());
                if (!encrypted) {
                    settings->mutable_items(0)->set_destination_path("nested/coordination");
                }
                prefix = encrypted ? "001/" : "nested/coordination/";
            } else {
                auto* settings = request.MutableExportToS3Settings();
                configure(settings);
                settings->set_endpoint(TStringBuilder() << "localhost:" << S3Port());
                settings->set_scheme(Ydb::Export::ExportToS3Settings::HTTP);
                if (encrypted) {
                    settings->set_destination_prefix("backup");
                } else {
                    settings->mutable_items(0)->set_destination_prefix("nested/coordination");
                }
                prefix = encrypted ? "backup/001/" : "nested/coordination/";
            }
            TestExport(Runtime(), 101, "/MyRoot", request.DebugString());
            Env().TestWaitNotification(Runtime(), 101);
            TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);

            auto readFile = [&](const TString& name) {
                if (isFs) {
                    const auto path = TFsPath(tempDir.Path()) / (prefix + name);
                    UNIT_ASSERT_C(path.Exists(), path);
                    return TFileInput(path).ReadAll();
                }
                const TString path = "/" + prefix + name;
                UNIT_ASSERT_C(HasS3File(path), path);
                return GetS3FileContent(path);
            };
            THashSet<TString> ivs;
            auto readPlaintext = [&](const TString& name) {
                TString content = readFile(name + (encrypted ? ".enc" : ""));
                if (encrypted) {
                    auto [plaintext, iv] = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                        NBackup::TEncryptionKey("0123456789012345"), TBuffer(content.data(), content.size()));
                    UNIT_ASSERT_C(ivs.insert(iv.GetBinaryString()).second, name);
                    content.assign(plaintext.Data(), plaintext.Size());
                }
                UNIT_ASSERT_VALUES_EQUAL_C(readFile(name + ".sha256"), NBackup::ComputeChecksum(content), name);
                return content;
            };

            Ydb::Coordination::CreateNodeRequest node;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(readPlaintext("create_coordination_node.pb"), &node));
            UNIT_ASSERT(node.path().empty());
            UNIT_ASSERT(node.config().path().empty());
            UNIT_ASSERT_VALUES_EQUAL(node.config().self_check_period_millis(), 1234);
            UNIT_ASSERT_VALUES_EQUAL(node.config().session_grace_period_millis(), 5678);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(node.config().read_consistency_mode()),
                static_cast<int>(Ydb::Coordination::CONSISTENCY_MODE_STRICT));
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(node.config().attach_consistency_mode()),
                static_cast<int>(Ydb::Coordination::CONSISTENCY_MODE_RELAXED));
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(node.config().rate_limiter_counters_mode()),
                static_cast<int>(Ydb::Coordination::RATE_LIMITER_COUNTERS_MODE_DETAILED));

            const TString metadataText = readPlaintext("metadata.json");
            const auto metadata = NBackup::TMetadata::Deserialize(metadataText);
            const auto resources = ReadExportedKesusResources(metadata, readPlaintext);
            const TVector<TString> expectedPaths = empty
                ? TVector<TString>{}
                : TVector<TString>{".", "..", "../escaped", "a", "a/a", "a/a/grandchild",
                    "a/create_rate_limiter.pb", "a/z", "metadata.json", "rate_limiter_resources", "semaphores", "z"};
            UNIT_ASSERT_VALUES_EQUAL(resources.size(), expectedPaths.size());
            for (size_t i = 0; i < resources.size(); ++i) {
                const auto& resource = resources[i];
                UNIT_ASSERT_VALUES_EQUAL(resource.resource_path(), expectedPaths[i]);
                CheckExportedKesusResource(resource, !expectedPaths[i].Contains('/'));
                if (expectedPaths[i] == "a/a/grandchild") {
                    const auto& leaf = resource.hierarchical_drr();
                    UNIT_ASSERT(leaf.has_immediately_fill_up_to());
                    UNIT_ASSERT_VALUES_EQUAL(leaf.immediately_fill_up_to(), -123);
                    UNIT_ASSERT(leaf.replicated_bucket().has_report_interval_ms());
                    UNIT_ASSERT_VALUES_EQUAL(leaf.replicated_bucket().report_interval_ms(), 321);
                }
            }

            const auto semaphores = ReadExportedKesusSemaphores(metadata, readPlaintext);
            UNIT_ASSERT_VALUES_EQUAL(semaphores.size(), empty ? 0 : 2);
            UNIT_ASSERT_VALUES_EQUAL(semaphoreRequests, 1);
            for (ui32 i = 0; i < semaphores.size(); ++i) {
                CheckExportedKesusSemaphore(semaphores[i], i ? "/absolute/name" : "../binary",
                    i ? Max<ui64>() : 3, i ? TString() : TString("a\0\xffz", 4));
            }

            CheckPermissions(readPlaintext("permissions.pb"), [](const auto& permissions) {
                UNIT_ASSERT_VALUES_EQUAL(permissions.actions_size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(permissions.actions(0).change_owner(), "root@builtin");
            });
        }

        void TestKesusExportIcb(bool isFs) {
            Env();
            Runtime().GetAppData().FeatureFlags.SetEnableFsBackups(true);
            CreateExportKesus(false);

            TTempDir tempDir;
            NKikimrExport::TCreateExportRequest request;
            if (isFs) {
                auto* settings = request.MutableExportToFsSettings();
                settings->set_base_path(tempDir.Path());
                auto* item = settings->add_items();
                item->set_source_path("/MyRoot/Coordination");
                item->set_destination_path("coordination");
            } else {
                auto* settings = request.MutableExportToS3Settings();
                settings->set_endpoint(TStringBuilder() << "localhost:" << S3Port());
                settings->set_scheme(Ydb::Export::ExportToS3Settings::HTTP);
                auto* item = settings->add_items();
                item->set_source_path("/MyRoot/Coordination");
                item->set_destination_prefix("coordination");
            }

            auto& control = Runtime().GetAppData().Icb->BackupControls.S3Controls.EnableKesusExport;
            UNIT_ASSERT_VALUES_EQUAL(control.AtomicLoad()->Get(), 0);
            TestExport(Runtime(), 101, "/MyRoot", request.DebugString(), "", "", Ydb::StatusIds::BAD_REQUEST);

            // The shared control must take effect without rebooting SchemeShard.
            TControlBoard::SetValue(1, control);
            TestExport(Runtime(), 102, "/MyRoot", request.DebugString());
            Env().TestWaitNotification(Runtime(), 102);
            TestGetExport(Runtime(), 102, "/MyRoot", Ydb::StatusIds::SUCCESS);
            if (isFs) {
                UNIT_ASSERT((TFsPath(tempDir.Path()) / "coordination/create_coordination_node.pb").Exists());
            } else {
                UNIT_ASSERT(HasS3File("/coordination/create_coordination_node.pb"));
            }

            TControlBoard::SetValue(0, control);
            TestExport(Runtime(), 103, "/MyRoot", request.DebugString(), "", "", Ydb::StatusIds::BAD_REQUEST);
        }

        void TestKesusRebootChangesResources(bool empty) {
            EnvOptions().EnableChecksumsExport(true);
            Env();
            const ui64 tabletId = CreateExportKesus();
            AddExportKesusResource(tabletId, "A");
            AddExportKesusSemaphore(tabletId, "A", 1, "semaphore data");
            if (!empty) {
                AddExportKesusResource(tabletId, "B");
                AddExportKesusResource(tabletId, "Z");
            }

            TBlockEvents<NKikimr::NSchemeShard::TEvPrivate::TEvExportSchemeUploadResult> results(Runtime());
            TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items { source_path: "/MyRoot/Coordination" destination_prefix: "coordination" }
                }
            )", S3Port()));
            Runtime().WaitFor("Kesus files uploaded before completion is persisted", [&] { return !results.empty(); });
            UNIT_ASSERT(results.front()->Get()->Success);

            const auto resources = ReadExportedKesusResources();
            UNIT_ASSERT_VALUES_EQUAL(resources.size(), empty ? 1 : 3);
            UNIT_ASSERT_VALUES_EQUAL(resources[0].resource_path(), "A");
            const auto semaphores = ReadExportedKesusSemaphores();
            UNIT_ASSERT_VALUES_EQUAL(semaphores.size(), 1);
            CheckExportedKesusSemaphore(semaphores.front(), "A", 1, "semaphore data");

            DeleteExportKesusResource(tabletId, "A");
            DeleteExportKesusSemaphore(tabletId, "A");

            if (!empty) {
                DeleteExportKesusResource(tabletId, "Z");
                AddExportKesusResource(tabletId, "C");
                SetExportKesusResourceLimit(tabletId, "B", 200);
            }

            const TString oldMetadata = GetS3FileContent("/coordination/metadata.json");
            const TString oldSecondResource = empty ? TString()
                : GetS3FileContent("/coordination/rate_limiter_resources/002/create_rate_limiter.pb");
            using namespace NKikimr::NWrappers::NExternalStorage;
            TBlockEvents<TEvPutObjectRequest> uploads(Runtime(), [](auto& ev) {
                return TString(ev->Get()->Request.GetKey()).EndsWith("rate_limiter_resources/002/create_rate_limiter.pb");
            });
            results.Stop();
            RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
            if (!empty) {
                Runtime().WaitFor("last resource upload after reboot", [&] { return !uploads.empty(); });
                UNIT_ASSERT_VALUES_EQUAL(GetS3FileContent("/coordination/metadata.json"), oldMetadata);
                UNIT_ASSERT_VALUES_EQUAL(GetS3FileContent("/coordination/rate_limiter_resources/002/create_rate_limiter.pb"),
                    oldSecondResource);
            }
            uploads.Stop().Unblock();
            Env().TestWaitNotification(Runtime(), 101);
            TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);
            const auto restored = ReadExportedKesusResources();
            UNIT_ASSERT_VALUES_EQUAL(restored.size(), empty ? 0 : 2);
            if (!empty) {
                UNIT_ASSERT_VALUES_EQUAL(restored[0].resource_path(), "B");
                UNIT_ASSERT_VALUES_EQUAL(restored[0].hierarchical_drr().max_units_per_second(), 200);
                UNIT_ASSERT_VALUES_EQUAL(restored[1].resource_path(), "C");
            }
            // Files beyond the new resource list remain in storage and must be ignored.
            UNIT_ASSERT(HasS3File(Sprintf("/coordination/rate_limiter_resources/%03u/create_rate_limiter.pb", empty ? 1u : 3u)));
            UNIT_ASSERT(ReadExportedKesusSemaphores().empty());
            UNIT_ASSERT(HasS3File("/coordination/semaphores/001/create_semaphore.pb"));
            UNIT_ASSERT_VALUES_EQUAL(GetS3FileContent("/coordination/metadata.json.sha256"),
                NBackup::ComputeChecksum(GetS3FileContent("/coordination/metadata.json")));

            results.Unblock();
            TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);
        }

        template <bool semaphores = false>
        void TestKesusDescriberStops(bool timeout, bool waitingToRetry = false) {
            namespace TEvPrivate = NKikimr::NSchemeShard::TEvPrivate;
            using TDescribeResult = std::conditional_t<semaphores,
                TEvKesus::TEvDescribeSemaphoresResult, TEvKesus::TEvDescribeQuoterResourcesResult>;
            using TResult = std::conditional_t<semaphores,
                TEvPrivate::TEvKesusSemaphoresDescribeResult, TEvPrivate::TEvKesusResourcesDescribeResult>;
            Env();
            const ui64 tabletId = CreateExportKesus();
            AddExportKesusResource(tabletId, "A");

            THashMap<TActorId, TActorId> pipeClients;
            auto connected = Runtime().AddObserver<TEvTabletPipe::TEvClientConnected>([&](auto& ev) {
                if (ev->Get()->TabletId == tabletId) {
                    pipeClients[ev->GetRecipientRewrite()] = ev->Get()->ClientId;
                }
            });
            size_t resultCount = 0;
            auto results = Runtime().AddObserver<TResult>([&](auto& ev) {
                ++resultCount;
                UNIT_ASSERT(!ev->Get()->Success);
                UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "Timed out");
            });
            TBlockEvents<TDescribeResult> responses(Runtime());
            TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items { source_path: "/MyRoot/Coordination" destination_prefix: "coordination" }
                }
            )", S3Port()));
            Runtime().WaitFor("Kesus resource response", [&] { return !responses.empty(); });
            const auto describer = responses.front()->GetRecipientRewrite();
            UNIT_ASSERT(pipeClients.contains(describer));
            const auto pipe = pipeClients.at(describer);
            UNIT_ASSERT(Runtime().FindActor(describer));
            UNIT_ASSERT(Runtime().FindActor(pipe));

            if (waitingToRetry) {
                Runtime().Send(new IEventHandle(describer, pipe,
                    new TEvTabletPipe::TEvClientDestroyed(tabletId, pipe, {})), 0, true);
                Runtime().WaitFor("failed Kesus pipe closed before retry", [&] { return !Runtime().FindActor(pipe); });
            }

            if (timeout) {
                Runtime().Send(new IEventHandle(describer, Runtime().AllocateEdgeActor(),
                    new TEvPrivate::TEvExportKesusTimeout()), 0, true);
            } else {
                TestCancelExport(Runtime(), 102, "/MyRoot", 101);
            }
            Env().TestWaitNotification(Runtime(), 101);
            TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::CANCELLED);
            Runtime().WaitFor("Kesus describer and pipe stopped", [&] {
                return !Runtime().FindActor(describer) && !Runtime().FindActor(pipe);
            });
            UNIT_ASSERT_VALUES_EQUAL(resultCount, timeout ? 1 : 0);

            responses.Stop().Unblock();
            TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT(!HasS3File("/coordination/create_coordination_node.pb"));
            UNIT_ASSERT(!HasS3File("/coordination/metadata.json"));
        }

        template <bool semaphores = false>
        void TestKesusReconnect(bool rebootTablet) {
            namespace TEvPrivate = NKikimr::NSchemeShard::TEvPrivate;
            using TDescribeResult = std::conditional_t<semaphores,
                TEvKesus::TEvDescribeSemaphoresResult, TEvKesus::TEvDescribeQuoterResourcesResult>;
            using TResult = std::conditional_t<semaphores,
                TEvPrivate::TEvKesusSemaphoresDescribeResult, TEvPrivate::TEvKesusResourcesDescribeResult>;
            Env();
            const ui64 tabletId = CreateExportKesus();
            AddExportKesusResource(tabletId, "A");
            if constexpr (semaphores) {
                AddExportKesusSemaphore(tabletId, "lock", 2, "data");
            }

            THashMap<TActorId, TActorId> pipeClients;
            auto connected = Runtime().AddObserver<TEvTabletPipe::TEvClientConnected>([&](auto& ev) {
                if (ev->Get()->TabletId == tabletId) {
                    pipeClients[ev->GetRecipientRewrite()] = ev->Get()->ClientId;
                }
            });
            size_t resultCount = 0;
            auto results = Runtime().AddObserver<TResult>([&](auto& ev) {
                ++resultCount;
                UNIT_ASSERT_C(ev->Get()->Success, ev->Get()->Error);
            });
            TBlockEvents<TDescribeResult> responses(Runtime());
            TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items { source_path: "/MyRoot/Coordination" destination_prefix: "coordination" }
                }
            )", S3Port()));
            Runtime().WaitFor("first Kesus resource response", [&] { return responses.size() == 1; });
            const auto describer = responses.front()->GetRecipientRewrite();
            const auto oldPipe = pipeClients.at(describer);
            Runtime().EnableScheduleForActor(describer);

            if (rebootTablet) {
                RebootTablet(Runtime(), tabletId, Runtime().AllocateEdgeActor());
            } else {
                Runtime().Send(new IEventHandle(describer, oldPipe,
                    new TEvTabletPipe::TEvClientConnected(tabletId, NKikimrProto::ERROR,
                        oldPipe, {}, true, false, 0)), 0, true);
            }

            Runtime().WaitFor("Kesus resource response after reconnect", [&] { return responses.size() == 2; });
            const auto newPipe = pipeClients.at(describer);
            UNIT_ASSERT(newPipe != oldPipe);
            UNIT_ASSERT(!Runtime().FindActor(oldPipe));
            UNIT_ASSERT_VALUES_EQUAL(responses.back()->GetRecipientRewrite(), describer);
            UNIT_ASSERT(responses.back()->Cookie != responses.front()->Cookie);

            // A late error from the old attempt must not cancel the current one.
            responses.front()->Get()->Record.MutableError()->SetStatus(Ydb::StatusIds::INTERNAL_ERROR);
            Runtime().Send(new IEventHandle(describer, oldPipe,
                new TEvTabletPipe::TEvClientDestroyed(tabletId, oldPipe, {})), 0, true);
            responses.Stop().Unblock();
            Env().TestWaitNotification(Runtime(), 101);
            TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(resultCount, 1);
            Runtime().WaitFor("Kesus describer and reconnected pipe stopped", [&] {
                return !Runtime().FindActor(describer) && !Runtime().FindActor(newPipe);
            });

            const auto resources = ReadExportedKesusResources();
            UNIT_ASSERT_VALUES_EQUAL(resources.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resources[0].resource_path(), "A");
            if constexpr (semaphores) {
                const auto descriptions = ReadExportedKesusSemaphores();
                UNIT_ASSERT_VALUES_EQUAL(descriptions.size(), 1);
                CheckExportedKesusSemaphore(descriptions.front(), "lock", 2, "data");
            }
        }

        void TestTopicWriteModeExportImport(NKikimrPQ::TPQTabletConfig::EWriteMode mode) {
            Env();
            ui64 txId = 100;
            const auto topic = NDescUT::TSimpleTopic(0, 0);
            auto description = topic.GetPrivateProto();
            description.MutablePQTabletConfig()->SetWriteMode(mode);

            TestCreatePQGroup(Runtime(), ++txId, "/MyRoot", description.DebugString());
            Env().TestWaitNotification(Runtime(), txId);
            TestExport(Runtime(), ++txId, "/MyRoot", topic.GetExportRequest(S3Port()));
            Env().TestWaitNotification(Runtime(), txId);
            TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

            Ydb::Topic::CreateTopicRequest exported;
            const auto content = GetS3FileContent(topic.GetPath());
            UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(content, &exported), content);
            const auto value = mode == NKikimrPQ::TPQTabletConfig::WRITE_UNAVAILABLE ? "unavailable"
                : mode == NKikimrPQ::TPQTabletConfig::WRITE_PROHIBITED ? "prohibited" : "available";
            UNIT_ASSERT(exported.attributes().contains("_write_mode"));
            UNIT_ASSERT_VALUES_EQUAL(exported.attributes().at("_write_mode"), value);

            TestImport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
                ImportFromS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items {
                        source_prefix: "Topic_0"
                        destination_path: "/MyRoot/RestoredTopic"
                    }
                }
            )", S3Port()));
            Env().TestWaitNotification(Runtime(), txId);
            TestGetImport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

            const auto restored = DescribePath(Runtime(), "/MyRoot/RestoredTopic");
            const auto& config = restored.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
            UNIT_ASSERT(config.HasWriteMode());
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(config.GetWriteMode()), static_cast<int>(mode));
        }

        void TestTopic(bool enablePermissions = false, ui64 topicsCount = 1, ui64 consumersCount = 0) {
            EnvOptions().EnablePermissionsExport(enablePermissions);
            Env();
            ui64 txId = 100;

            TVector<TString> requestItems;
            TVector<NDescUT::TSimpleTopic> expected;

            for (ui64 i = 0; i < topicsCount; ++i) {
                auto topic = NDescUT::TSimpleTopic(i, (topicsCount == 1 || i > 0) ? consumersCount : 0);
                TestCreatePQGroup(Runtime(), ++txId, "/MyRoot", topic.GetPrivateProto().DebugString());
                Env().TestWaitNotification(Runtime(), txId);
                requestItems.push_back(topic.GetExportRequestItem());
                expected.push_back(topic);
            }

            auto exportRequest = NDescUT::TExportRequest(S3Port(), requestItems);

            auto schemeshardId = TTestTxConfig::SchemeShard;
            TestExport(Runtime(), schemeshardId, ++txId, "/MyRoot", exportRequest.GetRequest(), "", "", Ydb::StatusIds::SUCCESS);
            Env().TestWaitNotification(Runtime(), txId, schemeshardId);

            TestGetExport(Runtime(), schemeshardId, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

            for (ui64 i = 0; i < topicsCount; ++i) {
                const auto& topicExpected = expected.at(i);
                const auto& topicPath = topicExpected.GetPath();
                UNIT_ASSERT(HasS3File(topicPath));
                auto content = GetS3FileContent(topicPath);
                UNIT_ASSERT_C(topicExpected.CompareWithStringIgnoringFields(content, {"attributes"}),
                    TStringBuilder() << topicExpected.GetPublicProto().DebugString() << "\n\nVS\n\n" << content);

                if (enablePermissions) {
                    auto permissionsPath = topicExpected.GetPermissions().GetPath();
                    UNIT_ASSERT(HasS3File(permissionsPath));
                    UNIT_ASSERT(topicExpected.GetPermissions().CompareWithString(GetS3FileContent(permissionsPath)));
                }
            }
        }

        void CheckPathWithChecksum(const TString& path) {
            UNIT_ASSERT(HasS3File(path));
            UNIT_ASSERT(HasS3File(path + ".sha256"));
        }

        void TestReplication(const TString& scheme, const TString& expected) {
            auto options = TTestEnvOptions()
                .InitYdbDriver(true);
            TTestEnv env(Runtime(), options);
            ui64 txId = 100;

            TestCreateReplication(Runtime(), ++txId, "/MyRoot", scheme);
            env.TestWaitNotification(Runtime(), txId);

            TString request = Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items {
                        source_path: "/MyRoot/Replication"
                        destination_prefix: "Replication"
                    }
                }
            )", S3Port());

            TestExport(Runtime(), ++txId, "/MyRoot", request);
            env.TestWaitNotification(Runtime(), txId);

            TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

            CheckPathWithChecksum("/Replication/create_async_replication.sql");
            const auto content = GetS3FileContent("/Replication/create_async_replication.sql");
            UNIT_ASSERT_EQUAL_C(
                content, expected,
                TStringBuilder() << "\nExpected:\n\n" << expected << "\n\nActual:\n\n" << content);

            CheckPathWithChecksum("/Replication/permissions.pb");
            const auto permissions = GetS3FileContent("/Replication/permissions.pb");
            const auto permissions_expected = "actions {\n  change_owner: \"root@builtin\"\n}\n";
            UNIT_ASSERT_EQUAL_C(
                permissions, permissions_expected,
                TStringBuilder() << "\nExpected:\n\n" << permissions_expected << "\n\nActual:\n\n" << permissions);

        }

        void TestLegacyReplicationAvailabilityPeriod(bool invalid) {
            TTestEnv env(Runtime(), TTestEnvOptions().InitYdbDriver(true));
            Runtime().GetAppData().ReplicationConfig.SetConsumerAvailabilityPeriodSeconds(7201);
            ui64 txId = 100;
            TestCreateReplication(Runtime(), ++txId, "/MyRoot", R"(
                Name: "Replication"
                Config {
                    SrcConnectionParams { Endpoint: "localhost:2135" Database: "/MyRoot" }
                    Specific { Targets { SrcPath: "/MyRoot/Table" DstPath: "/MyRoot/Replica" } }
                }
            )");
            env.TestWaitNotification(Runtime(), txId);

            size_t patched = 0;
            auto observer = Runtime().AddObserver<TEvSchemeShard::TEvDescribeSchemeResult>([&](const auto& ev) {
                auto* desc = ev->Get()->MutableRecord()->MutablePathDescription();
                if (desc->GetSelf().GetPathType() != NKikimrSchemeOp::EPathTypeReplication) {
                    return;
                }

                // Model the SchemeShard description of an existing replication.
                auto* config = desc->MutableReplicationDescription()->MutableConfig();
                config->ClearAvailabilityPeriod();
                if (invalid) {
                    config->MutableAvailabilityPeriod();
                }
                ++patched;
            });
            TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items { source_path: "/MyRoot/Replication" destination_prefix: "Replication" }
                }
            )", S3Port()));
            env.TestWaitNotification(Runtime(), txId);
            UNIT_ASSERT(patched > 0);

            TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
            const TString file = "/Replication/create_async_replication.sql";
            CheckPathWithChecksum(file);
            const auto query = GetS3FileContent(file);
            if (invalid) {
                UNIT_ASSERT(!query.Contains("AVAILABILITY_PERIOD"));
            } else {
                UNIT_ASSERT_STRING_CONTAINS(query, "AVAILABILITY_PERIOD = Interval('PT7201S')");
                UNIT_ASSERT(!query.Contains("UNLIMITED"));
            }
        }

        void TestTransfer(const TString& scheme, const TString& expected) {
            auto options = TTestEnvOptions()
                .InitYdbDriver(true);
            TTestEnv env(Runtime(), options);
            ui64 txId = 100;

            TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(Runtime(), txId);

            auto topic = NDescUT::TSimpleTopic(0, 0);
            TestCreatePQGroup(Runtime(), ++txId, "/MyRoot", topic.GetPrivateProto().DebugString());
            env.TestWaitNotification(Runtime(), txId);

            TestCreateTransfer(Runtime(), ++txId, "/MyRoot", scheme);
            env.TestWaitNotification(Runtime(), txId);

            TString request = Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items {
                        source_path: "/MyRoot/Transfer"
                        destination_prefix: "Transfer"
                    }
                }
            )", S3Port());

            TestExport(Runtime(), ++txId, "/MyRoot", request);
            env.TestWaitNotification(Runtime(), txId);

            TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

            CheckPathWithChecksum("/Transfer/create_transfer.sql");
            const auto content = GetS3FileContent("/Transfer/create_transfer.sql");
            UNIT_ASSERT_EQUAL_C(
                content, expected,
                TStringBuilder() << "\nExpected:\n\n" << expected << "\n\nActual:\n\n" << content);

            CheckPathWithChecksum("/Transfer/permissions.pb");
            const auto permissions = GetS3FileContent("/Transfer/permissions.pb");
            const auto permissions_expected = "actions {\n  change_owner: \"root@builtin\"\n}\n";
            UNIT_ASSERT_EQUAL_C(
                permissions, permissions_expected,
                TStringBuilder() << "\nExpected:\n\n" << permissions_expected << "\n\nActual:\n\n" << permissions);

        }

        void TestExternalDataSource(
            const TString& scheme,
            const TVector<TString>& expectedProperties)
        {
            Env();
            ui64 txId = 100;

            TestCreateExternalDataSource(Runtime(), ++txId, "/MyRoot", scheme);
            Env().TestWaitNotification(Runtime(), txId);

            TString request = Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items {
                        source_path: "/MyRoot/DataSource"
                        destination_prefix: "DataSource"
                    }
                }
            )", S3Port());

            TestExport(Runtime(), ++txId, "/MyRoot", request);
            Env().TestWaitNotification(Runtime(), txId);

            TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

            CheckPathWithChecksum("/DataSource/create_external_data_source.sql");
            const auto content = GetS3FileContent("/DataSource/create_external_data_source.sql");

            TString expectedHeader = "-- database: \"/MyRoot\"\n"
                "CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `DataSource`\n"
                "WITH (";
            UNIT_ASSERT_C(content.find(expectedHeader) != TString::npos,
                TStringBuilder() << "\nExpected query to start from:\n\n"
                    << expectedHeader << "\n\nActual query:\n\n" << content);

            // Check if all expected properties are presented
            for (const auto& property : expectedProperties) {
                UNIT_ASSERT_C(content.find(property) != TString::npos,
                    TStringBuilder() << "Property not found:\n"
                    << "\nExpected property:\n\n" << property << "\n\nActual query:\n\n" << content);
            }

            // Check if no other properties are presented
            UNIT_ASSERT_EQUAL_C(
                std::ranges::count(content, ','),
                static_cast<long>(expectedProperties.size()) - 1,
                "Properties count mismatch");

            CheckPathWithChecksum("/DataSource/permissions.pb");
            const auto permissions = GetS3FileContent("/DataSource/permissions.pb");
            const auto permissions_expected = "actions {\n  change_owner: \"root@builtin\"\n}\n";
            UNIT_ASSERT_EQUAL_C(
                permissions, permissions_expected,
                TStringBuilder() << "\nExpected:\n\n" << permissions_expected << "\n\nActual:\n\n" << permissions);
        }

        void TestExternalTable(
            const TString& scheme,
            const TString& expectedStartsWith,
            const TVector<TString>& expectedProperties)
        {
            Env();
            ui64 txId = 100;

            const auto dataSourceScheme = R"(
                Name: "DataSource"
                SourceType: "ObjectStorage"
                Location: "https://s3.cloud.net/bucket"
                Auth {
                    Aws {
                        AwsAccessKeyIdSecretName: "id_secret",
                        AwsSecretAccessKeySecretName: "access_secret"
                        AwsRegion: "ru-central-1"
                    }
                }
            )";

            TestCreateExternalDataSource(Runtime(), ++txId, "/MyRoot", dataSourceScheme);
            Env().TestWaitNotification(Runtime(), txId);

            TestCreateExternalTable(Runtime(), ++txId, "/MyRoot", scheme);
            Env().TestWaitNotification(Runtime(), txId);

            TString request = Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items {
                        source_path: "/MyRoot/ExternalTable"
                        destination_prefix: "ExternalTable"
                    }
                }
            )", S3Port());

            TestExport(Runtime(), ++txId, "/MyRoot", request);
            Env().TestWaitNotification(Runtime(), txId);

            TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

            CheckPathWithChecksum("/ExternalTable/create_external_table.sql");
            const auto content = GetS3FileContent("/ExternalTable/create_external_table.sql");

            UNIT_ASSERT_C(content.find(expectedStartsWith) != TString::npos,
                TStringBuilder() << "\nExpected query to start with:\n\n"
                    << expectedStartsWith << "\n\nActual query:\n\n" << content);

            // Check if all expected properties are presented
            for (const auto& property : expectedProperties) {
                UNIT_ASSERT_C(content.find(property) != TString::npos,
                    TStringBuilder() << "Property not found:\n"
                    << "\nExpected property:\n\n" << property << "\n\nActual query:\n\n" << content);
            }

            // Check if no other properties are presented
            UNIT_ASSERT_EQUAL_C(
                std::ranges::count(content, '='),
                static_cast<long>(expectedProperties.size()),
                TStringBuilder() << "Properties count mismatch: ");

            CheckPathWithChecksum("/ExternalTable/permissions.pb");
            const auto permissions = GetS3FileContent("/ExternalTable/permissions.pb");
            const auto permissions_expected = "actions {\n  change_owner: \"root@builtin\"\n}\n";
            UNIT_ASSERT_EQUAL_C(
                permissions, permissions_expected,
                TStringBuilder() << "\nExpected:\n\n" << permissions_expected << "\n\nActual:\n\n" << permissions);
        }

        void TestIcb() {
            auto options = TTestEnvOptions()
                .InitYdbDriver(true);
            TTestEnv env(Runtime(), options);
            ui64 txId = 100;

            TestCreateReplication(Runtime(), ++txId, "/MyRoot", R"(
                Name: "Replication"
                Config {
                    SrcConnectionParams {
                        Endpoint: "localhost:2135"
                        Database: "/MyRoot"
                        StaticCredentials {
                            User: "user"
                            Password: "pwd"
                            PasswordSecretName: "pwd-secret-name"
                        }
                    }
                    Specific {
                        Targets {
                            SrcPath: "/MyRoot/Table1"
                            DstPath: "/MyRoot/Table1Replica"
                        }
                    }
                }
            )");
            env.TestWaitNotification(Runtime(), txId);

            TString request = Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items {
                        source_path: "/MyRoot/Replication"
                        destination_prefix: "Replication"
                    }
                }
            )", S3Port());

            TControlBoard::SetValue(0, Runtime().GetAppData().Icb->BackupControls.S3Controls.EnableAsyncReplicationExport);

            TestExport(Runtime(), ++txId, "/MyRoot", request, "", "", Ydb::StatusIds::BAD_REQUEST);
            env.TestWaitNotification(Runtime(), txId);
        }

    protected:
        TS3Mock::TSettings& S3Settings() {
            if (!S3ServerSettings) {
                S3ServerPort = PortManager.GetPort();
                S3ServerSettings.ConstructInPlace(S3ServerPort);
            }
            return *S3ServerSettings;
        }

        TS3Mock& S3Mock() {
            if (!S3ServerMock) {
                S3ServerMock.ConstructInPlace(S3Settings());
                UNIT_ASSERT(S3ServerMock->Start());
            }
            return *S3ServerMock;
        }

        ui16 S3Port() {
            S3Mock();
            return S3ServerPort;
        }

        TTestBasicRuntime& Runtime() {
            if (!TestRuntime) {
                TestRuntime.ConstructInPlace();
            }
            return *TestRuntime;
        }

        TTestEnvOptions& EnvOptions() {
            if (!TestEnvOptions) {
                TestEnvOptions.ConstructInPlace();
            }
            return *TestEnvOptions;
        }

        TTestEnv& Env() {
            if (!TestEnv) {
                TestEnv.ConstructInPlace(Runtime(), EnvOptions());
            }
            return *TestEnv;
        }

        void ExportImportStandaloneColumnTableWithLocalBloomIndexes(bool enableLocalIndexAsSchemeObject) {
            Env();
            Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
            Runtime().GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(enableLocalIndexAsSchemeObject);

            ui64 txId = 100;

            TestCreateColumnTable(Runtime(), ++txId, "/MyRoot",
                NLocalIndexes::OlapTableWithBloomAndNgramIndexes("OlapBloomTable"));
            Env().TestWaitNotification(Runtime(), txId);

            auto assertBloomIndexes = [this](const TString& path) {
                const auto d = DescribePrivatePath(Runtime(), path, true, true);
                UNIT_ASSERT_C(d.GetPathDescription().HasColumnTableDescription(), "expected column table at " << path);
                const auto& schema = d.GetPathDescription().GetColumnTableDescription().GetSchema();
                THashSet<TString> found;
                for (const auto& ix : schema.GetIndexes()) {
                    found.insert(ix.GetName());
                }

                UNIT_ASSERT_C(found.contains("idx_bloom"), "missing idx_bloom on " << path);
                UNIT_ASSERT_C(found.contains("idx_ngram"), "missing idx_ngram on " << path);
            };

            assertBloomIndexes("/MyRoot/OlapBloomTable");

            const ui64 exportTxId = ++txId;
            TestExport(Runtime(), exportTxId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/OlapBloomTable"
                destination_prefix: "OlapBloomExport"
              }
            }
        )", S3Port()));
            Env().TestWaitNotification(Runtime(), exportTxId);
            TestGetExport(Runtime(), exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);

            const ui64 importId = ++txId;
            TestImport(Runtime(), importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "OlapBloomExport"
                destination_path: "/MyRoot/OlapBloomImported"
              }
            }
        )", S3Port()));
            Env().TestWaitNotification(Runtime(), importId);
            TestGetImport(Runtime(), importId, "/MyRoot", Ydb::StatusIds::SUCCESS);

            assertBloomIndexes("/MyRoot/OlapBloomImported");

            TestForgetExport(Runtime(), ++txId, "/MyRoot", exportTxId);
            Env().TestWaitNotification(Runtime(), exportTxId);
        }

        struct TColumnTableInfo {
            ui64 PathId = 0;
            ui64 ShardId = 0;
        };

        struct TColumnTableSlowS3ExportContext {
            ui64 TxId = 0;
            ui64 ExportId = 0;
            ui64 ShardId = 0;
            ui64 PathId = 0;
            THolder<NActors::TBlockEvents<NKikimr::NColumnShard::TEvPrivate::TEvBackupExportRecordBatch>> BlockExportBatch;
            std::function<ui64()> GetAliveCounter;
        };

        void InitColumnTableExportSlowS3Test(bool enableScanWriteLog = true) {
            Env();
            Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
            TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);
            if (enableScanWriteLog) {
                TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::TX_COLUMNSHARD_SCAN, NActors::NLog::PRI_DEBUG);
                TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::TX_COLUMNSHARD_WRITE, NActors::NLog::PRI_DEBUG);
            }
        }

        std::function<ui64()> MakeColumnTableExportAliveCounter() {
            return [this]() {
                auto subgroup = GetServiceCounters(Runtime().GetDynamicCounters(0), "tablets")
                    ->GetSubgroup("subsystem", "columnshard")
                    ->GetSubgroup("module_id", "ExportActor");
                return subgroup->GetCounter("Value/Export/Actors/Alive", false)->Val();
            };
        }

        TColumnTableInfo CreateColumnTableWithData(ui64& txId, const TString& tableName) {
            TestCreateColumnTable(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s"
                ColumnShardCount: 1
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: "timestamp"
                }
            )", tableName.c_str()));
            Env().TestWaitNotification(Runtime(), txId);

            TColumnTableInfo info;
            {
                auto describe = DescribePath(Runtime(), Sprintf("/MyRoot/%s", tableName.c_str()));
                TestDescribeResult(describe, {NLs::PathExist});
                info.PathId = describe.GetPathId();
                const auto& sharding = describe.GetPathDescription().GetColumnTableDescription().GetSharding();
                UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
                info.ShardId = sharding.GetColumnShards()[0];
            }
            UNIT_ASSERT(info.ShardId);
            UNIT_ASSERT(info.PathId);

            {
                TActorId sender = Runtime().AllocateEdgeActor();
                const std::vector<NArrow::NTest::TTestColumn> ydbSchema = {
                    NArrow::NTest::TTestColumn("timestamp", NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp)).SetNullable(false),
                    NArrow::NTest::TTestColumn("value", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8)),
                };
                const auto data = NTxUT::MakeTestBlob({0, 100}, ydbSchema, {}, {"timestamp"});
                ui64 writeId = 0;
                std::vector<ui64> writeIds;
                ++txId;
                NTxUT::WriteData(Runtime(), sender, info.ShardId, ++writeId, info.PathId, data, ydbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId);
                auto planStep = NTxUT::ProposeCommit(Runtime(), sender, info.ShardId, txId, writeIds, txId);
                NTxUT::PlanCommit(Runtime(), sender, info.ShardId, planStep, {txId});
            }

            return info;
        }

        void VerifyS3ExportHasData(const TString& destinationPrefix, EBackupTestDataFormat format) {
            const TString prefix = destinationPrefix.empty()
                ? TString()
                : (destinationPrefix.StartsWith('/') ? destinationPrefix : "/" + destinationPrefix);

            UNIT_ASSERT(HasS3File(prefix + "/scheme.pb"));
            UNIT_ASSERT(HasS3File(prefix + "/data_complete.json"));

            bool hasDataFile = false;
            for (const auto& [path, content] : S3Mock().GetData()) {
                // "metadata.json" contains "data" as a substring, so match a data-path component instead.
                if (path.StartsWith(prefix + "/")
                    && path.Contains("/data")
                    && path.EndsWith(ExportDataFileExtension(format))
                    && !content.empty())
                {
                    hasDataFile = true;
                    break;
                }
            }
            UNIT_ASSERT_C(hasDataFile,
                "Expected at least one non-empty " << ExportDataFileExtension(format)
                << " data file under '" << (prefix.empty() ? "/" : prefix) << "'");
        }

        ui64 CountColumnTableRows(const TString& path) {
            const auto describe = DescribePrivatePath(Runtime(), path);
            TestDescribeResult(describe, {NLs::PathExist, NLs::IsColumnTable});

            const ui64 pathId = describe.GetPathId();
            const auto& sharding = describe.GetPathDescription().GetColumnTableDescription().GetSharding();
            ui64 rows = 0;
            for (const ui64 shardId : sharding.GetColumnShards()) {
                NTxUT::TShardReader reader(Runtime(), shardId, pathId, NOlap::TSnapshot(0, 0));
                reader.SetReplyColumnIds({1});
                const auto batch = reader.ReadAll();
                UNIT_ASSERT(reader.IsCorrectlyFinished());
                if (batch) {
                    rows += batch->num_rows();
                }
            }
            return rows;
        }

        ui64 StartColumnTableS3Export(ui64& txId, const TString& tableName, const TString& destinationPrefix) {
            const ui64 exportTxId = ++txId;
            TestExport(Runtime(), exportTxId, "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                  endpoint: "localhost:%d"
                  scheme: HTTP
                  items {
                    source_path: "/MyRoot/%s"
                    destination_prefix: "%s"
                  }
                }
            )", S3Port(), tableName.c_str(), destinationPrefix.c_str()));
            return exportTxId;
        }

        TColumnTableSlowS3ExportContext SetupColumnTableSlowS3Export(
            ui64 startTxId = 100,
            const TString& tableName = "ColumnTable",
            const TString& destinationPrefix = "",
            bool enableScanWriteLog = true)
        {
            InitColumnTableExportSlowS3Test(enableScanWriteLog);

            TColumnTableSlowS3ExportContext ctx;
            ctx.TxId = startTxId;

            const auto tableInfo = CreateColumnTableWithData(ctx.TxId, tableName);
            ctx.PathId = tableInfo.PathId;
            ctx.ShardId = tableInfo.ShardId;

            ctx.BlockExportBatch = MakeHolder<NActors::TBlockEvents<NKikimr::NColumnShard::TEvPrivate::TEvBackupExportRecordBatch>>(Runtime());
            ctx.ExportId = StartColumnTableS3Export(ctx.TxId, tableName, destinationPrefix);

            ctx.GetAliveCounter = MakeColumnTableExportAliveCounter();
            Runtime().WaitFor("export actor alive", [&]{ return ctx.GetAliveCounter() != 0; }, TDuration::Seconds(60));

            return ctx;
        }

        void VerifyExportCancelledAndForget(ui64& txId, ui64 exportId) {
            Env().TestWaitNotification(Runtime(), exportId);

            auto desc = TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
            auto entry = desc.GetResponse().GetEntry();
            UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLED);

            TestForgetExport(Runtime(), ++txId, "/MyRoot", exportId);
            Env().TestWaitNotification(Runtime(), exportId);

            TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        }

        void FinalizeColumnTableSlowS3Export(TColumnTableSlowS3ExportContext& ctx) {
            Runtime().WaitFor("export actors stopped", [&]{ return ctx.GetAliveCounter() == 0; }, TDuration::Seconds(60));
            ctx.BlockExportBatch->Stop();
            ctx.BlockExportBatch->Unblock();
        }

        ui64 CountCompletedBackupsRows() {
            const auto result = LocalMiniKQL(Runtime(), TTestTxConfig::SchemeShard, R"(
                (
                    (let range '(
                        '('PathId (Null) (Void))
                        '('TxId (Null) (Void))
                        '('DateTimeOfCompletion (Null) (Void))
                    ))
                    (let fields '('PathId))
                    (return (AsList
                        (SetResult 'Result (SelectRange 'CompletedBackups range fields '()))
                    ))
                )
            )");
            return NKikimr::NClient::TValue::Create(result)[0]["List"].Size();
        }

        void CancelColumnTableExportWithReboot(bool rebootCS, bool rebootSS, bool rebootBeforeCancel) {
            auto ctx = SetupColumnTableSlowS3Export();
            ui64 txId = ctx.TxId;
            const ui64 exportId = ctx.ExportId;
            const ui64 shardId = ctx.ShardId;

            if (rebootBeforeCancel) {
                if (rebootCS) {
                    RebootTablet(Runtime(), shardId, Runtime().AllocateEdgeActor());
                }
                if (rebootSS) {
                    RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
                }
            }

            TestCancelExport(Runtime(), ++txId, "/MyRoot", exportId);

            if (!rebootBeforeCancel) {
                if (rebootCS) {
                    RebootTablet(Runtime(), shardId, Runtime().AllocateEdgeActor());
                }
                if (rebootSS) {
                    RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
                }
            }

            TestCancelExport(Runtime(), ++txId, "/MyRoot", exportId);

            VerifyExportCancelledAndForget(txId, exportId);
            FinalizeColumnTableSlowS3Export(ctx);
        }

    private:
        TPortManager PortManager;
        ui16 S3ServerPort = 0;
        std::vector<std::string> AuditLines;
        TMaybe<TTestBasicRuntime> TestRuntime;
        TMaybe<TS3Mock::TSettings> S3ServerSettings;
        TMaybe<TS3Mock> S3ServerMock;
        TMaybe<TTestEnvOptions> TestEnvOptions;
        TMaybe<TTestEnv> TestEnv;
    };

} // anonymous

Y_UNIT_TEST_SUITE_F(TExportToS3Tests, TExportFixture) {
    Y_UNIT_TEST(DescribeProjectsTieringButDumpAndExportRejectIt) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableDataTiering(true);
        Runtime().GetAppData().FeatureFlags.SetEnableFsBackups(true);
        ui64 txId = 100;
        const auto describe = [&](const TString& path, bool dump) {
            using TRpc = NKikimr::NGRpcService::TGrpcRequestOperationCall<
                Ydb::Table::DescribeTableRequest, Ydb::Table::DescribeTableResponse>;
            Ydb::Table::DescribeTableRequest request;
            request.set_path(path);
            TMaybe<TString> requestType;
            if (dump) {
                requestType = "dump";
            }
            auto result = NKikimr::NRpcService::DoLocalRpc<TRpc>(std::move(request),
                "/MyRoot", Nothing(), requestType, Runtime().GetActorSystem(0));
            Runtime().WaitFor("DescribeTable response", [&] { return result.HasValue() || result.HasException(); });
            return result.GetValueSync();
        };
        const auto createTieredTable = [&](TStringBuf name, TStringBuf ttlSettings = {}) -> TString {
            const TString schema = TStringBuilder() << "Name: \"" << name << R"("
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "created" Type: "Timestamp" }
                KeyColumnNames: ["key"]
                PartitionConfig { Tiers { Family { Name: "archive" Id: 42 } } }
            )" << ttlSettings;
            TestCreateTable(Runtime(), ++txId, "/MyRoot", schema);
            Env().TestWaitNotification(Runtime(), txId);
            return TStringBuilder() << "/MyRoot/" << name;
        };

        const TString withTtl = createTieredTable("TieredWithTtl", R"(
            TTLSettings { Enabled {
                ColumnName: "created"
                Tiers { ApplyAfterSeconds: 3600 MoveToTier { TierName: "archive" } }
                Tiers { ApplyAfterSeconds: 86400 Delete {} }
            } }
        )");
        const auto response = describe(withTtl, false);
        UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.DebugString());
        Ydb::Table::DescribeTableResult table;
        UNIT_ASSERT(response.operation().result().UnpackTo(&table));
        UNIT_ASSERT_VALUES_EQUAL(table.columns_size(), 2);
        UNIT_ASSERT(table.has_ttl_settings());
        UNIT_ASSERT_VALUES_EQUAL(table.ttl_settings().date_type_column().expire_after_seconds(), 86400);

        const TString name = "Tiered";
        const TString path = createTieredTable(name);
        const auto dump = describe(path, true);
        UNIT_ASSERT_VALUES_EQUAL_C(dump.operation().status(), Ydb::StatusIds::UNSUPPORTED, dump.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(dump.DebugString(), "data tiering settings is not supported");

        TTempDir exportDir;
        for (const bool isFs : {false, true}) {
            NKikimrExport::TCreateExportRequest request;
            if (isFs) {
                auto* settings = request.MutableExportToFsSettings();
                settings->set_base_path(exportDir.Path());
                auto* item = settings->add_items();
                item->set_source_path(path);
                item->set_destination_path(name);
            } else {
                auto* settings = request.MutableExportToS3Settings();
                settings->set_endpoint(TStringBuilder() << "localhost:" << S3Port());
                settings->set_scheme(Ydb::Export::ExportToS3Settings::HTTP);
                auto* item = settings->add_items();
                item->set_source_path(path);
                item->set_destination_prefix(name);
            }
            AsyncExport(Runtime(), ++txId, "/MyRoot", request.DebugString());
            TAutoPtr<IEventHandle> handle;
            const auto* result = Runtime().GrabEdgeEvent<NKikimr::NSchemeShard::TEvExport::TEvCreateExportResponse>(handle);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Record.GetResponse().GetEntry().GetStatus(),
                Ydb::StatusIds::UNSUPPORTED, result->Record.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(result->Record.DebugString(), "data tiering settings is not supported");
        }
        UNIT_ASSERT(S3Mock().GetData().empty());
    }

    Y_UNIT_TEST(ViewExportWithSqlBackup) {
        ViewExportWithOptionalSqlBackup(true);
    }

    Y_UNIT_TEST(ViewExportWithoutSqlBackup) {
        ViewExportWithOptionalSqlBackup(false);
    }

    Y_UNIT_TEST(CompletionMarkerDestination) {
        struct TCase {
            TString Destination;
            TVector<TString> Items;
            TString Expected;
        };
        const TVector<TCase> cases{
                {"explicit/root/", {"a/table", "b/table"}, "explicit/root"},
                {"", {"backup/table1", "backup/table2"}, "backup"},
                {"", {"backup/foo", "backup/foobar"}, "backup"},
                {"", {"backup", "backup/table"}, "backup"},
                {"", {"table1", "table2"}, ""},
                {"", {"backup/table"}, "backup/table"},
                {"", {"/backup//table1/", "backup/table2/"}, "backup"},
                {"", {"backup/table", ""}, ""},
                {"", {"/", "backup/table"}, ""},
                {"/", {"backup/table"}, ""},
                {"", {}, ""}};
        for (const auto& test : cases) {
            Ydb::Export::ExportToS3Settings settings;
            settings.set_destination_prefix(test.Destination);
            for (const auto& prefix : test.Items) {
                settings.add_items()->set_destination_prefix(prefix);
            }
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::NSchemeShard::GetExportCompletionPrefix(settings), test.Expected);
        }
    }

    Y_UNIT_TEST(CompletionMarkerCommonPrefix) {
        RunS3({
            R"(Name: "Table1" Columns { Name: "key" Type: "Uint32" } KeyColumnNames: ["key"])",
            R"(Name: "Table2" Columns { Name: "key" Type: "Uint32" } KeyColumnNames: ["key"])",
        }, R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/Table1" destination_prefix: "backup/table" }
                items { source_path: "/MyRoot/Table2" destination_prefix: "backup/table2" }
            }
        )");
        CheckHasAllS3Files({"/backup/table/data_complete.json", "/backup/table2/data_complete.json", "/backup/export_complete.json"});
        CheckNoSuchS3Files({"/backup/table/export_complete.json", "/export_complete.json"});
        const auto tableMarker = ParseCompletionMarker(GetS3FileContent("/backup/table/data_complete.json"));
        const auto exportMarker = ParseCompletionMarker(GetS3FileContent("/backup/export_complete.json"));
        UNIT_ASSERT(tableMarker == exportMarker);
    }

    Y_UNIT_TEST(CompletionMarkerBucketRoot) {
        RunS3({
            R"(Name: "Table1" Columns { Name: "key" Type: "Uint32" } KeyColumnNames: ["key"])",
            R"(Name: "Table2" Columns { Name: "key" Type: "Uint32" } KeyColumnNames: ["key"])",
        }, R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/Table1" destination_prefix: "table1" }
                items { source_path: "/MyRoot/Table2" destination_prefix: "table2" }
            }
        )");
        CheckHasAllS3Files({"/table1/data_complete.json", "/table2/data_complete.json", "/export_complete.json"});
    }

    Y_UNIT_TEST(CompletionMarkerPerTableOrdering) {
        using namespace NKikimr::NWrappers::NExternalStorage;
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableExportAutoDropping(true);
        ui64 txId = 100;
        for (const TString name : {"Table1", "Table2"}) {
            TestCreateTable(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s" Columns { Name: "key" Type: "Uint32" } KeyColumnNames: ["key"]
            )", name.c_str()));
            Env().TestWaitNotification(Runtime(), txId);
        }
        size_t table1DataRequests = 0;
        auto observer = Runtime().AddObserver<TEvPutObjectRequest>([&](auto& ev) {
            table1DataRequests += TString(ev->Get()->Request.GetKey()).EndsWith("table1/data_00.csv");
        });
        TBlockEvents<TEvPutObjectRequest> data(Runtime(), [](auto& ev) {
            return TString(ev->Get()->Request.GetKey()).EndsWith("table2/data_00.csv");
        });
        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/Table1" destination_prefix: "backup/table1" }
                items { source_path: "/MyRoot/Table2" destination_prefix: "backup/table2" }
            }
        )", S3Port()));
        Runtime().WaitFor("first table marker", [&] {
            return HasS3File("/backup/table1/data_complete.json") && !data.empty();
        });
        CheckNoSuchS3Files({"/backup/table2/data_complete.json", "/backup/export_complete.json"});
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        data.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), txId);
        TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        CheckHasAllS3Files({"/backup/table1/data_complete.json", "/backup/table2/data_complete.json", "/backup/export_complete.json"});
        UNIT_ASSERT_VALUES_EQUAL(table1DataRequests, 1);
    }

    Y_UNIT_TEST(CancelledExportsHiddenWhileForgetting) {
        CheckExportsHiddenWhileForgetting(true);
    }

    Y_UNIT_TEST(CompletedExportsHiddenWhileForgetting) {
        CheckExportsHiddenWhileForgetting(false);
    }

    Y_UNIT_TEST(CompletionMarkerWithoutAutoDropping) {
        const ui64 exportId = StartCompletionMarkerExport(false);
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        CheckCompletionMarkerContents(exportId);
    }

    Y_UNIT_TEST(CompletionMarkerBeforeCleanup) {
        Env();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(Runtime(), [](auto& ev) {
            const auto& tx = ev->Get()->Record.GetTransaction(0);
            return tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpDropTable;
        });
        const ui64 exportId = StartCompletionMarkerExport();
        Runtime().WaitFor("automatic export cleanup", [&] { return !drops.empty(); });
        CheckCompletionMarkerContents(exportId);
        const auto status = TestGetExport(Runtime(), exportId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(status.GetResponse().GetEntry().GetProgress(), Ydb::Export::ExportProgress::PROGRESS_TRANSFER_DATA);
        const auto list = ListExports();
        UNIT_ASSERT_VALUES_EQUAL(list.EntriesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(list.GetEntries(0).GetId(), exportId);
        UNIT_ASSERT_VALUES_EQUAL(list.GetEntries(0).GetProgress(), Ydb::Export::ExportProgress::PROGRESS_TRANSFER_DATA);
        drops.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(CompletionMarkerTableRebootBeforePut) { RebootDuringMarkerUpload(false, false); }
    Y_UNIT_TEST(CompletionMarkerTableRebootAfterPut) { RebootDuringMarkerUpload(false, true); }
    Y_UNIT_TEST(CompletionMarkerOperationRebootBeforePut) { RebootDuringMarkerUpload(true, false); }
    Y_UNIT_TEST(CompletionMarkerOperationRebootAfterPut) { RebootDuringMarkerUpload(true, true); }
    Y_UNIT_TEST(CompletionMarkerTableRetry) { CompletionMarkerUploadFailure(false, true, 1, true); }
    Y_UNIT_TEST(CompletionMarkerOperationRetry) { CompletionMarkerUploadFailure(true, true, 1, true); }
    Y_UNIT_TEST(CompletionMarkerTableRetriesExhausted) { CompletionMarkerUploadFailure(false, true, 3, false); }
    Y_UNIT_TEST(CompletionMarkerOperationRetriesExhausted) { CompletionMarkerUploadFailure(true, true, 3, false); }
    Y_UNIT_TEST(CompletionMarkerTableAccessDenied) { CompletionMarkerUploadFailure(false, false, 1, false); }
    Y_UNIT_TEST(CompletionMarkerOperationAccessDenied) { CompletionMarkerUploadFailure(true, false, 1, false); }

    Y_UNIT_TEST(CompletionMarkerCancellation) {
        using namespace NKikimr::NWrappers::NExternalStorage;
        Env();
        TBlockEvents<TEvPutObjectRequest> markers(Runtime(), [](auto& ev) {
            return TString(ev->Get()->Request.GetKey()).EndsWith("data_complete.json");
        });
        const ui64 exportId = StartCompletionMarkerExport();
        Runtime().WaitFor("table marker upload", [&] { return !markers.empty(); });
        TestCancelExport(Runtime(), 102, "/MyRoot", exportId);
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(!HasS3File("/backup/table/export_complete.json"));
        markers.Stop().Unblock();
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(!HasS3File("/backup/table/export_complete.json"));
    }

    Y_UNIT_TEST(CompletionMarkerLateCancellation) {
        using namespace NKikimr::NWrappers::NExternalStorage;
        Env();
        TBlockEvents<TEvPutObjectRequest> markers(Runtime(), [](auto& ev) {
            return TString(ev->Get()->Request.GetKey()).EndsWith("export_complete.json");
        });
        const ui64 exportId = StartCompletionMarkerExport();
        Runtime().WaitFor("operation marker upload", [&] { return !markers.empty(); });
        auto cancelObserver = Runtime().AddObserver<TEvExport::TEvCancelExportRequest>([](auto& ev) {
            ev->Get()->Record.SetUserSID("canceller@builtin");
        });
        TestCancelExport(Runtime(), 102, "/MyRoot", exportId);
        const auto entry = TestGetExport(Runtime(), exportId, "/MyRoot").GetResponse().GetEntry();
        UNIT_ASSERT(!entry.HasCancelRequestedBy());
        markers.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        CheckCompletionMarkerContents(exportId);
    }

    Y_UNIT_TEST(CompletionMarkerFailedShard) {
        using namespace NKikimr::NWrappers::NExternalStorage;
        Env();
        auto observer = Runtime().AddObserver<TEvPutObjectRequest>([&](auto& ev) {
            const TString key(ev->Get()->Request.GetKey());
            if (!key.EndsWith("/data_01.csv")) {
                return;
            }
            Aws::Client::AWSError<Aws::S3::S3Errors> error(Aws::S3::S3Errors::ACCESS_DENIED, "AccessDenied", "Injected shard failure", false);
            error.SetResponseCode(Aws::Http::HttpResponseCode::FORBIDDEN);
            Runtime().Send(new IEventHandle(ev->Sender, ev->Recipient,
                new TEvPutObjectResponse(key, TEvPutObjectResponse::TOutcome(std::move(error)))), 0, true);
            ev.Reset();
        });
        const ui64 exportId = StartCompletionMarkerExport();
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        CheckNoSuchS3Files({"/backup/table/data_complete.json", "/backup/table/export_complete.json"});
    }

    Y_UNIT_TEST(PacedBatchClientChecksResultsAndResolvesLostCreate) {
        using namespace NKikimr::NSchemeShard;
        Env();
        const auto edge = Runtime().AllocateEdgeActor();
        const ui64 hive = TTestTxConfig::Hive;
        NKikimrHive::TEvCreateTablet range;
        range.SetOwner(0x7aed0002);
        range.SetOwnerIdx(100);
        range.SetCount(2);
        range.SetObjectId(23);
        range.SetIsBackup(true);
        range.SetTabletType(TTabletTypes::DataShard);
        range.AddBindedChannels()->SetStoragePoolName("pool");
        using TResult = NKikimr::NSchemeShard::TEvPrivate::TEvPreparedTabletsResult;
        const TVector<ui32> offsets{0, 1};
        auto create = [&](const TVector<ui32>& subset, bool sparse) {
            Runtime().Register(NExportPrepare::CreateTabletBatchRequest(edge, hive, range, subset, sparse));
            return Runtime().GrabEdgeEventRethrow<TResult>(edge);
        };
        auto corrupt = Runtime().AddObserver<TEvHive::TEvCreateTabletReply>([](auto& ev) {
            auto& reply = ev->Get()->Record;
            if (reply.ResultsSize() == 2) {
                reply.MutableResults(1)->SetTabletID(reply.GetResults(0).GetTabletID());
            }
        });
        UNIT_ASSERT(create(offsets, false)->Get()->Status == TResult::EStatus::Error);
        corrupt.Remove();
        const auto sparse = create({1}, true);
        UNIT_ASSERT(sparse->Get()->Status == TResult::EStatus::Success);
        UNIT_ASSERT_VALUES_EQUAL(sparse->Get()->Reply.ResultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sparse->Get()->Reply.GetResults(0).GetOwnerIdx(), 101);
        const auto& tablets = Env().GetHiveState()->Tablets;
        auto wrongId = Runtime().AddObserver<TEvHive::TEvResponseHiveInfo>([](auto& ev) {
            auto& reply = ev->Get()->Record;
            if (reply.TabletsSize() == 1) {
                reply.MutableTablets(0)->SetTabletID(1);
            }
        });
        Runtime().Register(NExportPrepare::CreateTabletCleanupRequest(edge, hive, {
            .ShardOwner = range.GetOwner(), .OwnerIdx = 100, .ObjectId = 23, .TabletId = 0, .CurrentHive = hive}));
        UNIT_ASSERT(Runtime().GrabEdgeEventRethrow<TResult>(edge)->Get()->Status == TResult::EStatus::Retry);
        wrongId.Remove();
        for (const ui64 objectId : {24, 23}) {
            Runtime().Register(NExportPrepare::CreateTabletCleanupRequest(edge, hive, {
                .ShardOwner = range.GetOwner(), .OwnerIdx = 100, .ObjectId = objectId, .TabletId = 0, .CurrentHive = hive}));
            const auto cleanup = Runtime().GrabEdgeEventRethrow<TResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(cleanup->Get()->DeleteReply.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(tablets.contains(std::pair<ui64, ui64>{range.GetOwner(), 100}), objectId != 23);
            UNIT_ASSERT(tablets.contains(std::pair<ui64, ui64>{range.GetOwner(), 101}));
        }
    }

    Y_UNIT_TEST(PacedBatchClientRecoversFromExceptions) {
        using namespace NKikimr::NSchemeShard;
        using TResult = NKikimr::NSchemeShard::TEvPrivate::TEvPreparedTabletsResult;
        class TFailOnReply : public TTestDecorator {
            const ui32 FailAt;
            ui32& Replies;

        public:
            TFailOnReply(THolder<IActor> actor, ui32 failAt, ui32& replies)
                : TTestDecorator(std::move(actor))
                , FailAt(failAt)
                , Replies(replies)
            {}

            bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
                const auto type = ev->GetTypeRewrite();
                if ((type == TEvHive::TEvCreateTabletReply::EventType
                        || type == TEvHive::TEvResponseHiveInfo::EventType
                        || type == TEvHive::TEvDeleteTabletReply::EventType) && ++Replies == FailAt) {
                    const auto failure = std::make_exception_ptr(std::runtime_error("test reply failure"));
                    UNIT_ASSERT(Actor->OnUnhandledException(failure));
                    return false;
                }
                return true;
            }
        };

        Env();
        const auto edge = Runtime().AllocateEdgeActor();
        const ui64 hive = TTestTxConfig::Hive;
        NKikimrHive::TEvCreateTablet range;
        range.SetOwner(0x7aed0003);
        range.SetOwnerIdx(100);
        range.SetCount(2);
        range.SetObjectId(23);
        range.SetIsBackup(true);
        range.SetTabletType(TTabletTypes::DataShard);
        range.AddBindedChannels()->SetStoragePoolName("pool");
        const TVector<ui32> offsets{0, 1};
        enum class ERequest { Create, BootCheck, Lookup, Inspect, Delete, KnownDelete };
        for (const auto request : {ERequest::Create, ERequest::BootCheck, ERequest::Lookup,
                ERequest::Inspect, ERequest::Delete, ERequest::KnownDelete}) {
            Runtime().Register(NExportPrepare::CreateTabletBatchRequest(edge, hive, range, offsets, false));
            const auto prepared = Runtime().GrabEdgeEventRethrow<TResult>(edge);
            UNIT_ASSERT(prepared->Get()->Status == TResult::EStatus::Success);
            const ui64 tabletId = prepared->Get()->Reply.GetResults(0).GetTabletID();
            const TVector<std::pair<ui64, ui64>> tablets{{100, tabletId}};
            auto makeWorker = [&]() -> IActor* {
                if (request == ERequest::Create) {
                    return NExportPrepare::CreateTabletBatchRequest(edge, hive, range, offsets, false);
                }
                if (request == ERequest::BootCheck) {
                    return NExportPrepare::CreateTabletBootCheck(edge, hive, range.GetOwner(), tablets);
                }
                return NExportPrepare::CreateTabletCleanupRequest(edge, hive, {
                    .ShardOwner = range.GetOwner(), .OwnerIdx = 100, .ObjectId = 23,
                    .TabletId = request == ERequest::KnownDelete ? tabletId : 0, .CurrentHive = hive});
            };
            const ui32 failAt = request == ERequest::Inspect ? 2 : request == ERequest::Delete ? 3 : 1;
            ui32 replies = 0;
            ui32 forwards = 0;
            ui32 unlinks = 0;
            THolder<IActor> inner(makeWorker());
            UNIT_ASSERT_C(inner->HasExceptionHandler(), "Backup worker must opt in to exception handling");
            const auto worker = Runtime().Register(new TFailOnReply(std::move(inner), failAt, replies));
            auto forwardObserver = Runtime().AddObserver<TEvPipeCache::TEvForward>([&](const auto& ev) {
                if (ev->Sender == worker && ev->Get()->TabletId == hive) {
                    ++forwards;
                }
            });
            auto unlinkObserver = Runtime().AddObserver<TEvPipeCache::TEvUnlink>([&](const auto& ev) {
                if (ev->Sender == worker && ev->Get()->TabletId == hive) {
                    ++unlinks;
                }
            });
            const auto failed = Runtime().GrabEdgeEventRethrow<TResult>(edge);
            UNIT_ASSERT(failed->Get()->Status == TResult::EStatus::Retry);
            UNIT_ASSERT_C(failed->Get()->Error.Contains("test reply failure"), failed->Get()->Error);
            UNIT_ASSERT_VALUES_EQUAL(failed->Get()->SentDelete, request == ERequest::Delete || request == ERequest::KnownDelete);
            UNIT_ASSERT_VALUES_EQUAL(replies, failAt);
            UNIT_ASSERT(!Runtime().FindActor(worker));

            const bool deletionAccepted = request == ERequest::Delete || request == ERequest::KnownDelete;
            UNIT_ASSERT_VALUES_EQUAL(Env().GetHiveState()->Tablets.contains(std::pair<ui64, ui64>{range.GetOwner(), 100}), !deletionAccepted);

            Runtime().Register(makeWorker());
            const auto retried = Runtime().GrabEdgeEventRethrow<TResult>(edge);
            UNIT_ASSERT(retried->Get()->Status == TResult::EStatus::Success);
            Runtime().WaitFor("failed backup worker to unlink from Hive", [&] { return unlinks > 0; }, TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL_C(forwards, failAt, static_cast<ui32>(request));
            UNIT_ASSERT_VALUES_EQUAL_C(unlinks, 1, static_cast<ui32>(request));
            const bool deleting = request != ERequest::Create && request != ERequest::BootCheck;
            UNIT_ASSERT_VALUES_EQUAL(Env().GetHiveState()->Tablets.contains(std::pair<ui64, ui64>{range.GetOwner(), 100}), !deleting);
            UNIT_ASSERT(Env().GetHiveState()->Tablets.contains(std::pair<ui64, ui64>{range.GetOwner(), 101}));
        }
    }

    Y_UNIT_TEST(PacedCopySplitsLargeReadinessChecks) {
        Env();
        constexpr ui32 maxKeys = TEvHive::TEvLookupTablet::MaxBootKeys;
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        Runtime().GetAppData().HiveConfig.SetMaxCreateTabletBatchSize(maxKeys + 1);
        TVector<ui32> sizes;
        auto checks = Runtime().AddObserver<TEvHive::TEvLookupTablet>([&](const auto& ev) {
            if (ui32 size = ev->Get()->Record.BootKeysSize()) {
                sizes.push_back(size);
            }
        });
        const auto id = StartCompletionMarkerExport(true, maxKeys + 1);
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(sizes.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sizes[0], maxKeys);
        UNIT_ASSERT_VALUES_EQUAL(sizes[1], 1);
    }

    Y_UNIT_TEST(PacedCopySharesReadinessRetryBudgetBetweenExports) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        Runtime().GetAppData().HiveConfig.SetMaxCreateTabletBatchSize(1);
        Runtime().GetAppData().SchemeShardConfig.SetMaxBackupCreateBatchesInFlightPerHive(1);

        THashSet<ui64> checked;
        TVector<ui64> reads;
        auto lookups = Runtime().AddObserver<TEvHive::TEvLookupTablet>([&](const auto& ev) {
            const auto& request = ev->Get()->Record;
            if (request.BootKeysSize() == 1) {
                ui64 id = request.GetBootKeys(0).GetTabletID();
                checked.insert(id);
                reads.push_back(id);
            }
        });
        auto pending = Runtime().AddObserver<TEvHive::TEvCreateTabletReply>([](auto& ev) {
            auto& record = ev->Get()->Record;
            for (auto& item : *record.MutableResults()) {
                if (item.HasInitialBootPending()) {
                    item.SetInitialBootPending(true);
                }
            }
        });
        const auto first = StartCompletionMarkerExport();
        TestExport(Runtime(), 102, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d" scheme: HTTP
                items { source_path: "/MyRoot/Table" destination_prefix: "second" }
            }
        )", S3Port()));
        Runtime().WaitFor("both exports' four tablets reach their first readiness check", [&] { return checked.size() == 4; });
        reads.clear();
        Runtime().SimulateSleep(TDuration::Seconds(2));
        UNIT_ASSERT_C(reads.size() <= 9, "One shared slot may retry at most once every 250ms, saw " << reads.size());
        THashSet<ui64> revisited(reads.begin(), reads.end());
        UNIT_ASSERT_VALUES_EQUAL(revisited.size(), 4);
        pending.Remove();
        for (ui64 id : {first, ui64(102)}) {
            Env().TestWaitNotification(Runtime(), id);
            TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::SUCCESS);
        }
    }

    Y_UNIT_TEST(PacedCopyWaitsForDurableInitialBootAfterRestart) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        bool copying = false;
        auto snapshots = Runtime().AddObserver<TEvDataShard::TEvProposeTransaction>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxKind() == NKikimrTxDataShard::TX_KIND_SCHEME) {
                NKikimrTxDataShard::TFlatSchemeTransaction tx;
                UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
                copying |= tx.HasReceiveSnapshot();
            }
        });
        TBlockEvents<TEvHive::TEvLookupTablet> checks(Runtime(), [](const auto& ev) {
            return ev->Get()->Record.BootKeysSize() > 0;
        });
        auto pending = Runtime().AddObserver<TEvHive::TEvCreateTabletReply>([](auto& ev) {
            auto& reply = ev->Get()->Record;
            if (reply.ResultsSize() == 2 && reply.GetResults(1).HasInitialBootPending()) {
                reply.MutableResults(1)->SetInitialBootPending(true);
            }
        });
        const auto id = StartCompletionMarkerExport();
        Runtime().WaitFor("First boot check", [&] { return !checks.empty(); });
        const auto range = checks.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(range.BootKeysSize(), 2);
        UNIT_ASSERT(!copying);
        checks.Unblock(1);
        Runtime().WaitFor("Recheck the remaining boot", [&] { return !checks.empty(); });
        const auto remaining = checks.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(remaining.BootKeysSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(remaining.GetBootKeys(0).GetTabletID(), range.GetBootKeys(1).GetTabletID());
        UNIT_ASSERT(!copying);
        checks.clear(); // Lost call; start a new SchemeShard using the persisted ready subset.
        Runtime().GetAppData().HiveConfig.SetMaxCreateTabletBatchSize(0);
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(false);
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        Runtime().WaitFor("Reconstruct remaining boot", [&] { return !checks.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(remaining.SerializeAsString(), checks.front()->Get()->Record.SerializeAsString());
        UNIT_ASSERT(!copying);
        pending.Remove();
        checks.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::SUCCESS);
        CheckCompletionMarkerContents(id);
        UNIT_ASSERT(copying);
    }

    Y_UNIT_TEST_TWIN(PacedCopyReusesPreparedTabletsAfterRepartition, Split) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        using TResult = NKikimr::NSchemeShard::TEvPrivate::TEvPreparedTabletsResult;
        TBlockEvents<TResult> prepared(Runtime(), [](const auto& ev) {
            const auto& reply = ev->Get()->Reply;
            return reply.ResultsSize() && !reply.GetResults(0).HasInitialBootPending();
        });
        TVector<NKikimrHive::TEvCreateTablet> creates;
        auto observer = Runtime().template AddObserver<TEvHive::TEvCreateTablet>([&](auto& ev) {
            if (ev->Get()->Record.GetIsBackup()) {
                creates.push_back(ev->Get()->Record);
            }
        });
        TBlockEvents<TEvHive::TEvCreateTabletReply> extraReply(Runtime(), [&](const auto& ev) {
            const auto& reply = ev->Get()->Record;
            return Split && creates.size() == 2 && !creates.back().HasCount()
                && reply.GetOwner() == creates.back().GetOwner()
                && reply.GetOwnerIdx() == creates.back().GetOwnerIdx();
        });
        const auto id = StartCompletionMarkerExport(false);
        Runtime().WaitFor("Backup tablets created", [&] { return !prepared.empty(); });
        const auto& result = prepared.front()->Get()->Reply;
        UNIT_ASSERT_VALUES_EQUAL(result.ResultsSize(), 2);
        THashSet<ui64> reserved;
        for (const auto& entry : result.GetResults()) {
            reserved.insert(entry.GetTabletID());
        }
        const auto source = GetTableShards(Runtime(), TTestTxConfig::SchemeShard, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(source.size(), 2);
        TStringBuilder request;
        request << "SourceTabletId: " << source[0];
        if (Split) {
            request << " SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 10 } } } }";
        } else {
            TestAlterTable(Runtime(), 102, "/MyRoot", R"(
                Name: "Table"
                PartitionConfig { PartitioningPolicy { MinPartitionsCount: 1 } }
            )");
            Env().TestWaitNotification(Runtime(), 102);
            request << " SourceTabletId: " << source[1];
        }
        TestSplitTable(Runtime(), 103, "/MyRoot/Table", request);
        Env().TestWaitNotification(Runtime(), 103);
        prepared.Stop().Unblock();
        ui64 extraTabletId = 0;
        if (Split) {
            Runtime().WaitFor("Hive allocated the additional backup tablet", [&] { return !extraReply.empty(); });
            extraTabletId = extraReply.front()->Get()->Record.GetTabletID();
            UNIT_ASSERT(extraTabletId);
            UNIT_ASSERT(!reserved.contains(extraTabletId));
            extraReply.Stop().clear();
            RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        }
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::SUCCESS);
        CheckCompletionMarkerContents(id);
        UNIT_ASSERT_VALUES_EQUAL(creates.size(), Split ? 3 : 1);
        UNIT_ASSERT_VALUES_EQUAL(creates.front().GetCount(), 2);
        if (Split) {
            UNIT_ASSERT(!creates[1].HasCount() && !creates[2].HasCount());
            UNIT_ASSERT_VALUES_EQUAL(creates[1].GetOwner(), creates[2].GetOwner());
            UNIT_ASSERT_VALUES_EQUAL(creates[1].GetOwnerIdx(), creates[2].GetOwnerIdx());
            UNIT_ASSERT_VALUES_EQUAL(creates[1].GetObjectId(), creates[2].GetObjectId());
        }
        const auto& tablets = Env().GetHiveState()->Tablets;
        if (Split) {
            const auto key = std::make_pair(creates.back().GetOwner(), creates.back().GetOwnerIdx());
            UNIT_ASSERT_VALUES_EQUAL(tablets.at(key).TabletId, extraTabletId);
        }
        size_t reused = 0;
        size_t liveBackup = 0;
        for (const auto& [owner, tablet] : tablets) {
            if (tablet.IsBackup && tablet.ObjectId == creates.front().GetObjectId()) {
                ++liveBackup;
                reused += reserved.contains(tablet.TabletId);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(liveBackup, Split ? 3 : 1);
        UNIT_ASSERT_VALUES_EQUAL(reused, Split ? 2 : 1);
    }

    Y_UNIT_TEST(PacedCopyReplacesTabletsWithObsoleteChannelBindings) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        Runtime().GetAppData().FeatureFlags.SetEnableExportAutoDropping(false);
        TestCreateTable(Runtime(), 100, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
            PartitionConfig {
                ColumnFamilies { Id: 0 StorageConfig {
                    SysLog { PreferredPoolKind: "pool-kind-1" }
                    Log { PreferredPoolKind: "pool-kind-1" }
                    Data { PreferredPoolKind: "pool-kind-1" }
                } }
            }
        )");
        Env().TestWaitNotification(Runtime(), 100);
        using TResult = NKikimr::NSchemeShard::TEvPrivate::TEvPreparedTabletsResult;
        TBlockEvents<TResult> created(Runtime(), [](const auto& ev) {
            const auto& reply = ev->Get()->Reply;
            return reply.ResultsSize() && !reply.GetResults(0).HasInitialBootPending();
        });
        TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d" scheme: HTTP
                items { source_path: "/MyRoot/Table" destination_prefix: "backup/table" }
            }
        )", S3Port()));
        Runtime().WaitFor("Original backup tablets created", [&] { return !created.empty(); });
        THashSet<ui64> reserved;
        for (const auto& result : created.front()->Get()->Reply.GetResults()) {
            reserved.insert(result.GetTabletID());
        }
        UNIT_ASSERT_VALUES_EQUAL(reserved.size(), 2);
        TestAlterTable(Runtime(), 102, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig { ColumnFamilies { Name: "default" StorageConfig {
                Data { PreferredPoolKind: "pool-kind-2" }
            } } }
        )");
        Env().TestWaitNotification(Runtime(), 102);
        created.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), 101);
        TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);
        CheckCompletionMarkerContents(101);
        size_t backupTablets = 0;
        for (const auto& [owner, tablet] : Env().GetHiveState()->Tablets) {
            UNIT_ASSERT(!reserved.contains(tablet.TabletId));
            if (tablet.IsBackup) {
                ++backupTablets;
                UNIT_ASSERT(std::ranges::any_of(tablet.BoundChannels, [](const auto& binding) {
                    return binding.GetStoragePoolName() == "pool-2";
                }));
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(backupTablets, 2);
    }

    Y_UNIT_TEST(PacedCopyRetriesFailedIndicesAndReusesTablets) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        TVector<NKikimrHive::TEvCreateTablet> requests;
        auto requestObserver = Runtime().AddObserver<NKikimr::TEvHive::TEvCreateTablet>([&](auto& ev) {
            if (ev->Get()->Record.GetIsBackup()) {
                requests.push_back(ev->Get()->Record);
            }
        });
        bool injected = false;
        auto replyObserver = Runtime().AddObserver<NKikimr::TEvHive::TEvCreateTabletReply>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (!injected && record.ResultsSize() == 2) {
                auto* result = record.MutableResults(0);
                result->SetStatus(NKikimrProto::TRYLATER);
                result->ClearTabletID();
                record.MutableResults()->SwapElements(0, 1);
                injected = true;
            }
        });
        const auto id = StartCompletionMarkerExport();
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::SUCCESS);
        CheckCompletionMarkerContents(id);
        UNIT_ASSERT(injected);
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(requests[0].GetCount(), 2);
        UNIT_ASSERT(!requests[1].HasCount() && !requests[1].HasOwnerIdx());
        UNIT_ASSERT_VALUES_EQUAL(requests[1].OwnerIdxsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(requests[1].GetOwnerIdxs(0), requests[0].GetOwnerIdx());
        UNIT_ASSERT_VALUES_EQUAL(requests[0].GetObjectId(), requests[1].GetObjectId());
    }

    Y_UNIT_TEST_TWIN(PacedCopyReplaysReservedRangeAfterSchemeShardRestart, ShrinkBatch) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        TVector<NKikimrHive::TEvCreateTablet> creates;
        auto observer = Runtime().template AddObserver<NKikimr::TEvHive::TEvCreateTablet>([&](auto& ev) {
            if (ev->Get()->Record.GetIsBackup()) {
                creates.push_back(ev->Get()->Record);
            }
        });
        TBlockEvents<NKikimr::NSchemeShard::TEvPrivate::TEvPreparedTabletsResult> committed(Runtime());
        const auto id = StartCompletionMarkerExport();
        Runtime().WaitFor("Hive created reserved tablets", [&] { return !committed.empty(); });
        committed.Stop();
        if (ShrinkBatch) {
            Runtime().GetAppData().HiveConfig.SetMaxCreateTabletBatchSize(1);
        }
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        committed.Unblock();
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::SUCCESS);
        CheckCompletionMarkerContents(id);
        UNIT_ASSERT_VALUES_EQUAL(creates.size(), ShrinkBatch ? 3 : 2);
        UNIT_ASSERT_VALUES_EQUAL(creates[0].GetCount(), 2);
        UNIT_ASSERT(creates[0].GetBackupCreateSeqNo().GetGeneration());
        for (size_t i = 1; i < creates.size(); ++i) {
            UNIT_ASSERT(creates[i].GetBackupCreateSeqNo().GetGeneration() > creates[0].GetBackupCreateSeqNo().GetGeneration());
            UNIT_ASSERT(creates[i].GetBackupCreateSeqNo().GetRound());
        }
        if (ShrinkBatch) {
            for (ui32 offset : xrange(2)) {
                const auto& replay = creates[1 + offset];
                UNIT_ASSERT(!replay.HasCount() && !replay.HasOwnerIdx());
                UNIT_ASSERT_VALUES_EQUAL(replay.OwnerIdxsSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(replay.GetOwnerIdxs(0), creates[0].GetOwnerIdx() + offset);
                UNIT_ASSERT_VALUES_EQUAL(replay.GetObjectId(), creates[0].GetObjectId());
            }
        } else {
            // The reservation is stable. Only the identity of the attempt changes.
            creates[0].ClearBackupCreateSeqNo();
            creates[1].ClearBackupCreateSeqNo();
            UNIT_ASSERT_VALUES_EQUAL(creates[0].SerializeAsString(), creates[1].SerializeAsString());
        }
    }

    Y_UNIT_TEST_TWIN(PacedDeleteRetriesOnlyConfirmedBackupIdentities, LoseReply) {
        CheckPacedDeleteRetries(LoseReply, false);
    }

    Y_UNIT_TEST(PacedDeleteRecoversAsGuardedSinglesWhenDisabled) {
        CheckPacedDeleteRetries(true, false, true);
    }

    Y_UNIT_TEST(PacedDeleteRequiresExplicitSuccess) {
        CheckPacedDeleteRetries(false, true);
    }

    Y_UNIT_TEST_TWIN(PacedDeleteAcceptsDelayedAcknowledgement, SingleItem) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        Runtime().GetAppData().HiveConfig.SetMaxDeleteTabletBatchSize(SingleItem ? 1 : 2);
        Runtime().GetAppData().SchemeShardConfig.SetMaxBackupDeleteBatchesInFlightPerHive(1);
        TBlockEvents<TEvHive::TEvDeleteTabletReply> initial(Runtime(), [](const auto& ev) {
            return !SingleItem && ev->Cookie != 0;
        });
        const auto exportId = SingleItem ? StartCompletionMarkerExport()
            : StartCompletionMarkerExportWithDeleteBacklog(initial);
        const ui64 initialCookie = initial.empty() ? 0 : initial.front()->Cookie;
        TBlockEvents<TEvHive::TEvDeleteTabletReply> replies(Runtime(), [&](const auto& ev) {
            return ev->Cookie && ev->Cookie != initialCookie;
        });
        initial.Stop().Unblock();
        // For singles the other shard now holds the only slot. For a batch two
        // timeouts have expired. In both cases deliver only the first reply.
        Runtime().WaitFor("Later guarded delete attempts reached Hive", [&] {
            return replies.size() >= (SingleItem ? 2u : 3u);
        });
        const auto& first = replies.front()->Get()->Record;
        const auto& second = replies[1]->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(first.ShardLocalIdxSize(), SingleItem ? 1u : 2u);
        if (SingleItem) {
            UNIT_ASSERT_UNEQUAL(first.GetShardLocalIdx(0), second.GetShardLocalIdx(0));
        }
        const auto edge = Runtime().AllocateEdgeActor();
        TSet<TShardIdx> expected;
        TSet<TShardIdx> observed;
        auto notifications = Runtime().template AddObserver<TEvPrivate::TEvNotifyShardDeleted>([&](const auto& ev) {
            if (ev->Recipient == edge) {
                observed.insert(ev->Get()->ShardIdx);
            }
        });
        for (auto index : first.GetShardLocalIdx()) {
            const TShardIdx shard(first.GetShardOwnerId(), index);
            expected.insert(shard);
            ForwardToTablet(Runtime(), TTestTxConfig::SchemeShard, edge,
                new TEvPrivate::TEvSubscribeToShardDeletion(shard));
        }
        Runtime().SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(observed.empty());
        replies.Unblock(1);
        Runtime().SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(observed == expected);
        replies.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        CheckCompletionMarkerContents(exportId);
    }

    Y_UNIT_TEST(PacedDeleteRoutesOnlyMigratedBackupShardToChildHive) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        Runtime().GetAppData().SchemeShardConfig.SetMaxBackupDeleteBatchesInFlightPerHive(1);
        const ui64 rootHive = TTestTxConfig::Hive;
        auto root = Env().GetHiveState();
        const ui64 childHive = root->AllocateTabletId();
        TFakeHiveState::TPtr child = new TFakeHiveState();
        BootFakeHive(Runtime(), childHive, child);

        TBlockEvents<TEvHive::TEvDeleteTabletReply> initial(Runtime(), [](const auto& ev) {
            return ev->Cookie != 0;
        });
        const auto id = StartCompletionMarkerExportWithDeleteBacklog(initial);
        using TForward = TEvPipeCache::TEvForward;
        TBlockEvents<TForward> deletes(Runtime(), [](const auto& ev) {
            return ev->Cookie && ev->Get()->Ev->Type() == TEvHive::EvDeleteTablet;
        });
        auto nextDelete = [&]() -> const NKikimrHive::TEvDeleteTablet& {
            Runtime().WaitFor("SchemeShard forwarded a backup deletion", [&] { return !deletes.empty(); });
            return static_cast<const TEvHive::TEvDeleteTablet&>(*deletes.front()->Get()->Ev).Record;
        };
        const auto edge = Runtime().AllocateEdgeActor();
        auto rejectAtRoot = [&](NKikimrProto::EReplyStatus status, ui64 redirect = 0) {
            auto& request = deletes.front();
            UNIT_ASSERT_VALUES_EQUAL(request->Get()->TabletId, rootHive);
            auto reply = MakeHolder<TEvHive::TEvDeleteTabletReply>(status, rootHive, nextDelete());
            if (redirect) {
                reply->Record.MutableForwardRequest()->SetHiveTabletId(redirect);
            }
            Runtime().Send(new IEventHandle(request->Sender, edge, reply.Release(), 0, request->Cookie), 0, true);
            deletes.pop_front();
        };

        initial.Stop().Unblock();
        const auto batch = nextDelete();
        UNIT_ASSERT_VALUES_EQUAL(batch.ShardLocalIdxSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(batch.TabletIDSize(), 2);
        const auto owner = batch.GetShardOwnerId();
        const auto localKey = std::pair{owner, batch.GetShardLocalIdx(0)};
        const auto movedKey = std::pair{owner, batch.GetShardLocalIdx(1)};
        const auto localId = batch.GetTabletID(0);
        const auto movedId = batch.GetTabletID(1);
        UNIT_ASSERT_VALUES_EQUAL(root->TabletIdToOwner.at(localId), localKey);
        UNIT_ASSERT_VALUES_EQUAL(root->TabletIdToOwner.at(movedId), movedKey);
        UNIT_ASSERT(root->Tablets.at(localKey).IsBackup && root->Tablets.at(movedKey).IsBackup);
        child->Tablets.emplace(movedKey, root->Tablets.at(movedKey));
        child->TabletIdToOwner.emplace(movedId, movedKey);
        root->Tablets.erase(movedKey);
        root->TabletIdToOwner.erase(movedId);
        rejectAtRoot(NKikimrProto::ERROR);

        bool missingRoute = false;
        bool redirected = false;
        THashSet<ui64> delivered;
        for (ui32 i = 0; i < 4; ++i) {
            const auto& single = nextDelete();
            UNIT_ASSERT_VALUES_EQUAL(single.ShardLocalIdxSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(single.TabletIDSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(single.GetShardOwnerId(), owner);
            UNIT_ASSERT(!single.HasTxId_Deprecated());
            const auto tablet = single.GetTabletID(0);
            const auto target = deletes.front()->Get()->TabletId;
            UNIT_ASSERT(tablet == localId || tablet == movedId);
            UNIT_ASSERT_VALUES_EQUAL(single.GetShardLocalIdx(0), tablet == localId ? localKey.second : movedKey.second);
            if (tablet == movedId && target == rootHive) {
                UNIT_ASSERT(!redirected);
                if (!missingRoute) {
                    missingRoute = true;
                    rejectAtRoot(NKikimrProto::INVALID_OWNER);
                } else {
                    redirected = true;
                    rejectAtRoot(NKikimrProto::INVALID_OWNER, childHive);
                }
            } else {
                UNIT_ASSERT_VALUES_EQUAL(target, tablet == localId ? rootHive : childHive);
                UNIT_ASSERT(tablet == localId || redirected);
                UNIT_ASSERT(delivered.insert(tablet).second);
                deletes.Unblock(1);
            }
        }
        UNIT_ASSERT(missingRoute && redirected);
        UNIT_ASSERT_VALUES_EQUAL(delivered.size(), 2);
        deletes.Stop();
        Runtime().WaitFor("Both Hives removed their backup tablets", [&] {
            return !root->Tablets.contains(localKey) && !child->Tablets.contains(movedKey);
        });
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::SUCCESS);
        CheckCompletionMarkerContents(id);
    }

    Y_UNIT_TEST_TWIN(PacedDeleteSharesWindowWithReservationCleanup, CancelFirst) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        Runtime().GetAppData().SchemeShardConfig.SetMaxBackupCreateBatchesInFlightPerHive(2);
        Runtime().GetAppData().SchemeShardConfig.SetMaxBackupDeleteBatchesInFlightPerHive(1);
        using TResult = NKikimr::NSchemeShard::TEvPrivate::TEvPreparedTabletsResult;
        TBlockEvents<TResult> prepared(Runtime(), [](const auto& ev) {
            return ev->Get()->Reply.ResultsSize() > 0;
        });
        const auto cancelled = StartCompletionMarkerExport(true, 1);
        Runtime().WaitFor("First export created its reservation", [&] { return !prepared.empty(); });
        prepared.Stop();
        const auto reserved = prepared.front()->Get()->Reply.GetResults(0).GetTabletID();
        UNIT_ASSERT(reserved);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drop(Runtime(), [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropTable;
        });
        TestExport(Runtime(), 102, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d" scheme: HTTP
                items { source_path: "/MyRoot/Table" destination_prefix: "second" }
            }
        )", S3Port()));
        Runtime().WaitFor("Second export is ready to drop its copy", [&] { return !drop.empty(); });

        TVector<ui64> sent;
        auto requests = Runtime().template AddObserver<TEvHive::TEvDeleteTablet>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.TabletIDSize() && !record.HasTxId_Deprecated()) {
                UNIT_ASSERT_VALUES_EQUAL(record.TabletIDSize(), 1);
                sent.push_back(record.GetTabletID(0));
            }
        });
        TBlockEvents<TEvHive::TEvDeleteTabletReply> replies(Runtime());
        auto cancel = [&] {
            TestCancelExport(Runtime(), 103, "/MyRoot", cancelled);
            prepared.Unblock();
        };
        if (CancelFirst) {
            cancel();
        } else {
            drop.Stop().Unblock();
        }
        Runtime().WaitFor("First deletion occupies the only slot", [&] { return !replies.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(sent.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sent.front() == reserved, CancelFirst);
        if (CancelFirst) {
            drop.Stop().Unblock();
        } else {
            cancel();
        }
        const auto deadline = Runtime().GetCurrentTime() + TDuration::Seconds(4);
        while (!GetSimpleCounter(Runtime(), "SchemeShard/BackupDelete/QueuedItems")) {
            UNIT_ASSERT_C(Runtime().GetCurrentTime() < deadline, "Second deletion did not queue before the retry");
            Runtime().SimulateSleep(TDuration::MilliSeconds(10));
        }
        CheckSimpleCounter(Runtime(), "SchemeShard/BackupDelete/RequestsInFlight", 1);
        UNIT_ASSERT_VALUES_EQUAL(sent.size(), 1);
        replies.Stop().Unblock();
        Runtime().WaitFor("Second deletion reached Hive", [&] { return sent.size() >= 2; });
        Env().TestWaitNotification(Runtime(), cancelled);
        Env().TestWaitNotification(Runtime(), 102);
        TestGetExport(Runtime(), cancelled, "/MyRoot", Ydb::StatusIds::CANCELLED);
        TestGetExport(Runtime(), 102, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(sent.size(), 2);
        UNIT_ASSERT_VALUES_UNEQUAL(sent[0], sent[1]);
        UNIT_ASSERT_VALUES_EQUAL(sent.back() == reserved, !CancelFirst);
        const auto drainedBy = Runtime().GetCurrentTime() + TDuration::Seconds(4);
        while (GetSimpleCounter(Runtime(), "SchemeShard/BackupDelete/RequestsInFlight")) {
            UNIT_ASSERT_C(Runtime().GetCurrentTime() < drainedBy, "A delete slot remained after both acks");
            Runtime().SimulateSleep(TDuration::MilliSeconds(10));
        }
        for (const auto& [key, tablet] : Env().GetHiveState()->Tablets) {
            UNIT_ASSERT(tablet.TabletId != sent[0] && tablet.TabletId != sent[1]);
        }
        CheckSimpleCounter(Runtime(), "SchemeShard/BackupDelete/QueuedItems", 0);
    }

    Y_UNIT_TEST(PacedCopySharesCreateWindowBetweenExports) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        Runtime().GetAppData().SchemeShardConfig.SetMaxBackupCreateBatchesInFlightPerHive(1);
        TBlockEvents<NKikimr::NSchemeShard::TEvPrivate::TEvPreparedTabletsResult> results(Runtime());
        auto first = StartCompletionMarkerExport();
        Runtime().WaitFor("first create occupies the slot", [&] { return !results.empty(); });
        bool secondPreparing = false;
        auto observer = Runtime().AddObserver<NKikimr::NSchemeShard::TEvPrivate::TEvDispatchPreparedTablets>([&](auto& ev) {
            if (ev->Get()->ExportId == 102) {
                secondPreparing = true;
            }
        });
        TestExport(Runtime(), 102, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d" scheme: HTTP
                items { source_path: "/MyRoot/Table" destination_prefix: "second" }
            }
        )", S3Port()));
        Runtime().WaitFor("second export has reserved its shards", [&] { return secondPreparing; });
        Runtime().SimulateSleep(TDuration::MilliSeconds(25));
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
        results.Unblock(1);
        Runtime().WaitFor("second export acquired the released slot", [&] { return !results.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(results.front()->Get()->Reply.ResultsSize(), 2);
        results.Stop().Unblock();
        for (ui64 id : {ui64(first), ui64(102)}) {
            Env().TestWaitNotification(Runtime(), id);
            TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::SUCCESS);
        }
    }

    Y_UNIT_TEST(PacedConcurrentExportsRetryAnOutOfOrderCreate) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        Runtime().GetAppData().SchemeShardConfig.SetMaxBackupCreateBatchesInFlightPerHive(2);
        TBlockEvents<TEvHive::TEvCreateTablet> held(Runtime(), [](const auto& ev) {
            return ev->Get()->Record.GetIsBackup() && ev->Get()->Record.HasCount();
        });
        const auto firstExport = StartCompletionMarkerExport(true, 1);
        Runtime().WaitFor("first export sent its create", [&] { return !held.empty(); });
        held.Stop();
        const auto first = held.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(first.GetCount(), 1);
        ui64 secondIndex = 0;
        ui64 secondRound = 0;
        bool secondCreated = false;
        bool firstRetried = false;
        bool firstRejected = false;
        auto requests = Runtime().AddObserver<TEvHive::TEvCreateTablet>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (!record.GetIsBackup() || record.GetOwner() != first.GetOwner()) {
                return;
            }
            const auto& seq = record.GetBackupCreateSeqNo();
            if (record.HasCount() && record.GetOwnerIdx() != first.GetOwnerIdx()) {
                UNIT_ASSERT_VALUES_EQUAL(seq.GetGeneration(), first.GetBackupCreateSeqNo().GetGeneration());
                UNIT_ASSERT(seq.GetRound() > first.GetBackupCreateSeqNo().GetRound());
                secondIndex = record.GetOwnerIdx();
                secondRound = seq.GetRound();
            } else if (record.OwnerIdxsSize() == 1 && record.GetOwnerIdxs(0) == first.GetOwnerIdx()) {
                UNIT_ASSERT(firstRejected);
                UNIT_ASSERT_VALUES_EQUAL(seq.GetGeneration(), first.GetBackupCreateSeqNo().GetGeneration());
                UNIT_ASSERT(seq.GetRound() > secondRound);
                firstRetried = true;
            }
        });
        auto replies = Runtime().AddObserver<TEvHive::TEvCreateTabletReply>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetOwner() != first.GetOwner() || record.ResultsSize() != 1) {
                return;
            }
            const auto& result = record.GetResults(0);
            if (secondRound && result.GetOwnerIdx() == secondIndex && result.GetStatus() == NKikimrProto::OK) {
                secondCreated = true;
            }
            if (result.GetOwnerIdx() == first.GetOwnerIdx() && result.GetStatus() == NKikimrProto::TRYLATER) {
                firstRejected = true;
            }
        });
        TestExport(Runtime(), 102, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d" scheme: HTTP
                items { source_path: "/MyRoot/Table" destination_prefix: "second" }
            }
        )", S3Port()));
        Runtime().WaitFor("second export created its tablet first", [&] { return secondCreated; });
        held.Unblock();
        for (ui64 id : {firstExport, ui64(102)}) {
            Env().TestWaitNotification(Runtime(), id);
            TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::SUCCESS);
        }
        UNIT_ASSERT(firstRejected && firstRetried);
    }

    Y_UNIT_TEST(PacedCopyAmbiguousReplyCleansOnlyOwnedTablets) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        TBlockEvents<TEvHive::TEvCreateTablet> creates(Runtime(), [](auto& ev) {
            return ev->Get()->Record.HasCount();
        });
        const auto id = StartCompletionMarkerExport();
        Runtime().WaitFor("reserved backup range", [&] { return !creates.empty(); });
        const auto range = creates.front()->Get()->Record;
        auto existing = MakeHolder<TEvHive::TEvCreateTablet>();
        existing->Record = range;
        existing->Record.ClearCount();
        existing->Record.ClearBackupCreateSeqNo();
        existing->Record.SetIsBackup(false);
        existing->Record.SetObjectId(range.GetObjectId() + 10);
        const auto edge = Runtime().AllocateEdgeActor();
        ForwardToTablet(Runtime(), TTestTxConfig::Hive, edge, existing.Release());
        const auto original = Runtime().GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge)->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(original.GetStatus(), NKikimrProto::OK);

        bool injected = false;
        auto observer = Runtime().AddObserver<TEvHive::TEvCreateTabletReply>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.ResultsSize() == 2) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetResults(0).GetStatus(), NKikimrProto::ERROR);
                UNIT_ASSERT_VALUES_EQUAL(record.GetResults(1).GetStatus(), NKikimrProto::OK);
                record.ClearResults(); // Hide both the conflict and the successful create.
                injected = true;
            }
        });
        creates.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(injected);
        const auto& tablets = Env().GetHiveState()->Tablets;
        UNIT_ASSERT_VALUES_EQUAL(tablets.at({range.GetOwner(), range.GetOwnerIdx()}).TabletId, original.GetTabletID());
        UNIT_ASSERT(!tablets.contains({range.GetOwner(), range.GetOwnerIdx() + 1}));
    }

    Y_UNIT_TEST(PacedCancellationDrainsPendingReadinessChecks) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        using TRetry = NKikimr::NSchemeShard::TEvPrivate::TEvRetryPreparedBootChecks;
        TRetry::TPtr timer;
        auto holdTimer = Runtime().AddObserver<TRetry>([&](TRetry::TPtr& ev) {
            UNIT_ASSERT(!timer);
            timer = std::move(ev);
        });
        TVector<std::pair<ui64, ui64>> keys;
        auto pending = Runtime().AddObserver<TEvHive::TEvCreateTabletReply>([&](auto& ev) {
            auto& reply = ev->Get()->Record;
            for (auto& entry : *reply.MutableResults()) {
                if (entry.HasInitialBootPending()) {
                    keys.emplace_back(reply.GetOwner(), entry.GetOwnerIdx());
                    entry.SetInitialBootPending(true);
                }
            }
        });
        const auto id = StartCompletionMarkerExport();
        Runtime().WaitFor("SchemeShard has deferred the next readiness check", [&] { return bool(timer); });
        UNIT_ASSERT_VALUES_EQUAL(keys.size(), 2);
        TestCancelExport(Runtime(), 102, "/MyRoot", id);
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::CANCELLED);
        holdTimer.Remove();
        const ui32 node = timer->GetRecipientRewrite().NodeId() - Runtime().GetFirstNodeId();
        Runtime().Send(timer.Release(), node, true);
        Runtime().SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(keys.size(), 2);
        for (const auto& key : keys) {
            UNIT_ASSERT(!Env().GetHiveState()->Tablets.contains(key));
        }
    }

    Y_UNIT_TEST_TWIN(PacedCancellationHandlesCreateFromPreviousSchemeShard, DeliverAfterForget) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        const auto cache = MakePipePerNodeCacheID(EPipePerNodeCache::Leader);
        const auto hive = TTestTxConfig::Hive;
        const auto peer = Runtime().AllocateEdgeActor();
        using TEvMessage = TEvTabletPipe::TEvMessage;
        TActorId oldServer;
        {
            // A second subscriber keeps the old pipe alive across cache rotation.
            auto watch = Runtime().template AddObserver<TEvMessage>([&](const auto& ev) {
                const auto* msg = ev->Get();
                if (msg->Sender == peer && ev->Sender != peer && msg->Type == TEvHive::TEvLookupTablet::EventType) {
                    oldServer = ev->GetRecipientRewrite();
                }
            });
            Runtime().Send(new IEventHandle(cache, peer, new TEvPipeCache::TEvForward(
                new TEvHive::TEvLookupTablet(0xf17e, 1), hive, true)));
            Runtime().template GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(peer);
        }
        UNIT_ASSERT(oldServer);
        auto batch = [](const TEvMessage::TPtr& ev) -> const NKikimrHive::TEvCreateTablet* {
            const auto* msg = ev->Get();
            if (ev->Sender == msg->Sender || msg->Type != TEvHive::TEvCreateTablet::EventType || !msg->HasEvent()) {
                return nullptr;
            }
            const auto& request = static_cast<const TEvHive::TEvCreateTablet*>(msg->GetEvent().Get())->Record;
            return request.GetIsBackup() && (request.HasCount() || request.OwnerIdxsSize()) ? &request : nullptr;
        };
        bool held = false;
        TBlockEvents<TEvMessage> first(Runtime(), [&](const auto& ev) {
            if (ev->GetRecipientRewrite() != oldServer) {
                return false;
            }
            // Keep subsequent payloads on this pipe behind its first blocked batch.
            held = held || batch(ev) != nullptr;
            return held;
        });
        const auto id = StartCompletionMarkerExport();
        Runtime().WaitFor("original batch waiting at old pipe server", [&] { return !first.empty(); });
        const auto request = *batch(first.front());
        const auto originalSender = first.front()->Get()->Sender;
        UNIT_ASSERT_VALUES_EQUAL(request.GetCount(), 2);

        Runtime().Send(new IEventHandle(cache, peer, new TEvPipeCache::TEvForcePipeReconnect(hive)));
        Runtime().Send(new IEventHandle(cache, peer, new TEvPipeCache::TEvGetTabletNode(hive)));
        const auto connection = Runtime().template GrabEdgeEventRethrow<TEvPipeCache::TEvGetTabletNodeResult>(peer);
        UNIT_ASSERT(connection->Get()->NodeId);
        THashMap<TActorId, TActorId> routes;
        auto route = Runtime().template AddObserver<TEvMessage>([&](const auto& ev) {
            if (const auto* req = batch(ev); req && req->GetOwner() == request.GetOwner()) {
                routes[ev->Get()->Sender] = ev->GetRecipientRewrite();
            }
        });
        TBlockEvents<NKikimr::NSchemeShard::TEvPrivate::TEvPreparedTabletsResult> replay(Runtime(), [](const auto& ev) {
            return ev->Get()->Reply.ResultsSize() > 0;
        });
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        Runtime().WaitFor("recovery created the reserved batch", [&] { return !replay.empty(); });
        UNIT_ASSERT(replay.front()->Sender != originalSender);
        const auto* replayServer = routes.FindPtr(replay.front()->Sender);
        UNIT_ASSERT(replayServer && *replayServer != oldServer);
        const auto created = replay.front()->Get()->Reply;
        UNIT_ASSERT_VALUES_EQUAL(created.GetOwner(), request.GetOwner());
        UNIT_ASSERT_VALUES_EQUAL(created.ResultsSize(), 2);
        for (ui32 i = 0; i < request.GetCount(); ++i) {
            const auto& result = created.GetResults(i);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result.GetOwnerIdx(), request.GetOwnerIdx() + i);
            UNIT_ASSERT(result.GetTabletID());
        }

        auto deliverOriginal = [&] {
            bool arrived = false;
            auto observer = Runtime().template AddObserver<TEvHive::TEvCreateTablet>([&](const auto& ev) {
                if (ev->Sender == originalSender && ev->Get()->Record.SerializeAsString() == request.SerializeAsString()) {
                    arrived = true;
                }
            });
            first.Stop().Unblock();
            Runtime().WaitFor("delayed original reached Hive", [&] { return arrived; });
        };
        auto lookup = [&](ui64 index) {
            const auto edge = Runtime().AllocateEdgeActor();
            ForwardToTablet(Runtime(), TTestTxConfig::Hive, edge, new TEvHive::TEvLookupTablet(request.GetOwner(), index));
            const auto response = Runtime().template GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge)->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(response.GetOwner(), request.GetOwner());
            UNIT_ASSERT_VALUES_EQUAL(response.GetOwnerIdx(), index);
            return response;
        };
        if (!DeliverAfterForget) {
            deliverOriginal();
            for (const auto& result : created.GetResults()) {
                const auto found = lookup(result.GetOwnerIdx());
                UNIT_ASSERT_VALUES_EQUAL(found.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(found.GetTabletID(), result.GetTabletID());
            }
        }

        TestCancelExport(Runtime(), 102, "/MyRoot", id);
        replay.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::CANCELLED);
        TestForgetExport(Runtime(), 103, "/MyRoot", id);
        Env().TestWaitNotification(Runtime(), id);
        for (const auto& result : created.GetResults()) {
            UNIT_ASSERT_VALUES_EQUAL(lookup(result.GetOwnerIdx()).GetStatus(), NKikimrProto::NODATA);
        }
        if (DeliverAfterForget) {
            deliverOriginal();
            for (const auto& result : created.GetResults()) {
                const auto found = lookup(result.GetOwnerIdx());
                if (found.GetStatus() != NKikimrProto::NODATA) {
                    UNIT_ASSERT_VALUES_EQUAL_C(found.GetStatus(), NKikimrProto::OK, found.ShortDebugString());
                    UNIT_ASSERT_C(found.GetTabletID(), found.ShortDebugString());
                    UNIT_FAIL("late create restored a cancelled owner index: " << found.ShortDebugString());
                }
            }
        }
    }

    Y_UNIT_TEST(PacedCancellationFencesAnUndeliveredFirstCreate) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        TBlockEvents<TEvHive::TEvCreateTablet> creates(Runtime(), [](const auto& ev) {
            const auto& r = ev->Get()->Record;
            return r.GetIsBackup() && (r.HasCount() || r.OwnerIdxsSize());
        });
        const auto id = StartCompletionMarkerExport(true, 1);
        Runtime().WaitFor("first create waiting at Hive", [&] { return !creates.empty(); });
        const auto first = creates.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(first.GetCount(), 1);
        UNIT_ASSERT(!Env().GetHiveState()->Tablets.contains({first.GetOwner(), first.GetOwnerIdx()}));

        bool released = false;
        bool inspected = false;
        auto lookups = Runtime().AddObserver<TEvHive::TEvLookupTablet>([&](const auto& ev) {
            const auto& lookup = ev->Get()->Record;
            if (lookup.GetOwner() == first.GetOwner() && lookup.GetOwnerIdx() == first.GetOwnerIdx()) {
                UNIT_ASSERT_C(released, "cleanup inspected the missing key before the fence acknowledgement");
                inspected = true;
            }
        });
        TBlockEvents<TEvHive::TEvAdvanceBackupCreateFenceReply> acks(Runtime());
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(false);
        TestCancelExport(Runtime(), 102, "/MyRoot", id);
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        Runtime().WaitFor("cleanup fence acknowledged by Hive", [&] { return !acks.empty(); });
        const auto& ack = acks.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(ack.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(ack.GetOwner(), first.GetOwner());
        UNIT_ASSERT_VALUES_EQUAL(ack.GetOrigin(), TTestTxConfig::Hive);
        const auto& original = first.GetBackupCreateSeqNo();
        UNIT_ASSERT(std::make_pair(ack.GetSeqNo().GetGeneration(), ack.GetSeqNo().GetRound())
            > std::make_pair(original.GetGeneration(), original.GetRound()));
        released = true;
        acks.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(inspected);
        TestForgetExport(Runtime(), 103, "/MyRoot", id);
        Env().TestWaitNotification(Runtime(), id);

        bool arrived = false;
        auto observe = Runtime().AddObserver<TEvHive::TEvCreateTablet>([&](const auto& ev) {
            if (ev->Get()->Record.SerializeAsString() == first.SerializeAsString()) {
                arrived = true;
            }
        });
        creates.Stop().Unblock();
        Runtime().WaitFor("original create reached Hive after Forget", [&] { return arrived; });
        const auto edge = Runtime().AllocateEdgeActor();
        ForwardToTablet(Runtime(), TTestTxConfig::Hive, edge, new TEvHive::TEvLookupTablet(first.GetOwner(), first.GetOwnerIdx()));
        const auto found = Runtime().GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge)->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(found.GetStatus(), NKikimrProto::NODATA, found.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(found.GetOwner(), first.GetOwner());
        UNIT_ASSERT_VALUES_EQUAL(found.GetOwnerIdx(), first.GetOwnerIdx());
    }

    Y_UNIT_TEST(PacedCopyCancellationCleansCommittedBatch) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        TBlockEvents<NKikimr::NSchemeShard::TEvPrivate::TEvPreparedTabletsResult> committed(Runtime(), [](auto& ev) {
            return ev->Get()->Reply.ResultsSize() > 0;
        });
        const auto id = StartCompletionMarkerExport();
        Runtime().WaitFor("Hive created reserved tablets", [&] { return !committed.empty(); });
        const auto reply = committed.front()->Get()->Reply;
        UNIT_ASSERT_VALUES_EQUAL(reply.ResultsSize(), 2);
        TBlockEvents<TEvHive::TEvDeleteTablet> deletes(Runtime());
        TString caller = "first@builtin";
        auto identify = Runtime().AddObserver<TEvExport::TEvCancelExportRequest>([&](auto& ev) {
            ev->Get()->Record.SetUserSID(caller);
        });
        TestCancelExport(Runtime(), 102, "/MyRoot", id);
        committed.Stop().Unblock();
        Runtime().WaitFor("cleanup requested before retrying cancellation", [&] { return !deletes.empty(); });
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        caller = "retry@builtin";
        TestCancelExport(Runtime(), 103, "/MyRoot", id);
        const auto active = TestGetExport(Runtime(), id, "/MyRoot").GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(active.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
        UNIT_ASSERT_VALUES_EQUAL(active.GetCancelRequestedBy(), "first@builtin");

        deletes.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), id);
        const auto done = TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::CANCELLED).GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(done.GetCancelRequestedBy(), "first@builtin");
        for (const auto& entry : reply.GetResults()) {
            UNIT_ASSERT(!Env().GetHiveState()->Tablets.contains({reply.GetOwner(), entry.GetOwnerIdx()}));
        }
    }

    Y_UNIT_TEST_TWIN(PacedCancellationRejectsLateCopyProposal, ForgetFirst) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposal(Runtime(), [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() == 1
                && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables;
        });
        const auto id = StartCompletionMarkerExport();
        Runtime().WaitFor("export sent its copy proposal", [&] { return !proposal.empty(); });
        const auto tx = proposal.front()->Get()->Record.GetTxId();
        TestCancelExport(Runtime(), 102, "/MyRoot", id);
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::CANCELLED);
        if (ForgetFirst) {
            TestForgetExport(Runtime(), 103, "/MyRoot", id);
            Env().TestWaitNotification(Runtime(), id);
        }
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> result(Runtime(), [tx](const auto& ev) {
            return ev->Get()->Record.GetTxId() == tx;
        });
        proposal.Stop().Unblock();
        Runtime().WaitFor("delayed proposal received an answer", [&] { return !result.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(result.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusPreconditionFailed);
        result.Stop().Unblock();
        if (!ForgetFirst) {
            TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::CANCELLED);
        }
    }

    Y_UNIT_TEST(PacedCopyCancellationWaitsForAcceptedCopy) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnablePacedBackupExport(true);
        THashSet<ui64> tablets;
        auto created = Runtime().AddObserver<TEvHive::TEvCreateTabletReply>([&](const auto& ev) {
            for (const auto& result : ev->Get()->Record.GetResults()) {
                tablets.insert(result.GetTabletID());
            }
        });
        TBlockEvents<TEvDataShard::TEvProposeTransaction> snapshot(Runtime(), [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return false;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            return tx.HasReceiveSnapshot();
        });
        const auto id = StartCompletionMarkerExport();
        Runtime().WaitFor("CopyTable proposed snapshot to the destination", [&] { return !snapshot.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(tablets.size(), 2);
        TestCancelExport(Runtime(), 102, "/MyRoot", id);
        for (ui64 tablet : tablets) {
            UNIT_ASSERT(Env().GetHiveState()->TabletIdToOwner.contains(tablet));
        }
        snapshot.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), id);
        TestGetExport(Runtime(), id, "/MyRoot", Ydb::StatusIds::CANCELLED);
        TestForgetExport(Runtime(), 103, "/MyRoot", id);
        Runtime().WaitFor("Cancelled copy dropped all allocated tablets", [&] {
            return AllOf(tablets, [&](ui64 tablet) { return !Env().GetHiveState()->TabletIdToOwner.contains(tablet); });
        });
    }

    Y_UNIT_TEST(ShouldSucceedOnSingleShardTable) {
        RunS3({
            R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )");
    }

    Y_UNIT_TEST(ShouldSucceedOnMultiShardTable) {
        RunS3({
            R"(
                Name: "Table"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
                UniformPartitionsCount: 2
            )",
        }, R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )");
    }

    Y_UNIT_TEST(ShouldSucceedOnManyTables) {
        RunS3({
            R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
            R"(
                Name: "Table2"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table1"
                destination_prefix: "table1"
              }
              items {
                source_path: "/MyRoot/Table2"
                destination_prefix: "table2"
              }
            }
        )");
    }

    Y_UNIT_TEST(ShouldOmitNonStrictStorageSettings) {
        const TVector<TString> tables = {R"(
            Name: "Table"
            Columns {
              Name: "key"
              Type: "Utf8"
              DefaultFromLiteral {
                type {
                  optional_type {
                    item {
                      type_id: UTF8
                    }
                  }
                }
                value {
                  items {
                    text_value: "b"
                  }
                }
              }
            }
            Columns {
              Name: "value"
              Type: "Utf8"
              DefaultFromLiteral {
                type {
                  optional_type {
                    item {
                      type_id: UTF8
                    }
                  }
                }
                value {
                  items {
                    text_value: "a"
                  }
                }
              }
            }
            KeyColumnNames: ["key"]
            PartitionConfig {
              ColumnFamilies {
                Id: 0
                StorageConfig {
                  SysLog {
                    PreferredPoolKind: "hdd-1"
                    AllowOtherKinds: true
                  }
                  Log {
                    PreferredPoolKind: "hdd-1"
                    AllowOtherKinds: true
                  }
                  Data {
                    PreferredPoolKind: "hdd-1"
                    AllowOtherKinds: true
                  }
                }
              }
            }
        )"};

        Run(Runtime(), Env(), tables, Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));

        auto schemeIt = S3Mock().GetData().find("/scheme.pb");
        UNIT_ASSERT(schemeIt != S3Mock().GetData().end());

        TString scheme = schemeIt->second;

        UNIT_ASSERT_NO_DIFF(scheme, R"(columns {
  name: "key"
  type {
    optional_type {
      item {
        type_id: UTF8
      }
    }
  }
  from_literal {
    type {
      optional_type {
        item {
          type_id: UTF8
        }
      }
    }
    value {
      items {
        text_value: "b"
      }
    }
  }
}
columns {
  name: "value"
  type {
    optional_type {
      item {
        type_id: UTF8
      }
    }
  }
  from_literal {
    type {
      optional_type {
        item {
          type_id: UTF8
        }
      }
    }
    value {
      items {
        text_value: "a"
      }
    }
  }
}
primary_key: "key"
storage_settings {
  store_external_blobs: DISABLED
}
column_families {
  name: "default"
  compression: COMPRESSION_NONE
}
partitioning_settings {
  partitioning_by_size: DISABLED
  partitioning_by_load: DISABLED
  min_partitions_count: 1
}
)");
    }

    Y_UNIT_TEST(ShouldRejectExportOfTableWithGeneratedColumn) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableGeneratedStored(true);
        Runtime().GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);

        const TVector<TString> tables = { R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a"   Type: "Int32"  }
            Columns { Name: "b"   Type: "Int32"  }
            Columns {
              Name: "sum"
              Type: "Int32"
              DefaultFromExpression {
                ExprText: "a + b"
                Stored: true
                DependencyColumnNames: ["a", "b"]
              }
            }
            KeyColumnNames: ["key"]
        )" };

        Run(Runtime(), Env(), tables,
            Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )",
                S3Port()),
            Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST(ShouldRejectExportOfTableWithDefaultExpression) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableDefaultFromExpression(true);
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"pb(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns {
              Name: "ts"
              Type: "Timestamp"
              DefaultFromExpression {
                ExprText: "CurrentUtcTimestamp()"
                Stored: true Writable: true
              }
            }
            KeyColumnNames: ["key"]
        )pb");
        Env().TestWaitNotification(Runtime(), txId);

        TestExport(Runtime(), ++txId, "/MyRoot",
            Sprintf(R"pb(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )pb",
                S3Port()));
        const ui64 exportId = txId;
        Env().TestWaitNotification(Runtime(), exportId);
        const auto response = TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        const auto& entry = response.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(),
            "Cannot backup table with DEFAULT expression column 'ts'");

        TestForgetExport(Runtime(), ++txId, "/MyRoot", exportId);
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(ShouldPreserveIncrBackupFlag) {
        const TTablesWithAttrs tables{
            {
                R"(
                Name: "Table"
                Columns {
                  Name: "key"
                  Type: "Utf8"
                  DefaultFromLiteral {
                    type {
                      optional_type {
                        item {
                          type_id: UTF8
                        }
                      }
                    }
                    value {
                      items {
                        text_value: "b"
                      }
                    }
                  }
                }
                Columns {
                  Name: "value"
                  Type: "Utf8"
                  DefaultFromLiteral {
                    type {
                      optional_type {
                        item {
                          type_id: UTF8
                        }
                      }
                    }
                    value {
                      items {
                        text_value: "a"
                      }
                    }
                  }
                }
                KeyColumnNames: ["key"]
                )",
                {{"__incremental_backup", "{}"}},
            },
        };

        Run(Runtime(), Env(), tables, Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));

        auto schemeIt = S3Mock().GetData().find("/scheme.pb");
        UNIT_ASSERT(schemeIt != S3Mock().GetData().end());

        TString scheme = schemeIt->second;

        UNIT_ASSERT_NO_DIFF(scheme, R"(columns {
  name: "key"
  type {
    optional_type {
      item {
        type_id: UTF8
      }
    }
  }
  from_literal {
    type {
      optional_type {
        item {
          type_id: UTF8
        }
      }
    }
    value {
      items {
        text_value: "b"
      }
    }
  }
}
columns {
  name: "value"
  type {
    optional_type {
      item {
        type_id: UTF8
      }
    }
  }
  from_literal {
    type {
      optional_type {
        item {
          type_id: UTF8
        }
      }
    }
    value {
      items {
        text_value: "a"
      }
    }
  }
}
primary_key: "key"
attributes {
  key: "__incremental_backup"
  value: "{}"
}
partitioning_settings {
  partitioning_by_size: DISABLED
  partitioning_by_load: DISABLED
  min_partitions_count: 1
}
)");
    }

    Y_UNIT_TEST(CancelUponCreatingExportDirShouldSucceed) {
        CancelShouldSucceed([](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                return false;
            }

            return ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record
                .GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpMkDir;
        });
    }

    Y_UNIT_TEST(CancelUponCopyingTablesShouldSucceed) {
        CancelShouldSucceed([](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                return false;
            }

            return ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record
                .GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables;
        });
    }

    Y_UNIT_TEST(CancelUponTransferringSingleShardTableShouldSucceed) {
        CancelUponTransferringShouldSucceed({
            R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )");
    }

    Y_UNIT_TEST(CancelUponTransferringMultiShardTableShouldSucceed) {
        CancelUponTransferringShouldSucceed({
            R"(
                Name: "Table"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
                UniformPartitionsCount: 2
            )",
        }, R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )");
    }

    Y_UNIT_TEST(CancelUponTransferringSingleTableShouldSucceed) {
        // same as CancelUponTransferringSingleShardTableShouldSucceed
    }

    Y_UNIT_TEST(CancelUponTransferringManyTablesShouldSucceed) {
        CancelUponTransferringShouldSucceed({
            R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
            R"(
                Name: "Table2"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table1"
                destination_prefix: "table1"
              }
              items {
                source_path: "/MyRoot/Table2"
                destination_prefix: "table2"
              }
            }
        )");
    }

    Y_UNIT_TEST(DropSourceTableBeforeTransferring) {
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);

        bool dropNotification = false;
        THolder<IEventHandle> delayed;
        auto prevObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TEvSchemeShard::EvModifySchemeTransaction:
                break;
            case TEvSchemeShard::EvNotifyTxCompletionResult:
                if (dropNotification) {
                    delayed.Reset(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            default:
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            const auto* msg = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>();
            if (msg->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables) {
                dropNotification = true;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        const ui64 exportId = txId;

        if (!delayed) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) -> bool {
                return bool(delayed);
            });
            Runtime().DispatchEvents(opts);
        }

        Runtime().SetObserverFunc(prevObserver);

        TestDropTable(Runtime(), ++txId, "/MyRoot", "Table");
        Env().TestWaitNotification(Runtime(), txId);

        Runtime().Send(delayed.Release(), 0, true);
        Env().TestWaitNotification(Runtime(), exportId);

        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);

        TestForgetExport(Runtime(), ++txId, "/MyRoot", exportId);
        Env().TestWaitNotification(Runtime(), exportId);

        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(DropCopiesBeforeTransferring1) {
        DropCopiesBeforeTransferring(1);
    }

    Y_UNIT_TEST(DropCopiesBeforeTransferring2) {
        DropCopiesBeforeTransferring(2);
    }

    Y_UNIT_TEST(RebootDuringCompletion) {
        RebootDuringFinish(false, Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(RebootDuringAbortion) {
        RebootDuringFinish(true, Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST(ShouldExcludeBackupTableFromStats) {
        EnvOptions().DisableStatsBatching(true);
        Env(); // Init test env
        ui64 txId = 100;

        THashSet<ui64> statsCollected;
        Runtime().GetAppData().FeatureFlags.SetEnableExportAutoDropping(true);
        Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::EvPeriodicTableStats) {
                statsCollected.insert(ev->Get<TEvDataShard::TEvPeriodicTableStats>()->Record.GetDatashardId());
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto waitForStats = [&](ui32 count) {
            statsCollected.clear();

            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&](IEventHandle&) -> bool {
                return statsCollected.size() == count;
            });
            Runtime().DispatchEvents(opts);

            return DescribePath(Runtime(), "/MyRoot")
                .GetPathDescription()
                .GetDomainDescription()
                .GetDiskSpaceUsage();
        };

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        for (int i = 1; i < 500; ++i) {
            UpdateRow(Runtime(), "Table", i, "value");
        }

        // trigger memtable's compaction
        TestCopyTable(Runtime(), ++txId, "/MyRoot", "CopyTable", "/MyRoot/Table");
        Env().TestWaitNotification(Runtime(), txId);
        TestDropTable(Runtime(), ++txId, "/MyRoot", "Table");
        Env().TestWaitNotification(Runtime(), txId);

        const auto expected = waitForStats(1);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/CopyTable"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        const ui64 exportId = txId;
        ::NKikimrSubDomains::TDiskSpaceUsage afterExport;

        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (auto* p = event->CastAsLocal<TEvSchemeShard::TEvModifySchemeTransaction>()) {
                auto& record = p->Record;
                if (record.TransactionSize() >= 1 &&
                    record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropTable) {
                    afterExport = waitForStats(2);
                }
            }
            return prevObserverFunc(event);
        });

        Env().TestWaitNotification(Runtime(), exportId);

        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        UNIT_ASSERT_STRINGS_EQUAL(expected.DebugString(), afterExport.DebugString());

        TestForgetExport(Runtime(), ++txId, "/MyRoot", exportId);
        Env().TestWaitNotification(Runtime(), exportId);

        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        const auto afterForget = waitForStats(1);
        UNIT_ASSERT_STRINGS_EQUAL(expected.DebugString(), afterForget.DebugString());
    }

    Y_UNIT_TEST(CheckItemProgress) {
        Env(); // Init test env
        ui64 txId = 100;
        Runtime().GetAppData().FeatureFlags.SetEnableExportAutoDropping(true);
        TBlockEvents<NKikimr::NWrappers::NExternalStorage::TEvPutObjectRequest> blockPartition01(Runtime(), [](auto&& ev) {
            return ev->Get()->Request.GetKey() == "/data_01.csv";
        });

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 10 } }}}
        )");
        Env().TestWaitNotification(Runtime(), txId);

        WriteRow(Runtime(), ++txId, "/MyRoot/Table", 0, 1, "v1");
        Env().TestWaitNotification(Runtime(), txId);
        WriteRow(Runtime(), ++txId, "/MyRoot/Table", 1, 100, "v100");
        Env().TestWaitNotification(Runtime(), txId);

        bool partition00Completed = false;
        auto observer = Runtime().AddObserver<TEvDataShard::TEvSchemaChanged>([&](auto& ev) {
            // Only the backup reports an OpResult; partition 01 is still blocked.
            if (ev->Get()->Record.HasOpResult()) {
                partition00Completed = true;
            }
        });

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));

        Runtime().WaitFor("put object request from 01 partition", [&]{ return blockPartition01.size() >= 1; });

        // S3 uses real I/O, so wait for its completion before polling in simulated time.
        Runtime().WaitFor("backup completion from partition 00", [&] { return partition00Completed; });

        bool found = false;
        for (int attempt = 0; attempt < 100 && !found; ++attempt) {
            Runtime().SimulateSleep(TDuration::MilliSeconds(100));
            const auto desc = TestGetExport(Runtime(), txId, "/MyRoot");
            const auto& item = desc.GetResponse().GetEntry().GetItemsProgress(0);
            if (item.parts_completed() > 0) {
                found = true;
                UNIT_ASSERT_VALUES_EQUAL(item.parts_total(), 2);
                UNIT_ASSERT_VALUES_EQUAL(item.parts_completed(), 1);
                UNIT_ASSERT(item.has_start_time());
            }
        }
        UNIT_ASSERT_C(found, "partition 00 export didn't complete in time");

        CheckNoSuchS3Files({"/data_complete.json", "/export_complete.json"});

        blockPartition01.Stop();
        blockPartition01.Unblock();

        Env().TestWaitNotification(Runtime(), txId);

        const auto desc = TestGetExport(Runtime(), txId, "/MyRoot");
        const auto entry = desc.GetResponse().GetEntry();

        UNIT_ASSERT_VALUES_EQUAL(entry.ItemsProgressSize(), 1);
    }

    Y_UNIT_TEST(ShouldRestartOnScanErrors) {
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        UpdateRow(Runtime(), "Table", 1, "valueA");

        THolder<IEventHandle> injectResult;
        auto prevObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSharedCache::EvResult) {
                const auto* msg = ev->Get<NSharedCache::TEvResult>();
                UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);

                auto result = MakeHolder<NSharedCache::TEvResult>(msg->PageCollection, NKikimrProto::ERROR, msg->Cookie);
                std::move(msg->Pages.begin(), msg->Pages.end(), std::back_inserter(result->Pages));

                injectResult = MakeHolder<IEventHandle>(ev->Recipient, ev->Sender, result.Release(), ev->Flags, ev->Cookie);
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));

        if (!injectResult) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&injectResult](IEventHandle&) -> bool {
                return bool(injectResult);
            });
            Runtime().DispatchEvents(opts);
        }

        Runtime().SetObserverFunc(prevObserver);
        Runtime().Send(injectResult.Release(), 0, true);

        Env().TestWaitNotification(Runtime(), txId);
        TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ShouldSucceedOnConcurrentTxs) {
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        THolder<IEventHandle> copyTables;
        auto origObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvModifySchemeTransaction) {
                const auto& record = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record;
                if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables) {
                    copyTables.Reset(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        const auto exportId = ++txId;
        TestExport(Runtime(), exportId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));

        if (!copyTables) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&copyTables](IEventHandle&) -> bool {
                return bool(copyTables);
            });
            Runtime().DispatchEvents(opts);
        }

        THolder<IEventHandle> proposeTxResult;
        Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::EvProposeTransactionResult) {
                proposeTxResult.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestAlterTable(Runtime(), ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "extra"  Type: "Utf8"}
        )");

        if (!proposeTxResult) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&proposeTxResult](IEventHandle&) -> bool {
                return bool(proposeTxResult);
            });
            Runtime().DispatchEvents(opts);
        }

        Runtime().SetObserverFunc(origObserver);
        Runtime().Send(copyTables.Release(), 0, true);
        Runtime().Send(proposeTxResult.Release(), 0, true);
        Env().TestWaitNotification(Runtime(), txId);

        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ShouldSucceedOnConcurrentExport) {
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TVector<THolder<IEventHandle>> copyTables;
        auto origObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvModifySchemeTransaction) {
                const auto& record = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record;
                if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables) {
                    copyTables.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        auto waitCopyTables = [this, &copyTables](ui32 size) {
            if (copyTables.size() != size) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&copyTables, size](IEventHandle&) -> bool {
                    return copyTables.size() == size;
                });
                Runtime().DispatchEvents(opts);
            }
        };

        TVector<ui64> exportIds;
        for (ui32 i = 1; i <= 3; ++i) {
            exportIds.push_back(++txId);
            TestExport(Runtime(), exportIds[i - 1], "/MyRoot", Sprintf(R"(
                ExportToS3Settings {
                  endpoint: "localhost:%d"
                  scheme: HTTP
                  items {
                    source_path: "/MyRoot/Table"
                    destination_prefix: "Table%u"
                  }
                }
            )", S3Port(), i));
            waitCopyTables(i);
        }

        Runtime().SetObserverFunc(origObserver);
        for (auto& ev : copyTables) {
            Runtime().Send(ev.Release(), 0, true);
        }

        for (ui64 exportId : exportIds) {
            Env().TestWaitNotification(Runtime(), exportId);
            TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        }
    }

    Y_UNIT_TEST(ShouldRetryCopyTablesProposeAfterConcurrentResolved) {
        Env();
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        ui64 copyTablesTxIdA = 0;
        ui64 copyTablesTxIdB = 0;
        TVector<THolder<IEventHandle>> heldSchemaChanged;
        THolder<IEventHandle> heldBMultipleMods;

        auto origObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TEvSchemeShard::EvModifySchemeTransaction: {
                const auto& record = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record;
                if (record.TransactionSize() > 0
                    && record.GetTransaction(0).GetOperationType()
                        == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables)
                {
                    if (copyTablesTxIdA == 0) {
                        copyTablesTxIdA = record.GetTxId();
                    } else if (copyTablesTxIdB == 0 && record.GetTxId() != copyTablesTxIdA) {
                        copyTablesTxIdB = record.GetTxId();
                    }
                }
                break;
            }
            case TEvDataShard::EvSchemaChanged: {
                const auto& record = ev->Get<TEvDataShard::TEvSchemaChanged>()->Record;
                if (copyTablesTxIdA != 0 && record.GetTxId() == copyTablesTxIdA) {
                    heldSchemaChanged.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
                break;
            }
            case TEvSchemeShard::EvModifySchemeTransactionResult: {
                const auto& record = ev->Get<TEvSchemeShard::TEvModifySchemeTransactionResult>()->Record;
                if (copyTablesTxIdB != 0 && record.GetTxId() == copyTablesTxIdB
                    && record.GetStatus() == NKikimrScheme::StatusMultipleModifications
                    && !heldBMultipleMods)
                {
                    heldBMultipleMods.Reset(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
                break;
            }
            default:
                break;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        const auto exportA = ++txId;
        TestExport(Runtime(), exportA, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: "A"
              }
            }
        )", S3Port()));

        Runtime().WaitFor("A's SchemaChanged held",
            [&] { return !heldSchemaChanged.empty(); });

        const auto exportB = ++txId;
        TestExport(Runtime(), exportB, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: "B"
              }
            }
        )", S3Port()));

        Runtime().WaitFor("B's MultipleMods response held",
            [&] { return bool(heldBMultipleMods); });

        Runtime().SetObserverFunc(origObserver);

        for (auto& ev : heldSchemaChanged) {
            Runtime().Send(ev.Release(), 0, true);
        }
        heldSchemaChanged.clear();
        Env().TestWaitNotification(Runtime(), exportA);
        TestGetExport(Runtime(), exportA, "/MyRoot", Ydb::StatusIds::SUCCESS);

        Runtime().Send(heldBMultipleMods.Release(), 0, true);

        Env().TestWaitNotification(Runtime(), exportB);
        TestGetExport(Runtime(), exportB, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ShouldSucceedOnConcurrentImport) {
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        // prepare backup data
        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: "Backup1"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);
        TestGetExport(Runtime(), txId, "/MyRoot");

        TVector<THolder<IEventHandle>> delayed;
        auto origObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvModifySchemeTransaction) {
                const auto& record = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record;
                const auto opType = record.GetTransaction(0).GetOperationType();
                switch (opType) {
                case NKikimrSchemeOp::ESchemeOpRestore:
                case NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables:
                    delayed.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                default:
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto waitForDelayed = [this, &delayed](ui32 size) {
            if (delayed.size() != size) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&delayed, size](IEventHandle&) -> bool {
                    return delayed.size() == size;
                });
                Runtime().DispatchEvents(opts);
            }
        };

        const auto importId = ++txId;
        TestImport(Runtime(), importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Backup1"
                destination_path: "/MyRoot/Restored"
              }
            }
        )", S3Port()));
        // wait for restore op
        waitForDelayed(1);

        const auto exportId = ++txId;
        TestExport(Runtime(), exportId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Restored"
                destination_prefix: "Backup2"
              }
            }
        )", S3Port()));
        // wait for copy table op
        waitForDelayed(2);

        Runtime().SetObserverFunc(origObserver);
        for (auto& ev : delayed) {
            Runtime().Send(ev.Release(), 0, true);
        }

        Env().TestWaitNotification(Runtime(), importId);
        TestGetImport(Runtime(), importId, "/MyRoot");
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot");
    }

    Y_UNIT_TEST(ExportImportStandaloneColumnTableWithLocalBloomIndexes_EnableLocalIndexAsSchemeObject_false) {
        ExportImportStandaloneColumnTableWithLocalBloomIndexes(false);
    }

    Y_UNIT_TEST(ExportImportStandaloneColumnTableWithLocalBloomIndexes_EnableLocalIndexAsSchemeObject_true) {
        ExportImportStandaloneColumnTableWithLocalBloomIndexes(true);
    }

    Y_UNIT_TEST(ExportImportStandaloneColumnTableWithLocalMinMaxIndexes) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        Runtime().GetAppData().FeatureFlags.SetEnableLocalMinMaxIndex(true);

        ui64 txId = 100;

        TestCreateColumnTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "OlapMinMaxTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "resource_id" Type: "Utf8" }
                Columns { Name: "uid" Type: "Utf8" NotNull: true }
                KeyColumnNames: "timestamp"
                KeyColumnNames: "uid"
                Indexes {
                    Id: 1
                    Name: "idx_minmax"
                    ClassName: "MIN_MAX"
                    MinMaxIndex {
                        ColumnId: 2
                    }
                }
            }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        auto assertMinMaxIndexes = [this](const TString& path) {
            const auto d = DescribePrivatePath(Runtime(), path, true, true);
            UNIT_ASSERT_C(d.GetPathDescription().HasColumnTableDescription(), "expected column table at " << path);
            const auto& schema = d.GetPathDescription().GetColumnTableDescription().GetSchema();
            THashSet<TString> found;
            for (const auto& ix : schema.GetIndexes()) {
                found.insert(ix.GetName());
            }
            UNIT_ASSERT_C(found.contains("idx_minmax"), "missing idx_minmax on " << path);
        };

        assertMinMaxIndexes("/MyRoot/OlapMinMaxTable");

        const ui64 exportTxId = ++txId;
        TestExport(Runtime(), exportTxId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/OlapMinMaxTable"
                destination_prefix: "OlapMinMaxExport"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), exportTxId);
        TestGetExport(Runtime(), exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const ui64 importId = ++txId;
        TestImport(Runtime(), importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "OlapMinMaxExport"
                destination_path: "/MyRoot/OlapMinMaxImported"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), importId);
        TestGetImport(Runtime(), importId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        assertMinMaxIndexes("/MyRoot/OlapMinMaxImported");

        TestForgetExport(Runtime(), ++txId, "/MyRoot", exportTxId);
        Env().TestWaitNotification(Runtime(), exportTxId);
    }

    Y_UNIT_TEST(ShouldCheckQuotasExportsLimited) {
        ShouldCheckQuotas(TSchemeLimits{.MaxExports = 0}, Ydb::StatusIds::PRECONDITION_FAILED);
    }

    Y_UNIT_TEST(ShouldCheckQuotasChildrenLimited) {
        ShouldCheckQuotas(TSchemeLimits{.MaxChildrenInDir = 2}, Ydb::StatusIds::CANCELLED);
    }

    enum class EListObjectsFailure {
        None,
        Once,
        Always,
        AccessDenied,
    };

    void CheckMultipartUploadConfirmation(TTestBasicRuntime& runtime, TTestEnv& env, TS3Mock& s3Mock, ui16 s3Port,
            EListObjectsFailure listFailure) {
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UpdateRow(runtime, "Table", 1, "valueA");
        UpdateRow(runtime, "Table", 2, "valueB");
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_DEBUG);

        THolder<IEventHandle> injectResult;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvDataShard::EvProposeTransaction: {
                    auto& record = ev->Get<TEvDataShard::TEvProposeTransaction>()->Record;
                    if (record.GetTxKind() != NKikimrTxDataShard::ETransactionKind::TX_KIND_SCHEME) {
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }

                    NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
                    UNIT_ASSERT(schemeTx.ParseFromString(record.GetTxBody()));

                    if (schemeTx.HasBackup()) {
                        schemeTx.MutableBackup()->MutableScanSettings()->SetRowsBatchSize(1);
                        schemeTx.MutableBackup()->MutableS3Settings()->MutableLimits()->SetMinWriteBatchSize(1);
                        record.SetTxBody(schemeTx.SerializeAsString());
                    }

                    return TTestActorRuntime::EEventAction::PROCESS;
                }

                case NWrappers::NExternalStorage::EvCompleteMultipartUploadResponse: {
                    auto response = MakeHolder<NWrappers::NExternalStorage::TEvCompleteMultipartUploadResponse>(
                        std::nullopt,
                        Aws::Utils::Outcome<Aws::S3::Model::CompleteMultipartUploadResult, Aws::S3::S3Error>(
                            Aws::Client::AWSError<Aws::S3::S3Errors>(Aws::S3::S3Errors::SLOW_DOWN, true)
                        )
                    );
                    injectResult = MakeHolder<IEventHandle>(ev->Recipient, ev->Sender, response.Release(), ev->Flags, ev->Cookie);
                    return TTestActorRuntime::EEventAction::DROP;
                }

                default: {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
            }
        });

        const auto exportId = ++txId;
        TestExport(runtime, txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              number_of_retries: 2
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", s3Port));

        if (!injectResult) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&injectResult](IEventHandle&) -> bool {
                return bool(injectResult);
            });
            runtime.DispatchEvents(opts);
        }

        ui32 noSuchUploads = 0;
        ui32 listRequests = 0;
        ui32 listResponses = 0;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            using namespace NWrappers::NExternalStorage;
            switch (ev->GetTypeRewrite()) {
                case EvCompleteMultipartUploadResponse: {
                    const auto& result = ev->Get<TEvCompleteMultipartUploadResponse>()->Result;
                    if (!result.IsSuccess() && result.GetError().GetErrorType() == Aws::S3::S3Errors::NO_SUCH_UPLOAD) {
                        ++noSuchUploads;
                    }
                    break;
                }
                case EvListObjectsRequest: {
                    ++listRequests;
                    UNIT_ASSERT_VALUES_EQUAL(noSuchUploads, listRequests);
                    const auto& request = ev->Get<TEvListObjectsRequest>()->Request;
                    UNIT_ASSERT_VALUES_EQUAL(request.GetPrefix(), "data_00.csv");
                    UNIT_ASSERT_VALUES_EQUAL(request.GetMaxKeys(), 1);
                    UNIT_ASSERT(request.GetMarker().empty());
                    break;
                }
                case EvListObjectsResponse: {
                    ++listResponses;
                    auto& result = ev->Get<TEvListObjectsResponse>()->Result;
                    UNIT_ASSERT(result.IsSuccess());
                    if (listFailure == EListObjectsFailure::Always
                        || listFailure == EListObjectsFailure::AccessDenied
                        || (listFailure == EListObjectsFailure::Once && listResponses == 1)) {
                        const bool retryable = listFailure != EListObjectsFailure::AccessDenied;
                        Aws::Client::AWSError<Aws::S3::S3Errors> error(
                            retryable ? Aws::S3::S3Errors::SLOW_DOWN : Aws::S3::S3Errors::ACCESS_DENIED,
                            retryable ? "SlowDown" : "AccessDenied", "Injected ListObjects failure", retryable);
                        error.SetResponseCode(retryable
                            ? Aws::Http::HttpResponseCode::SERVICE_UNAVAILABLE
                            : Aws::Http::HttpResponseCode::FORBIDDEN);
                        result = Aws::S3::Model::ListObjectsOutcome(std::move(error));
                    }
                    break;
                }
            }
            return prevObserver(ev);
        });
        runtime.Send(injectResult.Release(), 0, true);

        env.TestWaitNotification(runtime, exportId);
        runtime.SetObserverFunc(prevObserver);

        const bool success = listFailure == EListObjectsFailure::None || listFailure == EListObjectsFailure::Once;
        const auto desc = TestGetExport(runtime, exportId, "/MyRoot",
            success ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::CANCELLED);
        if (!success) {
            const auto& entry = desc.GetResponse().GetEntry();
            UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
            UNIT_ASSERT_C(TString(entry.GetIssues(0).message()).Contains("Injected ListObjects failure"), entry.DebugString());
        }

        const ui32 expectedRequests = listFailure == EListObjectsFailure::Once || listFailure == EListObjectsFailure::Always ? 2 : 1;
        UNIT_ASSERT_VALUES_EQUAL(listRequests, expectedRequests);
        UNIT_ASSERT_VALUES_EQUAL(listResponses, expectedRequests);
        UNIT_ASSERT_VALUES_EQUAL(noSuchUploads, expectedRequests);

        const auto* data = s3Mock.GetData().FindPtr("/data_00.csv");
        UNIT_ASSERT(data);
        UNIT_ASSERT_VALUES_EQUAL(*data, "1,\"valueA\"\n2,\"valueB\"\n");
    }

    Y_UNIT_TEST(ShouldRetryAtFinalStage) {
        CheckMultipartUploadConfirmation(Runtime(), Env(), S3Mock(), S3Port(), EListObjectsFailure::None);
    }

    Y_UNIT_TEST(ShouldRetryMultipartUploadConfirmation) {
        CheckMultipartUploadConfirmation(Runtime(), Env(), S3Mock(), S3Port(), EListObjectsFailure::Once);
    }

    Y_UNIT_TEST(ShouldFailMultipartUploadConfirmationAfterRetries) {
        CheckMultipartUploadConfirmation(Runtime(), Env(), S3Mock(), S3Port(), EListObjectsFailure::Always);
    }

    Y_UNIT_TEST(ShouldFailMultipartUploadConfirmationOnAccessDenied) {
        CheckMultipartUploadConfirmation(Runtime(), Env(), S3Mock(), S3Port(), EListObjectsFailure::AccessDenied);
    }

    Y_UNIT_TEST(ShouldPersistReplacedMultipartUploadParts) {
        Env(); // Init test env
        TestCreateTable(Runtime(), 100, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), 100);

        const auto shards = GetTableShards(Runtime(), TTestTxConfig::SchemeShard, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
        const ui64 shardId = shards.front();
        const ui64 uploadTxId = 101;
        TString uploadId = "multipart-upload";
        const auto sender = Runtime().AllocateEdgeActor();

        auto request = [&](IEventBase* event) {
            Runtime().SendToPipe(shardId, sender, event, 0, GetPipeConfigWithRetries());
            auto response = Runtime().GrabEdgeEventRethrow<TEvDataShard::TEvS3Upload>(sender);
            UNIT_ASSERT(response->Get()->Upload);
            return *response->Get()->Upload;
        };

        using EStatus = NDataShard::TS3Upload::EStatus;
        auto checkUpload = [&](const NDataShard::TS3Upload& upload, EStatus status, const TVector<TString>& parts) {
            UNIT_ASSERT_VALUES_EQUAL(upload.Id, uploadId);
            UNIT_ASSERT_VALUES_EQUAL(upload.Status, status);
            UNIT_ASSERT(!upload.Error);
            UNIT_ASSERT_VALUES_EQUAL(upload.Parts.size(), parts.size());
            for (size_t i = 0; i < parts.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(upload.Parts[i], parts[i]);
            }
        };

        request(new TEvDataShard::TEvStoreS3UploadId(sender, uploadTxId, uploadId));

        auto replaceParts = [&](EStatus status, TVector<TString> parts, bool reboot = true) {
            const auto upload = request(new TEvDataShard::TEvChangeS3UploadStatus(
                sender, uploadTxId, status, TVector<TString>(parts)));
            checkUpload(upload, status, parts);

            if (reboot) {
                RebootTablet(Runtime(), shardId, Runtime().AllocateEdgeActor());
                checkUpload(request(new TEvDataShard::TEvGetS3Upload(sender, uploadTxId)), status, parts);
            }
        };

        replaceParts(EStatus::Complete, {"old-1", "old-2", "old-3"});
        // Replacing a completed upload must remove the old tail from persistent storage.
        replaceParts(EStatus::Complete, {"new-1", "new-2"});
        // InvalidPart recovery clears the parts before uploading them again.
        replaceParts(EStatus::UploadParts, {});
        replaceParts(EStatus::Complete, {"old-1", "old-2", "old-3"});
        replaceParts(EStatus::UploadParts, {}, false);
        replaceParts(EStatus::Complete, {"retry-1"});

        request(new TEvDataShard::TEvChangeS3UploadStatus(sender, uploadTxId, EStatus::Abort, "old-error"));
        uploadId = "replacement-upload";
        checkUpload(request(new TEvDataShard::TEvStoreS3UploadId(sender, uploadTxId, uploadId)), EStatus::UploadParts, {});
        RebootTablet(Runtime(), shardId, Runtime().AllocateEdgeActor());
        checkUpload(request(new TEvDataShard::TEvGetS3Upload(sender, uploadTxId)), EStatus::UploadParts, {});
    }

    enum class EMultipartRestartReboot {
        None,
        RestartIntent,
        FreshIdStored,
    };

    void CheckRestartUploadOnInvalidPart(TTestBasicRuntime& runtime, TTestEnv& env, TS3Mock& s3Mock, ui16 s3Port,
            EMultipartRestartReboot rebootPoint, bool failAbort = false) {
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UpdateRow(runtime, "Table", 1, "valueA");
        UpdateRow(runtime, "Table", 2, "valueB");
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_DEBUG);

        // An earlier scan may have uploaded more parts. Reusing that session leaves its tail
        // on the server even after a shorter scan overwrites all the parts it needs.
        THolder<IEventHandle> delayedComplete;
        TString firstUploadId;
        TString completedUploadId;
        bool rejectedStaleTail = false;
        ui64 backupTxId = 0;
        ui64 shardId = 0;
        THolder<IEventHandle> delayedRestartState;
        TString persistedUploadId;
        bool rebooted = false;
        bool checkedReloadedState = false;
        bool rejectedAbort = false;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvDataShard::EvProposeTransaction: {
                    auto& record = ev->Get<TEvDataShard::TEvProposeTransaction>()->Record;
                    if (record.GetTxKind() != NKikimrTxDataShard::ETransactionKind::TX_KIND_SCHEME) {
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }

                    NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
                    UNIT_ASSERT(schemeTx.ParseFromString(record.GetTxBody()));

                    if (schemeTx.HasBackup()) {
                        backupTxId = record.GetTxId();
                        schemeTx.MutableBackup()->MutableScanSettings()->SetRowsBatchSize(1);
                        schemeTx.MutableBackup()->MutableS3Settings()->MutableLimits()->SetMinWriteBatchSize(1);
                        record.SetTxBody(schemeTx.SerializeAsString());
                    }

                    return TTestActorRuntime::EEventAction::PROCESS;
                }

                case TEvDataShard::EvProposeTransactionResult: {
                    const auto& record = ev->Get<TEvDataShard::TEvProposeTransactionResult>()->Record;
                    if (record.GetTxId() == backupTxId) {
                        shardId = record.GetOrigin();
                    }
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

                case TEvDataShard::EvS3Upload: {
                    const auto& upload = ev->Get<TEvDataShard::TEvS3Upload>()->Upload;
                    if (!upload || !rejectedStaleTail) {
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }

                    if (rebooted && !checkedReloadedState) {
                        UNIT_ASSERT_VALUES_EQUAL(upload->Id, persistedUploadId);
                        UNIT_ASSERT_VALUES_EQUAL(upload->Status, NDataShard::TS3Upload::EStatus::UploadParts);
                        UNIT_ASSERT(upload->Parts.empty());
                        UNIT_ASSERT(!upload->Error);
                        checkedReloadedState = true;
                    }

                    const bool atRebootPoint = rebootPoint == EMultipartRestartReboot::RestartIntent
                        ? upload->Id == firstUploadId
                        : rebootPoint == EMultipartRestartReboot::FreshIdStored && upload->Id != firstUploadId;
                    if (!rebooted && atRebootPoint && upload->Status == NDataShard::TS3Upload::EStatus::UploadParts) {
                        UNIT_ASSERT(upload->Parts.empty());
                        persistedUploadId = upload->Id;
                        delayedRestartState.Reset(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

                case NWrappers::NExternalStorage::EvCompleteMultipartUploadRequest: {
                    const auto& request = ev->Get<NWrappers::NExternalStorage::TEvCompleteMultipartUploadRequest>()->GetRequest();
                    completedUploadId = request.GetUploadId().c_str();
                    if (firstUploadId.empty()) {
                        firstUploadId = completedUploadId;
                        delayedComplete.Reset(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

                case NWrappers::NExternalStorage::EvCompleteMultipartUploadResponse: {
                    const auto& result = ev->Get<NWrappers::NExternalStorage::TEvCompleteMultipartUploadResponse>()->Result;
                    if (!result.IsSuccess() && result.GetError().GetExceptionName() == "InvalidPart") {
                        rejectedStaleTail = true;
                    }
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

                case NWrappers::NExternalStorage::EvAbortMultipartUploadRequest: {
                    if (!failAbort) {
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }

                    Aws::Client::AWSError<Aws::S3::S3Errors> error(Aws::S3::S3Errors::ACCESS_DENIED, false);
                    error.SetResponseCode(Aws::Http::HttpResponseCode::FORBIDDEN);
                    auto response = MakeHolder<NWrappers::NExternalStorage::TEvAbortMultipartUploadResponse>(
                        std::nullopt,
                        Aws::Utils::Outcome<Aws::S3::Model::AbortMultipartUploadResult, Aws::S3::S3Error>(std::move(error)));
                    runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.Release()), 0, true);
                    rejectedAbort = true;
                    return TTestActorRuntime::EEventAction::DROP;
                }

                default: {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
            }
        });

        const auto exportId = ++txId;
        TestExport(runtime, exportId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              number_of_retries: 1
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", s3Port));

        if (!delayedComplete) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayedComplete](IEventHandle&) -> bool {
                return bool(delayedComplete);
            });
            runtime.DispatchEvents(opts);
        }

        // Add the stale tail to the actual mock upload before letting completion reach S3.
        const auto& complete = delayedComplete->Get<NWrappers::NExternalStorage::TEvCompleteMultipartUploadRequest>()->GetRequest();
        auto stalePart = Aws::S3::Model::UploadPartRequest()
            .WithKey(complete.GetKey())
            .WithUploadId(complete.GetUploadId())
            .WithPartNumber(complete.GetMultipartUpload().GetParts().size() + 1);
        const auto sender = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(delayedComplete->Recipient, sender,
            new NWrappers::NExternalStorage::TEvUploadPartRequest(stalePart, "stale-tail")), 0, true);
        auto response = runtime.GrabEdgeEventRethrow<NWrappers::NExternalStorage::TEvUploadPartResponse>(sender);
        UNIT_ASSERT_C(response->Get()->Result.IsSuccess(), response->Get()->Result);
        runtime.Send(delayedComplete.Release(), 0, true);

        if (rebootPoint != EMultipartRestartReboot::None) {
            runtime.WaitFor("multipart restart state persisted", [&] { return bool(delayedRestartState); });
            UNIT_ASSERT(shardId);
            rebooted = true;
            delayedRestartState.Reset();
            RebootTablet(runtime, shardId, runtime.AllocateEdgeActor());
        }

        env.TestWaitNotification(runtime, exportId);
        runtime.SetObserverFunc(prevObserver);
        UNIT_ASSERT(rejectedStaleTail);
        UNIT_ASSERT_VALUES_EQUAL(rejectedAbort, failAbort);
        UNIT_ASSERT(rebootPoint == EMultipartRestartReboot::None || checkedReloadedState);
        UNIT_ASSERT_VALUES_UNEQUAL(completedUploadId, firstUploadId);
        TestGetExport(runtime, exportId, "/MyRoot");

        const auto* data = s3Mock.GetData().FindPtr("/data_00.csv");
        UNIT_ASSERT(data);
        UNIT_ASSERT_VALUES_EQUAL(*data, "1,\"valueA\"\n2,\"valueB\"\n");
    }

    Y_UNIT_TEST(ShouldRestartUploadOnInvalidPart) {
        CheckRestartUploadOnInvalidPart(Runtime(), Env(), S3Mock(), S3Port(), EMultipartRestartReboot::None);
    }

    Y_UNIT_TEST(ShouldRestartUploadOnInvalidPartAfterRestartIntentReboot) {
        CheckRestartUploadOnInvalidPart(Runtime(), Env(), S3Mock(), S3Port(), EMultipartRestartReboot::RestartIntent);
    }

    Y_UNIT_TEST(ShouldRestartUploadOnInvalidPartAfterFreshIdReboot) {
        CheckRestartUploadOnInvalidPart(Runtime(), Env(), S3Mock(), S3Port(), EMultipartRestartReboot::FreshIdStored);
    }

    Y_UNIT_TEST(ShouldRestartUploadOnInvalidPartWhenAbortFails) {
        CheckRestartUploadOnInvalidPart(Runtime(), Env(), S3Mock(), S3Port(), EMultipartRestartReboot::None, true);
    }

    void CheckMissingMultipartUpload(TTestBasicRuntime& runtime, TTestEnv& env, TS3Mock& s3Mock, ui16 s3Port,
            bool returnSimilarKey) {
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UpdateRow(runtime, "Table", 1, "valueA");
        UpdateRow(runtime, "Table", 2, "valueB");

        THolder<IEventHandle> injectResult;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvDataShard::EvProposeTransaction: {
                    auto& record = ev->Get<TEvDataShard::TEvProposeTransaction>()->Record;
                    if (record.GetTxKind() != NKikimrTxDataShard::ETransactionKind::TX_KIND_SCHEME) {
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }

                    NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
                    UNIT_ASSERT(schemeTx.ParseFromString(record.GetTxBody()));

                    // Force a multipart upload so that CompleteMultipartUpload is reached.
                    if (schemeTx.HasBackup()) {
                        schemeTx.MutableBackup()->MutableScanSettings()->SetRowsBatchSize(1);
                        schemeTx.MutableBackup()->MutableS3Settings()->MutableLimits()->SetMinWriteBatchSize(1);
                        record.SetTxBody(schemeTx.SerializeAsString());
                    }

                    return TTestActorRuntime::EEventAction::PROCESS;
                }

                case NWrappers::NExternalStorage::EvCompleteMultipartUploadRequest: {
                    // S3 no longer knows about this multipart upload (session expired, aborted by
                    // a lifecycle policy, or lost across a restart). Drop the request so it never
                    // reaches the server: CompleteMultipartUpload is what assembles the object, so
                    // nothing is materialised - exactly what happens in production.
                    Aws::Client::AWSError<Aws::S3::S3Errors> error(
                        Aws::S3::S3Errors::NO_SUCH_UPLOAD,
                        "NoSuchUpload",
                        "The specified upload does not exist. The upload ID may be invalid,"
                        " or the upload may have been aborted or completed.",
                        false /* isRetryable */);
                    // The 4-arg ctor leaves m_responseCode at REQUEST_NOT_MADE, which
                    // NWrappers::ShouldRetry treats as retryable - set the real code explicitly.
                    error.SetResponseCode(Aws::Http::HttpResponseCode::NOT_FOUND);

                    auto response = MakeHolder<NWrappers::NExternalStorage::TEvCompleteMultipartUploadResponse>(
                        std::nullopt,
                        Aws::Utils::Outcome<Aws::S3::Model::CompleteMultipartUploadResult, Aws::S3::S3Error>(error)
                    );
                    // Reply to the uploader (the request's sender) on behalf of the storage wrapper.
                    injectResult = MakeHolder<IEventHandle>(ev->Sender, ev->Recipient, response.Release(), 0, ev->Cookie);
                    return TTestActorRuntime::EEventAction::DROP;
                }

                default: {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
            }
        });

        const auto exportId = ++txId;
        TestExport(runtime, txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", s3Port));

        if (!injectResult) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&injectResult](IEventHandle&) -> bool {
                return bool(injectResult);
            });
            runtime.DispatchEvents(opts);
        }

        ui32 listRequests = 0;
        ui32 listResponses = 0;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            using namespace NWrappers::NExternalStorage;
            switch (ev->GetTypeRewrite()) {
                case EvListObjectsRequest: {
                    ++listRequests;
                    const auto& request = ev->Get<TEvListObjectsRequest>()->Request;
                    UNIT_ASSERT_VALUES_EQUAL(request.GetPrefix(), "data_00.csv");
                    UNIT_ASSERT_VALUES_EQUAL(request.GetMaxKeys(), 1);
                    UNIT_ASSERT(request.GetMarker().empty());
                    break;
                }
                case EvListObjectsResponse: {
                    ++listResponses;
                    UNIT_ASSERT(ev->Get<TEvListObjectsResponse>()->Result.IsSuccess());
                    Aws::S3::Model::ListObjectsResult result;
                    if (returnSimilarKey) {
                        result.AddContents(Aws::S3::Model::Object().WithKey("data_00.csv.sha256"));
                    }
                    ev->Get<TEvListObjectsResponse>()->Result = Aws::S3::Model::ListObjectsOutcome(std::move(result));
                    break;
                }
            }
            return prevObserver(ev);
        });
        runtime.Send(injectResult.Release(), 0, true);

        env.TestWaitNotification(runtime, exportId);
        runtime.SetObserverFunc(prevObserver);

        UNIT_ASSERT_VALUES_EQUAL(listRequests, 1);
        UNIT_ASSERT_VALUES_EQUAL(listResponses, 1);

        // The table's data object was never assembled by S3.
        const auto& data = s3Mock.GetData();
        UNIT_ASSERT_C(data.find("/data_00.csv") == data.end(),
            "precondition: CompleteMultipartUpload failed, so /data_00.csv must not exist");

        // Therefore the export must NOT report success. Reporting SUCCESS here means the backup
        // is recorded as complete while the exported table is missing from the bucket.
        const auto desc = TestGetExport(runtime, exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_C(TString(entry.GetIssues(0).message()).Contains(
            "Cannot confirm multipart upload completion after NoSuchUpload: object '/data_00.csv' was not found"),
            entry.DebugString());
    }

    Y_UNIT_TEST(ShouldNotSucceedWhenMultipartUploadIsLost) {
        CheckMissingMultipartUpload(Runtime(), Env(), S3Mock(), S3Port(), false);
    }

    Y_UNIT_TEST(ShouldNotConfirmMultipartUploadWithSimilarKey) {
        CheckMissingMultipartUpload(Runtime(), Env(), S3Mock(), S3Port(), true);
    }

    Y_UNIT_TEST(CorruptedDyNumber) {
        EnvOptions().DisableStatsBatching(true);
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "DyNumber" }
                KeyColumnNames: ["key"]
            )");
        Env().TestWaitNotification(Runtime(), txId);

        // Write bad DyNumber
        UploadRow(Runtime(), "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);

        TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST(UidAsIdempotencyKey) {
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        const auto request = Sprintf(R"(
            OperationParams {
              labels {
                key: "uid"
                value: "foo"
              }
            }
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port());

        // create operation
        TestExport(Runtime(), ++txId, "/MyRoot", request);
        const ui64 exportId = txId;
        // create operation again with same uid
        TestExport(Runtime(), ++txId, "/MyRoot", request);
        // new operation was not created
        TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        // check previous operation
        TestGetExport(Runtime(), exportId, "/MyRoot");
        Env().TestWaitNotification(Runtime(), exportId);
    }

    Y_UNIT_TEST(ExportStartTime) {
        Env(); // Init test env
        Runtime().UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));

        const auto desc = TestGetExport(Runtime(), txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_PREPARING);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(!entry.HasEndTime());
    }

    Y_UNIT_TEST(CompletedExportEndTime) {
        Env(); // Init test env
        Runtime().UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));

        Runtime().AdvanceCurrentTime(TDuration::Seconds(30)); // doing export

        Env().TestWaitNotification(Runtime(), txId);

        const auto desc = TestGetExport(Runtime(), txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_DONE);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_LT(entry.GetStartTime().seconds(), entry.GetEndTime().seconds());
        const ui64 exportId = txId;
        auto cancelObserver = Runtime().AddObserver<TEvExport::TEvCancelExportRequest>([](auto& ev) {
            ev->Get()->Record.SetUserSID("canceller@builtin");
        });
        TestCancelExport(Runtime(), ++txId, "/MyRoot", exportId);
        const auto completed = TestGetExport(Runtime(), exportId, "/MyRoot").GetResponse().GetEntry();
        UNIT_ASSERT(!completed.HasCancelRequestedBy());
    }

    struct TWaitExportItemStateDelayFunc {
        bool GotModify = false;
        bool GotModifyResult = false;

        bool operator()(TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvModifySchemeTransaction) {
                GotModify |= ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record
                    .GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpBackup;
            }

            GotModifyResult |= GotModify && ev->GetTypeRewrite() == TEvSchemeShard::EvModifySchemeTransactionResult;
            return GotModifyResult && ev->GetTypeRewrite() == TEvSchemeShard::EvNotifyTxCompletion;
        }
    };

    Y_UNIT_TEST(CancelAfterSchemeUploadFailure) {
        using namespace NKikimr::NWrappers::NExternalStorage;
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableViewExport(true);
        ui64 txId = 100;
        for (const TString name : {"View1", "View2"}) {
            TestCreateView(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s" QueryText: "SELECT 1"
            )", name.c_str()));
            Env().TestWaitNotification(Runtime(), txId);
        }

        TBlockEvents<TEvPutObjectRequest> uploads(Runtime());
        const ui64 exportId = ++txId;
        TestExport(Runtime(), exportId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/View1" destination_prefix: "view1" }
                items { source_path: "/MyRoot/View2" destination_prefix: "view2" }
            }
        )", S3Port()));
        Runtime().WaitFor("both schema uploads", [&] { return uploads.size() == 2; });

        // Fail one upload while the other uploader is still waiting for S3.
        const auto pendingUploader = uploads.back()->Sender;
        TBlockEvents<TEvents::TEvPoisonPill> poison(Runtime(), [&](auto& ev) {
            return ev->Recipient == pendingUploader;
        });
        const auto& failed = uploads.front();
        Aws::Client::AWSError<Aws::S3::S3Errors> error(
            Aws::S3::S3Errors::ACCESS_DENIED, "AccessDenied", "Injected schema upload failure", false);
        error.SetResponseCode(Aws::Http::HttpResponseCode::FORBIDDEN);
        Runtime().Send(new IEventHandle(failed->Sender, failed->Recipient,
            new TEvPutObjectResponse(TString(failed->Get()->Request.GetKey()),
                TEvPutObjectResponse::TOutcome(std::move(error)))), 0, true);

        // Poison is sent after cancellation commits. No further response from
        // the stopped sibling should be needed to finish the export.
        Runtime().WaitFor("sibling uploader cancellation", [&] { return !poison.empty(); });
        const auto desc = TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLED);
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Injected schema upload failure");
        auto cancelObserver = Runtime().AddObserver<TEvExport::TEvCancelExportRequest>([](auto& ev) {
            ev->Get()->Record.SetUserSID("canceller@builtin");
        });
        TestCancelExport(Runtime(), ++txId, "/MyRoot", exportId);
        const auto cancelled = TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED)
            .GetResponse().GetEntry();
        UNIT_ASSERT(!cancelled.HasCancelRequestedBy());
        UNIT_ASSERT_VALUES_EQUAL(cancelled.GetIssues(0).message(), entry.GetIssues(0).message());

        poison.Stop().Unblock();
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        TestForgetExport(Runtime(), ++txId, "/MyRoot", exportId);
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(CancelExportInReadOnlyMode) {
        Env();
        ui64 txId = 100;
        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        ui64 backupTxId = 0;
        auto observer = Runtime().AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpBackup) {
                backupTxId = record.GetTxId();
            }
        });
        TBlockEvents<TEvDataShard::TEvSchemaChanged> schemaChanged(Runtime(), [&](auto& ev) {
            return backupTxId && ev->Get()->Record.GetTxId() == backupTxId;
        });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> subscriptions(Runtime(), [&](auto& ev) {
            return backupTxId && ev->Get()->Record.GetTxId() == backupTxId;
        });

        const ui64 exportId = ++txId;
        TestExport(Runtime(), exportId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/Table" destination_prefix: "table" }
            }
        )", S3Port()));
        Runtime().WaitFor("export waiting for backup", [&] { return !subscriptions.empty(); });

        const auto readOnly = SendSchemeShardMonRequest(Runtime(), TTestTxConfig::SchemeShard,
            "/app?Page=AdminRequest&IsReadOnlyMode=1", HTTP_METHOD_POST);
        UNIT_ASSERT_STRING_CONTAINS(readOnly.Body, "IsReadOnlyMode changed from 0 to 1");
        TestMkDir(Runtime(), ++txId, "/MyRoot", "Rejected", {{NKikimrScheme::StatusReadOnly}});

        TBlockEvents<TEvSchemeShard::TEvCancelTxResult> acknowledgements(Runtime());
        TestCancelExport(Runtime(), ++txId, "/MyRoot", exportId);
        Runtime().WaitFor("backup cancellation acknowledgement", [&] { return !acknowledgements.empty(); },
            TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(acknowledgements.front()->Get()->Record.GetTargetTxId(), backupTxId);
        UNIT_ASSERT_VALUES_EQUAL(acknowledgements.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        acknowledgements.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), exportId);
        const auto desc = TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetResponse().GetEntry().GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLED);
        UNIT_ASSERT(desc.GetResponse().GetEntry().HasEndTime());

        schemaChanged.Stop().Unblock();
        subscriptions.Stop().Unblock();
        const auto writable = SendSchemeShardMonRequest(Runtime(), TTestTxConfig::SchemeShard,
            "/app?Page=AdminRequest&IsReadOnlyMode=0", HTTP_METHOD_POST);
        UNIT_ASSERT_STRING_CONTAINS(writable.Body, "IsReadOnlyMode changed from 1 to 0");
        TestForgetExport(Runtime(), ++txId, "/MyRoot", exportId);
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST_TWIN(CancelledExportEndTime, Authenticated) {
        Env(); // Init test env
        Runtime().UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;
        const TString creator = "creator@builtin";
        const TString canceller = "canceller@builtin";
        const TString retryCaller = "retry@builtin";
        NACLib::TDiffACL acl;
        for (const auto& sid : {canceller, retryCaller}) {
            acl.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead | NACLib::GenericWrite, sid);
        }
        TestModifyACL(Runtime(), ++txId, "/", "MyRoot", acl.SerializeAsString(), "");
        Env().TestWaitNotification(Runtime(), txId);

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TWaitExportItemStateDelayFunc delayFunc;
        THolder<IEventHandle> delayed;
        auto prevObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (delayFunc(ev)) {
                delayed.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()), creator);
        const ui64 exportId = txId;

        Runtime().AdvanceCurrentTime(TDuration::Seconds(30)); // doing export

        if (!delayed) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) -> bool {
                return bool(delayed);
            });
            Runtime().DispatchEvents(opts);
        }
        // Block TEvSchemeShard::TEvCancelTxResult
        THolder<IEventHandle> cancelAck;
        Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvCancelTxResult) {
                cancelAck.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        using TCancelRpc = NKikimr::NGRpcService::TGrpcRequestNoOperationCall<
            Ydb::Operations::CancelOperationRequest, Ydb::Operations::CancelOperationResponse>;
        using TGetRpc = NKikimr::NGRpcService::TGrpcRequestOperationCall<
            Ydb::Operations::GetOperationRequest, Ydb::Operations::GetOperationResponse>;
        using TListRpc = NKikimr::NGRpcService::TGrpcRequestNoOperationCall<
            Ydb::Operations::ListOperationsRequest, Ydb::Operations::ListOperationsResponse>;
        const auto operationId = NKikimr::NOperationId::ProtoToString(
            NKikimr::NGRpcService::TExportConv::MakeOperationId(exportId, NKikimrExport::TExport::kExportToS3Settings));
        Ydb::Operations::CancelOperationRequest cancelRequest;
        cancelRequest.set_id(operationId);
        UNIT_ASSERT_VALUES_EQUAL(CallOperationRpc<TCancelRpc>(Runtime(), cancelRequest, "denied@builtin").status(),
            Ydb::StatusIds::UNAUTHORIZED);
        const auto before = TestGetExport(Runtime(), exportId, "/MyRoot").GetResponse().GetEntry();
        UNIT_ASSERT(!before.HasCancelRequestedBy());

        UNIT_ASSERT_VALUES_EQUAL(CallOperationRpc<TCancelRpc>(Runtime(), cancelRequest,
            Authenticated ? canceller : TString()).status(), Ydb::StatusIds::SUCCESS);

        auto desc = TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        auto entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(!entry.HasEndTime());
        UNIT_ASSERT_VALUES_EQUAL(entry.GetUserSID(), creator);
        UNIT_ASSERT_VALUES_EQUAL(entry.HasCancelRequestedBy(), Authenticated);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetCancelRequestedBy(), Authenticated ? canceller : TString());

        auto checkOperation = [&](const Ydb::Operations::Operation& operation, bool ready) {
            UNIT_ASSERT_VALUES_EQUAL(operation.id(), operationId);
            UNIT_ASSERT_VALUES_EQUAL(operation.ready(), ready);
            UNIT_ASSERT_VALUES_EQUAL(operation.status(), ready ? Ydb::StatusIds::CANCELLED : Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(operation.created_by(), creator);
            UNIT_ASSERT_VALUES_EQUAL(operation.cancel_requested_by(), Authenticated ? canceller : TString());
        };
        auto checkApi = [&](bool ready) {
            Ydb::Operations::GetOperationRequest get;
            get.set_id(operationId);
            checkOperation(CallOperationRpc<TGetRpc>(Runtime(), get, canceller).operation(), ready);
            Ydb::Operations::ListOperationsRequest list;
            list.set_kind("export/s3");
            const auto response = CallOperationRpc<TListRpc>(Runtime(), list, canceller);
            UNIT_ASSERT_VALUES_EQUAL(response.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(response.operations_size(), 1);
            checkOperation(response.operations(0), ready);
        };
        checkApi(false);
        Runtime().AdvanceCurrentTime(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(CallOperationRpc<TCancelRpc>(Runtime(), cancelRequest, retryCaller).status(),
            Ydb::StatusIds::SUCCESS);
        checkApi(false);

        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        checkApi(false);
        UNIT_ASSERT_VALUES_EQUAL(CallOperationRpc<TCancelRpc>(Runtime(), cancelRequest, retryCaller).status(),
            Ydb::StatusIds::SUCCESS);
        checkApi(false);

        Runtime().SetObserverFunc(prevObserver);
        Runtime().Send(delayed.Release(), 0, true);
        if (cancelAck) {
            Runtime().Send(cancelAck.Release(), 0, true);
        }
        Env().TestWaitNotification(Runtime(), exportId);

        desc = TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLED);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_LT(entry.GetStartTime().seconds(), entry.GetEndTime().seconds());
        checkApi(true);
        UNIT_ASSERT_VALUES_EQUAL(CallOperationRpc<TCancelRpc>(Runtime(), cancelRequest, retryCaller).status(),
            Ydb::StatusIds::SUCCESS);
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        checkApi(true);
    }

    // Based on CompletedExportEndTime
    Y_UNIT_TEST(AuditCompletedExport) {
        std::vector<std::string> auditLines;
        Runtime().AuditLogBackends = std::move(CreateTestAuditLogBackends(auditLines));
        Env(); // Init test env
        Runtime().UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        // Prepare table to export
        //
        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        // Start export
        //
        const auto request = Sprintf(R"(
            OperationParams {
              labels {
                key: "uid"
                value: "foo"
              }
            }
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port());
        TestExport(Runtime(), ++txId, "/MyRoot", request, /*userSID*/ "user@builtin", /*peerName*/ "127.0.0.1:9876");

        // Check audit record for export start
        {
            auto line = FindAuditLine(auditLines, "operation=EXPORT START");
            UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=EXPORT START");
            UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", txId));
            UNIT_ASSERT_STRING_CONTAINS(line, "uid=foo");
            UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=127.0.0.1");
            UNIT_ASSERT_STRING_CONTAINS(line, "subject=user@builtin");
            UNIT_ASSERT_STRING_CONTAINS(line, "database=/MyRoot");
            UNIT_ASSERT_STRING_CONTAINS(line, "status=SUCCESS");
            UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=SUCCESS");
            UNIT_ASSERT(!line.contains("reason"));
            UNIT_ASSERT(!line.contains("start_time"));
            UNIT_ASSERT(!line.contains("end_time"));
        }

        // Do export
        //
        Runtime().AdvanceCurrentTime(TDuration::Seconds(30));

        Env().TestWaitNotification(Runtime(), txId);

        const auto desc = TestGetExport(Runtime(), txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_DONE);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_LT(entry.GetStartTime().seconds(), entry.GetEndTime().seconds());

        // Check audit record for export end
        //
        {
            auto line = FindAuditLine(auditLines, "operation=EXPORT END");
            UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=EXPORT END");
            UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", txId));
            UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=127.0.0.1");
            UNIT_ASSERT_STRING_CONTAINS(line, "subject=user@builtin");
            UNIT_ASSERT_STRING_CONTAINS(line, "database=/MyRoot");
            UNIT_ASSERT_STRING_CONTAINS(line, "status=SUCCESS");
            UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=SUCCESS");
            UNIT_ASSERT(!line.contains("reason"));
            UNIT_ASSERT_STRING_CONTAINS(line, "start_time=");
            UNIT_ASSERT_STRING_CONTAINS(line, "end_time=");
        }
    }

    Y_UNIT_TEST(AuditCancelledExport) {
        std::vector<std::string> auditLines;
        Runtime().AuditLogBackends = std::move(CreateTestAuditLogBackends(auditLines));
        Env(); // Init test env
        Runtime().UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        // Prepare table to export
        //
        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TWaitExportItemStateDelayFunc delayFunc;
        THolder<IEventHandle> delayed;
        auto prevObserver = Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (delayFunc(ev)) {
                delayed.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        // Start export
        //
        const auto request = Sprintf(R"(
            OperationParams {
              labels {
                key: "uid"
                value: "foo"
              }
            }
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port());
        TestExport(Runtime(), ++txId, "/MyRoot", request, /*userSID*/ "user@builtin", /*peerName*/ "127.0.0.1:9876");
        const ui64 exportId = txId;

        // Check audit record for export start
        {
            auto line = FindAuditLine(auditLines, "operation=EXPORT START");
            UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=EXPORT START");
            UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", exportId));
            UNIT_ASSERT_STRING_CONTAINS(line, "uid=foo");
            UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=127.0.0.1");
            UNIT_ASSERT_STRING_CONTAINS(line, "subject=user@builtin");
            UNIT_ASSERT_STRING_CONTAINS(line, "database=/MyRoot");
            UNIT_ASSERT_STRING_CONTAINS(line, "status=SUCCESS");
            UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=SUCCESS");
            UNIT_ASSERT(!line.contains("reason"));
            UNIT_ASSERT(!line.contains("start_time"));
            UNIT_ASSERT(!line.contains("end_time"));
        }

        // Do export (unsuccessfully)
        //
        Runtime().AdvanceCurrentTime(TDuration::Seconds(30));

        if (!delayed) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) -> bool {
                return bool(delayed);
            });
            Runtime().DispatchEvents(opts);
        }

        // Block TEvSchemeShard::TEvCancelTxResult
        THolder<IEventHandle> cancelAck;
        Runtime().SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvCancelTxResult) {
                cancelAck.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        // Cancel export mid-air
        //
        TestCancelExport(Runtime(), ++txId, "/MyRoot", exportId);

        auto desc = TestGetExport(Runtime(), exportId, "/MyRoot");
        auto entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(!entry.HasEndTime());

        Runtime().SetObserverFunc(prevObserver);
        Runtime().Send(delayed.Release(), 0, true);
        if (cancelAck) {
            Runtime().Send(cancelAck.Release(), 0, true);
        }
        Env().TestWaitNotification(Runtime(), exportId);

        desc = TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLED);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_LT(entry.GetStartTime().seconds(), entry.GetEndTime().seconds());

        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetIssues(0).message(), "Cancelled manually");
        UNIT_ASSERT_VALUES_EQUAL(entry.GetIssues(0).severity(), ui32(NYql::TSeverityIds::S_ERROR));
        const auto list = TestListExports(Runtime(), "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(list.EntriesSize(), 1);
        const auto& listed = list.GetEntries(0);
        UNIT_ASSERT_VALUES_EQUAL(listed.GetId(), exportId);
        UNIT_ASSERT_VALUES_EQUAL(listed.GetStatus(), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(listed.IssuesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(listed.GetIssues(0).message(), "Cancelled manually");

        Runtime().WaitFor("export end audit record", [&] {
            return AnyOf(auditLines, [](const auto& line) { return line.find("operation=EXPORT END") != std::string::npos; });
        }, TDuration::Seconds(10));

        // Check audit record for export end
        //
        {
            auto line = FindAuditLine(auditLines, "operation=EXPORT END");
            UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=EXPORT END");
            UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", exportId));
            UNIT_ASSERT_STRING_CONTAINS(line, "uid=foo");
            UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=127.0.0.1");  // can't check the value
            UNIT_ASSERT_STRING_CONTAINS(line, "subject=user@builtin");
            UNIT_ASSERT_STRING_CONTAINS(line, "database=/MyRoot");
            UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR");
            UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=CANCELLED");
            UNIT_ASSERT_STRING_CONTAINS(line, "reason=Cancelled");
            UNIT_ASSERT_STRING_CONTAINS(line, "start_time=");
            UNIT_ASSERT_STRING_CONTAINS(line, "end_time=");
        }
    }

    Y_UNIT_TEST(ExportPartitioningSettings) {
        Run(Runtime(), Env(), TVector<TString>{
                R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Uint32" }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: ["key"]
                    PartitionConfig {
                      PartitioningPolicy {
                        MinPartitionsCount: 10
                        SplitByLoadSettings: {
                          Enabled: true
                        }
                      }
                    }
                )"
            },
            Sprintf(R"(
                ExportToS3Settings {
                  endpoint: "localhost:%d"
                  scheme: HTTP
                  items {
                    source_path: "/MyRoot/Table"
                    destination_prefix: ""
                  }
                }
            )", S3Port())
        );

        auto* scheme = S3Mock().GetData().FindPtr("/scheme.pb");
        UNIT_ASSERT(scheme);
        CheckTableScheme(*scheme, GetPartitioningSettings, CreateProtoComparator(R"(
            partitioning_by_size: DISABLED
            partitioning_by_load: ENABLED
            min_partitions_count: 10
        )"));
    }

    Y_UNIT_TEST(ExportIndexTablePartitioningSettings) {
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateIndexedTable(Runtime(), ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "ByValue"
              KeyColumnNames: ["value"]
              IndexImplTableDescriptions: [ {
                PartitionConfig {
                  PartitioningPolicy {
                    MinPartitionsCount: 10
                    SplitByLoadSettings: {
                      Enabled: true
                    }
                  }
                }
              } ]
            }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);

        auto* scheme = S3Mock().GetData().FindPtr("/scheme.pb");
        UNIT_ASSERT(scheme);
        CheckTableScheme(*scheme, GetIndexTablePartitioningSettings, CreateProtoComparator(R"(
            partitioning_by_size: DISABLED
            partitioning_by_load: ENABLED
            min_partitions_count: 10
        )"));
    }

    Y_UNIT_TEST(UserSID) {
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        const TString request = Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port());
        const TString userSID = "user@builtin";
        TestExport(Runtime(), ++txId, "/MyRoot", request, userSID);

        const auto desc = TestGetExport(Runtime(), txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_PREPARING);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetUserSID(), userSID);
    }

    Y_UNIT_TEST_TWIN(TablePermissions, InterruptInheritance) {
        EnvOptions().EnablePermissionsExport(true);
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        NACLib::TDiffACL diffACL;
        diffACL.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "user@builtin", NACLib::InheritNone);
        if (InterruptInheritance) {
            diffACL.SetInterruptInheritance(true);
        }
        TestModifyACL(Runtime(), ++txId, "/MyRoot", "Table", diffACL.SerializeAsString(), "user@builtin");
        Env().TestWaitNotification(Runtime(), txId);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);

        auto* permissions = S3Mock().GetData().FindPtr("/permissions.pb");
        UNIT_ASSERT(permissions);
        CheckPermissions(*permissions, CreateProtoComparator(Sprintf(R"(
            actions {
              change_owner: "user@builtin"
            }
            actions {
              grant {
                subject: "user@builtin"
                permission_names: "ydb.generic.use"
              }
            }
            %s
        )", InterruptInheritance ? "interrupt_inheritance: true" : "")));
    }

    Y_UNIT_TEST(ExportSkipsDenyPermissions) {
        EnvOptions().EnablePermissionsExport(true);
        Env();
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        const TString reader = "reader@builtin";
        NACLib::TDiffACL diffACL;
        diffACL.AddAccess(NACLib::EAccessType::Deny, NACLib::SelectRow, reader, NACLib::InheritNone);
        TestModifyACL(Runtime(), ++txId, "/MyRoot", "Table", diffACL.SerializeAsString(), /* newOwner */ "");
        Env().TestWaitNotification(Runtime(), txId);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);

        TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(HasS3File("/permissions.pb"));
        CheckPermissions(GetS3FileContent("/permissions.pb"), [](const auto& permissions) {
            for (const auto& action : permissions.actions()) {
                UNIT_ASSERT_C(!action.has_grant(), action.DebugString());
            }
        });
    }

    Y_UNIT_TEST(Checksums) {
        EnvOptions().EnablePermissionsExport(true).EnableChecksumsExport(true);
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        UploadRow(Runtime(), "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);

        UNIT_ASSERT_VALUES_EQUAL(S3Mock().GetData().size(), 10);
        const auto* dataChecksum = S3Mock().GetData().FindPtr("/data_00.csv.sha256");
        UNIT_ASSERT(dataChecksum);
        UNIT_ASSERT_VALUES_EQUAL(*dataChecksum, "19dcd641390a61063ee45f3e6e06b8f0d3acfc33f934b9bf1ba204668a98f21d data_00.csv");

        // Snapshot timestamps depend on system view initialization.
        const auto* metadata = S3Mock().GetData().FindPtr("/metadata.json");
        UNIT_ASSERT(metadata);
        const auto* metadataChecksum = S3Mock().GetData().FindPtr("/metadata.json.sha256");
        UNIT_ASSERT(metadataChecksum);
        UNIT_ASSERT_VALUES_EQUAL(*metadataChecksum, NBackup::ComputeChecksum(*metadata) + " metadata.json");

        const auto* schemeChecksum = S3Mock().GetData().FindPtr("/scheme.pb.sha256");
        UNIT_ASSERT(schemeChecksum);
        UNIT_ASSERT_VALUES_EQUAL(*schemeChecksum, "cb1fb80965ae92e6369acda2b3b5921fd5518c97d6437f467ce00492907f9eb6 scheme.pb");

        const auto* permissionsChecksum = S3Mock().GetData().FindPtr("/permissions.pb.sha256");
        UNIT_ASSERT(permissionsChecksum);
        UNIT_ASSERT_VALUES_EQUAL(*permissionsChecksum, "b41fd8921ff3a7314d9c702dc0e71aace6af8443e0102add0432895c5e50a326 permissions.pb");
    }

    Y_UNIT_TEST(EnableChecksumsPersistance) {
        EnvOptions().EnableChecksumsExport(true);
        Env(); // Init test env
        ui64 txId = 100;

        // Create test table
        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        // Add some test data
        UploadRow(Runtime(), "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        // Block sending backup task to datashards
        TBlockEvents<TEvDataShard::TEvProposeTransaction> block(Runtime(), [](auto& ev) {
            NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
            UNIT_ASSERT(schemeTx.ParseFromString(ev.Get()->Get()->GetTxBody()));
            return schemeTx.HasBackup();
        });

        // Start export and expect it to be blocked
        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));

        Runtime().WaitFor("backup task is sent to datashards", [&]{ return block.size() >= 1; });

        // Stop blocking new events
        block.Stop();

        // Reboot SchemeShard to resend backup task
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());

        // Wait for export to complete
        Env().TestWaitNotification(Runtime(), txId);

        // Verify checksums are created
        UNIT_ASSERT_VALUES_EQUAL(S3Mock().GetData().size(), 10);

        const auto* dataChecksum = S3Mock().GetData().FindPtr("/data_00.csv.sha256");
        UNIT_ASSERT(dataChecksum);
        UNIT_ASSERT_VALUES_EQUAL(*dataChecksum, "19dcd641390a61063ee45f3e6e06b8f0d3acfc33f934b9bf1ba204668a98f21d data_00.csv");

        // Snapshot timestamps depend on system view initialization.
        const auto* metadata = S3Mock().GetData().FindPtr("/metadata.json");
        UNIT_ASSERT(metadata);
        const auto* metadataChecksum = S3Mock().GetData().FindPtr("/metadata.json.sha256");
        UNIT_ASSERT(metadataChecksum);
        UNIT_ASSERT_VALUES_EQUAL(*metadataChecksum, NBackup::ComputeChecksum(*metadata) + " metadata.json");

        const auto* schemeChecksum = S3Mock().GetData().FindPtr("/scheme.pb.sha256");
        UNIT_ASSERT(schemeChecksum);
        UNIT_ASSERT_VALUES_EQUAL(*schemeChecksum, "cb1fb80965ae92e6369acda2b3b5921fd5518c97d6437f467ce00492907f9eb6 scheme.pb");

        const auto* permissionsChecksum = S3Mock().GetData().FindPtr("/permissions.pb.sha256");
        UNIT_ASSERT(permissionsChecksum);
        UNIT_ASSERT_VALUES_EQUAL(*permissionsChecksum, "b41fd8921ff3a7314d9c702dc0e71aace6af8443e0102add0432895c5e50a326 permissions.pb");
    }

    Y_UNIT_TEST(ShouldRecoverBackupEncodingBeforeAcceptance) {
        EnvOptions().EnableChecksumsExport(false);
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableBackupTableChecksum(false);
        Runtime().GetAppData().FeatureFlags.SetEnableEncryptedExport(true);

        TestCreateTable(Runtime(), 100, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), 100);
        UpdateRow(Runtime(), "Table", 1, "value");

        ui64 backupTxId = 0;
        TActorId schemeShard;
        auto observer =
            Runtime().AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                if (record.TransactionSize()
                    && record.GetTransaction(0).GetInternal()
                    && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpBackup)
                {
                    UNIT_ASSERT_VALUES_EQUAL(backupTxId, 0);
                    backupTxId = record.GetTxId();
                    schemeShard = ev->Sender;
                }
            });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(
            Runtime(), [&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                return backupTxId
                    && record.GetTxId() == backupTxId
                    && record.GetStatus() == NKikimrScheme::StatusAccepted
                    && ev->Recipient == schemeShard;
            });
        TBlockEvents<TEvDataShard::TEvProposeTransaction> tasks(Runtime(), [&](const auto& ev) {
            return backupTxId && ev->Get()->Record.GetTxId() == backupTxId;
        });

        constexpr ui64 exportId = 101;
        TestExport(Runtime(), exportId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                destination_prefix: "encoded"
                items { source_path: "/MyRoot/Table" }
                compression: "zstd"
                encryption_settings {
                    encryption_algorithm: "AES-128-GCM"
                    symmetric_key { key: "0123456789012345" }
                }
            }
        )", S3Port()));
        Runtime().WaitFor("backup acceptance and first shard task blocked", [&] {
            return !replies.empty() && !tasks.empty();
        });

        const auto readBackupTx = [&](const auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), backupTxId);
            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(ev->Get()->GetTxBody()));
            UNIT_ASSERT(tx.HasBackup());
            return tx;
        };
        const auto initialTx = readBackupTx(tasks.front());
        const auto& initialBackup = initialTx.GetBackup();
        UNIT_ASSERT(initialBackup.HasCompression());
        UNIT_ASSERT(initialBackup.HasEncryptionSettings());
        UNIT_ASSERT(!initialBackup.GetEncryptionSettings().GetIV().empty());
        UNIT_ASSERT(!initialBackup.GetComputeTableChecksum());

        replies.Stop().clear();
        tasks.clear();
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        Runtime().WaitFor("backup shard task re-proposed", [&] {
            return !tasks.empty();
        });
        const auto recoveredTx = readBackupTx(tasks.front());
        UNIT_ASSERT(recoveredTx.GetSeqNo().GetGeneration() > initialTx.GetSeqNo().GetGeneration());
        const auto& recoveredBackup = recoveredTx.GetBackup();
        UNIT_ASSERT(
            recoveredBackup.GetCompression().SerializeAsString()
            == initialBackup.GetCompression().SerializeAsString());
        UNIT_ASSERT(
            recoveredBackup.GetEncryptionSettings().SerializeAsString()
            == initialBackup.GetEncryptionSettings().SerializeAsString());
        UNIT_ASSERT(!recoveredBackup.GetComputeTableChecksum());

        tasks.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot");
        CheckHasAllS3Files({ "/encoded/001/data_00.csv.zst.enc", "/encoded/export_complete.json" });
        CheckNoSuchS3Files({ "/encoded/001/data_00.csv", "/encoded/001/table_checksum.json" });
    }

    Y_UNIT_TEST(ChecksumsWithCompression) {
        EnvOptions().EnableChecksumsExport(true);
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        UploadRow(Runtime(), "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
              compression: "zstd"
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);

        const auto* dataChecksum = S3Mock().GetData().FindPtr("/data_00.csv.sha256");
        UNIT_ASSERT(dataChecksum);
        UNIT_ASSERT_VALUES_EQUAL(*dataChecksum, "19dcd641390a61063ee45f3e6e06b8f0d3acfc33f934b9bf1ba204668a98f21d data_00.csv");
    }

    class ChangefeedGenerator {
    public:
        ChangefeedGenerator(const ui64 count, const TS3Mock& s3Mock)
            : Count(count)
            , S3Mock(s3Mock)
            , Changefeeds(GenChangefeeds())
        {}

        const TVector<TString>& GetChangefeeds() const {
            return Changefeeds;
        }

        void Check() {
            for (ui64 i = 1; i <= Count; ++i) {
                auto changefeedDir = "/" + GenChangefeedName(i);
                auto* changefeed = S3Mock.GetData().FindPtr(changefeedDir + "/changefeed_description.pb");
                UNIT_ASSERT_VALUES_EQUAL(*changefeed, Sprintf(R"(name: "update_feed%d"
mode: MODE_UPDATES
format: FORMAT_JSON
state: STATE_ENABLED
)", i));

                auto* topic = S3Mock.GetData().FindPtr(changefeedDir + "/topic_description.pb");
                UNIT_ASSERT(topic);

                Ydb::Topic::DescribeTopicResult actualTopicProto;
                UNIT_ASSERT_C(
                    google::protobuf::TextFormat::ParseFromString(*topic, &actualTopicProto),
                    *topic
                );

                Ydb::Topic::DescribeTopicResult expectedTopicProto;
                TString expectedTopicStr = R"(
                    partitioning_settings {
                        min_active_partitions: 1
                        max_active_partitions: 1
                        auto_partitioning_settings {
                            strategy: AUTO_PARTITIONING_STRATEGY_DISABLED
                            partition_write_speed {
                                stabilization_window {
                                    seconds: 300
                                }
                                up_utilization_percent: 80
                                down_utilization_percent: 20
                            }
                        }
                    }
                    partitions {
                        active: true
                    }
                    retention_period {
                        seconds: 86400
                    }
                    partition_write_speed_bytes_per_second: 1048576
                    partition_write_burst_bytes: 1048576
                )";
                UNIT_ASSERT_C(
                    google::protobuf::TextFormat::ParseFromString(expectedTopicStr, &expectedTopicProto),
                    expectedTopicStr
                );

                actualTopicProto.clear_attributes();
                UNIT_ASSERT_STRINGS_EQUAL(
                    actualTopicProto.partitioning_settings().DebugString(),
                    expectedTopicProto.partitioning_settings().DebugString()
                );

                const auto* changefeedChecksum = S3Mock.GetData().FindPtr(changefeedDir + "/changefeed_description.pb.sha256");
                UNIT_ASSERT(changefeedChecksum);

                const auto* topicChecksum = S3Mock.GetData().FindPtr(changefeedDir + "/topic_description.pb.sha256");
                UNIT_ASSERT(topicChecksum);
            }
        }

    private:
        static TString GenChangefeedName(const ui64 num) {
            return TStringBuilder() << "update_feed" << num;
        }

        TVector<TString> GenChangefeeds() {
            TVector<TString> result(Count);
            std::generate(result.begin(), result.end(), [n = 1]() mutable {
                    return Sprintf(
                        R"(
                            TableName: "Table"
                            StreamDescription {
                                Name: "%s"
                                Mode: ECdcStreamModeUpdate
                                Format: ECdcStreamFormatJson
                                State: ECdcStreamStateReady
                            }
                        )", GenChangefeedName(n++).data()
                    );
                }
            );
            return result;
        }

        const ui64 Count;
        const TS3Mock& S3Mock;
        const TVector<TString> Changefeeds;
    };

    Y_UNIT_TEST(Changefeeds) {
        ChangefeedGenerator gen(3, S3Mock());

        auto request = Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port());

        EnvOptions().EnableChecksumsExport(true);
        Env(); // Init test env
        Runtime().GetAppData().FeatureFlags.SetEnableChangefeedsExport(true);

        Run(Runtime(), Env(), TVector<TString>{
            R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, request, Ydb::StatusIds::SUCCESS, "/MyRoot", false, "", "", gen.GetChangefeeds());

        gen.Check();
    }

    Y_UNIT_TEST(SourceDatabaseRecordedForRowTable) {
        auto request = Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port());

        Run(Runtime(), Env(), TVector<TString>{
            R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, request, Ydb::StatusIds::SUCCESS);

        const auto metadata = NBackup::TMetadata::Deserialize(GetS3FileContent("/metadata.json"));
        UNIT_ASSERT_VALUES_EQUAL(metadata.GetSourceDatabase(), "/MyRoot");
    }

    // A feed created after the copy but before the backup reads the source description is in that
    // description, yet did not exist when the data was copied, so it must not count.
    Y_UNIT_TEST(AsyncReplicationFeedCreatedAfterCopyIsExcluded) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableChangefeedsExport(true);
        ui64 txId = 100;
        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        // The transfer's txId is allocated only after the copy completes, and the backup is built
        // from the source description after that.
        bool copied = false;
        auto copies = Runtime().AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            if (ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables) {
                copied = true;
            }
        });
        TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> transfers(Runtime(), [&](auto&) {
            return copied;
        });

        const ui64 exportId = ++txId;
        TestExport(Runtime(), exportId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        Runtime().WaitFor("transfer txId", [&] { return !transfers.empty(); });

        TestCreateCdcStream(Runtime(), ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
                Name: "late_feed"
                Mode: ECdcStreamModeUpdate
                Format: ECdcStreamFormatJson
                State: ECdcStreamStateReady
                UserAttributes { Key: "__async_replication" Value: "true" }
            }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        transfers.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot");

        const auto metadata = NBackup::TMetadata::Deserialize(GetS3FileContent("/metadata.json"));
        const auto& feeds = metadata.GetAsyncReplicationFeeds();
        UNIT_ASSERT(feeds);
        UNIT_ASSERT_C(feeds->empty(), "a feed created after the copy does not cover it");
    }

    // An exported index implementation table records its own feeds, in the parent's index list.
    Y_UNIT_TEST(IndexAsyncReplicationFeedsRecordedInMetadata) {
        EnvOptions().EnableIndexMaterialization(true);
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableChangefeedsExport(true);
        ui64 txId = 100;
        TestCreateIndexedTable(Runtime(), ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
            }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TestCreateCdcStream(Runtime(), ++txId, "/MyRoot/Table/index", R"(
            TableName: "indexImplTable"
            StreamDescription {
                Name: "index_feed"
                Mode: ECdcStreamModeUpdate
                Format: ECdcStreamFormatJson
                State: ECdcStreamStateReady
                UserAttributes { Key: "__async_replication" Value: "true" }
            }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              include_index_data: true
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);
        TestGetExport(Runtime(), txId, "/MyRoot");

        const auto metadata = NBackup::TMetadata::Deserialize(GetS3FileContent("/metadata.json"));
        UNIT_ASSERT(metadata.GetAsyncReplicationFeeds());
        UNIT_ASSERT(metadata.GetAsyncReplicationFeeds()->empty());
        const auto& indexes = metadata.GetIndexes();
        UNIT_ASSERT(indexes);
        UNIT_ASSERT_VALUES_EQUAL(indexes->size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(indexes->at(0).ImplTablePrefix, "index/indexImplTable");
        const auto& feeds = indexes->at(0).AsyncReplicationFeeds;
        UNIT_ASSERT(feeds);
        UNIT_ASSERT_VALUES_EQUAL(feeds->size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(feeds->at(0).Name, "index_feed");
    }

    Y_UNIT_TEST(AsyncReplicationFeedsRecordedInMetadata) {
        auto request = Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port());

        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableChangefeedsExport(true);

        const TVector<TString> changefeeds = {
            R"(
                TableName: "Table"
                StreamDescription {
                    Name: "repl_feed"
                    Mode: ECdcStreamModeUpdate
                    Format: ECdcStreamFormatJson
                    State: ECdcStreamStateReady
                    UserAttributes { Key: "__async_replication" Value: "true" }
                }
            )",
            R"(
                TableName: "Table"
                StreamDescription {
                    Name: "user_feed"
                    Mode: ECdcStreamModeUpdate
                    Format: ECdcStreamFormatJson
                    State: ECdcStreamStateReady
                }
            )",
        };

        Run(Runtime(), Env(), TVector<TString>{
            R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, request, Ydb::StatusIds::SUCCESS, "/MyRoot", false, "", "", changefeeds);

        const auto metadata = NBackup::TMetadata::Deserialize(GetS3FileContent("/metadata.json"));
        const auto& feeds = metadata.GetAsyncReplicationFeeds();
        UNIT_ASSERT_C(feeds, "enumerated, so present: absent would disable the check");
        UNIT_ASSERT_VALUES_EQUAL(feeds->size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL((*feeds)[0].Name, "repl_feed");
        UNIT_ASSERT((*feeds)[0].CreateStep);

        UNIT_ASSERT(!HasS3File("/repl_feed/changefeed_description.pb"));
        UNIT_ASSERT(HasS3File("/user_feed/changefeed_description.pb"));
    }

    Y_UNIT_TEST(NoAsyncReplicationFeedsIsRecordedAsKnownEmpty) {
        auto request = Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port());

        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableChangefeedsExport(true);

        Run(Runtime(), Env(), TVector<TString>{
            R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, request, Ydb::StatusIds::SUCCESS);

        const auto metadata = NBackup::TMetadata::Deserialize(GetS3FileContent("/metadata.json"));
        const auto& feeds = metadata.GetAsyncReplicationFeeds();
        UNIT_ASSERT_C(feeds, "known-and-empty must be distinguishable from unknown");
        UNIT_ASSERT(feeds->empty());
    }

    Y_UNIT_TEST(SchemaMapping) {
        RunS3({
            R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
            R"(
                Name: "Table2"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              destination_prefix: "my_export"
              items {
                source_path: "/MyRoot/Table1"
              }
              items {
                source_path: "/MyRoot/Table2"
                destination_prefix: "table2_prefix"
              }
            }
        )");

        UNIT_ASSERT(HasS3File("/my_export/metadata.json"));
        UNIT_ASSERT(HasS3File("/my_export/SchemaMapping/metadata.json"));
        UNIT_ASSERT(HasS3File("/my_export/SchemaMapping/mapping.json"));
        UNIT_ASSERT(HasS3File("/my_export/Table1/scheme.pb"));
        UNIT_ASSERT(HasS3File("/my_export/table2_prefix/scheme.pb"));
        UNIT_ASSERT_STRINGS_EQUAL(GetS3FileContent("/my_export/metadata.json"), "{\"kind\":\"SimpleExportV0\",\"checksum\":\"sha256\"}");
    }

    Y_UNIT_TEST_TWIN(SchemaMappingCollisionRejected, ExplicitDestinations) {
        auto request = PrepareSchemaMappingCollisionExport();
        if (!ExplicitDestinations) {
            for (auto& item : *request.MutableExportToS3Settings()->mutable_items()) {
                item.clear_destination_prefix();
            }
        }
        AsyncExport(Runtime(), 1000, "/MyRoot", request.DebugString());
        TAutoPtr<IEventHandle> handle;
        const auto* response = Runtime().template GrabEdgeEvent<TEvExport::TEvCreateExportResponse>(handle);
        const auto& entry = response->Record.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetStatus(), Ydb::StatusIds::BAD_REQUEST);
        const TString issues = entry.ShortDebugString();
        UNIT_ASSERT_STRING_CONTAINS(issues, "/MyRoot/Table");
        UNIT_ASSERT_STRING_CONTAINS(issues, "/MyRoot/Tab/MyRoot/Table");
        UNIT_ASSERT_STRING_CONTAINS(issues, "both map to backup path");
        TestGetExport(Runtime(), 1000, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT(S3Mock().GetData().empty());
    }

    Y_UNIT_TEST(SchemaMappingCollisionWithoutCommonDestination) {
        auto request = PrepareSchemaMappingCollisionExport();
        request.MutableExportToS3Settings()->clear_destination_prefix();
        TestExport(Runtime(), 1000, "/MyRoot", request.DebugString());
        Env().TestWaitNotification(Runtime(), 1000);
        TestGetExport(Runtime(), 1000, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(HasS3File("/a/scheme.pb"));
        UNIT_ASSERT(HasS3File("/b/scheme.pb"));
    }

    Y_UNIT_TEST_TWIN(SchemaMappingInvalidPersistedExportCancelled, RootObject) {
        auto request = PrepareSchemaMappingCollisionExport();
        Runtime().UpdateCurrentTime(TInstant::Now());
        auto& settings = *request.MutableExportToS3Settings();
        if (RootObject) {
            settings.mutable_items()->RemoveLast();
        }
        // Persist a valid export, then replace its settings to model an operation
        // accepted by an older binary before source-path validation was added.
        settings.set_source_path("/MyRoot");
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> completion(Runtime());
        const ui64 exportId = 1000;
        TestExport(Runtime(), exportId, "/MyRoot", request.DebugString());
        Runtime().WaitFor("export directory creation", [&] { return !completion.empty(); });

        settings.set_source_path(RootObject ? "/MyRoot/Table" : "/MyRoot/Tab");
        TStringStream escapedSettings;
        NYql::EscapeArbitraryAtom(settings.SerializeAsString(), '"', &escapedSettings);
        LocalMiniKQL(Runtime(), TTestTxConfig::SchemeShard, Sprintf(R"(
            (
                (let key '('('Id (Uint64 '%lu))))
                (let update '('('Settings (String '%s))))
                (return (AsList (UpdateRow 'Exports key update)))
            )
        )", exportId, escapedSettings.Str().c_str()));

        completion.Stop();
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        Env().TestWaitNotification(Runtime(), exportId);
        const auto checkCancelled = [&] {
            const auto response = TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
            const auto& entry = response.GetResponse().GetEntry();
            UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(entry.ShortDebugString(),
                RootObject ? "equals the export source_path" : "both map to backup path");
            UNIT_ASSERT(entry.HasEndTime());
            UNIT_ASSERT(S3Mock().GetData().empty());
        };
        checkCancelled();
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        checkCancelled();
    }

    Y_UNIT_TEST(SchemaMappingSourcePathBoundary) {
        const TString sourceRoot = "/MyRoot/Tab";
        const TString objectPath = "MyRoot/Table";
        RunS3({R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )"}, TStringBuilder() << R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_path: ")" << sourceRoot << R"("
              destination_prefix: "backup"
              items {
                source_path: "/MyRoot/Table"
              }
            }
        )", Ydb::StatusIds::SUCCESS, false);

        NBackup::TSchemaMapping mapping;
        TString error;
        UNIT_ASSERT_C(mapping.Deserialize(GetS3FileContent("/backup/SchemaMapping/mapping.json"), error), error);
        UNIT_ASSERT_VALUES_EQUAL(mapping.Items.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(mapping.Items[0].ObjectPath, objectPath);
        UNIT_ASSERT_VALUES_EQUAL(mapping.Items[0].ExportPrefix, objectPath);
        UNIT_ASSERT(HasS3File(TStringBuilder() << "/backup/" << objectPath << "/scheme.pb"));
        UNIT_ASSERT(HasS3File(TStringBuilder() << "/backup/" << objectPath << "/data_00.csv"));

        const ui64 importId = 1000;
        TestImport(Runtime(), importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_prefix: "backup"
              destination_path: "/MyRoot/Restored"
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), importId);
        TestGetImport(Runtime(), importId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        TestDescribeResult(DescribePath(Runtime(), TStringBuilder() << "/MyRoot/Restored/" << objectPath), {
            NLs::PathExist,
        });
    }

    Y_UNIT_TEST(SchemaMappingEncryption) {
        RunS3({
            R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
            R"(
                Name: "Table2"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              destination_prefix: "my_export"
              items {
                source_path: "/MyRoot/Table1"
              }
              items {
                source_path: "/MyRoot/Table2"
                destination_prefix: "table2_prefix"
              }
              encryption_settings {
                encryption_algorithm: "AES-128-GCM"
                symmetric_key {
                    key: "0123456789012345"
                }
              }
            }
        )");

        UNIT_ASSERT(HasS3File("/my_export/metadata.json"));
        UNIT_ASSERT(HasS3File("/my_export/SchemaMapping/metadata.json.enc"));
        UNIT_ASSERT(HasS3File("/my_export/SchemaMapping/mapping.json.enc"));
        UNIT_ASSERT(HasS3File("/my_export/001/scheme.pb.enc"));
        UNIT_ASSERT(HasS3File("/my_export/table2_prefix/scheme.pb.enc"));
    }

    Y_UNIT_TEST(SchemaMappingEncryptionIncorrectKey) {
        RunS3({
            R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
            R"(
                Name: "Table2"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              destination_prefix: "my_export"
              items {
                source_path: "/MyRoot/Table1"
              }
              items {
                source_path: "/MyRoot/Table2"
                destination_prefix: "table2_prefix"
              }
              encryption_settings {
                encryption_algorithm: "AES-128-GCM"
                symmetric_key {
                    key: "123"
                }
              }
            }
        )", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST(EncryptedExport) {
        RunS3({
            R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
                UniformPartitionsCount: 2
            )",
            R"(
                Name: "Table2"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
                UniformPartitionsCount: 2
            )",
        }, R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              destination_prefix: "my_export"
              items {
                source_path: "/MyRoot/Table1"
              }
              items {
                source_path: "/MyRoot/Table2"
              }
              encryption_settings {
                encryption_algorithm: "AES-128-GCM"
                symmetric_key {
                    key: "0123456789012345"
                }
              }
            }
        )");

        CheckHasAllS3Files({
            "/my_export/metadata.json",
            "/my_export/SchemaMapping/metadata.json.enc",
            "/my_export/SchemaMapping/mapping.json.enc",
            "/my_export/001/scheme.pb.enc",
            "/my_export/001/data_00.csv.enc",
            "/my_export/001/data_01.csv.enc",
            "/my_export/002/scheme.pb.enc",
            "/my_export/002/data_00.csv.enc",
            "/my_export/002/data_01.csv.enc",
        });

        THashSet<TString> ivs;
        for (auto [key, content] : S3Mock().GetData()) {
            const bool completionMarker = key.EndsWith("/data_complete.json") || key.EndsWith("/export_complete.json");
            const bool readableMetadata = key == "/my_export/metadata.json" || key.EndsWith(".sha256");
            if (readableMetadata || completionMarker) {
                continue;
            }

            // Backup metadata, checksums, and completion markers are readable without a key.
            UNIT_ASSERT_C(key.EndsWith(".enc"), key);

            // Check that we can decrypt content with our key (== it is really encrypted with our key)
            TBuffer decryptedData;
            NBackup::TEncryptionIV iv;
            UNIT_ASSERT_NO_EXCEPTION_C(std::tie(decryptedData, iv) = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                NBackup::TEncryptionKey("0123456789012345"),
                TBuffer(content.data(), content.size())
            ), key);

            // All ivs are unique
            UNIT_ASSERT_C(ivs.insert(iv.GetBinaryString()).second, key);
        }
    }

    Y_UNIT_TEST(AutoDropping) {
        auto request = Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port());

        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableExportAutoDropping(true);

        Run(Runtime(), Env(), TVector<TString>{
            R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, request, Ydb::StatusIds::SUCCESS, "/MyRoot", false, "", "", {}, true);
    }

    Y_UNIT_TEST(DisableAutoDropping) {
        auto request = Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port());

        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableExportAutoDropping(false);

        Run(Runtime(), Env(), TVector<TString>{
            R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )",
        }, request, Ydb::StatusIds::SUCCESS, "/MyRoot", false, "", "", {}, true);
    }

    Y_UNIT_TEST(KesusExportToS3) {
        TestKesusExport(false, false, false);
    }

    Y_UNIT_TEST(KesusEmptyExportToS3) {
        TestKesusExport(false, true, false);
    }

    Y_UNIT_TEST(KesusEncryptedExportToS3) {
        TestKesusExport(false, false, true);
    }

    Y_UNIT_TEST(KesusEmptyEncryptedExportToS3) {
        TestKesusExport(false, true, true);
    }

    Y_UNIT_TEST(KesusExportToFs) {
        TestKesusExport(true, false, false);
    }

    Y_UNIT_TEST(KesusEmptyExportToFs) {
        TestKesusExport(true, true, false);
    }

    Y_UNIT_TEST(KesusEncryptedExportToFs) {
        TestKesusExport(true, false, true);
    }

    Y_UNIT_TEST(KesusEmptyEncryptedExportToFs) {
        TestKesusExport(true, true, true);
    }

    Y_UNIT_TEST(KesusExportIcbToS3) {
        TestKesusExportIcb(false);
    }

    Y_UNIT_TEST(KesusExportIcbToFs) {
        TestKesusExportIcb(true);
    }

    Y_UNIT_TEST(KesusExportToYtIsRejected) {
        Env();
        CreateExportKesus();
        TestExport(Runtime(), 101, "/MyRoot", R"(
            ExportToYtSettings {
                host: "localhost"
                items { source_path: "/MyRoot/Coordination" destination_path: "//coordination" }
            }
        )", "", "", Ydb::StatusIds::BAD_REQUEST);
    }

    Y_UNIT_TEST(KesusRebootReplacesResourcesWithEmptySet) {
        TestKesusRebootChangesResources(true);
    }

    Y_UNIT_TEST(KesusRebootReplacesResourceList) {
        TestKesusRebootChangesResources(false);
    }

    Y_UNIT_TEST(KesusFsRebootKeepsResourceAndSemaphoreFilesSeparate) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableFsBackups(true);
        const ui64 tabletId = CreateExportKesus();
        AddExportKesusSemaphore(tabletId, "lock", 1, "data");

        TTempDir tempDir;
        NKikimrExport::TCreateExportRequest request;
        auto* settings = request.MutableExportToFsSettings();
        settings->set_base_path(tempDir.Path());
        auto* item = settings->add_items();
        item->set_source_path("/MyRoot/Coordination");
        item->set_destination_path("coordination");

        TBlockEvents<NKikimr::NSchemeShard::TEvPrivate::TEvExportSchemeUploadResult> results(Runtime());
        TestExport(Runtime(), 101, "/MyRoot", request.DebugString());
        Runtime().WaitFor("Kesus files uploaded before reboot", [&] { return !results.empty(); });
        UNIT_ASSERT(results.front()->Get()->Success);
        auto readFile = [&](const TString& path) {
            return TFileInput(TFsPath(tempDir.Path()) / "coordination" / path).ReadAll();
        };
        const TString oldSemaphore = readFile("semaphores/001/create_semaphore.pb");

        // Using this resource path as a directory would collide with the semaphore file above.
        AddExportKesusResource(tabletId, "semaphores");
        AddExportKesusResource(tabletId, "semaphores/001", false);
        AddExportKesusResource(tabletId, "semaphores/001/create_semaphore.pb", false);
        results.Stop();
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        Env().TestWaitNotification(Runtime(), 101);
        TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const auto metadata = NBackup::TMetadata::Deserialize(readFile("metadata.json"));
        const auto resources = ReadExportedKesusResources(metadata, readFile);
        const TVector<TString> expectedPaths = {"semaphores", "semaphores/001", "semaphores/001/create_semaphore.pb"};
        UNIT_ASSERT_VALUES_EQUAL(resources.size(), expectedPaths.size());
        for (ui32 i = 0; i < resources.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(resources[i].resource_path(), expectedPaths[i]);
            CheckExportedKesusResource(resources[i], i == 0);
        }
        const auto semaphores = ReadExportedKesusSemaphores(metadata, readFile);
        UNIT_ASSERT_VALUES_EQUAL(semaphores.size(), 1);
        CheckExportedKesusSemaphore(semaphores.front(), "lock", 1, "data");
        UNIT_ASSERT_VALUES_EQUAL(readFile("semaphores/001/create_semaphore.pb"), oldSemaphore);

        results.Unblock();
        TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(KesusRetriesAfterTabletReboot) {
        TestKesusReconnect(true);
    }

    Y_UNIT_TEST(KesusRetriesAfterConnectionFailure) {
        TestKesusReconnect(false);
    }

    Y_UNIT_TEST(KesusSemaphoresRetriesAfterConnectionFailure) {
        TestKesusReconnect<true>(false);
    }

    Y_UNIT_TEST(KesusSemaphoresRetriesAfterTabletReboot) {
        TestKesusReconnect<true>(true);
    }

    Y_UNIT_TEST(KesusSemaphoresCancelStopsDescriber) {
        TestKesusDescriberStops<true>(false);
    }

    Y_UNIT_TEST(KesusSemaphoresTimeoutStopsDescriber) {
        TestKesusDescriberStops<true>(true);
    }

    Y_UNIT_TEST(KesusSemaphoresExportUsesSingleResponse) {
        Env();
        const ui64 tabletId = CreateExportKesus();
        AddExportKesusSemaphore(tabletId, "A", 1);
        AddExportKesusSemaphore(tabletId, "B", 2);
        size_t requestCount = 0;
        auto requests = Runtime().AddObserver<TEvKesus::TEvDescribeSemaphores>([&](auto&) {
            ++requestCount;
        });
        TBlockEvents<TEvKesus::TEvDescribeSemaphoresResult> responses(Runtime());
        TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/Coordination" destination_prefix: "coordination" }
            }
        )", S3Port()));
        Runtime().WaitFor("semaphore descriptions", [&] { return !responses.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(responses.front()->Get()->Record.SemaphoresSize(), 2);
        UNIT_ASSERT(!HasS3File("/coordination/metadata.json"));

        AddExportKesusSemaphore(tabletId, "C", 3);
        responses.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), 101);
        TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(requestCount, 1);
        const auto semaphores = ReadExportedKesusSemaphores();
        UNIT_ASSERT_VALUES_EQUAL(semaphores.size(), 2);
        CheckExportedKesusSemaphore(semaphores[0], "A", 1);
        CheckExportedKesusSemaphore(semaphores[1], "B", 2);
    }

    Y_UNIT_TEST(KesusConnectionFailuresRespectDeadline) {
        namespace TEvPrivate = NKikimr::NSchemeShard::TEvPrivate;
        Env();
        const ui64 tabletId = CreateExportKesus();
        TActorId describer;
        TActorId lastPipe;
        size_t attempts = 0;
        TInstant started;
        auto connected = Runtime().AddObserver<TEvTabletPipe::TEvClientConnected>([&](auto& ev) {
            if (ev->Get()->TabletId == tabletId && ev->Get()->Status == NKikimrProto::OK) {
                if (!attempts++) {
                    started = Runtime().GetCurrentTime();
                    describer = ev->GetRecipientRewrite();
                    Runtime().EnableScheduleForActor(describer);
                }
                lastPipe = ev->Get()->ClientId;
                Runtime().Send(new IEventHandle(describer, ev->Sender,
                    new TEvTabletPipe::TEvClientConnected(tabletId, NKikimrProto::ERROR,
                        lastPipe, {}, true, false, 0)), 0, true);
                ev.Reset();
            }
        });
        size_t resultCount = 0;
        auto results = Runtime().AddObserver<TEvPrivate::TEvKesusResourcesDescribeResult>([&](auto& ev) {
            ++resultCount;
            UNIT_ASSERT(!ev->Get()->Success);
            UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "Timed out");
            UNIT_ASSERT(Runtime().GetCurrentTime() - started <= TDuration::Seconds(61));
        });
        TBlockEvents<TEvKesus::TEvDescribeQuoterResourcesResult> responses(Runtime());
        TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/Coordination" destination_prefix: "coordination" }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), 101);
        TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(attempts > 1);
        UNIT_ASSERT_VALUES_EQUAL(resultCount, 1);
        Runtime().WaitFor("Kesus describer and last failed pipe stopped", [&] {
            return !Runtime().FindActor(describer) && !Runtime().FindActor(lastPipe);
        });
        responses.Stop().Unblock();
        TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(!HasS3File("/coordination/metadata.json"));
    }

    Y_UNIT_TEST(KesusSchemeShardRebootWhileWaitingForResources) {
        namespace TEvPrivate = NKikimr::NSchemeShard::TEvPrivate;
        Env();
        const ui64 tabletId = CreateExportKesus();
        AddExportKesusResource(tabletId, "A");

        THashMap<TActorId, TActorId> pipeClients;
        auto connected = Runtime().AddObserver<TEvTabletPipe::TEvClientConnected>([&](auto& ev) {
            if (ev->Get()->TabletId == tabletId) {
                pipeClients[ev->GetRecipientRewrite()] = ev->Get()->ClientId;
            }
        });
        size_t resultCount = 0;
        auto results = Runtime().AddObserver<TEvPrivate::TEvKesusResourcesDescribeResult>([&](auto& ev) {
            ++resultCount;
            UNIT_ASSERT_C(ev->Get()->Success, ev->Get()->Error);
        });
        TBlockEvents<TEvKesus::TEvDescribeQuoterResourcesResult> responses(Runtime());
        TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/Coordination" destination_prefix: "coordination" }
            }
        )", S3Port()));
        Runtime().WaitFor("Kesus resources before SchemeShard reboot", [&] { return responses.size() == 1; });
        const auto oldDescriber = responses.front()->GetRecipientRewrite();
        const auto oldPipe = pipeClients.at(oldDescriber);
        UNIT_ASSERT(Runtime().FindActor(oldDescriber));
        UNIT_ASSERT(Runtime().FindActor(oldPipe));

        AddExportKesusResource(tabletId, "B");
        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
        Runtime().WaitFor("new Kesus describer after SchemeShard reboot", [&] { return responses.size() == 2; });
        const auto newDescriber = responses.back()->GetRecipientRewrite();
        UNIT_ASSERT(newDescriber != oldDescriber);
        Runtime().WaitFor("old Kesus describer and pipe stopped", [&] {
            return !Runtime().FindActor(oldDescriber) && !Runtime().FindActor(oldPipe);
        });
        UNIT_ASSERT_VALUES_EQUAL(resultCount, 0);

        responses.Stop().Unblock();
        Env().TestWaitNotification(Runtime(), 101);
        TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(resultCount, 1);
        const auto resources = ReadExportedKesusResources();
        UNIT_ASSERT_VALUES_EQUAL(resources.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(resources[0].resource_path(), "A");
        UNIT_ASSERT_VALUES_EQUAL(resources[1].resource_path(), "B");
    }

    Y_UNIT_TEST(KesusDescribeFailureDoesNotExportEmptyResources) {
        Env();
        CreateExportKesus();
        bool injected = false;
        auto observer = Runtime().AddObserver<TEvKesus::TEvDescribeQuoterResourcesResult>([&](auto& ev) {
            injected = true;
            auto& record = ev->Get()->Record;
            record.ClearResources();
            record.MutableError()->SetStatus(Ydb::StatusIds::INTERNAL_ERROR);
            record.MutableError()->AddIssues()->set_message("Injected Kesus describe failure");
        });
        TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/Coordination" destination_prefix: "coordination" }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), 101);
        TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(injected);
        UNIT_ASSERT(!HasS3File("/coordination/metadata.json"));
    }

    Y_UNIT_TEST(KesusLateTimeoutDoesNotRetryUpload) {
        using namespace NKikimr::NWrappers::NExternalStorage;
        namespace TEvPrivate = NKikimr::NSchemeShard::TEvPrivate;
        Env();
        AddExportKesusResource(CreateExportKesus(), "A");
        TActorId describer;
        auto resourcesObserver = Runtime().AddObserver<TEvPrivate::TEvKesusResourcesDescribeResult>([&](auto& ev) {
            describer = ev->Sender;
        });
        TBlockEvents<TEvPutObjectRequest> requests(Runtime(), [](auto& ev) {
            return TString(ev->Get()->Request.GetKey()).EndsWith("create_coordination_node.pb");
        });
        TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/Coordination" destination_prefix: "coordination" }
            }
        )", S3Port()));
        Runtime().WaitFor("first Kesus file upload", [&] { return !requests.empty(); });
        UNIT_ASSERT(describer);
        UNIT_ASSERT(!Runtime().FindActor(describer));

        bool timeoutDelivered = false;
        auto timeoutObserver = Runtime().AddObserver<TEvPrivate::TEvExportKesusTimeout>([&](auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->GetRecipientRewrite(), describer);
            timeoutDelivered = true;
        });
        Runtime().Send(new IEventHandle(describer, Runtime().AllocateEdgeActor(),
            new TEvPrivate::TEvExportKesusTimeout()), 0, true);
        Runtime().WaitFor("late timeout addressed to the finished Kesus describer", [&] { return timeoutDelivered; });
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
        THashMap<TString, size_t> putCounts;
        auto putObserver = Runtime().AddObserver<TEvPutObjectRequest>([&](auto& ev) {
            ++putCounts[TString(ev->Get()->Request.GetKey())];
        });
        requests.Stop().Unblock();

        Env().TestWaitNotification(Runtime(), 101);
        TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(HasS3File("/coordination/create_coordination_node.pb"));
        UNIT_ASSERT(HasS3File("/coordination/rate_limiter_resources/001/create_rate_limiter.pb"));
        for (const auto& [key, count] : putCounts) {
            UNIT_ASSERT_VALUES_EQUAL_C(count, 1, key);
        }
    }

    Y_UNIT_TEST(KesusCancelStopsResourcesDescriber) {
        TestKesusDescriberStops(false);
    }

    Y_UNIT_TEST(KesusTimeoutStopsResourcesDescriber) {
        TestKesusDescriberStops(true);
    }

    Y_UNIT_TEST(KesusCancelWhileWaitingToRetry) {
        TestKesusDescriberStops(false, true);
    }

    Y_UNIT_TEST(KesusTimeoutWhileWaitingToRetry) {
        TestKesusDescriberStops(true, true);
    }

    Y_UNIT_TEST(KesusIgnoresResourcesFromUnexpectedActor) {
        namespace TEvPrivate = NKikimr::NSchemeShard::TEvPrivate;
        Env();
        AddExportKesusResource(CreateExportKesus(), "A");
        TBlockEvents<TEvPrivate::TEvKesusResourcesDescribeResult> results(Runtime());
        TestExport(Runtime(), 101, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_path: "/MyRoot/Coordination" destination_prefix: "coordination" }
            }
        )", S3Port()));
        Runtime().WaitFor("prepared Kesus resources", [&] { return !results.empty(); });
        UNIT_ASSERT(results.front()->Get()->Success);
        const auto uploader = results.front()->GetRecipientRewrite();

        results.Stop();
        Runtime().Send(new IEventHandle(uploader, Runtime().AllocateEdgeActor(),
            new TEvPrivate::TEvKesusResourcesDescribeResult(false, {}, "Unexpected sender")), 0, true);
        results.Unblock();

        Env().TestWaitNotification(Runtime(), 101);
        TestGetExport(Runtime(), 101, "/MyRoot", Ydb::StatusIds::SUCCESS);
        const auto resources = ReadExportedKesusResources();
        UNIT_ASSERT_VALUES_EQUAL(resources.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(resources[0].resource_path(), "A");
    }

    Y_UNIT_TEST(TopicExport) {
      TestTopic();
    }

    Y_UNIT_TEST_TWIN(TopicReplicationConsumerExportImport, replication) {
        Env();
        ui64 txId = 100;
        const TString attribute = "_ydb_replication_consumer";
        const auto topic = NDescUT::TSimpleTopic(0, 2);
        auto description = topic.GetPrivateProto();
        auto* consumer = description.MutablePQTabletConfig()->MutableConsumers(1);
        consumer->SetType(replication
            ? NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION
            : NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_STREAMING);
        const auto replicationConsumer = consumer->GetName();

        TestCreatePQGroup(Runtime(), ++txId, "/MyRoot", description.DebugString());
        Env().TestWaitNotification(Runtime(), txId);
        TestExport(Runtime(), ++txId, "/MyRoot", topic.GetExportRequest(S3Port()));
        Env().TestWaitNotification(Runtime(), txId);
        TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        Ydb::Topic::CreateTopicRequest exported;
        const auto content = GetS3FileContent(topic.GetPath());
        UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(content, &exported), content);
        const auto it = exported.attributes().find(attribute);
        if (replication) {
            UNIT_ASSERT_C(it != exported.attributes().end(), content);
            UNIT_ASSERT_VALUES_EQUAL(it->second, replicationConsumer);
        } else {
            UNIT_ASSERT_C(it == exported.attributes().end(), content);
        }

        TestImport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_prefix: "Topic_0"
                    destination_path: "/MyRoot/RestoredTopic"
                }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);
        TestGetImport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const auto restored = DescribePath(Runtime(), "/MyRoot/RestoredTopic");
        const auto& consumers = restored.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().GetConsumers();
        UNIT_ASSERT_VALUES_EQUAL(consumers.size(), 2);
        ui32 replicationConsumers = 0;
        for (const auto& restoredConsumer : consumers) {
            if (restoredConsumer.GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION) {
                ++replicationConsumers;
                UNIT_ASSERT_VALUES_EQUAL(restoredConsumer.GetName(), replicationConsumer);
            } else {
                UNIT_ASSERT_C(restoredConsumer.GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_STREAMING,
                    restoredConsumer.DebugString());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(replicationConsumers, replication ? 1 : 0);
    }

    Y_UNIT_TEST(TopicWriteAvailableExportImport) {
        TestTopicWriteModeExportImport(NKikimrPQ::TPQTabletConfig::WRITE_AVAILABLE);
    }

    Y_UNIT_TEST(TopicWriteUnavailableExportImport) {
        TestTopicWriteModeExportImport(NKikimrPQ::TPQTabletConfig::WRITE_UNAVAILABLE);
    }

    Y_UNIT_TEST(TopicWriteProhibitedExportImport) {
        TestTopicWriteModeExportImport(NKikimrPQ::TPQTabletConfig::WRITE_PROHIBITED);
    }

    Y_UNIT_TEST(TopicWithPermissionsExport) {
      TestTopic(true);
    }

    Y_UNIT_TEST(TopicsExport) {
      TestTopic(false, 5, 4);
    }

    Y_UNIT_TEST(TopicsWithPermissionsExport) {
      TestTopic(true, 5, 4);
    }

    Y_UNIT_TEST_TWIN(SystemViewWithPermissionsExport, InterruptInheritance) {
        Env();
        ui64 txId = 100;

        TestLs(Runtime(), "/MyRoot/.sys/partition_stats", false, NLs::PathExist);

        NACLib::TDiffACL diffACL;
        diffACL.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "user0@builtin");
        if (InterruptInheritance) {
            diffACL.SetInterruptInheritance(true);
        }
        TestModifyACL(Runtime(), ++txId, "/MyRoot/.sys", "partition_stats", diffACL.SerializeAsString(), "user0@builtin");
        Env().TestWaitNotification(Runtime(), txId);

        auto exportRequest = NDescUT::TExportRequest(S3Port(), {
            R"(
                items {
                    source_path: "/MyRoot/.sys/partition_stats"
                    destination_prefix: "/partition_stats"
                }
            )",
        });

        TestExport(Runtime(), ++txId, "/MyRoot", exportRequest.GetRequest());
        Env().TestWaitNotification(Runtime(), txId);

        TestGetExport(Runtime(), txId, "/MyRoot");

        UNIT_ASSERT(HasS3File("/partition_stats/system_view.pb"));
        UNIT_ASSERT(HasS3File("/partition_stats/permissions.pb"));
        UNIT_ASSERT(HasS3File("/partition_stats/metadata.json"));

        const auto sysviewDesc = GetS3FileContent("/partition_stats/system_view.pb");
        const auto sysviewDescExpected = "sys_view_id: 1\nsys_view_name: \"partition_stats\"\n";
        UNIT_ASSERT_EQUAL_C(
            sysviewDesc, sysviewDescExpected,
            TStringBuilder() << "\nExpected:\n\n" << sysviewDescExpected << "\n\nActual:\n\n" << sysviewDesc);

        const auto permissions = GetS3FileContent("/partition_stats/permissions.pb");
        CheckPermissions(permissions, CreateProtoComparator(Sprintf(R"(
            actions {
              change_owner: "user0@builtin"
            }
            actions {
              grant {
                subject: "user0@builtin"
                permission_names: "ydb.generic.use"
              }
            }
            %s
        )", InterruptInheritance ? "interrupt_inheritance: true" : "")));
    }

    Y_UNIT_TEST(SystemViewExportIcb) {
        Env();
        ui64 txId = 100;

        auto& controls = Runtime().GetAppData().Icb->BackupControls.S3Controls;
        UNIT_ASSERT_VALUES_EQUAL(controls.EnableSysViewPermissionsExport.AtomicLoad()->Get(), 1);
        TControlBoard::SetValue(0, controls.EnableSysViewPermissionsImport);

        const auto request = NDescUT::TExportRequest(S3Port(), {
            R"(
                items {
                    source_path: "/MyRoot/.sys/partition_stats"
                    destination_prefix: "/partition_stats"
                }
            )",
        });

        TControlBoard::SetValue(0, controls.EnableSysViewPermissionsExport);
        TestExport(Runtime(), ++txId, "/MyRoot", request.GetRequest(), "", "", Ydb::StatusIds::BAD_REQUEST);

        TControlBoard::SetValue(1, controls.EnableSysViewPermissionsExport);
        TestExport(Runtime(), ++txId, "/MyRoot", request.GetRequest());
        Env().TestWaitNotification(Runtime(), txId);
        TestGetExport(Runtime(), txId, "/MyRoot");
        UNIT_ASSERT(HasS3File("/partition_stats/system_view.pb"));

        TControlBoard::SetValue(0, controls.EnableSysViewPermissionsExport);
        TestExport(Runtime(), ++txId, "/MyRoot", request.GetRequest(), "", "", Ydb::StatusIds::BAD_REQUEST);
    }

    Y_UNIT_TEST(ExportTableWithUniqueIndex) {
      Env();
      ui64 txId = 100;

      TestCreateIndexedTable(Runtime(), ++txId, "/MyRoot", R"(
          TableDescription {
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
          }
          IndexDescription {
            Name: "ByValue"
            KeyColumnNames: ["value"]
            Type: EIndexTypeGlobalUnique
          }
      )");
      Env().TestWaitNotification(Runtime(), txId);

      TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
          ExportToS3Settings {
            endpoint: "localhost:%d"
            scheme: HTTP
            items {
              source_path: "/MyRoot/Table"
              destination_prefix: ""
            }
          }
      )", S3Port()));
      Env().TestWaitNotification(Runtime(), txId);

      TestDescribeResult(DescribePrivatePath(Runtime(), "/MyRoot/Table/ByValue"),
            {NLs::PathExist,
             NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalUnique),
             NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
             NLs::IndexKeys({"value"})});
    }

    Y_UNIT_TEST(DecimalOutOfRange) {
        EnvOptions().DisableStatsBatching(true);
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Decimal" }
                KeyColumnNames: ["key"]
            )");
        Env().TestWaitNotification(Runtime(), txId);

        // Write a normal decimal value
        // 10.0^13-1 (scale 9) = 0x21e19e0c9ba76a53600
        {
            ui64 key = 1u;
            std::pair<ui64, i64> value = { 0x19e0c9ba76a53600ULL, 0x21eULL };
            UploadRow(Runtime(), "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(key)}, {TCell::Make(value)});
        }
        // Write a decimal value that is out of range for precision 22
        // 10.0^13 (scale 9) = 10^22 = 0x21e19e0c9bab2400000
        {
            ui64 key = 2u;
            std::pair<ui64, i64> value = { 0x19e0c9bab2400000ULL, 0x21eULL };
            UploadRow(Runtime(), "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(key)}, {TCell::Make(value)});
        }

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table1"
                destination_prefix: "Backup1"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);

        TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        UNIT_ASSERT(HasS3File("/Backup1/metadata.json"));
        UNIT_ASSERT(HasS3File("/Backup1/data_00.csv"));
        UNIT_ASSERT_STRINGS_EQUAL(GetS3FileContent("/Backup1/data_00.csv"),
            "1,9999999999999\n"
            "2,10000000000000\n");

        TestImport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Backup1"
                destination_path: "/MyRoot/Table2"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);

        TestGetImport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table2"
                destination_prefix: "Backup2"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);

        TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        // Note: out-of-range values are restored as inf
        UNIT_ASSERT(HasS3File("/Backup2/metadata.json"));
        UNIT_ASSERT(HasS3File("/Backup2/data_00.csv"));
        UNIT_ASSERT_STRINGS_EQUAL(GetS3FileContent("/Backup2/data_00.csv"),
            "1,9999999999999\n"
            "2,inf\n");
    }

    Y_UNIT_TEST(CorruptedDecimalValue) {
        EnvOptions().DisableStatsBatching(true);
        Env(); // Init test env
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Decimal" }
                KeyColumnNames: ["key"]
            )");
        Env().TestWaitNotification(Runtime(), txId);

        // Write a decimal value that is way out of range for max precision 35
        // 10^38 = 0x4b3b4ca85a86c47a098a224000000000
        {
            ui64 key = 1u;
            std::pair<ui64, i64> value = { 0x098a224000000000ULL, 0x4b3b4ca85a86c47aULL };
            UploadRow(Runtime(), "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(key)}, {TCell::Make(value)});
        }

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table1"
                destination_prefix: "Backup1"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);

        TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    void IndexMaterialization(TTestEnv& env, TTestBasicRuntime& runtime, TS3Mock& s3Mock, ui16 s3Port, bool enabled, const TString& indexDesc) {
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "embedding" Type: "String" }
              Columns { Name: "prefix" Type: "String" }
              Columns { Name: "value" Type: "Utf8" }
              Columns { Name: "json" Type: "Json" }
              KeyColumnNames: ["key"]
            }
            %s
        )", indexDesc.c_str()));
        env.TestWaitNotification(runtime, txId);

        const auto expectedStatus = enabled ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::PRECONDITION_FAILED;
        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              include_index_data: true
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", s3Port), "", "", expectedStatus);

        if (!enabled) {
            return;
        }

        env.TestWaitNotification(runtime, txId);

        auto desc = DescribePrivatePath(runtime, "/MyRoot/Table/index");
        const auto& tableIndex = desc.GetPathDescription().GetTableIndex();
        const auto indexType = tableIndex.GetType();
        const TVector<TString> indexColumns(tableIndex.GetKeyColumnNames().begin(), tableIndex.GetKeyColumnNames().end());

        const auto checkMarker = [&](const TString& key) {
            const auto* content = s3Mock.GetData().FindPtr(key);
            UNIT_ASSERT_C(content, key);
            const auto marker = ParseCompletionMarker(*content);
            UNIT_ASSERT_VALUES_EQUAL_C(marker["export_id"].GetString(), ToString(txId), key);
        };
        checkMarker("/data_complete.json");
        checkMarker("/export_complete.json");
        const bool materialized = indexType != NKikimrSchemeOp::EIndexTypeGlobalAsync;
        const auto metadata = NBackup::TMetadata::Deserialize(s3Mock.GetData().at("/metadata.json"));
        UNIT_ASSERT(metadata.GetIndexes());
        UNIT_ASSERT_VALUES_EQUAL(metadata.GetIndexes()->empty(), !materialized);
        for (const auto implTable : NTableIndex::GetImplTables(indexType, indexColumns)) {
            const TString prefix = TStringBuilder() << "/index/" << implTable << "/";
            if (materialized) {
                UNIT_ASSERT(s3Mock.GetData().FindPtr(prefix + "scheme.pb"));
                checkMarker(prefix + "data_complete.json");
            } else {
                for (const auto& [key, value] : s3Mock.GetData()) {
                    UNIT_ASSERT_C(!key.StartsWith(prefix), key);
                }
            }
        }

        // Round-trip: import back and verify impl tables exist on the imported table.
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/TableImported"
              }
              index_population_mode: INDEX_POPULATION_MODE_IMPORT
            }
        )", s3Port));
        env.TestWaitNotification(runtime, txId);
        const auto importResult = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_C(importResult.GetResponse().GetEntry().GetIssues().empty(), importResult.GetResponse().GetEntry().DebugString());

        const TString importedIndexPath = "/MyRoot/TableImported/index";
        TestDescribeResult(DescribePrivatePath(runtime, importedIndexPath), {
            NLs::PathExist,
            NLs::IndexType(indexType),
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
        });
        for (const auto& implTable : NTableIndex::GetImplTables(indexType, indexColumns)) {
            TestDescribeResult(
                DescribePrivatePath(runtime, TStringBuilder() << importedIndexPath << "/" << implTable),
                {NLs::PathExist, NLs::IsTable});
        }
    }

    void DoTestIndexMaterializationFulltext(TTestEnv& env, TTestBasicRuntime& runtime, TS3Mock& s3Mock, ui16 s3Port, const TString& indexType) {
        IndexMaterialization(env, runtime, s3Mock, s3Port, true, Sprintf(R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
              Type: %s
              FulltextIndexDescription {
                Settings {
                  columns: {
                    column: "value"
                    analyzers: {
                      tokenizer: STANDARD
                      use_filter_lowercase: true
                    }
                  }
                }
              }
            }
        )", indexType.c_str()));
    }

    void DoTestIndexMaterializationJson(TTestEnv& env, TTestBasicRuntime& runtime, TS3Mock& s3Mock, ui16 s3Port, bool compact) {
        auto indexType = compact ? "EIndexTypeGlobalJsonCompact" : "EIndexTypeGlobalJson";
        IndexMaterialization(env, runtime, s3Mock, s3Port, true, Sprintf(R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["json"]
              Type: %s
            }
        )", indexType));
    }

    Y_UNIT_TEST(IndexMaterializationDisabled) {
        EnvOptions().EnableIndexMaterialization(false);
        IndexMaterialization(Env(), Runtime(), S3Mock(), S3Port(), false, R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
            }
        )");
    }

    Y_UNIT_TEST(IndexMaterialization) {
        EnvOptions().EnableIndexMaterialization(true);
        IndexMaterialization(Env(), Runtime(), S3Mock(), S3Port(), true, R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
            }
        )");
    }

    Y_UNIT_TEST(IndexMaterializationGlobal) {
        EnvOptions().EnableIndexMaterialization(true);
        IndexMaterialization(Env(), Runtime(), S3Mock(), S3Port(), true, R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
              Type: EIndexTypeGlobal
            }
        )");
    }

    Y_UNIT_TEST(IndexMaterializationGlobalAsync) {
        EnvOptions().EnableIndexMaterialization(true);
        IndexMaterialization(Env(), Runtime(), S3Mock(), S3Port(), true, R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
              Type: EIndexTypeGlobalAsync
            }
        )");
    }

    void AsyncIndexExport(TTestEnv& env, TTestBasicRuntime& runtime, TS3Mock& s3Mock, ui16 port, bool encrypted, bool syncIndex) {
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableEncryptedExport(true);
        const TString syncIndexDesc = syncIndex ? R"(
            IndexDescription {
              Name: "z_sync"
              KeyColumnNames: ["value"]
              Type: EIndexTypeGlobal
            }
        )" : "";
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "a_async"
              KeyColumnNames: ["value"]
              Type: EIndexTypeGlobalAsync
            }
            %s
        )", syncIndexDesc.c_str()));
        env.TestWaitNotification(runtime, txId);

        const TString encryptionSettings = encrypted ? R"(
            encryption_settings {
              encryption_algorithm: "AES-128-GCM"
              symmetric_key { key: "0123456789012345" }
            }
        )" : "";
        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              include_index_data: true
              source_path: "/MyRoot"
              destination_prefix: "Backup"
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: "Table"
              }
              %s
            }
        )", port, encryptionSettings.c_str()));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const auto readFile = [&](const TString& name) {
            const auto& content = s3Mock.GetData().at("/Backup/Table/" + name + (encrypted ? ".enc" : ""));
            if (!encrypted) {
                return content;
            }
            const auto [data, iv] = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                NBackup::TEncryptionKey("0123456789012345"), TBuffer(content.data(), content.size()));
            return TString(data.Data(), data.Size());
        };

        // Keep index definitions, but only list and upload the synchronous index data.
        Ydb::Table::CreateTableRequest scheme;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(readFile("scheme.pb"), &scheme));
        UNIT_ASSERT_VALUES_EQUAL(scheme.indexes_size(), syncIndex ? 2 : 1);
        const auto metadata = NBackup::TMetadata::Deserialize(readFile("metadata.json"));
        UNIT_ASSERT(metadata.GetIndexes());
        UNIT_ASSERT_VALUES_EQUAL(metadata.GetIndexes()->size(), syncIndex ? 1 : 0);
        if (syncIndex) {
            const auto& index = metadata.GetIndexes()->front();
            UNIT_ASSERT_VALUES_EQUAL(index.ImplTablePrefix, "z_sync/indexImplTable");
            UNIT_ASSERT_VALUES_EQUAL(index.ExportPrefix, encrypted ? "001" : "z_sync/indexImplTable");
            readFile(index.ExportPrefix + "/scheme.pb");
        }
        for (const auto& [key, value] : s3Mock.GetData()) {
            UNIT_ASSERT_C(!key.StartsWith("/Backup/Table/a_async/") && !key.StartsWith("/Backup/Table/002/"), key);
            if (!syncIndex) {
                UNIT_ASSERT_C(!key.StartsWith("/Backup/Table/001/"), key);
            }
        }

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              index_population_mode: INDEX_POPULATION_MODE_IMPORT
              source_prefix: "Backup"
              destination_path: "/MyRoot/Restored"
              %s
            }
        )", port, encryptionSettings.c_str()));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Restored/Table/a_async"), {
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalAsync),
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
        });
        if (syncIndex) {
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Restored/Table/z_sync"), {
                NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
            });
        }
    }

    Y_UNIT_TEST(IndexMaterializationMixed) {
        EnvOptions().EnableIndexMaterialization(true);
        AsyncIndexExport(Env(), Runtime(), S3Mock(), S3Port(), false, true);
    }

    Y_UNIT_TEST(IndexMaterializationAsyncEncrypted) {
        EnvOptions().EnableIndexMaterialization(true);
        AsyncIndexExport(Env(), Runtime(), S3Mock(), S3Port(), true, false);
    }

    Y_UNIT_TEST(IndexMaterializationGlobalVectorKmeansTree) {
        EnvOptions().EnableIndexMaterialization(true);
        IndexMaterialization(Env(), Runtime(), S3Mock(), S3Port(), true, R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["embedding"]
              Type: EIndexTypeGlobalVectorKmeansTree
              VectorIndexKmeansTreeDescription {
                Settings {
                  settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                  }
                  clusters: 4
                  levels: 5
                }
              }
            }
        )");
    }

    Y_UNIT_TEST(IndexMaterializationGlobalVectorKmeansTreePrefix) {
        EnvOptions().EnableIndexMaterialization(true);
        IndexMaterialization(Env(), Runtime(), S3Mock(), S3Port(), true, R"(
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["prefix", "embedding"]
              Type: EIndexTypeGlobalVectorKmeansTree
              VectorIndexKmeansTreeDescription {
                Settings {
                  settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_FLOAT
                    vector_dimension: 1024
                  }
                  clusters: 4
                  levels: 5
                }
              }
            }
        )");
    }

    Y_UNIT_TEST(IndexMaterializationGlobalFulltext) {
        EnvOptions().EnableIndexMaterialization(true).EnableCompactFulltextIndex(false);
        DoTestIndexMaterializationFulltext(Env(), Runtime(), S3Mock(), S3Port(), "EIndexTypeGlobalFulltextPlain");
    }

    Y_UNIT_TEST(IndexMaterializationGlobalFulltextCompact) {
        EnvOptions().EnableIndexMaterialization(true).EnableCompactFulltextIndex(true);
        DoTestIndexMaterializationFulltext(Env(), Runtime(), S3Mock(), S3Port(), "EIndexTypeGlobalFulltextCompact");
    }

    Y_UNIT_TEST(IndexMaterializationGlobalFulltextRelevance) {
        EnvOptions().EnableIndexMaterialization(true).EnableCompactFulltextIndex(false);
        DoTestIndexMaterializationFulltext(Env(), Runtime(), S3Mock(), S3Port(), "EIndexTypeGlobalFulltextRelevance");
    }

    Y_UNIT_TEST(IndexMaterializationGlobalFulltextCompactRelevance) {
        EnvOptions().EnableIndexMaterialization(true).EnableCompactFulltextIndex(true);
        DoTestIndexMaterializationFulltext(Env(), Runtime(), S3Mock(), S3Port(), "EIndexTypeGlobalFulltextCompactRelevance");
    }

    // The backup is made with EnableCompactFulltextIndex=true, but is restored into a database
    // where the flag is false. The fulltext index type is not stored in the backup: it is
    // re-derived from the target database flag, so the restored index must be non-compact while
    // the materialized index data is still loaded from the backup. The SchemeShard must survive
    // this mismatch (no crash).
    void IndexMaterializationCompactFlagMismatch(
        TTestEnv& env, TTestBasicRuntime& runtime, TS3Mock& s3Mock, ui16 s3Port,
        bool withRelevance, bool withRowId)
    {
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NLog::PRI_TRACE);

        ui64 txId = 100;
        auto expectedIndexType = withRelevance
            ? NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance
            : NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "%s" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
              Type: %s
              FulltextIndexDescription {
                Settings {
                  columns: {
                    column: "value"
                    analyzers: {
                      tokenizer: STANDARD
                      use_filter_lowercase: true
                    }
                  }
                }
              }
            }
        )", withRowId ? "String" : "Uint64", withRelevance ? "EIndexTypeGlobalFulltextCompactRelevance" : "EIndexTypeGlobalFulltextCompact"));
        env.TestWaitNotification(runtime, txId);

        // Backup made with the compact flag on.
        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              include_index_data: true
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", s3Port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        // Sanity check: the backup was made with the compact flag on, so it contains the
        // compact index impl tables.
        const TVector<TString> indexColumns{"value"};
        const auto srcIndexType = DescribePrivatePath(runtime, "/MyRoot/Table/index")
            .GetPathDescription().GetTableIndex().GetType();
        for (const auto& implTable : NTableIndex::GetImplTables(srcIndexType, indexColumns)) {
            UNIT_ASSERT_C(s3Mock.GetData().FindPtr(TStringBuilder() << "/index/" << implTable << "/scheme.pb"),
                "backup must contain the compact impl table " << implTable);
        }

        // Restore into a database without the compact flag: flip the flag and reboot the
        // SchemeShard so that it re-reads it.
        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(false);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/TableImported"
              }
              index_population_mode: INDEX_POPULATION_MODE_IMPORT
            }
        )", s3Port));
        env.TestWaitNotification(runtime, txId);
        const auto importResult = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        // The mismatch must not fail the import: the index is not restored but built from the
        // restored table data, and the reason is reported in the import issues.
        TString importIssues;
        for (const auto& issue : importResult.GetResponse().GetEntry().GetIssues()) {
            importIssues += issue.message();
            importIssues += "\n";
        }
        UNIT_ASSERT_STRING_CONTAINS_C(importIssues, "it will be built from the table data",
            "expected the built-index issue, got:\n" << importIssues);

        const TString importedIndexPath = "/MyRoot/TableImported/index";
        TestDescribeResult(DescribePrivatePath(runtime, importedIndexPath), {
            NLs::PathExist,
            NLs::IndexType(expectedIndexType),
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
        });

        for (const auto& implTable : NTableIndex::GetImplTables(expectedIndexType, indexColumns)) {
            TestDescribeResult(
                DescribePrivatePath(runtime, TStringBuilder() << importedIndexPath << "/" << implTable),
                {NLs::PathExist, NLs::IsTable});
        }
    }

    Y_UNIT_TEST(IndexMaterializationGlobalFulltextCompactBackupToNonCompactDb) {
        EnvOptions().EnableIndexMaterialization(true).EnableCompactFulltextIndex(true);
        IndexMaterializationCompactFlagMismatch(Env(), Runtime(), S3Mock(), S3Port(), false, false);
    }

    Y_UNIT_TEST(IndexMaterializationGlobalFulltextCompactRelevanceBackupToNonCompactDb) {
        EnvOptions().EnableIndexMaterialization(true).EnableCompactFulltextIndex(true);
        IndexMaterializationCompactFlagMismatch(Env(), Runtime(), S3Mock(), S3Port(), true, false);
    }

    Y_UNIT_TEST(IndexMaterializationGlobalFulltextCompactRelevanceRowidBackupToNonCompactDb) {
        EnvOptions().EnableIndexMaterialization(true).EnableCompactFulltextIndex(true);
        IndexMaterializationCompactFlagMismatch(Env(), Runtime(), S3Mock(), S3Port(), true, true);
    }

    Y_UNIT_TEST(IndexMaterializationGlobalJson) {
        EnvOptions().EnableIndexMaterialization(true).EnableCompactFulltextIndex(false);
        DoTestIndexMaterializationJson(Env(), Runtime(), S3Mock(), S3Port(), false);
    }

    Y_UNIT_TEST(IndexMaterializationGlobalJsonCompact) {
        EnvOptions().EnableIndexMaterialization(true).EnableCompactFulltextIndex(true);
        DoTestIndexMaterializationJson(Env(), Runtime(), S3Mock(), S3Port(), true);
    }

    Y_UNIT_TEST(IndexMaterializationTwoTables) {
        EnvOptions().EnableIndexMaterialization(true);
        auto& env = Env();
        auto& runtime = Runtime();
        ui64 txId = 100;

        for (const auto tableName : {"Table1", "Table2"}) {
            TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableDescription {
                  Name: "%s"
                  Columns { Name: "key" Type: "Uint32" }
                  Columns { Name: "value" Type: "Utf8" }
                  KeyColumnNames: ["key"]
                }
                IndexDescription {
                  Name: "index"
                  KeyColumnNames: ["value"]
                }
            )", tableName));
            env.TestWaitNotification(runtime, txId);
        }

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              include_index_data: true
              items {
                source_path: "/MyRoot/Table1"
                destination_prefix: "table1"
              }
              items {
                source_path: "/MyRoot/Table2"
                destination_prefix: "table2"
              }
            }
        )", S3Port()));

        env.TestWaitNotification(runtime, txId);
        CheckHasAllS3Files({
            "/table1/data_complete.json",
            "/table1/index/indexImplTable/data_complete.json",
            "/table2/data_complete.json",
            "/table2/index/indexImplTable/data_complete.json",
            "/export_complete.json",
        });
    }

    Y_UNIT_TEST(ReplicationExportLegacyAvailabilityPeriod) {
        TestLegacyReplicationAvailabilityPeriod(false);
    }

    Y_UNIT_TEST(ReplicationExportInvalidAvailabilityPeriod) {
        TestLegacyReplicationAvailabilityPeriod(true);
    }

    Y_UNIT_TEST(ReplicationExportWithStaticCredentials) {
        TString scheme = R"(
            Name: "Replication"
            Config {
                SrcConnectionParams {
                    Endpoint: "localhost:2135"
                    Database: "/MyRoot"
                    StaticCredentials {
                        User: "user"
                        Password: "pwd"
                        PasswordSecretName: "pwd-secret-name"
                    }
                }
                Specific {
                    Targets {
                        SrcPath: "/MyRoot/Table1"
                        DstPath: "/MyRoot/Table1Replica"
                    }
                }
            }
        )";
        // As passwords are not backuped
        TString expected = R"(-- database: "/MyRoot"
-- backup root: "/MyRoot"
CREATE ASYNC REPLICATION `Replication`
FOR
  `/MyRoot/Table1` AS `/MyRoot/Table1Replica`
WITH (
  CONNECTION_STRING = 'grpc://localhost:2135/?database=/MyRoot',
  USER = 'user',
  PASSWORD_SECRET_NAME = 'pwd-secret-name',
  AVAILABILITY_PERIOD = 'UNLIMITED',
  CONSISTENCY_LEVEL = 'Row'
);)";
        TestReplication(scheme, expected);
    }

    Y_UNIT_TEST(ReplicationExportWithOAuthCredentials) {
        TString scheme = R"(
            Name: "Replication"
            Config {
                SrcConnectionParams {
                    Endpoint: "localhost:2135"
                    Database: "/MyRoot"
                    OAuthToken {
                        Token: "super-secret-token"
                        TokenSecretName: "token-secret-name"
                    }
                }
                Specific {
                    Targets {
                        SrcPath: "/MyRoot/Table1"
                        DstPath: "/MyRoot/Table1Replica"
                    }
                }
            }
        )";
        // As OAuth tokens are not backuped
        TString expected = R"(-- database: "/MyRoot"
-- backup root: "/MyRoot"
CREATE ASYNC REPLICATION `Replication`
FOR
  `/MyRoot/Table1` AS `/MyRoot/Table1Replica`
WITH (
  CONNECTION_STRING = 'grpc://localhost:2135/?database=/MyRoot',
  TOKEN_SECRET_NAME = 'token-secret-name',
  AVAILABILITY_PERIOD = 'UNLIMITED',
  CONSISTENCY_LEVEL = 'Row'
);)";
        TestReplication(scheme, expected);
    }

    Y_UNIT_TEST(ReplicationExportMultipleItems) {
        TString scheme = R"(
            Name: "Replication"
            Config {
                SrcConnectionParams {
                    Endpoint: "localhost:2135"
                    Database: "/MyRoot"
                }
                Specific {
                    Targets {
                        SrcPath: "/MyRoot/Table1"
                        DstPath: "/MyRoot/Table1Replica"
                    }
                    Targets {
                        SrcPath: "/MyRoot/Table2"
                        DstPath: "/MyRoot/Table2Replica"
                    }
                    Targets {
                        SrcPath: "/MyRoot/Table3"
                        DstPath: "/MyRoot/Table3Replica"
                    }
                }
            }
        )";
        TString expected = R"(-- database: "/MyRoot"
-- backup root: "/MyRoot"
CREATE ASYNC REPLICATION `Replication`
FOR
  `/MyRoot/Table1` AS `/MyRoot/Table1Replica`,
  `/MyRoot/Table2` AS `/MyRoot/Table2Replica`,
  `/MyRoot/Table3` AS `/MyRoot/Table3Replica`
WITH (
  CONNECTION_STRING = 'grpc://localhost:2135/?database=/MyRoot',
  AVAILABILITY_PERIOD = 'UNLIMITED',
  CONSISTENCY_LEVEL = 'Row'
);)";
        TestReplication(scheme, expected);
    }

    Y_UNIT_TEST(ReplicationExportGlobalConsistency) {
        TString scheme = R"(
            Name: "Replication"
            Config {
                AvailabilityPeriod { Duration { seconds: 7201 nanos: 1 } }
                SrcConnectionParams {
                    Endpoint: "localhost:2135"
                    Database: "/MyRoot"
                }
                ConsistencySettings {
                    Global {
                        CommitIntervalMilliSeconds: 17000
                    }
                }
                Specific {
                    Targets {
                        SrcPath: "/MyRoot/Table1"
                        DstPath: "/MyRoot/Table1Replica"
                    }
                }
            }
        )";
        TString expected = R"(-- database: "/MyRoot"
-- backup root: "/MyRoot"
CREATE ASYNC REPLICATION `Replication`
FOR
  `/MyRoot/Table1` AS `/MyRoot/Table1Replica`
WITH (
  CONNECTION_STRING = 'grpc://localhost:2135/?database=/MyRoot',
  AVAILABILITY_PERIOD = Interval('PT7201.001S'),
  CONSISTENCY_LEVEL = 'Global',
  COMMIT_INTERVAL = Interval('PT17S')
);)";
        TestReplication(scheme, expected);
    }

    Y_UNIT_TEST(ReplicatedTableExport) {
        Env();
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
            ReplicationConfig {
                Mode: REPLICATION_MODE_READ_ONLY
            }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TestDescribeResult(DescribePath(Runtime(), "/MyRoot/Table"), {
            NLs::ReplicationMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY),
            NLs::UserAttrsEqual({{"__async_replica", "true"}}),
        });

        TString request = Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_path: "/MyRoot/Table"
                    destination_prefix: "Table"
                }
            }
        )", S3Port());

        TestExport(Runtime(), ++txId, "/MyRoot", request, "", "", Ydb::StatusIds::BAD_REQUEST);
        TestGetExport(Runtime(), txId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(TransferExportNoConnString) {
        auto lambda = "PRAGMA OrderedColumns;$transformation_lambda = ($msg) -> { return [ <| partition: $msg._partition, offset: $msg._offset, message: CAST($msg._data AS Utf8) |> ]; };$__ydb_transfer_lambda = $transformation_lambda;";

        TString scheme = Sprintf(R"(
            Name: "Transfer"
            Config {
                TransferSpecific {
                    Target {
                        SrcPath: "/MyRoot/Topic_0"
                        DstPath: "/MyRoot/Table"
                        TransformLambda: "%s"
                    }
                }
            }
        )", lambda);
        TString expected = R"(-- database: "/MyRoot"
-- backup root: "/MyRoot"
$transformation_lambda = ($msg) -> { return [ <| partition: $msg._partition, offset: $msg._offset, message: CAST($msg._data AS Utf8) |> ]; };

CREATE TRANSFER `Transfer`
FROM `/MyRoot/Topic_0` TO `/MyRoot/Table` USING $transformation_lambda
WITH (
  CONNECTION_STRING = 'grpc:///?database=',
  BATCH_SIZE_BYTES = 8388608,
  FLUSH_INTERVAL = Interval('PT60S')
);)";
        TestTransfer(scheme, expected);
    }

    Y_UNIT_TEST(TransferExportWithConnString) {
        auto lambda = "PRAGMA OrderedColumns;$transformation_lambda = ($msg) -> { return [ <| partition: $msg._partition, offset: $msg._offset, message: CAST($msg._data AS Utf8) |> ]; };$__ydb_transfer_lambda = $transformation_lambda;";

        TString scheme = Sprintf(R"(
            Name: "Transfer"
            Config {
                SrcConnectionParams {
                    Endpoint: "localhost:2135"
                    Database: "/MyRoot"
                }
                TransferSpecific {
                    Target {
                        SrcPath: "/MyRoot/Topic_0"
                        DstPath: "/MyRoot/Table"
                        TransformLambda: "%s"
                    }
                }
            }
        )", lambda);
        TString expected = R"(-- database: "/MyRoot"
-- backup root: "/MyRoot"
$transformation_lambda = ($msg) -> { return [ <| partition: $msg._partition, offset: $msg._offset, message: CAST($msg._data AS Utf8) |> ]; };

CREATE TRANSFER `Transfer`
FROM `/MyRoot/Topic_0` TO `/MyRoot/Table` USING $transformation_lambda
WITH (
  CONNECTION_STRING = 'grpc://localhost:2135/?database=/MyRoot',
  BATCH_SIZE_BYTES = 8388608,
  FLUSH_INTERVAL = Interval('PT60S')
);)";
        TestTransfer(scheme, expected);
    }

    Y_UNIT_TEST(TransferExportWithConsumer) {
        auto lambda = "PRAGMA OrderedColumns;$transformation_lambda = ($msg) -> { return [ <| partition: $msg._partition, offset: $msg._offset, message: CAST($msg._data AS Utf8) |> ]; };$__ydb_transfer_lambda = $transformation_lambda;";

        TString scheme = Sprintf(R"(
            Name: "Transfer"
            Config {
                TransferSpecific {
                    Target {
                        SrcPath: "/MyRoot/Topic_0"
                        DstPath: "/MyRoot/Table"
                        TransformLambda: "%s"
                        ConsumerName: "consumerName"
                    }
                }
            }
        )", lambda);
        TString expected = R"(-- database: "/MyRoot"
-- backup root: "/MyRoot"
$transformation_lambda = ($msg) -> { return [ <| partition: $msg._partition, offset: $msg._offset, message: CAST($msg._data AS Utf8) |> ]; };

CREATE TRANSFER `Transfer`
FROM `/MyRoot/Topic_0` TO `/MyRoot/Table` USING $transformation_lambda
WITH (
  CONNECTION_STRING = 'grpc:///?database=',
  CONSUMER = 'consumerName',
  BATCH_SIZE_BYTES = 8388608,
  FLUSH_INTERVAL = Interval('PT60S')
);)";
        TestTransfer(scheme, expected);
    }

    Y_UNIT_TEST(TopicExportWithAllFields) {
        EnvOptions().EnablePermissionsExport(true).EnablePqBilling(true);
        Env();
        ui64 txId = 100;
        TString topicProto = R"(
            Name: "topic_full_test"
            TotalGroupCount: 3
            PartitionPerTablet: 3
            PQTabletConfig {
                RequireAuthRead: false
                RequireAuthWrite: false
                WriteMode: WRITE_PROHIBITED
                AbcId: 123
                AbcSlug: "abc_slug"
                FederationAccount: "federation_account"
                EnableCompactification: false
                TimestampType: "LogAppendTime"
                ContentBasedDeduplication: true
                PartitionConfig {
                    LifetimeSeconds: 12
                    StorageLimitBytes: 104857600
                    WriteSpeedInBytesPerSecond: 1024
                    BurstSize: 2048
                    MaxSizeInPartition: 10
                    SourceIdLifetimeSeconds: 14
                    SourceIdMaxCounts: 10000000
                }
                Codecs {
                    Ids: 0
                    Ids: 1
                    Ids: 2
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
                PartitionStrategy {
                    MinPartitionCount: 3
                    MaxPartitionCount: 10
                    ScaleThresholdSeconds: 400
                    ScaleUpPartitionWriteSpeedThresholdPercent: 91
                    ScaleDownPartitionWriteSpeedThresholdPercent: 31
                    PartitionStrategyType: CAN_SPLIT
                }
                Consumers {
                    Name: "consumer_1"
                    Important: true
                    Codec {
                        Ids: 0
                        Ids: 1
                    }
                }
                Consumers {
                    Name: "consumer_2"
                    Important: false
                    Codec {
                        Ids: 1
                        Ids: 2
                    }
                }
                Consumers {
                    Name: "consumer_3"
                    Important: false
                    Type: CONSUMER_TYPE_MLP
                    KeepMessageOrder: true
                    DefaultProcessingTimeoutSeconds: 30
                    DefaultDelayMessageTimeMs: 5000
                    DefaultReceiveMessageWaitTimeMs: 3000
                    DeadLetterPolicyEnabled: true
                    DeadLetterPolicy: DEAD_LETTER_POLICY_MOVE
                    MaxProcessingAttempts: 42
                    DeadLetterQueue: "/MyRoot/dlq_for_topic_full_test"
                    Codec {
                        Ids: 0
                        Ids: 1
                        Ids: 2
                    }
                }
            }
        )";

        TestCreatePQGroup(Runtime(), ++txId, "/MyRoot", topicProto);
        Env().TestWaitNotification(Runtime(), txId);

        auto schemeshardId = TTestTxConfig::SchemeShard;
        TString exportRequest = Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/topic_full_test"
                destination_prefix: "topic_export"
              }
            }
        )", S3Port());

        TestExport(Runtime(), schemeshardId, ++txId, "/MyRoot", exportRequest, "", "", Ydb::StatusIds::SUCCESS);
        Env().TestWaitNotification(Runtime(), txId, schemeshardId);
        TestGetExport(Runtime(), schemeshardId, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        auto topicPath = "/topic_export/create_topic.pb";
        UNIT_ASSERT_C(HasS3File(topicPath), "Topic description file should exist");
        auto content = GetS3FileContent(topicPath);

        Ydb::Topic::CreateTopicRequest topicDescription;
        UNIT_ASSERT_C(
            google::protobuf::TextFormat::ParseFromString(content, &topicDescription),
            "Failed to parse topic description from S3"
        );

        const auto& partSettings = topicDescription.partitioning_settings();
        UNIT_ASSERT_VALUES_EQUAL(partSettings.min_active_partitions(), 3);
        UNIT_ASSERT_VALUES_EQUAL(partSettings.max_active_partitions(), 10);

        const auto& autoPartSettings = partSettings.auto_partitioning_settings();
        UNIT_ASSERT_VALUES_EQUAL(autoPartSettings.strategy(), Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_SCALE_UP);

        const auto& writeSpeed = autoPartSettings.partition_write_speed();
        UNIT_ASSERT_VALUES_EQUAL(writeSpeed.stabilization_window().seconds(), 400);
        UNIT_ASSERT_VALUES_EQUAL(writeSpeed.up_utilization_percent(), 91);
        UNIT_ASSERT_VALUES_EQUAL(writeSpeed.down_utilization_percent(), 31);

        UNIT_ASSERT_VALUES_EQUAL(topicDescription.retention_period().seconds(), 12);

        UNIT_ASSERT_VALUES_EQUAL(topicDescription.retention_storage_mb(), 100);

        UNIT_ASSERT_VALUES_EQUAL(topicDescription.supported_codecs().codecs_size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(topicDescription.supported_codecs().codecs(0), 1); // CODEC_RAW
        UNIT_ASSERT_VALUES_EQUAL(topicDescription.supported_codecs().codecs(1), 2); // CODEC_GZIP
        UNIT_ASSERT_VALUES_EQUAL(topicDescription.supported_codecs().codecs(2), 3); // CODEC_LZOP

        UNIT_ASSERT_VALUES_EQUAL(topicDescription.partition_write_speed_bytes_per_second(), 1024);

        UNIT_ASSERT_VALUES_EQUAL(topicDescription.partition_write_burst_bytes(), 2048);

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(topicDescription.metering_mode()),
            static_cast<int>(Ydb::Topic::METERING_MODE_RESERVED_CAPACITY)
        );

        UNIT_ASSERT_VALUES_EQUAL(topicDescription.consumers_size(), 3);

        const auto& consumer1 = topicDescription.consumers(0);
        UNIT_ASSERT_VALUES_EQUAL(consumer1.name(), "consumer_1");
        UNIT_ASSERT_VALUES_EQUAL(consumer1.important(), true);
        UNIT_ASSERT_VALUES_EQUAL(consumer1.supported_codecs().codecs_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(consumer1.supported_codecs().codecs(0), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumer1.supported_codecs().codecs(1), 2);

        const auto& consumer2 = topicDescription.consumers(1);
        UNIT_ASSERT_VALUES_EQUAL(consumer2.name(), "consumer_2");
        UNIT_ASSERT_VALUES_EQUAL(consumer2.important(), false);
        UNIT_ASSERT_VALUES_EQUAL(consumer2.supported_codecs().codecs_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(consumer2.supported_codecs().codecs(0), 2);
        UNIT_ASSERT_VALUES_EQUAL(consumer2.supported_codecs().codecs(1), 3);

        const auto& consumer3 = topicDescription.consumers(2);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.name(), "consumer_3");
        UNIT_ASSERT_VALUES_EQUAL(consumer3.important(), false);
        UNIT_ASSERT(consumer3.has_shared_consumer_type());
        const auto& sharedType = consumer3.shared_consumer_type();
        UNIT_ASSERT_VALUES_EQUAL(sharedType.keep_messages_order(), true);
        UNIT_ASSERT_VALUES_EQUAL(sharedType.receive_message_delay().seconds(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedType.receive_message_wait_time().seconds(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedType.default_processing_timeout().seconds(), 30);
        UNIT_ASSERT(sharedType.has_dead_letter_policy());
        const auto& deadLetterPolicy = sharedType.dead_letter_policy();
        UNIT_ASSERT_VALUES_EQUAL(deadLetterPolicy.enabled(), true);
        UNIT_ASSERT_VALUES_EQUAL(deadLetterPolicy.condition().max_processing_attempts(), 42u);
        UNIT_ASSERT(deadLetterPolicy.has_move_action());
        UNIT_ASSERT_VALUES_EQUAL(deadLetterPolicy.move_action().dead_letter_queue(), "/MyRoot/dlq_for_topic_full_test");
        UNIT_ASSERT_VALUES_EQUAL(consumer3.supported_codecs().codecs_size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.supported_codecs().codecs(0), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.supported_codecs().codecs(1), 2);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.supported_codecs().codecs(2), 3);

        const auto& attrs = topicDescription.attributes();
        UNIT_ASSERT(attrs.size() > 0);

        // RequireAuthRead: false -> _allow_unauthenticated_read: true
        UNIT_ASSERT(attrs.contains("_allow_unauthenticated_read"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_allow_unauthenticated_read"), "true");

        // RequireAuthWrite: false -> _allow_unauthenticated_write: true
        UNIT_ASSERT(attrs.contains("_allow_unauthenticated_write"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_allow_unauthenticated_write"), "true");

        UNIT_ASSERT(attrs.contains("_write_mode"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_write_mode"), "prohibited");

        UNIT_ASSERT(attrs.contains("_abc_id"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_abc_id"), "123");

        UNIT_ASSERT(attrs.contains("_abc_slug"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_abc_slug"), "abc_slug");

        UNIT_ASSERT(attrs.contains("_federation_account"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_federation_account"), "federation_account");

        UNIT_ASSERT(attrs.contains("_timestamp_type"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_timestamp_type"), "LogAppendTime");

        UNIT_ASSERT(attrs.contains("_partitions_per_tablet"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_partitions_per_tablet"), "3");

        UNIT_ASSERT(attrs.contains("_max_partition_storage_size"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_max_partition_storage_size"), "10");

        // SourceIdLifetimeSeconds: 14 -> message_group_seqno_retention_period_ms: 14000
        UNIT_ASSERT(attrs.contains("_message_group_seqno_retention_period_ms"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_message_group_seqno_retention_period_ms"), "14000");

        UNIT_ASSERT(attrs.contains("_max_partition_message_groups_seqno_stored"));
        UNIT_ASSERT_VALUES_EQUAL(attrs.at("_max_partition_message_groups_seqno_stored"), "10000000");

        auto permissionsPath = "/topic_export/permissions.pb";
        UNIT_ASSERT_C(HasS3File(permissionsPath), "Permissions file should exist");
    }

    Y_UNIT_TEST(ExternalDataSourceAuthNone) {
        TString scheme = R"(
            Name: "DataSource"
            SourceType: "ObjectStorage"
            Location: "https://s3.cloud.net/bucket"
            Auth {
                None {}
            }
        )";

        TVector<TString> expectedProperties = {
            "SOURCE_TYPE = 'ObjectStorage'",
            "LOCATION = 'https://s3.cloud.net/bucket'",
            "AUTH_METHOD = 'NONE'",
        };

        TestExternalDataSource(scheme, expectedProperties);
    }

    Y_UNIT_TEST(ExternalDataSourceAuthBasic) {
        TString scheme = R"(
            Name: "DataSource"
            SourceType: "ClickHouse"
            Location: "https://clickhousedb.net"
            Auth {
                Basic {
                    Login: "my_login",
                    PasswordSecretName: "password_secret"
                }
            }
            Properties {
                Properties {
                    key: "database_name",
                    value: "clickhouse"
                }
                Properties {
                    key: "protocol",
                    value: "NATIVE"
                }
                Properties {
                    key: "use_tls",
                    value: "TRUE"
                }
            }
        )";

        TVector<TString> expectedProperties = {
            "SOURCE_TYPE = 'ClickHouse'",
            "LOCATION = 'https://clickhousedb.net'",
            "PASSWORD_SECRET_NAME = 'password_secret'",
            "AUTH_METHOD = 'BASIC'",
            "DATABASE_NAME = 'clickhouse'",
            "LOGIN = 'my_login'",
            "PROTOCOL = 'NATIVE'",
            "USE_TLS = 'TRUE'",
        };

        TestExternalDataSource(scheme, expectedProperties);
    }

    Y_UNIT_TEST(ExternalDataSourceAuthAWS) {
        TString scheme = R"(
            Name: "DataSource"
            SourceType: "ObjectStorage"
            Location: "https://s3.cloud.net/bucket"
            Auth {
                Aws {
                    AwsAccessKeyIdSecretName: "id_secret",
                    AwsSecretAccessKeySecretName: "access_secret"
                    AwsRegion: "ru-central-1"
                }
            }
        )";

        TVector<TString> expectedProperties = {
            "SOURCE_TYPE = 'ObjectStorage'",
            "LOCATION = 'https://s3.cloud.net/bucket'",
            "AUTH_METHOD = 'AWS'",
            "AWS_ACCESS_KEY_ID_SECRET_NAME = 'id_secret'",
            "AWS_SECRET_ACCESS_KEY_SECRET_NAME = 'access_secret'",
            "AWS_REGION = 'ru-central-1'",
        };

        TestExternalDataSource(scheme, expectedProperties);
    }

    Y_UNIT_TEST(ExternalDataSourceAuthServiceAccount) {
        TString scheme = R"(
            Name: "DataSource"
            SourceType: "ObjectStorage"
            Location: "https://s3.cloud.net/bucket"
            Auth {
                ServiceAccount {
                    Id: "id",
                    SecretName: "service_secret"
                }
            }
        )";

        TVector<TString> expectedProperties = {
            "SOURCE_TYPE = 'ObjectStorage'",
            "LOCATION = 'https://s3.cloud.net/bucket'",
            "AUTH_METHOD = 'SERVICE_ACCOUNT'",
            "SERVICE_ACCOUNT_ID = 'id'",
            "SERVICE_ACCOUNT_SECRET_NAME = 'service_secret'",
        };

        TestExternalDataSource(scheme, expectedProperties);
    }

    Y_UNIT_TEST(ExternalDataSourceAuthMdbBasic) {
        TString scheme = R"(
            Name: "DataSource"
            SourceType: "PostgreSQL"
            Location: "https://postgresdb.net"
            Auth {
                MdbBasic {
                    ServiceAccountId: "id",
                    ServiceAccountSecretName: "service_secret",
                    Login: "login",
                    PasswordSecretName: "pwd_secret"
                }
            }
            Properties {
                Properties {
                    key: "mdb_cluster_id",
                    value: "id"
                }
                Properties {
                    key: "database_name",
                    value: "postgres"
                }
            }
        )";

        TVector<TString> expectedProperties = {
            "SOURCE_TYPE = 'PostgreSQL'",
            "LOCATION = 'https://postgresdb.net'",
            "AUTH_METHOD = 'MDB_BASIC'",
            "SERVICE_ACCOUNT_ID = 'id'",
            "SERVICE_ACCOUNT_SECRET_NAME = 'service_secret'",
            "LOGIN = 'login'",
            "PASSWORD_SECRET_NAME = 'pwd_secret'",
            "DATABASE_NAME = 'postgres'",
            "MDB_CLUSTER_ID = 'id'",
        };

        TestExternalDataSource(scheme, expectedProperties);
    }

    Y_UNIT_TEST(ExternalTable) {
        TString scheme = R"(
            Name: "ExternalTable"
            SourceType: "General"
            DataSourcePath: "/MyRoot/DataSource"
            Location: "bucket"
            Columns { Name: "key" Type: "Uint64" NotNull: true }
            Columns { Name: "value1" Type: "Uint64" }
            Columns { Name: "value2" Type: "Utf8" NotNull: true }
        )";

        TString expectedStartsWith = R"(-- database: "/MyRoot"
-- backup root: "/MyRoot"
CREATE EXTERNAL TABLE IF NOT EXISTS `ExternalTable` (
      key Uint64 NOT NULL,
    value1 Uint64?,
    value2 Utf8 NOT NULL
) WITH ()";

        TVector<TString> expectedProperties = {
            "DATA_SOURCE = '/MyRoot/DataSource'",
            "LOCATION = 'bucket'"
        };

        TestExternalTable(scheme, expectedStartsWith, expectedProperties);
    }

    Y_UNIT_TEST(DisableIcb) {
        TestIcb();
    }

    Y_UNIT_TEST(ShouldNotCorruptBufferOnRetry) {
        EnvOptions().EnableChecksumsExport(true);
        Env();
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        UpdateRow(Runtime(), "Table", 1, "valueA");
        UpdateRow(Runtime(), "Table", 2, "valueB");

        txId = ExportWithRetryInjection(txId);

        const auto* data = S3Mock().GetData().FindPtr("/data_00.csv");
        UNIT_ASSERT(data);

        const TString expected = "1,\"valueA\"\n2,\"valueB\"\n";
        UNIT_ASSERT_VALUES_EQUAL_C(*data, expected, "Buffer corruption detected");
    }

    Y_UNIT_TEST(ShouldNotCorruptCompressedBufferOnRetry) {
        EnvOptions().EnableChecksumsExport(true);
        Env();
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        auto generateValue = [](size_t size, ui32 seed) {
            TString result;
            result.reserve(size);
            for (size_t i = 0; i < size; ++i) {
                seed = seed * 1103515245 + 12345;
                result.push_back('a' + (seed >> 16) % 26);
            }
            return result;
        };
        const TString value1 = generateValue(256'000, 1);
        const TString value2 = generateValue(256'000, 2);
        WriteRow(Runtime(), ++txId, "/MyRoot/Table", 0, 1, value1);
        Env().TestWaitNotification(Runtime(), txId);
        WriteRow(Runtime(), ++txId, "/MyRoot/Table", 0, 2, value2);
        Env().TestWaitNotification(Runtime(), txId);

        txId = ExportWithRetryInjection(txId, "zstd");

        const auto importId = ++txId;
        TestImport(Runtime(), importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), importId);

        TestGetImport(Runtime(), importId, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ShouldNotCorruptParquetBufferOnRetry) {
        EnvOptions().EnableChecksumsExport(true);
        Env();
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        UpdateRow(Runtime(), "Table", 1, "valueA");
        UpdateRow(Runtime(), "Table", 2, "valueB");

        // Use a small row group size so that each row is flushed as a separate part,
        // forcing multipart uploads and exercising the upload retry path.
        txId = ExportWithRetryInjection(txId, "", "", 1, R"(parquet { row_group_size: 1 })");

        const auto* data = S3Mock().GetData().FindPtr("/data_00.parquet");
        UNIT_ASSERT(data);

        const auto table = NTestUtils::ReadParquet(*data);
        UNIT_ASSERT_VALUES_EQUAL_C(table->num_rows(), 2, "Buffer corruption detected");
        UNIT_ASSERT_VALUES_EQUAL(table->num_columns(), 2);

        const auto keyColumn = table->GetColumnByName("key");
        const auto valueColumn = table->GetColumnByName("value");
        UNIT_ASSERT(keyColumn);
        UNIT_ASSERT(valueColumn);

        const auto keys = std::static_pointer_cast<arrow::Int64Array>(keyColumn->chunk(0));
        const auto values = std::static_pointer_cast<arrow::StringArray>(valueColumn->chunk(0));

        UNIT_ASSERT_VALUES_EQUAL(keys->Value(0), 1);
        UNIT_ASSERT_VALUES_EQUAL(keys->Value(1), 2);
        UNIT_ASSERT_VALUES_EQUAL(values->GetString(0), "valueA");
        UNIT_ASSERT_VALUES_EQUAL(values->GetString(1), "valueB");
    }

    Y_UNIT_TEST(ShouldNotCorruptCompressedParquetBufferOnRetry) {
        EnvOptions().EnableChecksumsExport(true);
        Env();
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        auto generateValue = [](size_t size, ui32 seed) {
            TString result;
            result.reserve(size);
            for (size_t i = 0; i < size; ++i) {
                seed = seed * 1103515245 + 12345;
                result.push_back('a' + (seed >> 16) % 26);
            }
            return result;
        };
        const TString value1 = generateValue(256'000, 1);
        const TString value2 = generateValue(256'000, 2);
        WriteRow(Runtime(), ++txId, "/MyRoot/Table", 0, 1, value1);
        Env().TestWaitNotification(Runtime(), txId);
        WriteRow(Runtime(), ++txId, "/MyRoot/Table", 0, 2, value2);
        Env().TestWaitNotification(Runtime(), txId);

        // Use a small row group size so that each row is flushed as a separate part,
        // forcing multipart uploads and exercising the upload retry path.
        // For Parquet the "zstd" codec is applied internally to the file, so it can be
        // read back directly with arrow without external decompression.
        txId = ExportWithRetryInjection(txId, "zstd", "", 1, R"(parquet { row_group_size: 1 })");

        const auto* data = S3Mock().GetData().FindPtr("/data_00.parquet");
        UNIT_ASSERT(data);

        const auto table = NTestUtils::ReadParquet(*data);
        UNIT_ASSERT_VALUES_EQUAL_C(table->num_rows(), 2, "Compressed buffer corruption detected");
        UNIT_ASSERT_VALUES_EQUAL(table->num_columns(), 2);

        const auto keyColumn = table->GetColumnByName("key");
        const auto valueColumn = table->GetColumnByName("value");
        UNIT_ASSERT(keyColumn);
        UNIT_ASSERT(valueColumn);

        const auto keys = std::static_pointer_cast<arrow::Int64Array>(keyColumn->chunk(0));
        const auto values = std::static_pointer_cast<arrow::StringArray>(valueColumn->chunk(0));

        UNIT_ASSERT_VALUES_EQUAL(keys->Value(0), 1);
        UNIT_ASSERT_VALUES_EQUAL(keys->Value(1), 2);
        UNIT_ASSERT_VALUES_EQUAL(values->GetString(0), value1);
        UNIT_ASSERT_VALUES_EQUAL(values->GetString(1), value2);
    }

    Y_UNIT_TEST(ShouldNotCorruptEncryptedBufferOnRetry) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableEncryptedExport(true);
        TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_DEBUG);
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        UpdateRow(Runtime(), "Table", 1, "valueA");
        UpdateRow(Runtime(), "Table", 2, "valueB");

        txId = ExportWithRetryInjection(txId, "",
        R"(
            destination_prefix: "export1"
              encryption_settings {
                encryption_algorithm: "AES-128-GCM"
                symmetric_key {
                    key: "0123456789012345"
                }
              }
        )");

        const auto* data = S3Mock().GetData().FindPtr("/export1/001/data_00.csv.enc");
        UNIT_ASSERT(data);

        TBuffer decryptedData;
        NBackup::TEncryptionIV iv;
        UNIT_ASSERT_NO_EXCEPTION(std::tie(decryptedData, iv) = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
            NBackup::TEncryptionKey("0123456789012345"),
            TBuffer(data->data(), data->size())
        ));

        const TString expected = "1,\"valueA\"\n2,\"valueB\"\n";
        const TString decrypted(decryptedData.Data(), decryptedData.Size());
        UNIT_ASSERT_VALUES_EQUAL_C(decrypted, expected, "Encrypted buffer corruption detected");
    }

    Y_UNIT_TEST(ShouldRejectParquetExportWithEncryption) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableEncryptedExport(true);
        Runtime().GetAppData().FeatureFlags.SetEnableExportInParquet(true);
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              destination_prefix: "export1"
              parquet { }
              encryption_settings {
                encryption_algorithm: "AES-128-GCM"
                symmetric_key {
                    key: "0123456789012345"
                }
              }
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()), {}, {}, Ydb::StatusIds::BAD_REQUEST);
        Env().TestWaitNotification(Runtime(), txId);
    }

    Y_UNIT_TEST(CancelColumnTableExportDuringSlowS3ViaSSPipeline) {
        auto ctx = SetupColumnTableSlowS3Export();
        ui64 txId = ctx.TxId;

        TestCancelExport(Runtime(), ++txId, "/MyRoot", ctx.ExportId);

        VerifyExportCancelledAndForget(txId, ctx.ExportId);
        FinalizeColumnTableSlowS3Export(ctx);
    }

    Y_UNIT_TEST(MultipleCancelsColumnTableExportDuringSlowS3ViaSSPipeline) {
        auto ctx = SetupColumnTableSlowS3Export();
        ui64 txId = ctx.TxId;

        TestCancelExport(Runtime(), ++txId, "/MyRoot", ctx.ExportId);
        TestCancelExport(Runtime(), ++txId, "/MyRoot", ctx.ExportId);
        TestCancelExport(Runtime(), ++txId, "/MyRoot", ctx.ExportId);

        VerifyExportCancelledAndForget(txId, ctx.ExportId);
        FinalizeColumnTableSlowS3Export(ctx);
    }

    Y_UNIT_TEST(CancelColumnTableExportRebootCSThenCancelAgain) {
        CancelColumnTableExportWithReboot(/*rebootCS=*/true, /*rebootSS=*/false, /*rebootBeforeCancel=*/false);
    }

    Y_UNIT_TEST(CancelColumnTableExportRebootSSThenCancelAgain) {
        CancelColumnTableExportWithReboot(/*rebootCS=*/false, /*rebootSS=*/true, /*rebootBeforeCancel=*/false);
    }

    Y_UNIT_TEST(CancelColumnTableExportRebootBothThenCancelAgain) {
        CancelColumnTableExportWithReboot(/*rebootCS=*/true, /*rebootSS=*/true, /*rebootBeforeCancel=*/false);
    }

    Y_UNIT_TEST(RebootCSThenCancelColumnTableExportTwice) {
        CancelColumnTableExportWithReboot(/*rebootCS=*/true, /*rebootSS=*/false, /*rebootBeforeCancel=*/true);
    }

    Y_UNIT_TEST(RebootSSThenCancelColumnTableExportTwice) {
        CancelColumnTableExportWithReboot(/*rebootCS=*/false, /*rebootSS=*/true, /*rebootBeforeCancel=*/true);
    }

    Y_UNIT_TEST(RebootBothThenCancelColumnTableExportTwice) {
        CancelColumnTableExportWithReboot(/*rebootCS=*/true, /*rebootSS=*/true, /*rebootBeforeCancel=*/true);
    }

    Y_UNIT_TEST(CancelTwoColumnTableExportsDuringSlowS3ViaSSPipeline) {
        InitColumnTableExportSlowS3Test();
        ui64 txId = 100;

        for (const auto& tableName : {"ColumnTable1", "ColumnTable2"}) {
            CreateColumnTableWithData(txId, tableName);
        }

        TColumnTableSlowS3ExportContext ctx;
        ctx.BlockExportBatch = MakeHolder<NActors::TBlockEvents<NKikimr::NColumnShard::TEvPrivate::TEvBackupExportRecordBatch>>(Runtime());
        ctx.GetAliveCounter = MakeColumnTableExportAliveCounter();

        const ui64 exportTxId1 = StartColumnTableS3Export(txId, "ColumnTable1", "table1");
        const ui64 exportTxId2 = StartColumnTableS3Export(txId, "ColumnTable2", "table2");

        Runtime().WaitFor("export actors alive", [&]{ return ctx.GetAliveCounter() >= 2; }, TDuration::Seconds(60));

        TestCancelExport(Runtime(), ++txId, "/MyRoot", exportTxId1);
        TestCancelExport(Runtime(), ++txId, "/MyRoot", exportTxId2);

        VerifyExportCancelledAndForget(txId, exportTxId1);
        VerifyExportCancelledAndForget(txId, exportTxId2);
        FinalizeColumnTableSlowS3Export(ctx);
    }

    Y_UNIT_TEST(CancelColumnTableExportThenForgetThenReboot) {
        auto ctx = SetupColumnTableSlowS3Export(/*startTxId=*/100, "ColumnTable", "", /*enableScanWriteLog=*/false);
        ui64 txId = ctx.TxId;

        TestCancelExport(Runtime(), ++txId, "/MyRoot", ctx.ExportId);
        TestCancelExport(Runtime(), ++txId, "/MyRoot", ctx.ExportId);

        VerifyExportCancelledAndForget(txId, ctx.ExportId);
        FinalizeColumnTableSlowS3Export(ctx);

        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());
    }

    Y_UNIT_TEST(DropColumnTableAfterCompletedExportClearsBackupHistory) {
        InitColumnTableExportSlowS3Test();
        Runtime().GetAppData().FeatureFlags.SetEnableExportAutoDropping(false);

        ui64 txId = 100;
        CreateColumnTableWithData(txId, "ColumnTable");

        const ui64 exportId = StartColumnTableS3Export(txId, "ColumnTable", "dest");
        Env().TestWaitNotification(Runtime(), exportId);
        TestGetExport(Runtime(), exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const TString exportCopyPath = Sprintf("/MyRoot/export-%" PRIu64 "/0", exportId);
        TestDescribeResult(DescribePath(Runtime(), exportCopyPath), {NLs::PathExist});
        UNIT_ASSERT_VALUES_UNEQUAL(CountCompletedBackupsRows(), 0u);

        TestDropColumnTable(Runtime(), ++txId, Sprintf("/MyRoot/export-%" PRIu64, exportId), "0");
        Env().TestWaitNotification(Runtime(), txId);

        UNIT_ASSERT_VALUES_EQUAL(CountCompletedBackupsRows(), 0u);
        TestDescribeResult(DescribePath(Runtime(), exportCopyPath), {NLs::PathNotExist});

        RebootTablet(Runtime(), TTestTxConfig::SchemeShard, Runtime().AllocateEdgeActor());

        TestDescribeResult(DescribePath(Runtime(), "/MyRoot/ColumnTable"), {NLs::PathExist});
        UNIT_ASSERT_VALUES_EQUAL(CountCompletedBackupsRows(), 0u);
    }

    Y_UNIT_TEST(ExportTableWithMultiColumnStatistics) {
        Env();
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            MultiColumnStatistics { Name: "s1" ColumnNames: "value" Types: COUNT_MIN_SKETCH }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        UpdateRow(Runtime(), "Table", 1, "valueA");

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);
        TestGetExport(Runtime(), txId, "/MyRoot");

        TestDescribeResult(DescribePath(Runtime(), "/MyRoot/Table", true, true), {
            NLs::PathExist,
            NLs::CheckMultiColumnStatistics("s1", {"value"}, {NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH}),
        });
    }

    Y_UNIT_TEST(ExportColumnTableWithMultiColumnStatistics) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        ui64 txId = 100;

        TestCreateColumnTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "OlapTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
            MultiColumnStatistics { Name: "s1" ColumnNames: "data" Types: COUNT_MIN_SKETCH }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/OlapTable"
                destination_prefix: ""
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), txId);
        TestGetExport(Runtime(), txId, "/MyRoot");

        TestDescribeResult(DescribePrivatePath(Runtime(), "/MyRoot/OlapTable", true, true), {
            NLs::PathExist,
            NLs::CheckColumnTableMultiColumnStatistics("s1", {"data"}, {NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH}),
        });
    }

    Y_UNIT_TEST(ExportImportRowAndColumnTablesTogether, EBackupTestDataFormat) {
        const auto format = Arg<0>();
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        EnableParquetFormats(Runtime());
        ui64 txId = 100;

        TestCreateTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "RowTable"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Env().TestWaitNotification(Runtime(), txId);
        UpdateRow(Runtime(), "RowTable", 1, "rowValue");

        const auto columnInfo = CreateColumnTableWithData(txId, "ColumnTable");
        Y_UNUSED(columnInfo);

        const ui64 exportTxId = ++txId;
        TestExport(Runtime(), exportTxId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              %s
              items {
                source_path: "/MyRoot/RowTable"
                destination_prefix: "RowExport"
              }
              items {
                source_path: "/MyRoot/ColumnTable"
                destination_prefix: "ColumnExport"
              }
            }
        )", S3Port(), ExportDataFormatSettings(format)));
        Env().TestWaitNotification(Runtime(), exportTxId);
        TestGetExport(Runtime(), exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        VerifyS3ExportHasData("RowExport", format);
        VerifyS3ExportHasData("ColumnExport", format);

        const ui64 importId = ++txId;
        TestImport(Runtime(), importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "RowExport"
                destination_path: "/MyRoot/RowImported"
              }
              items {
                source_prefix: "ColumnExport"
                destination_path: "/MyRoot/ColumnImported"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), importId);
        TestGetImport(Runtime(), importId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        TestDescribeResult(DescribePath(Runtime(), "/MyRoot/RowImported"), {NLs::PathExist, NLs::IsTable});
        TestDescribeResult(DescribePath(Runtime(), "/MyRoot/ColumnImported"), {
            NLs::PathExist,
            NLs::IsColumnTable,
        });
        UNIT_ASSERT_VALUES_EQUAL(CountColumnTableRows("/MyRoot/ColumnImported"), 100u);

        {
            auto tableDesc = DescribePath(Runtime(), "/MyRoot/RowImported", true, false, true);
            const auto& partitions = tableDesc.GetPathDescription().GetTablePartitions();
            UNIT_ASSERT(!partitions.empty());
            const auto rowContent = ReadTable(
                Runtime(), partitions[0].GetDatashardId(), "RowImported", {"key"}, {"key", "value"});
            const auto rowList = NClient::TValue::Create(rowContent)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(rowList.Size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rowList[0]["key"]), 1u);
            UNIT_ASSERT_VALUES_EQUAL(TString(rowList[0]["value"]), "rowValue");
        }
    }

    Y_UNIT_TEST(ExportImportColumnTableAfterAddAndDropColumns, EBackupTestDataFormat) {
        const auto format = Arg<0>();
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        EnableParquetFormats(Runtime());
        TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);
        ui64 txId = 100;

        TestCreateColumnTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "value" Type: "Utf8" }
                Columns { Name: "to_drop" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        ui64 pathId = 0;
        ui64 shardId = 0;
        {
            auto describe = DescribePath(Runtime(), "/MyRoot/ColumnTable");
            TestDescribeResult(describe, {NLs::PathExist, NLs::IsColumnTable});
            pathId = describe.GetPathId();
            const auto& sharding = describe.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 1);
            shardId = sharding.GetColumnShards()[0];
        }
        UNIT_ASSERT(pathId);
        UNIT_ASSERT(shardId);

        auto writeRows = [&](const std::vector<NArrow::NTest::TTestColumn>& ydbSchema, const std::pair<ui64, ui64>& rows) {
            TActorId sender = Runtime().AllocateEdgeActor();
            const auto data = NTxUT::MakeTestBlob(rows, ydbSchema, {}, {"timestamp"});
            ui64 writeId = 0;
            std::vector<ui64> writeIds;
            ++txId;
            NTxUT::WriteData(Runtime(), sender, shardId, ++writeId, pathId, data, ydbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId);
            auto planStep = NTxUT::ProposeCommit(Runtime(), sender, shardId, txId, writeIds, txId);
            NTxUT::PlanCommit(Runtime(), sender, shardId, planStep, {txId});
        };

        const std::vector<NArrow::NTest::TTestColumn> schemaBeforeAlter = {
            NArrow::NTest::TTestColumn("timestamp", NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp)).SetNullable(false),
            NArrow::NTest::TTestColumn("value", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("to_drop", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8)),
        };
        writeRows(schemaBeforeAlter, {0, 50});

        TestAlterColumnTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            AlterSchema {
                DropColumns { Name: "to_drop" }
                AddColumns { Name: "added" Type: "Uint64" }
            }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        const std::vector<NArrow::NTest::TTestColumn> schemaAfterAlter = {
            NArrow::NTest::TTestColumn("timestamp", NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp)).SetNullable(false),
            NArrow::NTest::TTestColumn("value", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("added", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)),
        };
        writeRows(schemaAfterAlter, {50, 100});

        auto hasColumn = [](const NKikimrScheme::TEvDescribeSchemeResult& descr, const TString& columnName) {
            const auto& schema = descr.GetPathDescription().GetColumnTableDescription().GetSchema();
            for (const auto& col : schema.GetColumns()) {
                if (col.GetName() == columnName) {
                    return true;
                }
            }
            return false;
        };

        {
            auto descr = DescribePrivatePath(Runtime(), "/MyRoot/ColumnTable");
            UNIT_ASSERT(hasColumn(descr, "added"));
            UNIT_ASSERT(!hasColumn(descr, "to_drop"));
        }

        const ui64 exportTxId = ++txId;
        TestExport(Runtime(), exportTxId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              %s
              items {
                source_path: "/MyRoot/ColumnTable"
                destination_prefix: "AlteredColumnExport"
              }
            }
        )", S3Port(), ExportDataFormatSettings(format)));
        Env().TestWaitNotification(Runtime(), exportTxId);
        TestGetExport(Runtime(), exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        VerifyS3ExportHasData("AlteredColumnExport", format);

        const ui64 importId = ++txId;
        TestImport(Runtime(), importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "AlteredColumnExport"
                destination_path: "/MyRoot/ColumnImported"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), importId);
        TestGetImport(Runtime(), importId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        {
            auto descr = DescribePrivatePath(Runtime(), "/MyRoot/ColumnImported");
            UNIT_ASSERT(hasColumn(descr, "timestamp"));
            UNIT_ASSERT(hasColumn(descr, "value"));
            UNIT_ASSERT(hasColumn(descr, "added"));
            UNIT_ASSERT(!hasColumn(descr, "to_drop"));
        }
        UNIT_ASSERT_VALUES_EQUAL(CountColumnTableRows("/MyRoot/ColumnImported"), 100u);
    }

    Y_UNIT_TEST(ShouldWriteBillRecordOnColumnTableServerlessDb) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);

        TVector<TString> billRecords;
        Runtime().SetObserverFunc([&billRecords](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != NMetering::TEvMetering::EvWriteMeteringJson) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            billRecords.push_back(ev->Get<NMetering::TEvMetering::TEvWriteMeteringJson>()->MeteringJson);
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        Run(Runtime(), Env(), TVector<TString>{}, Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/User/ColumnTable"
                destination_prefix: ""
              }
            }
        )", S3Port()), Ydb::StatusIds::SUCCESS, "/MyRoot/User", true, "", "", {}, false, {
            R"(
                Name: "ColumnTable"
                ColumnShardCount: 1
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: "timestamp"
                }
            )"
        });

        if (billRecords.empty()) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&billRecords](IEventHandle&) -> bool {
                return !billRecords.empty();
            });
            Runtime().DispatchEvents(opts);
        }

        UNIT_ASSERT_VALUES_EQUAL(billRecords.size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(billRecords[0], "\"cloud_id\":\"CLOUD_ID_VAL\"");
        UNIT_ASSERT_STRING_CONTAINS(billRecords[0], "\"folder_id\":\"FOLDER_ID_VAL\"");
        UNIT_ASSERT_STRING_CONTAINS(billRecords[0], "\"resource_id\":\"DATABASE_ID_VAL\"");
        UNIT_ASSERT_STRING_CONTAINS(billRecords[0], "\"schema\":\"ydb.serverless.requests.v1\"");
    }

    Y_UNIT_TEST(ShouldNotWriteBillRecordOnColumnTableCommonDb) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);

        TVector<TString> billRecords;
        Runtime().SetObserverFunc([&billRecords](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != NMetering::TEvMetering::EvWriteMeteringJson) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            billRecords.push_back(ev->Get<NMetering::TEvMetering::TEvWriteMeteringJson>()->MeteringJson);
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        Run(Runtime(), Env(), TVector<TString>{}, Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/User/ColumnTable"
                destination_prefix: ""
              }
            }
        )", S3Port()), Ydb::StatusIds::SUCCESS, "/MyRoot/User", false, "", "", {}, false, {
            R"(
                Name: "ColumnTable"
                ColumnShardCount: 1
                Schema {
                    Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: "timestamp"
                }
            )"
        });

        UNIT_ASSERT(billRecords.empty());
    }

    Y_UNIT_TEST(ShouldFailExportColumnTableWhenBackupDisabled) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(false);
        ui64 txId = 100;

        TestCreateColumnTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/ColumnTable"
                destination_prefix: "DisabledExport"
              }
            }
        )", S3Port()), "", "", Ydb::StatusIds::BAD_REQUEST);
    }

    Y_UNIT_TEST(ExportImportMultiShardColumnTable, EBackupTestDataFormat) {
        const auto format = Arg<0>();
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        EnableParquetFormats(Runtime());
        TTestEnv::SetVerboseLogPriority(Runtime(), NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);
        ui64 txId = 100;

        TestCreateColumnTable(Runtime(), ++txId, "/MyRoot", R"(
            Name: "MultiShardColumnTable"
            ColumnShardCount: 2
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        Env().TestWaitNotification(Runtime(), txId);

        ui64 pathId = 0;
        TVector<ui64> shardIds;
        {
            auto describe = DescribePath(Runtime(), "/MyRoot/MultiShardColumnTable");
            TestDescribeResult(describe, {NLs::PathExist, NLs::IsColumnTable});
            pathId = describe.GetPathId();
            const auto& sharding = describe.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 2);
            for (ui64 id : sharding.GetColumnShards()) {
                shardIds.push_back(id);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(shardIds.size(), 2);
        UNIT_ASSERT(pathId);

        {
            TActorId sender = Runtime().AllocateEdgeActor();
            const std::vector<NArrow::NTest::TTestColumn> ydbSchema = {
                NArrow::NTest::TTestColumn("timestamp", NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp)).SetNullable(false),
                NArrow::NTest::TTestColumn("value", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8)),
            };
            for (size_t i = 0; i < shardIds.size(); ++i) {
                const auto data = NTxUT::MakeTestBlob({i * 100, i * 100 + 50}, ydbSchema, {}, {"timestamp"});
                ui64 writeId = 0;
                std::vector<ui64> writeIds;
                ++txId;
                NTxUT::WriteData(Runtime(), sender, shardIds[i], ++writeId, pathId, data, ydbSchema, &writeIds, NEvWrite::EModificationType::Upsert, txId);
                auto planStep = NTxUT::ProposeCommit(Runtime(), sender, shardIds[i], txId, writeIds, txId);
                NTxUT::PlanCommit(Runtime(), sender, shardIds[i], planStep, {txId});
            }
        }

        const ui64 exportTxId = ++txId;
        TestExport(Runtime(), exportTxId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              %s
              items {
                source_path: "/MyRoot/MultiShardColumnTable"
                destination_prefix: "MultiShardExport"
              }
            }
        )", S3Port(), ExportDataFormatSettings(format)));
        Env().TestWaitNotification(Runtime(), exportTxId);
        TestGetExport(Runtime(), exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        VerifyS3ExportHasData("MultiShardExport", format);

        const ui64 importId = ++txId;
        TestImport(Runtime(), importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "MultiShardExport"
                destination_path: "/MyRoot/MultiShardImported"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), importId);
        TestGetImport(Runtime(), importId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        {
            auto describe = DescribePath(Runtime(), "/MyRoot/MultiShardImported");
            TestDescribeResult(describe, {NLs::PathExist, NLs::IsColumnTable});
            const auto& sharding = describe.GetPathDescription().GetColumnTableDescription().GetSharding();
            UNIT_ASSERT_VALUES_EQUAL(sharding.ColumnShardsSize(), 2);
        }
        UNIT_ASSERT_VALUES_EQUAL(CountColumnTableRows("/MyRoot/MultiShardImported"), 100u);
    }

    Y_UNIT_TEST(ShouldFailImportColumnTableWithInvalidScheme) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        ui64 txId = 100;

        CreateColumnTableWithData(txId, "ColumnTable");

        const ui64 exportTxId = ++txId;
        TestExport(Runtime(), exportTxId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/ColumnTable"
                destination_prefix: "ColumnCorruptScheme"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), exportTxId);
        TestGetExport(Runtime(), exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        auto schemeIt = S3Mock().GetData().find("/ColumnCorruptScheme/scheme.pb");
        UNIT_ASSERT_C(schemeIt != S3Mock().GetData().end(), "scheme.pb must exist after export");
        schemeIt->second = "this is not a valid scheme protobuf";

        const ui64 importId = ++txId;
        TestImport(Runtime(), importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "ColumnCorruptScheme"
                destination_path: "/MyRoot/ColumnImported"
              }
            }
        )", S3Port()));
        Env().TestWaitNotification(Runtime(), importId);
        TestGetImport(Runtime(), importId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        TestDescribeResult(DescribePath(Runtime(), "/MyRoot/ColumnImported"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(ShouldFailExportNonexistentColumnTable) {
        Env();
        Runtime().GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        ui64 txId = 100;

        TestExport(Runtime(), ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/NoSuchColumnTable"
                destination_prefix: "Missing"
              }
            }
        )", S3Port()), "", "", Ydb::StatusIds::BAD_REQUEST);
    }
}
