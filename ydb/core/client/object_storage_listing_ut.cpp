#include "flat_ut_client.h"

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/public/api/protos/draft/ydb_object_storage.pb.h>
#include <ydb/public/api/grpc/draft/ydb_object_storage_v1.grpc.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/core/tablet_flat/shared_sausagecache.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <grpc++/client_context.h>
#include <grpc++/create_channel.h>
#include <util/datetime/base.h>
#include <util/string/cast.h>
#include <regex>

namespace NKikimr {
namespace NFlatTests {

using namespace Tests;
using NClient::TValue;

Y_UNIT_TEST_SUITE(TObjectStorageListingTest) {

    static int GRPC_PORT = 0;

    TServerSettings MakeObjectStorageServerSettings(ui16 port, bool enableParameterizedDecimal = false) {
        TServerSettings settings(port);

        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableLocalDBBtreeIndex(false);
        featureFlags.SetEnableLocalDBFlatIndex(false);
        if (enableParameterizedDecimal) {
            featureFlags.SetEnableParameterizedDecimal(true);
        }

        settings.SetFeatureFlags(featureFlags);
        return settings;
    }

    void S3WriteRow(TTestActorRuntime* runtime, TFlatMsgBusClient& annoyingClient, ui64 hash, TString name, TString path, ui64 version, ui64 ts, TString data, TString table, bool someBool = true) {
        TString insertRowQuery =  R"(
                    (
                    (let key '(
                        '('Hash (Uint64 '%llu))
                        '('Name (Utf8 '"%s"))
                        '('Path (Utf8 '"%s"))
                        '('Version (Uint64 '%llu))
                    ))
                    (let value '(
                        '('Timestamp (Uint64 '%llu))
                        '('Data (String '"%s"))
                        '('Int32Data (Null))
                        '('SomeBool (Bool '"%s"))
                    ))
                    (let ret_ (AsList
                        (UpdateRow '/dc-1/Dir/%s key value)
                    ))
                    (return ret_)
                    )
                )";

        annoyingClient.FlatQuery(runtime, Sprintf(insertRowQuery.data(), hash, name.data(), path.data(), version, ts, data.data(), someBool ? "true" : "false", table.data()));
    }

    void S3BulkUpsertRows(TTestActorRuntime* runtime, ui64 hash, const TString& name, const TVector<TString>& paths,
                          ui64 version, ui64 ts, const TString& data, const TString& table, bool someBool = true) {
        using TEvBulkUpsertRequest = NGRpcService::TGrpcRequestOperationCall<
            Ydb::Table::BulkUpsertRequest,
            Ydb::Table::BulkUpsertResponse>;

        Ydb::Table::BulkUpsertRequest request;
        request.set_table("/dc-1/Dir/" + table);
        auto* rows = request.mutable_rows();

        auto* rowType = rows->mutable_type()->mutable_list_type()->mutable_item()->mutable_struct_type();

        auto* hashType = rowType->add_members();
        hashType->set_name("Hash");
        hashType->mutable_type()->set_type_id(Ydb::Type::UINT64);

        auto* nameType = rowType->add_members();
        nameType->set_name("Name");
        nameType->mutable_type()->set_type_id(Ydb::Type::UTF8);

        auto* pathType = rowType->add_members();
        pathType->set_name("Path");
        pathType->mutable_type()->set_type_id(Ydb::Type::UTF8);

        auto* versionType = rowType->add_members();
        versionType->set_name("Version");
        versionType->mutable_type()->set_type_id(Ydb::Type::UINT64);

        auto* tsType = rowType->add_members();
        tsType->set_name("Timestamp");
        tsType->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT64);

        auto* dataType = rowType->add_members();
        dataType->set_name("Data");
        dataType->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::STRING);

        auto* someBoolType = rowType->add_members();
        someBoolType->set_name("SomeBool");
        someBoolType->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::BOOL);

        auto* reqRows = rows->mutable_value();
        for (const auto& path : paths) {
            auto* row = reqRows->add_items();
            row->add_items()->set_uint64_value(hash);
            row->add_items()->set_text_value(name);
            row->add_items()->set_text_value(path);
            row->add_items()->set_uint64_value(version);
            row->add_items()->set_uint64_value(ts);
            row->add_items()->set_bytes_value(data);
            row->add_items()->set_bool_value(someBool);
        }

        auto future = NRpcService::DoLocalRpc<TEvBulkUpsertRequest>(
            std::move(request), "", "", runtime->GetActorSystem(0));
        auto response = runtime->WaitFuture(std::move(future));

        UNIT_ASSERT(response.operation().ready());
        UNIT_ASSERT_VALUES_EQUAL_C(
            response.operation().status(),
            Ydb::StatusIds::SUCCESS,
            response.operation().DebugString());
    }

    void S3DeleteRow(TTestActorRuntime* runtime, TFlatMsgBusClient& annoyingClient, ui64 hash, TString name, TString path, ui64 version, TString table) {
        TString eraseRowQuery =  R"(
                    (
                    (let key '(
                        '('Hash (Uint64 '%llu))
                        '('Name (Utf8 '"%s"))
                        '('Path (Utf8 '"%s"))
                        '('Version (Uint64 '%llu))
                    ))
                    (let ret_ (AsList
                        (EraseRow '/dc-1/Dir/%s key)
                    ))
                    (return ret_)
                    )
                )";

        annoyingClient.FlatQuery(runtime, Sprintf(eraseRowQuery.data(), hash, name.data(), path.data(), version, table.data()));
    }

    void S3BulkDeleteRows(ui16 grpcPort, ui64 hash, const TString& name,
                             const TString& pathBegin, const TString& pathEnd,
                             ui64 version, const TString& table) {
        auto driverConfig = NYdb::TDriverConfig()
            .SetEndpoint(TStringBuilder() << "localhost:" << grpcPort);
        NYdb::TDriver driver(driverConfig);
        NYdb::NTable::TTableClient tableClient(driver);

        auto sessionResult = tableClient.CreateSession().GetValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();

        auto params = NYdb::TParamsBuilder()
            .AddParam("$hash").Uint64(hash).Build()
            .AddParam("$name").Utf8(name).Build()
            .AddParam("$pathBegin").Utf8(pathBegin).Build()
            .AddParam("$pathEnd").Utf8(pathEnd).Build()
            .AddParam("$version").Uint64(version).Build()
            .Build();

        const TString query = Sprintf(R"(
            DECLARE $hash AS Uint64;
            DECLARE $name AS Utf8;
            DECLARE $pathBegin AS Utf8;
            DECLARE $pathEnd AS Utf8;
            DECLARE $version AS Uint64;

            DELETE FROM `/dc-1/Dir/%s`
            WHERE Hash = $hash
              AND Name = $name
              AND Path >= $pathBegin
              AND Path < $pathEnd
              AND Version = $version;
        )", table.data());

        auto result = session.ExecuteDataQuery(
            query,
            NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SerializableRW()).CommitTx(),
            params).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    void CreateS3Table(TFlatMsgBusClient& annoyingClient) {
        annoyingClient.InitRoot();
        annoyingClient.MkDir("/dc-1", "Dir");
        annoyingClient.CreateTable("/dc-1/Dir",
            R"(Name: "Table"
                Columns { Name: "Hash"      Type: "Uint64"}
                Columns { Name: "Name"      Type: "Utf8"}
                Columns { Name: "Path"      Type: "Utf8"}
                Columns { Name: "Version"   Type: "Uint64"}
                Columns { Name: "Timestamp" Type: "Uint64"}
                Columns { Name: "Data"      Type: "String"}
                Columns { Name: "ExtraData" Type: "String"}
                Columns { Name: "Int32Data" Type: "Int32"}
                Columns { Name: "Unused1"   Type: "Uint32"}
                Columns { Name: "SomeBool"  Type: "Bool"}
                KeyColumnNames: [
                    "Hash",
                    "Name",
                    "Path",
                    "Version"
                    ]
                SplitBoundary { KeyPrefix {
                    Tuple { Optional { Uint64 : 60 }}
                }}
                SplitBoundary { KeyPrefix {
                    Tuple { Optional { Uint64 : 100 }}
                    Tuple { Optional { Text : 'Bucket100' }}
                    Tuple { Optional { Text : '/Videos/Game of Thrones/Season 1/Episode 2' }}
                }}
                SplitBoundary { KeyPrefix {
                    Tuple { Optional { Uint64 : 100 }}
                    Tuple { Optional { Text : 'Bucket100' }}
                    Tuple { Optional { Text : '/Videos/Game of Thrones/Season 1/Episode 8' }}
                }}
                SplitBoundary { KeyPrefix {
                    Tuple { Optional { Uint64 : 100 }}
                    Tuple { Optional { Text : 'Bucket100' }}
                    Tuple { Optional { Text : '/Videos/Godfather 2.avi' }}
                }}
                PartitionConfig {
                    ExecutorCacheSize: 100
                    CompactionPolicy {
                        InMemSizeToSnapshot: 2000
                        InMemStepsToSnapshot: 1
                        InMemForceStepsToSnapshot: 50
                        InMemForceSizeToSnapshot: 16777216
                        InMemCompactionBrokerQueue: 0
                        ReadAheadHiThreshold: 1048576
                        ReadAheadLoThreshold: 16384
                        MinDataPageSize: 300
                        SnapBrokerQueue: 0

                        LogOverheadSizeToSnapshot: 16777216
                        LogOverheadCountToSnapshot: 500
                        DroppedRowsPercentToCompact: 146

                        Generation {
                            GenerationId: 0
                            SizeToCompact: 0
                            CountToCompact: 2000
                            ForceCountToCompact: 4000
                            ForceSizeToCompact: 100000000
                            #CompactionBrokerQueue: 4294967295
                            KeepInCache: false
                            ResourceBrokerTask: "compaction_gen1"
                            ExtraCompactionPercent: 100
                            ExtraCompactionMinSize: 16384
                            ExtraCompactionExpPercent: 110
                            ExtraCompactionExpMaxSize: 0
                            UpliftPartSize: 0
                        }
                    }
                }
            )");
    }

    void PrepareS3Data(TTestActorRuntime* runtime, TFlatMsgBusClient& annoyingClient) {
        CreateS3Table(annoyingClient);

        S3WriteRow(runtime, annoyingClient, 50, "Bucket50", "Music/AC DC/Shoot to Thrill.mp3", 1, 10, "", "Table");
        S3WriteRow(runtime, annoyingClient, 50, "Bucket50", "Music/AC DC/Thunderstruck.mp3", 1, 10, "", "Table");
        S3WriteRow(runtime, annoyingClient, 50, "Bucket50", "Music/rock.m3u", 1, 10, "", "Table");
        S3WriteRow(runtime, annoyingClient, 50, "Bucket50", "Music/Nirvana", 1, 10, "", "Table");
        S3WriteRow(runtime, annoyingClient, 50, "Bucket50", "Music/Nirvana/Smeels Like Teen Spirit.mp3", 1, 10, "", "Table");
        S3WriteRow(runtime, annoyingClient, 50, "Bucket50", "Music/Nirvana/In Bloom.mp3", 1, 20, "", "Table");

        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Photos/face.jpg", 1, 10, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Photos/facepalm.jpg", 1, 20, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Photos/palm.jpg", 1, 30, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 1.avi", 1, 100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 10.avi", 1, 300, "", "Table");

        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 2.avi", 1, 200, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 3.avi", 1, 300, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 4.avi", 1, 300, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 5.avi", 1, 300, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 6.avi", 1, 300, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 7.avi", 1, 300, "", "Table");

        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 8.avi", 1, 300, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 9.avi", 1, 300, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 2/Episode 1.avi", 1, 1100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Godfather 2.avi", 1, 500, "", "Table");

        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Godfather.avi", 1, 500, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Godmother.avi", 1, 500, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/House of Cards/Season 1/Chapter 1.avi", 1, 1100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/House of Cards/Season 1/Chapter 2.avi", 1, 1200, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Terminator 2.avi", 1, 1100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/XXX/1.avi", 1, 1100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/XXX/2.avi", 1, 1100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/XXX/3.avi", 1, 1100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 100, "Bucket100", "/XXX/3d.avi", 1, 1100, "", "Table");

        S3WriteRow(runtime, annoyingClient, 333, "Bucket333", "asdf", 1, 1100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 333, "Bucket333", "boo/bar", 1, 1100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 333, "Bucket333", "boo/baz/xyzzy", 1, 1100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 333, "Bucket333", "cquux/thud", 1, 1100, "", "Table");
        S3WriteRow(runtime, annoyingClient, 333, "Bucket333", "cquux/bla", 1, 1100, "", "Table");

        S3DeleteRow(runtime, annoyingClient, 50, "Bucket50", "Music/Nirvana/Smells Like Teen Spirit.mp3", 1, "Table");
        S3DeleteRow(runtime, annoyingClient, 100, "Bucket100", "/Photos/palm.jpg", 1, "Table");
        S3DeleteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 2.avi", 1, "Table");
        S3DeleteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/Game of Thrones/Season 1/Episode 5.avi", 1, "Table");
        S3DeleteRow(runtime, annoyingClient, 100, "Bucket100", "/Videos/House of Cards/Season 1/Chapter 2.avi", 1, "Table");
    }

    void DoListingBySelectRange(TTestActorRuntime* runtime, TFlatMsgBusClient& annoyingClient,
                                ui64 bucket, const TString& pathPrefix, const TString& pathDelimiter, const TString& startAfter, ui32 maxKeys,
                                TSet<TString>& commonPrefixes, TSet<TString>& contents)
    {
        // Read all rows from the bucket
        TString table = "Table";
        ui64 hash = bucket;
        TString name = "Bucket" + ToString(bucket);
        TString selectBucketQuery =  R"(
                (
                    (let range '(
                        '('Hash (Uint64 '%llu) (Uint64 '%llu))
                        '('Name (Utf8 '"%s") (Utf8 '"%s"))
                        '('Path (Nothing (OptionalType (DataType 'Utf8))) (Void))
                        '('Version (Nothing (OptionalType (DataType 'Uint64))) (Void))
                    ))
                    (let columns '(
                        'Path
                    ))
                    (let res
                        (SelectRange '/dc-1/Dir/%s range columns '() )
                    )
                    (return (AsList (SetResult 'Objects res)))
                )
                )";

        TClient::TFlatQueryOptions opts;
        NKikimrMiniKQL::TResult res;
        annoyingClient.FlatQuery(runtime, Sprintf(selectBucketQuery.data(), hash, hash, name.data(), name.data(), table.data()), opts, res);

        TValue value = TValue::Create(res.GetValue(), res.GetType());
        TValue objects = value["Objects"];
        TValue l = objects["List"];
        TVector<TString> paths;
        for (ui32 i = 0; i < l.Size(); ++i) {
            TValue ps = l[i];
            paths.emplace_back(ps["Path"]);
        }

        // Make a list of common prefixes and a list of full paths that match the parameter
        commonPrefixes.clear();
        contents.clear();
        for (const auto& p : paths) {
            if (commonPrefixes.size() + contents.size() == maxKeys)
                break;

            if (!p.StartsWith(pathPrefix))
                continue;

            if (p <= startAfter)
                continue;

            size_t delimPos = p.find_first_of(pathDelimiter, pathPrefix.length());
            if (delimPos == TString::npos) {
                contents.insert(p);
            } else {
                TString prefix = p.substr(0, delimPos + pathDelimiter.length());
                if (prefix > startAfter) {
                    commonPrefixes.insert(prefix);
                }
            }
        }
    }

    TString MakeTuplePb(const TVector<TString>& values) {
        TStringStream pbPrefixCols;

        pbPrefixCols <<
            "type {"
            "   tuple_type {";
        for (size_t i = 0; i < values.size(); ++i) {
            pbPrefixCols <<
                "       elements { type_id : UTF8 }";
        }
        pbPrefixCols <<
            "   }"
            "}"
            "value { ";
        for (const auto& pc : values) {
            pbPrefixCols <<
                "   items { text_value : '" << pc <<  "' } ";
        }
        pbPrefixCols << "}";

        return pbPrefixCols.Str();
    }

    void S3Listing(const int grpcPort, const TString& table, const TString& pbPrefixCols,
                    const TString& pathPrefix, const TString& pathDelimiter,
                    const TString& pbStartAfterSuffixCols,
                    const TVector<TString>& columnsToReturn, ui32 maxKeys,
                    Ydb::ObjectStorage::ListingResponse& res) {
        TStringBuilder endpoint;
        endpoint << "localhost:" << grpcPort;
        std::shared_ptr<grpc::Channel> channel = grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
        auto stub = Ydb::ObjectStorage::V1::ObjectStorageService::NewStub(channel);

        TAutoPtr<Ydb::ObjectStorage::ListingRequest> request = new Ydb::ObjectStorage::ListingRequest();
        request->Setpath_column_prefix(pathPrefix);
        request->Settable_name(table);
        request->Setpath_column_delimiter(pathDelimiter);
        for (const TString& c : columnsToReturn) {
            request->Addcolumns_to_return(c);
        }
        request->set_max_keys(maxKeys);

        bool parseOk = ::google::protobuf::TextFormat::ParseFromString(pbPrefixCols, request->mutable_key_prefix());
        UNIT_ASSERT(parseOk);
        parseOk = ::google::protobuf::TextFormat::ParseFromString(pbStartAfterSuffixCols, request->mutable_start_after_key_suffix());
        UNIT_ASSERT(parseOk);
        grpc::ClientContext rcontext;
        grpc::Status status = stub->List(&rcontext, *request, &res);
    }

    TString DoS3Listing(ui16 grpcPort, ui64 bucket, const TString& pathPrefix, const TString& pathDelimiter, const TString& startAfter,
                    TString continuationToken,
                    const TVector<TString>& columnsToReturn, ui32 maxKeys,
                    TVector<TString>& commonPrefixes, TVector<TString>& contents, std::optional<Ydb::ObjectStorage::ListingRequest_EMatchType> filter = {}) {
        std::shared_ptr<grpc::Channel> channel;
        TStringBuilder endpoint;
        endpoint << "localhost:" <<  grpcPort;
        channel = grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
        std::unique_ptr<Ydb::ObjectStorage::V1::ObjectStorageService::Stub> stub;
        stub = Ydb::ObjectStorage::V1::ObjectStorageService::NewStub(channel);

        TString keyPrefix = R"(
            type {
                tuple_type {
                    elements {
                        type_id: UINT64
                    }
                    elements {
                        type_id: UTF8
                    }
                }
            }
            value {
                items {
                    uint64_value: )" + ToString(bucket) + R"(
                }
                items {
                    text_value: "Bucket)" + ToString(bucket) + R"("
                }
            }
        )";


        TString pbStartAfterSuffix;
        if (startAfter) {
            pbStartAfterSuffix = R"(
                type {
                    tuple_type {
                        elements {
                            type_id: UTF8
                        }
                    }
                }
                value {
                    items {
                        text_value: ")" + startAfter + R"("
                    }
                }
            )";
        }

        TAutoPtr<Ydb::ObjectStorage::ListingRequest> request = new Ydb::ObjectStorage::ListingRequest();
        request->Setpath_column_prefix(pathPrefix);
        request->Settable_name("/dc-1/Dir/Table");
        request->Setpath_column_delimiter(pathDelimiter);
        request->set_continuation_token(continuationToken);
        for (const TString& c : columnsToReturn) {
            request->Addcolumns_to_return(c);
        }
        request->set_max_keys(maxKeys);

        if (filter) {
            auto* filterMsg = request->mutable_matching_filter();

            ui32 eq = (ui32) filter.value();

            TString filter = R"(
                type {
                    tuple_type {
                        elements {
                            list_type {
                                item {
                                    type_id: STRING
                                }
                            }
                        }
                        elements {
                            list_type {
                                item {
                                    type_id: UINT32
                                }
                            }
                        }
                        elements {
                            tuple_type {
                                elements {
                                    type_id: BOOL
                                }
                            }
                        }
                    }
                }
                value {
                    items {
                        items {
                            text_value: "SomeBool"
                        }
                    }
                    items {
                        items {
                            uint32_value: )" + ToString(eq) + R"(
                        }
                    }
                    items {
                        items {
                            bool_value: )" + ToString(true) + R"(
                        }
                    }
                }
            )";

            bool parseOk = ::google::protobuf::TextFormat::ParseFromString(filter, filterMsg);
            UNIT_ASSERT(parseOk);
        }

        bool parseOk = ::google::protobuf::TextFormat::ParseFromString(keyPrefix, request->mutable_key_prefix());
        UNIT_ASSERT(parseOk);
        parseOk = ::google::protobuf::TextFormat::ParseFromString(pbStartAfterSuffix, request->mutable_start_after_key_suffix());
        UNIT_ASSERT(parseOk);
        grpc::ClientContext rcontext;
        Ydb::ObjectStorage::ListingResponse response;
        grpc::Status status = stub->List(&rcontext, *request, &response);

        UNIT_ASSERT_VALUES_EQUAL(response.status(), Ydb::StatusIds::SUCCESS);

        commonPrefixes.clear();
        contents.clear();

        if (response.common_prefixes_size() > 0) {
            auto &folders = response.common_prefixes();
            for (auto row : folders) {
                commonPrefixes.emplace_back(row);
            }
        }

        if (response.has_contents()) {
            auto &files = response.contents();
            for (auto row : files.rows()) {
                for (auto item : row.items()) {
                    if (item.has_text_value()) {
                        contents.emplace_back(item.text_value());
                        break;
                    }
                }
            }
        }

        if (response.next_continuation_token().size()) {
            TString token = response.next_continuation_token();

            return token;
        }

        return "";
    }

    void CompareS3Listing(TTestActorRuntime* runtime, TFlatMsgBusClient& annoyingClient, ui64 bucket, const TString& pathPrefix, const TString& pathDelimiter,
                       const TString& startAfter, ui32 maxKeys, const TVector<TString>& columnsToReturn)
    {
        TSet<TString> expectedCommonPrefixes;
        TSet<TString> expectedContents;
        DoListingBySelectRange(runtime, annoyingClient, bucket, pathPrefix, pathDelimiter, startAfter, maxKeys, expectedCommonPrefixes, expectedContents);

        TVector<TString> commonPrefixes;
        TVector<TString> contents;
        DoS3Listing(GRPC_PORT, bucket, pathPrefix, pathDelimiter, startAfter, "", columnsToReturn, maxKeys, commonPrefixes, contents);

        UNIT_ASSERT_VALUES_EQUAL(expectedCommonPrefixes.size(), commonPrefixes.size());
        ui32 i = 0;
        for (const auto& p : expectedCommonPrefixes) {
            UNIT_ASSERT_VALUES_EQUAL(p, commonPrefixes[i]);
            ++i;
        }

        UNIT_ASSERT_VALUES_EQUAL(expectedContents.size(), contents.size());
        i = 0;
        for (const auto& p : expectedContents) {
            UNIT_ASSERT_VALUES_EQUAL(p, contents[i]);
            ++i;
        }
    }

    void TestS3Listing(TTestActorRuntime* runtime, TFlatMsgBusClient& annoyingClient, ui64 bucket, const TString& pathPrefix, const TString& pathDelimiter,
                       ui32 maxKeys, const TVector<TString>& columnsToReturn) {
        Cout << Endl << "---------------------------------------" << Endl
             << "Bucket" << bucket << " : " << pathPrefix << Endl;

        CompareS3Listing(runtime, annoyingClient, bucket, pathPrefix, pathDelimiter, "", maxKeys, columnsToReturn);
        CompareS3Listing(runtime, annoyingClient, bucket, pathPrefix, pathDelimiter, pathPrefix, maxKeys, columnsToReturn);

        TSet<TString> expectedCommonPrefixes;
        TSet<TString> expectedContents;
        DoListingBySelectRange(runtime, annoyingClient, bucket, pathPrefix, pathDelimiter, "",  100500, expectedCommonPrefixes, expectedContents);

        for (const TString& after : expectedCommonPrefixes) {
            CompareS3Listing(runtime, annoyingClient, bucket, pathPrefix, pathDelimiter, after, maxKeys, columnsToReturn);
        }

        for (const TString& after : expectedContents) {
            CompareS3Listing(runtime, annoyingClient, bucket, pathPrefix, pathDelimiter, after, maxKeys, columnsToReturn);
        }
    }

    Y_UNIT_TEST(Listing) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        TServer cleverServer = TServer(MakeObjectStorageServerSettings(port));
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);

        TFlatMsgBusClient annoyingClient(port);

        PrepareS3Data(cleverServer.GetRuntime(), annoyingClient);

        cleverServer.GetRuntime()->SetLogPriority(NKikimrServices::MSGBUS_REQUEST, NActors::NLog::PRI_DEBUG);

        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "", "", 10, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "", "/", 7, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "Music/", "/", 9, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "Music/Nirvana", "/", 11, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "Music/Nirvana/", "/", 2, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "Photos/", "/", 3, {});

        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "", "", 4, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "", "/", 7, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/", "", 3, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/", "/", 1, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/Photos/", "/", 11, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/Videos/", "/", 18, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/Videos", "/", 3, {"Path", "Timestamp"});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/Videos/Game ", "/", 5, {"Path", "Timestamp"});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/Videos/Game of Thrones/Season 1/", "/", 6, {"Path", "Timestamp"});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/Videos/Game of Thr", " ", 4, {"Path", "Timestamp"});

        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 20, "", "/", 8, {"Path", "Timestamp"});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 200, "/", "/", 3, {"Path", "Timestamp"});

        // Request NULL columns
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "Photos/", "/", 7, {"ExtraData"});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "Photos/", "", 2, {"Unused1"});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "Music/", "/", 11, {"ExtraData"});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "/", "", 8, {"Unused1"});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 50, "Music/Nirvana", "/", 11, {"Int32Data"});

        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 333, "", "", 2, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 333, "", "/", 2, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 333, "", "", 3, {});
        TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 333, "", "/", 3, {});
    }

    Y_UNIT_TEST(MaxKeysAndSharding) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        TServer cleverServer = TServer(MakeObjectStorageServerSettings(port));
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);

        TFlatMsgBusClient annoyingClient(port);

        PrepareS3Data(cleverServer.GetRuntime(), annoyingClient);

        for (auto commonPrefix: {"/", "/Videos", "/Videos/", "/W", "/X",
                "/Videos/Game of", "/Videos/Game of Thrones/",
                "/Videos/Game of Thrones/Season 1",
                "/Videos/Game of Thrones/Season 1/"})
        {
            for (ui32 maxKeys = 1; maxKeys < 20; ++maxKeys) {
                TestS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, commonPrefix, "/", maxKeys, {});
            }
        }
    }

    Ydb::ObjectStorage::ListingResponse TestS3GenericListingRequest(const TVector<TString>& prefixColumns, const TString& pathPrefix, const TString& pathDelimiter,
                    const TVector<TString>& startAfterSuffixColumns,
                    const TVector<TString>& columnsToReturn, ui32 maxKeys,
                    Ydb::StatusIds_StatusCode expectedStatus = Ydb::StatusIds::SUCCESS,
                    const TString& expectedErrMessage = "")
    {
        TString pbPrefixCols = MakeTuplePb(prefixColumns);

        TString pbStartAfterSuffixCols = MakeTuplePb(startAfterSuffixColumns);

        Ydb::ObjectStorage::ListingResponse response;
        S3Listing(GRPC_PORT, "/dc-1/Dir/Table", pbPrefixCols, pathPrefix, pathDelimiter,
                    pbStartAfterSuffixCols, columnsToReturn, maxKeys, response);

        UNIT_ASSERT_VALUES_EQUAL(response.status(), expectedStatus);
        if (expectedErrMessage) {
            UNIT_ASSERT_VALUES_EQUAL(response.issues().size(), 1);
            auto &issueMessage = response.issues()[0];
            UNIT_ASSERT_VALUES_EQUAL(issueMessage.message(), expectedErrMessage);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(response.issues().size(), 0);
        }
        return response;
    }

    Ydb::ObjectStorage::ListingResponse TestS3ListingRequest(const TVector<TString>& prefixColumns,
                    const TString& pathPrefix, const TString& pathDelimiter,
                    const TString& startAfter, const TVector<TString>& columnsToReturn, ui32 maxKeys,
                    Ydb::StatusIds_StatusCode expectedStatus = Ydb::StatusIds::SUCCESS,
                    const TString& expectedErrMessage = "")
    {
        TVector<TString> startAfterSuffix;
        if (!startAfter.empty()) {
            startAfterSuffix.push_back(startAfter);
        }
        return TestS3GenericListingRequest(prefixColumns, pathPrefix, pathDelimiter,
                                           startAfterSuffix,
                                           columnsToReturn, maxKeys,
                                           expectedStatus, expectedErrMessage);
    }

    Y_UNIT_TEST(SchemaChecks) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        TServer cleverServer = TServer(MakeObjectStorageServerSettings(port));
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);

        TFlatMsgBusClient annoyingClient(port);

        PrepareS3Data(cleverServer.GetRuntime(), annoyingClient);

        cleverServer.GetRuntime()->SetLogPriority(NKikimrServices::MSGBUS_REQUEST, NActors::NLog::PRI_DEBUG);

        TestS3ListingRequest({}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Value for path column 'Hash' has type Uint64, expected Utf8");

        TestS3ListingRequest({""}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Invalid KeyPrefix: Cannot parse value of type Uint64 from text '' in tuple at position 0");

        TestS3ListingRequest({"AAA"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Invalid KeyPrefix: Cannot parse value of type Uint64 from text 'AAA' in tuple at position 0");

        TestS3ListingRequest({"-1"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Invalid KeyPrefix: Cannot parse value of type Uint64 from text '-1' in tuple at position 0");

        TestS3ListingRequest({"1"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::SUCCESS,
            "");

        TestS3ListingRequest({"1", "Bucket1", "/"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Value for path column 'Version' has type Uint64, expected Utf8");

        TestS3ListingRequest({"1", "Bucket1", "/Photos", "1"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Invalid KeyPrefix: Tuple size 4 is greater that expected size 3");

        TestS3ListingRequest({"1", "Bucket1", "/Photos", "/"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Invalid KeyPrefix: Tuple size 4 is greater that expected size 3");

        TestS3ListingRequest({"1", "2", "3"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Value for path column 'Version' has type Uint64, expected Utf8");

        TestS3ListingRequest({"1", "2", "3", "4"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Invalid KeyPrefix: Tuple size 4 is greater that expected size 3");

        TestS3ListingRequest({"1", "2", "3", "4", "5"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Invalid KeyPrefix: Tuple size 5 is greater that expected size 3");

        TestS3ListingRequest({"1", "2", "3", "4", "5", "6", "7", "8", "9", "10"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Invalid KeyPrefix: Tuple size 10 is greater that expected size 3");

        TestS3ListingRequest({"1"}, "/", "/", "", {"NonExistingColumn"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Unknown column 'NonExistingColumn'");

        TestS3ListingRequest({"1", "Bucket1"}, "/", "/", "abc", {"Path"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Invalid StartAfterKeySuffix: StartAfter parameter doesn't match PathPrefix");
    }

    Y_UNIT_TEST(Split) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        // The part-count gate reads the schemeshard's resolved snapshot,
        // which is baked at boot: set the control before the server starts,
        // not mid-test.
        Tests::TServerSettings::TControls controls;
        controls.MutableSchemeShardControls()->SetSplitMergePartCountLimit(-1);
        TServer cleverServer = TServer(MakeObjectStorageServerSettings(port).SetControls(controls));
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);

        TFlatMsgBusClient annoyingClient(port);

        PrepareS3Data(cleverServer.GetRuntime(), annoyingClient);

        cleverServer.GetRuntime()->SetLogPriority(NKikimrServices::MSGBUS_REQUEST, NActors::NLog::PRI_DEBUG);

        TestS3ListingRequest({"100", "Bucket100"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::SUCCESS,
            "");

        // Split shard #1 (where Bucket100 is stored)
        TVector<ui64> shards = annoyingClient.GetTablePartitions("/dc-1/Dir/Table");
        annoyingClient.SplitTablePartition("/dc-1/Dir/Table",
                "SourceTabletId: " + ToString(shards[1]) + " "
                "SplitBoundary { KeyPrefix { "
                "   Tuple { Optional { Uint64: 100 } } "
                "   Tuple { Optional { Text: 'Bucket100' } } "
                "   Tuple { Optional { Text: '/Vid' } } "
                "} }");

        TVector<ui64> shardsAfter = annoyingClient.GetTablePartitions("/dc-1/Dir/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size() + 1, shardsAfter.size());

        TestS3ListingRequest({"100", "Bucket100"}, "/", "/", "", {"Path"}, 10,
            Ydb::StatusIds::SUCCESS,
            "");

        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/", "/", "", 100500, {"Path"});
    }

    Y_UNIT_TEST(SuffixColumns) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        TServer cleverServer = TServer(MakeObjectStorageServerSettings(port));
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);
        TFlatMsgBusClient annoyingClient(port);

        PrepareS3Data(cleverServer.GetRuntime(), annoyingClient);

        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/AC DC/Shoot to Thrill.mp3", 55, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/AC DC/Shoot to Thrill.mp3", 66, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/AC DC/Shoot to Thrill.mp3", 77, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/AC DC/Shoot to Thrill.mp3", 88, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/AC DC/Shoot to Thrill.mp3", 666, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/AC DC/Thunderstruck.mp3", 66, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/rock.m3u", 111, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/rock.m3u", 222, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/rock.m3u", 333, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/Nirvana", 112, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/Nirvana/Smeels Like Teen Spirit.mp3", 100, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 50, "Bucket50", "Music/Nirvana/In Bloom.mp3", 120, 20, "", "Table");

        //
        cleverServer.GetRuntime()->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);

        TestS3GenericListingRequest({"50", "Bucket50"}, "Music/AC DC/", "/", {"Music/AC DC/Shoot to Thrill.mp3", "66"}, {"Path", "Version", "Data"}, 10,
            Ydb::StatusIds::SUCCESS,
            "");

        TestS3GenericListingRequest({"50", "Bucket50"}, "Music/AC DC/", "/", {"Music/AC DC/Shoot to Thrill.mp3"}, {"Path", "Version", "Timestamp"}, 10,
            Ydb::StatusIds::SUCCESS,
            "");

        TestS3GenericListingRequest({"50", "Bucket50"}, "Music/AC DC/", "/", {"Music/AC DC/Shoot to Thrill.mp3", "66", "abcd"}, {"Path", "Version"}, 10,
            Ydb::StatusIds::BAD_REQUEST,
            "Invalid StartAfterKeySuffix: Tuple size 3 is greater that expected size 2");
    }

    Y_UNIT_TEST(ManyDeletes) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        TServerSettings settings = MakeObjectStorageServerSettings(port);
        settings.NodeCount = 1;
        TServer cleverServer = TServer(settings);
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);

        // Disable shared cache to trigger restarts
        cleverServer.GetRuntime()->Send(NSharedCache::MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(0));

        TFlatMsgBusClient annoyingClient(port);

        PrepareS3Data(cleverServer.GetRuntime(), annoyingClient);

#ifdef NDEBUG
        const int N_ROWS = NSan::PlainOrUnderSanitizer(1000, 200);
#else
        const int N_ROWS = NSan::PlainOrUnderSanitizer(1000, 200);
#endif

        TString bigData(300, 'a');

        for (int i = 0; i < N_ROWS; ++i) {
            S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/A/Santa Barbara " + ToString(i), 1, 1100, bigData, "Table");
            S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/B/Santa Barbara " + ToString(i%4000), 1, 1100, bigData, "Table");
            S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/C/Santa Barbara " + ToString(i), 1, 1100, bigData, "Table");
            S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/D/Santa Barbara " + ToString(i), 1, 1100, bigData, "Table");
            if (i % 100 == 0)
                Cerr << ".";
        }
        Cerr << "\n";

        cleverServer.GetRuntime()->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_DEBUG);

        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/", "/", "", 1000, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/A/", "/", "", 1000, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/B/", "/", "", 1000, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/P/", "/", "", 1000, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/Photos/", "/", "", 1000, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/Videos/", "/", "", 1000, {});

        cleverServer.GetRuntime()->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_ERROR);

        for (int i = 0; i < N_ROWS/2; ++i) {
            S3DeleteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/A/Santa Barbara " + ToString(i), 1, "Table");
            S3DeleteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/B/Santa Barbara " + ToString(i), 1, "Table");
            S3DeleteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/C/Santa Barbara " + ToString(i), 1, "Table");
            S3DeleteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/D/Santa Barbara " + ToString(i), 1, "Table");
            if (i % 100 == 0)
                Cerr << ".";
        }
        Cerr << "\n";

        cleverServer.GetRuntime()->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_DEBUG);

        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/", "/", "", 1000, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/A/", "/", "", 1000, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/B/", "/", "", 1000, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/P/", "/", "", 1000, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/Photos/", "/", "", 1000, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 100, "/Videos/", "/", "", 1000, {});
    }

    Y_UNIT_TEST(TombstoneRestarts) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        TServerSettings serverSettings = MakeObjectStorageServerSettings(port);

        TStringStream ss;
        serverSettings.SetLogBackend(new TStreamWithContextLogBackend(&ss));

        TServer cleverServer = TServer(serverSettings);
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);

        // Disable shared cache to trigger restarts
        cleverServer.GetRuntime()->Send(NSharedCache::MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(0));

        TFlatMsgBusClient annoyingClient(port);
        PrepareS3Data(cleverServer.GetRuntime(), annoyingClient);

        const size_t N_ROWS = 4000;

        TString bigData(200, 'a');

        const size_t BULK_UPSERT_BATCH_SIZE = 500;
        for (size_t i = 0; i < N_ROWS; i += BULK_UPSERT_BATCH_SIZE) {
            const size_t batchEnd = i + BULK_UPSERT_BATCH_SIZE < N_ROWS ? i + BULK_UPSERT_BATCH_SIZE : N_ROWS;

            TVector<TString> paths;
            paths.reserve(batchEnd - i);
            for (size_t j = i; j < batchEnd; ++j) {
                paths.emplace_back("/Tomb/" + ToString(j));
            }

            S3BulkUpsertRows(cleverServer.GetRuntime(), 100, "Bucket100", paths, 1, 1100, bigData, "Table");
        }

        S3BulkDeleteRows(GRPC_PORT, 100, "Bucket100", "/Tomb/", "/Tomb0", 1, "Table");

        {
            size_t insertAfter = 100;
            TVector<TString> paths;
            paths.reserve(insertAfter);
            size_t last = N_ROWS + 1;
            for (size_t i = last; i < last + insertAfter; ++i) {
                paths.emplace_back("/Tomb/" + ToString(i));
            }

            S3BulkUpsertRows(cleverServer.GetRuntime(), 100, "Bucket100", paths, 1, 1100, bigData, "Table");
        }

        {
            size_t insertNonMatching = 500;
            TVector<TString> paths;
            paths.reserve(insertNonMatching);
            for (size_t i = 0; i < insertNonMatching; ++i) {
                paths.emplace_back("/Tomc/" + ToString(i));
            }

            S3BulkUpsertRows(cleverServer.GetRuntime(), 100, "Bucket100", paths, 1, 1100, bigData, "Table");
        }

        cleverServer.GetRuntime()->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_DEBUG);

        TVector<TString> commonPrefixes;
        TVector<TString> contents;
        DoS3Listing(GRPC_PORT, 100, "/Tomb/", "/", "", "", {}, 1, commonPrefixes, contents);
        UNIT_ASSERT_VALUES_EQUAL(0, commonPrefixes.size());
        UNIT_ASSERT_VALUES_EQUAL(1, contents.size());
        UNIT_ASSERT_VALUES_EQUAL("/Tomb/4001", contents[0]);

        auto restartsCount = [](const TString& log) {
            static const std::regex pattern(R"(restarted:\s*([0-9]+))");
            size_t lineEnd = log.size();
            while (lineEnd > 0) {
                size_t lineBegin = log.rfind(';', lineEnd - 1);
                if (lineBegin == TString::npos) {
                    lineBegin = 0;
                } else {
                    ++lineBegin;
                }

                const TStringBuf line(log.data() + lineBegin, lineEnd - lineBegin);
                std::cmatch match;
                if (std::regex_search(line.data(), line.data() + line.size(), match, pattern)) {
                    return FromString<ui32>(TStringBuf(match[1].first, static_cast<size_t>(match[1].length())));
                }

                if (lineBegin == 0) {
                    break;
                }
                lineEnd = lineBegin - 1;
            }
            return 0u;
        };

        ui32 restarts = restartsCount(ss.Str());
        // Without precharge it's in magnitude of 1000. With precharge it should be less than 10.
        UNIT_ASSERT_C(restarts <= 10, TStringBuilder() << "expected <= 10 restarts, got " << restarts);
    }

    Y_UNIT_TEST(CornerCases) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        TServer cleverServer = TServer(MakeObjectStorageServerSettings(port));
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);

        TFlatMsgBusClient annoyingClient(port);

        PrepareS3Data(cleverServer.GetRuntime(), annoyingClient);

        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 750, "Bucket750", "foo/1.mp4", 55, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 750, "Bucket750", "foo/bar/1.mp3", 55, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 750, "Bucket750", "foo/bar0", 55, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 750, "Bucket750", "foo/cat.jpg", 55, 10, "", "Table");

        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 750, "foo/", "/", "", 10, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 750, "foo/", "/", "foo/1.mp4", 1, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 750, "foo/", "/", "foo/bar/", 1, {});
        CompareS3Listing(cleverServer.GetRuntime(), annoyingClient, 750, "foo/", "/", "foo/bar0", 1, {});

        TVector<TString> commonPrefixes;
        TVector<TString> contents;

        auto continuationToken = DoS3Listing(GRPC_PORT, 750, "foo/", "/", "", "", {}, 1, commonPrefixes, contents);

        UNIT_ASSERT(continuationToken);
        UNIT_ASSERT_EQUAL(1, contents.size());
        UNIT_ASSERT_EQUAL(0, commonPrefixes.size());
        UNIT_ASSERT_STRINGS_EQUAL("foo/1.mp4", contents[0]);

        continuationToken = DoS3Listing(GRPC_PORT, 750, "foo/", "/", "", continuationToken, {}, 1, commonPrefixes, contents);

        UNIT_ASSERT(continuationToken);
        UNIT_ASSERT_EQUAL(0, contents.size());
        UNIT_ASSERT_EQUAL(1, commonPrefixes.size());
        UNIT_ASSERT_STRINGS_EQUAL("foo/bar/", commonPrefixes[0]);

        continuationToken = DoS3Listing(GRPC_PORT, 750, "foo/", "/", "", continuationToken, {}, 1, commonPrefixes, contents);

        UNIT_ASSERT(continuationToken);
        UNIT_ASSERT_EQUAL(1, contents.size());
        UNIT_ASSERT_EQUAL(0, commonPrefixes.size());
        UNIT_ASSERT_STRINGS_EQUAL("foo/bar0", contents[0]);

        continuationToken = DoS3Listing(GRPC_PORT, 750, "foo/", "/", "", continuationToken, {}, 1, commonPrefixes, contents);

        UNIT_ASSERT(continuationToken);
        UNIT_ASSERT_EQUAL(1, contents.size());
        UNIT_ASSERT_EQUAL(0, commonPrefixes.size());
        UNIT_ASSERT_STRINGS_EQUAL("foo/cat.jpg", contents[0]);

        continuationToken = DoS3Listing(GRPC_PORT, 750, "foo/", "/", "", continuationToken, {}, 1, commonPrefixes, contents);

        UNIT_ASSERT(!continuationToken);
        UNIT_ASSERT_EQUAL(0, contents.size());
        UNIT_ASSERT_EQUAL(0, commonPrefixes.size());
    }

    Y_UNIT_TEST(TestFilter) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        TServer cleverServer = TServer(MakeObjectStorageServerSettings(port));
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);

        TFlatMsgBusClient annoyingClient(port);

        CreateS3Table(annoyingClient);

        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/b.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/c.jpg", 1, 10, "", "Table");

        // This folder should not be shown, as boolean flag is false
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/folder/a.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/folder/b.jpg", 1, 10, "", "Table", false);

        // This folder should be shown
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/games/a.jpg", 1, 10, "", "Table");

        // This folder should be shown, as one file is hidden, and one is not
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/inner/a.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/inner/b.jpg", 1, 10, "", "Table");

        // This folder should be shown, as one file in nested folder is hidden, and one is not
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test/inner/a.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test/inner/b.jpg", 1, 10, "", "Table");

        // This folder should not be shown
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test2/inner/a.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test2/inner/b.jpg", 1, 10, "", "Table", false);

        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test3/inner/inner2/a.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test3/inner/inner2/b.jpg", 1, 10, "", "Table");

        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test4/inner/inner2/a.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test4/inner/inner2/b.jpg", 1, 10, "", "Table", false);

        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test5/inner/inner2/a.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test5/inner/inner2/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test5/inner/inner2/c.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test5/inner/inner2/d.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test5/inner/inner2/e.jpg", 1, 10, "", "Table", false);

        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/a.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/b.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/inner/a.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/inner/b.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/inner/inner2/a.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/inner/inner2/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/inner/inner2/c.jpg", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/xyz.io", 1, 10, "", "Table", false);
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/yyyyy.txt", 1, 10, "", "Table", false);

        {
            TVector<TString> folders;
            TVector<TString> files;
            DoS3Listing(GRPC_PORT, 100, "/Photos/", "/", "", "", {}, 1000, folders, files, Ydb::ObjectStorage::ListingRequest_EMatchType_EQUAL);

            TVector<TString> expectedFolders = {"/Photos/games/", "/Photos/inner/", "/Photos/test/", "/Photos/test3/", "/Photos/test5/", "/Photos/test6/"};
            TVector<TString> expectedFiles = {"/Photos/a.jpg", "/Photos/c.jpg"};

            UNIT_ASSERT_VALUES_EQUAL(expectedFolders, folders);
            UNIT_ASSERT_VALUES_EQUAL(expectedFiles, files);
        }

        {
            TVector<TString> folders;
            TVector<TString> files;
            DoS3Listing(GRPC_PORT, 100, "/Photos/", "/", "", "", {}, 1000, folders, files, Ydb::ObjectStorage::ListingRequest_EMatchType_NOT_EQUAL);

            TVector<TString> expectedFolders = {"/Photos/folder/", "/Photos/inner/", "/Photos/test/", "/Photos/test2/", "/Photos/test3/", "/Photos/test4/", "/Photos/test5/", "/Photos/test6/"};
            TVector<TString> expectedFiles = {"/Photos/b.jpg"};

            UNIT_ASSERT_VALUES_EQUAL(expectedFolders, folders);
            UNIT_ASSERT_VALUES_EQUAL(expectedFiles, files);
        }
    }

    Y_UNIT_TEST(TestSkipShards) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        TServerSettings serverSettings = MakeObjectStorageServerSettings(port);

        TStringStream ss;

        serverSettings.SetLogBackend(new TStreamLogBackend(&ss));

        TServer cleverServer = TServer(serverSettings);
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);

        TFlatMsgBusClient annoyingClient(port);

        annoyingClient.InitRoot();
        annoyingClient.MkDir("/dc-1", "Dir");
        annoyingClient.CreateTable("/dc-1/Dir",
            R"(Name: "Table"
                Columns { Name: "Hash"      Type: "Uint64"}
                Columns { Name: "Name"      Type: "Utf8"}
                Columns { Name: "Path"      Type: "Utf8"}
                Columns { Name: "Version"   Type: "Uint64"}
                Columns { Name: "Timestamp" Type: "Uint64"}
                Columns { Name: "Data"      Type: "String"}
                Columns { Name: "ExtraData" Type: "String"}
                Columns { Name: "Int32Data" Type: "Int32"}
                Columns { Name: "Unused1"   Type: "Uint32"}
                Columns { Name: "SomeBool"  Type: "Bool"}
                KeyColumnNames: [
                    "Hash",
                    "Name",
                    "Path",
                    "Version"
                    ]
                SplitBoundary { KeyPrefix {
                    Tuple { Optional { Uint64 : 100 }}
                    Tuple { Optional { Text : 'Bucket100' }}
                    Tuple { Optional { Text : '/Photos/test5/inner/inner2/a.jpg' }}
                }}
                SplitBoundary { KeyPrefix {
                    Tuple { Optional { Uint64 : 100 }}
                    Tuple { Optional { Text : 'Bucket100' }}
                    Tuple { Optional { Text : '/Photos/test6/a.jpg' }}
                }}
            )");

        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/c.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/folder/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/folder/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/games/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/inner/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/inner/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test/inner/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test/inner/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test2/inner/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test2/inner/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test3/inner/inner2/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test3/inner/inner2/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test4/inner/inner2/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test4/inner/inner2/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test5/inner/inner2/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test5/inner/inner2/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test5/inner/inner2/c.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test5/inner/inner2/d.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test5/inner/inner2/e.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/inner/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/inner/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/inner/inner2/a.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/inner/inner2/b.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/inner/inner2/c.jpg", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/xyz.io", 1, 10, "", "Table");
        S3WriteRow(cleverServer.GetRuntime(), annoyingClient, 100, "Bucket100", "/Photos/test6/yyyyy.txt", 1, 10, "", "Table");

        const auto& runtime = cleverServer.GetRuntime();

        runtime->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_DEBUG);

        TVector<TString> folders;
        TVector<TString> files;
        DoS3Listing(GRPC_PORT, 100, "/", "/", "", "", {}, 1000, folders, files, Ydb::ObjectStorage::ListingRequest_EMatchType_EQUAL);

        TVector<TString> expectedFolders = {"/Photos/"};
        TVector<TString> expectedFiles = {};

        TString log = ss.Str();
        TString sub = "S3 Listing: start at key";

        int count = 0;
        size_t pos = log.find(sub);

        while (pos != TString::npos) {
            ++count;
            pos = log.find(sub, pos + sub.length());
        }

        UNIT_ASSERT_VALUES_EQUAL(expectedFolders, folders);
        UNIT_ASSERT_VALUES_EQUAL(expectedFiles, files);
        // Three partitions, second should be skipped, because it's next prefix of /Photos/ (/Photos0) exceeds
        // the range of second partition. Third (last) partition will always be checked.
        UNIT_ASSERT_EQUAL(2, count);
    }

    Y_UNIT_TEST(Decimal) {
        TPortManager pm;
        ui16 port = pm.GetPort(2134);
        TServerSettings serverSettings = MakeObjectStorageServerSettings(port, true);
        TServer cleverServer = TServer(serverSettings);
        GRPC_PORT = pm.GetPort(2135);
        cleverServer.EnableGRpc(GRPC_PORT);

        TFlatMsgBusClient annoyingClient(port);
        annoyingClient.InitRoot();
        annoyingClient.MkDir("/dc-1", "Dir");
        annoyingClient.CreateTable("/dc-1/Dir",
            R"_(Name: "Table"
                Columns { Name: "Hash"      Type: "Uint64"}
                Columns { Name: "Name"      Type: "Utf8"}
                Columns { Name: "Path"      Type: "Utf8"}
                Columns { Name: "Version"   Type: "Uint64"}
                Columns { Name: "DecimalData" Type: "Decimal"}
                Columns { Name: "Decimal35Data" Type: "Decimal(35,10)"}
                KeyColumnNames: [
                    "Hash",
                    "Name",
                    "Path",
                    "Version"
                    ]
            )_");

        TString insertRowQuery =  R"(
                    (
                    (let key '(
                        '('Hash (Uint64 '%llu))
                        '('Name (Utf8 '"%s"))
                        '('Path (Utf8 '"%s"))
                        '('Version (Uint64 '%llu))
                    ))
                    (let value '(
                        '('DecimalData (Decimal '"%s" '22 '9))
                        '('Decimal35Data (Decimal '"%s" '35 '10))
                    ))
                    (let ret_ (AsList
                        (UpdateRow '/dc-1/Dir/%s key value)
                    ))
                    (return ret_)
                    )
                )";

        annoyingClient.FlatQuery(cleverServer.GetRuntime(), Sprintf(insertRowQuery.data(), 100, "Bucket100", "/Path1", 1, "123.321", "355555555555555.123456789", "Table" ));

        Ydb::ObjectStorage::ListingResponse response = TestS3ListingRequest({"100", "Bucket100"}, "/", "/", "", {"DecimalData", "Decimal35Data"}, 10,
            Ydb::StatusIds::SUCCESS,
            "");

        Ydb::ResultSet resultSet = response.contents();
        UNIT_ASSERT_VALUES_EQUAL(resultSet.columns_size(), 4);
        UNIT_ASSERT_STRINGS_EQUAL(resultSet.columns(2).name(), "Decimal35Data");
        UNIT_ASSERT_VALUES_EQUAL(resultSet.columns(2).type().optional_type().item().decimal_type().precision(), 35);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.columns(2).type().optional_type().item().decimal_type().scale(), 10);
        UNIT_ASSERT_STRINGS_EQUAL(resultSet.columns(3).name(), "DecimalData");
        UNIT_ASSERT_VALUES_EQUAL(resultSet.columns(3).type().optional_type().item().decimal_type().precision(), 22);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.columns(3).type().optional_type().item().decimal_type().scale(), 9);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.rows(0).items(2).low_128(), 975580256289238738);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.rows(0).items(2).high_128(), 192747);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.rows(0).items(3).low_128(), 123321000000);
    }
}

}}
