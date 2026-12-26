#include "ut_helpers/ut_backup_restore_common.h"

#include <ydb/public/api/protos/ydb_coordination.pb.h>
#include <ydb/public/api/protos/ydb_import.pb.h>
#include <ydb/public/api/protos/ydb_rate_limiter.pb.h>

#include <ydb/core/backup/common/checksum.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/base/hive.h>
#include <ydb/core/base/localdb.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/discovery/discovery.h>
#include <ydb/core/kesus/tablet/events.h>
#include <ydb/core/kqp/common/compilation/column_expressions.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/metering/metering.h>
#include <ydb/core/mind/tenant_pool.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/s3_settings.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/scheme/table_digest/table_digest.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/tablet_flat/flat_boot_cookie.h>
#include <ydb/core/testlib/actor_helpers.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/schemeshard_billing_helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/test_with_reboots.h>
#include <ydb/core/tx/tx_allocator_client/actor_client.h>
#include <ydb/core/wrappers/events/get_object.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/core/ydb_convert/kesus_description.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/topic_description.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/library/testlib/backup_test_enums/backup_test_enums.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/testlib/parquet_helpers/parquet_helpers.h>

#include <parquet/file_reader.h>

#include <yql/essentials/public/issue/protos/issue_severity.pb.h>
#include <yql/essentials/public/udf/udf_data_type.h>
#include <yql/essentials/types/binary_json/write.h>
#include <yql/essentials/types/dynumber/dynumber.h>
#include <yql/essentials/types/uuid/uuid.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/streams/zstd/zstd.h>
#include <library/cpp/string_utils/quote/quote.h>
#include <library/cpp/testing/hook/hook.h>

#include <util/folder/path.h>
#include <util/folder/tempdir.h>
#include <util/stream/file.h>

#include <contrib/libs/double-conversion/double-conversion/ieee.h>
#include <contrib/libs/zstd/include/zstd.h>

#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/size_literals.h>
#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/string/escape.h>
#include <util/string/hex.h>
#include <util/string/join.h>
#include <util/string/printf.h>

#include <google/protobuf/text_format.h>
#include <google/protobuf/util/field_comparator.h>
#include <google/protobuf/util/message_differencer.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <regex>
#include <utility>

using namespace NKikimr::NSchemeShard;
using namespace NKikimr::NWrappers::NTestHelpers;
using namespace NKikimr;
using namespace NKikimrSchemeOp;
using namespace NSchemeShardUT_Private;

using namespace NKikimr::Tests;

namespace {

    Y_TEST_HOOK_BEFORE_RUN(InitAwsAPI) {
        NKikimr::InitAwsAPI();
    }

    Y_TEST_HOOK_AFTER_RUN(ShutdownAwsAPI) {
        NKikimr::ShutdownAwsAPI();
    }

    const TString EmptyYsonStr = R"([[[[];%false]]])";

    TString GenerateScheme(const TPathDescription& pathDesc) {
        UNIT_ASSERT(pathDesc.HasTable());
        const auto& tableDesc = pathDesc.GetTable();

        Ydb::Table::CreateTableRequest scheme;
        NKikimrMiniKQL::TType mkqlKeyType;

        scheme.mutable_primary_key()->CopyFrom(tableDesc.GetKeyColumnNames());
        FillColumnDescription(scheme, mkqlKeyType, tableDesc);
        FillIndexDescription(scheme, tableDesc);
        FillStorageSettings(scheme, tableDesc);
        FillColumnFamilies(scheme, tableDesc);
        FillAttributes(scheme, pathDesc);
        FillTableBoundary(scheme, tableDesc, mkqlKeyType);
        FillPartitioningSettings(scheme, tableDesc);
        FillKeyBloomFilter(scheme, tableDesc);
        FillReadReplicasSettings(scheme, tableDesc);

        TString result;
        UNIT_ASSERT(google::protobuf::TextFormat::PrintToString(scheme, &result));

        return result;
    }

    TString GenerateScheme(const NKikimrScheme::TEvDescribeSchemeResult& describeResult) {
        UNIT_ASSERT(describeResult.HasPathDescription());
        return GenerateScheme(describeResult.GetPathDescription());
    }

    TString GenerateTableDescription(const NKikimrScheme::TEvDescribeSchemeResult& describeResult) {
        UNIT_ASSERT(describeResult.HasPathDescription());
        UNIT_ASSERT(describeResult.GetPathDescription().HasTable());
        const auto& tableDesc = describeResult.GetPathDescription().GetTable();

        TTableDescription scheme;
        scheme.MutableColumns()->CopyFrom(tableDesc.GetColumns());
        scheme.MutableKeyColumnNames()->CopyFrom(tableDesc.GetKeyColumnNames());

        TString schemeStr;
        UNIT_ASSERT(google::protobuf::TextFormat::PrintToString(scheme, &schemeStr));

        return schemeStr;
    }

    struct TDataWithChecksum {
        TString Data;
        TString Checksum;

        TDataWithChecksum() = default;

        TDataWithChecksum(TString&& data)
            : Data(std::move(data))
            , Checksum(NBackup::ComputeChecksum(Data))
        {}

        TDataWithChecksum(const char* data)
            : TDataWithChecksum(TString(data))
        {}

        TDataWithChecksum& operator=(const TString& data) {
            *this = data.data();
            return *this;
        }

        TDataWithChecksum& operator=(const char* data) {
            Data = data;
            Checksum = NBackup::ComputeChecksum(Data);
            return *this;
        }

        operator TString() const {
            return Data;
        }

        operator bool() const {
            return !Data.empty();
        }
    };

    struct TTestData {
        TDataWithChecksum RawData;
        TString Data; // RawData after compression/encryption
        TString YsonStr;
        EDataFormat DataFormat = EDataFormat::YdbDump;
        ECompressionCodec CompressionCodec;

        TTestData(TString csvData, TString ysonStr, ECompressionCodec codec = ECompressionCodec::None)
            : RawData(std::move(csvData))
            , Data(RawData)
            , YsonStr(std::move(ysonStr))
            , CompressionCodec(codec)
        {
        }

        // The extension of the raw data, which the checksum is of.
        TString RawExt() const {
            switch (DataFormat) {
            case EDataFormat::YdbDump:
                return ".csv";
            case EDataFormat::Parquet:
                return ".parquet";
            case EDataFormat::Invalid:
                UNIT_ASSERT_C(false, "Invalid data format");
                break;
            }

            return {};
        }

        TString Ext() const {
            TStringBuilder result;
            result << RawExt();

            switch (CompressionCodec) {
            case ECompressionCodec::None:
                break;
            case ECompressionCodec::Zstd:
                result << ".zst";
                break;
            case ECompressionCodec::Invalid:
                UNIT_ASSERT_C(false, "Invalid compression codec");
                break;
            }

            return result;
        }
    };

    struct TImportChangefeed {
        TDataWithChecksum Changefeed;
        TDataWithChecksum Topic;
    };

    struct TTestDataWithScheme {
        TDataWithChecksum Metadata = R"({"version": 0})";
        EPathType Type = EPathTypeTable;
        TDataWithChecksum Scheme;
        TDataWithChecksum CreationQuery;
        TDataWithChecksum SysViewDescription;
        TDataWithChecksum Permissions;
        TImportChangefeed Changefeed;
        TVector<TTestData> Data;
        TDataWithChecksum Topic;

        TTestDataWithScheme() = default;

        TTestDataWithScheme(TString&& scheme, TVector<TTestData>&& data)
            : Scheme(std::move(scheme))
            , Data(std::move(data))
        {
        }
    };

    TTestData GenerateTestData(const TString& keyPrefix, ui32 count) {
        TStringBuilder csv;
        TStringBuilder yson;
        const auto numWidth = ToString(count).size();

        for (ui32 i = 1; i <= count; ++i) {
            // make the string keys ordered lexicographically.
            const auto keyValue = keyPrefix
                ? TStringBuilder() << keyPrefix << LeftPad(i, numWidth, '0')
                : TStringBuilder() << i;

            // csv
            if (keyPrefix) {
                csv << "\"" << keyValue << "\",";
            } else {
                csv << keyValue << ",";
            }

            csv << "\"" << "value" << i << "\"" << Endl;

            // yson
            if (i == 1) {
                yson << "[[[[";
            } else {
                yson << ";";
            }

            yson << "["
                << "[\"" << keyValue << "\"];"
                << "[\"" << "value" << i << "\"]"
            << "]";

            if (i == count) {
                yson << "];\%false]]]";
            }
        }

        return TTestData(std::move(csv), std::move(yson));
    }

    TString ZstdCompress(const TStringBuf src) {
        TString compressed;
        compressed.resize(ZSTD_compressBound(src.size()));

        const auto res = ZSTD_compress(compressed.Detach(), compressed.size(), src.data(), src.size(), ZSTD_CLEVEL_DEFAULT);
        UNIT_ASSERT_C(!ZSTD_isError(res), "Zstd error: " << ZSTD_getErrorName(res));
        compressed.resize(res);

        return compressed;
    }

    TTestData GenerateZstdTestData(const TString& keyPrefix, ui32 count, ui32 rowsPerFrame = 0) {
        auto data = GenerateTestData(keyPrefix, count);
        if (!rowsPerFrame) {
            rowsPerFrame = count;
        }

        TString compressed;
        ui32 start = 0;
        ui32 rowsInFrame = 0;

        for (ui32 i = 0; i < data.Data.size(); ++i) {
            const auto c = data.Data[i];
            const bool last = i == data.Data.size() - 1;

            if (last) {
                UNIT_ASSERT(c == '\n');
            }

            if (c == '\n') {
                if (++rowsInFrame == rowsPerFrame || last) {
                    compressed.append(ZstdCompress(TStringBuf(&data.Data[start], i + 1 - start)));

                    start = i + 1;
                    rowsInFrame = 0;
                }
            }
        }

        data.Data = std::move(compressed);
        data.CompressionCodec = ECompressionCodec::Zstd;

        return data;
    }

    TTestData GenerateTestData(ECompressionCodec codec, const TString& keyPrefix, ui32 count) {
        switch (codec) {
        case ECompressionCodec::None:
            return GenerateTestData(keyPrefix, count);
        case ECompressionCodec::Zstd:
            return GenerateZstdTestData(keyPrefix, count);
        case ECompressionCodec::Invalid:
            UNIT_ASSERT_C(false, "Invalid compression codec");
            Y_ABORT("unreachable");
        }
    }

    // A Parquet data file of a Utf8 key and a nullable Utf8 value; the YSON is what
    // ReadTable gives.
    TTestData GenerateParquetTestData(
        const TVector<std::pair<TString, TMaybe<TString>>>& rows,
        i64 rowGroupSize = 16)
    {
        TStringBuilder yson;
        yson << "[[[[";
        for (size_t i = 0; i < rows.size(); ++i) {
            if (i) {
                yson << ";";
            }
            yson << "[[\"" << rows[i].first << "\"];";
            if (rows[i].second) {
                yson << "[\"" << *rows[i].second << "\"]";
            } else {
                yson << "#";
            }
            yson << "]";
        }
        yson << "];%false]]]";

        TTestData data(NTestUtils::BuildUtf8KeyValueParquet(rows, rowGroupSize), std::move(yson));
        data.DataFormat = EDataFormat::Parquet;
        return data;
    }

    TTestDataWithScheme GenerateTestData(
        const TTypedScheme& typedScheme,
        const TVector<std::pair<TString, ui64>>& shardsConfig = {{"a", 1}},
        const TString& permissions = "",
        const TString& metadata = R"({"version": 1})",
        ECompressionCodec codec = ECompressionCodec::None
    ) {
        TTestDataWithScheme result;
        result.Type = typedScheme.Type;
        result.Permissions = permissions;
        result.Metadata = metadata;

        switch (typedScheme.Type) {
        case EPathTypeTable:
            result.Scheme = typedScheme.Scheme;
            for (const auto& [keyPrefix, count] : shardsConfig) {
                result.Data.emplace_back(GenerateTestData(codec, keyPrefix, count));
            }
            break;
        case EPathTypeColumnTable:
            result.Scheme = typedScheme.Scheme;
            for (const auto& [keyPrefix, count] : shardsConfig) {
                result.Data.emplace_back(GenerateTestData(codec, keyPrefix, count));
            }
            break;
        case EPathTypeView:
        case EPathTypeReplication:
        case EPathTypeTransfer:
        case EPathTypeExternalDataSource:
        case EPathTypeExternalTable:
            result.CreationQuery = typedScheme.Scheme;
            break;
        case EPathTypeSysView:
            result.SysViewDescription = typedScheme.Scheme;
            break;
        case EPathTypeCdcStream:
            result.Changefeed.Changefeed = typedScheme.Scheme;
            result.Changefeed.Topic = typedScheme.Attributes.GetTopicDescription();
            break;
        case EPathTypePersQueueGroup:
            result.Topic = typedScheme.Scheme;
            break;
        default:
            UNIT_FAIL("cannot create sample test data for the scheme object type: " << typedScheme.Type);
            return {};
        }

        return result;
    }

    THashMap<TString, TString> ConvertTestData(const THashMap<TString, TTestDataWithScheme>& data) {
        THashMap<TString, TString> result;

        for (const auto& [rawPrefix, item] : data) {
            TString prefix = rawPrefix;
            if (!prefix.empty() && !prefix.StartsWith('/')) {
                prefix = "/" + prefix;
            }

            bool withChecksum = item.Metadata.Data != R"({"version": 0})";

            auto metadataKey = prefix + "/metadata.json";
            result.emplace(metadataKey, item.Metadata);
            if (withChecksum) {
                result.emplace(NBackup::ChecksumKey(metadataKey), item.Metadata.Checksum);
            }

            switch (item.Type) {
            case EPathTypeTable:
            case EPathTypeColumnTable: {
                auto schemeKey = prefix + "/scheme.pb";
                result.emplace(schemeKey, item.Scheme);
                if (withChecksum) {
                    result.emplace(NBackup::ChecksumKey(schemeKey), item.Scheme.Checksum);
                }
                break;
            }
            case EPathTypeView: {
                auto viewKey = prefix + "/create_view.sql";
                result.emplace(viewKey, item.CreationQuery);
                if (withChecksum) {
                    result.emplace(NBackup::ChecksumKey(viewKey), item.CreationQuery.Checksum);
                }
                break;
            }
            case EPathTypeSysView: {
                auto sysViewKey = prefix + "/system_view.pb";
                result.emplace(sysViewKey, item.SysViewDescription);
                if (withChecksum) {
                    result.emplace(NBackup::ChecksumKey(sysViewKey), item.SysViewDescription.Checksum);
                }
                break;
            }
            case EPathTypeReplication: {
                auto replicationKey = prefix + "/create_async_replication.sql";
                result.emplace(replicationKey, item.CreationQuery);
                if (withChecksum) {
                    result.emplace(NBackup::ChecksumKey(replicationKey), item.CreationQuery.Checksum);
                }
                break;
            }
            case EPathTypeTransfer: {
                auto transferKey = prefix + "/create_transfer.sql";
                result.emplace(transferKey, item.CreationQuery);
                if (withChecksum) {
                    result.emplace(NBackup::ChecksumKey(transferKey), item.CreationQuery.Checksum);
                }
                break;
            }
            case EPathTypeExternalDataSource: {
                auto externalDataSourceKey = prefix + "/create_external_data_source.sql";
                result.emplace(externalDataSourceKey, item.CreationQuery);
                if (withChecksum) {
                    result.emplace(NBackup::ChecksumKey(externalDataSourceKey), item.CreationQuery.Checksum);
                }
                break;
            }
            case EPathTypeExternalTable: {
                auto externalTableKey = prefix + "/create_external_table.sql";
                result.emplace(externalTableKey, item.CreationQuery);
                if (withChecksum) {
                    result.emplace(NBackup::ChecksumKey(externalTableKey), item.CreationQuery.Checksum);
                }
                break;
            }
            case EPathTypeCdcStream: {
                auto changefeedKey = prefix +  "/changefeed_description.pb";
                auto topicKey = prefix +  "/topic_description.pb";
                result.emplace(changefeedKey, item.Changefeed.Changefeed);
                result.emplace(topicKey, item.Changefeed.Topic);
                if (withChecksum) {
                    result.emplace(NBackup::ChecksumKey(changefeedKey), item.Changefeed.Changefeed.Checksum);
                    result.emplace(NBackup::ChecksumKey(topicKey), item.Changefeed.Topic.Checksum);
                }
                break;
            }
            case EPathTypePersQueueGroup: {
                auto topicKey = prefix + "/create_topic.pb";
                result.emplace(topicKey, item.Topic);
                if (withChecksum) {
                    result.emplace(NBackup::ChecksumKey(topicKey), item.Topic.Checksum);
                }
                break;
            }
            default:
                UNIT_FAIL("cannot determine key for the scheme object type: " << item.Type);
                return {};
            }

            if (item.Permissions) {
                auto permissionsKey = prefix + "/permissions.pb";
                result.emplace(permissionsKey, item.Permissions);
                if (withChecksum) {
                    result.emplace(NBackup::ChecksumKey(permissionsKey), item.Permissions.Checksum);
                }
            }

            for (ui32 i = 0; i < item.Data.size(); ++i) {
                const auto& data = item.Data.at(i);
                result.emplace(Sprintf("%s/data_%02d%s", prefix.data(), i, data.Ext().c_str()), data.Data);
                if (withChecksum) {
                    auto rawDataKey = Sprintf("%s/data_%02d%s", prefix.data(), i, data.RawExt().c_str());
                    result.emplace(NBackup::ChecksumKey(rawDataKey), data.RawData.Checksum);
                }
            }
        }

        return result;
    }

    THashMap<TString, TString> ConvertTestData(const TTestDataWithScheme& data) {
        return ConvertTestData({{"", data}});
    }

    struct TReadKeyDesc {
        TString Name;
        TString Type;
        TString Atom;
    };

    using TDelayFunc = std::function<bool(TAutoPtr<IEventHandle>&)>;

    auto SetDelayObserver(TTestActorRuntime& runtime, THolder<IEventHandle>& delayed, TDelayFunc delayFunc) {
        return runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (delayFunc(ev)) {
                delayed.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
    }

    void WaitForDelayed(TTestActorRuntime& runtime, THolder<IEventHandle>& delayed, TTestActorRuntime::TEventObserver prevObserver) {
        if (!delayed) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) -> bool {
                return bool(delayed);
            });
            runtime.DispatchEvents(opts);
        }

        runtime.SetObserverFunc(prevObserver);
    }

} // anonymous

Y_UNIT_TEST_SUITE(TRestoreTests) {
    void RestoreNoWait(TTestBasicRuntime& runtime, ui64& txId,
            ui16 port, THolder<TS3Mock>& s3Mock, TVector<TTestData>&& data, ui32 readBatchSize = 128,
            bool validateChecksums = false, ui32 numberOfRetries = 0) {

        const auto desc = DescribePath(runtime, "/MyRoot/Table", true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);

        TTestDataWithScheme backup(GenerateScheme(desc), std::move(data));
        if (validateChecksums) {
            backup.Metadata = R"({"version": 1})"; // the mock serves the checksums
        }
        s3Mock.Reset(new TS3Mock(ConvertTestData(backup), TS3Mock::TSettings(port)));
        UNIT_ASSERT(s3Mock->Start());

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);

        TestRestore(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableName: "Table"
            TableDescription {
                %s
            }
            NumberOfRetries: %u
            S3Settings {
                Endpoint: "localhost:%d"
                Scheme: HTTP
                Limits {
                    ReadBatchSize: %d
                }
            }
            ValidateChecksums: %s
        )", GenerateTableDescription(desc).data(), numberOfRetries, port, readBatchSize,
            validateChecksums ? "true" : "false"));
    }

    void Restore(TTestBasicRuntime& runtime, TTestEnv& env, const TString& creationScheme, TVector<TTestData>&& data, ui32 readBatchSize = 128) {
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", creationScheme);
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        THolder<TS3Mock> s3Mock;

        RestoreNoWait(runtime, txId, portManager.GetPort(), s3Mock, std::move(data), readBatchSize);
        env.TestWaitNotification(runtime, txId);
    }

    void Restore(TTestBasicRuntime& runtime, const TString& creationScheme, TVector<TTestData>&& data, bool enableDirectPartImport, ui32 readBatchSize = 128) {
        TTestEnv env(runtime, TTestEnvOptions().EnableParameterizedDecimal(true));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDirectPartImport);
        Restore(runtime, env, creationScheme, std::move(data), readBatchSize);
    }

    Y_UNIT_TEST_TWIN(ClientDataWritesDisabled, directParts) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableClientModifications(false);
        runtime.GetAppData().AdministrationAllowedSIDs = {"admin@builtin"};
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(directParts);

        const auto data = GenerateTestData("", 3);
        Restore(runtime, env, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data});

        const auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldSucceedOnSingleShardTable, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto data = GenerateTestData(Codec, "a", 1);

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data}, EnableDataShardDirectPartImport);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    bool CheckDefaultFromSequence(const TTableDescription& desc) {
        for (const auto& column: desc.GetColumns()) {
            if (column.GetName() == "key") {
                switch (column.GetDefaultValueCase()) {
                    case TColumnDescription::kDefaultFromSequence: {
                        const auto& fromSequence = column.GetDefaultFromSequence();
                        return fromSequence == "myseq";
                    }
                    default: break;
                }
                break;
            }
        }
        return false;
    }

    bool CheckDefaultFromLiteral(const TTableDescription& desc) {
        for (const auto& column: desc.GetColumns()) {
            if (column.GetName() == "value") {
                switch (column.GetDefaultValueCase()) {
                    case TColumnDescription::kDefaultFromLiteral: {
                        const auto& fromLiteral = column.GetDefaultFromLiteral();

                        TString str;
                        google::protobuf::TextFormat::PrintToString(fromLiteral, &str);

                        TString result = R"(type {
  optional_type {
    item {
      type_id: UTF8
    }
  }
}
value {
  items {
    text_value: "value1"
  }
}
)";
                        return str == result;
                    }
                    default: break;
                }
                break;
            }
        }
        return false;
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldSucceedWithDefaultFromLiteral, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto data = GenerateTestData(Codec, "a", 1);

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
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
                            text_value: "value1"
                        }
                    }
                }
            }
            KeyColumnNames: ["key"]
        )", {data}, EnableDataShardDirectPartImport);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);

        const auto desc = DescribePath(runtime, "/MyRoot/Table", true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);

        const auto& table = desc.GetPathDescription().GetTable();

        UNIT_ASSERT_C(CheckDefaultFromLiteral(table), "Invalid default value");
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldSucceedWithDefaultFromExpression, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDefaultFromExpression(true);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        const auto data = GenerateTestData(Codec, "a", 1);
        constexpr char defaultExpr[] = "IF(RandomNumber(1) = 0ul, 'fallback'u, 'other'u)";
        Restore(runtime, env, Sprintf(R"pb(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns {
                Name: "value"
                Type: "Utf8"
                DefaultFromExpression {
                    ExprText: "%s"
                    Stored: true
                    Writable: true
                }
            }
            KeyColumnNames: ["key"]
        )pb", defaultExpr), {data});

        const auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);

        const auto desc = DescribePath(runtime, "/MyRoot/Table", true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);
        const auto& table = desc.GetPathDescription().GetTable();
        const auto* value = FindIfPtr(table.GetColumns(), [](const auto& column) { return column.GetName() == "value"; });
        UNIT_ASSERT_C(value && value->HasDefaultFromExpression(), table.ShortDebugString());
        const auto& expression = value->GetDefaultFromExpression();
        UNIT_ASSERT_VALUES_EQUAL(expression.GetExprText(), defaultExpr);
        UNIT_ASSERT(expression.GetStored());
        UNIT_ASSERT(expression.GetWritable());
        UNIT_ASSERT_VALUES_EQUAL(expression.DependencyColumnNamesSize(), 0);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldSucceedOnMultiShardTable, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto a = GenerateTestData(Codec, "a", 1);
        const auto b = GenerateTestData(Codec, "b", 1);

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Text: "b" } }
              }
            }
        )", {a, b}, EnableDataShardDirectPartImport);

        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 0, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(a.YsonStr, content);
        }
        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 1, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(b.YsonStr, content);
        }
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldSucceedOnLargeData, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto data = GenerateTestData(Codec, "", 100);
        UNIT_ASSERT(data.Data.size() > 128);

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data}, EnableDataShardDirectPartImport);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnSingleShardTableParquet, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableParameterizedDecimal(true));
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        const auto data = GenerateParquetTestData({{"a1", "value1"}, {"a2", "value2"}, {"a3", "value3"}});

        Restore(runtime, env, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data});

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST(ShouldSucceedOnMultiShardTableParquet) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableParameterizedDecimal(true));
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);

        const auto a = GenerateParquetTestData({{"a1", "v_a_1"}, {"a2", "v_a_2"}});
        const auto b = GenerateParquetTestData({{"b1", "v_b_1"}, {"b2", "v_b_2"}});

        Restore(runtime, env, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Text: "b" } }
              }
            }
        )", {a, b});

        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 0, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(a.YsonStr, content);
        }
        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 1, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(b.YsonStr, content);
        }
    }

    // A CSV line cannot hold a NULL, a Parquet file can.
    Y_UNIT_TEST(ShouldRestoreNullValuesParquet) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableParameterizedDecimal(true));
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);

        const auto data = GenerateParquetTestData({{"k1", Nothing()}, {"k2", "v2"}});

        Restore(runtime, env, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data}, /*readBatchSize=*/32);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_FLAG(ShouldReportDataSizeWithoutCompaction, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Let the shard build stats for the still empty table, so that the restore
        // below has to invalidate them instead of riding on the initial build.
        env.SimulateSleep(runtime, TDuration::Seconds(30));

        TPortManager portManager;
        THolder<TS3Mock> s3Mock;
        RestoreNoWait(runtime, txId, portManager.GetPort(), s3Mock,
            {GenerateTestData(ECompressionCodec::None, "", 100)});
        env.TestWaitNotification(runtime, txId);

        // A direct part import goes neither through the memtable nor through a
        // compaction, so the shard has to notice the attached part on its own.
        ui64 dataSize = 0;
        for (ui32 i = 0; i < 10 && !dataSize; ++i) {
            env.SimulateSleep(runtime, TDuration::Seconds(10));
            const auto desc = DescribePrivatePath(runtime, "/MyRoot/Table", true, true);
            dataSize = desc.GetPathDescription().GetTableStats().GetDataSize();
        }

        UNIT_ASSERT_GT(dataSize, 0);
    }

    void ShouldSucceedOnMultipleFrames(bool enableDataShardDirectPartImport, ui32 batchSize) {
        TTestBasicRuntime runtime;

        const auto data = GenerateZstdTestData("a", 3, 2);

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data}, enableDataShardDirectPartImport, batchSize);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnMultipleFramesStandardBatch, EnableDataShardDirectPartImport) {
        ShouldSucceedOnMultipleFrames(EnableDataShardDirectPartImport, 128);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnMultipleFramesSmallBatch, EnableDataShardDirectPartImport) {
        ShouldSucceedOnMultipleFrames(EnableDataShardDirectPartImport, 7);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnMultipleFramesTinyBatch, EnableDataShardDirectPartImport) {
        ShouldSucceedOnMultipleFrames(EnableDataShardDirectPartImport, 1);
    }

    // A zstd frame is read in several GetObjects, and the rows decoded from it are written
    // before it ends, where there is no checkpoint. A GetObject inside the frame fails once:
    // the downloader restarts through HEAD and the stored download info, keeps the live
    // engine with its checksum state, and the import completes with the checksum validated.
    Y_UNIT_TEST_FLAG(ShouldRetryZstdReadInsideAFrameWithChecksum, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // one frame of two rows; the second one spans several zstd blocks, so the
        // first one is decoded and written while the frame is still being read
        TString largeValue(256_KB, 0);
        ui32 seed = 7;
        for (auto& c : largeValue) {
            seed = seed * 1103515245 + 12345;
            c = "abcdefghijklmnopqrstuvwxyz0123456789"[(seed >> 16) % 36];
        }
        const TString csv = TStringBuilder() << "\"k0\",\"v0\"\n" << "\"k1\",\"" << largeValue << "\"\n";
        TTestData data(csv, TStringBuilder()
            << "[[[[[[\"k0\"];[\"v0\"]];[[\"k1\"];[\"" << largeValue << "\"]]];%false]]]", ECompressionCodec::Zstd);
        data.Data = ZstdCompress(csv);
        const ui64 contentLength = data.Data.size();
        UNIT_ASSERT_GT(contentLength, 64_KB);

        // in the upload mode the failure waits for a non-empty upload done at a
        // processed position of 0, which is rows written inside the frame
        bool uploadInFlight = false;
        bool uploadedInsideFrame = false;
        bool failed = false;
        TMaybe<NKikimrTxDataShard::TShardOpResult> result;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TEvDataShard::EvS3UploadRowsRequest:
                uploadInFlight = ev->Get<TEvDataShard::TEvS3UploadRowsRequest>()->Record.RowsSize() > 0;
                break;
            case TEvDataShard::EvS3UploadRowsResponse: {
                const auto* response = ev->Get<TEvDataShard::TEvS3UploadRowsResponse>();
                if (!failed && uploadInFlight && response->Record.GetStatus() == NKikimrTxDataShard::TError::OK
                    && response->Info.ProcessedBytes == 0)
                {
                    uploadedInsideFrame = true;
                }
                uploadInFlight = false;
                break;
            }
            case TEvDataShard::EvSchemaChanged: {
                const auto& record = ev->Get<TEvDataShard::TEvSchemaChanged>()->Record;
                if (record.HasOpResult()) {
                    result = record.GetOpResult();
                }
                break;
            }
            case NWrappers::NExternalStorage::EvGetObjectResponse: {
                const auto* response = ev->Get<NWrappers::NExternalStorage::TEvGetObjectResponse>();
                if (failed || !response->Key || !response->Key->EndsWith(".csv.zst") || !response->Result.IsSuccess()) {
                    break;
                }
                const auto interval = response->GetReadInterval();
                if (interval.first < contentLength * 3 / 4 || (!EnableDataShardDirectPartImport && !uploadedInsideFrame)) {
                    break; // not yet past the first block of the frame
                }
                // fails once, inside the frame; the retry is a wakeup the downloader
                // schedules for itself
                failed = true;
                runtime.EnableScheduleForActor(ev->Recipient);
                Aws::Utils::Outcome<Aws::S3::Model::GetObjectResult, Aws::S3::S3Error> outcome(
                    Aws::S3::S3Error(Aws::Client::AWSError<Aws::S3::S3Errors>(
                        Aws::S3::S3Errors::INTERNAL_FAILURE, "InternalError", "injected failure", /*isRetryable=*/true)));
                ev.Reset(IEventHandle::Create(ev->Recipient, ev->Sender,
                    NActors::NewEvent<NWrappers::NExternalStorage::TEvGetObjectResponse>(response->Key, interval, outcome),
                    ev->Flags, ev->Cookie));
                break;
            }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TPortManager portManager;
        THolder<TS3Mock> s3Mock;
        RestoreNoWait(runtime, txId, portManager.GetPort(), s3Mock, {data}, /*readBatchSize=*/4_KB,
            /*validateChecksums=*/true, /*numberOfRetries=*/3);
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_C(failed, "no GetObject inside the frame");
        if (!EnableDataShardDirectPartImport) {
            UNIT_ASSERT_C(uploadedInsideFrame, "no rows were written inside the frame before the failure");
        }
        UNIT_ASSERT_C(result, "no result of the restore");
        UNIT_ASSERT_C(result->GetSuccess(), result->GetExplain());
        UNIT_ASSERT_VALUES_EQUAL(result->GetRowsProcessed(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result->GetBytesProcessed(), largeValue.size() + 6);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnSmallBuffer, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        runtime.GetAppData().ZstdBlockSizeForTest = 16;
        runtime.GetAppData().DataShardConfig.SetRestoreReadBufferSizeLimit(16);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        bool uploadResponseDropped = false;
        runtime.SetObserverFunc([&uploadResponseDropped](TAutoPtr<IEventHandle>& ev) {
            if constexpr (EnableDataShardDirectPartImport) {
                // Drop results of PageCollection's written body and blobs
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvPutResult
                    && ev->Get<TEvBlobStorage::TEvPutResult>()->Id.Channel() != 0
                    && NTabletFlatExecutor::NBoot::TCookie::CookieRangeRaw().Has(ev->Get<TEvBlobStorage::TEvPutResult>()->Id.Cookie())
                )
                {
                    uploadResponseDropped = true;
                    return TTestActorRuntime::EEventAction::DROP;
                }
            } else {
                if (ev->GetTypeRewrite() == TEvDataShard::EvS3UploadRowsResponse) {
                    uploadResponseDropped = true;
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TPortManager portManager;
        THolder<TS3Mock> s3Mock;
        const auto data = GenerateZstdTestData("a", 2);
        const ui32 batchSize = 1;
        RestoreNoWait(runtime, txId, portManager.GetPort(), s3Mock, {data}, batchSize);

        if (!uploadResponseDropped) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&uploadResponseDropped](IEventHandle&) -> bool {
                return uploadResponseDropped;
            });
            runtime.DispatchEvents(opts);
        }

        TMaybe<NKikimrTxDataShard::TShardOpResult> result;
        runtime.SetObserverFunc([&result](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::EvSchemaChanged) {
                const auto& record = ev->Get<TEvDataShard::TEvSchemaChanged>()->Record;
                if (record.HasOpResult()) {
                    result = record.GetOpResult();
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        RebootTablet(runtime, TTestTxConfig::FakeHiveTablets, runtime.AllocateEdgeActor());

        if (!result) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&result](IEventHandle&) -> bool {
                return result.Defined();
            });
            runtime.DispatchEvents(opts);
        }

        UNIT_ASSERT_VALUES_EQUAL(result->GetBytesProcessed(), 16);
        UNIT_ASSERT_VALUES_EQUAL(result->GetRowsProcessed(), 2);

        env.TestWaitNotification(runtime, txId);
        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_FLAG(ShouldNotDecompressEntirePortionAtOnce, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.GetAppData().ZstdBlockSizeForTest = 113; // one row

        ui32 continuationsCount = 0;
        ui32 uploadRowsCount = 0;
        if constexpr (EnableDataShardDirectPartImport) {
            runtime.SetObserverFunc([&continuationsCount](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvents::TSystem::Wakeup
                    && ev->Get<TEvents::TEvWakeup>()->Tag == 1) // ProcessTag
                {
                    ++continuationsCount;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });
        } else {
            runtime.SetObserverFunc([&uploadRowsCount](TAutoPtr<IEventHandle>& ev) {
                uploadRowsCount += ui32(ev->GetTypeRewrite() == TEvDataShard::EvS3UploadRowsResponse);
                return TTestActorRuntime::EEventAction::PROCESS;
            });
        }

        const auto data = GenerateZstdTestData(TString(100, 'a'), 2); // 2 rows, 1 row = 113b
        // ensure that one decompressed row is bigger than entire compressed file
        UNIT_ASSERT(data.Data.size() < *runtime.GetAppData().ZstdBlockSizeForTest);

        Restore(runtime, env, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data}, data.Data.size());

        if constexpr (EnableDataShardDirectPartImport) {
            UNIT_ASSERT_VALUES_EQUAL(continuationsCount, 1);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(uploadRowsCount, 2);
        }
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldExpandBuffer, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto data = GenerateTestData(Codec, "a", 2);
        const ui32 batchSize = 1;

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data}, EnableDataShardDirectPartImport, batchSize);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnSupportedDatatypes, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        TString csv = TStringBuilder()
            << "1," // key
            << "-100500," // int32
            << "100500," // uint32
            << "-200500," // int64
            << "200500," // uint64
            << "255," // uint8
            << "1," // bool
            << "1.1234," // double
            << "-1.123," // float
            << "2020-08-12T00:00:00.000000Z," // date
            << "2020-08-12T12:34:56.000000Z," // datetime
            << "2020-08-12T12:34:56.123456Z," // timestamp
            << "-300500," // interval
            << "-18486," // negative date32
            << "-1597235696," // negative datetime64
            << "-1597235696123456," // negative timestamp64
            << "-300500," // negative interval64
            << "3.321," // decimal
            << "555555555555555.123456789," // decimal(35,10)
            << ".3321e1," // dynumber
            << "\"" << CGIEscapeRet("lorem ipsum") << "\"," // string
            << "\"" << CGIEscapeRet("lorem ipsum dolor sit amet") << "\"," // utf8
            << "\"" << CGIEscapeRet(R"({"key": "value"})") << "\"," // json
            << "\"" << CGIEscapeRet(R"({"key": "value"})") << "\"," // jsondoc
            << "65df1ec1-a97d-47b2-ae56-3c023da6ee8c"
        << Endl;

        TString yson = TStringBuilder() << "[[[[["
            << "[%true];" // bool
            << "[\"" << -18486 << "\"];" // date32
            << "[\"" << TInstant::ParseIso8601("2020-08-12T00:00:00.000000Z").Days() << "\"];" // date
            << "[\"" << -1597235696 << "\"];" // datetime64
            << "[\"" << TInstant::ParseIso8601("2020-08-12T12:34:56.000000Z").Seconds() << "\"];" // datetime
            << "[\"" << "555555555555555.123456789" << "\"];" // decimal(35,10)
            << "[\"" << "3.321" << "\"];" // decimal
            << "[\"" << 1.1234 << "\"];" // double
            << "[\"" << ".3321e1" << "\"];" // dynumber
            << "[\"" << -1.123f << "\"];" // float
            << "[\"" << -100500 << "\"];" // int32
            << "[\"" << -200500 << "\"];" // int64
            << "[\"" << -300500 << "\"];" // interval64
            << "[\"" << -300500 << "\"];" // interval
            << "[\"" << "{\\\"key\\\": \\\"value\\\"}" << "\"];" // json
            << "[\"" << "{\\\"key\\\":\\\"value\\\"}" << "\"];" // jsondoc
            << "[\"" << 1 << "\"];" // key
            << "[\"" << "lorem ipsum" << "\"];" // string
            << "[\"" << -1597235696123456 << "\"];" // timestamp64
            << "[\"" << TInstant::ParseIso8601("2020-08-12T12:34:56.123456Z").MicroSeconds() << "\"];" // timestamp
            << "[\"" << 100500 << "\"];" // uint32
            << "[\"" << 200500 << "\"];" // uint64
            << "[\"" << 255 << "\"];" // uint8
            << "[\"" << "lorem ipsum dolor sit amet" << "\"];" // utf8
            << "[[\"" << "wR7fZX2pskeuVjwCPabujA==" << "\"]]" // uuid
        << "]];\%false]]]";

        const auto data = TTestData(std::move(csv), std::move(yson));

        Restore(runtime, R"_(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "int32_value" Type: "Int32" }
            Columns { Name: "uint32_value" Type: "Uint32" }
            Columns { Name: "int64_value" Type: "Int64" }
            Columns { Name: "uint64_value" Type: "Uint64" }
            Columns { Name: "uint8_value" Type: "Uint8" }
            Columns { Name: "bool_value" Type: "Bool" }
            Columns { Name: "double_value" Type: "Double" }
            Columns { Name: "float_value" Type: "Float" }
            Columns { Name: "date_value" Type: "Date" }
            Columns { Name: "datetime_value" Type: "Datetime" }
            Columns { Name: "timestamp_value" Type: "Timestamp" }
            Columns { Name: "interval_value" Type: "Interval" }
            Columns { Name: "date32_value" Type: "Date32" }
            Columns { Name: "datetime64_value" Type: "Datetime64" }
            Columns { Name: "timestamp64_value" Type: "Timestamp64" }
            Columns { Name: "interval64_value" Type: "Interval64" }
            Columns { Name: "decimal_value" Type: "Decimal" }
            Columns { Name: "decimal35_value" Type: "Decimal(35,10)" }
            Columns { Name: "dynumber_value" Type: "DyNumber" }
            Columns { Name: "string_value" Type: "String" }
            Columns { Name: "utf8_value" Type: "Utf8" }
            Columns { Name: "json_value" Type: "Json" }
            Columns { Name: "jsondoc_value" Type: "JsonDocument" }
            Columns { Name: "uuid_value" Type: "Uuid" }
            KeyColumnNames: ["key"]
        )_", {data}, EnableDataShardDirectPartImport, data.Data.size() + 1);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {
            "key",
            "int32_value",
            "uint32_value",
            "int64_value",
            "uint64_value",
            "uint8_value",
            "bool_value",
            "double_value",
            "float_value",
            "date_value",
            "datetime_value",
            "timestamp_value",
            "interval_value",
            "date32_value",
            "datetime64_value",
            "timestamp64_value",
            "interval64_value",
            "decimal_value",
            "decimal35_value",
            "dynumber_value",
            "string_value",
            "utf8_value",
            "json_value",
            "jsondoc_value",
            "uuid_value",
        });
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreSpecialFpValues, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "double_value" Type: "Double" }
            Columns { Name: "float_value" Type: "Float" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto writeRow = [&](ui64 key, double doubleValue, float floatValue) {
            NKikimrMiniKQL::TResult result;
            TString error;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, TTestTxConfig::FakeHiveTablets, Sprintf(R"(
                (
                    (let key '( '('key (Uint32 '%lu) ) ) )
                    (let row '( '('double_value (Double '%lf ) ) '('float_value (Float '%f) ) ) )
                    (return (AsList (UpdateRow '__user__Original key row) ))
                )
            )", key, doubleValue, floatValue), result, error);

            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");
        };

        using double_conversion::Double;

        writeRow(1, Double::NaN(), static_cast<float>(Double::NaN()));
        writeRow(2, -Double::NaN(), static_cast<float>(-Double::NaN()));
        writeRow(3, Double::Infinity(), static_cast<float>(Double::Infinity()));
        writeRow(4, -Double::Infinity(), static_cast<float>(-Double::Infinity()));

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreDefaultValuesFromLiteral, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            Columns { Name: "key" Type: "Utf8" }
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
                            text_value: "value1"
                        }
                    }
                }
            }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        const auto desc = DescribePath(runtime, "/MyRoot/Restored", true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);

        const auto& table = desc.GetPathDescription().GetTable();

        UNIT_ASSERT_C(CheckDefaultFromLiteral(table), "Invalid default value");
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreDefaultValuesFromSequence, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Original"
                Columns { Name: "key" Type: "Uint64" DefaultFromSequence: "myseq" }
                Columns { Name: "value" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            SequenceDescription {
                Name: "myseq"
            }
        )");

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        const auto desc = DescribePath(runtime, "/MyRoot/Restored", true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);

        const auto& table = desc.GetPathDescription().GetTable();

        UNIT_ASSERT_C(CheckDefaultFromSequence(table), "Invalid default value");
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreSequence, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::SEQUENCEPROXY, NActors::NLog::PRI_TRACE);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Original"
                Columns { Name: "key" Type: "Uint64" DefaultFromSequence: "myseq" }
                Columns { Name: "value" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            SequenceDescription {
                Name: "myseq"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        i64 value = DoNextVal(runtime, "/MyRoot/Original/myseq");
        UNIT_ASSERT_VALUES_EQUAL(value, 1);

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        const auto desc = DescribePath(runtime, "/MyRoot/Restored", true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);

        const auto& table = desc.GetPathDescription().GetTable();

        value = DoNextVal(runtime, "/MyRoot/Restored/myseq");
        UNIT_ASSERT_VALUES_EQUAL(value, 2);

        UNIT_ASSERT_C(CheckDefaultFromSequence(table), "Invalid default value");
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreSequenceWithOverflow, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::SEQUENCEPROXY, NActors::NLog::PRI_TRACE);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Original"
                Columns { Name: "key" Type: "Uint64" DefaultFromSequence: "myseq" }
                Columns { Name: "value" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            SequenceDescription {
                Name: "myseq"
                MinValue: 1
                MaxValue: 2
            }
        )");
        env.TestWaitNotification(runtime, txId);

        i64 value = DoNextVal(runtime, "/MyRoot/Original/myseq");
        UNIT_ASSERT_VALUES_EQUAL(value, 1);

        value = DoNextVal(runtime, "/MyRoot/Original/myseq");
        UNIT_ASSERT_VALUES_EQUAL(value, 2);

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        const auto desc = DescribePath(runtime, "/MyRoot/Restored", true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);

        const auto& table = desc.GetPathDescription().GetTable();

        value = DoNextVal(runtime, "/MyRoot/Restored/myseq", Ydb::StatusIds::SCHEME_ERROR);

        UNIT_ASSERT_C(CheckDefaultFromSequence(table), "Invalid default value");
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreTableWithVolatilePartitioningMerge, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::SEQUENCEPROXY, NActors::NLog::PRI_TRACE);

        // Create table with 2 tablets
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            PartitionConfig {
                PartitioningPolicy {
                    MinPartitionsCount: 2
                    MaxPartitionsCount: 2
                }
            }
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint32: 2 } }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Upload data
        const auto firstTablet = TTestTxConfig::FakeHiveTablets;
        const auto secondTablet = TTestTxConfig::FakeHiveTablets + 1;
        UpdateRow(runtime, "Original", 1, "valueA", firstTablet);
        UpdateRow(runtime, "Original", 2, "valueB", secondTablet);

        // Add delay after copying tables
        ui64 copyTablesTxId = 0;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvModifySchemeTransaction) {
                const auto* msg = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>();
                if (msg->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables) {
                    copyTablesTxId = msg->Record.GetTxId();
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> delay(runtime, [&](auto& ev) {
            return copyTablesTxId != 0 && ev->Get()->Record.GetTxId() == copyTablesTxId;
        });

        // Start exporting table
        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
            }
        )", port));
        const ui64 exportId = txId;

        // Wait for delay after copying tables
        runtime.WaitFor("delay after copying tables", [&]{ return delay.size() >= 1; });

        // Merge 2 tablets in 1 during the delay
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            PartitionConfig {
                PartitioningPolicy {
                    MinPartitionsCount: 1
                    MaxPartitionsCount: 1
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestSplitTable(runtime, ++txId, "/MyRoot/Original", Sprintf(R"(
            SourceTabletId: %lu
            SourceTabletId: %lu
        )", firstTablet, secondTablet));
        env.TestWaitNotification(runtime, txId);

        // Finish the delay and continue exporting
        delay.Unblock();
        env.TestWaitNotification(runtime, exportId);

        // Check export
        TestGetExport(runtime, exportId, "/MyRoot");

        // Restore table
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        const ui64 importId = txId;
        env.TestWaitNotification(runtime, importId);

        // Check import
        TestGetImport(runtime, importId, "/MyRoot");

        // Check partitioning in restored table
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Restored", true, true), {
            NLs::MinPartitionsCountEqual(2),
            NLs::MaxPartitionsCountEqual(2),
            NLs::CheckBoundaries
        });

        // Check data in restored table
        const auto restoredFirstTablet = TTestTxConfig::FakeHiveTablets + 5;
        const auto restoredSecondTablet = TTestTxConfig::FakeHiveTablets + 6;
        {
            auto expectedJson = TStringBuilder() << "[[[["
                << "["
                    << R"(["1"];)" // key
                    << R"(["valueA"])" // value
                << "];"
            << "];\%false]]]";
            auto content = ReadTable(runtime, restoredFirstTablet, "Restored", {"key"}, {"key", "value"});
            NKqp::CompareYson(expectedJson, content);
        }
        {
            auto expectedJson = TStringBuilder() << "[[[["
                << "["
                    << R"(["2"];)" // key
                    << R"(["valueB"])" // value
                << "];"
            << "];\%false]]]";
            auto content = ReadTable(runtime, restoredSecondTablet, "Restored", {"key"}, {"key", "value"});
            NKqp::CompareYson(expectedJson, content);
        }
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreTableWithVolatilePartitioningSplit, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::SEQUENCEPROXY, NActors::NLog::PRI_TRACE);

        // Create table with 2 tablets
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            PartitionConfig {
                PartitioningPolicy {
                    MinPartitionsCount: 2
                    MaxPartitionsCount: 2
                }
            }
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint32: 3 } }
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Upload data
        const auto firstTablet = TTestTxConfig::FakeHiveTablets;
        UpdateRow(runtime, "Original", 1, "valueA", firstTablet);
        UpdateRow(runtime, "Original", 2, "valueB", firstTablet);

        // Add delay after copying tables
        ui64 copyTablesTxId = 0;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvModifySchemeTransaction) {
                const auto* msg = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>();
                if (msg->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables) {
                    copyTablesTxId = msg->Record.GetTxId();
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> delay(runtime, [&](auto& ev) {
            return copyTablesTxId != 0 && ev->Get()->Record.GetTxId() == copyTablesTxId;
        });

        // Start exporting table
        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
            }
        )", port));
        const ui64 exportId = txId;

        // Wait for delay after copying tables
        runtime.WaitFor("delay after copying tables", [&]{ return delay.size() >= 1; });

        // Split 2 tablets in 3 during the delay
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            PartitionConfig {
                PartitioningPolicy {
                    MinPartitionsCount: 3
                    MaxPartitionsCount: 3
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestSplitTable(runtime, ++txId, "/MyRoot/Original", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary {
                KeyPrefix {
                    Tuple { Optional { Uint32: 2 } }
                }
            }
        )", firstTablet));
        env.TestWaitNotification(runtime, txId);

        // Finish the delay and continue exporting
        delay.Unblock();
        env.TestWaitNotification(runtime, exportId);

        // Check export
        TestGetExport(runtime, exportId, "/MyRoot");

        // Restore table
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        const ui64 importId = txId;
        env.TestWaitNotification(runtime, importId);

        // Check import
        TestGetImport(runtime, importId, "/MyRoot");

        // Check partitioning in restored table
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Restored", true, true), {
            NLs::MinPartitionsCountEqual(2),
            NLs::MaxPartitionsCountEqual(2),
            NLs::CheckBoundaries
        });

        // Check data in restored table
        const auto restoredFirstTablet = TTestTxConfig::FakeHiveTablets + 6;
        const auto restoredSecondTablet = TTestTxConfig::FakeHiveTablets + 7;
        {
            auto expectedJson = TStringBuilder() << "[[[["
                << "["
                    << R"(["1"];)" // key
                    << R"(["valueA"])" // value
                << "];"
                << "["
                    << R"(["2"];)" // key
                    << R"(["valueB"])" // value
                << "];"
            << "];\%false]]]";
            auto content = ReadTable(runtime, restoredFirstTablet, "Restored", {"key"}, {"key", "value"});
            NKqp::CompareYson(expectedJson, content);
        }
        {
            auto expectedJson = "[[[[];\%false]]]";
            auto content = ReadTable(runtime, restoredSecondTablet, "Restored", {"key"}, {"key", "value"});
            NKqp::CompareYson(expectedJson, content);
        }
    }

    void ExportImportOnSupportedDatatypesImpl(bool encrypted, bool commonPrefix, bool enableDataShardDirectPartImport, bool emptyTable = false,
        EBackupTestDataFormat dataFormat = EBackupTestDataFormat::Csv)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableParameterizedDecimal(true));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
        runtime.GetAppData().FeatureFlags.SetEnableEncryptedExport(true);
        // Both flags are inert for CSV.
        runtime.GetAppData().FeatureFlags.SetEnableExportInParquet(true);
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"_(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "int32_value" Type: "Int32" }
            Columns { Name: "uint32_value" Type: "Uint32" }
            Columns { Name: "int64_value" Type: "Int64" }
            Columns { Name: "uint64_value" Type: "Uint64" }
            Columns { Name: "uint8_value" Type: "Uint8" }
            Columns { Name: "bool_value" Type: "Bool" }
            Columns { Name: "double_value" Type: "Double" }
            Columns { Name: "float_value" Type: "Float" }
            Columns { Name: "date_value" Type: "Date" }
            Columns { Name: "datetime_value" Type: "Datetime" }
            Columns { Name: "timestamp_value" Type: "Timestamp" }
            Columns { Name: "interval_value" Type: "Interval" }
            Columns { Name: "date32_value" Type: "Date32" }
            Columns { Name: "datetime64_value" Type: "Datetime64" }
            Columns { Name: "timestamp64_value" Type: "Timestamp64" }
            Columns { Name: "interval64_value" Type: "Interval64" }
            Columns { Name: "decimal_value" Type: "Decimal" }
            Columns { Name: "decimal35_value" Type: "Decimal(35,10)" }
            Columns { Name: "dynumber_value" Type: "DyNumber" }
            Columns { Name: "string_value" Type: "String" }
            Columns { Name: "utf8_value" Type: "Utf8" }
            Columns { Name: "json_value" Type: "Json" }
            Columns { Name: "jsondoc_value" Type: "JsonDocument" }
            Columns { Name: "uuid_value" Type: "Uuid" }
            KeyColumnNames: ["key"]
        )_");
        env.TestWaitNotification(runtime, txId);

        if (!emptyTable) {
            const int partitionIdx = 0;

            const TVector<TCell> keys = {TCell::Make(1ull)};

            const TString string = "test string";
            const TString json = R"({"key": "value"})";
            auto binaryJson = NBinaryJson::SerializeToBinaryJson(json);
            Y_ABORT_UNLESS(std::holds_alternative<NBinaryJson::TBinaryJson>(binaryJson));
            const auto& binaryJsonValue = std::get<NBinaryJson::TBinaryJson>(binaryJson);

            const std::pair<ui64, ui64> decimal = NYql::NDecimal::MakePair(NYql::NDecimal::FromString("16.17", NScheme::DECIMAL_PRECISION, NScheme::DECIMAL_SCALE));
            const std::pair<ui64, ui64> decimal35 = NYql::NDecimal::MakePair(NYql::NDecimal::FromString("555555555555555.123456789", 35, 10));
            const TString dynumber = *NDyNumber::ParseDyNumberString("18");

            char uuid[16];
            NUuid::ParseUuidToArray(TString("65df1ec1-a97d-47b2-ae56-3c023da6ee8c"), reinterpret_cast<ui16*>(uuid), false);

            const TVector<TCell> values = {
                TCell::Make<i32>(-1), // Int32
                TCell::Make<ui32>(2), // Uint32
                TCell::Make<i64>(-3), // Int64
                TCell::Make<ui64>(4), // Uint64
                TCell::Make<ui8>(5), // Uint8
                TCell::Make<bool>(true), // Bool
                TCell::Make<double>(6.66), // Double
                TCell::Make<float>(7.77), // Float
                TCell::Make<ui16>(8), // Date
                TCell::Make<ui32>(9), // Datetime
                TCell::Make<ui64>(10), // Timestamp
                TCell::Make<i64>(-11), // Interval
                TCell::Make<i32>(-12), // Date32
                TCell::Make<i64>(-13), // Datetime64
                TCell::Make<i64>(-14), // Timestamp64
                TCell::Make<i64>(-15), // Interval64
                TCell::Make<std::pair<ui64, ui64>>(decimal), // Decimal
                TCell::Make<std::pair<ui64, ui64>>(decimal35), // Decimal
                TCell(dynumber.data(), dynumber.size()), // Dynumber
                TCell(string.data(), string.size()), // String
                TCell(string.data(), string.size()), // Utf8
                TCell(json.data(), json.size()), // Json
                TCell(binaryJsonValue.Data(), binaryJsonValue.Size()), // JsonDocument
                TCell(uuid, sizeof(uuid)), // Uuid
            };

            const TVector<ui32> keyTags = {1};
            TVector<ui32> valueTags(values.size());
            std::iota(valueTags.begin(), valueTags.end(), 2);

            UploadRow(runtime, "/MyRoot/Table", partitionIdx, keyTags, valueTags, keys, values);
        }

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TString encryptionSettings;
        if (encrypted) {
            encryptionSettings = R"(encryption_settings {
                encryption_algorithm: "ChaCha20-Poly1305"
                symmetric_key {
                    key: "Very very secret export key!!!!!"
                }
            })";
        }
        TString exportItems, importItems;
        if (commonPrefix) {
            exportItems = R"(
                source_path: "/MyRoot"
                destination_prefix: "BackupPrefix"
                items {
                    source_path: "/MyRoot/Table"
                }
            )";
            importItems = R"(
                source_prefix: "BackupPrefix"
                destination_path: "/MyRoot/Restored"
            )";
        } else {
            exportItems = R"(
                items {
                    source_path: "/MyRoot/Table"
                    destination_prefix: "Backup1"
                }
            )";
            importItems = R"(
                items {
                    source_prefix: "Backup1"
                    destination_path: "/MyRoot/Restored"
                }
            )";
        }

        const char* dataFormatSettings = dataFormat == EBackupTestDataFormat::Parquet ? "parquet {}" : "";
        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              %s
              %s
              %s
            }
        )", port, exportItems.c_str(), encryptionSettings.c_str(), dataFormatSettings));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              %s
              %s
            }
        )", port, importItems.c_str(), encryptionSettings.c_str()));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        if (!emptyTable) {
            TString expectedJson = TStringBuilder() << "[[[[["
                << "[%true];" // bool
                << "[\"" << -12 << "\"];" // date32
                << "[\"" << 8 << "\"];" // date
                << "[\"" << -13 << "\"];" // datetime64
                << "[\"" << 9 << "\"];" // datetime
                << "[\"" << "555555555555555.123456789" << "\"];" // decimal35
                << "[\"" << "16.17" << "\"];" // decimal
                << "[\"" << 6.66 << "\"];" // double
                << "[\"" << ".18e2" << "\"];" // dynumber
                << "[\"" << 7.77f << "\"];" // float
                << "[\"" << -1 << "\"];" // int32
                << "[\"" << -3 << "\"];" // int64
                << "[\"" << -15 << "\"];" // interval64
                << "[\"" << -11 << "\"];" // interval
                << "[\"" << "{\\\"key\\\": \\\"value\\\"}" << "\"];" // json
                << "[\"" << "{\\\"key\\\":\\\"value\\\"}" << "\"];" // jsondoc
                << "[\"" << 1 << "\"];" // key
                << "[\"" << "test string" << "\"];" // string
                << "[\"" << -14 << "\"];" // timestamp64
                << "[\"" << 10 << "\"];" // timestamp
                << "[\"" << 2 << "\"];" // uint32
                << "[\"" << 4 << "\"];" // uint64
                << "[\"" << 5 << "\"];" // uint8
                << "[\"" << "test string" << "\"];" // utf8
                << "[[\"" << "wR7fZX2pskeuVjwCPabujA==" << "\"]]" // uuid
            << "]];\%false]]]";

            const TVector<TString> readColumns = {
                "key",
                "int32_value",
                "uint32_value",
                "int64_value",
                "uint64_value",
                "uint8_value",
                "bool_value",
                "double_value",
                "float_value",
                "date_value",
                "datetime_value",
                "timestamp_value",
                "interval_value",
                "date32_value",
                "datetime64_value",
                "timestamp64_value",
                "interval64_value",
                "decimal_value",
                "decimal35_value",
                "dynumber_value",
                "string_value",
                "utf8_value",
                "json_value",
                "jsondoc_value",
                "uuid_value",
            };

            auto contentOriginalTable = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, readColumns);
            NKqp::CompareYson(expectedJson, contentOriginalTable);

            auto contentRestoredTable = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 2, commonPrefix ? "Table" : "Restored", {"key"}, readColumns);
            NKqp::CompareYson(expectedJson, contentRestoredTable);
        }
    }

    Y_UNIT_TEST_FLAG(ExportImportOnSupportedDatatypes, EnableDataShardDirectPartImport) {
        ExportImportOnSupportedDatatypesImpl(false, false, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportOnSupportedDatatypesWithCommonDestPrefix, EnableDataShardDirectPartImport) {
        ExportImportOnSupportedDatatypesImpl(false, true, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportOnSupportedDatatypesEncrypted, EnableDataShardDirectPartImport) {
        ExportImportOnSupportedDatatypesImpl(true, true, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportOnSupportedDatatypesEncryptedNoData, EnableDataShardDirectPartImport) {
        ExportImportOnSupportedDatatypesImpl(true, true, EnableDataShardDirectPartImport, true);
    }

    // A Parquet backup holds DyNumber and JsonDocument in binary, a CSV one as text.
    Y_UNIT_TEST_FLAG(ExportImportOnSupportedDatatypesParquet, EnableDataShardDirectPartImport) {
        ExportImportOnSupportedDatatypesImpl(false, false, EnableDataShardDirectPartImport, false, EBackupTestDataFormat::Parquet);
    }

    // Exports /MyRoot/Table in Parquet to the mock under Backup1.
    void ExportTableToParquet(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, ui16 port) {
        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: "Backup1"
              }
              parquet {}
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");
    }

    // Imports the backup of ExportTableToParquet as /MyRoot/Restored, expecting success, and
    // checks that the original and the restored table both have the keys 1..rowCount.
    void ImportParquetAndCheckKeys(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, ui16 port, ui32 rowCount) {
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Backup1"
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TStringBuilder expected;
        expected << "[[[[";
        for (ui32 key = 1; key <= rowCount; ++key) {
            if (key > 1) {
                expected << ";";
            }
            expected << "[[\"" << key << "\"]]";
        }
        expected << "];%false]]]";
        NKqp::CompareYson(expected, ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key"}));
        NKqp::CompareYson(expected, ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 2, "Restored", {"key"}, {"key"}));
    }

    std::shared_ptr<parquet::FileMetaData> ParquetMetadata(const TString& data) {
        return parquet::ReadMetaData(std::make_shared<arrow::io::BufferReader>(
            reinterpret_cast<const uint8_t*>(data.data()), static_cast<int64_t>(data.size())));
    }

    // The export cuts row groups by bytes, so a wide table of long values gives many row groups
    // where there was one. With column statistics each would add the min and max of every
    // column (up to 4 KB each) to the footer: 6 row groups of 32 columns are 1.5 MB of footer,
    // over the eighth of the restore read buffer that restore allows a footer, where one row
    // group was 258 KB. Statistics are off, so the footer stays small and the backup restores.
    Y_UNIT_TEST(ExportImportParquetWideTableWithManyRowGroups) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableExportInParquet(true);
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
        // Restore allows a footer of an eighth of this, 1 MB; export cuts row groups at 1 MB too.
        runtime.GetAppData().DataShardConfig.SetRestoreReadBufferSizeLimit(8_MB);
        ui64 txId = 100;

        const ui32 columnCount = 32;
        const ui32 rowCount = 48; // rows of 128 KB: 8 per row group, 6 row groups
        const TString value(4000, 'v');

        TStringBuilder scheme;
        scheme << "Name: \"Table\"\n";
        scheme << "Columns { Name: \"key\" Type: \"Uint32\" }\n";
        for (ui32 i = 0; i < columnCount; ++i) {
            scheme << "Columns { Name: \"value" << i << "\" Type: \"Utf8\" }\n";
        }
        scheme << "KeyColumnNames: [\"key\"]\n";
        TestCreateTable(runtime, ++txId, "/MyRoot", scheme);
        env.TestWaitNotification(runtime, txId);

        TVector<ui32> valueTags(columnCount);
        std::iota(valueTags.begin(), valueTags.end(), 2);
        const TVector<TCell> values(columnCount, TCell(value.data(), value.size()));
        for (ui32 key = 1; key <= rowCount; ++key) {
            UploadRow(runtime, "/MyRoot/Table", 0, {1}, valueTags, {TCell::Make(key)}, values);
        }

        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        ExportTableToParquet(runtime, env, txId, port);

        const auto* data = s3Mock.GetData().FindPtr("/Backup1/data_00.parquet");
        UNIT_ASSERT(data);
        const auto metadata = ParquetMetadata(*data);
        UNIT_ASSERT_VALUES_EQUAL(metadata->num_row_groups(), 6);
        // With statistics the footer would be 1.5 MB.
        UNIT_ASSERT_LT(metadata->size(), 128_KB);

        ImportParquetAndCheckKeys(runtime, env, txId, port, rowCount);
    }

    // A raised upload batch makes larger S3 parts, not larger row groups: those are also cut
    // at an eighth of the restore read buffer, so a restore with the same buffer reads the
    // backup. Otherwise the 20 MB of rows below would be one row group, which restore rejects
    // against a 16 MB buffer.
    Y_UNIT_TEST(ExportImportParquetWithRaisedBackupBatch) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableExportInParquet(true);
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
        runtime.GetAppData().DataShardConfig.SetBackupBytesBatchSize(64_MB);
        // The buffer must hold a read batch (8 MB) next to the footer; export cuts row groups at
        // an eighth of it, 2 MB.
        runtime.GetAppData().DataShardConfig.SetRestoreReadBufferSizeLimit(16_MB);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Distinct values encode about as they are, so a row group is about its cell bytes.
        const ui32 rowCount = 160; // 20 MB of rows
        TString value(128_KB, 'x');
        for (ui32 key = 1; key <= rowCount; ++key) {
            const TString keyText = TStringBuilder() << key;
            memcpy(value.begin(), keyText.data(), keyText.size());
            UploadRow(runtime, "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(key)}, {TCell(value.data(), value.size())});
        }

        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        ExportTableToParquet(runtime, env, txId, port);

        const auto* data = s3Mock.GetData().FindPtr("/Backup1/data_00.parquet");
        UNIT_ASSERT(data);
        const auto metadata = ParquetMetadata(*data);
        // Row groups of 2 MB are 15 rows: 11 of them.
        UNIT_ASSERT_GE(metadata->num_row_groups(), 10);
        for (int i = 0; i < metadata->num_row_groups(); ++i) {
            UNIT_ASSERT_LE_C(static_cast<ui64>(metadata->RowGroup(i)->total_byte_size()), 2_MB + 64_KB, "row group " << i);
        }

        ImportParquetAndCheckKeys(runtime, env, txId, port, rowCount);
    }

    Y_UNIT_TEST_FLAG(ZeroLengthEncryptedFileTreatedAsCorrupted, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableParameterizedDecimal(true));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.GetAppData().FeatureFlags.SetEnableEncryptedExport(true);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"_(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "String" }
            KeyColumnNames: ["key"]
        )_");
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_path: "/MyRoot"
              destination_prefix: "BackupPrefix"
              items {
                source_path: "/MyRoot/Table"
              }
              encryption_settings {
                encryption_algorithm: "ChaCha20-Poly1305"
                symmetric_key {
                    key: "Very very secret export key!!!!!"
                }
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        // Successfully imports
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_prefix: "BackupPrefix"
              destination_path: "/MyRoot/Restored"
              encryption_settings {
                symmetric_key {
                    key: "Very very secret export key!!!!!"
                }
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        // Delete data from different files
        auto checkFailsIfFileIsEmpty = [&](const TString& fileName) {
            TString& data = s3Mock.GetData()[fileName];
            UNIT_ASSERT(!data.empty());
            TString srcData = data;
            data.clear();

            TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
              ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                source_prefix: "BackupPrefix"
                destination_path: "/MyRoot/Restored2"
                encryption_settings {
                  symmetric_key {
                    key: "Very very secret export key!!!!!"
                  }
                }
              }
            )", port));
            env.TestWaitNotification(runtime, txId);
            TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);

            data = srcData;
        };

        checkFailsIfFileIsEmpty("/BackupPrefix/SchemaMapping/metadata.json.enc");
        checkFailsIfFileIsEmpty("/BackupPrefix/SchemaMapping/mapping.json.enc");
        checkFailsIfFileIsEmpty("/BackupPrefix/001/data_00.csv.enc");
        checkFailsIfFileIsEmpty("/BackupPrefix/001/metadata.json.enc");
    }

    Y_UNIT_TEST_FLAG(ExportImportPg, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableTablePgTypes(true).DisablePgCompatibility(false));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "pgint4" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UploadRow(runtime, "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(55555u)}, {TCell::Make(55555u)});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: "Backup1"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Backup1"
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreTableWithMultiColumnStatistics, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            MultiColumnStatistics { Name: "s1" ColumnNames: "value" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Restored", true, true), {
            NLs::PathExist,
            NLs::CheckMultiColumnStatistics("s1", {"value"}, {NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH}),
        });
    }

    Y_UNIT_TEST_FLAG(ImportStandaloneColumnTableWithMultiColumnStatistics, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);

        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "key" Type: "Uint32" NotNull: true }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: "key"
            }
            MultiColumnStatistics { Name: "s1" ColumnNames: "value" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);

        const ui64 exportTxId = ++txId;
        TestExport(runtime, exportTxId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/OlapTable"
                destination_prefix: "OlapStatImportPrefix"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, exportTxId);
        TestGetExport(runtime, exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "OlapStatImportPrefix"
                destination_path: "/MyRoot/OlapImported"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, importId);
        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/OlapImported", true, true), {
            NLs::PathExist,
            NLs::CheckColumnTableMultiColumnStatistics("s1", {"value"}, {NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH}),
        });
    }

    Y_UNIT_TEST_FLAG(ExportImportDecimalKey, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableParameterizedDecimal(true));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"_(
            Name: "Table"
            Columns { Name: "key" Type: "Decimal(2,1)" }
            Columns { Name: "value" Type: "Decimal(35,10)" }
            KeyColumnNames: ["key"]
        )_");
        env.TestWaitNotification(runtime, txId);

        const std::pair<ui64, ui64> decimal2 = NYql::NDecimal::MakePair(NYql::NDecimal::FromString("32.1", 2, 1));
        const std::pair<ui64, ui64> decimal35 = NYql::NDecimal::MakePair(NYql::NDecimal::FromString("555555555555555.123456789", 35, 10));
        UploadRow(runtime, "/MyRoot/Table", 0, {1}, {2},
            {TCell::Make<std::pair<ui64, ui64>>(decimal2)}, {TCell::Make<std::pair<ui64, ui64>>(decimal35)});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: "Backup1"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Backup1"
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");
    }

    Y_UNIT_TEST_FLAG(ExportImportUuid, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableTablePgTypes(true));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uuid" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        {
            TString tablePath = "/MyRoot/Table";
            int partitionIdx = 0;

            auto tableDesc = DescribePath(runtime, tablePath, true, true);
            const auto& tablePartitions = tableDesc.GetPathDescription().GetTablePartitions();
            UNIT_ASSERT(partitionIdx < tablePartitions.size());
            const ui64 datashardTabletId = tablePartitions[partitionIdx].GetDatashardId();

            NKikimrMiniKQL::TResult result;
            TString error;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, datashardTabletId, Sprintf(R"(
                (
                    (let key '( '('key (Uint32 '%d) ) ) )
                    (let row '( '('value (Uuid '"%s") ) ) )
                    (return (AsList (UpdateRow '__user__%s key row) ))
                )
            )", 1, "0123456789012345", "Table"), result, error);

            UNIT_ASSERT_VALUES_EQUAL_C(status, NKikimrProto::EReplyStatus::OK, error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");
        }

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: "Backup1"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Backup1"
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");
    }

     Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ExportImportWithChecksums, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChecksumsExport(true));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        // Create table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Upload data
        UpdateRow(runtime, "Original", 1, "valueA", TTestTxConfig::FakeHiveTablets);

        // Export table
        const char* compression = Codec == ECompressionCodec::Zstd ? "zstd" : "";
        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
              compression: "%s"
            }
        )", port, compression));
        const ui64 exportId = txId;
        env.TestWaitNotification(runtime, exportId);

        // Check export
        TestGetExport(runtime, exportId, "/MyRoot");

        UNIT_ASSERT_VALUES_EQUAL(s3Mock.GetData().size(), 10);
        UNIT_ASSERT(s3Mock.GetData().contains("/data_complete.json"));
        UNIT_ASSERT(s3Mock.GetData().contains("/export_complete.json"));

        // Restore table
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        const ui64 importId = txId;
        env.TestWaitNotification(runtime, importId);

        // Check import
        TestGetImport(runtime, importId, "/MyRoot");

        // Check data in restored table
        {
            auto expectedJson = TStringBuilder() << "[[[["
                << "["
                    << R"(["1"];)" // key
                    << R"(["valueA"])" // value
                << "];"
            << "];\%false]]]";
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 2, "Restored", {"key"}, {"key", "value"});
            NKqp::CompareYson(expectedJson, content);
        }
    }

    template<ECompressionCodec Codec = ECompressionCodec::None, typename T>
    void ExportImportWithCorruption(T corruption, bool enableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChecksumsExport(true).EnablePermissionsExport(true));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);

        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        // Create table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Upload data
        UpdateRow(runtime, "Original", 1, "valueA", TTestTxConfig::FakeHiveTablets);

        // Export table
        const char* compression = Codec == ECompressionCodec::Zstd ? "zstd" : "";
        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
              compression: "%s"
            }
        )", port, compression));
        const ui64 exportId = txId;
        env.TestWaitNotification(runtime, exportId);

        // Check export
        TestGetExport(runtime, exportId, "/MyRoot");

        UNIT_ASSERT_VALUES_EQUAL(s3Mock.GetData().size(), 10);
        UNIT_ASSERT(s3Mock.GetData().contains("/data_complete.json"));
        UNIT_ASSERT(s3Mock.GetData().contains("/export_complete.json"));

        // Make corruption
        corruption(s3Mock.GetData());

        // Restore corrupted table
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored1"
              }
            }
        )", port));
        ui64 importId = txId;
        env.TestWaitNotification(runtime, importId);

        // Check corrupted import
        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);

        // Restore corrupted table with skip checksum validation
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored2"
              }
              skip_checksum_validation: true
            }
        )", port));
        importId = txId;
        env.TestWaitNotification(runtime, importId);

        // Check corrupted import with skip checksum validation
        TestGetImport(runtime, importId, "/MyRoot");
    }

    Y_UNIT_TEST_FLAG(ExportImportWithMetadataCorruption, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption([](auto& s3){
            s3["/metadata.json"] = "corrupted";
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportWithSchemeCorruption, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption([](auto& s3){
            s3["/scheme.pb"] = std::regex_replace(std::string(s3["/scheme.pb"]), std::regex("value"), "val");
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportWithPermissionsCorruption, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption([](auto& s3){
            s3["/permissions.pb"] = std::regex_replace(std::string(s3["/permissions.pb"]), std::regex("root"), "alice");
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ExportImportWithDataCorruption, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption<Codec>([](auto& s3){
            s3["/data_00.csv"] = std::regex_replace(std::string(s3["/data_00.csv"]), std::regex("valueA"), "valueB");
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportWithMetadataChecksumCorruption, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption([](auto& s3){
            s3["/metadata.json.sha256"] = "corrupted";
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportWithSchemeChecksumCorruption, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption([](auto& s3){
            s3["/scheme.pb.sha256"] = "corrupted";
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportWithPermissionsChecksumCorruption, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption([](auto& s3){
            s3["/permissions.pb.sha256"] = "corrupted";
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ExportImportWithDataChecksumCorruption, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption<Codec>([](auto& s3){
            s3["/data_00.csv.sha256"] = "corrupted";
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportWithMetadataChecksumAbsence, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption([](auto& s3){
            s3.erase("/metadata.json.sha256");
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportWithSchemeChecksumAbsence, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption([](auto& s3){
            s3.erase("/scheme.pb.sha256");
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportImportWithPermissionsChecksumAbsence, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption([](auto& s3){
            s3.erase("/permissions.pb.sha256");
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ExportImportWithDataChecksumAbsence, EnableDataShardDirectPartImport) {
        ExportImportWithCorruption<Codec>([](auto& s3){
            s3.erase("/data_00.csv.sha256");
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST(ShouldReportMissingTableDigestOnItsShard) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(true);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(true);

        TestCreateTable(runtime, 100, "/MyRoot", R"(
            Name: "Original"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            PartitionConfig { PartitioningPolicy { MinPartitionsCount: 2 MaxPartitionsCount: 2 } }
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 2 } } } }
        )");
        env.TestWaitNotification(runtime, 100);
        UpdateRow(runtime, "Original", 1, "valueA", TTestTxConfig::FakeHiveTablets);
        UpdateRow(runtime, "Original", 2, "valueB", TTestTxConfig::FakeHiveTablets + 1);

        TestExport(runtime, 101, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d" scheme: HTTP
                items { source_path: "/MyRoot/Original" destination_prefix: "" }
            }
        )", port));
        env.TestWaitNotification(runtime, 101);
        TestGetExport(runtime, 101, "/MyRoot");
        UNIT_ASSERT(s3Mock.GetData().contains("/table_checksum.json"));

        THashMap<ui64, NSchemeShard::TShardIdx> shards;
        THashSet<ui64> replied;
        ui64 missingDigestTablet = 0;
        ui64 restoreTxId = 0;
        auto observer =
            runtime.AddObserver<TEvHive::TEvCreateTabletReply>([&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                shards.emplace(
                    record.GetTabletID(),
                    NSchemeShard::TShardIdx(
                        record.GetOwner(), TLocalShardIdx(record.GetOwnerIdx())));
            });
        TBlockEvents<TEvDataShard::TEvSchemaChanged> replies(runtime, [&](const auto& ev) {
            auto& record = ev->Get()->Record;
            if (!record.GetOpResult().GetSuccess()) {
                return false;
            }
            if (replied.insert(record.GetOrigin()).second) {
                UNIT_ASSERT(!record.GetOpResult().GetDataDigest().empty());
            }
            if (!missingDigestTablet) {
                missingDigestTablet = record.GetOrigin();
                restoreTxId = record.GetTxId();
            }
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), restoreTxId);
            if (record.GetOrigin() == missingDigestTablet) {
                record.MutableOpResult()->ClearDataDigest();
                return false;
            }
            return true;
        });

        TestImport(runtime, 102, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d" scheme: HTTP
                items { source_prefix: "" destination_path: "/MyRoot/Restored" }
            }
        )", port));
        runtime.WaitFor("second restore shard reply blocked", [&] {
            return !replies.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(replied.size(), 2);
        UNIT_ASSERT(shards.contains(missingDigestTablet));
        const auto shardIdx = shards.at(missingDigestTablet);
        const TString readStatus = Sprintf(R"(
            (
                (let key '(
                    '('TxId (Uint64 '%lu))
                    '('OwnerShardId (Uint64 '%lu))
                    '('LocalShardId (Uint64 '%lu))
                ))
                (return (AsList (SetResult 'Shard (SelectRow 'TxShardStatus key '('Error 'Success)))))
            )
        )", restoreTxId, ui64(shardIdx.GetOwnerId()), ui64(shardIdx.GetLocalId()));
        const auto persisted = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, readStatus);
        const auto& selected = persisted.GetValue().GetStruct(0).GetOptional();
        UNIT_ASSERT(selected.HasOptional());
        const auto& row = selected.GetOptional();
        UNIT_ASSERT_VALUES_EQUAL(
            row.GetStruct(0).GetOptional().GetText(), "shard did not provide a table digest");
        UNIT_ASSERT(!row.GetStruct(1).GetOptional().GetBool());

        replies.Stop().Unblock();
        env.TestWaitNotification(runtime, 102);
        const auto result = TestGetImport(runtime, 102, "/MyRoot", Ydb::StatusIds::CANCELLED);
        const auto issues = NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues());
        const TString expectedIssue = TStringBuilder()
            << "shard: " << shardIdx
            << ", error: shard did not provide a table digest";
        UNIT_ASSERT_STRING_CONTAINS(issues, expectedIssue);
        UNIT_ASSERT(!issues.Contains(", shard:"));
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldCountWrittenBytesAndRows, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        const auto data = GenerateTestData(Codec, "a", 2);

        TMaybe<NKikimrTxDataShard::TShardOpResult> result;
        runtime.SetObserverFunc([&result](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvDataShard::EvSchemaChanged) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            const auto& record = ev->Get<TEvDataShard::TEvSchemaChanged>()->Record;
            if (!record.HasOpResult()) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            result = record.GetOpResult();
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        Restore(runtime, env, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data});

        if (!result) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&result](IEventHandle&) -> bool {
                return result.Defined();
            });
            runtime.DispatchEvents(opts);
        }

        UNIT_ASSERT_VALUES_EQUAL(result->GetBytesProcessed(), 16);
        UNIT_ASSERT_VALUES_EQUAL(result->GetRowsProcessed(), 2);
    }

    Y_UNIT_TEST_FLAG(ShouldHandleOverloadedShard, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        // prepare table schema with special policy
        TTableDescription desc;
        desc.SetName("Table");
        desc.AddKeyColumnNames("key");
        {
            auto& column = *desc.AddColumns();
            column.SetName("key");
            column.SetType("Uint32");
        }
        {
            auto& column = *desc.AddColumns();
            column.SetName("value");
            column.SetType("Utf8");
        }

        auto policy = NLocalDb::CreateDefaultUserTablePolicy();
        policy->InMemForceSizeToSnapshot = 1;
        policy->Serialize(*desc.MutablePartitionConfig()->MutableCompactionPolicy());

        // serialize schema
        TString scheme;
        UNIT_ASSERT(google::protobuf::TextFormat::PrintToString(desc, &scheme));
        TestCreateTable(runtime, ++txId, "/MyRoot", scheme);
        env.TestWaitNotification(runtime, txId);

        ui32 continuationsCount = 0;
        ui32 requests = 0;
        ui32 responses = 0;
        if constexpr (EnableDataShardDirectPartImport) {
            runtime.SetObserverFunc([&continuationsCount](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvents::TSystem::Wakeup
                    && ev->Get<TEvents::TEvWakeup>()->Tag == 1) // ProcessTag
                {
                    ++continuationsCount;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });
        } else {
            runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                requests += ui32(ev->GetTypeRewrite() == TEvDataShard::EvS3UploadRowsRequest);
                responses += ui32(ev->GetTypeRewrite() == TEvDataShard::EvS3UploadRowsResponse);
                return TTestActorRuntime::EEventAction::PROCESS;
            });
        }

        TPortManager portManager;
        THolder<TS3Mock> s3Mock;

        const auto data = GenerateTestData("", 1000);
        const ui32 batchSize = 32;
        RestoreNoWait(runtime, ++txId, portManager.GetPort(), s3Mock, {data}, batchSize);
        env.TestWaitNotification(runtime, txId);

        const ui32 expected = data.Data.size() / batchSize + ui32(bool(data.Data.size() % batchSize));
        if constexpr (EnableDataShardDirectPartImport) {
            UNIT_ASSERT_VALUES_EQUAL(continuationsCount, expected - 1);
        } else {
            UNIT_ASSERT_C(requests > expected, TStringBuilder() << "Expected to get more than " << expected << " requests, but got only " << requests);
            UNIT_ASSERT_VALUES_EQUAL(responses, expected);
        }

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    template <ECompressionCodec Codec>
    void ShouldFailOnFileWithoutNewLines(ui32 batchSize, bool enableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const TString v = "\"a1\",\"value1\"";
        const auto d = Codec == ECompressionCodec::Zstd ? ZstdCompress(v) : v;
        const auto data = TTestData(d, EmptyYsonStr, Codec);

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data}, enableDataShardDirectPartImport, batchSize);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldFailOnFileWithoutNewLinesStandardBatch, EnableDataShardDirectPartImport) {
        ShouldFailOnFileWithoutNewLines<Codec>(128, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldFailOnFileWithoutNewLinesSmallBatch, EnableDataShardDirectPartImport) {
        ShouldFailOnFileWithoutNewLines<Codec>(1, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldFailOnEmptyToken, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const TString v = "\"a1\",\n";
        const auto d = Codec == ECompressionCodec::Zstd ? ZstdCompress(v) : v;
        const auto data = TTestData(d, EmptyYsonStr, Codec);

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data}, EnableDataShardDirectPartImport);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldFailOnInvalidValue, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const TString v = "\"a1\",\"value1\"\n";
        const auto d = Codec == ECompressionCodec::Zstd ? ZstdCompress(v) : v;
        const auto data = TTestData(d, EmptyYsonStr, Codec);

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data}, EnableDataShardDirectPartImport);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_FLAG(ShouldCheckLowerBoundOfInterval, EnableDataShardDirectPartImport) {
        // The minimum of i64 has no absolute value that is an i64, so a check
        // of the absolute value cannot tell it from a value within the range.
        const auto restore = [&](const TString& type, i64 value) {
            TTestBasicRuntime runtime;

            const auto data = TTestData(TStringBuilder() << "1," << value << "\n", EmptyYsonStr);
            Restore(runtime, Sprintf(R"(
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "%s" }
                KeyColumnNames: ["key"]
            )", type.c_str()), {data}, EnableDataShardDirectPartImport);

            return ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        };

        const TVector<std::pair<TString, i64>> lowest = {
            {"Interval", -static_cast<i64>(NYql::NUdf::MAX_TIMESTAMP) + 1},
            {"Interval64", -NYql::NUdf::MAX_INTERVAL64},
        };
        for (const auto& [type, value] : lowest) {
            NKqp::CompareYson(
                TStringBuilder() << "[[[[[[\"1\"];[\"" << value << "\"]]];%false]]]",
                restore(type, value));

            for (const i64 invalid : {value - 1, Min<i64>()}) {
                Cerr << "Importing " << invalid << " as " << type << Endl;
                NKqp::CompareYson(EmptyYsonStr, restore(type, invalid));
            }
        }
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldFailOnOutboundKey, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto a = GenerateTestData(Codec, "a", 1);
        const auto b = TTestData(a.Data, EmptyYsonStr);

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Text: "b" } }
              }
            }
        )", {a, b}, EnableDataShardDirectPartImport);

        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 0, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(a.YsonStr, content);
        }
        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 1, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(b.YsonStr, content);
        }
    }

    Y_UNIT_TEST_FLAG(ShouldFailOnInvalidFrame, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const TString garbage = "\"a1\",\"value1\""; // not valid zstd data
        const auto data = TTestData(garbage, EmptyYsonStr, ECompressionCodec::Zstd);

        Restore(runtime, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {data}, EnableDataShardDirectPartImport);

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    void TestRestoreNegative(TTestActorRuntime& runtime, ui64 txId, const TString& parentPath, const TString& name,
            const TVector<TExpectedResult>& expectedResults) {

        TestRestore(runtime, ++txId, parentPath, Sprintf(R"(
            TableName: "%s"
            S3Settings {
                Endpoint: "localhost"
                Scheme: HTTP
            }
        )", name.data()), expectedResults);
    }

    Y_UNIT_TEST_FLAG(ShouldFailOnVariousErrors, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        TestRestoreNegative(runtime, ++txId, "/MyRoot", "Table", {NKikimrScheme::StatusMultipleModifications});
        env.TestWaitNotification(runtime, {txId - 1, txId});

        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        TestRestoreNegative(runtime, ++txId, "/MyRoot", "Dir", {NKikimrScheme::StatusNameConflict});
        env.TestWaitNotification(runtime, {txId - 1, txId});

        TestRestoreNegative(runtime, ++txId, "/MyRoot", "Dir", {NKikimrScheme::StatusNameConflict});
        TestRestoreNegative(runtime, ++txId, "/MyRoot", "NotExist", {NKikimrScheme::StatusPathDoesNotExist});

        TestAlterTable(runtime, ++txId, "/MyRoot",R"(
            Name: "Table"
            Columns { Name: "extra"  Type: "Utf8"}
        )");
        TestRestoreNegative(runtime, ++txId, "/MyRoot", "Table", {NKikimrScheme::StatusMultipleModifications});
        env.TestWaitNotification(runtime, {txId - 1, txId});

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        TestRestoreNegative(runtime, ++txId, "/MyRoot", "Table", {NKikimrScheme::StatusMultipleModifications});
        env.TestWaitNotification(runtime, {txId - 1, txId});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "IndexedTable"
              Columns { Name: "key" Type: "Utf8" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "ByValue"
              KeyColumnNames: ["value"]
            }
        )");
        TestRestoreNegative(runtime, ++txId, "/MyRoot", "IndexedTable", {NKikimrScheme::StatusMultipleModifications});
        env.TestWaitNotification(runtime, {txId - 1, txId});

        TestRestoreNegative(runtime, ++txId, "/MyRoot", "IndexedTable", {NKikimrScheme::StatusInvalidParameter});
    }

    template <typename TEvToDelay>
    void CancelShouldSucceed(const TTestData& data, bool enableDataShardDirectPartImport, bool kill = false) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        THolder<IEventHandle> delayed;
        auto prevObserver = SetDelayObserver(runtime, delayed, [](TAutoPtr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() == TEvToDelay::EventType;
        });

        TPortManager portManager;
        THolder<TS3Mock> s3Mock;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_DEBUG);
        RestoreNoWait(runtime, txId, portManager.GetPort(), s3Mock, {data});
        const ui64 restoreTxId = txId;

        if (kill) {
            s3Mock.Destroy();
        }

        WaitForDelayed(runtime, delayed, prevObserver);

        runtime.Send(delayed.Release(), 0, true);
        TestCancelTxTable(runtime, ++txId, restoreTxId);
        env.TestWaitNotification(runtime, {restoreTxId, txId});

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(CancelUponProposeShouldSucceed, EnableDataShardDirectPartImport) {
        auto data = GenerateTestData(Codec, "a", 1);
        data.YsonStr = EmptyYsonStr;
        CancelShouldSucceed<TEvDataShard::TEvProposeTransaction>(data, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(CancelUponProposeResultShouldSucceed, EnableDataShardDirectPartImport) {
        auto data = GenerateTestData(Codec, "a", 1);
        data.YsonStr = EmptyYsonStr;
        CancelShouldSucceed<TEvDataShard::TEvProposeTransactionResult>(data, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(CancelUponUploadResponseShouldSucceed, EnableDataShardDirectPartImport) {
        const auto data = GenerateTestData(Codec, "a", 1);
        if constexpr (EnableDataShardDirectPartImport) {
            CancelShouldSucceed<TEvDataShard::TEvS3DirectWriteFinishResult>(data, EnableDataShardDirectPartImport);
        } else {
            CancelShouldSucceed<TEvDataShard::TEvS3UploadRowsResponse>(data, EnableDataShardDirectPartImport);
        }
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(CancelHungOperationShouldSucceed, EnableDataShardDirectPartImport) {
        auto data = GenerateTestData(Codec, "a", 1);
        data.YsonStr = EmptyYsonStr;
        CancelShouldSucceed<TEvDataShard::TEvProposeTransactionResult>(data, EnableDataShardDirectPartImport, true);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(CancelAlmostCompleteOperationShouldNotHaveEffect, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        THolder<IEventHandle> schemaChanged;
        auto prevObserver = SetDelayObserver(runtime, schemaChanged, [](TAutoPtr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() == TEvDataShard::TEvSchemaChanged::EventType;
        });

        TPortManager portManager;
        THolder<TS3Mock> s3Mock;
        const auto data = GenerateTestData(Codec, "a", 1);

        RestoreNoWait(runtime, txId, portManager.GetPort(), s3Mock, {data});
        const ui64 restoreTxId = txId;

        WaitForDelayed(runtime, schemaChanged, prevObserver);

        THolder<IEventHandle> progress;
        prevObserver = SetDelayObserver(runtime, progress, [](TAutoPtr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() == TEvPrivate::TEvProgressOperation::EventType;
        });

        TestCancelTxTable(runtime, ++txId, restoreTxId);
        WaitForDelayed(runtime, progress, prevObserver);

        runtime.Send(schemaChanged.Release(), 0, true);
        runtime.Send(progress.Release(), 0, true);
        env.TestWaitNotification(runtime, {restoreTxId, txId});

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    std::pair<size_t, size_t> MakeBigEncryptedExport(TS3Mock& s3Mock, const TString& key, const NBackup::TEncryptionIV& iv, size_t encryptedBlockSize, size_t resultFileSize, bool compressed) {
        const TStringBuf exportPrefix = "/test_bucket/Export123/";
        NBackup::TEncryptionKey encryptionKey(key);

        // Encode data lines
        NBackup::TEncryptedFileSerializer serializer("ChaCha20-Poly1305", encryptionKey, NBackup::TEncryptionIV::Combine(iv, NBackup::EBackupFileType::TableData, 0, 0));
        TString resultEncryptedData;
        size_t unencryptedDataSize = 0;
        auto addToResult = [&](TStringBuf data, bool last) {
            unencryptedDataSize += data.size();
            TBuffer block = serializer.AddBlock(data, last);
            resultEncryptedData.append(block.Data(), block.Size());
        };

        TString resultData;
        size_t previousSerializePos = 0;
        TStringOutput output(resultData);
        IOutputStream* outputStream = &output;
        std::optional<TZstdCompress> zstd;
        if (compressed) {
            zstd.emplace(&output);
            outputStream = &*zstd;
        }
        size_t line = 0;
        const TString path = compressed ? "001/data_00.csv.zst.enc" : "001/data_00.csv.enc";

        TString bigStr = "X"; // in order not to import too many lines
        bigStr *= 80;

        Cerr << "Make import file. EncryptedBlockSize: " << encryptedBlockSize
            << ", ResultFileSize: " << resultFileSize
            << ", Compressed: " << compressed
            << ", Path: " << path << Endl;

        auto getNextResultBlock = [&]() {
            zstd.reset(); // finalize zstd frame (if any)

            TStringBuf block(resultData.data() + previousSerializePos, resultData.size() - previousSerializePos);
            previousSerializePos = resultData.size();

            // Init new zstd frame
            if (compressed) {
                zstd.emplace(&output);
                outputStream = &*zstd;
            }

            return block;
        };

        while (resultData.size() < resultFileSize) {
            outputStream->Write(TStringBuilder() << ++line << ",\"Encrypted+hello+world+line+" << bigStr << line << "\"\n");

            if (resultData.size() - previousSerializePos >= encryptedBlockSize) {
                addToResult(getNextResultBlock(), false);
            }
        }
        addToResult(getNextResultBlock(), !compressed /* last */);

        // Handle also theoretical case: add zstd block with empty payload but not empty encoded data
        if (compressed) {
            addToResult(getNextResultBlock(), true);
        }

        Cerr << "Patched file with lines: " << line << Endl;
        Cerr << "Patched file with size " << unencryptedDataSize << Endl;
        Cerr << "Patched encrypted file with size " << resultEncryptedData.size() << Endl;
        s3Mock.GetData()[TStringBuilder() << exportPrefix << path] = resultEncryptedData;

        constexpr bool additionalCheck = true;
        if (additionalCheck) {
            // Check that we encoded correctly
            auto [decodedData, decodedIV] = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                encryptionKey,
                TBuffer(resultEncryptedData.data(), resultEncryptedData.size()));

            TBufferInput input(decodedData);
            IInputStream* inputStream = &input;
            std::optional<TZstdDecompress> zstdDecompressor;
            if (compressed) {
                zstdDecompressor.emplace(&input);
                inputStream = &*zstdDecompressor;
            }
            size_t decodedLines = 0;
            try {
                while (true) {
                    inputStream->ReadLine();
                    ++decodedLines;
                }
            } catch (const std::exception&) { // end of line
            }
            UNIT_ASSERT_VALUES_EQUAL(decodedLines, line);
        }
        UNIT_ASSERT(line > 0);
        return {line, resultEncryptedData.size()};
    }

    TString PrintInProtoText(const NBackup::TEncryptionIV& iv) {
        TString hex = iv.GetHexString();
        TStringBuilder result;
        UNIT_ASSERT_C(hex.size() % 2 == 0, hex.size());
        for (size_t i = 0; i < hex.size(); i += 2) {
            result << "\\x";
            result << hex[i];
            result << hex[i + 1];
        }
        return result;
    }

    enum class EEncryptedImportRebootMode {
        None,
        AfterLastPortion,
        AfterReadAndAfterStateSave,
    };

    // Test that checks different combinations of:
    // - downloaded blocks size
    // - decrypted blocks size
    // - compression blocks size
    void ImportBigEncryptedFile(
            size_t encryptedBlockSize,
            size_t resultFileSize,
            size_t readBatchSize,
            bool compressed,
            bool enableDataShardDirectPartImport,
            EEncryptedImportRebootMode rebootMode = EEncryptedImportRebootMode::None,
            TDuration firstDownloadResponseDelay = TDuration::Zero())
    {
        TString key = "Cool very very secret rand key!!";
        NBackup::TEncryptionIV iv = NBackup::TEncryptionIV::Generate();

        TPortManager portManager;
        const ui16 s3Port = portManager.GetPort();
        TS3Mock::TSettings s3Settings(s3Port);
        TS3Mock s3Mock(s3Settings);
        s3Mock.Start();

        const auto [lines, contentLength] = MakeBigEncryptedExport(s3Mock, key, iv, encryptedBlockSize, resultFileSize, compressed);
        UNIT_ASSERT_GT(contentLength, 0);

        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChecksumsExport(false));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

        ui64 txId = 100;

        TString creationScheme = R"(
            Name: "TestTable"
            Columns { Name: "Key" Type: "Uint64" }
            Columns { Name: "Value" Type: "Utf8" }
            KeyColumnNames: ["Key"]
        )";
        TestCreateTable(runtime, ++txId, "/MyRoot", creationScheme);
        env.TestWaitNotification(runtime, txId);

        const auto desc = DescribePath(runtime, "/MyRoot/TestTable", true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);

        bool wholeFileRead = false;
        bool readyToReboot = false;
        bool downloadResponseDelayed = false;
        ui32 rebootCount = 0;

        if (rebootMode != EEncryptedImportRebootMode::None) {
            runtime.SetObserverFunc([&, contentLength](TAutoPtr<IEventHandle>& ev) {
                if (readyToReboot) {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
                const bool afterRead = rebootCount % 2 == 0;
                switch (ev->GetTypeRewrite()) {
                case NWrappers::NExternalStorage::EvGetObjectResponse: {
                    const auto& interval = ev->Get<NWrappers::NExternalStorage::TEvGetObjectResponse>()->GetReadInterval();
                    if (rebootMode == EEncryptedImportRebootMode::AfterLastPortion) {
                        wholeFileRead |= interval.second + 1 == contentLength;
                    } else if (afterRead) {
                        readyToReboot = true;
                    }
                    break;
                }
                case TEvDataShard::EvS3UploadRowsResponse:
                    if (rebootMode == EEncryptedImportRebootMode::AfterLastPortion) {
                        readyToReboot = wholeFileRead;
                    } else if (!afterRead) {
                        readyToReboot = true;
                    }
                    break;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });
        }

        NKikimrScheme::EStatus status = (NKikimrScheme::EStatus)TestRestore(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableName: "TestTable"
            TableDescription {
                %s
            }
            S3Settings {
                Endpoint: "localhost:%d"
                Scheme: HTTP
                Bucket: "test_bucket"
                ObjectKeyPattern: "Export123/001"
                UseVirtualAddressing: false
                Limits {
                    ReadBatchSize: %d
                }
            }
            EncryptionSettings {
                IV: "%s"
                SymmetricKey {
                    key: "%s"
                }
            }
        )", GenerateTableDescription(desc).data(), s3Port, readBatchSize, PrintInProtoText(iv).c_str(), key.c_str()));
        UNIT_ASSERT_EQUAL(status, NKikimrScheme::StatusAccepted);

        auto delayDownloadResponse = runtime.AddObserver<NWrappers::NExternalStorage::TEvGetObjectResponse>(
            [&](NWrappers::NExternalStorage::TEvGetObjectResponse::TPtr& ev) {
                if (firstDownloadResponseDelay && !downloadResponseDelayed) {
                    downloadResponseDelayed = true;
                    runtime.Schedule(ev.Release(), firstDownloadResponseDelay);
                }
            });

        auto waitReadyToReboot = [&]() {
            if (!readyToReboot) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&readyToReboot](IEventHandle&) -> bool {
                    return readyToReboot;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(10));
            }
            return readyToReboot;
        };

        if (rebootMode == EEncryptedImportRebootMode::AfterLastPortion) {
            // S3 uses real HTTP, so simulated time cannot bound its completion.
            runtime.WaitFor("last imported portion before reboot", [&] { return readyToReboot; });
            runtime.SetObserverFunc(&TTestActorRuntime::DefaultObserverFunc);
            RebootTablet(runtime, TTestTxConfig::FakeHiveTablets, runtime.AllocateEdgeActor());
        } else if (rebootMode == EEncryptedImportRebootMode::AfterReadAndAfterStateSave) {
            constexpr ui32 rebootsCount = 4;
            ui32 rebootsDone = 0;
            for (ui32 i = 0; i < rebootsCount; ++i) {
                if (!waitReadyToReboot()) {
                    break;
                }
                readyToReboot = false;
                ++rebootCount;
                RebootTablet(runtime, TTestTxConfig::FakeHiveTablets, runtime.AllocateEdgeActor());
                ++rebootsDone;
            }
            runtime.SetObserverFunc(&TTestActorRuntime::DefaultObserverFunc);
            Cerr << "Reboots done: " << rebootsDone << Endl;
            UNIT_ASSERT_GE(rebootsDone, 0);
        }

        env.TestWaitNotification(runtime, txId);

        const ui64 rows = CountRows(runtime, "/MyRoot/TestTable");
        UNIT_ASSERT_VALUES_EQUAL(rows, lines);
        if (firstDownloadResponseDelay) {
            UNIT_ASSERT(downloadResponseDelayed);
        }
    }

    Y_UNIT_TEST(ImportBigEncryptedFileWithRebootAfterLastPortion) {
        ImportBigEncryptedFile(315_B, 10_KB, 8_KB, false, false, EEncryptedImportRebootMode::AfterLastPortion);
        ImportBigEncryptedFile(555_B, 10_KB, 8_KB, true, false, EEncryptedImportRebootMode::AfterLastPortion);
    }

    Y_UNIT_TEST(ImportBigEncryptedFileWithDelayedDownloadAndRebootAfterLastPortion) {
        // Exceed the old ten-second simulated wait without delaying real I/O.
        const auto responseDelay = TDuration::Seconds(30);
        ImportBigEncryptedFile(315_B, 10_KB, 8_KB, false, false, EEncryptedImportRebootMode::AfterLastPortion, responseDelay);
        ImportBigEncryptedFile(555_B, 10_KB, 8_KB, true, false, EEncryptedImportRebootMode::AfterLastPortion, responseDelay);
    }

    Y_UNIT_TEST(ImportBigEncryptedFileWithRebootsAfterReadAndStateSave) {
        ImportBigEncryptedFile(315_B, 70_KB, 8_KB, false, false, EEncryptedImportRebootMode::AfterReadAndAfterStateSave);
        ImportBigEncryptedFile(555_B, 70_KB, 8_KB, true, false, EEncryptedImportRebootMode::AfterReadAndAfterStateSave);
    }

    Y_UNIT_TEST_FLAG(ImportBigEncryptedFile, EnableDataShardDirectPartImport) {
        // Read big parts (8 KB), decode small parts
        ImportBigEncryptedFile(315_B, 10_KB, 8_KB, false, EnableDataShardDirectPartImport);

        // Read big parts (8 KB), decode bigger parts
        ImportBigEncryptedFile(9_KB, 20_KB, 8_KB, false, EnableDataShardDirectPartImport);

        // Read the whole file at a time
        ImportBigEncryptedFile(1_KB, 5_KB, 8_KB, false, EnableDataShardDirectPartImport);

        // Read big parts (8 KB), decode small parts
        ImportBigEncryptedFile(555_B, 10_KB, 8_KB, true, EnableDataShardDirectPartImport);

        // Read big parts (8 KB), decode bigger parts
        ImportBigEncryptedFile(9_KB, 20_KB, 8_KB, true, EnableDataShardDirectPartImport);

        // Read the whole file at a time
        ImportBigEncryptedFile(1_KB, 5_KB, 8_KB, true, EnableDataShardDirectPartImport);
    }
}

Y_UNIT_TEST_SUITE(TRestoreWithRebootsTests) {
    void Restore(TTestWithReboots& t, TTestActorRuntime& runtime, bool& activeZone,
            ui16 port, const TString& creationScheme, TVector<TTestData>&& data, ui32 readBatchSize = 128) {

        THolder<TS3Mock> s3Mock;
        TString schemeStr;

        {
            TInactiveZone inactive(activeZone);

            TestCreateTable(runtime, ++t.TxId, "/MyRoot", creationScheme);
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            const auto desc = DescribePath(runtime, "/MyRoot/Table", true, true);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);

            s3Mock.Reset(new TS3Mock(ConvertTestData({GenerateScheme(desc), std::move(data)}), TS3Mock::TSettings(port)));
            UNIT_ASSERT(s3Mock->Start());

            TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
            schemeStr = GenerateTableDescription(desc);
        }

        TestRestore(runtime, ++t.TxId, "/MyRoot", Sprintf(R"(
            TableName: "Table"
            TableDescription {
                %s
            }
            S3Settings {
                Endpoint: "localhost:%d"
                Scheme: HTTP
                Limits {
                    ReadBatchSize: %d
                }
            }
        )", schemeStr.data(), port, readBatchSize));
        t.TestEnv->TestWaitNotification(runtime, t.TxId);
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldSucceedOnSingleShardTable, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

            const auto data = GenerateTestData(Codec, "a", 1);

            Restore(t, runtime, activeZone, port, R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )", {data});

            {
                TInactiveZone inactive(activeZone);

                auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
                NKqp::CompareYson(data.YsonStr, content);
            }
        });
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnSingleShardTableParquet, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

            // several row groups, so that a reboot lands between them; small values, since
            // every reboot pass downloads the file again in 128-byte pieces
            TVector<std::pair<TString, TMaybe<TString>>> rows;
            for (ui32 i = 0; i < 6; ++i) {
                rows.emplace_back(TStringBuilder() << "k" << i, TString(64, static_cast<char>('a' + i)));
            }
            const auto data = GenerateParquetTestData(rows, /*rowGroupSize=*/2);

            Restore(t, runtime, activeZone, port, R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )", {data});

            {
                TInactiveZone inactive(activeZone);

                auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
                NKqp::CompareYson(data.YsonStr, content);
            }
        });
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldSucceedOnMultiShardTable, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

            const auto a = GenerateTestData(Codec, "a", 1);
            const auto b = GenerateTestData(Codec, "b", 1);

            Restore(t, runtime, activeZone, port, R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
                SplitBoundary {
                  KeyPrefix {
                    Tuple { Optional { Text: "b" } }
                  }
                }
            )", {a, b});

            {
                TInactiveZone inactive(activeZone);
                {
                    auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 0, "Table", {"key"}, {"key", "value"});
                    NKqp::CompareYson(a.YsonStr, content);
                }
                {
                    auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 1, "Table", {"key"}, {"key", "value"});
                    NKqp::CompareYson(b.YsonStr, content);
                }
            }
        });
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldSucceedOnMultiShardTableAndLimitedResources, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

                using namespace NResourceBroker;

                auto config = MakeDefaultConfig();
                for (auto& queue : *config.MutableQueues()) {
                    if (queue.GetName() == "queue_restore") {
                        queue.MutableLimit()->SetCpu(1);
                        break;
                    }
                }

                runtime.RegisterService(MakeResourceBrokerID(),
                    runtime.Register(CreateResourceBrokerActor(config, runtime.GetDynamicCounters(0))));
            }

            const auto a = GenerateTestData(Codec, "a", 1);
            const auto b = GenerateTestData(Codec, "b", 1);

            Restore(t, runtime, activeZone, port, R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
                SplitBoundary {
                  KeyPrefix {
                    Tuple { Optional { Text: "b" } }
                  }
                }
            )", {a, b});

            {
                TInactiveZone inactive(activeZone);
                {
                    auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 0, "Table", {"key"}, {"key", "value"});
                    NKqp::CompareYson(a.YsonStr, content);
                }
                {
                    auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 1, "Table", {"key"}, {"key", "value"});
                    NKqp::CompareYson(b.YsonStr, content);
                }
            }
        });
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldSucceedOnLargeData, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

            const auto data = GenerateTestData(Codec, "", 100);
            UNIT_ASSERT(data.Data.size() > 128);

            Restore(t, runtime, activeZone, port, R"(
                Name: "Table"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )", {data});

            {
                TInactiveZone inactive(activeZone);

                auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
                NKqp::CompareYson(data.YsonStr, content);
            }
        });
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnMultipleFrames, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

            const auto data = GenerateZstdTestData("a", 3, 2);
            const ui32 batchSize = 7; // less than any frame

            Restore(t, runtime, activeZone, port, R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )", {data}, batchSize);

            {
                TInactiveZone inactive(activeZone);

                auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
                NKqp::CompareYson(data.YsonStr, content);
            }
        });
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldFailOnFileWithoutNewLines, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

            const TString v = "\"a1\",\"value1\"";
            const auto d = Codec == ECompressionCodec::Zstd ? ZstdCompress(v) : v;
            const auto data = TTestData(d, EmptyYsonStr, Codec);

            Restore(t, runtime, activeZone, port, R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )", {data});

            {
                TInactiveZone inactive(activeZone);

                auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
                NKqp::CompareYson(data.YsonStr, content);
            }
        });
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldFailOnEmptyToken, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

            const TString v = "\"a1\",\n";
            const auto d = Codec == ECompressionCodec::Zstd ? ZstdCompress(v) : v;
            const auto data = TTestData(d, EmptyYsonStr, Codec);

            Restore(t, runtime, activeZone, port, R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )", {data});

            {
                TInactiveZone inactive(activeZone);

                auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
                NKqp::CompareYson(data.YsonStr, content);
            }
        });
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldFailOnInvalidValue, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

            const TString v = "\"a1\",\"value1\"\n";
            const auto d = Codec == ECompressionCodec::Zstd ? ZstdCompress(v) : v;
            const auto data = TTestData(d, EmptyYsonStr, Codec);

            Restore(t, runtime, activeZone, port, R"(
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )", {data});

            {
                TInactiveZone inactive(activeZone);

                auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
                NKqp::CompareYson(data.YsonStr, content);
            }
        });
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(ShouldFailOnOutboundKey, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

            const auto a = GenerateTestData(Codec, "a", 1);
            const auto b = TTestData(a.Data, EmptyYsonStr);

            Restore(t, runtime, activeZone, port, R"(
                Name: "Table"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
                SplitBoundary {
                  KeyPrefix {
                    Tuple { Optional { Text: "b" } }
                  }
                }
            )", {a, b});

            {
                TInactiveZone inactive(activeZone);
                {
                    auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 0, "Table", {"key"}, {"key", "value"});
                    NKqp::CompareYson(a.YsonStr, content);
                }
                {
                    auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 1, "Table", {"key"}, {"key", "value"});
                    NKqp::CompareYson(b.YsonStr, content);
                }
            }
        });
    }

    Y_UNIT_TEST_WITH_COMPRESSION_FLAG(CancelShouldSucceed, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        const auto data = GenerateTestData(Codec, "a", 1);

        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

            THolder<TS3Mock> s3Mock;
            TString schemeStr;

            {
                TInactiveZone inactive(activeZone);

                TestCreateTable(runtime, ++t.TxId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "key" Type: "Utf8" }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: ["key"]
                )");
                t.TestEnv->TestWaitNotification(runtime, t.TxId);

                const auto desc = DescribePath(runtime, "/MyRoot/Table", true, true);
                UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);

                s3Mock.Reset(new TS3Mock(ConvertTestData({GenerateScheme(desc), {data}}), TS3Mock::TSettings(port)));
                UNIT_ASSERT(s3Mock->Start());

                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
                schemeStr = GenerateTableDescription(desc);
            }

            AsyncRestore(runtime, ++t.TxId, "/MyRoot", Sprintf(R"(
                TableName: "Table"
                TableDescription {
                    %s
                }
                S3Settings {
                    Endpoint: "localhost:%d"
                    Scheme: HTTP
                    Limits {
                        ReadBatchSize: 128
                    }
                }
            )", schemeStr.data(), port));
            const ui64 restoreTxId = t.TxId;

            t.TestEnv->ReliablePropose(runtime, CancelTxRequest(++t.TxId, restoreTxId), {
                NKikimrScheme::StatusAccepted,
                NKikimrScheme::StatusTxIdNotExists
            });
            t.TestEnv->TestWaitNotification(runtime, {restoreTxId, t.TxId});
        });
    }
}

Y_UNIT_TEST_SUITE(TImportTests) {
    ui64 Run(TTestBasicRuntime& runtime, TTestEnv& env,
            THashMap<TString, TString>&& data, const TString& request,
            Ydb::StatusIds::StatusCode expectedStatus = Ydb::StatusIds::SUCCESS,
            const TString& dbName = "/MyRoot", bool serverless = false, const TString& userSID = "", const TString& peerName = "")
    {
        ui64 id = 100;

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(data, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        ui64 schemeshardId = TTestTxConfig::SchemeShard;
        if (dbName != "/MyRoot") {
            TestCreateExtSubDomain(runtime, ++id, "/MyRoot", Sprintf(R"(
                Name: "%s"
            )", TStringBuf(serverless ? "/MyRoot/Shared" : dbName).RNextTok('/').data()));
            env.TestWaitNotification(runtime, id);

            const auto describeResult = DescribePath(runtime, serverless ? "/MyRoot/Shared" : dbName);
            const auto subDomainPathId = describeResult.GetPathId();

            TestAlterExtSubDomain(runtime, ++id, "/MyRoot", Sprintf(R"(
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
            env.TestWaitNotification(runtime, id);

            if (serverless) {
                const auto attrs = AlterUserAttrs({
                    {"cloud_id", "CLOUD_ID_VAL"},
                    {"folder_id", "FOLDER_ID_VAL"},
                    {"database_id", "DATABASE_ID_VAL"}
                });

                TestCreateExtSubDomain(runtime, ++id, "/MyRoot", Sprintf(R"(
                    Name: "%s"
                    ResourcesDomainKey {
                        SchemeShard: %lu
                        PathId: %lu
                    }
                )", TStringBuf(dbName).RNextTok('/').data(), TTestTxConfig::SchemeShard, subDomainPathId), attrs);
                env.TestWaitNotification(runtime, id);

                TestAlterExtSubDomain(runtime, ++id, "/MyRoot", Sprintf(R"(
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
                env.TestWaitNotification(runtime, id);
            }

            TestDescribeResult(DescribePath(runtime, dbName), {
                NLs::PathExist,
                NLs::ExtractTenantSchemeshard(&schemeshardId)
            });
        }

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        auto initialStatus = Ydb::StatusIds::SUCCESS;
        switch (expectedStatus) {
        case Ydb::StatusIds::BAD_REQUEST:
        case Ydb::StatusIds::PRECONDITION_FAILED:
            initialStatus = expectedStatus;
            break;
        default:
            break;
        }

        TestImport(runtime, schemeshardId, ++id, dbName, Sprintf(request.data(), port), userSID, peerName, initialStatus);
        env.TestWaitNotification(runtime, id, schemeshardId);

        if (initialStatus != Ydb::StatusIds::SUCCESS) {
            return id;
        }

        TestGetImport(runtime, schemeshardId, id, dbName, expectedStatus);
        return id;
    }

    ui64 Run(TTestBasicRuntime& runtime, THashMap<TString, TString>&& data, const TString& request, bool enableDirectPartImport,
            Ydb::StatusIds::StatusCode expectedStatus = Ydb::StatusIds::SUCCESS,
            const TString& dbName = "/MyRoot", bool serverless = false, const TString& userSID = "") {

        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDirectPartImport);
        return Run(runtime, env, std::move(data), request, expectedStatus, dbName, serverless, userSID);
    }

    void TestImportTable(bool enableDataShardDirectPartImport, const TString& extraSchemeFields = "",
            Ydb::StatusIds::StatusCode expectedStatus = Ydb::StatusIds::SUCCESS) {
        TTestBasicRuntime runtime;

        auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});
        data.Scheme = TStringBuilder() << data.Scheme.Data << extraSchemeFields;

        Run(runtime, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", enableDataShardDirectPartImport, expectedStatus);

        if (expectedStatus == Ydb::StatusIds::SUCCESS) {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(data.Data[0].YsonStr, content);
        }
    }

    TString ImportTableRequest() {
        return R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )";
    }

    TString ImportIssues(TTestBasicRuntime& runtime, ui64 id, Ydb::StatusIds::StatusCode status) {
        return NYql::IssuesFromMessageAsString(
            TestGetImport(runtime, id, "/MyRoot", status).GetResponse().GetEntry().GetIssues());
    }

    TString Utf8KeyValueScheme() {
        return R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )";
    }

    Y_UNIT_TEST_FLAG(ShouldIgnoreEmbeddedChecksum, SkipChecksumValidation) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(SkipChecksumValidation);

        const NBackup::TTableChecksum expected = {
            .Count = 2,
            .Hash = "0000000000000000",
            .Algorithm = "CityHash64",
        };
        const auto metadata = NBackup::TMetadata::WithTableChecksum(R"({"version":1})", expected);
        auto bucket =
            ConvertTestData(GenerateTestData(Utf8KeyValueScheme(), { { "a", 1 } }, "", metadata));

        bool restoreProposed = false;
        auto observer =
            runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
                for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                    if (tx.GetOperationType() == ESchemeOpRestore) {
                        restoreProposed = true;
                        UNIT_ASSERT(!tx.GetRestore().HasTableChecksumAlgorithm());
                        UNIT_ASSERT_VALUES_EQUAL(
                            tx.GetRestore().GetValidateChecksums(), !SkipChecksumValidation);
                    }
                }
            });
        const TString request = TStringBuilder()
            << R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_prefix: "" destination_path: "/MyRoot/Table" }
                skip_checksum_validation: )"
            << (SkipChecksumValidation ? "true" : "false")
            << R"(
            }
        )";
        Run(runtime, env, std::move(bucket), request);
        UNIT_ASSERT(restoreProposed);
    }

    Y_UNIT_TEST(ShouldRecoverTableChecksumFromShardStatuses) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(true);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(true);

        NBackup::TMetadata metadata;
        metadata.SetVersion(1);
        metadata.SetTableChecksumEnabled(true);
        auto bucket = ConvertTestData(
            GenerateTestData(Utf8KeyValueScheme(), { { "a", 1 } }, "", metadata.Serialize()));
        const TString checksumKey = TString("/") + NBackup::TableChecksumFileName;
        const NBackup::TTableChecksum expected = {
            .Count = 2,
            .Hash = "0000000000000000",
            .Algorithm = "CityHash64",
        };
        const TString checksumJson = NBackup::SerializeTableChecksumFile(expected);
        bucket.emplace(checksumKey, checksumJson);
        bucket.emplace(
            NBackup::ChecksumKey(checksumKey),
            NBackup::ComputeChecksum(checksumJson) + " " + NBackup::TableChecksumFileName);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        TS3Mock s3Mock(std::move(bucket), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        ui64 restoreTxId = 0;
        TActorId schemeShard;
        ui32 restoreProposals = 0;
        auto observer =
            runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
                const auto& record = ev->Get()->Record;
                if (record.TransactionSize()
                    && record.GetTransaction(0).GetOperationType() == ESchemeOpRestore)
                {
                    ++restoreProposals;
                    UNIT_ASSERT_VALUES_EQUAL(restoreProposals, 1);
                    restoreTxId = record.GetTxId();
                    schemeShard = ev->Sender;
                }
            });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(
            runtime, [&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                return restoreTxId
                    && record.GetTxId() == restoreTxId
                    && record.GetStatus() == NKikimrScheme::StatusAccepted
                    && ev->Recipient == schemeShard;
            });

        constexpr ui64 importId = 100;
        TestImport(runtime, importId, "/MyRoot", Sprintf(ImportTableRequest().c_str(), port));
        runtime.WaitFor("restore acceptance blocked before reboot", [&] {
            return !replies.empty();
        });
        env.TestWaitNotification(runtime, restoreTxId);
        replies.Stop();
        replies.clear();

        bool reattached = false;
        auto subscriptionObserver =
            runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletion>([&](const auto& ev) {
                if (ev->Get()->Record.GetTxId() == restoreTxId && ev->Sender == ev->Recipient) {
                    reattached = true;
                }
            });
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, importId);

        const auto issues = ImportIssues(runtime, importId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(issues, "/MyRoot/Table: table checksum mismatch");
        UNIT_ASSERT_STRING_CONTAINS(issues, "actual algorithm=CityHash64, count=1");
        UNIT_ASSERT(!issues.Contains("shard:"));
        UNIT_ASSERT(reattached);
        UNIT_ASSERT_VALUES_EQUAL(restoreProposals, 1);
    }

    void CreateReplicaPlaceholder(TTestBasicRuntime& runtime, TTestEnv& env, ui64 txId,
            const TString& name = "Table", bool withIndex = false) {
        const auto table = Sprintf(R"(
            Name: "%s"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            ReplicationConfig {
                Mode: REPLICATION_MODE_READ_ONLY
                ConsistencyLevel: CONSISTENCY_LEVEL_GLOBAL
                ImportState: WAITING_IMPORT
            }
        )", name.c_str());
        if (withIndex) {
            auto* request = InternalTransaction(CreateIndexedTableRequest(txId, "/MyRoot", TStringBuilder()
                << "TableDescription { " << table << " }" << R"(
                    IndexDescription {
                        Name: "by_value"
                        Type: EIndexTypeGlobal
                        KeyColumnNames: ["value"]
                        IndexImplTableDescriptions {
                            ReplicationConfig {
                                Mode: REPLICATION_MODE_READ_ONLY
                                ConsistencyLevel: CONSISTENCY_LEVEL_GLOBAL
                                ImportState: WAITING_IMPORT
                            }
                        }
                    }
                )"));
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
            TestModificationResult(runtime, txId);
        } else {
            TestCreateTable(runtime, txId, "/MyRoot", table);
        }
        env.TestWaitNotification(runtime, txId);
    }

    void CheckImportedReplica(TTestBasicRuntime& runtime, const TString& path,
            const TMaybe<TString>& expectedSourceDatabase = Nothing(),
            const TMaybe<TVector<TString>>& expectedFeeds = Nothing()) {
        const auto desc = DescribePrivatePath(runtime, path, true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);
        const auto& config = desc.GetPathDescription().GetTable().GetReplicationConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.GetMode(), TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        UNIT_ASSERT_VALUES_EQUAL(config.GetConsistencyLevel(), TTableReplicationConfig::CONSISTENCY_LEVEL_GLOBAL);
        UNIT_ASSERT_VALUES_EQUAL(config.GetImportState(), TTableReplicationConfig::IMPORTED);
        if (expectedSourceDatabase) {
            UNIT_ASSERT_VALUES_EQUAL(config.GetSnapshotSourceDatabase(), *expectedSourceDatabase);
        }
        if (expectedFeeds) {
            UNIT_ASSERT_C(config.GetSnapshotFeedsKnown(),
                "the metadata listed the feeds, so the table must record that they are known");
            UNIT_ASSERT_VALUES_EQUAL(config.SnapshotReplicationFeedsSize(), expectedFeeds->size());
            for (size_t i = 0; i < expectedFeeds->size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(config.GetSnapshotReplicationFeeds(i).GetName(), expectedFeeds->at(i));
            }
        }
    }

    enum class EFinalizeReboot {
        None,
        BeforePropose,
        AfterPropose,
    };

    void CheckReplicaImportRecovery(bool rebootBeforeCreate, bool enableDataShardDirectPartImport,
            bool rebootBeforeCompletion = false, EFinalizeReboot finalizeReboot = EFinalizeReboot::None) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
        CreateReplicaPlaceholder(runtime, env, 10);
        const auto placeholder = DescribePath(runtime, "/MyRoot/Table").GetPathId();
        const auto data = GenerateTestData("", 3);
        TTestDataWithScheme backup(R"(
            columns { name: "key" type { optional_type { item { type_id: UINT32 } } } }
            columns { name: "value" type { optional_type { item { type_id: UTF8 } } } }
            primary_key: "key"
            ttl_settings {
                value_since_unix_epoch { column_name: "key" column_unit: UNIT_SECONDS expire_after_seconds: 1 }
            }
        )", {data});
        backup.Metadata = R"({"version": 0, "source_database": "/MyRoot", "async_replication_feeds": [{"name": "repl_feed", "created_at": [10, 20]}]})";
        TPortManager ports;
        const auto port = ports.GetPort();
        TS3Mock s3(ConvertTestData(backup), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3.Start());

        bool createBlocked = false;
        bool completionBlocked = false;
        ui64 restoreTxId = 0;
        ui64 finalizeTxId = 0;
        bool finalizeBlocked = false;
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetAlterTable().GetReplicationConfig().GetImportState() == TTableReplicationConfig::IMPORTED) {
                    finalizeTxId = ev->Get()->Record.GetTxId();
                    if (finalizeReboot == EFinalizeReboot::BeforePropose && !finalizeBlocked) {
                        finalizeBlocked = true;
                        ev.Reset();
                        return;
                    }
                }
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpRestore) {
                    restoreTxId = ev->Get()->Record.GetTxId();
                }
                if (rebootBeforeCreate && !createBlocked && tx.GetCreateIndexedTable().GetTableDescription().GetReplicationConfig().GetImportState()
                        == TTableReplicationConfig::IMPORTING) {
                    createBlocked = true;
                    ev.Reset();
                    return;
                }
            }
        });
        auto resultObserver = runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionResult>([&](auto& ev) {
            if (rebootBeforeCompletion && !completionBlocked && restoreTxId
                    && ev->Get()->Record.GetTxId() == restoreTxId) {
                completionBlocked = true;
                ev.Reset();
            }
        });
        auto finalizeObserver = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](auto& ev) {
            if (finalizeReboot == EFinalizeReboot::AfterPropose && !finalizeBlocked && finalizeTxId
                    && ev->Get()->Record.GetTxId() == finalizeTxId
                    && ev->Get()->Record.GetStatus() == NKikimrScheme::StatusAccepted) {
                finalizeBlocked = true;
                ev.Reset();
            }
        });
        TestImport(runtime, 20, "/MyRoot", Sprintf(ImportTableRequest().c_str(), port));
        if (finalizeReboot != EFinalizeReboot::None) {
            runtime.WaitFor("final replica ALTER", [&] { return finalizeBlocked; });
            UNIT_ASSERT_UNEQUAL(TestGetImport(runtime, 20, "/MyRoot").GetResponse().GetEntry().GetProgress(),
                Ydb::Import::ImportProgress::PROGRESS_DONE);
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        }
        if (rebootBeforeCreate) {
            runtime.WaitFor("recreating replica after DROP", [&] { return createBlocked; });
            UNIT_ASSERT_VALUES_EQUAL(DescribePath(runtime, "/MyRoot/Table").GetStatus(), NKikimrScheme::StatusPathDoesNotExist);
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        }
        if (rebootBeforeCompletion) {
            runtime.WaitFor("restore completion before finishing import", [&] { return completionBlocked; });
            UNIT_ASSERT_VALUES_EQUAL(DescribePath(runtime, "/MyRoot/Table").GetPathDescription()
                .GetTable().GetReplicationConfig().GetImportState(), TTableReplicationConfig::IMPORTING);
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        }
        env.TestWaitNotification(runtime, 20);
        TestGetImport(runtime, 20, "/MyRoot");
        CheckImportedReplica(runtime, "/MyRoot/Table", TString("/MyRoot"),
            TVector<TString>{"repl_feed"});
        const auto desc = DescribePrivatePath(runtime, "/MyRoot/Table", true, true);
        UNIT_ASSERT_UNEQUAL(desc.GetPathId(), placeholder);
        UNIT_ASSERT(desc.GetPathDescription().GetTable().GetTTLSettings().HasEnabled());
        const auto shardId = desc.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        NKqp::CompareYson(data.YsonStr, ReadTable(runtime, shardId, "Table", {"key"}, {"key", "value"}));

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.AdvanceCurrentTime(TDuration::Hours(1));
        env.SimulateSleep(runtime, TDuration::Seconds(10));
        CheckImportedReplica(runtime, "/MyRoot/Table", TString("/MyRoot"),
            TVector<TString>{"repl_feed"});
        NKqp::CompareYson(data.YsonStr, ReadTable(runtime, shardId, "Table", {"key"}, {"key", "value"}));
    }

    Y_UNIT_TEST_QUAD(ReplicaImportPreservesTtlRows, RebootBeforeCreate, EnableDataShardDirectPartImport) {
        CheckReplicaImportRecovery(RebootBeforeCreate, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ReplicaImportResumesCompletion, EnableDataShardDirectPartImport) {
        CheckReplicaImportRecovery(false, EnableDataShardDirectPartImport, true);
    }

    Y_UNIT_TEST_QUAD(ReplicaImportResumesFinalAlter, AfterPropose, EnableDataShardDirectPartImport) {
        CheckReplicaImportRecovery(false, EnableDataShardDirectPartImport, false,
            AfterPropose ? EFinalizeReboot::AfterPropose : EFinalizeReboot::BeforePropose);
    }

    Y_UNIT_TEST_FLAG(ReplicaImportFinalizesItemsIndependently, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        CreateReplicaPlaceholder(runtime, env, 10, "First");
        CreateReplicaPlaceholder(runtime, env, 11, "Second");
        const auto backup = GenerateTestData(Utf8KeyValueScheme(), {{"a", 1}});
        TPortManager ports;
        const auto port = ports.GetPort();
        TS3Mock s3(ConvertTestData({{"/a", backup}, {"/b", backup}}), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3.Start());

        bool blocked = false;
        ui64 otherFinalizeTxId = 0;
        bool otherFinalized = false;
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetAlterTable().GetReplicationConfig().GetImportState() != TTableReplicationConfig::IMPORTED) {
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.TransactionSize(), 1);
                if (!blocked) {
                    blocked = true;
                    ev.Reset();
                    return;
                }
                otherFinalizeTxId = ev->Get()->Record.GetTxId();
            }
        });
        auto resultObserver = runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionResult>([&](auto& ev) {
            if (otherFinalizeTxId && ev->Get()->Record.GetTxId() == otherFinalizeTxId) {
                otherFinalized = true;
            }
        });
        TestImport(runtime, 20, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_prefix: "a" destination_path: "/MyRoot/First" }
                items { source_prefix: "b" destination_path: "/MyRoot/Second" }
            }
        )", port));
        runtime.WaitFor("one item finalizes while the other waits for ALTER", [&] { return otherFinalized; });
        UNIT_ASSERT(blocked);
        const auto firstState = DescribePath(runtime, "/MyRoot/First").GetPathDescription()
            .GetTable().GetReplicationConfig().GetImportState();
        const auto secondState = DescribePath(runtime, "/MyRoot/Second").GetPathDescription()
            .GetTable().GetReplicationConfig().GetImportState();
        UNIT_ASSERT((firstState == TTableReplicationConfig::IMPORTING && secondState == TTableReplicationConfig::IMPORTED)
            || (firstState == TTableReplicationConfig::IMPORTED && secondState == TTableReplicationConfig::IMPORTING));
        UNIT_ASSERT_UNEQUAL(TestGetImport(runtime, 20, "/MyRoot").GetResponse().GetEntry().GetProgress(),
            Ydb::Import::ImportProgress::PROGRESS_DONE);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, 20);
        TestGetImport(runtime, 20, "/MyRoot");
        for (const TString path : {"/MyRoot/First", "/MyRoot/Second"}) {
            CheckImportedReplica(runtime, path);
            const auto table = DescribePrivatePath(runtime, path, true, true);
            NKqp::CompareYson(backup.Data[0].YsonStr, ReadTable(runtime,
                table.GetPathDescription().GetTablePartitions(0).GetDatashardId(),
                table.GetPathDescription().GetTable().GetName(), {"key"}, {"key", "value"}));
        }
    }

    Y_UNIT_TEST(ReplicaImportFailureDoesNotMarkImported) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        CreateReplicaPlaceholder(runtime, env, 10);
        const TTestDataWithScheme backup(Utf8KeyValueScheme(), {TTestData("invalid csv\n", "")});
        Run(runtime, env, ConvertTestData(backup), ImportTableRequest(), Ydb::StatusIds::CANCELLED);
        const auto desc = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(desc.GetPathDescription().GetTable().GetReplicationConfig().GetImportState(),
            TTableReplicationConfig::IMPORTING);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnParquetTable, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        const auto data = GenerateParquetTestData({{"a1", "value1"}, {"a2", "value2"}});
        Run(runtime, env, ConvertTestData(TTestDataWithScheme(Utf8KeyValueScheme(), {data})), ImportTableRequest());

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    // Row uploads commit before checksum validation. Direct import validates before attaching the part.
    Y_UNIT_TEST_FLAG(ShouldFailOnParquetChecksumMismatch, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        const TVector<std::pair<TString, TMaybe<TString>>> rows = {
            {"a1", TString(24_KB, 'a')},
            {"a2", TString(24_KB, 'b')},
            {"a3", TString(24_KB, 'c')},
            {"a4", TString(24_KB, 'd')},
        };
        const auto data = GenerateParquetTestData(rows, /*rowGroupSize=*/1);
        UNIT_ASSERT_GT(data.Data.size(), 64_KB);

        TTestDataWithScheme backup(Utf8KeyValueScheme(), {data});
        backup.Metadata = R"({"version": 1})";
        auto s3Data = ConvertTestData(backup);
        s3Data[NBackup::ChecksumKey("/data_00.parquet")] = TString(64, '0');

        const ui64 id = Run(runtime, env, std::move(s3Data), ImportTableRequest(), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(ImportIssues(runtime, id, Ydb::StatusIds::CANCELLED), "checksum mismatch");

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(EnableDataShardDirectPartImport ? EmptyYsonStr : data.YsonStr, content);
    }

    // A row group above the read buffer is rejected by the footer; the limit is a
    // DataShard setting.
    Y_UNIT_TEST(ShouldFailOnParquetRowGroupAboveTheLimit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
        // above the 64 KB of the file the footer is looked for in
        runtime.GetAppData().DataShardConfig.SetRestoreReadBufferSizeLimit(80_KB);

        // one row group of 96 KB
        const auto data = GenerateParquetTestData({
            {"a1", TString(24_KB, 'a')},
            {"a2", TString(24_KB, 'b')},
            {"a3", TString(24_KB, 'c')},
            {"a4", TString(24_KB, 'd')},
        });

        const ui64 id = Run(runtime, env,
            ConvertTestData(TTestDataWithScheme(Utf8KeyValueScheme(), {data})), ImportTableRequest(),
            Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(ImportIssues(runtime, id, Ydb::StatusIds::CANCELLED),
            "bytes (RestoreReadBufferSizeLimit less what the footer takes)");
    }

    // A backup has no NULL in a NOT NULL column, so such a file is rejected, for any
    // format, with the row's place.
    Y_UNIT_TEST(ShouldFailOnNullInNotNullColumn, EBackupTestDataFormat) {
        const auto format = ToDataFormat(Arg<0>());
        const TString scheme = R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { type_id: UTF8 }
              not_null: true
            }
            primary_key: "key"
        )";

        // k1 has NULL, k2 has a value
        const TTestData data = format == EDataFormat::Parquet
            ? GenerateParquetTestData({{"k1", Nothing()}, {"k2", "v2"}})
            : TTestData("\"k1\",null\n\"k2\",\"v2\"\n", "");
        const TString place = format == EDataFormat::Parquet
            ? " in row 0 of row group 0"
            : " on line: \"k1\",null";

        for (const bool directPartImport : {false, true}) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions());
            runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(directPartImport);

            const ui64 id = Run(runtime, env,
                ConvertTestData(TTestDataWithScheme(TString(scheme), {data})), ImportTableRequest(),
                Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(ImportIssues(runtime, id, Ydb::StatusIds::CANCELLED),
                "column 'value' has a NULL value but is NOT NULL" + place);
        }
    }

    // Cells are checked by their place: keys in key order, values in scheme order;
    // here the column order is neither.
    Y_UNIT_TEST(ShouldFailOnNullInNotNullKey, EBackupTestDataFormat) {
        const auto format = ToDataFormat(Arg<0>());
        const TString scheme = R"(
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "k2"
              type { type_id: UTF8 }
              not_null: true
            }
            columns {
              name: "k1"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "k1"
            primary_key: "k2"
        )";

        TTestData data("", "");
        TString place;
        if (format == EDataFormat::Parquet) {
            data = TTestData(NTestUtils::BuildUtf8ColumnsParquet({
                {"value", {"v1", "v2"}},
                {"k2", {"x", Nothing()}},
                {"k1", {"a", "b"}},
            }), "");
            data.DataFormat = EDataFormat::Parquet;
            place = " in row 1 of row group 0";
        } else {
            data = TTestData("\"v1\",\"x\",\"a\"\n\"v2\",null,\"b\"\n", "");
            place = " on line: \"v2\",null,\"b\"";
        }

        for (const bool directPartImport : {false, true}) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions());
            runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
            runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(directPartImport);

            const ui64 id = Run(runtime, env,
                ConvertTestData(TTestDataWithScheme(TString(scheme), {data})), ImportTableRequest(),
                Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(ImportIssues(runtime, id, Ydb::StatusIds::CANCELLED),
                "column 'k2' has a NULL value but is NOT NULL" + place);
        }
    }

    Y_UNIT_TEST(ShouldFailWhenParquetImportIsDisabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());

        const auto data = GenerateParquetTestData({{"k", "v"}});
        const ui64 id = Run(runtime, env,
            ConvertTestData(TTestDataWithScheme(Utf8KeyValueScheme(), {data})), ImportTableRequest(),
            Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(ImportIssues(runtime, id, Ydb::StatusIds::CANCELLED),
            "Parquet import is disabled by feature flag EnableImportInParquet");
    }

    TString ImportTableRequestWithRetries() {
        return R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              number_of_retries: 3
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )";
    }

    // Three row groups, each a GetObject of its own: the file is bigger than the footer tail.
    TTestData MultiRowGroupParquetTestData() {
        TVector<std::pair<TString, TMaybe<TString>>> rows;
        for (ui32 i = 0; i < 6; ++i) {
            rows.emplace_back(TStringBuilder() << "k" << i, TString(24_KB, static_cast<char>('a' + i)));
        }
        return GenerateParquetTestData(rows, /*rowGroupSize=*/2);
    }

    // A row group's GetObject fails once after earlier ones were written: the downloader
    // restarts with its engine, which keeps its place, and the import completes.
    Y_UNIT_TEST_FLAG(ShouldRetryParquetReadWithLiveEngine, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        const auto data = MultiRowGroupParquetTestData();
        const ui64 contentLength = data.Data.size();
        UNIT_ASSERT_GT(contentLength, 64_KB);

        ui32 rowGroupReads = 0;
        bool failed = false;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != NWrappers::NExternalStorage::EvGetObjectResponse) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }
            const auto* response = ev->Get<NWrappers::NExternalStorage::TEvGetObjectResponse>();
            if (!response->Key || !response->Key->EndsWith(".parquet") || !response->Result.IsSuccess()) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }
            const auto interval = response->GetReadInterval();
            if (interval.second + 1 == contentLength) {
                return TTestActorRuntime::EEventAction::PROCESS; // the tail of the file, with the footer
            }
            if (++rowGroupReads != 2 || failed) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            // the second row group fails once; the retry is a wakeup the
            // downloader schedules for itself
            failed = true;
            runtime.EnableScheduleForActor(ev->Recipient);
            Aws::Utils::Outcome<Aws::S3::Model::GetObjectResult, Aws::S3::S3Error> outcome(
                Aws::S3::S3Error(Aws::Client::AWSError<Aws::S3::S3Errors>(
                    Aws::S3::S3Errors::INTERNAL_FAILURE, "InternalError", "injected failure", /*isRetryable=*/true)));
            ev.Reset(IEventHandle::Create(ev->Recipient, ev->Sender,
                NActors::NewEvent<NWrappers::NExternalStorage::TEvGetObjectResponse>(response->Key, interval, outcome),
                ev->Flags, ev->Cookie));
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        Run(runtime, env, ConvertTestData(TTestDataWithScheme(Utf8KeyValueScheme(), {data})), ImportTableRequestWithRetries());
        UNIT_ASSERT_C(failed, "no row group was read on its own");

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    // The first upload fails with a retriable error: the downloader drops its engine,
    // restarts from the checkpoint and uploads again; every row once.
    Y_UNIT_TEST(ShouldRetryParquetUploadAfterRetriableError) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(false);

        const auto data = MultiRowGroupParquetTestData();

        bool failed = false;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvDataShard::EvS3UploadRowsResponse || failed) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }
            failed = true;
            runtime.EnableScheduleForActor(ev->Recipient);
            const ui64 tabletId = ev->Get<TEvDataShard::TEvS3UploadRowsResponse>()->Record.GetTabletID();
            ev.Reset(IEventHandle::Create(ev->Recipient, ev->Sender,
                NActors::NewEvent<TEvDataShard::TEvS3UploadRowsResponse>(tabletId, NKikimrTxDataShard::TError::WRONG_SHARD_STATE),
                ev->Flags, ev->Cookie));
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        Run(runtime, env, ConvertTestData(TTestDataWithScheme(Utf8KeyValueScheme(), {data})), ImportTableRequestWithRetries());
        UNIT_ASSERT_C(failed, "no rows were uploaded");

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.YsonStr, content);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnSingleShardTable, EnableDataShardDirectPartImport) {
        TestImportTable(EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(TableWithUnknownFields, EnableDataShardDirectPartImport) {
        TestImportTable(EnableDataShardDirectPartImport, R"(
            future_table_setting: 100
            future_settings {
                enabled: true
            }
            partitioning_settings {
                min_partitions_count: 1
                future_partitioning_setting: true
            }
            999: 100
        )");
    }

    Y_UNIT_TEST_FLAG(TableWithInvalidKnownField, EnableDataShardDirectPartImport) {
        TestImportTable(EnableDataShardDirectPartImport, R"(
            partitioning_settings {
                min_partitions_count: "invalid"
            }
        )", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnMultiShardTable, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            partition_at_keys {
              split_points {
                type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                value { items { text_value: "b" } }
              }
            }
        )", {{"a", 1}, {"b", 1}});

        Run(runtime, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", EnableDataShardDirectPartImport);

        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 0, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(data.Data[0].YsonStr, content);
        }
        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 1, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(data.Data[1].YsonStr, content);
        }
    }

    void ShouldSucceedOnIndexedTable(ui32 indexes, bool enableDirectPartImport = false, const TString& indexType = "global_index {}") {
        TTestBasicRuntime runtime;

        auto scheme = TStringBuilder() << R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )";

        for (ui32 i = 0; i < indexes; ++i) {
            scheme << Sprintf(R"(
                indexes {
                  name: "by_value_%i"
                  index_columns: "value"
                  %s
                }
            )", i + 1, indexType.data());
        }

        const auto data = GenerateTestData(scheme, {{"a", 1}});

        Run(runtime, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", enableDirectPartImport);

        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 0, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(data.Data[0].YsonStr, content);
        }

        for (ui32 i = 0; i < indexes; ++i) {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 1 + i, "indexImplTable", {"value"}, {"value", "key"}, "'ExcFrom ");
            NKqp::CompareYson(data.Data[0].YsonStr, content);
        }
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnIndexedTable1, EnableDataShardDirectPartImport) {
        ShouldSucceedOnIndexedTable(1, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnIndexedTable2, EnableDataShardDirectPartImport) {
        ShouldSucceedOnIndexedTable(2, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnIndexedTable3, EnableDataShardDirectPartImport) {
        ShouldSucceedOnIndexedTable(1, EnableDataShardDirectPartImport, "");
    }

    Y_UNIT_TEST_TWIN(ShouldFailOnColumnTableWithMissingTier, EnableDependencyRetry) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        runtime.GetAppData().FeatureFlags.SetEnableTieringInColumnShard(true);
        runtime.GetAppData().FeatureFlags.SetEnableColumnTableImportDependencyRetry(EnableDependencyRetry);

        const auto data = GenerateTestData(TTypedScheme(EPathTypeColumnTable, R"(
            columns {
                name: "ts"
                type { type_id: TIMESTAMP }
                not_null: true
            }
            primary_key: "ts"
            store_type: STORE_TYPE_COLUMN
            ttl_settings {
                tiered_ttl {
                    tiers {
                        date_type_column {
                            column_name: "ts"
                            expire_after_seconds: 86400
                        }
                        evict_to_external_storage { storage: "/MyRoot/MissingTier" }
                    }
                }
            }
        )"), {{"", 0}});

        ui32 createAttempts = 0;
        const ui32 expectedAttempts = EnableDependencyRetry ? 2 : 1;
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateColumnTable) {
                    ++createAttempts;
                    UNIT_ASSERT_C(createAttempts <= expectedAttempts,
                        "Column table import keeps retrying without progress");
                }
            }
        });

        const ui64 id = Run(runtime, env, ConvertTestData(data), ImportTableRequest(), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(createAttempts, expectedAttempts);
        UNIT_ASSERT_STRING_CONTAINS(ImportIssues(runtime, id, Ydb::StatusIds::CANCELLED),
            "Object not found: /MyRoot/MissingTier");
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST_QUAD(ImportStandaloneColumnTableWithLocalBloomIndexes, EnableLocalIndexAsSchemeObject, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalBloomFilterIndex(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalBloomNgramFilterIndex(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(EnableLocalIndexAsSchemeObject);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "OlapBloomTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "resource_id" Type: "Utf8" }
                Columns { Name: "uid" Type: "Utf8" NotNull: true }
                KeyColumnNames: "timestamp"
                KeyColumnNames: "uid"
                Indexes {
                    Id: 1
                    Name: "idx_bloom"
                    ClassName: "BLOOM_FILTER"
                    BloomFilter {
                        FalsePositiveProbability: 0.01
                        ColumnIds: 2
                    }
                }
                Indexes {
                    Id: 2
                    Name: "idx_ngram"
                    ClassName: "BLOOM_NGRAMM_FILTER"
                    BloomNGrammFilter {
                        NGrammSize: 3
                        FalsePositiveProbability: 0.01
                        CaseSensitive: true
                        ColumnId: 2
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto assertBloomIndexes = [&](const TString& path) {
            const auto d = DescribePrivatePath(runtime, path, true, true);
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
        TestExport(runtime, exportTxId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/OlapBloomTable"
                destination_prefix: "OlapBloomImportPrefix"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, exportTxId);
        TestGetExport(runtime, exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "OlapBloomImportPrefix"
                destination_path: "/MyRoot/OlapBloomImported"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, importId);
        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        assertBloomIndexes("/MyRoot/OlapBloomImported");
    }

    // Runs an import that names one item present in the backup and one that is not, so that
    // FillItemsFromSchemaMapping fails. It swaps the shortened list into Items regardless of the
    // error and the cancellation persists that shorter count, while every ImportItems row written
    // by PersistCreateImport is still there. Rebooting SchemeShard afterwards makes TTxInit read
    // those rows back.
    void ImportWithMissingItemImpl(bool forgetBeforeReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        // Needed to reach EState::DownloadExportMetadata, which is what fetches the schema
        // mapping and thus runs FillItemsFromSchemaMapping.
        runtime.GetAppData().FeatureFlags.SetEnableExportFiltering(true);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_path: "/MyRoot"
              destination_prefix: "BackupPrefix"
              items {
                source_path: "/MyRoot/Table"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_prefix: "BackupPrefix"
              items {
                source_path: "Table"
                destination_path: "/MyRoot/Restored"
              }
              items {
                source_path: "NoSuchTable"
                destination_path: "/MyRoot/Restored2"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, importId);
        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);

        if (forgetBeforeReboot) {
            // Without the fix, PersistRemoveImport deleted ImportItems for [0, Items.size()) but
            // dropped the Imports row unconditionally, so rows past the shrunk count outlived
            // their parent.
            TestForgetImport(runtime, ++txId, "/MyRoot", importId);
        }

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // Getting here at all means SchemeShard came back up.
        TestLs(runtime, "/MyRoot/Table", false, NLs::PathExist);
    }

    // Boots into "Invalid item's index": the recorded count no longer covers the persisted rows.
    Y_UNIT_TEST(ShouldNotCorruptItemsWhenSchemaMappingFails) {
        ImportWithMissingItemImpl(false);
    }

    // Boots into "Import not found": forgetting the import leaves the surplus rows orphaned.
    Y_UNIT_TEST(ShouldNotOrphanItemsWhenForgettingFailedImport) {
        ImportWithMissingItemImpl(true);
    }

    // Same corruption, reached without any error at all. exclude_regexps is matched against the
    // destination path when the items are created and against the source object path when the
    // schema mapping is applied, so an item can be persisted and then contribute nothing. Its
    // prefix is still found, so no error is recorded and FillItemsFromSchemaMapping succeeds with
    // a shorter list; the ImportItems row written for it by PersistCreateImport survives.
    void ImportWithExcludedItemImpl(bool forgetBeforeReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableExportFiltering(true);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_path: "/MyRoot"
              destination_prefix: "BackupPrefix"
              items {
                source_path: "/MyRoot/Table1"
              }
              items {
                source_path: "/MyRoot/Table2"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        // "Table2" does not match the destination "/MyRoot/Restored2", so the second item is
        // created and persisted, but it does match the source object path in the backup listing,
        // so the schema mapping drops it.
        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_prefix: "BackupPrefix"
              exclude_regexps: "Table2"
              items {
                source_path: "Table1"
                destination_path: "/MyRoot/Restored1"
              }
              items {
                source_path: "Table2"
                destination_path: "/MyRoot/Restored2"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, importId);

        if (forgetBeforeReboot) {
            TestForgetImport(runtime, ++txId, "/MyRoot", importId);
        }

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // Getting here at all means SchemeShard came back up.
        TestLs(runtime, "/MyRoot/Table1", false, NLs::PathExist);
    }

    // Boots into "Invalid item's index" even though the import itself reported no error.
    Y_UNIT_TEST(ShouldNotCorruptItemsWhenSchemaMappingExcludesItem) {
        ImportWithExcludedItemImpl(false);
    }

    // Boots into "Import not found": the surplus row outlives the parent it was never counted in.
    Y_UNIT_TEST(ShouldNotOrphanItemsWhenForgettingExcludedItemImport) {
        ImportWithExcludedItemImpl(true);
    }

    Y_UNIT_TEST_FLAG(ImportStandaloneColumnTableWithLocalMinMaxIndexes, EnableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        runtime.GetAppData().FeatureFlags.SetEnableLocalMinMaxIndex(true);

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        ui64 txId = 100;

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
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
        env.TestWaitNotification(runtime, txId);

        auto assertMinMaxIndexes = [&](const TString& path) {
            const auto d = DescribePrivatePath(runtime, path, true, true);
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
        TestExport(runtime, exportTxId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/OlapMinMaxTable"
                destination_prefix: "OlapMinMaxImportPrefix"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, exportTxId);
        TestGetExport(runtime, exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "OlapMinMaxImportPrefix"
                destination_path: "/MyRoot/OlapMinMaxImported"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, importId);
        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        assertMinMaxIndexes("/MyRoot/OlapMinMaxImported");
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedOnManyTables, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto a = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"k", 1}});

        const auto b = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"k", 1}});

        Run(runtime, ConvertTestData({{"/a", a}, {"/b", b}}), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "a"
                destination_path: "/MyRoot/DirA/Table"
              }
              items {
                source_prefix: "b"
                destination_path: "/MyRoot/DirB/Table"
              }
            }
        )", EnableDataShardDirectPartImport);

        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 0, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(a.Data[0].YsonStr, content);
        }
        {
            auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets + 1, "Table", {"key"}, {"key", "value"});
            NKqp::CompareYson(b.Data[0].YsonStr, content);
        }
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedWithoutTableProfiles, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .RunFakeConfigDispatcher(true));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});

        Run(runtime, env, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )");

        auto content = ReadTable(runtime, TTestTxConfig::FakeHiveTablets, "Table", {"key"}, {"key", "value"});
        NKqp::CompareYson(data.Data[0].YsonStr, content);
    }

    Y_UNIT_TEST_FLAG(ShouldWriteBillRecordOnServerlessDb, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 100}});

        TVector<TString> billRecords;
        runtime.SetObserverFunc([&billRecords](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != NMetering::TEvMetering::EvWriteMeteringJson) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            billRecords.push_back(ev->Get<NMetering::TEvMetering::TEvWriteMeteringJson>()->MeteringJson);
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        Run(runtime, env, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/User/Table"
              }
            }
        )", Ydb::StatusIds::SUCCESS, "/MyRoot/User", true);

        if (billRecords.empty()) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&billRecords](IEventHandle&) -> bool {
                return !billRecords.empty();
            });
            runtime.DispatchEvents(opts);
        }

        const TString expectedBillRecord = R"({"usage":{"start":0,"quantity":50,"finish":0,"unit":"request_unit","type":"delta"},"tags":{},"id":"281474976725758-72075186233409549-2-72075186233409549-4","cloud_id":"CLOUD_ID_VAL","source_wt":0,"source_id":"sless-docapi-ydb-ss","resource_id":"DATABASE_ID_VAL","schema":"ydb.serverless.requests.v1","folder_id":"FOLDER_ID_VAL","version":"1.0.0"})";

        UNIT_ASSERT_VALUES_EQUAL(billRecords.size(), 1);
        MeteringDataEqual(billRecords[0], expectedBillRecord);
    }

    Y_UNIT_TEST_FLAG(ShouldNotWriteBillRecordOnCommonDb, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 100}});

        TVector<TString> billRecords;
        runtime.SetObserverFunc([&billRecords](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != NMetering::TEvMetering::EvWriteMeteringJson) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            billRecords.push_back(ev->Get<NMetering::TEvMetering::TEvWriteMeteringJson>()->MeteringJson);
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        Run(runtime, env, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/User/Table"
              }
            }
        )", Ydb::StatusIds::SUCCESS, "/MyRoot/User");

        UNIT_ASSERT(billRecords.empty());
    }

    void ShouldRestoreSettings(const TString& settings, const TVector<NLs::TCheckFunc>& checks, bool enableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto empty = TTestData("", EmptyYsonStr);
        const auto data = TTestDataWithScheme(TStringBuilder() << R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "created_at"
              type { optional_type { item { type_id: TIMESTAMP } } }
            }
            columns {
              name: "modified_at"
              type { optional_type { item { type_id: UINT32 } } }
            }
            primary_key: "key"
        )" << settings, {empty, empty});

        Run(runtime, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/User/Table"
              }
            }
        )", enableDataShardDirectPartImport, Ydb::StatusIds::SUCCESS, "/MyRoot/User");

        ui64 schemeshardId = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/User"), {
            NLs::PathExist,
            NLs::ExtractTenantSchemeshard(&schemeshardId)
        });

        TestDescribeResult(DescribePath(runtime, schemeshardId, "/MyRoot/User/Table", true, true), checks);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreTtlSettingsInDateTypeColumnMode, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            ttl_settings {
              date_type_column {
                column_name: "created_at"
                expire_after_seconds: 3600
              }
            }
        )", {
            NLs::HasTtlEnabled("created_at", TDuration::Hours(1)),
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreTtlSettingsInValueSinceUnixEpochMode, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            ttl_settings {
              value_since_unix_epoch {
                column_name: "modified_at"
                column_unit: UNIT_SECONDS
                expire_after_seconds: 7200
              }
            }
        )", {
            NLs::HasTtlEnabled("modified_at", TDuration::Hours(2), TTTLSettings::UNIT_SECONDS),
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreStorageSettings, EnableDataShardDirectPartImport) {
        auto check = [](const NKikimrScheme::TEvDescribeSchemeResult& desc) {
            const auto& config = desc.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies(0).GetStorageConfig();

            UNIT_ASSERT_VALUES_EQUAL(config.GetSysLog().GetPreferredPoolKind(), "common");
            UNIT_ASSERT_VALUES_EQUAL(config.GetLog().GetPreferredPoolKind(), "common");
            UNIT_ASSERT_VALUES_EQUAL(config.GetExternal().GetPreferredPoolKind(), "external");
            UNIT_ASSERT(config.HasExternalThreshold());
        };

        ShouldRestoreSettings(R"(
            storage_settings {
              tablet_commit_log0 { media: "common" }
              tablet_commit_log1 { media: "common" }
              external { media: "external" }
              store_external_blobs: ENABLED
            }
        )", {
            check,
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreColumnFamilies, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            storage_settings {
              tablet_commit_log0 { media: "common" }
              tablet_commit_log1 { media: "common" }
            }
            column_families {
              name: "compressed"
              data { media: "common" }
              compression: COMPRESSION_LZ4
            }
        )", {
            NLs::ColumnFamiliesHas(1, "compressed"),
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreAttributes, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            attributes {
              key: "key"
              value: "value"
            }
        )", {
            NLs::UserAttrsEqual({{"key", "value"}}),
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreIncrementalBackupFlag, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            attributes {
              key: "__incremental_backup"
              value: "{}"
            }
        )", {
            NLs::IncrementalBackup(true),
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreIncrementalBackupFlagNullAsFalse, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            attributes {
              key: "__incremental_backup"
              value: "null"
            }
        )", {
            NLs::IncrementalBackup(false),
        },
        EnableDataShardDirectPartImport);
    }

    // Skip compaction_policy (not supported)
    // Skip uniform_partitions (has no effect)

    Y_UNIT_TEST_FLAG(ShouldRestoreSplitPoints, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            partition_at_keys {
              split_points {
                type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                value { items { text_value: "b" } }
              }
            }
        )", {
            NLs::CheckBoundaries,
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestorePartitioningBySize, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            partitioning_settings {
              partitioning_by_size: ENABLED
              partition_size_mb: 1024
            }
        )", {
            NLs::SizeToSplitEqual(1 << 30),
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestorePartitioningByLoad, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            partitioning_settings {
              partitioning_by_load: ENABLED
            }
        )", {
            NLs::PartitioningByLoadStatus(true),
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreMinMaxPartitionsCount, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            partitioning_settings {
              min_partitions_count: 2
              max_partitions_count: 3
            }
        )", {
            NLs::MinPartitionsCountEqual(2),
            NLs::MaxPartitionsCountEqual(3),
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreKeyBloomFilter, EnableDataShardDirectPartImport) {
        ShouldRestoreSettings(R"(
            key_bloom_filter: ENABLED
        )", {
            NLs::KeyBloomFilterStatus(true),
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_QUAD(ImportWithDefaultKeyBloomFilter, IntoReplica, WithPrefix) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);

        auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        auto* profiles = request->Record.MutableConfig()->MutableTableProfilesConfig();
        auto* policy = profiles->AddExecutionPolicies();
        policy->SetName("with_key_bloom_filter");
        policy->SetEnableFilterByKey(true);
        auto* profile = profiles->AddTableProfiles();
        profile->SetName("default");
        profile->SetExecutionPolicy(policy->GetName());
        SetConfig(runtime, TTestTxConfig::SchemeShard, std::move(request));

        if (IntoReplica) {
            CreateReplicaPlaceholder(runtime, env, 10);
        }
        TStringBuilder scheme;
        scheme << Utf8KeyValueScheme() << R"(primary_key: "value")";
        if (WithPrefix) {
            scheme << R"(
                indexes { name: "idx_bloom_1" index_columns: "key" local_bloom_filter_index { false_positive_probability: 0.05 } }
            )";
        }
        const auto backup = GenerateTestData(scheme, {{"a", 1}});
        Run(runtime, env, ConvertTestData(backup), ImportTableRequest());

        const auto desc = DescribePrivatePath(runtime, "/MyRoot/Table", true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);
        Ydb::Table::DescribeTableResult publicDesc;
        const auto& table = desc.GetPathDescription().GetTable();
        FillKeyBloomFilter(publicDesc, table);
        UNIT_ASSERT_C(publicDesc.key_bloom_filter() == Ydb::FeatureFlag::ENABLED, publicDesc.ShortDebugString());

        const auto& prefixes = table.GetPartitionConfig().GetByKeyFilterPrefixes();
        UNIT_ASSERT_VALUES_EQUAL(prefixes.size(), WithPrefix ? 1 : 0);
        if (WithPrefix) {
            UNIT_ASSERT_VALUES_EQUAL(prefixes.Get(0).GetPrefixLength(), 1);
            UNIT_ASSERT_VALUES_EQUAL(prefixes.Get(0).GetFalsePositiveProbability(), 0.05);
        }
    }

    TString BloomImportRequest(bool autoMode) {
        return Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%%d"
              scheme: HTTP
              index_population_mode: %s
              items { source_prefix: "a" destination_path: "/MyRoot/Table" }
            }
        )", autoMode ? "INDEX_POPULATION_MODE_AUTO" : "INDEX_POPULATION_MODE_IMPORT");
    }

    Y_UNIT_TEST_QUAD(ShouldRestoreLocalBloomFilterPrefix, Auto, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        const auto backup = GenerateTestData(TStringBuilder() << Utf8KeyValueScheme() << R"(
            key_bloom_filter: DISABLED
            indexes { name: "idx_bloom_1" index_columns: "key" local_bloom_filter_index { false_positive_probability: 0.05 } }
        )", {{"a", 1}});
        // AUTO discovers implementation tables from the schema when the backup has no index metadata.
        Run(runtime, env, ConvertTestData({{"/a", backup}}), BloomImportRequest(Auto));

        const auto desc = DescribePrivatePath(runtime, "/MyRoot/Table", true, true);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);
        const auto& table = desc.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 0);
        const auto& config = table.GetPartitionConfig();
        UNIT_ASSERT(config.HasEnableFilterByKey() && !config.GetEnableFilterByKey());
        UNIT_ASSERT_VALUES_EQUAL(config.ByKeyFilterPrefixesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(0).GetFalsePositiveProbability(), 0.05);
        NKqp::CompareYson(backup.Data[0].YsonStr, ReadTable(runtime,
            desc.GetPathDescription().GetTablePartitions(0).GetDatashardId(), "Table", {"key"}, {"key", "value"}));
    }

    Y_UNIT_TEST_TWIN(ImportLegacyBloomIndexes, IntoReplica) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        if (IntoReplica) {
            CreateReplicaPlaceholder(runtime, env, 10);
        }
        const auto backup = GenerateTestData(TStringBuilder() << Utf8KeyValueScheme() << R"(
            indexes { name: "idx_bloom_0" index_columns: "key" local_bloom_filter_index { false_positive_probability: 0.01 } }
            indexes { name: "idx_bloom_1" index_columns: "key" local_bloom_filter_index { false_positive_probability: 0.05 } }
        )", {{"a", 1}});
        Run(runtime, env, ConvertTestData(backup), ImportTableRequest());
        const auto dst = DescribePrivatePath(runtime, "/MyRoot/Table", true, true);
        UNIT_ASSERT_VALUES_EQUAL(dst.GetStatus(), NKikimrScheme::StatusSuccess);
        const auto& table = dst.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(table.GetPartitionConfig().ByKeyFilterPrefixesSize(), 0);
        if (IntoReplica) {
            UNIT_ASSERT_VALUES_EQUAL(table.GetReplicationConfig().GetImportState(), TTableReplicationConfig::IMPORTED);
        }
        NKqp::CompareYson(backup.Data[0].YsonStr, ReadTable(runtime,
            dst.GetPathDescription().GetTablePartitions(0).GetDatashardId(), "Table", {"key"}, {"key", "value"}));
    }

    Y_UNIT_TEST_QUAD(RejectIncompatibleLegacyBloomBeforePersist, Auto, MissingName) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        runtime.GetAppData().FeatureFlags.SetEnableDataColumnForIndexTable(false);
        CreateReplicaPlaceholder(runtime, env, 10, "Table", Auto);
        const auto placeholder = DescribePath(runtime, "/MyRoot/Table").GetPathId();

        TStringBuilder scheme;
        scheme << Utf8KeyValueScheme() << (MissingName
            ? R"(indexes { index_columns: "key" local_bloom_filter_index {} })"
            : R"(indexes { name: "legacy" index_columns: "key" data_columns: "value" local_bloom_filter_index {} })");
        THashMap<TString, TTestDataWithScheme> backup;
        if (Auto) {
            // AUTO will convert indexes on restart once the impl table is a persisted child.
            scheme << R"( indexes { name: "by_value" index_columns: "value" global_index {} })";
            backup.emplace("/a/by_value/indexImplTable", GenerateTestData(R"(
                columns { name: "value" type { optional_type { item { type_id: UTF8 } } } }
                columns { name: "key" type { optional_type { item { type_id: UTF8 } } } }
                primary_key: ["value", "key"]
            )"));
        }
        backup.emplace("/a", GenerateTestData(scheme));
        const auto id = Run(runtime, env, ConvertTestData(backup), BloomImportRequest(Auto), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(ImportIssues(runtime, id, Ydb::StatusIds::CANCELLED),
            MissingName ? "Index must have a name" : "Data column feature is not supported");

        const auto stored = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "ImportItems",
            {"ImportId", "Index"}, {"Scheme"});
        const auto& rows = stored.GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(rows.ListSize(), 1);
        UNIT_ASSERT(!rows.GetList(0).GetStruct(0).HasOptional());
        const auto dst = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(dst.GetPathId(), placeholder);
        UNIT_ASSERT_VALUES_EQUAL(dst.GetPathDescription().GetTable().GetReplicationConfig().GetImportState(),
            TTableReplicationConfig::WAITING_IMPORT);
    }

    Y_UNIT_TEST_FLAG(ShouldRestorePerAzReadReplicas, EnableDataShardDirectPartImport) {
        NKikimrHive::TFollowerGroup group;
        group.SetFollowerCount(1);
        group.SetRequireAllDataCenters(true);
        group.SetFollowerCountPerDataCenter(true);

        ShouldRestoreSettings(R"(
            read_replicas_settings {
              per_az_read_replicas_count: 1
            }
        )", {
            NLs::FollowerGroups({group}),
        },
        EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreAnyAzReadReplicas, EnableDataShardDirectPartImport) {
        NKikimrHive::TFollowerGroup group;
        group.SetFollowerCount(1);
        group.SetRequireAllDataCenters(false);

        ShouldRestoreSettings(R"(
            read_replicas_settings {
              any_az_read_replicas_count: 1
            }
        )", {
            NLs::FollowerGroups({group}),
        },
        EnableDataShardDirectPartImport);
    }

    void ShouldRestoreIndexTableSettings(const TString& schemeAdditions, auto&& tableDescriptionChecker, bool enableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto empty = TTestData("", EmptyYsonStr);
        const auto data = TTestDataWithScheme(TStringBuilder() << R"(
                columns {
                    name: "key"
                    type { optional_type { item { type_id: UTF8 } } }
                }
                columns {
                    name: "value"
                    type { optional_type { item { type_id: UINT32 } } }
                }
                primary_key: "key"
            )" << schemeAdditions,
            {empty}
        );

        Run(runtime, ConvertTestData(data), R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_prefix: ""
                    destination_path: "/MyRoot/User/Table"
                }
            }
        )", enableDataShardDirectPartImport, Ydb::StatusIds::SUCCESS, "/MyRoot/User");

        ui64 schemeshardId = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/User"), {
            NLs::PathExist,
            NLs::ExtractTenantSchemeshard(&schemeshardId)
        });

        tableDescriptionChecker(
            DescribePath(runtime, schemeshardId, "/MyRoot/User/Table/ByValue/indexImplTable", true, true, true)
        );
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreIndexTableSplitPoints, EnableDataShardDirectPartImport) {
        ShouldRestoreIndexTableSettings(R"(
                indexes {
                    name: "ByValue"
                    index_columns: "value"
                    global_index {
                        settings {
                            partition_at_keys {
                                split_points {
                                    type { tuple_type { elements { optional_type { item { type_id: UINT32 } } } } }
                                    value { items { uint32_value: 1 } }
                                }
                            }
                        }
                    }
                }
            )",
            [](const NKikimrScheme::TEvDescribeSchemeResult& tableDescription) {
                TestDescribeResult(
                    tableDescription,
                    {NLs::CheckBoundaries}
                );
            },
            EnableDataShardDirectPartImport
        );
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreIndexTableUniformPartitionsCount, EnableDataShardDirectPartImport) {
        ShouldRestoreIndexTableSettings(R"(
                indexes {
                    name: "ByValue"
                    index_columns: "value"
                    global_index {
                        settings {
                            uniform_partitions: 10
                        }
                    }
                }
            )",
            [](const NKikimrScheme::TEvDescribeSchemeResult& tableDescription) {
                const auto& pathDescription = tableDescription.GetPathDescription();
                UNIT_ASSERT_VALUES_EQUAL_C(
                    pathDescription.TablePartitionsSize(), 10,
                    pathDescription.ShortDebugString()
                );
            },
            EnableDataShardDirectPartImport
        );
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreIndexTablePartitioningSettings, EnableDataShardDirectPartImport) {
        ShouldRestoreIndexTableSettings(R"(
                indexes {
                    name: "ByValue"
                    index_columns: "value"
                    global_index {
                        settings {
                            partitioning_settings {
                                partitioning_by_size: ENABLED
                                partition_size_mb: 1024
                                partitioning_by_load: ENABLED
                                min_partitions_count: 2
                                max_partitions_count: 3
                            }
                        }
                    }
                }
            )",
            [](const NKikimrScheme::TEvDescribeSchemeResult& tableDescription) {
                TestDescribeResult(
                    tableDescription,
                    {
                        NLs::SizeToSplitEqual(1 << 30),
                        NLs::PartitioningByLoadStatus(true),
                        NLs::MinPartitionsCountEqual(2),
                        NLs::MaxPartitionsCountEqual(3)
                    }
                );
            },
            EnableDataShardDirectPartImport
        );
    }

    Y_UNIT_TEST_FLAG(ShouldFailOnInvalidSchema, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        Run(runtime, ConvertTestData(GenerateTestData("", {{"a", 1}})), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", EnableDataShardDirectPartImport, Ydb::StatusIds::CANCELLED);
    }

    void ShouldFailOnInvalidCsv(const TString& csv, const TString& expectedError, bool enableDataShardDirectPartImport) {
        std::vector<std::string> auditLines;
        TTestBasicRuntime runtime;
        runtime.AuditLogBackends = CreateTestAuditLogBackends(auditLines);

        const auto data = TTestDataWithScheme(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {TTestData(csv, EmptyYsonStr)});

        const auto importId = Run(runtime, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", enableDataShardDirectPartImport, Ydb::StatusIds::CANCELLED);

        const auto result = TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        const auto& entry = result.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), expectedError);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetIssues(0).severity(), ui32(NYql::TSeverityIds::S_ERROR));

        const auto list = TestListImports(runtime, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(list.EntriesSize(), 1);
        const auto& listed = list.GetEntries(0);
        UNIT_ASSERT_VALUES_EQUAL(listed.GetId(), importId);
        UNIT_ASSERT_VALUES_EQUAL(listed.GetStatus(), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(listed.IssuesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(listed.GetIssues(0).message(), entry.GetIssues(0).message());

        runtime.WaitFor("import end audit record", [&] {
            return AnyOf(auditLines, [](const auto& line) { return line.find("operation=IMPORT END") != std::string::npos; });
        }, TDuration::Seconds(10));
        const auto line = FindAuditLine(auditLines, "operation=IMPORT END");
        UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR");
        UNIT_ASSERT_STRING_CONTAINS(line, "reason=" + entry.GetIssues(0).message());
    }

    Y_UNIT_TEST_FLAG(ShouldFailOnFileWithoutNewLines, EnableDataShardDirectPartImport) {
        ShouldFailOnInvalidCsv("\"a1\",\"value1\"",
            "/data_00.csv: cannot process data: reached end of file", EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldFailOnEmptyToken, EnableDataShardDirectPartImport) {
        ShouldFailOnInvalidCsv("\"a1\",\n",
            "/data_00.csv: cannot process data: Empty token on line: \"a1\",", EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldFailOnInvalidValue, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UINT64 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});

        Run(runtime, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", EnableDataShardDirectPartImport, Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(ShouldFailOnOutboundKey, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            partition_at_keys {
              split_points {
                type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                value { items { text_value: "b" } }
              }
            }
        )", {{"a", 1}, {"a", 1}});

        Run(runtime, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", EnableDataShardDirectPartImport, Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(ShouldFailOnAbsentData, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            partition_at_keys {
              split_points {
                type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                value { items { text_value: "b" } }
              }
            }
        )", {{"a", 1}});

        Run(runtime, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", EnableDataShardDirectPartImport, Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(ShouldFailOnNonUniqDestinationPaths, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        auto unusedTestData = THashMap<TString, TString>();
        Run(runtime, std::move(unusedTestData), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "a"
                destination_path: "/MyRoot/Table"
              }
              items {
                source_prefix: "b"
                destination_path: "/MyRoot/Table"
              }
            }
        )", EnableDataShardDirectPartImport, Ydb::StatusIds::BAD_REQUEST);
    }

    Y_UNIT_TEST_FLAG(ShouldFailOnInvalidPath, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        auto unusedTestData = THashMap<TString, TString>();
        Run(runtime, std::move(unusedTestData), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "a"
                destination_path: "/InvalidRoot/Table"
              }
            }
        )", EnableDataShardDirectPartImport, Ydb::StatusIds::BAD_REQUEST);
    }

    void CancelShouldSucceed(TDelayFunc delayFunc, bool enableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        std::vector<std::string> auditLines;
        runtime.AuditLogBackends = std::move(CreateTestAuditLogBackends(auditLines));

        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
              name: "by_value"
              index_columns: "value"
              global_index {}
            }
        )", {{"a", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        THolder<IEventHandle> delayed;
        auto prevObserver = SetDelayObserver(runtime, delayed, delayFunc);

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        const ui64 importId = txId;

        // Check audit record for import start
        {
            auto line = FindAuditLine(auditLines, "operation=IMPORT START");
            UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=IMPORT START");
            UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", importId));
            UNIT_ASSERT_STRING_CONTAINS(line, "remote_address={none}");
            UNIT_ASSERT_STRING_CONTAINS(line, "subject={none}");
            UNIT_ASSERT_STRING_CONTAINS(line, "database=/MyRoot");
            UNIT_ASSERT_STRING_CONTAINS(line, "status=SUCCESS");
            UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=SUCCESS");
            UNIT_ASSERT(!line.contains("reason"));
            UNIT_ASSERT(!line.contains("start_time"));
            UNIT_ASSERT(!line.contains("end_time"));
        }

        WaitForDelayed(runtime, delayed, prevObserver);

        TestCancelImport(runtime, ++txId, "/MyRoot", importId);
        runtime.Send(delayed.Release(), 0, true);
        env.TestWaitNotification(runtime, importId);

        // Check audit record for import end
        //
        {
            auto line = FindAuditLine(auditLines, "operation=IMPORT END");
            UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=IMPORT END");
            UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", importId));
            UNIT_ASSERT_STRING_CONTAINS(line, "remote_address={none}");
            UNIT_ASSERT_STRING_CONTAINS(line, "subject={none}");
            UNIT_ASSERT_STRING_CONTAINS(line, "database=/MyRoot");
            UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR");
            UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=CANCELLED");
            UNIT_ASSERT_STRING_CONTAINS(line, "reason=Cancelled");
            UNIT_ASSERT_STRING_CONTAINS(line, "start_time=");
            UNIT_ASSERT_STRING_CONTAINS(line, "end_time=");
        }

        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(CancelUponGettingSchemeShouldSucceed, EnableDataShardDirectPartImport) {
        CancelShouldSucceed([](TAutoPtr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() == TEvPrivate::EvImportSchemeReady;
        }, EnableDataShardDirectPartImport);
    }

    // Regression test: a manual cancel while the schema-mapping getter is in flight
    // must not be resurrected by the late getter reply. Previously the reply flipped
    // the cancelled import back to Waiting and restarted the whole import, pinning
    // schemeshard memory and re-appending duplicated items on every cancel.
    Y_UNIT_TEST_FLAG(CancelWhileGettingSchemaMappingShouldNotResurrect, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;

        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        // Needed to reach EState::DownloadExportMetadata, which is what spawns the
        // schema-mapping getter.
        runtime.GetAppData().FeatureFlags.SetEnableExportFiltering(true);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_path: "/MyRoot"
              destination_prefix: "BackupPrefix"
              items {
                source_path: "/MyRoot/Table"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        THolder<IEventHandle> delayed;
        auto prevObserver = SetDelayObserver(runtime, delayed, [](TAutoPtr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() == TEvPrivate::EvImportSchemaMappingReady;
        });

        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_prefix: "BackupPrefix"
              destination_path: "/MyRoot/Restored"
            }
        )", port));

        WaitForDelayed(runtime, delayed, prevObserver);

        // Cancel while the schema-mapping getter reply is still in flight
        TestCancelImport(runtime, ++txId, "/MyRoot", importId);
        env.TestWaitNotification(runtime, importId);

        // Deliver the late getter reply: it must be dropped, not resurrect the import
        runtime.Send(delayed.Release(), 0, true);
        env.TestWaitNotification(runtime, importId);

        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);

        // The cancelled import must be forgettable
        TestForgetImport(runtime, ++txId, "/MyRoot", importId);
        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST_FLAG(CancelUponCreatingTableShouldSucceed, EnableDataShardDirectPartImport) {
        CancelShouldSucceed([](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                return false;
            }

            return ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record
                .GetTransaction(0).GetOperationType() == ESchemeOpCreateIndexedTable;
        }, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(CancelUponTransferringShouldSucceed, EnableDataShardDirectPartImport) {
        CancelShouldSucceed([](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                return false;
            }

            return ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record
                .GetTransaction(0).GetOperationType() == ESchemeOpRestore;
        }, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(CancelUponBuildingIndicesShouldSucceed, EnableDataShardDirectPartImport) {
        CancelShouldSucceed([](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                return false;
            }

            return ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record
                .GetTransaction(0).GetOperationType() == ESchemeOpApplyIndexBuild;
        }, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ShouldCheckQuotas, EnableDataShardDirectPartImport) {
        const TString userSID = "user@builtin";
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().SystemBackupSIDs({userSID}));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        TSchemeLimits lowLimits;
        lowLimits.MaxImports = 0;
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});

        const TString request = R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )";

        Run(runtime, env, ConvertTestData(data), request, Ydb::StatusIds::PRECONDITION_FAILED);
        Run(runtime, env, ConvertTestData(data), request, Ydb::StatusIds::SUCCESS, "/MyRoot", false, userSID);
    }

    Y_UNIT_TEST_FLAGS(CheckItemProgress, EnableDataShardDirectPartImport, DisableChecksumOnReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(true);
        runtime.UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        TBlockEvents<NWrappers::NExternalStorage::TEvGetObjectRequest> blockPartition01(runtime, [](const auto& ev) {
            return ev->Get()->Request.GetKey() == "/data_01.csv";
        });

        const auto utf8 = NScheme::TTypeInfo(NScheme::NTypeIds::Utf8);
        NTableDigest::TAccumulator expected(
            { { "key", utf8 }, { "value", utf8 } }, NYql::NDigest::EAlgorithm::Sha256);
        for (const TStringBuf key : { "a1", "b1" }) {
            const TStringBuf value = "value1";
            const TVector<TCell> cells{
                TCell(key.data(), key.size()),
                TCell(value.data(), value.size()),
            };
            expected.AddRow(cells);
        }
        const NBackup::TTableChecksum restoredChecksum{
            .Count = expected.GetState().GetCount(),
            .Hash = HexEncode(expected.GetState().GetHashBytes()),
            .Algorithm = "Sha256",
        };
        auto backupChecksum = restoredChecksum;
        if constexpr (DisableChecksumOnReboot) {
            backupChecksum.Count = 1;
        }
        const auto metadata =
            NBackup::TMetadata::WithTableChecksum(R"({"version": 1})", backupChecksum);

        const auto data = GenerateTestData(
            R"(
                columns {
                    name: "key"
                    type { optional_type { item { type_id: UTF8 } } }
                }
                columns {
                    name: "value"
                    type { optional_type { item { type_id: UTF8 } } }
                }
                partition_at_keys {
                    split_points {
                        type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                        value { items { text_value: "b" } }
                    }
                }
                primary_key: "key"
            )",
            { { "a", 1 }, { "b", 1 } }, "", metadata);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        THolder<IEventHandle> duplicate;
        ui32 reports = 0;
        auto observer = runtime.AddObserver<TEvDataShard::TEvSchemaChanged>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (!record.GetOpResult().HasDataDigest()) {
                return;
            }
            if (++reports == 1) {
                auto notification = MakeHolder<TEvDataShard::TEvSchemaChanged>();
                notification->Record = record;
                notification->Record.SetGeneration(record.GetGeneration() + 1);
                duplicate = MakeHolder<IEventHandle>(
                    ev->GetRecipientRewrite(), ev->Sender, notification.Release());
            }
        });

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));

        runtime.WaitFor("get object request into 01 partition", [&]{ return blockPartition01.size() >= 1; });
        runtime.WaitFor("partition 00 restore completion", [&] {
            return bool(duplicate);
        });

        bool found = false;
        for (int attempt = 0; attempt < 100 && !found; ++attempt) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            const auto desc = TestGetImport(runtime, txId, "/MyRoot");
            const auto& item = desc.GetResponse().GetEntry().GetItemsProgress(0);
            if (item.parts_completed() > 0) {
                found = true;
                UNIT_ASSERT_VALUES_EQUAL(item.parts_total(), 2);
                UNIT_ASSERT_VALUES_EQUAL(item.parts_completed(), 1);
                UNIT_ASSERT_VALUES_UNEQUAL(item.start_time().seconds(), 0);
                UNIT_ASSERT_VALUES_EQUAL(item.end_time().seconds(), 0);
            }
        }
        UNIT_ASSERT_C(found, "partition 00 import didn't complete in time");

        UNIT_ASSERT(duplicate);
        const auto reportsBeforeReplay = reports;
        runtime.Send(duplicate.Release(), 0, true);
        runtime.WaitFor("duplicate partition 00 completion", [&] {
            return reports > reportsBeforeReplay;
        });

        if constexpr (DisableChecksumOnReboot) {
            runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(false);
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        }

        blockPartition01.Stop();
        blockPartition01.Unblock();

        env.TestWaitNotification(runtime, txId);

        const auto desc = TestGetImport(
            runtime, txId, "/MyRoot",
            DisableChecksumOnReboot ? Ydb::StatusIds::CANCELLED : Ydb::StatusIds::SUCCESS);
        const auto& entry = desc.GetResponse().GetEntry();
        if constexpr (DisableChecksumOnReboot) {
            UNIT_ASSERT_STRING_CONTAINS(entry.DebugString(), "table checksum mismatch");
            UNIT_ASSERT_STRING_CONTAINS(
                entry.DebugString(), "; actual " + restoredChecksum.ToString());
            return;
        }
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_DONE);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(entry.ItemsProgressSize(), 1);

        const auto& item = entry.GetItemsProgress(0);
        UNIT_ASSERT_VALUES_EQUAL(item.parts_total(), 2);
        UNIT_ASSERT_VALUES_EQUAL(item.parts_completed(), 2);
        UNIT_ASSERT_VALUES_UNEQUAL(item.start_time().seconds(), 0);
        UNIT_ASSERT_VALUES_UNEQUAL(item.end_time().seconds(), 0);
    }

    Y_UNIT_TEST(ShouldRejectOversizedTableChecksumBeforeDownload) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(true);

        NBackup::TMetadata metadata;
        metadata.SetVersion(1);
        metadata.SetTableChecksumEnabled(true);
        auto bucket = ConvertTestData(
            GenerateTestData(Utf8KeyValueScheme(), { { "a", 1 } }, "", metadata.Serialize()));
        const TString checksumKey = TString("/") + NBackup::TableChecksumFileName;
        bucket.emplace(checksumKey, TString(1_KB + 1, 'x'));

        bool checksumRequested = false;
        auto observer = runtime.AddObserver<NWrappers::NExternalStorage::TEvGetObjectRequest>(
            [&](const auto& ev) {
                if (ev->Get()->Request.GetKey() == checksumKey) {
                    checksumRequested = true;
                }
            });

        const ui64 id =
            Run(runtime, env, std::move(bucket), ImportTableRequest(), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(
            ImportIssues(runtime, id, Ydb::StatusIds::CANCELLED),
            checksumKey + ": table checksum file is too large");
        UNIT_ASSERT(!checksumRequested);
    }

    Y_UNIT_TEST_FLAG(ShouldKeepTableChecksumSettingAcrossReboot, EnabledAtStart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(EnabledAtStart);

        NBackup::TMetadata metadata;
        metadata.SetVersion(1);
        metadata.SetTableChecksumEnabled(true);
        auto bucket = ConvertTestData(
            GenerateTestData(Utf8KeyValueScheme(), { { "a", 1 } }, "", metadata.Serialize()));
        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        TS3Mock s3Mock(std::move(bucket), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TBlockEvents<NWrappers::NExternalStorage::TEvGetObjectRequest> schemeRequests(
            runtime, [](const auto& ev) {
                return ev->Get()->Request.GetKey() == "/scheme.pb";
            });
        constexpr ui64 importId = 100;
        TestImport(runtime, importId, "/MyRoot", Sprintf(ImportTableRequest().c_str(), port));
        runtime.WaitFor("schema download blocked before checksum discovery", [&] {
            return !schemeRequests.empty();
        });

        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(!EnabledAtStart);
        schemeRequests.Stop();
        schemeRequests.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, importId);

        if constexpr (EnabledAtStart) {
            UNIT_ASSERT_STRING_CONTAINS(
                ImportIssues(runtime, importId, Ydb::StatusIds::CANCELLED),
                "missing table checksum file");
        } else {
            TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        }
    }

    Y_UNIT_TEST(ShouldRecoverPersistedTableChecksumMismatch) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(true);
        runtime.UpdateCurrentTime(TInstant::Now());

        const auto utf8 = NScheme::TTypeInfo(NScheme::NTypeIds::Utf8);
        NTableDigest::TAccumulator digest(
            { { "key", utf8 }, { "value", utf8 } }, NYql::NDigest::EAlgorithm::Sha256);
        const TStringBuf key = "a1";
        const TStringBuf value = "value1";
        const TVector<TCell> cells{
            TCell(key.data(), key.size()),
            TCell(value.data(), value.size()),
        };
        digest.AddRow(cells);
        const NBackup::TTableChecksum expected{
            .Count = 2,
            .Hash = HexEncode(digest.GetState().GetHashBytes()),
            .Algorithm = "Sha256",
        };

        NBackup::TMetadata metadata;
        metadata.SetVersion(1);
        metadata.SetTableChecksumEnabled(true);
        auto bucket = ConvertTestData(
            GenerateTestData(Utf8KeyValueScheme(), { { "a", 1 } }, "", metadata.Serialize()));
        const TString checksumKey = TString("/") + NBackup::TableChecksumFileName;
        const TString checksumJson = NBackup::SerializeTableChecksumFile(expected);
        bucket.emplace(checksumKey, checksumJson);
        bucket.emplace(
            NBackup::ChecksumKey(checksumKey),
            NBackup::ComputeChecksum(checksumJson) + " " + NBackup::TableChecksumFileName);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        TS3Mock s3Mock(std::move(bucket), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        ui64 restoreTxId = 0;
        TActorId schemeShard;
        ui32 restoreProposals = 0;
        auto observer =
            runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
                const auto& record = ev->Get()->Record;
                if (!record.TransactionSize()) {
                    return;
                }
                const auto& tx = record.GetTransaction(0);
                if (tx.GetInternal() && tx.GetOperationType() == ESchemeOpRestore) {
                    if (!restoreTxId) {
                        restoreTxId = record.GetTxId();
                        schemeShard = ev->Sender;
                    }
                    ++restoreProposals;
                }
            });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> notifications(
            runtime, [&](const auto& ev) {
                return restoreTxId
                    && ev->Get()->Record.GetTxId() == restoreTxId
                    && ev->Recipient == schemeShard;
            });

        const ui64 importId = 100;
        TestImport(runtime, importId, "/MyRoot", Sprintf(ImportTableRequest().c_str(), port));
        runtime.WaitFor("restore completion blocked before reboot", [&] {
            return !notifications.empty();
        });
        env.TestWaitNotification(runtime, restoreTxId);

        auto actual = expected;
        actual.Count = digest.GetState().GetCount();
        const TString mismatch = TStringBuilder()
            << "table checksum mismatch (version " << NBackup::TTableChecksum::Version
            << "): expected " << expected.ToString()
            << "; actual " << actual.ToString();

        const ui64 pathId = DescribePath(runtime, "/MyRoot/Table").GetPathId();
        const auto persisted = LocalMiniKQL(
            runtime, TTestTxConfig::SchemeShard,
            Sprintf(
                R"(
            (
                (let completedRange '(
                    '('PathId (Uint64 '%lu) (Uint64 '%lu))
                    '('TxId (Uint64 '%lu) (Uint64 '%lu))
                    '('DateTimeOfCompletion (Null) (Void))
                ))
                (let shardRange '(
                    '('TxId (Uint64 '%lu) (Uint64 '%lu))
                    '('OwnerShardId (Null) (Void))
                    '('LocalShardId (Null) (Void))
                ))
                (return (AsList
                    (SetResult 'Completed (SelectRange 'CompletedBackups completedRange '('SuccessShardCount 'TotalShardCount) '()))
                    (SetResult 'Shards (SelectRange 'TxShardStatus shardRange '('DataDigest 'Error 'Success) '()))
                ))
            )
        )",
                pathId, pathId, restoreTxId, restoreTxId, restoreTxId, restoreTxId));
        const auto& completed = persisted.GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(completed.ListSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(completed.GetList(0).GetStruct(0).GetOptional().GetUint32(), 1);
        UNIT_ASSERT_VALUES_EQUAL(completed.GetList(0).GetStruct(1).GetOptional().GetUint32(), 1);
        const auto& shards = persisted.GetValue().GetStruct(1).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(shards.ListSize(), 1);
        const auto& shard = shards.GetList(0);
        UNIT_ASSERT_VALUES_EQUAL(
            shard.GetStruct(0).GetOptional().GetBytes(), digest.GetState().Serialize());
        UNIT_ASSERT_VALUES_EQUAL(shard.GetStruct(1).GetOptional().GetText(), "");
        UNIT_ASSERT(shard.GetStruct(2).GetOptional().GetBool());

        notifications.Stop();
        notifications.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, importId);

        const auto issues = ImportIssues(runtime, importId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(issues, "/MyRoot/Table: " + mismatch);
        UNIT_ASSERT(!issues.Contains("shard:"));
        UNIT_ASSERT_VALUES_EQUAL(restoreProposals, 1);
    }

    Y_UNIT_TEST_FLAG(CheckItemProgressWithIndexes, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        // Wait for 3'rd index processing
        TBlockEvents<TEvIndexBuilder::TEvCreateRequest> block2ndIndexBuild(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetSettings().Getindex().Getname() == "by_value_2";
        });

        const auto data = GenerateTestData(R"(
                columns {
                    name: "key"
                    type { optional_type { item { type_id: UTF8 } } }
                }
                columns {
                    name: "value"
                    type { optional_type { item { type_id: UTF8 } } }
                }
                primary_key: "key"
                partition_at_keys {
                    split_points {
                        type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                        value { items { text_value: "b" } }
                    }
                    split_points {
                        type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                        value { items { text_value: "c" } }
                    }
                }
                indexes {
                    name: "by_value_1"
                    index_columns: "value"
                    global_index {
                        settings {
                            partition_at_keys {
                                split_points {
                                    type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                                    value { items { text_value: "b" } }
                                }
                            }
                        }
                    }
                }
                indexes {
                    name: "by_value_2"
                    index_columns: "value"
                    global_index {}
                }
            )",
            {{"a", 1}, {"b", 1}, {"c", 1}}
        );

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));

        runtime.WaitFor("2'nd index build start", [&]{ return block2ndIndexBuild.size() >= 1; });

        const auto desc_blocked = TestGetImport(runtime, txId, "/MyRoot");
        const auto& entry_blocked = desc_blocked.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry_blocked.ItemsProgressSize(), 1);
        // As only 1 item, it is guaranteed for entry to be in the build indexes state
        UNIT_ASSERT_VALUES_EQUAL(entry_blocked.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_BUILD_INDEXES);

        const auto& item_blocked = entry_blocked.GetItemsProgress(0);
        // 3 table parts + 2 indexes each process 3 table parts
        UNIT_ASSERT_VALUES_EQUAL(item_blocked.parts_total(), 9);
        // Table and 1'st index processed
        UNIT_ASSERT_VALUES_EQUAL(item_blocked.parts_completed(), 6);
        UNIT_ASSERT_VALUES_UNEQUAL(item_blocked.start_time().seconds(), 0);
        UNIT_ASSERT_VALUES_EQUAL(item_blocked.end_time().seconds(), 0);

        block2ndIndexBuild.Stop();
        block2ndIndexBuild.Unblock();

        env.TestWaitNotification(runtime, txId);

        const auto desc = TestGetImport(runtime, txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_DONE);
        UNIT_ASSERT_VALUES_EQUAL(entry.ItemsProgressSize(), 1);

        const auto& item = entry.GetItemsProgress(0);
        UNIT_ASSERT_VALUES_EQUAL(item.parts_total(), 9);
        UNIT_ASSERT_VALUES_EQUAL(item.parts_completed(), 9);
        UNIT_ASSERT_VALUES_UNEQUAL(item.start_time().seconds(), 0);
        UNIT_ASSERT_VALUES_UNEQUAL(item.end_time().seconds(), 0);
    }

    Y_UNIT_TEST_FLAG(UidAsIdempotencyKey, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        const auto request = Sprintf(R"(
            OperationParams {
              labels {
                key: "uid"
                value: "foo"
              }
            }
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port);

        // create operation
        TestImport(runtime, ++txId, "/MyRoot", request);
        const ui64 importId = txId;
        // create operation again with same uid
        TestImport(runtime, ++txId, "/MyRoot", request);
        // new operation was not created
        TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        // check previous operation
        TestGetImport(runtime, importId, "/MyRoot");
        env.TestWaitNotification(runtime, importId);
    }

    Y_UNIT_TEST_FLAG(ImportStartTime, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));

        const auto desc = TestGetImport(runtime, txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_PREPARING);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(!entry.HasEndTime());
    }

    Y_UNIT_TEST_FLAG(CompletedImportEndTime, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));

        runtime.AdvanceCurrentTime(TDuration::Seconds(30)); // doing import

        env.TestWaitNotification(runtime, txId);

        const auto desc = TestGetImport(runtime, txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_DONE);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_LT(entry.GetStartTime().seconds(), entry.GetEndTime().seconds());
    }

    Y_UNIT_TEST_FLAG(CancelledImportEndTime, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        auto delayFunc = [](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                return false;
            }

            return ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record
                .GetTransaction(0).GetOperationType() == ESchemeOpRestore;
        };

        THolder<IEventHandle> delayed;
        auto prevObserver = SetDelayObserver(runtime, delayed, delayFunc);

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        const ui64 importId = txId;

        runtime.AdvanceCurrentTime(TDuration::Seconds(30)); // doing import

        WaitForDelayed(runtime, delayed, prevObserver);

        TestCancelImport(runtime, ++txId, "/MyRoot", importId);

        auto desc = TestGetImport(runtime, importId, "/MyRoot");
        auto entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_CANCELLATION);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(!entry.HasEndTime());

        runtime.Send(delayed.Release(), 0, true);
        env.TestWaitNotification(runtime, importId);

        desc = TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_CANCELLED);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_LT(entry.GetStartTime().seconds(), entry.GetEndTime().seconds());
    }

    // Based on CompletedImportEndTime
    Y_UNIT_TEST_FLAG(AuditCompletedImport, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        std::vector<std::string> auditLines;
        runtime.AuditLogBackends = std::move(CreateTestAuditLogBackends(auditLines));

        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        runtime.UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        const auto request = Sprintf(R"(
            OperationParams {
              labels {
                key: "uid"
                value: "foo"
              }
            }
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port);
        TestImport(runtime, ++txId, "/MyRoot", request, /*userSID*/ "user@builtin", /*peerName*/ "127.0.0.1:9876");

        // Check audit record for import start
        {
            auto line = FindAuditLine(auditLines, "operation=IMPORT START");
            UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=IMPORT START");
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

        runtime.AdvanceCurrentTime(TDuration::Seconds(30)); // doing import

        env.TestWaitNotification(runtime, txId);

        // Check audit record for import end
        //
        {
            auto line = FindAuditLine(auditLines, "operation=IMPORT END");
            UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=IMPORT END");
            UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", txId));
            UNIT_ASSERT_STRING_CONTAINS(line, "uid=foo");
            UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=127.0.0.1");
            UNIT_ASSERT_STRING_CONTAINS(line, "subject=user@builtin");
            UNIT_ASSERT_STRING_CONTAINS(line, "database=/MyRoot");
            UNIT_ASSERT_STRING_CONTAINS(line, "status=SUCCESS");
            UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=SUCCESS");
            UNIT_ASSERT(!line.contains("reason"));
            UNIT_ASSERT_STRING_CONTAINS(line, "start_time=");
            UNIT_ASSERT_STRING_CONTAINS(line, "end_time=");
        }

        const auto desc = TestGetImport(runtime, txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_DONE);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_LT(entry.GetStartTime().seconds(), entry.GetEndTime().seconds());
    }

    // Based on CancelledImportEndTime
    Y_UNIT_TEST_FLAG(AuditCancelledImport, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        std::vector<std::string> auditLines;
        runtime.AuditLogBackends = std::move(CreateTestAuditLogBackends(auditLines));

        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);

        runtime.UpdateCurrentTime(TInstant::Now());
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        auto delayFunc = [](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                return false;
            }

            return ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record
                .GetTransaction(0).GetOperationType() == ESchemeOpRestore;
        };

        THolder<IEventHandle> delayed;
        auto prevObserver = SetDelayObserver(runtime, delayed, delayFunc);

        const auto request = Sprintf(R"(
            OperationParams {
              labels {
                key: "uid"
                value: "foo"
              }
            }
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port);
        TestImport(runtime, ++txId, "/MyRoot", request, /*userSID*/ "user@builtin", /*peerName*/ "127.0.0.1:9876");
        const ui64 importId = txId;

        // Check audit record for import start
        {
            auto line = FindAuditLine(auditLines, "operation=IMPORT START");
            UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=IMPORT START");
            UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", importId));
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

        runtime.AdvanceCurrentTime(TDuration::Seconds(30)); // doing import

        WaitForDelayed(runtime, delayed, prevObserver);

        TestCancelImport(runtime, ++txId, "/MyRoot", importId);

        auto desc = TestGetImport(runtime, importId, "/MyRoot");
        auto entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_CANCELLATION);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(!entry.HasEndTime());

        runtime.Send(delayed.Release(), 0, true);
        env.TestWaitNotification(runtime, importId);

        desc = TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_CANCELLED);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_LT(entry.GetStartTime().seconds(), entry.GetEndTime().seconds());

        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetIssues(0).message(), "Cancelled manually");
        UNIT_ASSERT_VALUES_EQUAL(entry.GetIssues(0).severity(), ui32(NYql::TSeverityIds::S_ERROR));
        const auto list = TestListImports(runtime, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(list.EntriesSize(), 1);
        const auto& listed = list.GetEntries(0);
        UNIT_ASSERT_VALUES_EQUAL(listed.GetId(), importId);
        UNIT_ASSERT_VALUES_EQUAL(listed.GetStatus(), Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(listed.IssuesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(listed.GetIssues(0).message(), "Cancelled manually");

        runtime.WaitFor("import end audit record", [&] {
            return AnyOf(auditLines, [](const auto& line) { return line.find("operation=IMPORT END") != std::string::npos; });
        }, TDuration::Seconds(10));

        // Check audit record for import end
        //
        {
            auto line = FindAuditLine(auditLines, "operation=IMPORT END");
            UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=IMPORT END");
            UNIT_ASSERT_STRING_CONTAINS(line, Sprintf("id=%lu", importId));
            UNIT_ASSERT_STRING_CONTAINS(line, "uid=foo");
            UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=127.0.0.1");
            UNIT_ASSERT_STRING_CONTAINS(line, "subject=user@builtin");
            UNIT_ASSERT_STRING_CONTAINS(line, "database=/MyRoot");
            UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR");
            UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=CANCELLED");
            UNIT_ASSERT_STRING_CONTAINS(line, "reason=Cancelled");
            UNIT_ASSERT_STRING_CONTAINS(line, "start_time=");
            UNIT_ASSERT_STRING_CONTAINS(line, "end_time=");
        }
    }

    Y_UNIT_TEST_FLAG(UserSID, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        const TString request = Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port);
        const TString userSID = "user@builtin";
        TestImport(runtime, ++txId, "/MyRoot", request, userSID);

        const auto desc = TestGetImport(runtime, txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_PREPARING);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetUserSID(), userSID);
    }

    Y_UNIT_TEST_FLAGS(TablePermissions, EnableDataShardDirectPartImport, InterruptInheritance) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        const auto permissions = Sprintf(R"(
            actions {
              change_owner: "eve"
            }
            actions {
              grant {
                subject: "alice"
                permission_names: "ydb.generic.read"
              }
            }
            actions {
              grant {
                subject: "alice"
                permission_names: "ydb.generic.write"
              }
            }
            actions {
              grant {
                subject: "bob"
                permission_names: "ydb.generic.read"
              }
            }
            %s
        )", InterruptInheritance ? "interrupt_inheritance: true" : "");

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}}, permissions);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist,
            NLs::HasOwner("eve"),
            NLs::HasRight("+R:alice"),
            NLs::HasRight("+W:alice"),
            NLs::HasRight("+R:bob")
        });

        const auto describeResult = DescribePath(runtime, "/MyRoot/Table");
        const NACLib::TACL acl(describeResult.GetPathDescription().GetSelf().GetACL());
        UNIT_ASSERT_VALUES_EQUAL(acl.GetInterruptInheritance(), InterruptInheritance);
    }

    Y_UNIT_TEST_FLAG(UnexpectedPermission, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        const auto permissions = R"(
            actions {
              change_owner: "eve"
            }
            actions {
              grant {
                subject: "alice"
                permission_names: "ydb.unexpected.permission"
              }
            }
        )";

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}}, permissions);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);

        auto desc = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        auto entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_CANCELLED);
    }

    Y_UNIT_TEST_FLAG(CorruptedPermissions, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        const auto permissions = R"(
            corrupted
        )";

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}}, permissions);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);

        auto desc = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        auto entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Import::ImportProgress::PROGRESS_CANCELLED);
    }

    Y_UNIT_TEST_FLAG(NoACLOption, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        const auto permissions = R"(
            actions {
              change_owner: "eve"
            }
            actions {
              grant {
                subject: "alice"
                permission_names: "ydb.generic.read"
              }
            }
            actions {
              grant {
                subject: "alice"
                permission_names: "ydb.generic.write"
              }
            }
            actions {
              grant {
                subject: "bob"
                permission_names: "ydb.generic.read"
              }
            }
        )";

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {{"a", 1}}, permissions);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        const TString userSID = "user@builtin";
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
              no_acl: true
            }
        )", port), userSID);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist,
            NLs::HasOwner(userSID),
            NLs::HasNoRight("+R:alice"),
            NLs::HasNoRight("+W:alice"),
            NLs::HasNoRight("+R:bob")
        });
    }

    Y_UNIT_TEST_FLAG(ShouldBlockMerge, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            partitioning_settings {
              min_partitions_count: 1
            }
            partition_at_keys {
              split_points {
                type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                value { items { text_value: "b" } }
              }
              split_points {
                type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                value { items { text_value: "c" } }
              }
            }
        )", {{"a", 1}, {"b", 1}, {"c", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        // Add delay after creating table
        ui64 createTableTxId;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvModifySchemeTransaction) {
                const auto* msg = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>();
                if (msg->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexedTable) {
                    createTableTxId = msg->Record.GetTxId();
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> delay(runtime, [&](auto& ev) {
            return ev->Get()->Record.GetTxId() == createTableTxId;
        });

        // Start importing table
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        const ui64 importId = txId;

        // Wait for delay after creating table
        runtime.WaitFor("delay after creating table", [&]{ return delay.size() >= 1; });

        // Merge tablets during the delay should be blocked
        const TVector<TExpectedResult> expectedError = {{ NKikimrScheme::StatusInvalidParameter }};
        TestSplitTable(runtime, ++txId, "/MyRoot/Table", Sprintf(R"(
            SourceTabletId: %lu
            SourceTabletId: %lu
        )", TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 1), expectedError);

        // Finish the delay and continue importing
        delay.Unblock();
        env.TestWaitNotification(runtime, importId);

        // Check import
        TestGetImport(runtime, importId, "/MyRoot");

        // Merge tablets after import
        TestSplitTable(runtime, ++txId, "/MyRoot/Table", Sprintf(R"(
            SourceTabletId: %lu
            SourceTabletId: %lu
        )", TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 1));
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST_FLAG(ShouldBlockSplit, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            partitioning_settings {
              min_partitions_count: 1
            }
            partition_at_keys {
              split_points {
                type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                value { items { text_value: "c" } }
              }
            }
        )", {{"a", 1}, {"c", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        // Add delay after creating table
        ui64 createTableTxId;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvModifySchemeTransaction) {
                const auto* msg = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>();
                if (msg->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexedTable) {
                    createTableTxId = msg->Record.GetTxId();
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> delay(runtime, [&](auto& ev) {
            return ev->Get()->Record.GetTxId() == createTableTxId;
        });

        // Start importing table
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        const ui64 importId = txId;

        // Wait for delay after creating table
        runtime.WaitFor("delay after creating table", [&]{ return delay.size() >= 1; });

        // Split tablet during the delay should be blocked
        const TVector<TExpectedResult> expectedError = {{ NKikimrScheme::StatusInvalidParameter }};
        TestSplitTable(runtime, ++txId, "/MyRoot/Table", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary {
                KeyPrefix {
                    Tuple { Optional { Text: "b" } }
                }
            }
        )", TTestTxConfig::FakeHiveTablets), expectedError);

        // Finish the delay and continue importing
        delay.Unblock();
        env.TestWaitNotification(runtime, importId);

        // Check import
        TestGetImport(runtime, importId, "/MyRoot");

        // Split table after import
        TestSplitTable(runtime, ++txId, "/MyRoot/Table", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary {
                KeyPrefix {
                    Tuple { Optional { Text: "b" } }
                }
            }
        )", TTestTxConfig::FakeHiveTablets));
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST_FLAG(ShouldImportMultiPartitionTable, EnableDataShardDirectPartImport) {
        // Check that shard iteration order is correct.
        // With 3 partitions the iteration order could differ from partition order,
        // routing file-0 data ("a..." rows) to the shard covering "c..."
        // and producing "key is out of range" failures.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            partitioning_settings { min_partitions_count: 1 }
            partition_at_keys {
              split_points {
                type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                value { items { text_value: "b" } }
              }
              split_points {
                type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                value { items { text_value: "c" } }
              }
            }
        )", {{"a", 1}, {"b", 1}, {"c", 1}});

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);

        TestGetImport(runtime, txId, "/MyRoot");
    }

    Y_UNIT_TEST_FLAG(ViewImportWithOptionalSqlBackup, EnableSqlBackup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().RunFakeConfigDispatcher(true).SetupKqpProxy(true));
        UNIT_ASSERT(runtime.GetAppData().SqlBackupProvider);
        if (!EnableSqlBackup) {
            runtime.GetAppData().SqlBackupProvider = nullptr;
        }

        THashMap<TString, TTestDataWithScheme> bucketContent;
        bucketContent.emplace("/view", GenerateTestData({
            EPathTypeView,
            R"(
                -- backup root: "/MyRoot"
                CREATE VIEW IF NOT EXISTS `view` WITH security_invoker = TRUE AS SELECT 1;
            )"
        }));

        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        const ui64 importId = 100;
        TestImport(runtime, importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items { source_prefix: "view" destination_path: "/MyRoot/view" }
            }
        )", port));
        env.TestWaitNotification(runtime, importId);

        const auto result = TestGetImport(runtime, importId, "/MyRoot",
            EnableSqlBackup ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::CANCELLED);
        if (EnableSqlBackup) {
            TestDescribeResult(DescribePath(runtime, "/MyRoot/view"), {NLs::Finished, NLs::IsView});
        } else {
            UNIT_ASSERT_STRING_CONTAINS(result.GetResponse().GetEntry().DebugString(),
                "SQL object import/export is not supported");
        }
    }

    Y_UNIT_TEST_FLAG(ShouldImportInvalidView, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        THashMap<TString, TTestDataWithScheme> bucketContent(2);
        bucketContent.emplace("/table", GenerateTestData(R"(
            columns {
                name: "key"
                type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )"));
        bucketContent.emplace("/view", GenerateTestData(
            {
                EPathTypeView,
                R"(
                    -- backup root: "/MyRoot"
                    CREATE VIEW IF NOT EXISTS `view` WITH security_invoker = TRUE AS SELECT missing FROM `table`;
                )"
            }
        ));

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "table"
                destination_path: "/MyRoot/table"
              }
              items {
                source_prefix: "view"
                destination_path: "/MyRoot/view"
              }
            }
        )", port));

        env.TestWaitNotification(runtime, importId);
        TestGetImport(runtime, importId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/view"), {
            NLs::Finished,
            NLs::IsView
        });
    }

    Y_UNIT_TEST_FLAG(ShouldNotRetryViewCreation, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        THashMap<TString, TTestDataWithScheme> bucketContent(2);
        bucketContent.emplace("/table", GenerateTestData(R"(
            columns {
                name: "key"
                type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
                name: "value"
                type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )"));
        bucketContent.emplace("/view", GenerateTestData(
            {
                EPathTypeView,
                R"(
                    -- backup root: "/MyRoot"
                    CREATE VIEW IF NOT EXISTS `view` WITH security_invoker = TRUE AS SELECT * FROM `table`;
                )"
            }
        ));

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        ui64 tableCreationTxId = 0;
        ui64 viewCreationTxId = 0;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> tableCreationBlocker(runtime, [&](auto& ev) {
            const auto& record = ev->Get()->Record;
            switch (record.GetTransaction(0).GetOperationType()) {
            case ESchemeOpCreateIndexedTable:
                tableCreationTxId = record.GetTxId();
                return true;
            case ESchemeOpCreateView:
                viewCreationTxId = record.GetTxId();
                return false;
            default:
                return false;
            }
        });

        TWaitForFirstEvent<TEvSchemeShard::TEvModifySchemeTransactionResult> viewCreationAccepter(runtime, [&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (!viewCreationTxId || viewCreationTxId != record.GetTxId()) {
                return false;
            }

            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrScheme::StatusAccepted);
            return true;
        });

        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "table"
                destination_path: "/MyRoot/table"
              }
              items {
                source_prefix: "view"
                destination_path: "/MyRoot/view"
              }
            }
        )", port));

        runtime.WaitFor("table creation attempt", [&]{ return !tableCreationBlocker.empty(); });
        viewCreationAccepter.Wait();
        env.TestWaitNotification(runtime, viewCreationTxId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/view"), {
            NLs::Finished,
            NLs::IsView,
        });

        tableCreationBlocker.Unblock().Stop();
        env.TestWaitNotification(runtime, tableCreationTxId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/table"), {
            NLs::Finished,
            NLs::IsTable,
        });

        env.TestWaitNotification(runtime, importId);
        TestGetImport(runtime, importId, "/MyRoot");
    }

    Y_UNIT_TEST(ShouldImportMultipleViews) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true);
        TTestEnv env(runtime, options);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        constexpr int ViewLayers = 10;
        THashMap<TString, TTestDataWithScheme> bucketContent(ViewLayers);
        for (int i = 0; i < ViewLayers; ++i) {
            bucketContent.emplace(std::format("/view{}", i), GenerateTestData(
                {
                    EPathTypeView,
                    std::format(R"(
                            -- backup root: "/MyRoot"
                            CREATE VIEW IF NOT EXISTS `view` WITH security_invoker = TRUE AS {};
                        )", i == 0
                            ? "SELECT 1"
                            : std::format("SELECT * FROM `view{}`", i - 1)
                    )
                }
            ));
        }

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        auto importSettings = TStringBuilder() << std::format(R"(
                ImportFromS3Settings {{
                    endpoint: "localhost:{}"
                    scheme: HTTP
            )", port
        );
        for (int i = ViewLayers - 1; i >= 0; --i) {
            importSettings << std::format(R"(
                    items {{
                        source_prefix: "view{}"
                        destination_path: "/MyRoot/view{}"
                    }}
                )", i, i
            );
        }
        importSettings << '}';

        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", importSettings);

        env.TestWaitNotification(runtime, importId);
        TestGetImport(runtime, importId, "/MyRoot");

        for (int i = 0; i < ViewLayers; ++i) {
            TestDescribeResult(DescribePath(runtime, std::format("/MyRoot/view{}", i)), {
                NLs::Finished,
                NLs::IsView
            });
        }
    }

    struct TGeneratedChangefeed {
        std::pair<TString, TTestDataWithScheme> Changefeed;
        std::function<void(TTestBasicRuntime&)> Checker;
    };

    using SchemeFunction = std::function<std::function<void(TTestBasicRuntime&)>(THashMap<TString, TTestDataWithScheme>&, const TString&, const TString&)>;

    struct TTableWithChangefeeds {
        TString TableName;
        TString PkType;
        ui64 ChangefeedCount;
        SchemeFunction AddedScheme;
        int MaxPartitions;
    };

    TGeneratedChangefeed GenChangefeed(ui64 num = 1, bool isPartitioningAvailable = true, const TString& tableName = "Table", int maxPartitions = 3) {
        const TString changefeedName = TStringBuilder() << "updates_feed" << num;
        const TString changefeedPath = TStringBuilder() << "/" << tableName << "/" << changefeedName;

        const auto changefeedDesc = Sprintf(R"(
            name: "%s"
            mode: MODE_UPDATES
            format: FORMAT_JSON
            state: STATE_ENABLED
        )", changefeedName.c_str());

        const auto topicDesc = Sprintf(R"(
            partitioning_settings {
                min_active_partitions: 2
                max_active_partitions: %d
                auto_partitioning_settings {
                    strategy: AUTO_PARTITIONING_STRATEGY_SCALE_UP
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
            attributes {
                key: "_max_partition_message_groups_seqno_stored"
                value: "6000000"
            }
            attributes {
                key: "_allow_unauthenticated_read"
                value: "true"
            }
            attributes {
                key: "_allow_unauthenticated_write"
                value: "true"
            }
            attributes {
                key: "_message_group_seqno_retention_period_ms"
                value: "1382400000"
            }
            consumers {
                name: "my_consumer"
                read_from {
                }
                attributes {
                    key: "_service_type"
                    value: "data-streams"
                }
            }
        )", maxPartitions);

        NAttr::TAttributes attr;
        attr.emplace(NAttr::EKeys::TOPIC_DESCRIPTION, topicDesc);
        return {
            {changefeedPath, GenerateTestData({EPathTypeCdcStream, changefeedDesc, std::move(attr)})},
            [changefeedPath = TString(changefeedPath), isPartitioningAvailable, maxPartitions](TTestBasicRuntime& runtime) {
                TestDescribeResult(DescribePath(runtime, "/MyRoot" + changefeedPath, false, false, true), {
                    NLs::PathExist,
                });
                TestDescribeResult(DescribePath(runtime, "/MyRoot" + changefeedPath + "/streamImpl", false, false, true), {
                    NLs::ConsumerExist("my_consumer"),
                    NLs::MinTopicPartitionsCountEqual(isPartitioningAvailable ? 2 : 1),
                    NLs::MaxTopicPartitionsCountEqual(maxPartitions),
                });
            }
        };
    }

    TVector<std::function<void(TTestBasicRuntime&)>> GenChangefeeds(
        THashMap<TString, TTestDataWithScheme>& bucketContent,
        const TTableWithChangefeeds& table,
        const TString& extraTopicFields)
    {
        TVector<std::function<void(TTestBasicRuntime&)>> checkers;
        checkers.reserve(table.ChangefeedCount);
        bool isPartitioningAvailable = table.PkType == "UINT32" || table.PkType == "UINT64";
        for (ui64 i = 1; i <= table.ChangefeedCount; ++i) {
            auto genChangefeed = GenChangefeed(i, isPartitioningAvailable, table.TableName, table.MaxPartitions);
            auto& topic = genChangefeed.Changefeed.second.Changefeed.Topic;
            topic = TStringBuilder() << topic.Data << extraTopicFields;
            bucketContent.emplace(genChangefeed.Changefeed);
            checkers.push_back(genChangefeed.Checker);
        }
        return checkers;
    }

    std::function<void(TTestBasicRuntime&)> AddedSchemeCommon(
        THashMap<TString, TTestDataWithScheme>& bucketContent,
        const TString& permissions,
        const TString& pkType,
        const TString& tableName = "Table")
    {
        const auto data = GenerateTestData(Sprintf(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: %s } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", pkType.c_str()), {{pkType == "UTF8" ? "a" : "", 1}}, permissions);

        bucketContent.emplace("/" + tableName, data);
        return [&tableName](TTestBasicRuntime& runtime) {
            TestDescribeResult(DescribePath(runtime, "/MyRoot/" + tableName), {
                NLs::PathExist
            });
        };
    }

    std::function<void(TTestBasicRuntime&)> AddedScheme(
        THashMap<TString, TTestDataWithScheme>& bucketContent,
        const TString& pkType,
        const TString& tableName = "Table")
    {
        return AddedSchemeCommon(bucketContent, "", pkType, tableName);
    }

    std::function<void(TTestBasicRuntime&)> AddedSchemeWithPermissions(
        THashMap<TString, TTestDataWithScheme>& bucketContent,
        const TString& pkType,
        const TString& tableName = "Table")
    {
        const auto permissions = R"(
            actions {
              change_owner: "eve"
            }
            actions {
              grant {
                subject: "alice"
                permission_names: "ydb.generic.read"
              }
            }
            actions {
              grant {
                subject: "alice"
                permission_names: "ydb.generic.write"
              }
            }
            actions {
              grant {
                subject: "bob"
                permission_names: "ydb.generic.read"
              }
            }
        )";
        return AddedSchemeCommon(bucketContent, permissions, pkType, tableName);
    }

    void TestImportChangefeeds(const TVector<TTableWithChangefeeds>& tables, bool enableDataShardDirectPartImport,
            const TString& extraTopicFields = "", Ydb::StatusIds::StatusCode expectedStatus = Ydb::StatusIds::SUCCESS,
            bool replica = false) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableChangefeedsImport(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        THashMap<TString, TTestDataWithScheme> bucketContent;
        TVector<std::function<void(TTestBasicRuntime&)>> allCheckers;

        for (const auto& table : tables) {
            auto checkerTable = table.AddedScheme(bucketContent, table.PkType, table.TableName);
            allCheckers.push_back(checkerTable);

            if (table.ChangefeedCount > 0) {
                auto checkersChangefeeds = GenChangefeeds(bucketContent, table, extraTopicFields);
                allCheckers.insert(allCheckers.end(), checkersChangefeeds.begin(), checkersChangefeeds.end());
            }
        }

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        for (const auto& table : tables) {
            if (replica) {
                CreateReplicaPlaceholder(runtime, env, ++txId, table.TableName);
            }
            TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
                ImportFromS3Settings {
                  endpoint: "localhost:%d"
                  scheme: HTTP
                  items {
                    source_prefix: "%s"
                    destination_path: "/MyRoot/%s"
                  }
                }
            )", port, table.TableName.c_str(), table.TableName.c_str()));
            env.TestWaitNotification(runtime, txId);
            TestGetImport(runtime, txId, "/MyRoot", expectedStatus);
            if (replica) {
                CheckImportedReplica(runtime, "/MyRoot/" + table.TableName);
            }
        }

        if (expectedStatus == Ydb::StatusIds::SUCCESS) {
            for (const auto& checker : allCheckers) {
                checker(runtime);
            }
        }
    }

    void TestImportChangefeeds(bool enableDataShardDirectPartImport, ui64 countChangefeed = 1, SchemeFunction addedScheme = AddedScheme, const TString& pkType = "UTF8", int maxPartitions = 3) {
        TestImportChangefeeds({{"Table", pkType, countChangefeed, addedScheme, maxPartitions}}, enableDataShardDirectPartImport);
    }

    Y_UNIT_TEST(ImportLegacyContinuousBackupChangefeed) {
        const auto addLegacyArchive = [](auto& bucket, const TString& pkType, const TString& table) {
            AddedScheme(bucket, pkType, table);
            // Keep a user feed whose name has the same suffix as the backup stream.
            for (const auto& [name, format] : {std::pair{"20261201173517Z_continuousBackupImpl", ""},
                                               std::pair{"app_continuousBackupImpl", "format: FORMAT_JSON"}}) {
                NAttr::TAttributes attrs;
                attrs.emplace(NAttr::EKeys::TOPIC_DESCRIPTION, "retention_period { seconds: 86400 }");
                const auto description = Sprintf(R"(name: "%s" mode: MODE_UPDATES state: STATE_ENABLED %s)", name, format);
                bucket.emplace("/" + table + "/" + name, GenerateTestData({EPathTypeCdcStream, description, std::move(attrs)}));
            }
            return [table](TTestBasicRuntime& runtime) {
                const auto result = DescribePath(runtime, "/MyRoot/" + table);
                const auto& streams = result.GetPathDescription().GetTable().GetCdcStreams();
                UNIT_ASSERT_VALUES_EQUAL(streams.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(streams.Get(0).GetName(), "app_continuousBackupImpl");
            };
        };
        TestImportChangefeeds(false, 0, addLegacyArchive, "UINT32");
    }

    Y_UNIT_TEST_FLAG(ReplicaImportChangefeeds, EnableDataShardDirectPartImport) {
        TestImportChangefeeds({{"Table", "UTF8", 1, AddedScheme, 3}},
            EnableDataShardDirectPartImport, "", Ydb::StatusIds::SUCCESS, true);
    }

    Y_UNIT_TEST_FLAG(Changefeed, EnableDataShardDirectPartImport) {
        TestImportChangefeeds(EnableDataShardDirectPartImport, 1, AddedScheme);
    }

    // Explicit specification of the number of partitions when creating CDC
    // is possible only if the first component of the primary key
    // of the source table is Uint32 or Uint64
    Y_UNIT_TEST_FLAG(ChangefeedWithPartitioning, EnableDataShardDirectPartImport) {
        TestImportChangefeeds(EnableDataShardDirectPartImport, 1, AddedScheme, "UINT32");
    }

    Y_UNIT_TEST_FLAG(ChangefeedTopicWithUnknownFields, EnableDataShardDirectPartImport) {
        TestImportChangefeeds({{"Table", "UTF8", 1, AddedScheme, 3}}, EnableDataShardDirectPartImport, R"(
            future_write_limit: 1048576
            future_settings {
                enabled: true
            }
            consumers {
                name: "future_consumer"
                future_consumer_setting: true
            }
            999: 100
        )");
    }

    Y_UNIT_TEST(ChangefeedWithInvalidPartitionBoundary) {
        const auto addArchive = [](auto& bucket, const TString& pkType, const TString& table) {
            auto feed = GenChangefeed();
            feed.Changefeed.second.Changefeed.Topic = R"(
                partitioning_settings { min_active_partitions: 2 }
                partitions { partition_id: 0 active: true key_range { to_bound: "invalid" } }
                partitions { partition_id: 1 active: true key_range { from_bound: "invalid" } }
                retention_period { seconds: 86400 }
            )";
            bucket.emplace(feed.Changefeed);
            return AddedScheme(bucket, pkType, table);
        };
        TestImportChangefeeds({{"Table", "UTF8", 0, addArchive, 3}}, false, "", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(ChangefeedTopicWithInvalidKnownField, EnableDataShardDirectPartImport) {
        TestImportChangefeeds({{"Table", "UTF8", 1, AddedScheme, 3}}, EnableDataShardDirectPartImport, R"(
            partition_write_speed_messages_per_second: "invalid"
        )", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(ChangefeedsWithPartitioning, EnableDataShardDirectPartImport) {
        TestImportChangefeeds(EnableDataShardDirectPartImport, 3, AddedScheme, "UINT64");
    }

    Y_UNIT_TEST_FLAG(Changefeeds, EnableDataShardDirectPartImport) {
        TestImportChangefeeds(EnableDataShardDirectPartImport, 3, AddedScheme);
    }

    Y_UNIT_TEST_FLAG(ChangefeedWithTablePermissions, EnableDataShardDirectPartImport) {
        TestImportChangefeeds(EnableDataShardDirectPartImport, 1, AddedSchemeWithPermissions);
    }

    Y_UNIT_TEST_FLAG(ChangefeedsWithTablePermissions, EnableDataShardDirectPartImport) {
        TestImportChangefeeds(EnableDataShardDirectPartImport, 3, AddedSchemeWithPermissions);
    }

    // Test for tables with similar prefixes
    Y_UNIT_TEST_FLAG(ChangefeedTablePrefixConflict, EnableDataShardDirectPartImport) {
        TestImportChangefeeds({
            {"table", "UTF8", 0, AddedScheme, 3},         // table without changefeed
            {"table_prefix", "UTF8", 1, AddedScheme, 3}   // table_prefix with changefeed
        }, EnableDataShardDirectPartImport);
    }

    // Test that identical changefeeds are correctly applied to their respective tables with common prefix
    Y_UNIT_TEST_FLAG(ChangefeedTablePrefixConflictDiffTableDesc, EnableDataShardDirectPartImport) {
        TestImportChangefeeds({
            {"table", "UINT32", 1, AddedScheme, 3},       // partitioning available (table property)
            {"table_prefix", "UTF8", 1, AddedScheme, 3}   // partitioning unavailable (table property)
        }, EnableDataShardDirectPartImport);
    }

    // Test that changefeeds with different properties are created under their respective tables
    Y_UNIT_TEST_FLAG(ChangefeedTablePrefixConflictDiffChangefeedDesc, EnableDataShardDirectPartImport) {
        TestImportChangefeeds({
            {"table", "UINT32", 1, AddedScheme, 3},       // max partitions 3 (changefeed property)
            {"table_prefix", "UTF8", 1, AddedScheme, 4}   // max partitions 4 (changefeed property)
        }, EnableDataShardDirectPartImport);
    }

    void TestCreateCdcStreams(TTestEnv& env, TTestActorRuntime& runtime, ui64& txId, const TString& dbName, ui64 count, bool isShouldSuccess) {
        for (ui64 i = 1; i <= count; ++i) {
            TestCreateCdcStream(runtime, ++txId, dbName, Sprintf(R"(
                TableName: "Original"
                StreamDescription {
                  Name: "Stream_%d"
                  Mode: ECdcStreamModeKeysOnly
                  Format: %s
                }
            )", i, isShouldSuccess ? "ECdcStreamFormatJson" : "ECdcStreamFormatProto"));
            env.TestWaitNotification(runtime, txId);
        }
    }

    void ChangefeedsExportRestore(bool isShouldSuccess, bool enableDataShardDirectPartImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        runtime.GetAppData().FeatureFlags.SetEnableChangefeedsExport(true);
        runtime.GetAppData().FeatureFlags.SetEnableChangefeedsImport(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "double_value" Type: "Double" }
            Columns { Name: "float_value" Type: "Float" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStreams(env, runtime, txId, "/MyRoot", 3, isShouldSuccess);

        TestCreateContinuousBackup(runtime, ++txId, "/MyRoot", R"(
            TableName: "Original"
            ContinuousBackupDescription { StreamName: "20261201173517Z_continuousBackupImpl" }
        )");
        env.TestWaitNotification(runtime, txId);

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        const auto& archive = s3Mock.GetData();
        UNIT_ASSERT(!archive.at("/metadata.json").Contains("20261201173517Z_continuousBackupImpl"));
        UNIT_ASSERT(!archive.contains("/20261201173517Z_continuousBackupImpl/changefeed_description.pb"));
        UNIT_ASSERT(archive.contains("/Stream_1/changefeed_description.pb"));

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot", isShouldSuccess ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(ChangefeedsExportRestore, EnableDataShardDirectPartImport) {
        ChangefeedsExportRestore(true, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ChangefeedsExportRestoreUnhappyPropose, EnableDataShardDirectPartImport) {
        ChangefeedsExportRestore(false, EnableDataShardDirectPartImport);
    }

    // Async replication manages its own changefeed and consumer on the source
    // table. Replication keeps reading the source feed, so a restored copy of
    // that feed is never consumed; its important consumer would retain every
    // write to the destination forever once the table takes writes. The
    // existing __async_replication marker excludes both old and new feeds.
    static constexpr TStringBuf AsyncReplicationChangefeedName = "replication_feed";
    static constexpr TStringBuf AsyncReplicationAttrValue = R"({"id":"1","path":"/MyRoot/Replication"})";

    using TAttrs = TVector<std::pair<TString, TString>>;

    TAttrs ReplicationFeedWithOmitBackupAttrs() {
        return {
            {"__async_replication", TString(AsyncReplicationAttrValue)},
            {"__omit_backup", "true"},
        };
    }

    // Older feeds, including new feeds created via the compatibility fallback.
    TAttrs LegacyReplicationFeedAttrs() {
        return {{"__async_replication", TString(AsyncReplicationAttrValue)}};
    }

    TAttrs OmitBackupAttrs() {
        return {{"__omit_backup", "true"}};
    }

    TAttrs KeyRangeReplicationFeedAttrs() {
        return {{"__async_replication", R"({"id":"1","path":"/MyRoot/Replication","supports_key_range_autopartitioning":true})"}};
    }

    TString ChangefeedAttrsProto(const TAttrs& attrs) {
        TStringBuilder out;
        for (const auto& [key, value] : attrs) {
            out << "attributes { key: \"" << key << "\" value: \"" << EscapeC(value) << "\" }\n";
        }
        return out;
    }

    TString CdcStreamAttrsProto(const TAttrs& attrs) {
        TStringBuilder out;
        for (const auto& [key, value] : attrs) {
            out << "UserAttributes { Key: \"" << key << "\" Value: \"" << EscapeC(value) << "\" }\n";
        }
        return out;
    }

    std::pair<TString, TTestDataWithScheme> GenAsyncReplicationChangefeed(const TAttrs& attrs,
            const TString& tableName = "Table", ui32 retentionSeconds = 1) {
        const TString changefeedPath = TStringBuilder() << "/" << tableName << "/" << AsyncReplicationChangefeedName;

        const auto changefeedDesc = Sprintf(R"(
            name: "%s"
            mode: MODE_UPDATES
            format: FORMAT_JSON
            state: STATE_ENABLED
            %s
        )", AsyncReplicationChangefeedName.data(), ChangefeedAttrsProto(attrs).c_str());

        const auto topicDesc = Sprintf(R"(
            partitioning_settings {
                min_active_partitions: 1
                max_active_partitions: 1
            }
            partitions {
                active: true
            }
            retention_period {
                seconds: %u
            }
            consumers {
                name: "replicationConsumer"
                important: true
                read_from {
                }
            }
        )", retentionSeconds);

        NAttr::TAttributes attr;
        attr.emplace(NAttr::EKeys::TOPIC_DESCRIPTION, topicDesc);
        return {changefeedPath, GenerateTestData({EPathTypeCdcStream, changefeedDesc, std::move(attr)})};
    }

    // Every changefeed under the table must be an application changefeed, and
    // none of their topics may carry a replication consumer or an important
    // consumer that nobody reads.
    void CheckOnlyApplicationChangefeeds(TTestBasicRuntime& runtime, const TString& tablePath,
            const TVector<TString>& expectedChangefeeds) {
        const auto desc = DescribePath(runtime, tablePath);
        TVector<TString> actual;
        for (const auto& stream : desc.GetPathDescription().GetTable().GetCdcStreams()) {
            actual.push_back(stream.GetName());
        }
        auto expected = expectedChangefeeds;
        Sort(actual);
        Sort(expected);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", actual), JoinSeq(",", expected));

        for (const auto& name : expected) {
            TestDescribeResult(DescribePath(runtime, tablePath + "/" + name, false, false, true), {
                NLs::PathExist,
                NLs::UserAttrsEqual({}),
            });
            TestDescribeResult(DescribePath(runtime, tablePath + "/" + name + "/streamImpl", false, false, true), {
                [](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    for (const auto& consumer : record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig().GetConsumers()) {
                        UNIT_ASSERT_VALUES_UNEQUAL_C(consumer.GetName(), "replicationConsumer", record.DebugString());
                        UNIT_ASSERT_C(!consumer.GetImportant(), record.DebugString());
                    }
                },
            });
        }
    }

    void ImportSkipsChangefeed(const TAttrs& attrs, bool enableDataShardDirectPartImport, bool replica) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
        runtime.GetAppData().FeatureFlags.SetEnableChangefeedsImport(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        THashMap<TString, TTestDataWithScheme> bucketContent;
        AddedScheme(bucketContent, "UINT32", "Table");
        bucketContent.emplace(GenChangefeed(1, true, "Table", 3).Changefeed);
        bucketContent.emplace(GenAsyncReplicationChangefeed(attrs));

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        if (replica) {
            CreateReplicaPlaceholder(runtime, env, ++txId, "Table");
        }

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Table"
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        if (replica) {
            CheckImportedReplica(runtime, "/MyRoot/Table");
        }
        CheckOnlyApplicationChangefeeds(runtime, "/MyRoot/Table", {"updates_feed1"});
        TestDescribeResult(DescribePath(runtime, TStringBuilder() << "/MyRoot/Table/" << AsyncReplicationChangefeedName), {
            NLs::PathNotExist,
        });

        if (replica) {
            // Promotion: the controller switches the replica to a regular table.
            AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(AlterTableRequest(++txId, "/MyRoot", R"(
                Name: "Table"
                ReplicationConfig {
                  Mode: REPLICATION_MODE_NONE
                }
            )")));
            TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
                NLs::ReplicationMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE),
            });
            CheckOnlyApplicationChangefeeds(runtime, "/MyRoot/Table", {"updates_feed1"});
        }
    }

    Y_UNIT_TEST_FLAG(ImportSkipsOmittedChangefeed, EnableDataShardDirectPartImport) {
        ImportSkipsChangefeed(OmitBackupAttrs(), EnableDataShardDirectPartImport, false);
    }

    Y_UNIT_TEST_FLAG(ImportSkipsLegacyAsyncReplicationChangefeed, EnableDataShardDirectPartImport) {
        ImportSkipsChangefeed(LegacyReplicationFeedAttrs(), EnableDataShardDirectPartImport, false);
    }

    Y_UNIT_TEST_FLAG(ReplicaImportSkipsOmittedChangefeed, EnableDataShardDirectPartImport) {
        ImportSkipsChangefeed(ReplicationFeedWithOmitBackupAttrs(), EnableDataShardDirectPartImport, true);
    }

    void ExportSkipsChangefeed(const TAttrs& attrs, bool enableDataShardDirectPartImport, bool removeOmitBackup = false, bool keyRangePartitioning = false) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
        runtime.GetAppData().FeatureFlags.SetEnableChangefeedsExport(true);
        runtime.GetAppData().FeatureFlags.SetEnableChangefeedsImport(true);
        runtime.GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(keyRangePartitioning);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Original"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateCdcStreams(env, runtime, txId, "/MyRoot", 1, true);

        // The same feed the replication controller installs on a source table:
        // marked attributes, minimal retention, and an important consumer that
        // only the controller reads.
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableName: "Original"
            StreamDescription {
              Name: "%s"
              Mode: ECdcStreamModeUpdate
              Format: ECdcStreamFormatJson
              %s
              %s
            }
            RetentionPeriodSeconds: 1
        )", AsyncReplicationChangefeedName.data(), CdcStreamAttrsProto(attrs).c_str(),
            keyRangePartitioning ? "VirtualTimestamps: true ResolvedTimestampsIntervalMs: 1000" : ""));
        env.TestWaitNotification(runtime, txId);

        if (keyRangePartitioning) {
            TestDescribeResult(DescribePrivatePath(runtime, TStringBuilder() << "/MyRoot/Original/" << AsyncReplicationChangefeedName), {
                NLs::StreamPartitioningMode(NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange),
            });
        }

        AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(AlterPQGroupRequest(++txId,
            TStringBuilder() << "/MyRoot/Original/" << AsyncReplicationChangefeedName, R"(
                Name: "streamImpl"
                PQTabletConfig {
                    PartitionConfig {
                        LifetimeSeconds: 1
                    }
                    Consumers {
                        Name: "replicationConsumer"
                        Important: true
                    }
                }
            )")));
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, TStringBuilder() << "/MyRoot/Original/" << AsyncReplicationChangefeedName << "/streamImpl", false, false, true), {
            NLs::ConsumerExist("replicationConsumer"),
        });

        if (removeOmitBackup) {
            TestUserAttrs(runtime, ++txId, "/MyRoot/Original", TString(AsyncReplicationChangefeedName),
                AlterUserAttrs({}, {"__omit_backup"}));
            env.TestWaitNotification(runtime, txId);
        }

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Original"
                destination_prefix: ""
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        bool applicationChangefeedExported = false;
        for (const auto& [key, content] : s3Mock.GetData()) {
            UNIT_ASSERT_C(!key.Contains(AsyncReplicationChangefeedName), key);
            // metadata.json is checked below: a replication feed's name is recorded there on
            // purpose, and the substring also occurs in the field name itself.
            if (!key.EndsWith("metadata.json")) {
                UNIT_ASSERT_C(!content.Contains(AsyncReplicationChangefeedName), key);
            }
            if (key.EndsWith("/Stream_1/changefeed_description.pb")) {
                applicationChangefeedExported = true;
            }
        }
        UNIT_ASSERT(applicationChangefeedExported);

        // The definition is never exported, but a feed installed by async replication has its
        // name recorded as snapshot provenance, while a user-omitted one has not.
        const bool isReplicationFeed = AnyOf(attrs, [](const auto& attr) {
            return attr.first == "__async_replication";
        });
        const auto metadata = NBackup::TMetadata::Deserialize(s3Mock.GetData().at("/metadata.json"));
        const auto& feeds = metadata.GetAsyncReplicationFeeds();
        UNIT_ASSERT(feeds);
        if (isReplicationFeed) {
            UNIT_ASSERT_VALUES_EQUAL(feeds->size(), 1);
            UNIT_ASSERT_VALUES_EQUAL((*feeds)[0].Name, TString(AsyncReplicationChangefeedName));
        } else {
            UNIT_ASSERT(feeds->empty());
        }

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Restored"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        CheckOnlyApplicationChangefeeds(runtime, "/MyRoot/Restored", {"Stream_1"});

        // The source keeps its replication feed and consumer untouched.
        TestDescribeResult(DescribePath(runtime, TStringBuilder() << "/MyRoot/Original/" << AsyncReplicationChangefeedName << "/streamImpl", false, false, true), {
            NLs::ConsumerExist("replicationConsumer"),
        });
    }

    Y_UNIT_TEST_FLAG(ExportSkipsOmittedChangefeed, EnableDataShardDirectPartImport) {
        ExportSkipsChangefeed(OmitBackupAttrs(), EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(ExportSkipsReplicationChangefeedAfterOmitBackupRemoval, EnableDataShardDirectPartImport) {
        ExportSkipsChangefeed(ReplicationFeedWithOmitBackupAttrs(), EnableDataShardDirectPartImport, true);
    }

    Y_UNIT_TEST_FLAG(ReplicaImportSkipsLegacyAsyncReplicationChangefeed, EnableDataShardDirectPartImport) {
        ImportSkipsChangefeed(LegacyReplicationFeedAttrs(), EnableDataShardDirectPartImport, true);
    }

    Y_UNIT_TEST_FLAG(ExportSkipsLegacyAsyncReplicationChangefeed, EnableDataShardDirectPartImport) {
        ExportSkipsChangefeed(LegacyReplicationFeedAttrs(), EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST(ExportSkipsKeyRangeReplicationChangefeed) {
        ExportSkipsChangefeed(KeyRangeReplicationFeedAttrs(), false, false, true);
    }

    // An explicitly requested object marked with __omit_backup is refused with
    // an explanation rather than exported or silently dropped.
    Y_UNIT_TEST(ExportRejectsOmittedTable) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Omitted"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestUserAttrs(runtime, ++txId, "/MyRoot", "Omitted", AlterUserAttrs({{"__omit_backup", "true"}}));
        env.TestWaitNotification(runtime, txId);

        const auto request = Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Omitted"
                destination_prefix: ""
              }
            }
        )", port);
        TestExport(runtime, ++txId, "/MyRoot", request, "", "", Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT(s3Mock.GetData().empty());

        TestUserAttrs(runtime, ++txId, "/MyRoot", "Omitted", AlterUserAttrs({}, {"__omit_backup"}));
        env.TestWaitNotification(runtime, txId);

        TestExport(runtime, ++txId, "/MyRoot", request);
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");
        UNIT_ASSERT(!s3Mock.GetData().empty());
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedImportTableWithUniqueIndex, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        const auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
                name: "UniqueIndex"
                index_columns: "value"
                global_unique_index { }
            }
        )");

        THashMap<TString, TTestDataWithScheme> bucketContent;
        bucketContent.emplace("", data);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist,
            NLs::IndexesCount(1)
        });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/UniqueIndex", false, false, true), {
            NLs::PathExist,
            NLs::IndexType(EIndexTypeGlobalUnique),
            NLs::IndexState(EIndexStateReady)
        });
    }

    Y_UNIT_TEST_FLAG(ShouldSucceedExportImportTableWithUniqueIndex, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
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
        env.TestWaitNotification(runtime, txId);

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/Table"
                destination_prefix: ""
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist,
            NLs::IndexesCount(1)
        });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/ByValue", false, false, true), {
            NLs::PathExist,
            NLs::IndexType(EIndexTypeGlobalUnique),
            NLs::IndexState(EIndexStateReady)
        });
    }

    Y_UNIT_TEST_FLAG(IgnoreBasicSchemeLimits, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
            Name: "Alice"
        )");
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
            Name: "Alice"
            ExternalSchemeShard: true
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            StoragePools {
                Name: "Alice:hdd"
                Kind: "hdd"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Alice"), {
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard)
        });
        UNIT_ASSERT_UNEQUAL(tenantSchemeShard, 0);

        auto initialSubDomainDesc = DescribePath(runtime, tenantSchemeShard, "/MyRoot/Alice");
        ui64 expectedSubDomainPaths = initialSubDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TSchemeLimits basicLimits;
        basicLimits.MaxShards = 4;
        basicLimits.MaxShardsInPath = 1;
        SetSchemeshardSchemaLimits(runtime, basicLimits, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/Alice"), {
            NLs::DomainLimitsIs(basicLimits.MaxPaths, basicLimits.MaxShards),
            NLs::PathsInsideDomain(expectedSubDomainPaths),
            NLs::ShardsInsideDomain(3)
        });

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/Alice", R"(
            Name: "table1"
            Columns { Name: "Key" Type: "Uint64" }
            Columns { Name: "Value" Type: "Utf8" }
            KeyColumnNames: ["Key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);
        expectedSubDomainPaths += 1;

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/Alice", R"(
                Name: "table2"
                Columns { Name: "Key" Type: "Uint64" }
                Columns { Name: "Value" Type: "Utf8" }
                KeyColumnNames: ["Key"]
            )",
            { NKikimrScheme::StatusResourceExhausted }
        );

        const auto data = GenerateTestData(R"(
                columns {
                    name: "key"
                    type { optional_type { item { type_id: UTF8 } } }
                }
                columns {
                    name: "value"
                    type { optional_type { item { type_id: UTF8 } } }
                }
                primary_key: "key"
                partition_at_keys {
                    split_points {
                        type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                        value { items { text_value: "b" } }
                    }
                }
                indexes {
                    name: "ByValue"
                    index_columns: "value"
                    global_index {}
                }
            )",
            {{"a", 1}, {"b", 1}}
        );

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        const auto importId = ++txId;
        TestImport(runtime, tenantSchemeShard, importId, "/MyRoot/Alice", Sprintf(R"(
                ImportFromS3Settings {
                    endpoint: "localhost:%d"
                    scheme: HTTP
                    items {
                        source_prefix: ""
                        destination_path: "/MyRoot/Alice/ImportDir/Table"
                    }
                }
            )",
            port
        ));
        env.TestWaitNotification(runtime, importId, tenantSchemeShard);
        TestGetImport(runtime, tenantSchemeShard, importId, "/MyRoot/Alice");
        expectedSubDomainPaths += 4;

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/Alice"), {
            NLs::DomainLimitsIs(basicLimits.MaxPaths, basicLimits.MaxShards),
            NLs::PathsInsideDomain(expectedSubDomainPaths),
            NLs::ShardsInsideDomain(7)
        });
    }

    void TestTopic(bool isCorrupted = false) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        auto topic = NDescUT::TSimpleTopic(0, 2);

        const auto data = GenerateTestData({
                EPathTypePersQueueGroup,
                isCorrupted ? topic.GetCorruptedPublicFile() : topic.GetPublicProto().DebugString()
        });

        THashMap<TString, TTestDataWithScheme> bucketContent;

        bucketContent.emplace(topic.GetDir(), data);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", topic.GetImportRequest(port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot",  isCorrupted ? Ydb::StatusIds::CANCELLED : Ydb::StatusIds::SUCCESS);

        if (!isCorrupted) {
            auto consumers = topic.GetConsumers();

            auto describePath = DescribePath(runtime, "/MyRoot" + topic.GetRestoredDir());
            TestDescribeResult(describePath, {
                NLs::PathExist,
                NLs::ConsumersSize(consumers.size()),
                NLs::ConsumerExist(consumers.at(0).name()),
                NLs::ConsumerExist(consumers.at(1).name()),
            });
        }
    }

    Y_UNIT_TEST(TopicImport) {
        TestTopic();
    }

    Y_UNIT_TEST(CorruptedTopicImport) {
        TestTopic(true);
    }

    Y_UNIT_TEST_TWIN(TopicExportImport, ExplicitReadQuota) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto* quoting = runtime.GetAppData().PQConfig.MutableQuotingConfig();
        quoting->SetPartitionReadQuotaIsTwiceWriteQuota(true);
        quoting->SetMaxParallelConsumersPerPartition(2);
        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        const auto topic = NDescUT::TSimpleTopic(1);
        auto source = topic.GetPrivateProto();
        auto* partition = source.MutablePQTabletConfig()->MutablePartitionConfig();
        partition->SetWriteSpeedInBytesPerSecond(1024);
        partition->SetBurstSize(1024);
        if (ExplicitReadQuota) {
            partition->SetReadSpeedInBytesPerSecond(4096);
            partition->SetReadSpeedInMessagesPerSecond(100);
            auto* readQuota = NPQ::GetOrAddReadQuota(*source.MutablePQTabletConfig(), NPQ::CLIENTID_WITHOUT_CONSUMER);
            readQuota->SetSpeedInBytesPerSecond(2048);
            readQuota->SetSpeedInMessagesPerSecond(50);
        }

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", source.DebugString());
        env.TestWaitNotification(runtime, txId);

        TestExport(runtime, ++txId, "/MyRoot", topic.GetExportRequest(port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestImport(runtime, ++txId, "/MyRoot", topic.GetImportRequest(port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const auto restoredPath = "/MyRoot" + topic.GetRestoredDir();
        const auto checkReadQuota = [&](const auto& result, i64 expected) {
            TestDescribeResult(result, {NLs::PathExist});
            const auto& path = result.GetPathDescription();
            const auto& restored = path.GetPersQueueGroup();
            UNIT_ASSERT_VALUES_EQUAL(restored.GetPQTabletConfig().GetPartitionConfig().HasReadSpeedInBytesPerSecond(),
                ExplicitReadQuota);

            TActorSystemStub actorSystem;
            actorSystem.AppData.PQConfig = runtime.GetAppData().PQConfig;
            Ydb::Topic::DescribeTopicResult description;
            Ydb::StatusIds::StatusCode status;
            TString error;
            UNIT_ASSERT_C(FillTopicDescription(description, restored, path.GetSelf(), Nothing(), status, error), error);
            UNIT_ASSERT_VALUES_EQUAL(description.partition_total_read_speed_bytes_per_second(), expected);
            UNIT_ASSERT_VALUES_EQUAL(description.partition_total_read_speed_messages_per_second(), ExplicitReadQuota ? 100 : 0);
            UNIT_ASSERT_VALUES_EQUAL(description.partition_read_without_consumer_speed_bytes_per_second(), ExplicitReadQuota ? 2048 : 0);
            UNIT_ASSERT_VALUES_EQUAL(description.partition_read_without_consumer_speed_messages_per_second(), ExplicitReadQuota ? 50 : 0);
        };

        const auto restored = DescribePath(runtime, restoredPath);
        checkReadQuota(restored, 4096);

        TPersQueueGroupDescription alter;
        alter.SetName(topic.GetDir());
        *alter.MutablePQTabletConfig() = restored.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        alter.MutablePQTabletConfig()->MutablePartitionConfig()->SetWriteSpeedInBytesPerSecond(2048);
        TestAlterPQGroup(runtime, ++txId, "/MyRoot/Restored", alter.DebugString());
        env.TestWaitNotification(runtime, txId);

        checkReadQuota(DescribePath(runtime, restoredPath), ExplicitReadQuota ? 4096 : 8192);
    }

    Y_UNIT_TEST(TopicExportImportWithAllFields) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions{}.EnableTopicMessageLevelParallelism(true));
        ui64 txId = 100;

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);

        TString topicProto = R"(
            Name: "topic_full_test"
            TotalGroupCount: 3
            PartitionPerTablet: 3
            PQTabletConfig {
                RequireAuthRead: false
                RequireAuthWrite: false
                AbcId: 123
                AbcSlug: "abc_slug"
                FederationAccount: "federation_account"
                EnableCompactification: false
                TimestampType: "LogAppendTime"
                PartitionConfig {
                    LifetimeSeconds: 12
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
                        Ids: 2
                    }
                }
                Consumers {
                    Name: "consumer_2"
                    Important: false
                    Codec {
                        Ids: 0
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

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", topicProto);
        env.TestWaitNotification(runtime, txId);

        TString exportRequest = Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_path: "/MyRoot/topic_full_test"
                destination_prefix: "topic_export"
              }
            }
        )", port);

        TestExport(runtime, ++txId, "/MyRoot", exportRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TString importRequest = Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "topic_export"
                destination_path: "/MyRoot/RestoredTopic"
              }
            }
        )", port);

        TestImport(runtime, ++txId, "/MyRoot", importRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        auto describePath = DescribePath(runtime, "/MyRoot/RestoredTopic");
        TestDescribeResult(describePath, {
            NLs::PathExist,
        });

        const auto& pathDesc = describePath.GetPathDescription();
        UNIT_ASSERT(pathDesc.HasPersQueueGroup());
        const auto& pqGroup = pathDesc.GetPersQueueGroup();
        UNIT_ASSERT(pqGroup.HasPQTabletConfig());
        const auto& config = pqGroup.GetPQTabletConfig();

        // Check partition config
        UNIT_ASSERT(config.HasPartitionConfig());
        const auto& partConfig = config.GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(partConfig.GetLifetimeSeconds(), 12);
        UNIT_ASSERT_VALUES_EQUAL(partConfig.GetWriteSpeedInBytesPerSecond(), 1024);
        UNIT_ASSERT_VALUES_EQUAL(partConfig.GetBurstSize(), 2048);
        UNIT_ASSERT_VALUES_EQUAL(partConfig.GetMaxSizeInPartition(), 10);
        UNIT_ASSERT_VALUES_EQUAL(partConfig.GetSourceIdLifetimeSeconds(), 14);
        UNIT_ASSERT_VALUES_EQUAL(partConfig.GetSourceIdMaxCounts(), 10000000);

        // Check codecs
        UNIT_ASSERT(config.HasCodecs());
        const auto& codecs = config.GetCodecs();
        UNIT_ASSERT_VALUES_EQUAL(codecs.IdsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(codecs.GetIds(0), 0);
        UNIT_ASSERT_VALUES_EQUAL(codecs.GetIds(1), 1);
        UNIT_ASSERT_VALUES_EQUAL(codecs.GetIds(2), 2);

        // Check metering mode
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(config.GetMeteringMode()),
            static_cast<int>(NKikimrPQ::TPQTabletConfig::METERING_MODE_RESERVED_CAPACITY)
        );

        UNIT_ASSERT_VALUES_EQUAL(config.GetRequireAuthRead(), false);
        UNIT_ASSERT_VALUES_EQUAL(config.GetRequireAuthWrite(), false);
        UNIT_ASSERT_VALUES_EQUAL(config.GetAbcId(), 123);
        UNIT_ASSERT_VALUES_EQUAL(config.GetAbcSlug(), "abc_slug");
        UNIT_ASSERT_VALUES_EQUAL(config.GetFederationAccount(), "federation_account");
        UNIT_ASSERT_VALUES_EQUAL(config.GetEnableCompactification(), false);
        UNIT_ASSERT_VALUES_EQUAL(config.GetTimestampType(), "LogAppendTime");

        // Check partition strategy
        UNIT_ASSERT(config.HasPartitionStrategy());
        const auto& partStrategy = config.GetPartitionStrategy();
        UNIT_ASSERT_VALUES_EQUAL(partStrategy.GetMinPartitionCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(partStrategy.GetMaxPartitionCount(), 10);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(partStrategy.GetPartitionStrategyType()),
            static_cast<int>(NKikimrPQ::TPQTabletConfig::CAN_SPLIT)
        );
        UNIT_ASSERT_VALUES_EQUAL(partStrategy.GetScaleThresholdSeconds(), 400);
        UNIT_ASSERT_VALUES_EQUAL(partStrategy.GetScaleUpPartitionWriteSpeedThresholdPercent(), 91);
        UNIT_ASSERT_VALUES_EQUAL(partStrategy.GetScaleDownPartitionWriteSpeedThresholdPercent(), 31);

        // Check consumers
        UNIT_ASSERT_VALUES_EQUAL(config.ConsumersSize(), 3);

        const auto& consumer1 = config.GetConsumers(0);
        UNIT_ASSERT_VALUES_EQUAL(consumer1.GetName(), "consumer_1");
        UNIT_ASSERT_VALUES_EQUAL(consumer1.GetImportant(), true);
        UNIT_ASSERT(consumer1.HasCodec());
        UNIT_ASSERT_VALUES_EQUAL(consumer1.GetCodec().IdsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(consumer1.GetCodec().GetIds(0), 0);
        UNIT_ASSERT_VALUES_EQUAL(consumer1.GetCodec().GetIds(1), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumer1.GetCodec().GetIds(2), 2);

        const auto& consumer2 = config.GetConsumers(1);
        UNIT_ASSERT_VALUES_EQUAL(consumer2.GetName(), "consumer_2");
        UNIT_ASSERT_VALUES_EQUAL(consumer2.GetImportant(), false);
        UNIT_ASSERT(consumer2.HasCodec());
        UNIT_ASSERT_VALUES_EQUAL(consumer2.GetCodec().IdsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(consumer2.GetCodec().GetIds(0), 0);
        UNIT_ASSERT_VALUES_EQUAL(consumer2.GetCodec().GetIds(1), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumer2.GetCodec().GetIds(2), 2);

        const auto& consumer3 = config.GetConsumers(2);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetName(), "consumer_3");
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetImportant(), false);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(consumer3.GetType()),
            static_cast<int>(NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP));
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetKeepMessageOrder(), true);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetDefaultProcessingTimeoutSeconds(), 30);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetDefaultDelayMessageTimeMs(), 5000);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetDefaultReceiveMessageWaitTimeMs(), 3000);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetDeadLetterPolicyEnabled(), true);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(consumer3.GetDeadLetterPolicy()),
            static_cast<int>(NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_MOVE));
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetMaxProcessingAttempts(), 42u);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetDeadLetterQueue(), "/MyRoot/dlq_for_topic_full_test");
        UNIT_ASSERT(consumer3.HasCodec());
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetCodec().IdsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetCodec().GetIds(0), 0);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetCodec().GetIds(1), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumer3.GetCodec().GetIds(2), 2);

        // Check partition count
        UNIT_ASSERT_VALUES_EQUAL(pqGroup.GetTotalGroupCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(pqGroup.GetPartitionPerTablet(), 3);
    }

    Y_UNIT_TEST(ImportCancelledWithIssueOnInvalidDestinationPath) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableExportFiltering(true);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_path: "/MyRoot"
              destination_prefix: "BackupPrefix"
              items {
                source_path: "/MyRoot/Table"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              source_prefix: "BackupPrefix"
              destination_path: "Restored"
            }
        )", port));
        env.TestWaitNotification(runtime, txId);

        const auto issues = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED)
                        .GetResponse().GetEntry().GetIssues();
        UNIT_ASSERT(!issues.empty());
        Cerr << NYql::IssuesFromMessageAsString(issues) << Endl;
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(issues), "Restored");
    }

    Y_UNIT_TEST(UnknownSchemeObjectImport) {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TS3Mock s3Mock({
            {"/unknown_key", "unknown_scheme_object"},
            {"/metadata.json", R"({"version": 0})"}
        }, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Unknown"
              }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);

        auto issues = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED).GetResponse().GetEntry().GetIssues();
        UNIT_ASSERT(!issues.empty());
        UNIT_ASSERT_STRING_CONTAINS(to_lower(issues.begin()->message()), "unsupported scheme object type");
    }

    void MaterializedIndex(
            Ydb::Import::ImportFromS3Settings::IndexPopulationMode mode,
            bool enableDataShardDirectPartImport,
            const TString& metadata = R"({"version": 1})", bool replica = false, bool asyncIndex = false,
            const TMaybe<TVector<TString>>& baseFeeds = Nothing(), const TMaybe<TVector<TString>>& indexFeeds = Nothing())
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        if (replica) {
            CreateReplicaPlaceholder(runtime, env, 10, "Table", !asyncIndex);
        }
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);

        const auto a = GenerateTestData(Sprintf(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
              name: "by_value"
              index_columns: "value"
              %s {}
            }
        )", asyncIndex ? "global_async_index" : "global_index"), {{"a", 1}}, "", metadata);

        auto b = GenerateTestData(R"(
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "value"
            primary_key: "key"
        )", {{"b", 1}}, "", metadata);
        b.Data[0] = TTestData("\"value1\",\"b1\"\n", GenerateTestData("b", 1).YsonStr);

        const bool importedIndex = !asyncIndex && (mode == Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT
            || (mode == Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO && metadata == R"({"version": 1})"));
        ui32 finalAlterRequests = 0;
        auto finalAlterObserver = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            ui32 tables = 0;
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetAlterTable().GetReplicationConfig().GetImportState() == TTableReplicationConfig::IMPORTED) {
                    ++tables;
                }
            }
            if (tables) {
                UNIT_ASSERT(replica);
                // The base table is marked together with the impl tables of its indexes
                // (async index impl tables are maintained by the destination).
                UNIT_ASSERT_VALUES_EQUAL(tables, asyncIndex ? 1 : 2);
                ++finalAlterRequests;
            }
        });

        Run(runtime, env, ConvertTestData({{"/a", a}, {"/a/by_value/indexImplTable", b}}), Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%%d"
              scheme: HTTP
              index_population_mode: %s
              items {
                source_prefix: "a"
                destination_path: "/MyRoot/Table"
              }
            }
        )", Ydb::Import::ImportFromS3Settings::IndexPopulationMode_Name(mode).c_str()));

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist,
            NLs::IndexesCount(1),
        });
        UNIT_ASSERT_VALUES_EQUAL(finalAlterRequests, replica ? 1 : 0);
        if (replica) {
            CheckImportedReplica(runtime, "/MyRoot/Table", Nothing(), baseFeeds);
            if (!asyncIndex) {
                CheckImportedReplica(runtime, "/MyRoot/Table/by_value/indexImplTable", Nothing(), indexFeeds);
            }
        }
        const auto table = DescribePrivatePath(runtime, "/MyRoot/Table", true, true);
        const auto index = DescribePrivatePath(runtime, "/MyRoot/Table/by_value/indexImplTable", true, true);
        NKqp::CompareYson(a.Data[0].YsonStr, ReadTable(runtime,
            table.GetPathDescription().GetTablePartitions(0).GetDatashardId(), "Table", {"key"}, {"key", "value"}));
        NKqp::CompareYson((importedIndex ? b : a).Data[0].YsonStr, ReadTable(runtime,
            index.GetPathDescription().GetTablePartitions(0).GetDatashardId(), "indexImplTable",
            {"value", "key"}, {"key", "value"}));
    }

    Y_UNIT_TEST_QUAD(ReplicaImportIndexes, Materialized, EnableDataShardDirectPartImport) {
        MaterializedIndex(Materialized ? Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT
                                      : Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_BUILD,
            EnableDataShardDirectPartImport, R"({"version": 1})", true);
    }

    // Implementation tables inherit the base table's stamp, so it carries the index feeds as well.
    Y_UNIT_TEST_FLAG(ReplicaImportIndexFeeds, EnableDataShardDirectPartImport) {
        MaterializedIndex(Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT, EnableDataShardDirectPartImport,
            R"({"version": 1, "async_replication_feeds": [{"name": "base_feed", "created_at": [1, 2]}],)"
            R"( "indexes": [{"export_prefix": "by_value/indexImplTable", "impl_table_prefix": "by_value/indexImplTable",)"
            R"( "async_replication_feeds": [{"name": "index_feed", "created_at": [3, 4]}]}]})",
            true, false, TVector<TString>{"base_feed", "index_feed"}, TVector<TString>{"base_feed", "index_feed"});
    }

    Y_UNIT_TEST_QUAD(AsyncIndexAlwaysBuilt, Replica, EnableDataShardDirectPartImport) {
        for (const auto mode : {
                Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_BUILD,
                Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT,
                Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO})
        {
            // The archived index contains an extra row and misses a row from the base table.
            // Both metadata layouts must ignore that data, including when restoring a replica.
            for (const auto& metadata : {
                    R"({"version": 1})",
                    R"({"version": 1, "indexes": [{"export_prefix": "by_value/indexImplTable", "impl_table_prefix": "by_value/indexImplTable"}]})"}) {
                MaterializedIndex(mode, EnableDataShardDirectPartImport, metadata, Replica, true);
            }
        }
    }

    Y_UNIT_TEST_FLAG(MaterializedIndexBuild, EnableDataShardDirectPartImport) {
        MaterializedIndex(Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_BUILD, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(MaterializedIndexImport, EnableDataShardDirectPartImport) {
        MaterializedIndex(Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(MaterializedIndexAuto, EnableDataShardDirectPartImport) {
        MaterializedIndex(Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(MaterializedIndexAutoFailsOnStorageError, Retryable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(true);

        const auto table = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
              name: "by_value"
              index_columns: "value"
              global_index {}
            }
        )");
        const TString indexMetadata = R"({"version": 1, "table_checksum_enabled": true})";
        const auto incompatibleIndex = GenerateTestData(R"(
            columns {
              name: "incompatible"
              type { type_id: UTF8 }
            }
            primary_key: "incompatible"
        )", {{"a", 1}}, "", indexMetadata);

        using namespace NWrappers::NExternalStorage;
        const TString failedKeySuffix = TStringBuilder()
            << "/by_value/indexImplTable/"
            << (Retryable ? NBackup::TableChecksumFileName : "metadata.json");
        const char* cause = Retryable ? "injected S3 retry failure" : "injected S3 access denied";
        ui32 failures = 0;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != EvHeadObjectResponse) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }
            const auto* response = ev->Get<TEvHeadObjectResponse>();
            if (!response->Key || !response->Key->EndsWith(failedKeySuffix)) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            ++failures;
            if (Retryable) {
                runtime.EnableScheduleForActor(ev->Recipient);
            }
            Aws::Client::AWSError<Aws::S3::S3Errors> error(
                Retryable ? Aws::S3::S3Errors::NO_SUCH_KEY : Aws::S3::S3Errors::ACCESS_DENIED,
                Retryable ? "NoSuchKey" : "AccessDenied", cause, Retryable);
            error.SetResponseCode(
                Retryable ? Aws::Http::HttpResponseCode::NOT_FOUND
                          : Aws::Http::HttpResponseCode::FORBIDDEN);
            ev.Reset(new IEventHandle(
                ev->Recipient, ev->Sender,
                new TEvHeadObjectResponse(
                    response->Key, TEvHeadObjectResponse::TOutcome(std::move(error))),
                ev->Flags, ev->Cookie));
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto backup = ConvertTestData({
            {"/a", table},
            {"/a/by_value/indexImplTable", incompatibleIndex},
        });
        if (Retryable) {
            backup.emplace("/a" + failedKeySuffix, "{}");
        }
        const auto id = Run(runtime, env, std::move(backup), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              number_of_retries: 1
              index_population_mode: INDEX_POPULATION_MODE_AUTO
              items {
                source_prefix: "a"
                destination_path: "/MyRoot/Table"
              }
            }
        )", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(failures, Retryable ? 2 : 1);
        const auto result = TestGetImport(runtime, id, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(
            NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues()), cause);
    }

    Y_UNIT_TEST_FLAG(MaterializedIndexOldMetadata, EnableDataShardDirectPartImport) {
        MaterializedIndex(Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT, EnableDataShardDirectPartImport, R"({"version": 0})");
    }

    void MaterializedIndexAbsent(Ydb::Import::ImportFromS3Settings::IndexPopulationMode mode, bool shouldFail, bool enableDataShardDirectPartImport, bool asyncIndex = false) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);

        const auto a = GenerateTestData(Sprintf(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
              name: "by_value"
              index_columns: "value"
              %s {}
            }
        )", asyncIndex ? "global_async_index" : "global_index"), {{"a", 1}});

        const auto expectedStatus = shouldFail ? Ydb::StatusIds::CANCELLED : Ydb::StatusIds::SUCCESS;
        Run(runtime, env, ConvertTestData({{"/a", a}}), Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%%d"
              scheme: HTTP
              index_population_mode: %s
              items {
                source_prefix: "a"
                destination_path: "/MyRoot/Table"
              }
            }
        )", Ydb::Import::ImportFromS3Settings::IndexPopulationMode_Name(mode).c_str()), expectedStatus);

        if (shouldFail) {
            return;
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist,
            NLs::IndexesCount(1),
        });
    }

    Y_UNIT_TEST_FLAG(MaterializedIndexAbsentBuild, EnableDataShardDirectPartImport) {
        MaterializedIndexAbsent(Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_BUILD, false, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(MaterializedIndexAbsentImport, EnableDataShardDirectPartImport) {
        MaterializedIndexAbsent(Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT, true, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_FLAG(MaterializedIndexAbsentAuto, EnableDataShardDirectPartImport) {
        MaterializedIndexAbsent(Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO, false, EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_QUAD(AsyncIndexAbsent, Import, EnableDataShardDirectPartImport) {
        MaterializedIndexAbsent(Import
                ? Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT
                : Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO,
            false, EnableDataShardDirectPartImport, true);
    }

    void ShouldSucceedOnIndexedTableImpl(
        bool enableIndexMaterialization,
        const TString& tableColumns,
        const TString& primaryKey,
        const TString& indexProto,
        NKikimrSchemeOp::EIndexType expectedIndexType,
        const TVector<TString>& indexKeyColumns,
        bool enableDataShardDirectPartImport,
        bool enableCompact)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableIndexMaterialization(enableIndexMaterialization)
            .EnableCompactFulltextIndex(enableCompact));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
        if (enableCompact) {
            if (expectedIndexType == NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain) {
                expectedIndexType = NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact;
            } else if (expectedIndexType == NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance) {
                expectedIndexType = NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance;
            } else if (expectedIndexType == NKikimrSchemeOp::EIndexTypeGlobalJson) {
                expectedIndexType = NKikimrSchemeOp::EIndexTypeGlobalJsonCompact;
            }
        }

        auto scheme = TStringBuilder() << tableColumns << R"(
            primary_key: ")" << primaryKey << R"("
        )" << indexProto;

        const auto data = GenerateTestData(scheme, {{"", 0}});

        Run(runtime, env, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist,
            NLs::IsTable,
            NLs::IndexesCount(1),
        });

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/index", true, true), {
            NLs::PathExist,
            NLs::IndexType(expectedIndexType),
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady),
            NLs::IndexKeys(indexKeyColumns),
        });

        for (const auto& implTable : NTableIndex::GetImplTables(expectedIndexType, indexKeyColumns)) {
            TestDescribeResult(
                DescribePrivatePath(runtime,
                    TString::Join("/MyRoot/Table/index/", implTable), true, true),
                {NLs::PathExist, NLs::IsTable});
        }
    }

    static const TString DefaultIndexedTableColumns = R"(
        columns {
          name: "key"
          type { optional_type { item { type_id: UINT64 } } }
        }
        columns {
          name: "value"
          type { optional_type { item { type_id: UTF8 } } }
        }
    )";

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalSyncIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnIndexedTableImpl(Materialized, DefaultIndexedTableColumns, "key", R"(
            indexes {
              name: "index"
              index_columns: "value"
              global_index {}
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobal,
        {"value"},
        EnableDataShardDirectPartImport,
        false);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalAsyncIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnIndexedTableImpl(Materialized, DefaultIndexedTableColumns, "key", R"(
            indexes {
              name: "index"
              index_columns: "value"
              global_async_index {}
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalAsync,
        {"value"},
        EnableDataShardDirectPartImport,
        false);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalUniqueIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnIndexedTableImpl(Materialized, DefaultIndexedTableColumns, "key", R"(
            indexes {
              name: "index"
              index_columns: "value"
              global_unique_index {}
            }
        )",
        NKikimrSchemeOp::EIndexTypeGlobalUnique,
        {"value"},
        EnableDataShardDirectPartImport,
        false);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalVectorKmeansTreeIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnIndexedTableImpl(Materialized, R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UINT64 } } }
            }
            columns {
              name: "embedding"
              type { optional_type { item { type_id: STRING } } }
            }
        )", "key", R"(
            indexes {
              name: "index"
              index_columns: "embedding"
              global_vector_kmeans_tree_index {
                vector_settings {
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
        )",
        NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree,
        {"embedding"},
        EnableDataShardDirectPartImport,
        false);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalVectorKmeansTreePrefixIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnIndexedTableImpl(Materialized, R"(
            columns {
              name: "prefix"
              type { optional_type { item { type_id: UINT64 } } }
            }
            columns {
              name: "embedding"
              type { optional_type { item { type_id: STRING } } }
            }
        )", "prefix", R"(
            indexes {
              name: "index"
              index_columns: "prefix"
              index_columns: "embedding"
              global_vector_kmeans_tree_index {
                vector_settings {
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
        )",
        NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree,
        {"prefix", "embedding"},
        EnableDataShardDirectPartImport,
        false);
    }

    void ShouldSucceedOnFulltextTableImpl(bool Materialized, bool EnableDataShardDirectPartImport, bool Relevance, bool Compact) {
        ShouldSucceedOnIndexedTableImpl(Materialized, R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UINT64 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
        )", "key", Sprintf(R"(
            indexes {
              name: "index"
              index_columns: "value"
              global_fulltext_%s_index {
                fulltext_settings {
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
        )", Relevance ? "relevance" : "plain"),
        (!Compact
            ? (Relevance ? NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance : NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain)
            : (Relevance ? NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance : NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact)),
        {"value"},
        EnableDataShardDirectPartImport,
        Compact);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalFulltextPlainIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnFulltextTableImpl(Materialized, EnableDataShardDirectPartImport, false, false);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalFulltextRelevanceIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnFulltextTableImpl(Materialized, EnableDataShardDirectPartImport, true, false);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalFulltextCompactIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnFulltextTableImpl(Materialized, EnableDataShardDirectPartImport, false, true);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalFulltextCompactRelevanceIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnFulltextTableImpl(Materialized, EnableDataShardDirectPartImport, true, true);
    }

    // The index data of a compact fulltext index is imported in batches, so its posting table must not
    // run final compactions until the whole index is restored: a final compaction of a partially
    // imported token may re-slice its gen==max segments in an order that the segments arriving later
    // then intersect. KeepEraseMarkers is set at create and reset when the import is finalized.
    void CompactFulltextImportKeepsEraseMarkers(bool replica, bool originalKeepEraseMarkers = false) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(true);
        if (originalKeepEraseMarkers) {
            // The destination requires erase markers to be kept by itself, so the import must not
            // reset the flag when it is finalized.
            auto policy = NLocalDb::CreateDefaultUserTablePolicy();
            policy->KeepEraseMarkers = true;
            runtime.GetAppData().DomainsInfo->AddCompactionPolicy(TDomainsInfo::UserTableDefaultPoicyName(), policy);
        }
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        if (replica) {
            CreateReplicaPlaceholder(runtime, env, 10, "Table");
        }

        const auto tableScheme = TStringBuilder() << R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UINT64 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
              name: "index"
              index_columns: "value"
              global_fulltext_plain_index {
                fulltext_settings {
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
        )";

        // The key is an integer, so it can't be produced by the generic generator
        auto data = GenerateTestData(tableScheme, {{"a", 1}});
        data.Data[0] = TTestData("1,\"value1\"\n", data.Data[0].YsonStr);
        // The scheme of the posting table of a compact fulltext index, exactly as
        // CalcFulltextCompactImplTableDesc creates it, so that the import materializes the index
        // rather than falling back to building it from the table data.
        auto implData = GenerateTestData(R"(
            columns {
              name: "__ydb_token"
              type { type_id: UTF8 }
            }
            columns {
              name: "__ydb_generation"
              type { type_id: UINT64 }
              from_sequence { name: "__ydb_gen_sequence" }
            }
            columns {
              name: "__ydb_max_id"
              type { type_id: UINT64 }
            }
            columns {
              name: "__ydb_added"
              type { type_id: BOOL }
            }
            columns {
              name: "__ydb_segment"
              type { type_id: STRING }
            }
            primary_key: "__ydb_token"
            primary_key: "__ydb_generation"
            primary_key: "__ydb_max_id"
        )", {{"b", 1}});
        implData.Data[0] = TTestData("\"hello\",18446744073709551615,2,true,\"x\"\n", implData.Data[0].YsonStr);

        bool createdWithFlag = false;
        bool createdWithGenerations = false;
        bool resetInFinalize = false;
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexedTable) {
                    for (const auto& index : tx.GetCreateIndexedTable().GetIndexDescription()) {
                        for (const auto& implTable : index.GetIndexImplTableDescriptions()) {
                            const auto& policy = implTable.GetPartitionConfig().GetCompactionPolicy();
                            if (policy.GetKeepEraseMarkers()) {
                                createdWithFlag = true;
                                // A partial policy (e.g. only KeepEraseMarkers, with zero generations)
                                // would make every memtable flush rewrite the whole posting shard
                                createdWithGenerations = createdWithGenerations || policy.GenerationSize() > 0;
                            }
                        }
                    }
                } else if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable) {
                    const auto& alter = tx.GetAlterTable();
                    const auto& policy = alter.GetPartitionConfig().GetCompactionPolicy();
                    if (policy.HasKeepEraseMarkers() && !policy.GetKeepEraseMarkers()) {
                        resetInFinalize = true;
                        if (replica) {
                            UNIT_ASSERT_VALUES_EQUAL(alter.GetReplicationConfig().GetImportState(),
                                TTableReplicationConfig::IMPORTED);
                        }
                    }
                }
            }
        });

        Run(runtime, env, ConvertTestData({{"/a", data}, {"/a/index/indexImplTable", implData}}), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              index_population_mode: INDEX_POPULATION_MODE_IMPORT
              items {
                source_prefix: "a"
                destination_path: "/MyRoot/Table"
              }
            }
        )");

        UNIT_ASSERT_C(createdWithFlag, "KeepEraseMarkers must be set on the compact fulltext impl table");
        UNIT_ASSERT_C(createdWithGenerations, "the impl table compaction policy must stay complete");
        UNIT_ASSERT_VALUES_EQUAL_C(resetInFinalize, !originalKeepEraseMarkers,
            "KeepEraseMarkers must be reset on finalize only when the import changed it");

        if (replica) {
            CheckImportedReplica(runtime, "/MyRoot/Table");
        }

        const TVector<TString> indexKeys{"value"};
        for (const auto& implTable : NTableIndex::GetImplTables(NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact, indexKeys)) {
            const auto path = TString::Join("/MyRoot/Table/index/", implTable);
            const auto desc = DescribePrivatePath(runtime, path, true, true);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);
            const auto& policy = desc.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy();
            UNIT_ASSERT_VALUES_EQUAL_C(policy.GetKeepEraseMarkers(), originalKeepEraseMarkers, path);
            UNIT_ASSERT_C(policy.GenerationSize() > 0, path);
            if (replica) {
                CheckImportedReplica(runtime, path);
            }
        }
    }

    Y_UNIT_TEST(CompactFulltextKeepsEraseMarkersOnImport) {
        CompactFulltextImportKeepsEraseMarkers(false);
    }

    Y_UNIT_TEST(CompactFulltextKeepsOriginalKeepEraseMarkersOnImport) {
        CompactFulltextImportKeepsEraseMarkers(false, true);
    }

    Y_UNIT_TEST(CompactFulltextKeepsEraseMarkersOnReplicaImport) {
        CompactFulltextImportKeepsEraseMarkers(true);
    }

    // Materialized import of a table with a compact fulltext index: both the table data and the
    // posting table data are imported as is, so the impl table is created with the temporary
    // KeepEraseMarkers policy which the import has to reset afterwards
    struct TCompactFulltextImportEnv {
        TPortManager PortManager;
        const ui16 Port;
        TS3Mock S3Mock;

        explicit TCompactFulltextImportEnv(bool withBuildIndex = false)
            : Port(PortManager.GetPort())
            , S3Mock(MakeDump(withBuildIndex), TS3Mock::TSettings(Port))
        {
            UNIT_ASSERT(S3Mock.Start());
        }

        TString Request() const {
            return Sprintf(R"(
                ImportFromS3Settings {
                  endpoint: "localhost:%d"
                  scheme: HTTP
                  index_population_mode: INDEX_POPULATION_MODE_IMPORT
                  items {
                    source_prefix: "a"
                    destination_path: "/MyRoot/Table"
                  }
                }
            )", Port);
        }

    private:
        static THashMap<TString, TString> MakeDump(bool withBuildIndex) {
            const auto tableScheme = TStringBuilder() << R"(
                columns {
                  name: "key"
                  type { optional_type { item { type_id: UINT64 } } }
                }
                columns {
                  name: "value"
                  type { optional_type { item { type_id: UTF8 } } }
                }
                primary_key: "key"
                indexes {
                  name: "index"
                  index_columns: "value"
                  global_fulltext_plain_index {
                    fulltext_settings {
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
            )" << (withBuildIndex ? R"(
                indexes {
                  name: "by_key"
                  index_columns: "key"
                  global_index {}
                }
            )" : "");

            auto a = GenerateTestData(tableScheme, {{"a", 1}});
            // The key is an integer, so it can't be produced by the generic generator
            a.Data[0] = TTestData("1,\"value1\"\n", a.Data[0].YsonStr);

            auto b = GenerateTestData(R"(
                columns {
                  name: "__ydb_token"
                  type { type_id: UTF8 }
                }
                columns {
                  name: "__ydb_generation"
                  type { type_id: UINT64 }
                  from_sequence { name: "__ydb_gen_sequence" }
                }
                columns {
                  name: "__ydb_max_id"
                  type { type_id: UINT64 }
                }
                columns {
                  name: "__ydb_added"
                  type { type_id: BOOL }
                }
                columns {
                  name: "__ydb_segment"
                  type { type_id: STRING }
                }
                primary_key: "__ydb_token"
                primary_key: "__ydb_generation"
                primary_key: "__ydb_max_id"
            )", {{"b", 1}});
            b.Data[0] = TTestData("\"hello\",18446744073709551615,1,true,\"x\"\n", b.Data[0].YsonStr);

            auto dump = ConvertTestData({{"/a", a}, {"/a/index/indexImplTable", b}});
            if (withBuildIndex) {
                // An incompatible impl table scheme makes the import build the index instead of
                // importing it; the builder rejects an index repeating the table's primary key.
                auto c = GenerateTestData(R"(
                    columns {
                      name: "incompatible"
                      type { type_id: UTF8 }
                    }
                    primary_key: "incompatible"
                )", {{"c", 1}});
                for (auto& [key, value] : ConvertTestData({{"/a/by_key/indexImplTable", c}})) {
                    dump.emplace(key, value);
                }
            }
            return dump;
        }
    };

    void AssertCompactFulltextEraseMarkersReset(TTestBasicRuntime& runtime) {
        const auto implDesc = DescribePrivatePath(runtime, "/MyRoot/Table/index/indexImplTable", true, true);
        UNIT_ASSERT_VALUES_EQUAL(implDesc.GetStatus(), NKikimrScheme::StatusSuccess);
        const auto& policy = implDesc.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy();
        UNIT_ASSERT_C(!policy.GetKeepEraseMarkers(), "KeepEraseMarkers must be reset on cancel");
        UNIT_ASSERT_C(policy.GenerationSize() > 0, "the impl table compaction policy must stay complete");
    }

    // Cancelling mid-import must restore the temporary KeepEraseMarkers policy of the impl tables
    // left in place, but must not finalize the replica destination: it has to stay IMPORTING.
    Y_UNIT_TEST(CompactFulltextCancelRestoresEraseMarkersOnReplica) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        CreateReplicaPlaceholder(runtime, env, 10, "Table");

        TCompactFulltextImportEnv import;

        // Cancel after all data has been transferred and the finalizing ALTER has already been
        // formed, but before it is applied: the policy has to be restored by the cancellation path
        THolder<IEventHandle> delayed;
        auto prevObserver = SetDelayObserver(runtime, delayed, [](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                return false;
            }
            for (const auto& tx : ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record.GetTransaction()) {
                if (tx.GetOperationType() != ESchemeOpAlterTable) {
                    continue;
                }
                const auto& policy = tx.GetAlterTable().GetPartitionConfig().GetCompactionPolicy();
                if (policy.HasKeepEraseMarkers() && !policy.GetKeepEraseMarkers()) {
                    return true;
                }
            }
            return false;
        });

        ui64 txId = 100;
        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", import.Request());
        WaitForDelayed(runtime, delayed, prevObserver);

        TestCancelImport(runtime, ++txId, "/MyRoot", importId);
        env.TestWaitNotification(runtime, importId);
        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);

        AssertCompactFulltextEraseMarkersReset(runtime);

        const auto implDesc = DescribePrivatePath(runtime, "/MyRoot/Table/index/indexImplTable", true, true);
        UNIT_ASSERT_VALUES_EQUAL(implDesc.GetPathDescription().GetTable().GetReplicationConfig().GetImportState(),
            TTableReplicationConfig::IMPORTING);

        const auto tableDesc = DescribePrivatePath(runtime, "/MyRoot/Table", true, true);
        UNIT_ASSERT_VALUES_EQUAL(tableDesc.GetStatus(), NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(tableDesc.GetPathDescription().GetTable().GetReplicationConfig().GetImportState(),
            TTableReplicationConfig::IMPORTING);
    }

    // A rejected restore proposal cancels the import. The item that failed keeps a stale Proposed
    // substate although its transaction will never acknowledge, so the cancellation must not wait for
    // it forever: the import finishes as CANCELLED, records the failure and restores the policy.
    Y_UNIT_TEST(ImportCancelledWhenRestoreProposalRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        TCompactFulltextImportEnv import;

        ui64 restoreTxId = 0;
        bool rejected = false;
        auto proposeObserver = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpRestore) {
                    restoreTxId = ev->Get()->Record.GetTxId();
                }
            }
        });
        auto rejectObserver = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (restoreTxId && record.GetTxId() == restoreTxId
                    && record.GetStatus() == NKikimrScheme::StatusAccepted) {
                // The restore proposal is rejected: its transaction mapping is erased, so nothing
                // will ever acknowledge this item
                record.SetStatus(NKikimrScheme::StatusPreconditionFailed);
                record.SetReason("Injected restore rejection");
                rejected = true;
            }
        });

        ui64 txId = 100;
        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", import.Request());
        env.TestWaitNotification(runtime, importId);

        UNIT_ASSERT_C(rejected, "the restore proposal must have been rejected");

        UNIT_ASSERT_STRING_CONTAINS(ImportIssues(runtime, importId, Ydb::StatusIds::CANCELLED),
            "Injected restore rejection");

        AssertCompactFulltextEraseMarkersReset(runtime);
    }

    // A restore proposal may be rejected after the user has already cancelled the import. The
    // rejection arrives while the item is in the stale Proposed substate and the import is already
    // cancelling, so the failure must not leave it waiting for a reply that will never come.
    Y_UNIT_TEST(CancelWhileRestoreProposedThenRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        TCompactFulltextImportEnv import;

        // Hold the base table restore proposal: the import is Transferring with SubState=Proposed
        // and WaitTxId=Invalid when it gets cancelled
        THolder<IEventHandle> delayed;
        auto prevObserver = SetDelayObserver(runtime, delayed, [](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                return false;
            }
            for (const auto& tx : ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record.GetTransaction()) {
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpRestore
                    && tx.GetRestore().GetTableName() == "Table")
                {
                    return true;
                }
            }
            return false;
        });

        ui64 txId = 100;
        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", import.Request());
        WaitForDelayed(runtime, delayed, prevObserver);

        const ui64 restoreTxId = delayed->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record.GetTxId();
        bool rejected = false;
        auto rejectObserver = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetTxId() == restoreTxId && record.GetStatus() == NKikimrScheme::StatusAccepted) {
                record.SetStatus(NKikimrScheme::StatusPreconditionFailed);
                record.SetReason("Injected restore rejection after cancel");
                rejected = true;
            }
        });

        TestCancelImport(runtime, ++txId, "/MyRoot", importId);
        runtime.Send(delayed.Release(), 0, true);
        env.TestWaitNotification(runtime, importId);

        UNIT_ASSERT_C(rejected, "the restore proposal must have been rejected");
        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        AssertCompactFulltextEraseMarkersReset(runtime);
    }

    // The rejection of an index-build proposal must not leave its item in the stale Proposed
    // substate forever: the import is cancelled, the materialized compact fulltext policy of the
    // other index is restored and the failure is reported.
    Y_UNIT_TEST(ImportCancelledWhenBuildProposalRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // The fulltext index is materialized, while the second index falls back to an index build
        // and is rejected by the builder: an index cannot repeat the table's primary key.
        TCompactFulltextImportEnv import(/*withBuildIndex=*/true);

        ui64 txId = 100;
        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", import.Request());
        env.TestWaitNotification(runtime, importId);

        UNIT_ASSERT_STRING_CONTAINS(ImportIssues(runtime, importId, Ydb::StatusIds::CANCELLED),
            "index keys shouldn't be table keys");
        AssertCompactFulltextEraseMarkersReset(runtime);
    }

    // The reset alter may commit before its notification is processed. A restart in that window must
    // not lose the import: it has to reattach to the persisted transaction id and finish instead of
    // waiting for it forever (the policy already matches, so the reset list is empty).
    Y_UNIT_TEST(CompactFulltextCancelReattachesToPersistedFinalizeAfterRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        TCompactFulltextImportEnv import;

        // Delay the finalization alter, so the import is cancelled before the policy is restored:
        // the cancellation proposes the reset alter itself
        THolder<IEventHandle> delayed;
        auto prevObserver = SetDelayObserver(runtime, delayed, [](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvSchemeShard::EvModifySchemeTransaction) {
                return false;
            }
            for (const auto& tx : ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record.GetTransaction()) {
                if (tx.GetOperationType() != ESchemeOpAlterTable) {
                    continue;
                }
                const auto& policy = tx.GetAlterTable().GetPartitionConfig().GetCompactionPolicy();
                if (policy.HasKeepEraseMarkers() && !policy.GetKeepEraseMarkers()) {
                    return true;
                }
            }
            return false;
        });

        ui64 resetTxId = 0;
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetOperationType() != ESchemeOpAlterTable) {
                    continue;
                }
                const auto& policy = tx.GetAlterTable().GetPartitionConfig().GetCompactionPolicy();
                if (policy.HasKeepEraseMarkers() && !policy.GetKeepEraseMarkers()) {
                    resetTxId = ev->Get()->Record.GetTxId();
                }
            }
        });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> notifications(runtime, [&](const auto& ev) {
            return resetTxId && ev->Get()->Record.GetTxId() == resetTxId;
        });

        ui64 txId = 100;
        const ui64 importId = ++txId;
        TestImport(runtime, importId, "/MyRoot", import.Request());
        WaitForDelayed(runtime, delayed, prevObserver);

        TestCancelImport(runtime, ++txId, "/MyRoot", importId);
        runtime.WaitFor("reset alter notification", [&] { return !notifications.empty(); });

        // The alter is committed, but the notification has not been processed yet
        notifications.Stop();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        notifications.Unblock();

        env.TestWaitNotification(runtime, importId);
        TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        AssertCompactFulltextEraseMarkersReset(runtime);
    }

    void ShouldSucceedOnJsonTableImpl(bool Materialized, bool EnableDataShardDirectPartImport, bool Compact) {
        ShouldSucceedOnIndexedTableImpl(Materialized, R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UINT64 } } }
            }
            columns {
              name: "json"
              type { optional_type { item { type_id: JSON } } }
            }
        )", "key", R"(
            indexes {
              name: "index"
              index_columns: "json"
              global_json_index {}
            }
        )",
        (Compact ? NKikimrSchemeOp::EIndexTypeGlobalJsonCompact : NKikimrSchemeOp::EIndexTypeGlobalJson),
        {"json"},
        EnableDataShardDirectPartImport,
        Compact);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalJsonIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnJsonTableImpl(Materialized, EnableDataShardDirectPartImport, false);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalJsonCompactIndexedTable, Materialized, EnableDataShardDirectPartImport) {
        ShouldSucceedOnJsonTableImpl(Materialized, EnableDataShardDirectPartImport, true);
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalJsonRowIdAutoProvisionAfterRestore, EnableDataShardDirectPartImport, Compact) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableCompactFulltextIndex(Compact));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 200;

        auto& ff = runtime.GetAppData().FeatureFlags;
        ff.SetEnableJsonIndex(true);
        ff.SetEnableFulltextIndex(true);
        ff.SetEnableAddUniqueIndex(true);
        ff.SetEnableUniqConstraint(true);

        // Import a table with Utf8 PK and a Json column - no JSON index in the import.
        auto data = GenerateTestData(R"(
            columns {
              name: "pk"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "data"
              type { optional_type { item { type_id: JSON } } }
            }
            primary_key: "pk"
        )", {{"a", 1}});
        // The generated CSV puts a bare word in the Json column, which fails JSON
        // validation on import. Override it with a row containing valid JSON.
        data.Data.assign(1, TTestData(TString(R"("a1","{"k":"v"}")") + "\n", EmptyYsonStr));

        Run(runtime, env, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist, NLs::IsTable, NLs::IndexesCount(0),
        });

        // Build a JSON index on the imported table.
        {
            Ydb::Table::TableIndex index;
            index.set_name("json_idx");
            index.add_index_columns("data");
            index.mutable_global_json_index();
            TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", index);
        }
        env.TestWaitNotification(runtime, txId);

        {
            auto op = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                op.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
                op.DebugString());
        }

        // Auto-provisioned unique index must be Ready on the restored table.
        TestDescribeResult(DescribePrivatePath(runtime,
                TStringBuilder() << "/MyRoot/Table/" << NTableIndex::NFulltext::RowIdUniqueIndexName), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalUnique),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });

        // UseRowIdAsDocId must be set on the JSON index built after restore.
        {
            const auto d = DescribePrivatePath(runtime, "/MyRoot/Table/json_idx");
            const auto& ti = d.GetPathDescription().GetTableIndex();
            UNIT_ASSERT_C(ti.HasFulltextIndexDescription(),
                "json_idx after restore+build: FulltextIndexDescription must be set");
            UNIT_ASSERT_C(ti.GetFulltextIndexDescription().GetUseRowIdAsDocId(),
                "json_idx after restore+build: UseRowIdAsDocId must be true");
        }

        if (!runtime.GetAppData().FeatureFlags.GetEnableCompactFulltextIndex()) {
            // Impl-table must be keyed by [__ydb_token, __ydb_row_id].
            TestDescribeResult(DescribePrivatePath(runtime,
                    "/MyRoot/Table/json_idx/" + TString(NTableIndex::ImplTable)), {
                NLs::PathExist,
                NLs::CheckColumns(TString(NTableIndex::ImplTable),
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::RowIdColumn },
                    {},
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::RowIdColumn },
                    /*strictCount=*/ true),
            });
        }
    }

    Y_UNIT_TEST_QUAD(ShouldSucceedOnGlobalJsonRowIdManualInfraAfterRestore, EnableDataShardDirectPartImport, Compact) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableCompactFulltextIndex(Compact));
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        ui64 txId = 200;

        auto& ff = runtime.GetAppData().FeatureFlags;
        ff.SetEnableJsonIndex(true);
        ff.SetEnableFulltextIndex(true);
        ff.SetEnableAddUniqueIndex(true);
        ff.SetEnableUniqConstraint(true);

        // Import a table with Utf8 PK + __ydb_row_id column + unique index on __ydb_row_id.
        // The JSON index is NOT included in the import; it will be built afterward.
        auto data = GenerateTestData(Sprintf(R"(
            columns {
              name: "pk"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "data"
              type { optional_type { item { type_id: JSON } } }
            }
            columns {
              name: "%s"
              type { type_id: UINT64 }
              not_null: true
            }
            primary_key: "pk"
            indexes {
              name: "uniq_rowid"
              index_columns: "%s"
              global_unique_index {}
            }
        )", NTableIndex::NFulltext::RowIdColumn, NTableIndex::NFulltext::RowIdColumn), {{"a", 1}});
        // CSV columns follow scheme order (pk, data, __ydb_row_id). The Json column needs
        // valid JSON, and the NOT NULL __ydb_row_id column needs an explicit value.
        data.Data.assign(1, TTestData(TString(R"("a1","{"k":"v"}",1)") + "\n", EmptyYsonStr));

        Run(runtime, env, ConvertTestData(data), R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: ""
                destination_path: "/MyRoot/Table"
              }
            }
        )");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist, NLs::IsTable, NLs::IndexesCount(1),
        });

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/uniq_rowid"), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalUnique),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });

        // Build a JSON index; it must detect the existing uniq_rowid infrastructure (Reuse plan).
        {
            Ydb::Table::TableIndex index;
            index.set_name("json_idx");
            index.add_index_columns("data");
            index.mutable_global_json_index();
            TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", index);
        }
        env.TestWaitNotification(runtime, txId);

        {
            auto op = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                op.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
                op.DebugString());
        }

        // uniq_rowid must still be the only unique index (no auto-provision duplicate).
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist, NLs::IsTable, NLs::IndexesCount(2),
        });
        TestDescribeResult(DescribePrivatePath(runtime,
                TStringBuilder() << "/MyRoot/Table/" << NTableIndex::NFulltext::RowIdUniqueIndexName), {
            NLs::PathNotExist,
        });

        // UseRowIdAsDocId must be set.
        {
            const auto d = DescribePrivatePath(runtime, "/MyRoot/Table/json_idx");
            const auto& ti = d.GetPathDescription().GetTableIndex();
            UNIT_ASSERT_C(ti.HasFulltextIndexDescription(),
                "json_idx after restore+build: FulltextIndexDescription must be set");
            UNIT_ASSERT_C(ti.GetFulltextIndexDescription().GetUseRowIdAsDocId(),
                "json_idx after restore+build: UseRowIdAsDocId must be true");
        }

        if (!runtime.GetAppData().FeatureFlags.GetEnableCompactFulltextIndex()) {
            // Impl-table must be keyed by [__ydb_token, __ydb_row_id].
            TestDescribeResult(DescribePrivatePath(runtime,
                    "/MyRoot/Table/json_idx/" + TString(NTableIndex::ImplTable)), {
                NLs::PathExist,
                NLs::CheckColumns(TString(NTableIndex::ImplTable),
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::RowIdColumn },
                    {},
                    { NTableIndex::NFulltext::TokenColumn, NTableIndex::NFulltext::RowIdColumn },
                    /*strictCount=*/ true),
            });
        }
    }

    Y_UNIT_TEST_FLAG(ReplicationImport, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true)
            .InitYdbDriver(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecretCreation(false);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecrets(false);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.GetAppData().FeatureFlags.SetEnableReplication(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        THashMap<TString, TTestDataWithScheme> bucketContent(2);
        bucketContent.emplace("/Table", GenerateTestData(R"(
            columns {
                name: "key"
                type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
                name: "value"
                type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )"));
        bucketContent.emplace("/Replication", GenerateTestData(
            {
                EPathTypeReplication,
                R"(
                    -- database: "/MyRoot"
                    -- backup root: "/MyRoot"
                    CREATE ASYNC REPLICATION `Replication`
                    FOR
                        `/MyRoot/Table` AS `/MyRoot/TableReplica`
                    WITH (
                        CONNECTION_STRING = 'grpc://localhost:2135/?database=/MyRoot',
                        USER = 'user',
                        PASSWORD_SECRET_NAME = 'pwd-secret-name',
                        CONSISTENCY_LEVEL = 'Row'
                    );
                )"
            }
        ));

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Table"
                destination_path: "/MyRoot/Table"
              }
              items {
                source_prefix: "Replication"
                destination_path: "/MyRoot/Replication"
              }
            }
        )", port));

        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Replication"), {
            NLs::Finished,
            NLs::IsReplication,
        });
    }

    Y_UNIT_TEST(ReplicationExportImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true)
            .InitYdbDriver(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecretCreation(false);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecrets(false);
        runtime.GetAppData().FeatureFlags.SetEnableReplication(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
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
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TString exportRequest = Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_path: "/MyRoot/Replication"
                    destination_prefix: "Replication"
                }
            }
        )", port);

        TestExport(runtime, ++txId, "/MyRoot", exportRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TString importRequest = Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Replication"
                destination_path: "/MyRoot/NewReplication"
              }
            }
        )", port);

        TestImport(runtime, ++txId, "/MyRoot", importRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/NewReplication"), {
            NLs::Finished,
            NLs::IsReplication,
        });
    }

    Y_UNIT_TEST_FLAG(TransferImport, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true)
            .InitYdbDriver(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.GetAppData().FeatureFlags.SetEnableReplication(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        THashMap<TString, TTestDataWithScheme> bucketContent(2);
        bucketContent.emplace("/Table", GenerateTestData(R"(
            columns {
                name: "key"
                type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
                name: "value"
                type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )"));
        bucketContent.emplace("/Transfer", GenerateTestData(
            {
                EPathTypeTransfer,
                R"(
                    -- database: "/MyRoot"
                    -- backup root: "/MyRoot"
                    $transformation_lambda = ($msg) -> { return [ <| partition: $msg._partition, offset: $msg._offset, message: CAST($msg._data AS Utf8) |> ]; };

                    CREATE TRANSFER `Transfer`
                        FROM `/MyRoot/Topic` TO `/MyRoot/Table` USING $transformation_lambda
                    WITH (
                        CONNECTION_STRING = 'grpc://localhost:2135/?database=/MyRoot',
                        CONSUMER = 'consumerName',
                        BATCH_SIZE_BYTES = 8388608,
                        FLUSH_INTERVAL = Interval('PT60S')
                    );
                )"
            }
        ));

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Table"
                destination_path: "/MyRoot/Table"
              }
              items {
                source_prefix: "Transfer"
                destination_path: "/MyRoot/Transfer"
              }
            }
        )", port));

        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Transfer"), {
            NLs::Finished,
            NLs::IsTransfer,
        });
    }

    Y_UNIT_TEST_FLAG(TransferExportImport, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true)
            .InitYdbDriver(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.GetAppData().FeatureFlags.SetEnableReplication(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTransfer(runtime, ++txId, "/MyRoot", R"(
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
                        TransformLambda: "PRAGMA OrderedColumns;$transformation_lambda = ($msg) -> { return [ <| partition: $msg._partition, offset: $msg._offset, message: CAST($msg._data AS Utf8) |> ]; };$__ydb_transfer_lambda = $transformation_lambda;"
                        ConsumerName: "consumerName"
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TString exportRequest = Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_path: "/MyRoot/Transfer"
                    destination_prefix: "Transfer"
                }
                items {
                    source_path: "/MyRoot/Table"
                    destination_prefix: "Table"
                }
            }
        )", port);

        TestExport(runtime, ++txId, "/MyRoot", exportRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestDropTransfer(runtime, ++txId, "/MyRoot", "Transfer");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TString importRequest = Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_prefix: "Transfer"
                    destination_path: "/MyRoot/Transfer"
                }
                items {
                    source_prefix: "Table"
                    destination_path: "/MyRoot/Table"
                }
            }
        )", port);

        TestImport(runtime, ++txId, "/MyRoot", importRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Transfer"), {
            NLs::Finished,
            NLs::IsTransfer,
        });
    }

    Y_UNIT_TEST(ExternalDataSourceImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecretCreation(false);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecrets(false);
        runtime.GetAppData().FeatureFlags.SetEnableExternalDataSources(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        THashMap<TString, TTestDataWithScheme> bucketContent(1);
        bucketContent.emplace("/DataSource", GenerateTestData(
            {
                EPathTypeExternalDataSource,
                R"(
                    -- database: "/MyRoot"
                    CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `DataSource`
                    WITH (
                        SOURCE_TYPE = 'ClickHouse',
                        LOCATION = 'https://clickhousedb.net',
                        PASSWORD_SECRET_NAME = 'password_secret',
                        AUTH_METHOD = 'BASIC',
                        DATABASE_NAME = 'clickhouse',
                        LOGIN = 'my_login',
                        PROTOCOL = 'NATIVE',
                        USE_TLS = 'TRUE'
                    );
                )"
            }
        ));

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "DataSource"
                destination_path: "/MyRoot/DataSource"
              }
            }
        )", port));

        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DataSource"), {
            NLs::Finished,
            NLs::IsExternalDataSource,
        });
    }

    Y_UNIT_TEST(ExternalDataSourceExportImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecretCreation(false);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecrets(false);
        runtime.GetAppData().FeatureFlags.SetEnableExternalDataSources(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        TestCreateExternalDataSource(runtime, ++txId, "/MyRoot", R"(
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
        )");
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TString exportRequest = Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_path: "/MyRoot/DataSource"
                    destination_prefix: "DataSource"
                }
            }
        )", port);

        TestExport(runtime, ++txId, "/MyRoot", exportRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestDropExternalDataSource(runtime, ++txId, "/MyRoot", "DataSource");
        env.TestWaitNotification(runtime, txId);

        TString importRequest = Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_prefix: "DataSource"
                    destination_path: "/MyRoot/DataSource"
                }
            }
        )", port);

        TestImport(runtime, ++txId, "/MyRoot", importRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DataSource"), {
            NLs::Finished,
            NLs::IsExternalDataSource,
        });
    }

    Y_UNIT_TEST(ExternalTableImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecretCreation(false);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecrets(false);
        runtime.GetAppData().FeatureFlags.SetEnableExternalDataSources(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        THashMap<TString, TTestDataWithScheme> bucketContent(2);
        bucketContent.emplace("/DataSource", GenerateTestData(
            {
                EPathTypeExternalDataSource,
                R"(
                    -- database: "/MyRoot"
                    CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `DataSource`
                    WITH (
                        SOURCE_TYPE = 'ObjectStorage',
                        LOCATION = 'https://s3.cloud.net/bucket',
                        AUTH_METHOD = 'AWS',
                        AWS_ACCESS_KEY_ID_SECRET_NAME = 'id_secret',
                        AWS_SECRET_ACCESS_KEY_SECRET_NAME = 'access_secret',
                        AWS_REGION = 'ru-central-1'
                    );
                )"
            }
        ));
        bucketContent.emplace("/ExternalTable", GenerateTestData(
            {
                EPathTypeExternalTable,
                R"(
                    -- database: "/MyRoot"
                    -- backup root: "/MyRoot"
                    CREATE EXTERNAL TABLE IF NOT EXISTS `ExternalTable` (
                        key Uint64 NOT NULL,
                        value1 Uint64?,
                        value2 Utf8 NOT NULL
                    ) WITH (
                        DATA_SOURCE = '/MyRoot/DataSource',
                        LOCATION = 'bucket'
                    )
                )"
            }
        ));

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "ExternalTable"
                destination_path: "/MyRoot/ExternalTable"
              }
              items {
                source_prefix: "DataSource"
                destination_path: "/MyRoot/DataSource"
              }
            }
        )", port));

        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/ExternalTable"), {
            NLs::Finished,
            NLs::IsExternalTable,
        });
    }

    Y_UNIT_TEST(ExternalTableImportToAnotherDatabase) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecretCreation(false);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecrets(false);
        runtime.GetAppData().FeatureFlags.SetEnableExternalDataSources(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        THashMap<TString, TTestDataWithScheme> bucketContent(2);
        bucketContent.emplace("/DataSource", GenerateTestData(
            {
                EPathTypeExternalDataSource,
                R"(
                    -- database: "/MyRoot"
                    CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `DataSource`
                    WITH (
                        SOURCE_TYPE = 'ObjectStorage',
                        LOCATION = 'https://s3.cloud.net/bucket',
                        AUTH_METHOD = 'AWS',
                        AWS_ACCESS_KEY_ID_SECRET_NAME = 'id_secret',
                        AWS_SECRET_ACCESS_KEY_SECRET_NAME = 'access_secret',
                        AWS_REGION = 'ru-central-1'
                    );
                )"
            }
        ));
        bucketContent.emplace("/ExternalTable", GenerateTestData(
            {
                EPathTypeExternalTable,
                R"(
                    -- database: "/AnotherRoot"
                    -- backup root: "/AnotherRoot"
                    CREATE EXTERNAL TABLE IF NOT EXISTS `ExternalTable` (
                        key Uint64 NOT NULL,
                        value1 Uint64?,
                        value2 Utf8 NOT NULL
                    ) WITH (
                        DATA_SOURCE = '/AnotherRoot/DataSource',
                        LOCATION = 'bucket'
                    )
                )"
            }
        ));

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(bucketContent), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "ExternalTable"
                destination_path: "/MyRoot/ExternalTable"
              }
              items {
                source_prefix: "DataSource"
                destination_path: "/MyRoot/DataSource"
              }
            }
        )", port));

        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/ExternalTable"), {
            NLs::Finished,
            NLs::IsExternalTable,
        });
    }

    Y_UNIT_TEST(ExternalTableExportImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecretCreation(false);
        runtime.GetAppData().FeatureFlags.SetDisableOldSecrets(false);
        runtime.GetAppData().FeatureFlags.SetEnableExternalDataSources(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        TestCreateExternalDataSource(runtime, ++txId, "/MyRoot", R"(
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
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateExternalTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ExternalTable"
            SourceType: "General"
            DataSourcePath: "/MyRoot/DataSource"
            Location: "bucket"
            Columns { Name: "key" Type: "Uint64" NotNull: true }
            Columns { Name: "value1" Type: "Uint64" }
            Columns { Name: "value2" Type: "Utf8" NotNull: true }
        )");
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TString exportRequest = Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_path: "/MyRoot/DataSource"
                    destination_prefix: "DataSource"
                }
                items {
                    source_path: "/MyRoot/ExternalTable"
                    destination_prefix: "ExternalTable"
                }
            }
        )", port);

        TestExport(runtime, ++txId, "/MyRoot", exportRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TestDropExternalTable(runtime, ++txId, "/MyRoot", "ExternalTable");
        env.TestWaitNotification(runtime, txId);

        TestDropExternalDataSource(runtime, ++txId, "/MyRoot", "DataSource");
        env.TestWaitNotification(runtime, txId);

        TString importRequest = Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_prefix: "ExternalTable"
                    destination_path: "/MyRoot/ExternalTable"
                }
                items {
                    source_prefix: "DataSource"
                    destination_path: "/MyRoot/DataSource"
                }
            }
        )", port);

        TestImport(runtime, ++txId, "/MyRoot", importRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/ExternalTable"), {
            NLs::Finished,
            NLs::IsExternalTable,
        });
    }

    Y_UNIT_TEST_FLAG(DisableIcbFlags, EnableDataShardDirectPartImport) {
        TTestBasicRuntime runtime;
        auto options = TTestEnvOptions()
            .RunFakeConfigDispatcher(true)
            .SetupKqpProxy(true)
            .InitYdbDriver(true);
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
        runtime.GetAppData().FeatureFlags.SetEnableReplication(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        ui64 txId = 100;

        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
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
        env.TestWaitNotification(runtime, txId);

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock({}, TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        TString exportRequest = Sprintf(R"(
            ExportToS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_path: "/MyRoot/Replication"
                    destination_prefix: "Replication"
                }
            }
        )", port);

        TestExport(runtime, ++txId, "/MyRoot", exportRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot");

        TString importRequest = Sprintf(R"(
            ImportFromS3Settings {
              endpoint: "localhost:%d"
              scheme: HTTP
              items {
                source_prefix: "Replication"
                destination_path: "/MyRoot/NewReplication"
              }
            }
        )", port);

        TControlBoard::SetValue(0, runtime.GetAppData().Icb->BackupControls.S3Controls.EnableAsyncReplicationImport);

        TestImport(runtime, ++txId, "/MyRoot", importRequest);
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(ShouldRestoreSystemViewPermissions, InterruptInheritance) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        ui64 txId = 100;

        const auto permissions = Sprintf(R"(
            actions {
                change_owner: "user1@builtin"
            }
            actions {
                grant {
                    subject: "user2@builtin"
                    permission_names: "ydb.generic.read"
                }
            }
            actions {
                grant {
                    subject: "user2@builtin"
                    permission_names: "ydb.generic.list"
                }
            }
            %s
        )", InterruptInheritance ? "interrupt_inheritance: true" : "");

        const auto data = GenerateTestData(
            {
                EPathTypeSysView,
                R"(
                    sys_view_id: 1
                    sys_view_name: "partition_stats"
                )"
            },
            {},
            permissions
        );

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        NACLib::TDiffACL diffACL;
        diffACL.SetInterruptInheritance(!InterruptInheritance);
        TestModifyACL(runtime, ++txId, "/MyRoot/.sys", "partition_stats", diffACL.SerializeAsString(), "");
        env.TestWaitNotification(runtime, txId);

        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_prefix: ""
                    destination_path: "/MyRoot/.sys/partition_stats"
                }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.sys/partition_stats"), {
            NLs::PathExist,
            NLs::IsSysView,
            NLs::HasOwner("user1@builtin"),
            NLs::HasRight("+R:user2@builtin"),
            NLs::HasRight("+L:user2@builtin"),
        });

        const auto describeResult = DescribePath(runtime, "/MyRoot/.sys/partition_stats");
        const NACLib::TACL acl(describeResult.GetPathDescription().GetSelf().GetACL());
        UNIT_ASSERT_VALUES_EQUAL(acl.GetInterruptInheritance(), InterruptInheritance);
    }

    Y_UNIT_TEST(SystemViewImportIcb) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto& controls = runtime.GetAppData().Icb->BackupControls.S3Controls;
        UNIT_ASSERT_VALUES_EQUAL(controls.EnableSysViewPermissionsImport.AtomicLoad()->Get(), 1);
        TControlBoard::SetValue(0, controls.EnableSysViewPermissionsExport);

        const auto data = GenerateTestData(
            {
                EPathTypeSysView,
                R"(
                    sys_view_id: 1
                    sys_view_name: "partition_stats"
                )"
            },
            {},
            R"(
                actions {
                    grant {
                        subject: "user@builtin"
                        permission_names: "ydb.generic.read"
                    }
                }
            )"
        );

        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        const auto request = Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_prefix: ""
                    destination_path: "/MyRoot/.sys/partition_stats"
                }
            }
        )", port);

        TControlBoard::SetValue(0, controls.EnableSysViewPermissionsImport);
        TestImport(runtime, ++txId, "/MyRoot", request);
        env.TestWaitNotification(runtime, txId);
        const auto result = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(
            NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues()),
            "unsupported scheme object type");

        TControlBoard::SetValue(1, controls.EnableSysViewPermissionsImport);
        TestImport(runtime, ++txId, "/MyRoot", request);
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot");
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.sys/partition_stats"), {
            NLs::IsSysView,
            NLs::HasRight("+R:user@builtin"),
        });
    }

    Y_UNIT_TEST(ShouldFailOnSystemViewWrongPath) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        ui64 txId = 100;

        const auto data = GenerateTestData(
            {
                EPathTypeSysView,
                R"(
                    sys_view_id: 1
                    sys_view_name: "partition_stats"
                )"
            },
            {}
        );

        TPortManager portManager;
        const ui16 port = portManager.GetPort();

        TS3Mock s3Mock(ConvertTestData(data), TS3Mock::TSettings(port));
        UNIT_ASSERT(s3Mock.Start());

        // Try to import partition_stats system view (sys_view_id=1) to a different system view path (nodes)
        // Import creation should succeed, but then fail during execution when compatibility check happens
        TestImport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ImportFromS3Settings {
                endpoint: "localhost:%d"
                scheme: HTTP
                items {
                    source_prefix: ""
                    destination_path: "/MyRoot/.sys/nodes"
                }
            }
        )", port));
        env.TestWaitNotification(runtime, txId);
        TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }
}

Y_UNIT_TEST_SUITE(TKesusImportTests) {
    using namespace NActors;

    namespace TEvKesus = NKikimr::NKesus::TEvKesus;

    const TString ResourcesKey = "/backup/coordination/rate_limiter_resources/001/create_rate_limiter.pb";
    const TString SemaphoreKey = "/backup/coordination/semaphores/001/create_semaphore.pb";
    const TString MetadataKey = "/backup/coordination/metadata.json";
    const TString NodeKey = "/backup/coordination/create_coordination_node.pb";
    const TString PermissionsKey = "/backup/coordination/permissions.pb";

    NKikimrSchemeOp::TImportKesus MakeResources(bool metering = false) {
        NKikimrSchemeOp::TImportKesus result;
        // Several roots and three levels, deliberately not in lexical order.
        for (const TString& path : {"z", "a", "a/z", "a/a", "a/a/leaf"}) {
            auto& resource = *result.add_resources();
            resource.set_resource_path(path);
            auto& drr = *resource.mutable_hierarchical_drr();
            if (path.find('/') == TString::npos) {
                drr.set_max_units_per_second(100);
                drr.set_max_burst_size_coefficient(1.5);
                drr.set_prefetch_coefficient(0.4);
                drr.set_prefetch_watermark(0.6);
                if (metering) {
                    auto& config = *resource.mutable_metering_config();
                    config.set_enabled(false);
                    config.set_report_period_ms(5000);
                    config.set_meter_period_ms(1000);
                    config.set_collect_period_sec(30);
                    config.set_provisioned_units_per_second(25);
                    auto& metric = *config.mutable_provisioned();
                    metric.set_enabled(false);
                    (*metric.mutable_labels())["kind"] = "test";
                    (*metric.mutable_metric_fields()->mutable_fields())["cloud_id"].set_string_value("cloud");
                }
            } else if (path.EndsWith("leaf")) {
                drr.set_immediately_fill_up_to(-123);
                drr.mutable_replicated_bucket()->set_report_interval_ms(321);
            }
        }
        return result;
    }

    NKikimrSchemeOp::TImportKesus MakeContents(bool metering = false) {
        auto result = MakeResources(metering);
        for (const TString& name : {"", "../binary", "/absolute/name"}) {
            auto& semaphore = *result.add_semaphores();
            semaphore.set_name(name);
            semaphore.set_limit(result.semaphores_size());
            semaphore.set_data(TString("a\0\xffz", 4));
        }
        return result;
    }

    NKikimrSchemeOp::TImportKesus NormalizeResources(const NKikimrSchemeOp::TImportKesus& resources) {
        NKikimrSchemeOp::TImportKesus result;
        for (const auto& resource : resources.resources()) {
            NKikimrKesus::TStreamingQuoterResource internal;
            FillRateLimiterDescription(internal, resource);
            FillRateLimiterDescription(*result.add_resources(), internal);
        }
        auto& items = *result.mutable_resources();
        std::sort(items.begin(), items.end(), [](const auto& lhs, const auto& rhs) {
            return lhs.resource_path() < rhs.resource_path();
        });
        return result;
    }

    class TKesusImportEnv {
    public:
        TKesusImportEnv()
            : Port(Ports.GetPort())
            , S3({}, TS3Mock::TSettings(Port))
            , Env(Runtime, TTestEnvOptions().EnablePermissionsExport(true).EnableChecksumsExport(true))
        {
            UNIT_ASSERT(S3.Start());
            Runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
            Runtime.GetAppData().FeatureFlags.SetEnableEncryptedExport(true);
            Runtime.GetAppData().FeatureFlags.SetEnableExportFiltering(true);
        }

        ui64 CreateNode(const TString& name = "Original") {
            TestCreateKesus(Runtime, ++TxId, "/MyRoot", TStringBuilder() << R"(
                Name: ")" << name << R"("
                Config {
                    self_check_period_millis: 1234
                    session_grace_period_millis: 5678
                    read_consistency_mode: CONSISTENCY_MODE_STRICT
                    attach_consistency_mode: CONSISTENCY_MODE_RELAXED
                    rate_limiter_counters_mode: RATE_LIMITER_COUNTERS_MODE_DETAILED
                }
            )");
            Env.TestWaitNotification(Runtime, TxId);
            return TabletId("/MyRoot/" + name);
        }

        ui64 TabletId(const TString& path = "/MyRoot/Restored") {
            const auto description = DescribePath(Runtime, path);
            UNIT_ASSERT_VALUES_EQUAL(description.GetStatus(), NKikimrScheme::StatusSuccess);
            UNIT_ASSERT(description.GetPathDescription().HasKesus());
            const ui64 id = description.GetPathDescription().GetKesus().GetKesusTabletId();
            UNIT_ASSERT(id);
            return id;
        }

        void AddResource(ui64 tabletId, const NKikimrKesus::TStreamingQuoterResource& resource) {
            auto request = MakeHolder<TEvKesus::TEvAddQuoterResource>();
            *request->Record.MutableResource() = resource;
            const auto sender = Runtime.AllocateEdgeActor();
            Runtime.SendToPipe(tabletId, sender, request.Release(), 0, GetPipeConfigWithRetries());
            auto response = Runtime.GrabEdgeEventRethrow<TEvKesus::TEvAddQuoterResourceResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS,
                response->Get()->Record.DebugString());
        }

        void AddSemaphore(ui64 tabletId, const TString& path,
            const Ydb::Coordination::SessionRequest::CreateSemaphore& semaphore)
        {
            const auto sender = Runtime.AllocateEdgeActor();
            Runtime.SendToPipe(tabletId, sender, new TEvKesus::TEvCreateSemaphore(
                path, semaphore.name(), semaphore.limit(), semaphore.data()), 0, GetPipeConfigWithRetries());
            auto response = Runtime.GrabEdgeEventRethrow<TEvKesus::TEvCreateSemaphoreResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS,
                response->Get()->Record.DebugString());
        }

        void AcquireSemaphore(const TString& path, const TString& name, bool ephemeral = false) {
            const ui64 tabletId = TabletId(path);
            const auto proxy = Runtime.AllocateEdgeActor();
            Runtime.SendToPipe(tabletId, proxy, new TEvKesus::TEvRegisterProxy(path, 1),
                0, GetPipeConfigWithRetries());
            auto registered = Runtime.GrabEdgeEventRethrow<TEvKesus::TEvRegisterProxyResult>(proxy);
            UNIT_ASSERT_VALUES_EQUAL(registered->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS);
            Runtime.SendToPipe(tabletId, proxy, new TEvKesus::TEvAttachSession(
                path, 1, 0, TDuration::Minutes(10).MilliSeconds(), "backup test"), 0, GetPipeConfigWithRetries());
            auto attached = Runtime.GrabEdgeEventRethrow<TEvKesus::TEvAttachSessionResult>(proxy);
            UNIT_ASSERT_VALUES_EQUAL(attached->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS);
            Runtime.SendToPipe(tabletId, proxy, new TEvKesus::TEvAcquireSemaphore(
                path, 1, attached->Get()->Record.GetSessionId(), name, 1, 0, "", ephemeral),
                0, GetPipeConfigWithRetries());
            auto acquired = Runtime.GrabEdgeEventRethrow<TEvKesus::TEvAcquireSemaphoreResult>(proxy);
            UNIT_ASSERT_VALUES_EQUAL(acquired->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(acquired->Get()->Record.GetAcquired());
        }

        Ydb::Coordination::SemaphoreDescription DescribeSemaphore(const TString& path, const TString& name,
            Ydb::StatusIds::StatusCode expected = Ydb::StatusIds::SUCCESS)
        {
            const auto sender = Runtime.AllocateEdgeActor();
            auto request = MakeHolder<TEvKesus::TEvDescribeSemaphore>();
            request->Record.SetKesusPath(path);
            request->Record.SetName(name);
            request->Record.SetIncludeOwners(true);
            request->Record.SetIncludeWaiters(true);
            Runtime.SendToPipe(TabletId(path), sender, request.Release(), 0, GetPipeConfigWithRetries());
            auto response = Runtime.GrabEdgeEventRethrow<TEvKesus::TEvDescribeSemaphoreResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetError().GetStatus(), expected,
                response->Get()->Record.DebugString());
            return response->Get()->Record.GetSemaphoreDescription();
        }

        void Populate(ui64 tabletId, const NKikimrSchemeOp::TImportKesus& resources) {
            for (const auto& resource : resources.resources()) {
                NKikimrKesus::TStreamingQuoterResource internal;
                FillRateLimiterDescription(internal, resource);
                AddResource(tabletId, internal);
            }
            for (const auto& semaphore : resources.semaphores()) {
                AddSemaphore(tabletId, "/MyRoot/Original", semaphore);
            }
        }

        NKikimrSchemeOp::TImportKesus DescribeResources(const TString& path = "/MyRoot/Restored") {
            const auto sender = Runtime.AllocateEdgeActor();
            auto request = MakeHolder<TEvKesus::TEvDescribeQuoterResources>();
            request->Record.SetRecursive(true);
            Runtime.SendToPipe(TabletId(path), sender, request.Release(), 0, GetPipeConfigWithRetries());
            auto response = Runtime.GrabEdgeEventRethrow<TEvKesus::TEvDescribeQuoterResourcesResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS,
                response->Get()->Record.DebugString());
            NKikimrSchemeOp::TImportKesus result;
            for (const auto& resource : response->Get()->Record.GetResources()) {
                FillRateLimiterDescription(*result.add_resources(), resource);
            }
            return NormalizeResources(result);
        }

        void AssertResources(const NKikimrSchemeOp::TImportKesus& expected, const TString& path = "/MyRoot/Restored") {
            const auto normalized = NormalizeResources(expected);
            const auto actual = DescribeResources(path);
            google::protobuf::util::DefaultFieldComparator comparator;
            comparator.set_treat_nan_as_equal(true);
            google::protobuf::util::MessageDifferencer differencer;
            differencer.set_field_comparator(&comparator);
            UNIT_ASSERT_C(differencer.Compare(normalized, actual),
                "Expected: " << normalized.DebugString() << "; actual: " << actual.DebugString());
        }

        void AssertContents(const NKikimrSchemeOp::TImportKesus& expected,
            const TString& path = "/MyRoot/Restored")
        {
            AssertResources(expected, path);
            const auto sender = Runtime.AllocateEdgeActor();
            Runtime.SendToPipe(TabletId(path), sender, new TEvKesus::TEvDescribeSemaphores(),
                0, GetPipeConfigWithRetries());
            auto response = Runtime.GrabEdgeEventRethrow<TEvKesus::TEvDescribeSemaphoresResult>(sender);
            const auto& record = response->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS, record.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(record.SemaphoresSize(), expected.semaphores_size());
            for (const auto& semaphore : record.GetSemaphores()) {
                const auto it = std::find_if(expected.semaphores().begin(), expected.semaphores().end(),
                    [&](const auto& item) { return item.name() == semaphore.GetName(); });
                UNIT_ASSERT_C(it != expected.semaphores().end(), semaphore.DebugString());
                UNIT_ASSERT_VALUES_EQUAL(semaphore.GetLimit(), it->limit());
                UNIT_ASSERT_VALUES_EQUAL(semaphore.GetData(), it->data());
                UNIT_ASSERT_VALUES_EQUAL(semaphore.GetCount(), 0);
                UNIT_ASSERT(!semaphore.GetEphemeral());
            }
        }

        void WriteFile(const TString& key, const TString& content, bool checksum = true) {
            S3.GetData()[key] = content;
            if (checksum) {
                S3.GetData()[key + ".sha256"] = NBackup::ComputeChecksum(content);
            }
        }

        void WriteBackup(const NKikimrSchemeOp::TImportKesus& contents, std::optional<bool> permissions = false) {
            NBackup::TMetadata metadata;
            metadata.SetVersion(1);
            if (permissions) {
                metadata.SetEnablePermissions(*permissions);
            }
            std::vector<NBackup::TRateLimiterResourceMetadata> resources;
            for (int i = 0; i < contents.resources_size(); ++i) {
                const auto& resource = contents.resources(i);
                const TString prefix = Sprintf("rate_limiter_resources/%03u", i + 1);
                resources.push_back({prefix, resource.resource_path()});
                Ydb::RateLimiter::CreateResourceRequest request;
                *request.mutable_resource() = resource;
                request.mutable_resource()->clear_resource_path();
                WriteFile("/backup/coordination/" + prefix + "/create_rate_limiter.pb", request.DebugString());
            }
            metadata.SetRateLimiterResources(std::move(resources));
            std::vector<NBackup::TSemaphoreMetadata> semaphores;
            for (int i = 0; i < contents.semaphores_size(); ++i) {
                const auto& semaphore = contents.semaphores(i);
                const TString prefix = Sprintf("semaphores/%03u", i + 1);
                semaphores.push_back({prefix, semaphore.name()});
                WriteFile("/backup/coordination/" + prefix + "/create_semaphore.pb", semaphore.DebugString());
            }
            metadata.SetSemaphores(std::move(semaphores));
            WriteFile("/backup/coordination/metadata.json", metadata.Serialize());
            WriteFile(NodeKey, R"(config { self_check_period_millis: 1234 session_grace_period_millis: 5678 })");
            if (permissions.value_or(false)) {
                WriteFile(PermissionsKey, R"(
                    actions { change_owner: "backup-owner" }
                    actions { grant { subject: "reader" permission_names: "ydb.generic.read" } }
                )");
            }
        }

        void WriteBackup(const TString& text, std::optional<bool> permissions = false) {
            NKikimrSchemeOp::TImportKesus contents;
            UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(text, &contents), text);
            WriteBackup(contents, permissions);
        }

        void Export(bool fs, bool encrypted,
            const TVector<std::pair<TString, TString>>& items = {{"/MyRoot/Original", "coordination"}})
        {
            NKikimrExport::TCreateExportRequest request;
            auto configure = [encrypted](auto* settings) {
                if (encrypted) {
                    settings->mutable_encryption_settings()->set_encryption_algorithm("AES-128-GCM");
                    settings->mutable_encryption_settings()->mutable_symmetric_key()->set_key("0123456789012345");
                }
            };
            if (fs) {
                auto* settings = request.MutableExportToFsSettings();
                configure(settings);
                settings->set_base_path(TempDir.Path());
                for (const auto& [source, destination] : items) {
                    auto* item = settings->add_items();
                    item->set_source_path(source);
                    item->set_destination_path(destination);
                }
            } else {
                auto* settings = request.MutableExportToS3Settings();
                configure(settings);
                settings->set_endpoint(TStringBuilder() << "localhost:" << Port);
                settings->set_scheme(Ydb::Export::ExportToS3Settings::HTTP);
                settings->set_destination_prefix("backup");
                for (const auto& [source, destination] : items) {
                    auto* item = settings->add_items();
                    item->set_source_path(source);
                    item->set_destination_prefix(destination);
                }
            }
            TestExport(Runtime, ++TxId, "/MyRoot", request.DebugString());
            Env.TestWaitNotification(Runtime, TxId);
            TestGetExport(Runtime, TxId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        }

        NKikimrImport::TCreateImportRequest MakeImport(bool fs = false, bool encrypted = false,
            const TVector<std::pair<TString, TString>>& items = {{"coordination", "/MyRoot/Restored"}})
        {
            NKikimrImport::TCreateImportRequest request;
            auto configure = [encrypted](auto* settings) {
                settings->set_number_of_retries(2);
                if (encrypted) {
                    settings->mutable_encryption_settings()->set_encryption_algorithm("AES-128-GCM");
                    settings->mutable_encryption_settings()->mutable_symmetric_key()->set_key("0123456789012345");
                }
            };
            if (fs) {
                auto* settings = request.MutableImportFromFsSettings();
                configure(settings);
                settings->set_base_path(TempDir.Path());
                for (const auto& [source, destination] : items) {
                    auto* item = settings->add_items();
                    item->set_source_path(source);
                    item->set_destination_path(destination);
                }
            } else {
                auto* settings = request.MutableImportFromS3Settings();
                configure(settings);
                settings->set_endpoint(TStringBuilder() << "localhost:" << Port);
                settings->set_scheme(Ydb::Import::ImportFromS3Settings::HTTP);
                if (encrypted) {
                    settings->set_source_prefix("backup");
                }
                for (const auto& [source, destination] : items) {
                    auto* item = settings->add_items();
                    item->set_source_prefix(encrypted ? source : "backup/" + source);
                    item->set_destination_path(destination);
                }
            }
            return request;
        }

        ui64 StartImport(const NKikimrImport::TCreateImportRequest& request, bool allowMetering = false,
            Ydb::StatusIds::StatusCode expected = Ydb::StatusIds::SUCCESS)
        {
            const ui64 id = ++TxId;
            auto event = MakeHolder<TEvImport::TEvCreateImportRequest>(id, "/MyRoot", request);
            event->Record.SetUserSID("importer@builtin");
            event->Record.SetCanRestoreRateLimiterMetering(allowMetering);
            AsyncSend(Runtime, TTestTxConfig::SchemeShard, event.Release());
            TAutoPtr<IEventHandle> handle;
            const auto* response = Runtime.GrabEdgeEvent<TEvImport::TEvCreateImportResponse>(handle);
            const auto& entry = response->Record.GetResponse().GetEntry();
            UNIT_ASSERT_VALUES_EQUAL_C(entry.GetStatus(), expected, entry.DebugString());
            return id;
        }

        void Finish(ui64 id, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, TStringBuf issue = {}) {
            Env.TestWaitNotification(Runtime, id);
            const auto response = TestGetImport(Runtime, id, "/MyRoot", status);
            if (issue) {
                UNIT_ASSERT_STRING_CONTAINS(
                    NYql::IssuesFromMessageAsString(response.GetResponse().GetEntry().GetIssues()), issue);
            }
            if (status == Ydb::StatusIds::SUCCESS) {
                UNIT_ASSERT_VALUES_EQUAL(response.GetResponse().GetEntry().GetProgress(), Ydb::Import::ImportProgress::PROGRESS_DONE);
            }
        }

        void AssertNotCreated() {
            TestDescribeResult(DescribePath(Runtime, "/MyRoot/Restored"), {NLs::PathNotExist});
        }

        void RebootSchemeShard() {
            RebootTablet(Runtime, TTestTxConfig::SchemeShard, Runtime.AllocateEdgeActor());
        }

        TPortManager Ports;
        const ui16 Port;
        TS3Mock S3;
        TTempDir TempDir;
        TTestBasicRuntime Runtime;
        TTestEnv Env;
        ui64 TxId = 100;
    };

    template <typename TEvent, typename TCheck>
    void TestCancelWithPendingEvent(TCheck check) {
        TKesusImportEnv t;
        t.WriteBackup(MakeContents());
        TBlockEvents<TEvent> replies(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("import event blocked before cancellation", [&] { return !replies.empty(); });
        TestCancelImport(t.Runtime, ++t.TxId, "/MyRoot", id);
        t.Finish(id, Ydb::StatusIds::CANCELLED);
        replies.Stop().Unblock();
        check(t);
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    bool IsKesusCreation(const TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        return record.TransactionSize() && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateKesus;
    }

    Y_UNIT_TEST_FLAGS(RoundTrip, Fs, Encrypted) {
        TKesusImportEnv t;
        auto resources = MakeContents(true);
        for (const TString& path : {".", "..", "../escaped", "semaphores", "metadata.json"}) {
            auto& resource = *resources.add_resources();
            resource.set_resource_path(path);
            resource.mutable_hierarchical_drr()->set_max_units_per_second(100);
        }
        t.Populate(t.CreateNode(), resources);
        t.AcquireSemaphore("/MyRoot/Original", "");
        t.AcquireSemaphore("/MyRoot/Original", "temporary", true);
        const auto acquired = t.DescribeSemaphore("/MyRoot/Original", "");
        UNIT_ASSERT_VALUES_EQUAL(acquired.count(), 1);
        UNIT_ASSERT_VALUES_EQUAL(acquired.owners_size(), 1);
        UNIT_ASSERT(t.DescribeSemaphore("/MyRoot/Original", "temporary").ephemeral());
        t.CreateNode("Empty");
        t.Export(Fs, Encrypted, {{"/MyRoot/Original", "coordination"}, {"/MyRoot/Empty", "empty"}});
        TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "Existing");
        t.Env.TestWaitNotification(t.Runtime, t.TxId);
        t.Finish(t.StartImport(t.MakeImport(Fs, Encrypted, {
            {"coordination", "/MyRoot/Existing/Restored"},
            {"empty", "/MyRoot/New/Deeper/Empty"},
        }), true));
        t.AssertContents(resources, "/MyRoot/Existing/Restored");
        t.AssertContents({}, "/MyRoot/New/Deeper/Empty");
        const auto released = t.DescribeSemaphore("/MyRoot/Existing/Restored", "");
        UNIT_ASSERT_VALUES_EQUAL(released.count(), 0);
        UNIT_ASSERT_VALUES_EQUAL(released.owners_size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(released.waiters_size(), 0);
        t.DescribeSemaphore("/MyRoot/Existing/Restored", "temporary", Ydb::StatusIds::NOT_FOUND);
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/New"), {NLs::IsDirectory});
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/New/Deeper"), {NLs::IsDirectory});
        for (const auto& [source, destination] : TVector<std::pair<TString, TString>>{
            {"/MyRoot/Original", "/MyRoot/Existing/Restored"},
            {"/MyRoot/Empty", "/MyRoot/New/Deeper/Empty"},
        }) {
            UNIT_ASSERT(t.TabletId(source) != t.TabletId(destination));
            auto original = DescribePath(t.Runtime, source).GetPathDescription().GetKesus().GetConfig();
            auto restored = DescribePath(t.Runtime, destination).GetPathDescription().GetKesus().GetConfig();
            original.clear_path();
            restored.clear_path();
            UNIT_ASSERT_C(google::protobuf::util::MessageDifferencer::Equals(original, restored), destination);
        }
    }

    Y_UNIT_TEST_FLAGS(KesusImportDisabled, Fs, Encrypted) {
        TKesusImportEnv t;
        t.CreateNode();
        t.Export(Fs, Encrypted);
        auto& control = t.Runtime.GetAppData().Icb->BackupControls.S3Controls.EnableKesusImport;
        UNIT_ASSERT_VALUES_EQUAL(control.AtomicLoad()->Get(), 1);
        TControlBoard::SetValue(0, control);
        const ui64 id = t.StartImport(t.MakeImport(Fs, Encrypted));
        t.Finish(id, Ydb::StatusIds::CANCELLED, "unsupported scheme object type");
        t.AssertNotCreated();
        t.RebootSchemeShard();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(DisableKesusImportBeforeSchemeReady, Fs) {
        TKesusImportEnv t;
        const auto resources = MakeResources();
        t.Populate(t.CreateNode(), resources);
        t.Export(Fs, false);
        TBlockEvents<TEvPrivate::TEvImportSchemeReady> replies(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport(Fs));
        t.Runtime.WaitFor("scheme downloaded before payload persisted", [&] { return !replies.empty(); });
        UNIT_ASSERT(replies.front()->Get()->Success);
        TControlBoard::SetValue(0, t.Runtime.GetAppData().Icb->BackupControls.S3Controls.EnableKesusImport);
        replies.Stop().Unblock();
        t.Finish(id, Ydb::StatusIds::CANCELLED, "EnableKesusImport");
        t.AssertNotCreated();
        t.RebootSchemeShard();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST(PreservesResourceOrderWithParentsBeforeChildren) {
        TKesusImportEnv t;
        const auto resources = MakeResources();
        // Legacy permissions metadata may omit permissions.pb; keep both Kesus lists.
        t.WriteBackup(resources, std::nullopt);
        TVector<TString> addedPaths;
        auto observer = t.Runtime.AddObserver<TEvKesus::TEvAddQuoterResource>([&](auto& ev) {
            addedPaths.push_back(ev->Get()->Record.GetResource().GetResourcePath());
        });
        t.Finish(t.StartImport(t.MakeImport()));
        t.AssertResources(resources);
        UNIT_ASSERT_VALUES_EQUAL(addedPaths.size(), resources.resources_size());
        for (int i = 0; i < resources.resources_size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(addedPaths[i], resources.resources(i).resource_path());
        }
    }

    Y_UNIT_TEST(InvalidMetadata) {
        TKesusImportEnv t;
        const TVector<std::pair<TString, TString>> cases = {
            {R"("rate_limiter_resources":[])", "must contain"},
            {R"("semaphores":[])", "must contain"},
            {R"("rate_limiter_resources":{},"semaphores":[])", "failed to parse metadata"},
            {R"("rate_limiter_resources":[],"semaphores":null)", "failed to parse metadata"},
            {R"("rate_limiter_resources":[{"export_prefix":1,"resource_path":"a"}],"semaphores":[])", "failed to parse metadata"},
            {R"("rate_limiter_resources":[],"semaphores":[{"export_prefix":"semaphores/001","name":1}])", "failed to parse metadata"},
        };
        auto check = [&](const TString& fields, TStringBuf issue) {
            t.WriteBackup(MakeContents());
            t.WriteFile(MetadataKey, TStringBuilder() << "{\"version\":1,\"permissions\":0," << fields << '}');
            const ui64 id = t.StartImport(t.MakeImport());
            t.Finish(id, Ydb::StatusIds::CANCELLED, issue);
            t.AssertNotCreated();
            TestForgetImport(t.Runtime, ++t.TxId, "/MyRoot", id);
        };
        for (const auto& [fields, issue] : cases) {
            check(fields, issue);
        }
    }

    Y_UNIT_TEST(EmptyMetadataIgnoresStaleFiles) {
        TKesusImportEnv t;
        t.WriteBackup(MakeContents());
        // Re-exporting an empty node replaces the lists but leaves old files.
        t.WriteBackup(NKikimrSchemeOp::TImportKesus());
        t.WriteFile(ResourcesKey, "corrupted stale resource");
        t.WriteFile(SemaphoreKey, "corrupted stale semaphore");
        t.Finish(t.StartImport(t.MakeImport()));
        t.AssertContents({});
    }

    Y_UNIT_TEST(InvalidSemaphoreFiles) {
        TKesusImportEnv t;
        for (const auto& [content, issue] : TVector<std::pair<TString, TString>>{
            {"name: {", "cannot parse semaphore"},
            {"name: \"wrong\" limit: 1", "Semaphore name differs"},
            {"limit: 0", "Invalid semaphore limit"},
            {"limit: 1 data: \"" + TString((1 << 20) + 1, 'a') + '"', "Invalid semaphore limit"},
        }) {
            t.WriteBackup(MakeContents());
            t.WriteFile(SemaphoreKey, content);
            const ui64 id = t.StartImport(t.MakeImport());
            t.Finish(id, Ydb::StatusIds::CANCELLED, issue);
            t.AssertNotCreated();
            TestForgetImport(t.Runtime, ++t.TxId, "/MyRoot", id);
        }
        auto contents = MakeContents();
        contents.mutable_semaphores(0)->set_name(TString(1025, 'a'));
        t.WriteBackup(contents);
        auto id = t.StartImport(t.MakeImport());
        t.Finish(id, Ydb::StatusIds::CANCELLED, "Invalid semaphore limit");
        t.AssertNotCreated();
        TestForgetImport(t.Runtime, ++t.TxId, "/MyRoot", id);
        t.WriteBackup(MakeContents());
        t.S3.GetData().erase(SemaphoreKey);
        t.Finish(t.StartImport(t.MakeImport()), Ydb::StatusIds::CANCELLED, "no semaphore file found");
        t.AssertNotCreated();
    }

    Y_UNIT_TEST(EmptyAdditionalFilesFailBeforeDownloadingContents) {
        TKesusImportEnv t;
        for (const TString& key : {ResourcesKey, SemaphoreKey}) {
            t.WriteBackup(MakeContents());
            t.WriteFile(key, "", false);
            const ui64 id = t.StartImport(t.MakeImport());
            t.Finish(id, Ydb::StatusIds::CANCELLED, "Coordination node file is empty");
            t.AssertNotCreated();
            TestForgetImport(t.Runtime, ++t.TxId, "/MyRoot", id);
        }
    }

    Y_UNIT_TEST_FLAG(EncryptedObjectIndexes, Semaphores) {
        TKesusImportEnv t;
        t.Populate(t.CreateNode(), MakeContents());
        t.Export(false, true);
        // Prefixes are obtained from the encrypted mapping; swapping ciphertext
        // must fail even if checksum validation is explicitly skipped.
        TVector<TString> keys;
        const TString suffix = Semaphores ? "/create_semaphore.pb.enc" : "/create_rate_limiter.pb.enc";
        for (const auto& [key, value] : t.S3.GetData()) {
            Y_UNUSED(value);
            if (key.EndsWith(suffix)) {
                keys.push_back(key);
            }
        }
        UNIT_ASSERT(keys.size() >= 2);
        std::swap(t.S3.GetData()[keys[0]], t.S3.GetData()[keys[1]]);
        auto request = t.MakeImport(false, true);
        request.MutableImportFromS3Settings()->set_skip_checksum_validation(true);
        t.Finish(t.StartImport(request), Ydb::StatusIds::CANCELLED);
        t.AssertNotCreated();
    }

    Y_UNIT_TEST_FLAG(LostSemaphoreResponse, Reboot) {
        TKesusImportEnv t;
        const auto contents = MakeContents();
        t.WriteBackup(contents);
        auto timers = t.Runtime.AddObserver<TEvSchemeShard::TEvDescribeSchemeResult>([&](auto& ev) {
            if (ev->Get()->GetRecord().GetPathDescription().HasKesus()) {
                t.Runtime.EnableScheduleForActor(ev->Recipient);
            }
        });
        bool first = true;
        TBlockEvents<TEvKesus::TEvCreateSemaphoreResult> replies(t.Runtime, [&](const auto&) {
            return std::exchange(first, false);
        });
        ui32 creates = 0;
        auto observer = t.Runtime.AddObserver<TEvKesus::TEvCreateSemaphore>([&](auto&) { ++creates; });
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("semaphore committed before reply", [&] { return !replies.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS);
        t.WriteBackup(NKikimrSchemeOp::TImportKesus());
        if (Reboot) {
            t.RebootSchemeShard();
        }
        t.Finish(id);
        t.AssertContents(contents);
        UNIT_ASSERT_VALUES_EQUAL(creates, contents.semaphores_size());
        replies.Stop().Unblock();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST_FLAGS(ExistingSemaphoreChecksDefinition, Conflicting, Reboot) {
        TKesusImportEnv t;
        const auto contents = MakeContents();
        t.WriteBackup(contents);
        TBlockEvents<TEvKesus::TEvCreateSemaphore> requests(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("first semaphore create blocked", [&] { return !requests.empty(); });
        requests.Stop();
        auto semaphore = contents.semaphores(0);
        if (Conflicting) {
            semaphore.set_data("changed");
            semaphore.set_limit(semaphore.limit() + 1);
        }
        t.AddSemaphore(t.TabletId(), "/MyRoot/Restored", semaphore);
        if (Reboot) {
            // Recovery compares the bulk description; otherwise Create returns
            // ALREADY_EXISTS and the restorer verifies a single description.
            t.RebootSchemeShard();
        } else {
            requests.Unblock();
        }
        t.Finish(id, Conflicting ? Ydb::StatusIds::CANCELLED : Ydb::StatusIds::SUCCESS,
            Conflicting ? "already exists with different settings" : "");
        if (!Conflicting) {
            t.AssertContents(contents);
        }
    }

    Y_UNIT_TEST_FLAG(UnexpectedSemaphoreIsRejected, Ephemeral) {
        TKesusImportEnv t;
        const auto contents = MakeContents();
        t.WriteBackup(contents);
        TBlockEvents<TEvKesus::TEvCreateSemaphore> requests(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("restorer before semaphore creation", [&] { return !requests.empty(); });
        requests.Stop();
        if (Ephemeral) {
            t.AcquireSemaphore("/MyRoot/Restored", contents.semaphores(0).name(), true);
            requests.Unblock();
        } else {
            auto extra = contents.semaphores(0);
            extra.set_name("unexpected");
            t.AddSemaphore(t.TabletId(), "/MyRoot/Restored", extra);
            t.RebootSchemeShard();
        }
        t.Finish(id, Ydb::StatusIds::CANCELLED,
            Ephemeral ? "ephemeral locks" : "Unexpected semaphore");
    }

    Y_UNIT_TEST(CancelWithPendingSemaphoreResponse) {
        TestCancelWithPendingEvent<TEvKesus::TEvCreateSemaphoreResult>([](auto& t) {
            auto expected = MakeContents();
            expected.mutable_semaphores()->DeleteSubrange(1, expected.semaphores_size() - 1);
            t.AssertContents(expected);
        });
    }

    Y_UNIT_TEST(DescribeSemaphoresFailureIsNotSuccess) {
        TKesusImportEnv t;
        t.WriteBackup(MakeContents());
        auto observer = t.Runtime.AddObserver<TEvKesus::TEvDescribeSemaphoresResult>([](auto& ev) {
            ev->Get()->Record.MutableError()->SetStatus(Ydb::StatusIds::INTERNAL_ERROR);
            ev->Get()->Record.MutableError()->AddIssues()->set_message("Injected semaphore describe failure");
        });
        t.Finish(t.StartImport(t.MakeImport()), Ydb::StatusIds::CANCELLED, "Injected semaphore describe failure");
        UNIT_ASSERT_VALUES_EQUAL(t.DescribeResources().resources_size(), 0);
    }

    Y_UNIT_TEST(InvalidResourceBackups) {
        struct TCase {
            TStringBuf Name;
            TString Content;
            TStringBuf Issue;
            bool NodeCreated = false;
        };
        const TCase cases[] = {
            {"ParentAfterChild", R"(
                resources { resource_path: "a/b" hierarchical_drr {} }
                resources { resource_path: "a" hierarchical_drr { max_units_per_second: 10 } }
            )", "Parent resource", true},
            {"NoncanonicalPath", R"(resources { resource_path: "/a/" hierarchical_drr { max_units_per_second: 10 } })",
                "Invalid or noncanonical resource path"},
            {"InvalidPathCharacters", R"(resources { resource_path: "a b" hierarchical_drr { max_units_per_second: 10 } })",
                "Invalid resource path.", true},
            {"EmptyResourcePath", R"(resources { hierarchical_drr { max_units_per_second: 10 } })",
                "Invalid or noncanonical resource path"},
            {"MissingParent", R"(resources { resource_path: "a/b" hierarchical_drr {} })",
                "Parent resource", true},
            {"MissingResourceType", R"(resources { resource_path: "a" })", "No resource properties"},
            {"MeteringWithoutPermission", MakeResources(true).DebugString(), "Setting metering is allowed only for administrators"},
        };
        TKesusImportEnv t;
        for (const auto& test : cases) {
            Cerr << "Invalid resource backup: " << test.Name << Endl;
            t.WriteBackup(test.Content);
            const TString destination = test.NodeCreated
                ? TString(TStringBuilder() << "/MyRoot/" << test.Name) : "/MyRoot/Restored";
            const ui64 id = t.StartImport(t.MakeImport(false, false, {{"coordination", destination}}));
            t.Finish(id, Ydb::StatusIds::CANCELLED, test.Issue);
            if (test.NodeCreated) {
                // Kesus rejects the first resource after the node has been created.
                t.AssertContents({}, destination);
            } else {
                t.AssertNotCreated();
            }
            // Finished operations still count towards MaxImports in this shared environment.
            TestForgetImport(t.Runtime, ++t.TxId, "/MyRoot", id);
        }
    }

    Y_UNIT_TEST(DuplicateObjectsFailBeforeRestoringContents) {
        TKesusImportEnv t;
        for (bool duplicateSemaphore : {false, true}) {
            auto contents = MakeContents();
            if (duplicateSemaphore) {
                auto duplicate = contents.semaphores(0);
                duplicate.set_limit(duplicate.limit() + 1);
                *contents.add_semaphores() = std::move(duplicate);
            } else {
                auto duplicate = contents.resources(0);
                duplicate.mutable_hierarchical_drr()->set_max_units_per_second(200);
                *contents.add_resources() = std::move(duplicate);
            }
            t.WriteBackup(contents);
            const TString destination = duplicateSemaphore
                ? "/MyRoot/DuplicateSemaphores" : "/MyRoot/DuplicateResources";
            const ui64 id = t.StartImport(t.MakeImport(false, false, {{"coordination", destination}}));
            t.Finish(id, Ydb::StatusIds::CANCELLED,
                duplicateSemaphore ? "Duplicate semaphore name" : "Duplicate resource path");
            // Restorer detects duplicates after node creation, before adding any contents.
            t.AssertContents({}, destination);
            TestForgetImport(t.Runtime, ++t.TxId, "/MyRoot", id);
        }
    }

    Y_UNIT_TEST(InvalidResourceFiles) {
        TKesusImportEnv t;
        for (const auto& [content, issue] : TVector<std::pair<TString, TString>>{
            {"resource {", "cannot parse rate limiter resource"},
            {"resource { future_algorithm { limit: 10 } }", "No resource properties"},
            {"resource { resource_path: \"wrong\" hierarchical_drr {} }", "Resource path differs"},
        }) {
            t.WriteBackup(MakeResources());
            t.WriteFile(ResourcesKey, content);
            const ui64 id = t.StartImport(t.MakeImport());
            t.Finish(id, Ydb::StatusIds::CANCELLED, issue);
            t.AssertNotCreated();
            TestForgetImport(t.Runtime, ++t.TxId, "/MyRoot", id);
        }
        t.WriteBackup(MakeResources());
        t.S3.GetData().erase(ResourcesKey);
        t.Finish(t.StartImport(t.MakeImport()), Ydb::StatusIds::CANCELLED, "no rate limiter resource file found");
        t.AssertNotCreated();
    }

    Y_UNIT_TEST_FLAG(CompatibleBackupFields, Empty) {
        TKesusImportEnv t;
        auto resources = Empty ? NKikimrSchemeOp::TImportKesus() : MakeContents();
        t.WriteBackup(resources);
        if (!Empty) {
            t.WriteFile(SemaphoreKey, t.S3.GetData().at(SemaphoreKey) + "future_semaphore_field: 3\nreq_id: 42\n");
            // Keep known properties and add unknown fields at both protobuf levels.
            TString content = t.S3.GetData().at(ResourcesKey);
            content.insert(content.rfind('}'), "future_resource_field: 1\n");
            t.WriteFile(ResourcesKey, content + "future_request_field: 2\n");
        }
        t.WriteFile(NodeKey, R"(
            path: "/OldDatabase/OldNode"
            config {
                path: "/OldDatabase/OldNode"
                self_check_period_millis: 1234
                session_grace_period_millis: 5678
                future_config_field: 1
            }
            future_node_field: 2
        )");
        t.Finish(t.StartImport(t.MakeImport()));
        const auto description = DescribePath(t.Runtime, "/MyRoot/Restored");
        const auto& config = description.GetPathDescription().GetKesus().GetConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.self_check_period_millis(), 1234);
        UNIT_ASSERT_VALUES_EQUAL(config.session_grace_period_millis(), 5678);
        t.AssertContents(resources);
    }

    Y_UNIT_TEST_FLAG(InvalidNumericPropertiesPreserveCommittedResources, Child) {
        TKesusImportEnv t;
        const TString parent = R"(resources { resource_path: "a" hierarchical_drr { max_units_per_second: 100 } })";
        t.WriteBackup(Child
            ? parent + R"(resources { resource_path: "a/b" hierarchical_drr { max_units_per_second: -1 } })"
            : R"(resources { resource_path: "a" hierarchical_drr { max_units_per_second: -1 } })");
        t.Finish(t.StartImport(t.MakeImport()), Ydb::StatusIds::CANCELLED, "MaxUnitsPerSecond");
        NKikimrSchemeOp::TImportKesus expected;
        if (Child) {
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(parent, &expected));
        }
        t.AssertResources(expected);
    }

    Y_UNIT_TEST_FLAG(InvalidMetricFields, WrongType) {
        TKesusImportEnv t;
        auto resources = MakeResources(true);
        auto* fields = resources.mutable_resources(0)->mutable_metering_config()->mutable_provisioned()->mutable_metric_fields()->mutable_fields();
        if (WrongType) {
            (*fields)["cloud_id"].set_number_value(1);
        } else {
            (*fields)["unknown"].set_string_value("value");
        }
        t.WriteBackup(resources);
        t.Finish(t.StartImport(t.MakeImport(), true), Ydb::StatusIds::CANCELLED,
            WrongType ? "Unsupported type for metric" : "Unsupported key for metric");
        t.AssertNotCreated();
    }

    Y_UNIT_TEST_FLAGS(ContentsChecksum, SkipValidation, Semaphores) {
        TKesusImportEnv t;
        const auto resources = MakeContents();
        t.WriteBackup(resources);
        t.S3.GetData()[(Semaphores ? SemaphoreKey : ResourcesKey) + ".sha256"] = "bad checksum";
        auto request = t.MakeImport();
        request.MutableImportFromS3Settings()->set_skip_checksum_validation(SkipValidation);
        const ui64 id = t.StartImport(request);
        if (SkipValidation) {
            t.Finish(id);
            t.AssertContents(resources);
        } else {
            t.Finish(id, Ydb::StatusIds::CANCELLED, "Checksum mismatch");
            t.AssertNotCreated();
        }
    }

    Y_UNIT_TEST_FLAG(Permissions, NoAcl) {
        TKesusImportEnv t;
        const auto contents = MakeContents();
        t.WriteBackup(contents, true);
        auto request = t.MakeImport();
        request.MutableImportFromS3Settings()->set_no_acl(NoAcl);
        t.Finish(t.StartImport(request));
        t.AssertContents(contents);
        const auto description = DescribePath(t.Runtime, "/MyRoot/Restored");
        if (NoAcl) {
            TestDescribeResult(description, {NLs::HasOwner("importer@builtin")});
        } else {
            TestDescribeResult(description, {NLs::HasOwner("backup-owner"), NLs::HasRight("+R:reader")});
        }
        t.S3.GetData().erase(PermissionsKey);
        request.MutableImportFromS3Settings()->mutable_items(0)->set_destination_path("/MyRoot/MissingPermissions");
        t.Finish(t.StartImport(request), NoAcl ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::CANCELLED);
        if (NoAcl) {
            t.AssertContents(contents, "/MyRoot/MissingPermissions");
        } else {
            TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/MissingPermissions"), {NLs::PathNotExist});
        }
    }

    Y_UNIT_TEST_FLAG(KesusCommitSizeLimit, ExceedsLimit) {
        TKesusImportEnv t;
        TControlBoard::SetValue(8, t.Runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        auto contents = MakeContents();
        contents.clear_semaphores();
        for (ui32 i = 0; i < (ExceedsLimit ? 9 : 6); ++i) {
            auto* semaphore = contents.add_semaphores();
            semaphore->set_name(ToString(i));
            semaphore->set_limit(i + 1);
            semaphore->set_data(TString(1024 * 1024, 'a' + i));
        }
        UNIT_ASSERT_VALUES_EQUAL(contents.ByteSizeLong() > 8 * 1024 * 1024, ExceedsLimit);
        t.WriteBackup(contents, true);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> creates(t.Runtime, IsKesusCreation);
        const ui64 id = t.StartImport(t.MakeImport());
        if (ExceedsLimit) {
            t.Finish(id, Ydb::StatusIds::CANCELLED, "Kesus backup exceeds the maximum commit size");
            UNIT_ASSERT(creates.empty());
            t.AssertNotCreated();
            t.RebootSchemeShard();
            t.Finish(id, Ydb::StatusIds::CANCELLED, "Kesus backup exceeds the maximum commit size");
            t.AssertNotCreated();
            TestForgetImport(t.Runtime, ++t.TxId, "/MyRoot", id);

            // A rejected backup must not prevent another import to the same path.
            creates.Stop();
            const auto small = MakeContents();
            t.WriteBackup(small);
            t.Finish(t.StartImport(t.MakeImport()));
            t.AssertContents(small);
        } else {
            t.Runtime.WaitFor("snapshot committed before creating the node", [&] { return !creates.empty(); });
            t.AssertNotCreated();
            t.S3.GetData().clear();
            creates.Stop();
            t.RebootSchemeShard();
            t.Finish(id);
            t.AssertContents(contents);
            TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Restored"),
                {NLs::HasOwner("backup-owner"), NLs::HasRight("+R:reader")});
            creates.Unblock();
        }
    }

    Y_UNIT_TEST(KesusCommitSizeIncludesMetadata) {
        TKesusImportEnv t;
        TControlBoard::SetValue(8, t.Runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        constexpr size_t limitBytes = 7 * 1024 * 1024; // 1 MB reserved for other commit data.
        NKikimrSchemeOp::TImportKesus contents;
        for (ui32 i = 0; i < 7; ++i) {
            auto* semaphore = contents.add_semaphores();
            semaphore->set_name(ToString(i) + TString(900, 's'));
            semaphore->set_limit(i + 1);
            semaphore->set_data(TString(1024 * 1024, 'a' + i));
        }
        // The payload alone fits, but names are also stored in the metadata.
        auto* data = contents.mutable_semaphores(6)->mutable_data();
        data->resize(data->size() - (contents.ByteSizeLong() - limitBytes + 1024));
        t.WriteBackup(contents);
        UNIT_ASSERT(contents.ByteSizeLong() < limitBytes);
        UNIT_ASSERT(contents.ByteSizeLong() + t.S3.GetData().at(MetadataKey).size() > limitBytes);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> creates(t.Runtime, IsKesusCreation);
        t.Finish(t.StartImport(t.MakeImport()), Ydb::StatusIds::CANCELLED,
            "Kesus backup exceeds the maximum commit size");
        UNIT_ASSERT(creates.empty());
        t.AssertNotCreated();
    }

    Y_UNIT_TEST(RebootBeforeSchemeReadyPreservesMeteringPermission) {
        TKesusImportEnv t;
        const auto resources = MakeResources(true);
        t.WriteBackup(resources);
        TBlockEvents<TEvPrivate::TEvImportSchemeReady> replies(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport(), true);
        t.Runtime.WaitFor("metering validated before payload persisted", [&] { return !replies.empty(); });
        UNIT_ASSERT(replies.front()->Get()->Success);
        replies.Stop();
        t.RebootSchemeShard();
        // The new getter reads the backup again and must authorize it using the saved permission.
        t.Finish(id);
        t.AssertResources(resources);
        replies.Unblock();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST_FLAG(RebootReplaysSavedResourcesAfterLostAddResponse, NaN) {
        TKesusImportEnv t;
        auto resources = MakeContents(true);
        if (NaN) {
            resources.mutable_resources(0)->mutable_hierarchical_drr()->set_max_burst_size_coefficient(
                std::numeric_limits<double>::quiet_NaN());
        }
        t.WriteBackup(resources);
        TBlockEvents<TEvKesus::TEvAddQuoterResourceResult> replies(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport(), true);
        t.Runtime.WaitFor("first resource committed before reply", [&] { return !replies.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS);
        // The persisted payload must survive the restart even if the source is replaced.
        t.WriteBackup(NKikimrSchemeOp::TImportKesus());
        // Disabling the feature must not prevent an already persisted import from resuming.
        TControlBoard::SetValue(0, t.Runtime.GetAppData().Icb->BackupControls.S3Controls.EnableKesusImport);
        replies.Stop();
        t.RebootSchemeShard();
        t.Finish(id);
        t.AssertContents(resources);
        replies.Unblock();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST_FLAG(LostAddResponseIsReconciledWithoutReboot, NaN) {
        TKesusImportEnv t;
        auto resources = MakeResources(true);
        if (NaN) {
            resources.mutable_resources(0)->mutable_hierarchical_drr()->set_max_burst_size_coefficient(
                std::numeric_limits<double>::quiet_NaN());
        }
        t.WriteBackup(resources);
        auto timers = t.Runtime.AddObserver<TEvSchemeShard::TEvDescribeSchemeResult>([&](auto& ev) {
            if (ev->Get()->GetRecord().GetPathDescription().HasKesus()) {
                t.Runtime.EnableScheduleForActor(ev->Recipient);
            }
        });
        bool blockFirst = true;
        TBlockEvents<TEvKesus::TEvAddQuoterResourceResult> replies(t.Runtime, [&](const auto&) {
            return std::exchange(blockFirst, false);
        });
        ui32 rootAdds = 0;
        auto adds = t.Runtime.AddObserver<TEvKesus::TEvAddQuoterResource>([&](auto& ev) {
            rootAdds += ev->Get()->Record.GetResource().GetResourcePath() == resources.resources(0).resource_path();
        });
        const ui64 id = t.StartImport(t.MakeImport(), true);
        t.Finish(id);
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rootAdds, 1); // Retry describes the committed Add instead of adding it again.
        t.AssertResources(resources);
        replies.Stop().Unblock();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST_FLAG(RebootRejectsDifferentNaNValue, SavedNaN) {
        TKesusImportEnv t;
        auto resources = MakeResources();
        const double nan = std::numeric_limits<double>::quiet_NaN();
        resources.mutable_resources(0)->mutable_hierarchical_drr()->set_max_burst_size_coefficient(SavedNaN ? nan : 1.5);
        t.WriteBackup(resources);
        // Store a different value before the Add reply is lost, then compare it
        // with the saved backup on recovery: NaN must never equal a finite value.
        bool replaceFirst = true;
        auto observer = t.Runtime.AddObserver<TEvKesus::TEvAddQuoterResource>([&](auto& ev) {
            if (std::exchange(replaceFirst, false)) {
                ev->Get()->Record.MutableResource()->MutableHierarchicalDRRResourceConfig()->SetMaxBurstSizeCoefficient(
                    SavedNaN ? 1.5 : nan);
            }
        });
        TBlockEvents<TEvKesus::TEvAddQuoterResourceResult> replies(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("first resource committed before reply", [&] { return !replies.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS);
        replies.Stop();
        t.RebootSchemeShard();
        t.Finish(id, Ydb::StatusIds::CANCELLED, "already exists with different settings");
        const auto actual = t.DescribeResources();
        UNIT_ASSERT_VALUES_EQUAL(actual.resources_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(std::isnan(actual.resources(0).hierarchical_drr().max_burst_size_coefficient()), !SavedNaN);
        replies.Unblock();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(DescribeRetriesAreBounded, Semaphores) {
        TKesusImportEnv t;
        t.WriteBackup(MakeResources());
        auto timers = t.Runtime.AddObserver<TEvSchemeShard::TEvDescribeSchemeResult>([&](auto& ev) {
            if (ev->Get()->GetRecord().GetPathDescription().HasKesus()) {
                t.Runtime.EnableScheduleForActor(ev->Recipient);
            }
        });
        TBlockEvents<std::conditional_t<Semaphores,
            TEvKesus::TEvDescribeSemaphoresResult, TEvKesus::TEvDescribeQuoterResourcesResult>> replies(t.Runtime);
        auto request = t.MakeImport();
        request.MutableImportFromS3Settings()->set_number_of_retries(1);
        const ui64 id = t.StartImport(request);
        t.Finish(id, Ydb::StatusIds::CANCELLED, "Timed out restoring coordination node contents");
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 2); // Initial attempt plus the configured single retry.
        replies.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(t.DescribeResources().resources_size(), 0);
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_FLAG(RebootBeforePersistingResourceCompletion, Empty) {
        TKesusImportEnv t;
        const auto resources = Empty ? NKikimrSchemeOp::TImportKesus() : MakeContents();
        t.WriteBackup(resources);
        TBlockEvents<TEvPrivate::TEvImportKesusResult> replies(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("resources restored before completion persisted", [&] { return !replies.empty(); });
        UNIT_ASSERT(replies.front()->Get()->Success);
        UNIT_ASSERT_VALUES_EQUAL(TestGetImport(t.Runtime, id, "/MyRoot").GetResponse().GetEntry().GetProgress(),
            Ydb::Import::ImportProgress::PROGRESS_PREPARING);
        ui32 proposals = 0;
        auto observer = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            proposals += IsKesusCreation(ev);
        });
        replies.Stop();
        t.RebootSchemeShard();
        t.Finish(id);
        UNIT_ASSERT_VALUES_EQUAL(proposals, 0);
        t.AssertContents(resources);
        replies.Unblock();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(RebootBeforeCreateProposalIsDelivered) {
        TKesusImportEnv t;
        t.WriteBackup(MakeContents());
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(t.Runtime, IsKesusCreation);
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("create proposal pending before reboot", [&] { return !proposals.empty(); });
        const ui64 createTxId = proposals.front()->Get()->Record.GetTxId();
        proposals.Stop();
        TVector<ui64> repeatedProposals;
        auto observer = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            if (IsKesusCreation(ev)) {
                repeatedProposals.push_back(ev->Get()->Record.GetTxId());
            }
        });
        t.RebootSchemeShard();
        t.Finish(id);
        UNIT_ASSERT_VALUES_EQUAL(repeatedProposals.size(), 1);
        UNIT_ASSERT(repeatedProposals.front() != createTxId);
        t.AssertContents(MakeContents());
        proposals.Unblock();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST_FLAG(RebootAfterNodeCreation, AcceptedPersisted) {
        TKesusImportEnv t;
        t.WriteBackup(MakeContents());
        ui64 createTxId = 0;
        TActorId schemeShard;
        ui32 proposals = 0;
        auto observer = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            if (IsKesusCreation(ev)) {
                if (!createTxId) {
                    createTxId = ev->Get()->Record.GetTxId();
                    schemeShard = ev->Sender;
                } else {
                    UNIT_ASSERT(ev->Get()->Record.GetTxId() != createTxId);
                }
                ++proposals;
            }
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(t.Runtime, [&](const auto& ev) {
            return !AcceptedPersisted && createTxId && ev->Get()->Record.GetTxId() == createTxId;
        });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> notifications(t.Runtime, [&](const auto& ev) {
            return AcceptedPersisted && createTxId && ev->Get()->Record.GetTxId() == createTxId
                && ev->Recipient == schemeShard;
        });
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("creation reply blocked before reboot", [&] {
            return AcceptedPersisted ? !notifications.empty() : !replies.empty();
        });
        // Cover both re-proposing an unconfirmed creation and subscribing to a saved WaitTxId.
        t.Env.TestWaitNotification(t.Runtime, createTxId);
        const ui64 originalTablet = t.TabletId();
        replies.Stop();
        notifications.Stop();
        t.RebootSchemeShard();
        t.Finish(id);
        UNIT_ASSERT_VALUES_EQUAL(proposals, AcceptedPersisted ? 1 : 2);
        UNIT_ASSERT_VALUES_EQUAL(t.TabletId(), originalTablet);
        t.AssertContents(MakeContents());
        replies.Unblock();
        notifications.Unblock();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(CreationSuccessRestoresContents) {
        TKesusImportEnv t;
        t.WriteBackup(MakeContents());
        ui64 createTxId = 0;
        auto observer = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            if (IsKesusCreation(ev)) {
                createTxId = ev->Get()->Record.GetTxId();
            }
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(t.Runtime, [&](const auto& ev) {
            return createTxId && ev->Get()->Record.GetTxId() == createTxId;
        });
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("create result blocked", [&] { return !replies.empty(); });
        t.Env.TestWaitNotification(t.Runtime, createTxId);
        // A synchronous creation success must still restore contents before finishing the item.
        replies.front()->Get()->Record.SetStatus(NKikimrScheme::StatusSuccess);
        replies.Stop().Unblock();
        t.Finish(id);
        t.AssertContents(MakeContents());
    }

    Y_UNIT_TEST(CancelWithPendingAddResponse) {
        TestCancelWithPendingEvent<TEvKesus::TEvAddQuoterResourceResult>([](auto& t) {
            auto expected = MakeResources();
            expected.mutable_resources()->DeleteSubrange(1, expected.resources_size() - 1);
            t.AssertContents(expected);
        });
    }

    Y_UNIT_TEST(CancelWithPendingCreateProposal) {
        TKesusImportEnv t;
        t.WriteBackup(MakeResources());
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(t.Runtime, IsKesusCreation);
        ui32 addRequests = 0;
        auto observer = t.Runtime.AddObserver<TEvKesus::TEvAddQuoterResource>([&](const auto&) {
            ++addRequests;
        });
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("create proposal pending", [&] { return !proposals.empty(); });
        const ui64 createTxId = proposals.front()->Get()->Record.GetTxId();
        TestCancelImport(t.Runtime, ++t.TxId, "/MyRoot", id);
        t.Finish(id, Ydb::StatusIds::CANCELLED);
        // Cancellation cannot recall a proposal already sent to SchemeShard.
        proposals.Stop().Unblock();
        t.Env.TestWaitNotification(t.Runtime, createTxId);
        UNIT_ASSERT_VALUES_EQUAL(t.DescribeResources().resources_size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(addRequests, 0);
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST(CancelWithPendingCompletion) {
        TestCancelWithPendingEvent<TEvPrivate::TEvImportKesusResult>([](auto& t) {
            t.AssertContents(MakeContents());
        });
    }

    Y_UNIT_TEST(CancelWithPendingScheme) {
        TestCancelWithPendingEvent<TEvPrivate::TEvImportSchemeReady>([](auto& t) {
            t.AssertNotCreated();
        });
    }

    Y_UNIT_TEST(OtherItemFailureStopsResourcesRestorer) {
        TKesusImportEnv t;
        t.WriteBackup(MakeResources());
        t.WriteFile("/backup/broken/metadata.json", t.S3.GetData().at("/backup/coordination/metadata.json"));
        t.WriteFile("/backup/broken/create_coordination_node.pb", t.S3.GetData().at(NodeKey));
        t.WriteFile("/backup/broken/rate_limiter_resources/001/create_rate_limiter.pb", "resource {");
        auto request = t.MakeImport();
        auto* item = request.MutableImportFromS3Settings()->add_items();
        item->set_source_prefix("backup/broken");
        item->set_destination_path("/MyRoot/Broken");
        TBlockEvents<TEvPrivate::TEvImportSchemeReady> schemes(t.Runtime, [](const auto& ev) {
            return ev->Get()->ItemIdx == 1;
        });
        TBlockEvents<TEvKesus::TEvAddQuoterResourceResult> resources(t.Runtime);
        const ui64 id = t.StartImport(request);
        t.Runtime.WaitFor("one item restoring resources and another failing", [&] {
            return !schemes.empty() && !resources.empty();
        });
        UNIT_ASSERT(!schemes.front()->Get()->Success);
        schemes.Stop().Unblock();
        t.Finish(id, Ydb::StatusIds::CANCELLED);
        resources.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(t.DescribeResources().resources_size(), 1);
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Broken"), {NLs::PathNotExist});
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST(DescribeResourcesFailureIsNotSuccess) {
        TKesusImportEnv t;
        t.WriteBackup("resources: []\n");
        auto observer = t.Runtime.AddObserver<TEvKesus::TEvDescribeQuoterResourcesResult>([](auto& ev) {
            ev->Get()->Record.MutableError()->SetStatus(Ydb::StatusIds::INTERNAL_ERROR);
            ev->Get()->Record.MutableError()->AddIssues()->set_message("Injected describe failure");
        });
        t.Finish(t.StartImport(t.MakeImport()), Ydb::StatusIds::CANCELLED, "Injected describe failure");
    }

    Y_UNIT_TEST_FLAGS(RepeatedAddChecksFullDefinition, Conflicting, NaN) {
        TKesusImportEnv t;
        auto resources = MakeResources(true);
        if (NaN) {
            resources.mutable_resources(0)->mutable_hierarchical_drr()->set_max_burst_size_coefficient(
                std::numeric_limits<double>::quiet_NaN());
        }
        t.WriteBackup(resources);
        TBlockEvents<TEvKesus::TEvAddQuoterResource> requests(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport(), true);
        t.Runtime.WaitFor("first Add blocked", [&] { return !requests.empty(); });
        auto resource = requests.front()->Get()->Record.GetResource();
        if (Conflicting) {
            resource.MutableAccountingConfig()->SetProvisionedUnitsPerSecond(26);
        }
        requests.Stop();
        t.AddResource(t.TabletId(), resource);
        bool alreadyExists = false;
        auto observer = t.Runtime.AddObserver<TEvKesus::TEvAddQuoterResourceResult>([&](auto& ev) {
            alreadyExists |= ev->Get()->Record.GetError().GetStatus() == (NaN ? Ydb::StatusIds::BAD_REQUEST : Ydb::StatusIds::ALREADY_EXISTS);
        });
        requests.Unblock();
        t.Finish(id, Conflicting ? Ydb::StatusIds::CANCELLED : Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(alreadyExists);
        if (Conflicting) {
            const auto actual = t.DescribeResources();
            UNIT_ASSERT_VALUES_EQUAL(actual.resources_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(actual.resources(0).metering_config().provisioned_units_per_second(), 26);
        } else {
            t.AssertResources(resources);
        }
    }

    Y_UNIT_TEST(UnexpectedResourceIsRejectedOnRecovery) {
        TKesusImportEnv t;
        t.WriteBackup(MakeResources());
        TBlockEvents<TEvKesus::TEvAddQuoterResource> requests(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("restorer before adding resources", [&] { return !requests.empty(); });
        requests.Stop();
        auto extra = requests.front()->Get()->Record.GetResource();
        extra.SetResourcePath("unexpected");
        t.AddResource(t.TabletId(), extra);
        t.RebootSchemeShard();
        t.Finish(id, Ydb::StatusIds::CANCELLED, "Unexpected resource");
    }

    Y_UNIT_TEST(ExistingNodeIsRejected) {
        TKesusImportEnv t;
        t.WriteBackup(MakeResources());
        const ui64 tabletId = t.CreateNode("Restored");
        t.StartImport(t.MakeImport(), false, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(t.TabletId(), tabletId);
        UNIT_ASSERT_VALUES_EQUAL(t.DescribeResources().resources_size(), 0);
    }

    Y_UNIT_TEST(ParentMustBeADirectory) {
        TKesusImportEnv t;
        t.WriteBackup(MakeResources());
        const ui64 originalTablet = t.CreateNode("Blocker");
        auto request = t.MakeImport();
        request.MutableImportFromS3Settings()->mutable_items(0)->set_destination_path("/MyRoot/Blocker/Restored");
        t.Finish(t.StartImport(request), Ydb::StatusIds::CANCELLED);
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Blocker/Restored"), {NLs::PathNotExist});
        UNIT_ASSERT_VALUES_EQUAL(t.TabletId("/MyRoot/Blocker"), originalTablet);
        UNIT_ASSERT_VALUES_EQUAL(t.DescribeResources("/MyRoot/Blocker").resources_size(), 0);
    }

    Y_UNIT_TEST_FLAG(RebootDuringNestedCreation, Proposed) {
        TKesusImportEnv t;
        t.WriteBackup(MakeContents());
        auto request = t.MakeImport();
        request.MutableImportFromS3Settings()->mutable_items(0)->set_destination_path("/MyRoot/Nested/Deeper/Restored");
        ui64 createTxId = 0;
        auto observer = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            if (IsKesusCreation(ev)) {
                const auto& tx = ev->Get()->Record.GetTransaction(0);
                UNIT_ASSERT_VALUES_EQUAL(tx.GetWorkingDir(), "/MyRoot");
                UNIT_ASSERT_VALUES_EQUAL(tx.GetKesus().GetName(), "Nested/Deeper/Restored");
                createTxId = ev->Get()->Record.GetTxId();
            }
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(t.Runtime, [](const auto& ev) {
            return !Proposed && IsKesusCreation(ev);
        });
        TBlockEvents<TEvTxProcessing::TEvPlanStep> plans(t.Runtime, [&](const auto& ev) {
            if (Proposed && createTxId) {
                for (const auto& tx : ev->Get()->Record.GetTransactions()) {
                    if (tx.GetTxId() == createTxId) {
                        return true;
                    }
                }
            }
            return false;
        });
        const ui64 id = t.StartImport(request);
        t.Runtime.WaitFor("nested creation interrupted", [&] {
            return Proposed ? !plans.empty() : !proposals.empty();
        });
        proposals.Stop();
        plans.Stop();
        t.RebootSchemeShard();
        plans.Unblock();
        t.Finish(id);
        t.AssertContents(MakeContents(), "/MyRoot/Nested/Deeper/Restored");
        proposals.Unblock();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(CreationFailureRollsBackParentDirectories) {
        TKesusImportEnv t;
        t.WriteBackup(MakeContents());
        auto request = t.MakeImport();
        request.MutableImportFromS3Settings()->mutable_items(0)->set_destination_path("/MyRoot/Nested/Deeper/Restored");
        {
            auto observer = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([](auto& ev) {
                if (IsKesusCreation(ev)) {
                    // MkDir suboperations are proposed before Kesus validates its config.
                    ev->Get()->Record.MutableTransaction(0)->MutableKesus()->MutableConfig()->set_path("invalid");
                }
            });
            t.Finish(t.StartImport(request), Ydb::StatusIds::CANCELLED, "Setting path is not allowed");
        }
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Nested"), {NLs::PathNotExist});
        t.RebootSchemeShard();
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Nested"), {NLs::PathNotExist});
        t.Finish(t.StartImport(request));
        t.AssertContents(MakeContents(), "/MyRoot/Nested/Deeper/Restored");
    }

    Y_UNIT_TEST_FLAG(TwoItemsCreatingTheSameParent, InFlight) {
        TKesusImportEnv t;
        t.WriteBackup(MakeResources());
        auto request = t.MakeImport(false, false, {
            {"coordination", "/MyRoot/New/N1"}, {"coordination", "/MyRoot/New/N2"},
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(t.Runtime, IsKesusCreation);
        const ui64 id = t.StartImport(request);
        t.Runtime.WaitFor("both items decided to create the same parent", [&] { return proposals.size() >= 2; });
        const ui64 firstCreateTxId = proposals[0]->Get()->Record.GetTxId();
        const ui64 secondCreateTxId = proposals[1]->Get()->Record.GetTxId();
        const TActorId schemeShard = proposals[0]->Sender;
        TBlockEvents<TEvTxProcessing::TEvPlanStep> plans(t.Runtime, [&](const auto& ev) {
            if (InFlight) {
                for (const auto& tx : ev->Get()->Record.GetTransactions()) {
                    if (tx.GetTxId() == firstCreateTxId) {
                        return true;
                    }
                }
            }
            return false;
        });
        // In the completed case keep the first item's subscription alive while the second
        // sees an existing parent. In the in-flight case hold the actual parent creation.
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> notifications(t.Runtime, [&](const auto& ev) {
            return !InFlight && ev->Get()->Record.GetTxId() == firstCreateTxId && ev->Recipient == schemeShard;
        });
        proposals.Stop().Unblock(1);
        if (InFlight) {
            t.Runtime.WaitFor("first creation still in flight", [&] { return !plans.empty(); });
        } else {
            t.Env.TestWaitNotification(t.Runtime, firstCreateTxId);
        }
        bool secondProposalAnswered = false;
        auto observer = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == secondCreateTxId) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
                secondProposalAnswered = true;
            }
        });
        proposals.Unblock();
        t.Runtime.WaitFor("second Kesus proposal accepted", [&] { return secondProposalAnswered; });
        plans.Stop().Unblock();
        notifications.Stop().Unblock();
        t.Finish(id);
        t.AssertResources(MakeResources(), "/MyRoot/New/N1");
        t.AssertResources(MakeResources(), "/MyRoot/New/N2");
    }

    Y_UNIT_TEST_FLAG(ConcurrentNodeCreationBecomesImportDestination, InFlight) {
        TKesusImportEnv t;
        t.WriteBackup(MakeContents());
        bool blockFirst = true;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(t.Runtime, [&](const auto& ev) {
            if (blockFirst && IsKesusCreation(ev)) {
                blockFirst = false;
                return true;
            }
            return false;
        });
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("import checked destination before concurrent create", [&] { return !proposals.empty(); });
        const ui64 importCreateTxId = proposals.front()->Get()->Record.GetTxId();
        const ui64 foreignTxId = ++t.TxId;
        TBlockEvents<TEvTxProcessing::TEvPlanStep> plans(t.Runtime, [&](const auto& ev) {
            if (InFlight) {
                for (const auto& tx : ev->Get()->Record.GetTransactions()) {
                    if (tx.GetTxId() == foreignTxId) {
                        return true;
                    }
                }
            }
            return false;
        });
        TestCreateKesus(t.Runtime, foreignTxId, "/MyRoot", R"(Name: "Restored")");
        if (InFlight) {
            t.Runtime.WaitFor("concurrent creation still in flight", [&] { return !plans.empty(); });
        } else {
            t.Env.TestWaitNotification(t.Runtime, foreignTxId);
        }
        bool answered = false;
        auto observer = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxId() == importCreateTxId) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), InFlight
                    ? NKikimrScheme::StatusMultipleModifications : NKikimrScheme::StatusAlreadyExists);
                UNIT_ASSERT_VALUES_EQUAL(record.GetPathCreateTxId(), foreignTxId);
                answered = true;
            }
        });
        proposals.Stop().Unblock();
        t.Runtime.WaitFor("import creation result received", [&] { return answered; });
        plans.Stop().Unblock();
        t.Finish(id);
        const auto description = DescribePath(t.Runtime, "/MyRoot/Restored");
        UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().GetSelf().GetCreateTxId(), foreignTxId);
        t.AssertContents(MakeContents());
    }

    Y_UNIT_TEST(RebootDoesNotRestoreIntoReplacementNode) {
        TKesusImportEnv t;
        t.WriteBackup(MakeResources());
        TBlockEvents<TEvPrivate::TEvImportKesusResult> replies(t.Runtime);
        const ui64 id = t.StartImport(t.MakeImport());
        t.Runtime.WaitFor("restore completion blocked", [&] { return !replies.empty(); });
        const ui64 oldTablet = t.TabletId();
        TestDropKesus(t.Runtime, ++t.TxId, "/MyRoot", "Restored");
        t.Env.TestWaitNotification(t.Runtime, t.TxId);
        const ui64 replacementTablet = t.CreateNode("Restored");
        UNIT_ASSERT(replacementTablet != oldTablet);
        replies.Stop();
        t.RebootSchemeShard();
        t.Finish(id, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(t.TabletId(), replacementTablet);
        UNIT_ASSERT_VALUES_EQUAL(t.DescribeResources().resources_size(), 0);
        replies.Unblock();
        TestGetImport(t.Runtime, id, "/MyRoot", Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST(MixedTableAndKesus) {
        TKesusImportEnv t;
        t.Populate(t.CreateNode(), MakeContents());
        TestCreateTable(t.Runtime, ++t.TxId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        t.Env.TestWaitNotification(t.Runtime, t.TxId);
        t.Export(false, false, {{"/MyRoot/Original", "coordination"}, {"/MyRoot/Table", "table"}});
        t.Finish(t.StartImport(t.MakeImport(false, false, {
            {"coordination", "/MyRoot/Restored"}, {"table", "/MyRoot/RestoredTable"},
        })));
        t.AssertContents(MakeContents());
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/RestoredTable"), {NLs::PathExist, NLs::IsTable});
    }
}

Y_UNIT_TEST_SUITE(TImportWithRebootsTests) {
    struct TImportItem {
        TString SourcePrefix;
        TString DestinationPath;
    };

    static const TVector<TImportItem>& DefaultImportItems() {
        static const TVector<TImportItem> items = {{"", "/MyRoot/Table"}};
        return items;
    }

    TString MakeS3ImportRequestTpl(const TVector<TImportItem>& items, const TString& extraSettings = "") {
        TStringBuilder sb;
        sb << "ImportFromS3Settings { endpoint: \"localhost:%d\" scheme: HTTP ";
        if (extraSettings) sb << extraSettings << " ";
        for (const auto& item : items) {
            sb << "items { source_prefix: \"" << item.SourcePrefix
               << "\" destination_path: \"" << item.DestinationPath << "\" } ";
        }
        sb << "}";
        return sb;
    }

    TString MakeFsImportRequest(
        const TString& basePath,
        const TVector<TImportItem>& items,
        const TString& extraSettings = "")
    {
        TStringBuilder sb;
        sb << "ImportFromFsSettings { base_path: \"" << basePath << "\" ";
        if (extraSettings) sb << extraSettings << " ";
        for (const auto& item : items) {
            sb << "items { source_path: \"" << item.SourcePrefix
               << "\" destination_path: \"" << item.DestinationPath << "\" } ";
        }
        sb << "}";
        return sb;
    }

    void WriteFilesToFs(const TString& basePath, const THashMap<TString, TString>& data) {
        for (const auto& [key, value] : data) {
            TStringBuf relKey(key);
            while (relKey.StartsWith('/')) {
                relKey.Skip(1);
            }
            TFsPath filePath = TFsPath(basePath) / TString(relKey);
            filePath.Parent().MkDirs();
            TFileOutput out(filePath.GetPath());
            out.Write(value);
            out.Finish();
        }
    }

    template <bool IsFs>
    struct TImportEnv {
        TMaybe<TPortManager> PortManager;
        TMaybe<TS3Mock> S3MockInstance;
        TMaybe<TTempDir> TempDir;
        TString Request;

        TImportEnv(
            const THashMap<TString, TString>& data,
            const TVector<TImportItem>& items,
            const TString& extraSettings = "")
        {
            if constexpr (IsFs) {
                TempDir.ConstructInPlace();
                WriteFilesToFs(TempDir->Path(), data);
                Request = MakeFsImportRequest(TempDir->Path(), items, extraSettings);
            } else {
                PortManager.ConstructInPlace();
                ui16 port = PortManager->GetPort();
                S3MockInstance.ConstructInPlace(data, TS3Mock::TSettings(port));
                UNIT_ASSERT(S3MockInstance->Start());
                Request = Sprintf(MakeS3ImportRequestTpl(items, extraSettings).c_str(), port);
            }
        }

        void SetupRuntime(TTestActorRuntime& runtime) {
            if constexpr (IsFs) {
                runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
            }
        }
    };

    using TValidateExpressions = NKqp::NPrivateEvents::TEvValidateColumnExpressionsRequest;
    using TValidatedExpressions = NKqp::NPrivateEvents::TEvValidateColumnExpressionsResponse;

    const TString ExpressionKey = R"(
        columns { name: "key" type { optional_type { item { type_id: UTF8 } } } }
        primary_key: "key"
    )";
    const TString MixedExpressions = ExpressionKey + R"(
        columns {
            name: "stored"
            type { optional_type { item { type_id: UTF8 } } }
            generated_from_expression { expression: "key" mode: MODE_STORED }
        }
        columns {
            name: "virtual"
            type { optional_type { item { type_id: UTF8 } } }
            generated_from_expression { expression: "key" }
        }
        columns {
            name: "writable"
            type { optional_type { item { type_id: UTF8 } } }
            default_from_expression { expression: "'fallback'u" }
        }
    )";

    template <bool IsFs = false>
    struct TExpressionImportEnv {
        TTestBasicRuntime Runtime;
        TTestEnv Env;
        TImportEnv<IsFs> Storage;

        TExpressionImportEnv(const TString& schema = MixedExpressions, bool includePlain = false,
                const TString& destination = "/MyRoot/Table", bool setupKqp = true)
            : Env(Runtime, TTestEnvOptions().RunFakeConfigDispatcher(setupKqp).SetupKqpProxy(setupKqp))
            , Storage(MakeArchive(schema, includePlain), MakeItems(includePlain, destination))
        {
            Storage.SetupRuntime(Runtime);
            auto& flags = Runtime.GetAppData().FeatureFlags;
            flags.SetEnableDefaultFromExpression(true);
            flags.SetEnableGeneratedStored(true);
            flags.SetEnableGeneratedVirtual(true);
        }

        static THashMap<TString, TString> MakeArchive(const TString& schema, bool includePlain) {
            THashMap<TString, TTestDataWithScheme> tables;
            tables.emplace("expressions", TTestDataWithScheme(TString(schema),
                {TTestData("\"a1\",\"archivedStored\",\"archivedDefault\"\n", EmptyYsonStr)}));
            if (includePlain) {
                tables.emplace("plain", TTestDataWithScheme(TString(ExpressionKey),
                    {TTestData("\"b1\"\n", EmptyYsonStr)}));
            }
            return ConvertTestData(tables);
        }

        static TVector<TImportItem> MakeItems(bool includePlain, const TString& destination) {
            TVector<TImportItem> items{{"expressions", destination}};
            if (includePlain) {
                items.push_back({"plain", "/MyRoot/Plain"});
            }
            return items;
        }

        void Start(const TString& database = "/MyRoot") {
            TestImport(Runtime, 100, database, Storage.Request);
        }

        auto Finish(Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, const TString& database = "/MyRoot") {
            Env.TestWaitNotification(Runtime, 100);
            return TestGetImport(Runtime, 100, database, status);
        }

        void CheckMixedSchemaAndRows() {
            const auto desc = DescribePath(Runtime, "/MyRoot/Table", true, true);
            TestDescribeResult(desc, {NLs::PathExist});
            const auto& path = desc.GetPathDescription();
            auto checkColumn = [&](TStringBuf name, TStringBuf text, bool stored, bool writable) {
                const auto* column = FindIfPtr(path.GetTable().GetColumns(), [&](const auto& c) {
                    return c.GetName() == name;
                });
                UNIT_ASSERT_C(column && column->HasDefaultFromExpression(), name);
                const auto& expression = column->GetDefaultFromExpression();
                UNIT_ASSERT_VALUES_EQUAL(expression.GetExprText(), text);
                UNIT_ASSERT_VALUES_EQUAL(expression.GetStored(), stored);
                UNIT_ASSERT_VALUES_EQUAL(expression.GetWritable(), writable);
                UNIT_ASSERT_VALUES_EQUAL(expression.DependencyColumnNamesSize(), writable ? 0 : 1);
                if (!writable) {
                    UNIT_ASSERT_VALUES_EQUAL(expression.GetDependencyColumnNames(0), "key");
                }
            };
            checkColumn("stored", "key", true, false);
            checkColumn("virtual", "key", false, false);
            checkColumn("writable", "'fallback'u", true, true);

            const auto shard = path.GetTablePartitions(0).GetDatashardId();
            const auto rows = ReadTable(Runtime, shard, "Table", {"key"}, {"key", "stored", "writable"});
            NKqp::CompareYson(R"([[[[[["a1"];["archivedStored"];["archivedDefault"]]];%false]]])", rows);
        }
    };

    Y_UNIT_TEST(ImportPlainTableUnderDirectory) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        UNIT_ASSERT(!runtime.GetLocalServiceId(NKqp::MakeKqpCompileServiceID(runtime.GetNodeId())));

        const TString database = "/MyRoot";
        const TString destination = database + "/Directory/Table";
        TestMkDir(runtime, 90, database, "Directory");
        env.TestWaitNotification(runtime, 90);

        const TTestDataWithScheme backup(TString(ExpressionKey), {TTestData("\"b1\"\n", EmptyYsonStr)});
        TImportEnv<false> storage(ConvertTestData(backup), {{"", destination}});

        size_t requests = 0;
        auto observe = runtime.AddObserver<TValidateExpressions>([&](const auto&) { ++requests; });
        TestImport(runtime, 100, database, storage.Request);
        env.TestWaitNotification(runtime, 100);
        TestGetImport(runtime, 100, database, Ydb::StatusIds::SUCCESS);
        TestDescribeResult(DescribePath(runtime, destination), {NLs::PathExist, NLs::IsTable});
        UNIT_ASSERT_VALUES_EQUAL(requests, 0);
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressions, IsFs) {
        TExpressionImportEnv<IsFs> t(MixedExpressions, true);
        size_t requests = 0;
        auto observe = t.Runtime.template AddObserver<TValidateExpressions>([&](const auto& ev) {
            ++requests;
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetLogicalDatabase(), "/MyRoot");
        });
        t.Start();
        t.Finish();
        UNIT_ASSERT_VALUES_EQUAL(requests, 1);
        t.CheckMixedSchemaAndRows();
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Plain"), {NLs::PathExist});
    }

    Y_UNIT_TEST(ImportColumnExpressionsRejectsInvalidSchema) {
        TExpressionImportEnv<> t(ExpressionKey + R"(
            columns {
                name: "invalid"
                type { optional_type { item { type_id: UTF8 } } }
                generated_from_expression { expression: "missing_column" mode: MODE_STORED }
            }
        )");
        t.Start();
        const auto result = t.Finish(Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues()),
            "references an unknown column: missing_column");
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Table"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST_QUAD(ImportColumnExpressionsRejectsVirtualIndexColumnBeforeCreate, IndexKey, LocalBloom) {
        const TString schema = TStringBuilder() << MixedExpressions << R"(indexes { name: "by_column" )"
            << (IndexKey ? R"(index_columns: "virtual")" : R"(index_columns: "key" data_columns: "virtual")")
            << (LocalBloom ? " local_bloom_filter_index {} }" : " global_index {} }");
        TExpressionImportEnv<> t(schema);

        size_t validated = 0;
        auto responses = t.Runtime.AddObserver<TValidatedExpressions>([&](const auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
            ++validated;
        });
        size_t createProposals = 0;
        size_t restoreProposals = 0;
        auto proposals = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                createProposals += tx.GetOperationType() == ESchemeOpCreateIndexedTable;
                restoreProposals += tx.GetOperationType() == ESchemeOpRestore;
            }
        });

        t.Start();
        const auto result = t.Finish(Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(validated, 1);
        UNIT_ASSERT_C(createProposals == 0 && restoreProposals == 0,
            "CREATE proposals: " << createProposals << ", RESTORE proposals: " << restoreProposals);
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues()),
            IndexKey ? "VIRTUAL generated column 'virtual' cannot be used as an index key"
                     : "VIRTUAL generated column 'virtual' cannot be used as an index data column");
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Table"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(ImportColumnExpressionsRebuildsStoredIndex) {
        TExpressionImportEnv<> t(MixedExpressions + R"(
            indexes { name: "by_stored" index_columns: "stored" data_columns: "writable" global_index {} }
        )");
        size_t indexBuilds = 0;
        auto builds = t.Runtime.AddObserver<TEvIndexBuilder::TEvCreateRequest>([&](const auto&) {
            ++indexBuilds;
        });

        t.Start();
        t.Finish();
        t.CheckMixedSchemaAndRows();
        UNIT_ASSERT_VALUES_EQUAL(indexBuilds, 1);
        TestDescribeResult(DescribePrivatePath(t.Runtime, "/MyRoot/Table/by_stored", true, true), {
            NLs::PathExist,
            NLs::IndexKeys({"stored"}),
            NLs::IndexDataColumns({"writable"}),
            NLs::IndexState(EIndexStateReady),
        });

        const auto indexTable = DescribePrivatePath(t.Runtime, "/MyRoot/Table/by_stored/indexImplTable", true, true);
        const auto shard = indexTable.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        NKqp::CompareYson(R"([[[[[["a1"];["archivedStored"];["archivedDefault"]]];%false]]])",
            ReadTable(t.Runtime, shard, "indexImplTable", {"stored", "key"}, {"key", "stored", "writable"}));
    }

    void CheckReplicaImportKeepsPlaceholder(TExpressionImportEnv<>& t, TStringBuf issue,
            void (TFeatureFlags::*disableFeature)(bool) = nullptr, bool rebootBeforeDrop = false) {
        NTestSuiteTImportTests::CreateReplicaPlaceholder(t.Runtime, t.Env, 90);
        const auto placeholder = DescribePath(t.Runtime, "/MyRoot/Table").GetPathId();
        size_t validated = 0;
        auto responses = t.Runtime.AddObserver<TValidatedExpressions>([&](const auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
            ++validated;
        });
        size_t dropProposals = 0;
        auto proposals = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpDropTable) {
                    ++dropProposals;
                }
            }
        });
        TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> allocations(t.Runtime, [&](const auto& ev) {
            return disableFeature && ev->Cookie == 100;
        });

        t.Start();
        if (disableFeature) {
            t.Runtime.WaitFor("transaction allocation after scheme acceptance", [&] { return !allocations.empty(); });
            UNIT_ASSERT_VALUES_EQUAL(validated, 1);
            (t.Runtime.GetAppData().FeatureFlags.*disableFeature)(false);
            allocations.Stop();
            if (rebootBeforeDrop) {
                RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
            } else {
                allocations.Unblock();
            }
        }
        const auto result = t.Finish(Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues()), issue);
        UNIT_ASSERT_VALUES_EQUAL(validated, 1);

        const auto desc = DescribePath(t.Runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL_C(dropProposals, 0, desc.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetPathId(), placeholder);
        UNIT_ASSERT_VALUES_EQUAL(desc.GetPathDescription().GetTable().GetReplicationConfig().GetImportState(),
            TTableReplicationConfig::WAITING_IMPORT);
    }

    Y_UNIT_TEST(ReplicaImportKeepsPlaceholderForGeneratedPrimaryKey) {
        TExpressionImportEnv<> t(MixedExpressions + R"(primary_key: "stored")");
        CheckReplicaImportKeepsPlaceholder(t, "Generated column 'stored' cannot be part of the primary key");
    }

    Y_UNIT_TEST(ReplicaImportKeepsPlaceholderForStoredGeneratedColumnDependingOnSerial) {
        TExpressionImportEnv<> t(R"(
            columns {
                name: "key"
                type { optional_type { item { type_id: INT64 } } }
                from_sequence { name: "key_sequence" data_type { type_id: INT64 } }
            }
            primary_key: "key"
            columns {
                name: "generated"
                type { optional_type { item { type_id: INT64 } } }
                generated_from_expression { expression: "key + 1l" mode: MODE_STORED }
            }
        )");
        CheckReplicaImportKeepsPlaceholder(t, "STORED generated column 'generated' cannot depend on Serial column 'key'");
    }

    Y_UNIT_TEST_FLAG(ReplicaImportKeepsPlaceholderWhenGeneratedModeIsDisabled, Stored) {
        TExpressionImportEnv<> t;
        if constexpr (Stored) {
            CheckReplicaImportKeepsPlaceholder(t, "STORED GENERATED columns are disabled. Column: stored",
                &TFeatureFlags::SetEnableGeneratedStored, /*rebootBeforeDrop=*/true);
        } else {
            CheckReplicaImportKeepsPlaceholder(t, "VIRTUAL GENERATED columns are disabled. Column: virtual",
                &TFeatureFlags::SetEnableGeneratedVirtual);
        }
    }

    Y_UNIT_TEST(ReplicaImportKeepsPlaceholderWhenDefaultExpressionsAreDisabled) {
        TExpressionImportEnv<> t;
        CheckReplicaImportKeepsPlaceholder(t, "DEFAULT expressions are disabled. Column: writable",
            &TFeatureFlags::SetEnableDefaultFromExpression);
    }

    Y_UNIT_TEST(ReplicaImportKeepsPlaceholderForVirtualColumnInFamily) {
        TExpressionImportEnv<> t(ExpressionKey + R"(
            storage_settings {
                tablet_commit_log0 { media: "pool-kind-1" }
                tablet_commit_log1 { media: "pool-kind-1" }
            }
            columns {
                name: "virtual"
                type { optional_type { item { type_id: UTF8 } } }
                family: "data"
                generated_from_expression { expression: "key" }
            }
        )");
        CheckReplicaImportKeepsPlaceholder(t, "Cannot set column family for virtual generated column 'virtual'");
    }

    Y_UNIT_TEST(ReplicaImportKeepsPlaceholderForVirtualTtlColumn) {
        TExpressionImportEnv<> t(MixedExpressions + R"(
            ttl_settings {
                value_since_unix_epoch { column_name: "virtual" column_unit: UNIT_SECONDS expire_after_seconds: 1 }
            }
        )");
        CheckReplicaImportKeepsPlaceholder(t, "Cannot enable TTL on virtual generated column: 'virtual'");
    }

    Y_UNIT_TEST_FLAG(ReplicaImportKeepsPlaceholderForVirtualIndexColumn, IndexKey) {
        const TString index = IndexKey
            ? R"(indexes { name: "by_virtual" index_columns: "virtual" global_index {} })"
            : R"(indexes { name: "by_stored" index_columns: "stored" data_columns: "virtual" global_index {} })";
        TExpressionImportEnv<> t(MixedExpressions + index);
        CheckReplicaImportKeepsPlaceholder(t, IndexKey
            ? "VIRTUAL generated column 'virtual' cannot be used as an index key"
            : "VIRTUAL generated column 'virtual' cannot be used as an index data column");
    }

    Y_UNIT_TEST(ReplicaImportKeepsPlaceholderForVirtualFulltextRowId) {
        TExpressionImportEnv<> t(ExpressionKey + R"(
            columns {
                name: "__ydb_row_id"
                type { optional_type { item { type_id: UINT64 } } }
                generated_from_expression { expression: "1ul" }
            }
        )");
        CheckReplicaImportKeepsPlaceholder(t, "Column '__ydb_row_id' cannot be VIRTUAL GENERATED");
    }

    Y_UNIT_TEST(ReplicaImportKeepsPlaceholderForPostgreSQLExpression) {
        TExpressionImportEnv<> t(ExpressionKey + R"pb(
            columns {
                name: "pg_value"
                type { pg_type { type_name: "pgint8" oid: 20 } }
                default_from_expression { expression: "ToPg(42l)" }
            }
        )pb");
        t.Runtime.GetAppData().FeatureFlags.SetEnableTablePgTypes(true);
        t.Runtime.GetAppData().FeatureFlags.SetDisablePgCompatibility(false);
        CheckReplicaImportKeepsPlaceholder(t,
            "PostgreSQL types are not supported for columns with DEFAULT or GENERATED expressions: pg_value");
    }

    Y_UNIT_TEST_FLAG(ReplicaImportChecksRequiredStoragePool, PoolExists) {
        const char* poolKind = PoolExists ? "pool-kind-1" : "source-only-pool";
        TExpressionImportEnv<> t(MixedExpressions + Sprintf(R"pb(
            storage_settings {
                tablet_commit_log0 { media: "%s" }
                tablet_commit_log1 { media: "pool-kind-1" }
            }
        )pb", poolKind));

        if constexpr (!PoolExists) {
            CheckReplicaImportKeepsPlaceholder(t, "unable determine pool for syslog storage");
        } else {
            NTestSuiteTImportTests::CreateReplicaPlaceholder(t.Runtime, t.Env, 90);
            t.Start();
            t.Finish();
            NTestSuiteTImportTests::CheckImportedReplica(t.Runtime, "/MyRoot/Table");
            t.CheckMixedSchemaAndRows();
        }
    }

    Y_UNIT_TEST_FLAG(ReplicaImportColumnExpressions, RebootBeforeCreate) {
        TExpressionImportEnv<> t;
        NTestSuiteTImportTests::CreateReplicaPlaceholder(t.Runtime, t.Env, 90);
        const auto placeholder = DescribePath(t.Runtime, "/MyRoot/Table").GetPathId();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> create(t.Runtime, [](const auto& ev) {
            return RebootBeforeCreate && AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return tx.GetCreateIndexedTable().GetTableDescription().GetReplicationConfig().GetImportState()
                    == TTableReplicationConfig::IMPORTING;
            });
        });
        t.Start();
        if constexpr (RebootBeforeCreate) {
            t.Runtime.WaitFor("recreating replica after DROP", [&] { return !create.empty(); });
            TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Table"), {NLs::PathNotExist});
            create.Stop();
            RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
        }
        t.Finish();
        NTestSuiteTImportTests::CheckImportedReplica(t.Runtime, "/MyRoot/Table");
        UNIT_ASSERT_UNEQUAL(DescribePath(t.Runtime, "/MyRoot/Table").GetPathId(), placeholder);
        t.CheckMixedSchemaAndRows();
    }

    Y_UNIT_TEST(ReplicaImportColumnExpressionsCommitSizeLimit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().RunFakeConfigDispatcher(true).SetupKqpProxy(true)
            .EnableIndexMaterialization(true));
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableDefaultFromExpression(true);
        flags.SetEnableGeneratedStored(true);
        flags.SetEnableGeneratedVirtual(true);
        NTestSuiteTImportTests::CreateReplicaPlaceholder(runtime, env, 90, "Table", true);
        const auto placeholder = DescribePath(runtime, "/MyRoot/Table").GetPathId();

        // Both schemes fit separately. Together they exceed the 1 MiB preventive budget
        // with ample space before the executor's 2 MiB limit.
        const TString scheme = MixedExpressions + R"pb(
            columns {
                name: "payload"
                type { optional_type { item { type_id: UTF8 } } }
                from_literal {
                    type { optional_type { item { type_id: UTF8 } } }
                    value { text_value: ")pb" + TString(768_KB, 'a') + R"pb(" }
                }
            }
            indexes { name: "by_value" index_columns: "writable" global_index {} }
        )pb";
        TStringBuilder indexScheme;
        indexScheme << R"pb(
            columns { name: "writable" type { optional_type { item { type_id: UTF8 } } } }
            columns { name: "key" type { optional_type { item { type_id: UTF8 } } } }
            primary_key: ["writable", "key"]
            partition_at_keys {
        )pb";
        const TString splitPointSuffix(4_KB, 'x');
        for (ui32 i : xrange(96)) {
            indexScheme << R"pb(
                split_points {
                    type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                    value { items { text_value: ")pb" << Sprintf("%02u", i) << splitPointSuffix << R"pb(" } }
                }
            )pb";
        }
        indexScheme << "}";

        TImportEnv<false> storage(ConvertTestData({
            {"/table", TTestDataWithScheme(TString(scheme), {})},
            {"/table/by_value/indexImplTable", TTestDataWithScheme(TString(indexScheme), {})},
        }), {{"table", "/MyRoot/Table"}}, "index_population_mode: INDEX_POPULATION_MODE_IMPORT");
        TControlWrapper limit;
        auto& control = runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB;
        TControlBoard::RegisterSharedControl(limit, control);
        limit.Reset(2, 1, 4096);
        UNIT_ASSERT_VALUES_EQUAL(control.AtomicLoad()->Get(), 2);

        constexpr ui64 importId = 100;
        auto validation = runtime.AddObserver<TEvPrivate::TEvImportSchemeReady>([](const auto& ev) {
            UNIT_ASSERT_C(ev->Get()->Success, ev->Get()->Error);
            UNIT_ASSERT(ev->Get()->ValidatedColumns);
            UNIT_ASSERT_LT(ev->Get()->ValidatedColumns->ByteSizeLong(), 16_KB);
        });
        auto allocation = runtime.AddObserver<TEvTxAllocatorClient::TEvAllocate>([&](const auto& ev) {
            UNIT_ASSERT_UNEQUAL(ev->Cookie, importId);
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(runtime, [](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return IsIn({ESchemeOpDropTable, ESchemeOpCreateIndexedTable, ESchemeOpRestore}, tx.GetOperationType());
            });
        });
        TestImport(runtime, importId, "/MyRoot", storage.Request);
        env.TestWaitNotification(runtime, importId);

        const auto checkCancelled = [&] {
            const auto response = TestGetImport(runtime, importId, "/MyRoot", Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(response.GetResponse().GetEntry().GetIssues()),
                "Table backup with column expressions exceeds the SchemeShard commit redo budget");
            UNIT_ASSERT(proposals.empty());
            const auto dst = DescribePath(runtime, "/MyRoot/Table");
            UNIT_ASSERT_VALUES_EQUAL(dst.GetPathId(), placeholder);
            UNIT_ASSERT_VALUES_EQUAL(dst.GetPathDescription().GetTable().GetReplicationConfig().GetImportState(),
                TTableReplicationConfig::WAITING_IMPORT);
            const auto stored = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "ImportItems",
                {"ImportId", "Index"}, {"Scheme", "ValidatedColumns", "DstPathLocalId", "ReplicationConfig"});
            const auto& rows = stored.GetValue().GetStruct(0).GetOptional().GetStruct(0);
            UNIT_ASSERT_VALUES_EQUAL(rows.ListSize(), 1);
            for (ui32 i : xrange(4)) {
                UNIT_ASSERT(!rows.GetList(0).GetStruct(i).HasOptional());
            }
        };
        checkCancelled();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        checkCancelled();
        TestForgetImport(runtime, 101, "/MyRoot", importId);
        const auto stored = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "ImportItems",
            {"ImportId", "Index"}, {"Scheme"});
        UNIT_ASSERT_VALUES_EQUAL(stored.GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize(), 0);
    }

    Y_UNIT_TEST(ImportColumnExpressionsIgnoresResultAfterCancel) {
        TExpressionImportEnv<> t;
        TBlockEvents<TValidatedExpressions> responses(t.Runtime);
        t.Start();
        t.Runtime.WaitFor("column expressions validated", [&] { return !responses.empty(); });
        TestCancelImport(t.Runtime, 101, "/MyRoot", 100);
        t.Finish(Ydb::StatusIds::CANCELLED);
        responses.Stop().Unblock();
        t.Env.SimulateSleep(t.Runtime, TDuration::Seconds(1));
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Table"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsWithUnavailableKqp, CancelManually) {
        TExpressionImportEnv<true> t(MixedExpressions, /*includePlain=*/false, "/MyRoot/Table", /*setupKqp=*/false);
        t.Runtime.SetFastSimulatedTime(true);
        const auto compileService = NKqp::MakeKqpCompileServiceID(t.Runtime.GetNodeId());
        UNIT_ASSERT(!t.Runtime.GetLocalServiceId(compileService));

        TActorId getter;
        TMonotonic schemeDownloadedAt;
        auto schemeDownload = t.Runtime.AddObserver<NWrappers::NExternalStorage::TEvGetObjectResponse>([&](const auto& ev) {
            const auto& key = ev->Get()->Key;
            if (key && TStringBuf(*key).EndsWith("/expressions/scheme.pb")) {
                getter = ev->Recipient;
                schemeDownloadedAt = t.Runtime.GetCurrentMonotonicTime();
                t.Runtime.EnableScheduleForActor(getter);
            }
        });
        TMaybe<TMonotonic> undeliveredAt;
        auto undelivered = t.Runtime.AddObserver<TEvents::TEvUndelivered>([&](const auto& ev) {
            if (ev->Recipient == getter && ev->Get()->SourceType == TValidateExpressions::EventType) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Sender, compileService);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Reason, TEvents::TEvUndelivered::ReasonActorUnknown);
                UNIT_ASSERT(!undeliveredAt);
                undeliveredAt = t.Runtime.GetCurrentMonotonicTime();
            }
        });
        size_t unavailableLookups = 0;
        TBlockEvents<TEvDiscovery::TEvError> firstUnavailableLookup(t.Runtime, [&](const auto& ev) {
            if (ev->Recipient != getter) {
                return false;
            }
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(ev->Get()->Status),
                static_cast<int>(TEvDiscovery::TEvError::RESOLVE_ERROR));
            UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "Compute nodes are unavailable for database '/MyRoot'");
            return ++unavailableLookups == 1;
        });
        TBlockEvents<TEvPrivate::TEvImportSchemeReady> ready(t.Runtime);
        t.Start();
        t.Runtime.WaitFor("KQP discovery after undelivered column expression validation",
            [&] { return !firstUnavailableLookup.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(undeliveredAt);
        UNIT_ASSERT(ready.empty());
        const auto status = TestGetImport(t.Runtime, 100, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(status.GetResponse().GetEntry().GetProgress(), Ydb::Import::ImportProgress::PROGRESS_PREPARING);

        constexpr auto validationBudget = TDuration::Minutes(3);
        const auto earliestDeadline = schemeDownloadedAt + validationBudget;
        if constexpr (CancelManually) {
            UNIT_ASSERT_LT(t.Runtime.GetCurrentMonotonicTime(), earliestDeadline);
            TestCancelImport(t.Runtime, 101, "/MyRoot", 100);
            const auto cancelled = t.Finish(Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(cancelled.GetResponse().GetEntry().GetIssues()),
                "Cancelled manually");
            t.Runtime.WaitFor("cancelled scheme getter stopped",
                [&] { return !t.Runtime.FindActor(getter); }, TDuration::Seconds(5));

            firstUnavailableLookup.Stop().Unblock();
            t.Env.SimulateSleep(t.Runtime, validationBudget);
            UNIT_ASSERT(ready.empty());
            TestGetImport(t.Runtime, 100, "/MyRoot", Ydb::StatusIds::CANCELLED);
        } else {
            firstUnavailableLookup.Unblock(1);
            t.Runtime.WaitFor("scheme getter ran out of column expression validation time",
                [&] { return !ready.empty(); }, validationBudget);
            UNIT_ASSERT_GT(unavailableLookups, 1u);
            const auto& reply = *ready.front()->Get();
            UNIT_ASSERT(!reply.Success);
            UNIT_ASSERT(!reply.ValidatedColumns);
            UNIT_ASSERT_GE(reply.ValidationDeadline, earliestDeadline);
            UNIT_ASSERT_LE(reply.ValidationDeadline, *undeliveredAt + validationBudget);
            UNIT_ASSERT_GE(t.Runtime.GetCurrentMonotonicTime(), reply.ValidationDeadline);
            ready.Stop().Unblock();

            const auto cancelled = t.Finish(Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(cancelled.GetResponse().GetEntry().GetIssues()),
                "KQP column expression validation timed out");
        }
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Table"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(ImportColumnExpressionsRejectsDuplicateValidationResult) {
        TExpressionImportEnv<true> t;
        TBlockEvents<TValidatedExpressions> responses(t.Runtime);
        TBlockEvents<TEvPrivate::TEvImportSchemeReady> ready(t.Runtime);
        t.Start();
        t.Runtime.WaitFor("column expressions validated", [&] { return !responses.empty(); }, TDuration::Seconds(30));

        auto& response = responses.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(response.HasResult());
        auto& result = *response.MutableResult();
        UNIT_ASSERT_GT(result.ColumnsSize(), 0);
        const auto duplicate = result.GetColumns(0);
        result.AddColumns()->CopyFrom(duplicate);
        const auto error = "Duplicate validated column: " + duplicate.GetName();
        responses.Stop().Unblock();

        t.Runtime.WaitFor("scheme getter rejected duplicate validation result",
            [&] { return !ready.empty(); }, TDuration::Seconds(30));
        const auto& reply = *ready.front()->Get();
        UNIT_ASSERT(!reply.Success);
        UNIT_ASSERT(!reply.ValidatedColumns);
        UNIT_ASSERT_VALUES_EQUAL(reply.Error, error);
        ready.Stop().Unblock();

        const auto cancelled = t.Finish(Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(cancelled.GetResponse().GetEntry().GetIssues()), error);
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Table"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsChecksGetterReply, ExpireReply) {
        TExpressionImportEnv<true> t;
        const auto otherSender = t.Runtime.AllocateEdgeActor();
        TBlockEvents<TEvPrivate::TEvImportSchemeReady> ready(t.Runtime, [&](const auto& ev) {
            return ev->Sender != otherSender;
        });
        t.Start();
        t.Runtime.WaitFor("validated schema from the getter", [&] { return !ready.empty(); });
        const auto& event = ready.front();
        const auto& reply = *event->Get();
        UNIT_ASSERT(reply.Success);
        UNIT_ASSERT(reply.ValidatedColumns);

        TWaitForFirstEvent<TEvPrivate::TEvImportSchemeReady> otherReply(t.Runtime, [&](const auto& ev) {
            return ev->Sender == otherSender;
        });
        t.Runtime.SendAsync(new IEventHandle(event->GetRecipientRewrite(), otherSender,
            new TEvPrivate::TEvImportSchemeReady(reply.ImportId, reply.ItemIdx, false, "Unexpected scheme getter")));
        otherReply.Wait();

        const auto status = TestGetImport(t.Runtime, reply.ImportId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(status.GetResponse().GetEntry().GetProgress(), Ydb::Import::ImportProgress::PROGRESS_PREPARING);
        UNIT_ASSERT_LT(t.Runtime.GetCurrentMonotonicTime(), reply.ValidationDeadline);
        if constexpr (ExpireReply) {
            t.Runtime.UpdateCurrentMonotonicTime(reply.ValidationDeadline + TDuration::MicroSeconds(1));
        }
        ready.Stop().Unblock();

        if constexpr (ExpireReply) {
            const auto result = t.Finish(Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues()),
                "KQP column expression validation timed out");
            TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Table"), {NLs::PathNotExist});
        } else {
            t.Finish();
            t.CheckMixedSchemaAndRows();
        }
    }

    Y_UNIT_TEST(ImportColumnExpressionsRetriesOverload) {
        TExpressionImportEnv<> t;
        TVector<ui64> cookies;
        auto requests = t.Runtime.AddObserver<TValidateExpressions>([&](const auto& ev) {
            cookies.push_back(ev->Cookie);
        });
        TBlockEvents<TValidatedExpressions> responses(t.Runtime);
        t.Start();
        t.Runtime.WaitFor("first column expression validation result", [&] { return !responses.empty(); });
        auto& first = responses.front();
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        first->Get()->Record.SetStatus(Ydb::StatusIds::OVERLOADED);
        t.Runtime.EnableScheduleForActor(first->Recipient);
        responses.Stop().Unblock();
        t.Finish();
        UNIT_ASSERT_VALUES_EQUAL(cookies.size(), 2);
        UNIT_ASSERT_LT(cookies[0], cookies[1]);
        t.CheckMixedSchemaAndRows();
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsUsesConfiguredValidationTiming, CapInitialBackoff) {
        TExpressionImportEnv<true> t;
        constexpr auto totalTimeout = TDuration::Seconds(5);
        constexpr auto attemptTimeout = TDuration::Seconds(4);
        constexpr auto initialBackoff = TDuration::Seconds(CapInitialBackoff ? 5 : 2);
        constexpr auto maxBackoff = TDuration::Seconds(CapInitialBackoff ? 3 : 5);
        const auto expectedBackoff = Min(initialBackoff, maxBackoff);

        NKikimrConfig::TImmediateControlsConfig config;
        auto* options = config.MutableBackupControls()->MutableImportColumnExpressionValidation();
        options->SetTotalTimeoutMs(totalTimeout.MilliSeconds());
        options->SetAttemptTimeoutMs(attemptTimeout.MilliSeconds());
        options->SetInitialBackoffMs(initialBackoff.MilliSeconds());
        options->SetMaxBackoffMs(maxBackoff.MilliSeconds());
        auto& controlBoard = *t.Runtime.GetAppData().Icb;
        controlBoard.UpdateControls(config);

        size_t requestsSeen = 0;
        TMonotonic startedAt;
        TMonotonic retryStartedAt;
        auto requests = t.Runtime.AddObserver<TValidateExpressions>([&](const auto& ev) {
            const auto now = t.Runtime.GetCurrentMonotonicTime();
            if (++requestsSeen == 1) {
                startedAt = now;
            } else {
                UNIT_ASSERT_VALUES_EQUAL(requestsSeen, 2);
                UNIT_ASSERT_GE(now - retryStartedAt, expectedBackoff);
                UNIT_ASSERT_LE(now - retryStartedAt, expectedBackoff + expectedBackoff / 4);
            }
            const auto timeout = Min(attemptTimeout, startedAt + totalTimeout - now);
            const auto deadline = t.Runtime.GetCurrentTime() + timeout;
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetDeadlineMicros(), deadline.MicroSeconds());
        });
        TBlockEvents<TValidatedExpressions> responses(t.Runtime);
        t.Start();
        t.Runtime.WaitFor("first column expression validation result", [&] { return !responses.empty(); });

        // Restore the controls to their defaults while this validation is in flight.
        config.Clear();
        controlBoard.UpdateControls(config);
        auto& first = responses.front();
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        first->Get()->Record.SetStatus(Ydb::StatusIds::OVERLOADED);
        t.Runtime.SetFastSimulatedTime(true);
        t.Runtime.EnableScheduleForActor(first->Recipient);
        retryStartedAt = t.Runtime.GetCurrentMonotonicTime();
        responses.Stop().Unblock();

        t.Finish();
        UNIT_ASSERT_VALUES_EQUAL(requestsSeen, 2);
        t.CheckMixedSchemaAndRows();
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsRetriesLateSuccess, AdvanceWallClock) {
        TExpressionImportEnv<true> t;
        TVector<ui64> cookies;
        TActorId getter;
        TInstant deadline;
        auto requests = t.Runtime.AddObserver<TValidateExpressions>([&](const auto& ev) {
            if (cookies.empty()) {
                getter = ev->Sender;
                deadline = TInstant::MicroSeconds(ev->Get()->Record.GetDeadlineMicros());
            }
            cookies.push_back(ev->Cookie);
        });
        TBlockEvents<TEvents::TEvWakeup> firstTimeout(t.Runtime, [&](const auto& ev) {
            return !cookies.empty() && ev->Recipient == getter && ev->Get()->Tag == cookies.front();
        });
        TBlockEvents<TValidatedExpressions> responses(t.Runtime);
        t.Start();
        t.Runtime.WaitFor("first column expression validation result", [&] { return !responses.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(cookies.size(), 1);
        const auto& first = responses.front();
        UNIT_ASSERT_VALUES_EQUAL(first->Cookie, cookies.front());
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(first->Get()->Record.HasResult());

        const auto now = t.Runtime.GetCurrentTime();
        UNIT_ASSERT_LT(now, deadline);
        const auto elapsed = deadline - now + TDuration::Seconds(1);
        if constexpr (AdvanceWallClock) {
            t.Runtime.AdvanceCurrentTime(elapsed);
        } else {
            t.Runtime.UpdateCurrentMonotonicTime(t.Runtime.GetCurrentMonotonicTime() + elapsed);
        }
        t.Runtime.EnableScheduleForActor(getter);
        responses.Stop().Unblock();
        t.Finish();
        UNIT_ASSERT_VALUES_EQUAL(cookies.size(), 2);
        UNIT_ASSERT_LT(cookies[0], cookies[1]);
    }

    Y_UNIT_TEST(ImportColumnExpressionsPersistedBeforeCreate) {
        TExpressionImportEnv<> t;
        size_t requests = 0;
        auto observe = t.Runtime.AddObserver<TValidateExpressions>([&](const auto&) { ++requests; });
        TBlockEvents<TEvPrivate::TEvImportSchemeReady> ready(t.Runtime);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> create(t.Runtime, [](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return tx.GetOperationType() == ESchemeOpCreateIndexedTable;
            });
        });
        t.Start();
        t.Runtime.WaitFor("validation ready before persistence", [&] { return ready.size() == 1; });

        RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
        t.Runtime.WaitFor("validation repeated after reboot", [&] { return ready.size() == 2; });
        ready.Stop().Unblock();
        t.Runtime.WaitFor("persisted validation before CREATE", [&] { return !create.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(requests, 2);

        create.clear();
        RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
        t.Runtime.WaitFor("CREATE repeated after reboot", [&] { return !create.empty(); });
        create.Stop().Unblock();
        t.Finish();
        UNIT_ASSERT_VALUES_EQUAL(requests, 2);
        t.CheckMixedSchemaAndRows();
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsRejectsIncompatibleDestination, ExtraGeneratedColumn) {
        TExpressionImportEnv<> t;
        size_t validations = 0;
        auto responses = t.Runtime.AddObserver<TValidatedExpressions>([&](const auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
            ++validations;
        });
        size_t restores = 0;
        auto restoreObserver = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetOperationType() == ESchemeOpRestore) {
                    ++restores;
                }
            }
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> create(t.Runtime, [](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return tx.GetInternal() && tx.GetOperationType() == ESchemeOpCreateIndexedTable
                    && tx.GetCreateIndexedTable().GetTableDescription().GetIsRestore();
            });
        });
        t.Start();
        t.Runtime.WaitFor("import queued CREATE after validation", [&] { return !create.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(validations, 1);

        const TStringBuf defaultExpression = ExtraGeneratedColumn ? "'fallback'u" : "'changed'u";
        TStringBuilder destination;
        destination << R"pb(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns {
                Name: "stored" Type: "Utf8"
                DefaultFromExpression { ExprText: "key" Stored: true DependencyColumnNames: "key" }
            }
            Columns {
                Name: "virtual" Type: "Utf8"
                DefaultFromExpression { ExprText: "key" DependencyColumnNames: "key" }
            }
            Columns {
                Name: "writable" Type: "Utf8"
                DefaultFromExpression { ExprText: ")pb" << defaultExpression << R"pb(" Writable: true Stored: true }
            }
            KeyColumnNames: "key"
        )pb";
        if constexpr (ExtraGeneratedColumn) {
            destination << R"pb(
                Columns {
                    Name: "extra" Type: "Utf8"
                    DefaultFromExpression { ExprText: "key" DependencyColumnNames: "key" }
                }
            )pb";
        }
        TestCreateTable(t.Runtime, 101, "/MyRoot", destination);
        t.Env.TestWaitNotification(t.Runtime, 101);
        const auto competingPathId = DescribePath(t.Runtime, "/MyRoot/Table").GetPathId();
        UNIT_ASSERT(competingPathId);

        create.Stop().Unblock();
        t.Env.TestWaitNotification(t.Runtime, 100);
        UNIT_ASSERT_VALUES_EQUAL(restores, 0);
        const auto cancelled = TestGetImport(t.Runtime, 100, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(cancelled.GetResponse().GetEntry().GetIssues()),
            "Import destination schema does not match the validated schema");
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(t.Runtime, "/MyRoot/Table").GetPathId(), competingPathId);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(t.Runtime, "/MyRoot/Table"), 0);
    }

    void CheckImportColumnExpressionsLiteralDefault(TStringBuf archiveDefault, TStringBuf destinationDefault,
            bool archiveDefaultIsNull = false, bool destinationDefaultIsNull = false) {
        const auto makeDefault = [](TStringBuf field, TStringBuf value, bool isNull) -> TString {
            if (value.empty() && !isNull) {
                return {};
            }
            TStringBuilder literal;
            literal << field << R"pb( {
                type { optional_type { item { type_id: UTF8 } } }
                value { )pb";
            if (isNull) {
                literal << "null_flag_value: NULL_VALUE";
            } else {
                literal << "text_value: \"" << value << '"';
            }
            return literal << " } }";
        };
        const TString archiveLiteral = makeDefault("from_literal", archiveDefault, archiveDefaultIsNull);
        TExpressionImportEnv<> t(ExpressionKey + R"pb(
            columns {
                name: "value"
                type { optional_type { item { type_id: UTF8 } } }
        )pb" + archiveLiteral + R"pb(
            }
            columns {
                name: "writable"
                type { optional_type { item { type_id: UTF8 } } }
                default_from_expression { expression: "'fallback'u" }
            }
        )pb");
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> create(t.Runtime, [](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return tx.GetInternal() && tx.GetOperationType() == ESchemeOpCreateIndexedTable
                    && tx.GetCreateIndexedTable().GetTableDescription().GetIsRestore();
            });
        });
        size_t restores = 0;
        auto restoreObserver = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.GetOperationType() == ESchemeOpRestore) {
                    ++restores;
                }
            }
        });
        t.Start();
        t.Runtime.WaitFor("import queued CREATE after validation", [&] { return !create.empty(); });

        TestCreateTable(t.Runtime, 101, "/MyRoot", TString(R"pb(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8"
        )pb") + makeDefault("DefaultFromLiteral", destinationDefault, destinationDefaultIsNull) + R"pb(
            }
            Columns {
                Name: "writable" Type: "Utf8"
                DefaultFromExpression { ExprText: "'fallback'u" Writable: true Stored: true }
            }
            KeyColumnNames: "key"
        )pb");
        t.Env.TestWaitNotification(t.Runtime, 101);
        const auto table = DescribePath(t.Runtime, "/MyRoot/Table", true, true);
        UNIT_ASSERT(table.GetPathId());
        if (destinationDefaultIsNull) {
            const auto* column = FindIfPtr(table.GetPathDescription().GetTable().GetColumns(), [](const auto& c) {
                return c.GetName() == "value";
            });
            UNIT_ASSERT(column && column->HasDefaultFromLiteral());
            UNIT_ASSERT(column->GetDefaultFromLiteral().value().has_null_flag_value());
        }

        const bool sameDefault = archiveDefault == destinationDefault;
        create.Stop().Unblock();
        t.Env.TestWaitNotification(t.Runtime, 100);
        UNIT_ASSERT_VALUES_EQUAL(restores, sameDefault ? 1 : 0);
        if (!sameDefault) {
            const auto cancelled = TestGetImport(t.Runtime, 100, "/MyRoot", Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(cancelled.GetResponse().GetEntry().GetIssues()),
                "Import destination schema does not match the validated schema for column 'value'");
            UNIT_ASSERT_VALUES_EQUAL(CountRows(t.Runtime, "/MyRoot/Table"), 0);
        } else {
            TestGetImport(t.Runtime, 100, "/MyRoot", Ydb::StatusIds::SUCCESS);
            const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
            NKqp::CompareYson(R"([[[[[["a1"];["archivedStored"];["archivedDefault"]]];%false]]])",
                ReadTable(t.Runtime, shard, "Table", {"key"}, {"key", "value", "writable"}));
        }
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(t.Runtime, "/MyRoot/Table").GetPathId(), table.GetPathId());
    }

    Y_UNIT_TEST(ImportColumnExpressionsChecksMatchingLiteralDefault) {
        CheckImportColumnExpressionsLiteralDefault("literalDefault", "literalDefault");
    }

    Y_UNIT_TEST(ImportColumnExpressionsRejectsDifferentLiteralDefault) {
        CheckImportColumnExpressionsLiteralDefault("literalDefault", "otherDefault");
    }

    Y_UNIT_TEST(ImportColumnExpressionsRejectsMissingLiteralDefault) {
        CheckImportColumnExpressionsLiteralDefault("literalDefault", "");
    }

    Y_UNIT_TEST(ImportColumnExpressionsRejectsExtraLiteralDefault) {
        CheckImportColumnExpressionsLiteralDefault("", "literalDefault");
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsAcceptsNullLiteralDefault, DestinationNullLiteral) {
        CheckImportColumnExpressionsLiteralDefault("", "", true, DestinationNullLiteral);
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsRestoreWithCheckedSchema, AlterBeforeRestore) {
        TExpressionImportEnv<> t;
        size_t requests = 0;
        auto observer = t.Runtime.AddObserver<TValidateExpressions>([&](const auto&) { ++requests; });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> restore(t.Runtime, [](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return tx.GetInternal() && tx.GetOperationType() == ESchemeOpRestore;
            });
        });
        t.Start();
        t.Runtime.WaitFor("import queued RESTORE after CREATE", [&] { return !restore.empty(); });
        const auto pathId = DescribePath(t.Runtime, "/MyRoot/Table").GetPathId();
        UNIT_ASSERT(pathId);

        if constexpr (AlterBeforeRestore) {
            const auto restoreTxId = restore.front()->Get()->Record.GetTxId();
            TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> result(t.Runtime, [restoreTxId](const auto& ev) {
                return ev->Get()->Record.GetTxId() == restoreTxId;
            });
            TestAlterTable(t.Runtime, 101, "/MyRoot", R"pb(
                Name: "Table"
                Columns {
                    Name: "writable"
                    DefaultFromExpression { ExprText: "'changed'u" Writable: true Stored: true }
                }
            )pb");
            t.Env.TestWaitNotification(t.Runtime, 101);

            restore.Stop().Unblock();
            t.Runtime.WaitFor("queued RESTORE rejected after ALTER", [&] { return !result.empty(); });
            const auto& reply = result.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(reply.GetStatus(), NKikimrScheme::StatusPreconditionFailed, reply.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(reply.GetReason(), "ApplyIf");
            result.Stop().Unblock();
            t.Finish(Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(CountRows(t.Runtime, "/MyRoot/Table"), 0);
        } else {
            restore.clear();
            RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
            t.Runtime.WaitFor("RESTORE proposed again after reboot", [&] { return !restore.empty(); });
            restore.Stop().Unblock();
            t.Finish();
            t.CheckMixedSchemaAndRows();
        }
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(t.Runtime, "/MyRoot/Table").GetPathId(), pathId);
        UNIT_ASSERT_VALUES_EQUAL(requests, 1);
    }

    template <bool SameSchema, bool CancelOnReboot = false>
    void CheckCompetingExpressionRestore() {
        TExpressionImportEnv<> t;
        t.Runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(false);
        t.Storage.S3MockInstance->GetData()["/competing/data_00.csv"] = "\"b1\",\"otherStored\",\"otherDefault\"\n";
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> restore(t.Runtime, [](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return tx.GetInternal() && tx.GetOperationType() == ESchemeOpRestore;
            });
        });
        t.Start();
        t.Runtime.WaitFor("import queued RESTORE after CREATE", [&] { return !restore.empty(); });

        if constexpr (!SameSchema) {
            TestAlterTable(t.Runtime, 101, "/MyRoot", R"pb(
                Name: "Table"
                Columns {
                    Name: "writable"
                    DefaultFromExpression { ExprText: "'changed'u" Writable: true Stored: true }
                }
            )pb");
            t.Env.TestWaitNotification(t.Runtime, 101);
        }

        constexpr ui64 competingTxId = 102;
        TBlockEvents<TEvDataShard::TEvProposeTransaction> competingShards(t.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTxId() == competingTxId;
        });
        auto competing = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>();
        competing->Record.SetTxId(competingTxId);
        auto& transaction = *competing->Record.AddTransaction();
        transaction.CopyFrom(restore.front()->Get()->Record.GetTransaction(0));
        transaction.SetInternal(false);
        transaction.ClearApplyIf();
        auto* task = transaction.MutableRestore();
        task->MutableS3Settings()->SetObjectKeyPattern("competing");
        task->SetValidateChecksums(false);
        AsyncSend(t.Runtime, TTestTxConfig::SchemeShard, competing.Release());
        TestModificationResult(t.Runtime, competingTxId);
        t.Runtime.WaitFor("active competing RESTORE", [&] { return !competingShards.empty(); });

        if constexpr (CancelOnReboot) {
            auto cancel = t.Runtime.AddObserver<TEvSchemeShard::TEvCancelTx>([](const auto& ev) {
                UNIT_ASSERT_C(ev->Get()->Record.GetTargetTxId() != competingTxId, "import cancelled a foreign RESTORE");
            });
            TestCancelImport(t.Runtime, 103, "/MyRoot", 100);
            restore.clear();
            RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
            t.Finish(Ydb::StatusIds::CANCELLED);
        } else {
            auto subscribe = t.Runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletion>([](const auto& ev) {
                UNIT_ASSERT_C(ev->Get()->Record.GetTxId() != competingTxId, "import adopted a foreign RESTORE");
            });
            restore.Stop().Unblock();
            const auto cancelled = t.Finish(Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(cancelled.GetResponse().GetEntry().GetIssues()),
                SameSchema ? "Import destination has a RESTORE started outside this import item"
                           : "Import destination schema does not match the validated schema");
        }
        competingShards.Stop().Unblock();
        t.Env.TestWaitNotification(t.Runtime, competingTxId);
        const auto desc = DescribePath(t.Runtime, "/MyRoot/Table", true, true);
        const auto shard = desc.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto rows = ReadTable(t.Runtime, shard, "Table", {"key"}, {"key", "stored", "writable"});
        NKqp::CompareYson(R"([[[[[["b1"];["otherStored"];["otherDefault"]]];%false]]])", rows);
    }

    Y_UNIT_TEST(ImportColumnExpressionsRejectsIncompatibleActiveRestore) {
        CheckCompetingExpressionRestore<false>();
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsRejectsForeignRestore, CancelOnReboot) {
        CheckCompetingExpressionRestore<true, CancelOnReboot>();
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsResumesAcceptedRestore, RestoreCompleted) {
        TExpressionImportEnv<> t;
        t.Runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(false);
        ui64 restoreTxId = 0;
        size_t proposals = 0;
        auto observe = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            if (AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return tx.GetInternal() && tx.GetOperationType() == ESchemeOpRestore;
            })) {
                if (!restoreTxId) {
                    restoreTxId = ev->Get()->Record.GetTxId();
                }
                ++proposals;
            }
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(t.Runtime, [&](const auto& ev) {
            return restoreTxId && ev->Get()->Record.GetTxId() == restoreTxId;
        });
        TBlockEvents<TEvDataShard::TEvProposeTransaction> shards(t.Runtime, [&](const auto& ev) {
            return restoreTxId && ev->Get()->Record.GetTxId() == restoreTxId;
        });
        t.Start();
        t.Runtime.WaitFor("restore accepted with reply blocked", [&] { return !replies.empty() && !shards.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        if constexpr (RestoreCompleted) {
            shards.Stop().Unblock();
            t.Env.TestWaitNotification(t.Runtime, restoreTxId);
        }
        replies.Stop().clear();
        RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
        shards.Stop().Unblock();
        t.Finish();
        UNIT_ASSERT_VALUES_EQUAL(proposals, 1);
        t.CheckMixedSchemaAndRows();
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsRoutesToDestinationDatabase, ReplaceDatabase) {
        const TString database = "/MyRoot/Tenant";
        const TString destination = database + "/Table";
        TExpressionImportEnv<> t(MixedExpressions, false, destination);
        const auto createDatabase = [&](ui64 txId) {
            TestCreateSubDomain(t.Runtime, txId, "/MyRoot", R"(
                Name: "Tenant"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
            )");
            t.Env.TestWaitNotification(t.Runtime, txId);
        };
        createDatabase(90);
        t.Runtime.GetAppData().TenantName = database;
        const auto compileService = t.Runtime.GetLocalServiceId(NKqp::MakeKqpCompileServiceID(t.Runtime.GetNodeId()));
        UNIT_ASSERT(compileService);
        auto pool = MakeHolder<TEvTenantPool::TEvTenantPoolStatus>();
        pool->Record.AddSlots()->SetAssignedTenant(database);
        t.Runtime.Send(new IEventHandle(compileService, t.Runtime.AllocateEdgeActor(), pool.Release()));

        size_t requests = 0;
        auto observe = t.Runtime.AddObserver<TValidateExpressions>([&](const auto& ev) {
            ++requests;
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetLogicalDatabase(), database);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetExpectedComputeDatabase(), database);
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> create(t.Runtime, [](const auto& ev) {
            return ReplaceDatabase && AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return tx.GetInternal() && tx.GetOperationType() == ESchemeOpCreateIndexedTable
                    && tx.GetCreateIndexedTable().GetTableDescription().GetIsRestore();
            });
        });
        t.Start(database);
        if constexpr (ReplaceDatabase) {
            t.Runtime.WaitFor("import queued CREATE after validation", [&] { return !create.empty(); }, TDuration::Seconds(60));
            const auto createTxId = create.front()->Get()->Record.GetTxId();
            TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> result(t.Runtime, [createTxId](const auto& ev) {
                return ev->Get()->Record.GetTxId() == createTxId;
            });

            const auto oldDatabaseId = DescribePath(t.Runtime, database).GetPathId();
            TestDropSubDomain(t.Runtime, 101, "/MyRoot", "Tenant");
            t.Env.TestWaitNotification(t.Runtime, 101);
            createDatabase(102);
            const auto newDatabaseId = DescribePath(t.Runtime, database).GetPathId();
            UNIT_ASSERT(newDatabaseId);
            UNIT_ASSERT_VALUES_UNEQUAL(newDatabaseId, oldDatabaseId);

            create.Stop().Unblock();
            t.Runtime.WaitFor("CREATE rejected in the replacement database", [&] { return !result.empty(); }, TDuration::Seconds(60));
            const auto& reply = result.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(reply.GetStatus(), NKikimrScheme::StatusPreconditionFailed, reply.ShortDebugString());
            result.Stop().Unblock();

            const auto cancelled = t.Finish(Ydb::StatusIds::CANCELLED, "");
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(cancelled.GetResponse().GetEntry().GetIssues()),
                "Import destination no longer belongs to the validated database");
            TestGetImport(t.Runtime, 100, database, Ydb::StatusIds::NOT_FOUND);
            TestDescribeResult(DescribePath(t.Runtime, destination), {NLs::PathNotExist});
        } else {
            t.Finish(Ydb::StatusIds::SUCCESS, database);
            TestDescribeResult(DescribePath(t.Runtime, destination), {NLs::PathExist});
        }
        UNIT_ASSERT_VALUES_EQUAL(requests, 1);
        TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/Table"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST_FLAG(ImportColumnExpressionsRejectsNewNestedDatabase, TableExists) {
        TExpressionImportEnv<> t(MixedExpressions, false, "/MyRoot/Nested/Table");
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> create(t.Runtime, [](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return tx.GetInternal() && tx.GetOperationType() == ESchemeOpCreateIndexedTable;
            });
        });
        t.Start();
        t.Runtime.WaitFor("import queued CREATE", [&] { return !create.empty(); });

        TestCreateSubDomain(t.Runtime, 101, "/MyRoot", R"(
            Name: "Nested"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        t.Env.TestWaitNotification(t.Runtime, 101);
        if constexpr (TableExists) {
            TestCreateTable(t.Runtime, 102, "/MyRoot/Nested", R"(
                Name: "Table"
                Columns { Name: "other_key" Type: "Uint64" }
                KeyColumnNames: ["other_key"]
            )");
            t.Env.TestWaitNotification(t.Runtime, 102);
        }

        create.Stop().Unblock();
        t.Finish(Ydb::StatusIds::CANCELLED);
        const auto desc = DescribePath(t.Runtime, "/MyRoot/Nested/Table");
        if constexpr (TableExists) {
            TestDescribeResult(desc, {NLs::PathExist});
            const auto& table = desc.GetPathDescription().GetTable();
            UNIT_ASSERT_VALUES_EQUAL(table.ColumnsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(0).GetName(), "other_key");
        } else {
            TestDescribeResult(desc, {NLs::PathNotExist});
        }
    }

    template <bool IsFs>
    void ShouldSucceed(
        TTestWithReboots& t,
        const THashMap<TString, TTypedScheme>& schemes,
        bool enableDataShardDirectPartImport,
        const TVector<TImportItem>& items = DefaultImportItems(),
        const TString& extraSettings = "")
    {
        THashMap<TString, TTestDataWithScheme> bucketContent(schemes.size());
        for (const auto& [prefix, typedScheme] : schemes) {
            bucketContent.emplace(prefix, GenerateTestData(typedScheme));
        }
        TImportEnv<IsFs> env(ConvertTestData(bucketContent), items, extraSettings);

        const bool createdByQuery = AnyOf(schemes, [](const auto& scheme) {
            return scheme.second.Scheme.Contains("CREATE"); // Hack
        });
        if (createdByQuery) {
            t.GetTestEnvOptions().RunFakeConfigDispatcher(true);
            t.GetTestEnvOptions().SetupKqpProxy(true);
            t.GetTestEnvOptions().InitYdbDriver(true);
        }
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);

                env.SetupRuntime(runtime);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
                runtime.GetAppData().FeatureFlags.SetEnableChangefeedsImport(true);
                runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
                if (createdByQuery) {
                    runtime.GetAppData().FeatureFlags.SetDisableOldSecretCreation(false);
                    runtime.GetAppData().FeatureFlags.SetDisableOldSecrets(false);
                    runtime.GetAppData().FeatureFlags.SetEnableViews(true);
                    runtime.GetAppData().FeatureFlags.SetEnableReplication(true);
                    runtime.GetAppData().FeatureFlags.SetEnableExternalDataSources(true);
                }
            }

            const ui64 importId = ++t.TxId;
            AsyncImport(runtime, importId, "/MyRoot", env.Request);
            t.TestEnv->TestWaitNotification(runtime, importId);

            {
                TInactiveZone inactive(activeZone);
                TestGetImport(runtime, importId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::NOT_FOUND
                });
            }
        });
    }

    template <bool IsFs>
    void ShouldSucceed(TTestWithReboots& t, const TTypedScheme& scheme, bool enableDataShardDirectPartImport) {
        ShouldSucceed<IsFs>(t, {{"", scheme}}, enableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(ShouldSucceedOnSimpleTable, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        ShouldSucceed<IsFs>(t, R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(ShouldSucceedOnParquetTable, 2, 1, false, EnableDataShardDirectPartImport) {
        // several row groups, so that a reboot lands between them
        TVector<std::pair<TString, TMaybe<TString>>> rows;
        for (ui32 i = 0; i < 6; ++i) {
            rows.emplace_back(TStringBuilder() << "k" << i, TString(24_KB, static_cast<char>('a' + i)));
        }
        THashMap<TString, TTestDataWithScheme> bucket;
        bucket.emplace("", TTestDataWithScheme(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", {GenerateParquetTestData(rows, /*rowGroupSize=*/2)}));

        TImportEnv<false> env(ConvertTestData(bucket), DefaultImportItems());

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);

                env.SetupRuntime(runtime);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
                runtime.GetAppData().FeatureFlags.SetEnableImportInParquet(true);
                runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
            }

            const ui64 importId = ++t.TxId;
            AsyncImport(runtime, importId, "/MyRoot", env.Request);
            t.TestEnv->TestWaitNotification(runtime, importId);

            {
                TInactiveZone inactive(activeZone);
                TestGetImport(runtime, importId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::NOT_FOUND
                });
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(ShouldSucceedOnTableWithChecksum, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )" , {{"a", 1}}, "", R"({"version": 1})");

        TImportEnv<IsFs> env(ConvertTestData(data), DefaultImportItems());

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);

                env.SetupRuntime(runtime);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
                runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
            }

            const ui64 importId = ++t.TxId;
            AsyncImport(runtime, importId, "/MyRoot", env.Request);
            t.TestEnv->TestWaitNotification(runtime, importId);

            {
                TInactiveZone inactive(activeZone);
                TestGetImport(runtime, importId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::NOT_FOUND
                });
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(ShouldSucceedOnBigCompressedTable, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        auto data = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )" , {{TString(1'000'000, 'a'), 10}}, "", R"({"version": 1})", ECompressionCodec::Zstd);

        TImportEnv<IsFs> env(ConvertTestData(data), DefaultImportItems());

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);

                env.SetupRuntime(runtime);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
                runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
            }

            const ui64 importId = ++t.TxId;
            AsyncImport(runtime, importId, "/MyRoot", env.Request);
            t.TestEnv->TestWaitNotification(runtime, importId);

            {
                TInactiveZone inactive(activeZone);
                TestGetImport(runtime, importId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::NOT_FOUND
                });
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(ShouldSucceedOnIndexedTable, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        ShouldSucceed<IsFs>(t, R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
              name: "by_value"
              index_columns: "value"
              global_index {}
            }
        )", EnableDataShardDirectPartImport);
    }

    // Direct part import only affects row-table data. Schema-only imports keep
    // both storage backends and all reboot/reset buckets without varying it.
    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(ShouldSucceedOnSingleView, 2, 1, false, IsFs) {
        ShouldSucceed<IsFs>(t,
            {
                EPathTypeView,
                R"(
                    -- backup root: "/MyRoot"
                    CREATE VIEW IF NOT EXISTS `view` WITH security_invoker = TRUE AS SELECT 1;
                )"
            },
            false
        );
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(ShouldSucceedOnViewsAndTables, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        const THashMap<TString, TTypedScheme> schemes = {
            {
                "/view",
                {
                    EPathTypeView,
                    R"(
                        -- backup root: "/MyRoot"
                        CREATE VIEW IF NOT EXISTS `view` WITH security_invoker = TRUE AS SELECT 1;
                    )"
                }
            }, {
                "/table",
                {
                    EPathTypeTable,
                    R"(
                        columns {
                            name: "key"
                            type { optional_type { item { type_id: UTF8 } } }
                        }
                        columns {
                            name: "value"
                            type { optional_type { item { type_id: UTF8 } } }
                        }
                        primary_key: "key"
                    )"
                }
            }
        };
        ShouldSucceed<IsFs>(t, schemes, EnableDataShardDirectPartImport, {{"view", "/MyRoot/View"}, {"table", "/MyRoot/Table"}});
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(ShouldSucceedOnDependentView, 2, 1, false, IsFs) {
        const THashMap<TString, TTypedScheme> schemes = {
            {
                "/DependentView",
                {
                    EPathTypeView,
                    R"(
                        -- backup root: "/MyRoot"
                        CREATE VIEW IF NOT EXISTS `DependentView` WITH security_invoker = TRUE AS SELECT * FROM `BaseView`;
                    )"
                }
            }, {
                "/BaseView",
                {
                    EPathTypeView,
                    R"(
                        -- backup root: "/MyRoot"
                        CREATE VIEW IF NOT EXISTS `BaseView` WITH security_invoker = TRUE AS SELECT 1;
                    )"
                }
            }
        };
        ShouldSucceed<IsFs>(t, schemes, false, {
            {"DependentView", "/MyRoot/DependentView"},
            {"BaseView", "/MyRoot/BaseView"}
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(ShouldSucceedOnSystemView, 2, 1, false, IsFs) {
        const THashMap<TString, TTypedScheme> schemes = {
            {
                "/partition_stats",
                {
                    EPathTypeSysView,
                    R"(
                        sys_view_id: 1
                        sys_view_name: "partition_stats"
                    )"
                }
            }
        };
        ShouldSucceed<IsFs>(t, schemes, false, {{"partition_stats", "/MyRoot/.sys/partition_stats"}});
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(ShouldSucceedOnSystemViewWithPermissions, 2, 1, false, IsFs) {
        const TString permissions = R"(
            actions {
                change_owner: "user1@builtin"
            }
            actions {
                grant {
                    subject: "user2@builtin"
                    permission_names: "ydb.generic.read"
                }
            }
            actions {
                grant {
                    subject: "user2@builtin"
                    permission_names: "ydb.generic.list"
                }
            }
        )";

        THashMap<TString, TTypedScheme> schemes = {
            {
                "/partition_stats",
                {
                    EPathTypeSysView,
                    R"(
                        sys_view_id: 1
                        sys_view_name: "partition_stats"
                    )"
                }
            }
        };

        THashMap<TString, TTestDataWithScheme> bucketContent;
        for (const auto& [prefix, typedScheme] : schemes) {
            bucketContent.emplace(prefix, GenerateTestData(typedScheme, {}, permissions));
        }

        TImportEnv<IsFs> env(ConvertTestData(bucketContent), {
            {"partition_stats", "/MyRoot/.sys/partition_stats"},
        });

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                env.SetupRuntime(runtime);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
            }

            AsyncImport(runtime, ++t.TxId, "/MyRoot", env.Request);
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            {
                TInactiveZone inactive(activeZone);
                TestGetImport(runtime, t.TxId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::NOT_FOUND
                });
            }
        });
    }

    template <bool IsFs>
    void CancelShouldSucceed(
        TTestWithReboots& t,
        const THashMap<TString, TTypedScheme>& schemes,
        bool enableDataShardDirectPartImport,
        const TVector<TImportItem>& items = DefaultImportItems(),
        const TString& extraSettings = "")
    {
        THashMap<TString, TTestDataWithScheme> bucketContent(schemes.size());
        for (const auto& [prefix, typedScheme] : schemes) {
            bucketContent.emplace(prefix, GenerateTestData(typedScheme));
        }
        TImportEnv<IsFs> env(ConvertTestData(bucketContent), items, extraSettings);

        const bool createsViews = AnyOf(schemes, [](const auto& scheme) {
            return scheme.second.Type == EPathTypeView;
        });
        if (createsViews) {
            t.GetTestEnvOptions().RunFakeConfigDispatcher(true);
            t.GetTestEnvOptions().SetupKqpProxy(true);
        }
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);

                env.SetupRuntime(runtime);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
                runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(enableDataShardDirectPartImport);
                if (createsViews) {
                    runtime.GetAppData().FeatureFlags.SetEnableViews(true);
                }
            }

            const ui64 importId = ++t.TxId;
            AsyncImport(runtime, importId, "/MyRoot", env.Request);

            t.TestEnv->ReliablePropose(runtime, CancelImportRequest(++t.TxId, "/MyRoot", importId), {
                Ydb::StatusIds::SUCCESS,
                Ydb::StatusIds::NOT_FOUND
            });
            t.TestEnv->TestWaitNotification(runtime, importId);

            {
                TInactiveZone inactive(activeZone);
                const auto response = TestGetImport(runtime, importId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::CANCELLED,
                    Ydb::StatusIds::NOT_FOUND
                });
                const auto& entry = response.GetResponse().GetEntry();
                if (entry.GetStatus() == Ydb::StatusIds::CANCELLED) {
                    UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(entry.GetIssues()), "Cancelled manually");
                }
            }
        });
    }

    template <bool IsFs>
    void CancelShouldSucceed(TTestWithReboots& t, const TTypedScheme& scheme, bool enableDataShardDirectPartImport) {
        CancelShouldSucceed<IsFs>(t, {{"", scheme}}, enableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(CancelShouldSucceedOnSimpleTable, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        CancelShouldSucceed<IsFs>(t, R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )", EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(CancelShouldSucceedOnIndexedTable, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        CancelShouldSucceed<IsFs>(t, R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
              name: "by_value"
              index_columns: "value"
              global_index {}
            }
        )", EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(CancelShouldSucceedOnSingleView, 2, 1, false, IsFs) {
        CancelShouldSucceed<IsFs>(t,
            {
                EPathTypeView,
                R"(
                    -- backup root: "/MyRoot"
                    CREATE VIEW IF NOT EXISTS `view` WITH security_invoker = TRUE AS SELECT 1;
                )"
            },
            false
        );
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(CancelShouldSucceedOnViewsAndTables, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        const THashMap<TString, TTypedScheme> schemes = {
            {
                "/view",
                {
                    EPathTypeView,
                    R"(
                        -- backup root: "/MyRoot"
                        CREATE VIEW IF NOT EXISTS `view` WITH security_invoker = TRUE AS SELECT 1;
                    )"
                }
            }, {
                "/table",
                {
                    EPathTypeTable,
                    R"(
                        columns {
                            name: "key"
                            type { optional_type { item { type_id: UTF8 } } }
                        }
                        columns {
                            name: "value"
                            type { optional_type { item { type_id: UTF8 } } }
                        }
                        primary_key: "key"
                    )"
                }
            }
        };
        CancelShouldSucceed<IsFs>(t, schemes, EnableDataShardDirectPartImport, {{"view", "/MyRoot/View"}, {"table", "/MyRoot/Table"}});
    }

    THashMap<TString, TTypedScheme> GetSchemeWithChangefeed() {
        THashMap<TString, TTypedScheme> schemes;

        const auto changefeedName = "update_changefeed";

        schemes.emplace("", R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
        )");

        const auto changefeedDesc = Sprintf(R"(
            name: "%s"
            mode: MODE_UPDATES
            format: FORMAT_JSON
            state: STATE_ENABLED
        )", changefeedName);

        const auto topicDesc = R"(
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
            attributes {
                key: "_max_partition_message_groups_seqno_stored"
                value: "6000000"
            }
            attributes {
                key: "_allow_unauthenticated_read"
                value: "true"
            }
            attributes {
                key: "_allow_unauthenticated_write"
                value: "true"
            }
            attributes {
                key: "_message_group_seqno_retention_period_ms"
                value: "1382400000"
            }
            consumers {
                name: "my_consumer"
                read_from {
                }
                attributes {
                    key: "_service_type"
                    value: "data-streams"
                }
            }
        )";

        NAttr::TAttributes attr;
        attr.emplace(NAttr::EKeys::TOPIC_DESCRIPTION, topicDesc);

        schemes.emplace("/update_feed",
            TTypedScheme {
                EPathTypeCdcStream,
                changefeedDesc,
                std::move(attr)
            }
        );
        return schemes;
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(ShouldSucceedOnSingleChangefeed, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        ShouldSucceed<IsFs>(t, GetSchemeWithChangefeed(), EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(CancelShouldSucceedOnSingleChangefeed, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        CancelShouldSucceed<IsFs>(t, GetSchemeWithChangefeed(), EnableDataShardDirectPartImport);
    }

    THashMap<TString, TTypedScheme> GetSchemeWithUniqueIndex() {
        THashMap<TString, TTypedScheme> schemes;
        schemes.emplace("", R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
                name: "UniqueIndex"
                index_columns: "value"
                global_unique_index { }
            }
        )");
        return schemes;
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(ShouldSucceedOnSingleTableWithUniqueIndex, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        ShouldSucceed<IsFs>(t, GetSchemeWithUniqueIndex(), EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(CancelShouldSucceedOnSingleTableWithUniqueIndex, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        CancelShouldSucceed<IsFs>(t, GetSchemeWithUniqueIndex(), EnableDataShardDirectPartImport);
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(CancelShouldSucceedOnDependentView, 2, 1, false, IsFs) {
        const THashMap<TString, TTypedScheme> schemes = {
            {
                "/DependentView",
                {
                    EPathTypeView,
                    R"(
                        -- backup root: "/MyRoot"
                        CREATE VIEW IF NOT EXISTS `DependentView` WITH security_invoker = TRUE AS SELECT * FROM `BaseView`;
                    )"
                }
            }, {
                "/BaseView",
                {
                    EPathTypeView,
                    R"(
                        -- backup root: "/MyRoot"
                        CREATE VIEW IF NOT EXISTS `BaseView` WITH security_invoker = TRUE AS SELECT 1;
                    )"
                }
            }
        };
        CancelShouldSucceed<IsFs>(t, schemes, false, {
            {"DependentView", "/MyRoot/DependentView"},
            {"BaseView", "/MyRoot/BaseView"}
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(CancelShouldSucceedOnSystemView, 2, 1, false, IsFs) {
        const THashMap<TString, TTypedScheme> schemes = {
            {
                "/partition_stats",
                {
                    EPathTypeSysView,
                    R"(
                        sys_view_id: 1
                        sys_view_name: "partition_stats"
                    )"
                }
            }
        };
        CancelShouldSucceed<IsFs>(t, schemes, false, {{"partition_stats", "/MyRoot/.sys/partition_stats"}});
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(CancelShouldSucceedOnSystemViewWithPermissions, 2, 1, false, IsFs) {
        const TString permissions = R"(
            actions {
                change_owner: "user1@builtin"
            }
            actions {
                grant {
                    subject: "user2@builtin"
                    permission_names: "ydb.generic.read"
                }
            }
            actions {
                grant {
                    subject: "user2@builtin"
                    permission_names: "ydb.generic.list"
                }
            }
        )";

        THashMap<TString, TTypedScheme> schemes = {
            {
                "/partition_stats",
                {
                    EPathTypeSysView,
                    R"(
                        sys_view_id: 1
                        sys_view_name: "partition_stats"
                    )"
                }
            }
        };

        THashMap<TString, TTestDataWithScheme> bucketContent;
        for (const auto& [prefix, typedScheme] : schemes) {
            bucketContent.emplace(prefix, GenerateTestData(typedScheme, {}, permissions));
        }

        TImportEnv<IsFs> env(ConvertTestData(bucketContent), {
            {"partition_stats", "/MyRoot/.sys/partition_stats"},
        });

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);
                env.SetupRuntime(runtime);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
            }

            const ui64 importId = ++t.TxId;
            AsyncImport(runtime, importId, "/MyRoot", env.Request);

            t.TestEnv->ReliablePropose(runtime, CancelImportRequest(++t.TxId, "/MyRoot", importId), {
                Ydb::StatusIds::SUCCESS,
                Ydb::StatusIds::NOT_FOUND
            });
            t.TestEnv->TestWaitNotification(runtime, importId);

            {
                TInactiveZone inactive(activeZone);
                const auto response = TestGetImport(runtime, importId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::CANCELLED,
                    Ydb::StatusIds::NOT_FOUND
                });

                const auto& entry = response.GetResponse().GetEntry();
                if (entry.GetStatus() == Ydb::StatusIds::CANCELLED) {
                    UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(entry.GetIssues()), "Cancelled manually");
                }
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(ShouldSucceedOnSingleTopic, 2, 1, false, IsFs) {
        auto topic = NDescUT::TSimpleTopic(0, 2);
        ShouldSucceed<IsFs>(t, {
            {
                topic.GetDir(),
                {
                    EPathTypePersQueueGroup,
                    topic.GetPublicProto().DebugString()
                }
            }
        },
        false,
        {{topic.GetDir(), TStringBuilder() << "/MyRoot/Restored/" << topic.GetDir()}});
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(ShouldSucceedOnMaterializedIndex, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        const auto a = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
              name: "by_value"
              index_columns: "value"
              global_index {}
            }
        )", {{"a", 1}});

        const auto b = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UTF8 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "value"
            primary_key: "key"
        )", {{"b", 1}});

        TImportEnv<IsFs> env(
            ConvertTestData({{"/a", a}, {"/a/by_value/indexImplTable", b}}),
            {{"a", "/MyRoot/Table"}},
            "index_population_mode: INDEX_POPULATION_MODE_IMPORT");

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);

                env.SetupRuntime(runtime);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
                runtime.GetAppData().FeatureFlags.SetEnableIndexMaterialization(true);
                runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(EnableDataShardDirectPartImport);
            }

            const ui64 importId = ++t.TxId;
            AsyncImport(runtime, importId, "/MyRoot", env.Request);
            t.TestEnv->TestWaitNotification(runtime, importId);

            {
                TInactiveZone inactive(activeZone);
                TestGetImport(runtime, importId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::NOT_FOUND
                });
            }
        });
    }

    // Same import with reboots in between, but for a compact fulltext index: the temporary
    // KeepEraseMarkers policy must survive an interrupted finalization and be reset after all
    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS(ShouldSucceedOnMaterializedFulltextCompactIndex, 2, 1, false) {
        auto a = GenerateTestData(R"(
            columns {
              name: "key"
              type { optional_type { item { type_id: UINT64 } } }
            }
            columns {
              name: "value"
              type { optional_type { item { type_id: UTF8 } } }
            }
            primary_key: "key"
            indexes {
              name: "index"
              index_columns: "value"
              global_fulltext_plain_index {
                fulltext_settings {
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
        )", {{"a", 1}});
        // The key is an integer, so it can't be produced by the generic generator
        a.Data[0] = TTestData("1,\"value1\"\n", a.Data[0].YsonStr);

        // The posting table of a compact fulltext index, exactly as
        // CalcFulltextCompactImplTableDesc creates it, so that the index is materialized.
        auto b = GenerateTestData(R"(
            columns {
              name: "__ydb_token"
              type { type_id: UTF8 }
            }
            columns {
              name: "__ydb_generation"
              type { type_id: UINT64 }
              from_sequence { name: "__ydb_gen_sequence" }
            }
            columns {
              name: "__ydb_max_id"
              type { type_id: UINT64 }
            }
            columns {
              name: "__ydb_added"
              type { type_id: BOOL }
            }
            columns {
              name: "__ydb_segment"
              type { type_id: STRING }
            }
            primary_key: "__ydb_token"
            primary_key: "__ydb_generation"
            primary_key: "__ydb_max_id"
        )", {{"b", 1}});
        b.Data[0] = TTestData("\"hello\",18446744073709551615,1,true,\"x\"\n", b.Data[0].YsonStr);

        TImportEnv<false> env(
            ConvertTestData({{"/a", a}, {"/a/index/indexImplTable", b}}),
            {{"a", "/MyRoot/Table"}},
            "index_population_mode: INDEX_POPULATION_MODE_IMPORT");

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);

                env.SetupRuntime(runtime);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_RESTORE, NActors::NLog::PRI_TRACE);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
                runtime.GetAppData().FeatureFlags.SetEnableIndexMaterialization(true);
                runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(true);
            }

            const ui64 importId = ++t.TxId;
            AsyncImport(runtime, importId, "/MyRoot", env.Request);
            t.TestEnv->TestWaitNotification(runtime, importId);

            {
                TInactiveZone inactive(activeZone);
                const auto importResponse = TestGetImport(runtime, importId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::NOT_FOUND
                });
                if (importResponse.GetResponse().GetEntry().GetStatus() != Ydb::StatusIds::SUCCESS) {
                    // The reboot harness may drop AsyncImport before the request is persisted
                    return;
                }

                const auto desc = DescribePrivatePath(runtime, "/MyRoot/Table/index/indexImplTable", true, true);
                UNIT_ASSERT_VALUES_EQUAL(desc.GetStatus(), NKikimrScheme::StatusSuccess);
                const auto& policy = desc.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy();
                UNIT_ASSERT_C(!policy.GetKeepEraseMarkers(), "KeepEraseMarkers must be reset after the import");
                UNIT_ASSERT_C(policy.GenerationSize() > 0, "the impl table compaction policy must stay complete");
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(ShouldSucceedOnSingleReplication, 2, 1, false, IsFs) {
        ShouldSucceed<IsFs>(t,
            {
                EPathTypeReplication,
                R"(
                    -- database: "/MyRoot"
                    -- backup root: "/MyRoot"
                    CREATE ASYNC REPLICATION `Replication`
                    FOR
                        `/MyRoot/Table` AS `/MyRoot/TableReplica`
                    WITH (
                        CONNECTION_STRING = 'grpc://localhost:2135/?database=/MyRoot',
                        USER = 'user',
                        PASSWORD_SECRET_NAME = 'pwd-secret-name',
                        CONSISTENCY_LEVEL = 'Row'
                    );
                )"
            },
            false
        );
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_QUAD(ShouldSucceedOnSingleTransfer, 2, 1, false, IsFs, EnableDataShardDirectPartImport) {
        const THashMap<TString, TTypedScheme> schemes = {
            {
                "/Table",
                {
                    EPathTypeTable,
                    R"(
                        columns {
                        name: "key"
                        type { optional_type { item { type_id: UTF8 } } }
                        }
                        columns {
                        name: "value"
                        type { optional_type { item { type_id: UTF8 } } }
                        }
                        primary_key: "key"
                    )"
                }
            },
            {
                "/Transfer",
                {
                    EPathTypeTransfer,
                    R"(
                        -- database: "/MyRoot"
                        -- backup root: "/MyRoot"
                        $transformation_lambda = ($msg) -> { return [ <| partition: $msg._partition, offset: $msg._offset, message: CAST($msg._data AS Utf8) |> ]; };

                        CREATE TRANSFER `Transfer`
                            FROM `/MyRoot/Topic` TO `/MyRoot/Table` USING $transformation_lambda
                        WITH (
                            CONNECTION_STRING = 'grpc://localhost:2135/?database=/MyRoot',
                            CONSUMER = 'consumerName',
                            BATCH_SIZE_BYTES = 8388608,
                            FLUSH_INTERVAL = Interval('PT60S')
                        );
                    )"
                }
            },
        };
        ShouldSucceed<IsFs>(t, schemes, EnableDataShardDirectPartImport, {{"Table", "/MyRoot/Table"}, {"Transfer", "/MyRoot/Transfer"}});
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(ShouldSucceedOnSingleExternalDataSource, 2, 1, false, IsFs) {
        ShouldSucceed<IsFs>(t,
            {
                EPathTypeExternalDataSource,
                R"(
                    -- database: "/MyRoot"
                    CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `DataSource`
                    WITH (
                        SOURCE_TYPE = 'ClickHouse',
                        LOCATION = 'https://clickhousedb.net',
                        PASSWORD_SECRET_NAME = 'password_secret',
                        AUTH_METHOD = 'BASIC',
                        DATABASE_NAME = 'clickhouse',
                        LOGIN = 'my_login',
                        PROTOCOL = 'NATIVE',
                        USE_TLS = 'TRUE'
                    );
                )"
            },
            false
        );
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(ShouldSucceedOnSingleExternalTable, 2, 1, false, IsFs) {
        const THashMap<TString, TTypedScheme> schemes = {
            {
                "/ExternalTable",
                {
                    EPathTypeExternalTable,
                    R"(
                        -- database: "/MyRoot"
                        -- backup root: "/MyRoot"
                        CREATE EXTERNAL TABLE IF NOT EXISTS `ExternalTable` (
                            key Uint64 NOT NULL,
                            value1 Uint64?,
                            value2 Utf8 NOT NULL
                        ) WITH (
                            DATA_SOURCE = '/MyRoot/DataSource',
                            LOCATION = 'bucket'
                        )
                    )"
                }
            },
            {
                "/DataSource",
                {
                    EPathTypeExternalDataSource,
                    R"(
                        -- database: "/MyRoot"
                        CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `DataSource`
                        WITH (
                            SOURCE_TYPE = 'ObjectStorage',
                            LOCATION = 'https://s3.cloud.net/bucket',
                            AUTH_METHOD = 'AWS',
                            AWS_ACCESS_KEY_ID_SECRET_NAME = 'id_secret',
                            AWS_SECRET_ACCESS_KEY_SECRET_NAME = 'access_secret',
                            AWS_REGION = 'ru-central-1'
                        );
                    )"
                }
            },
        };
        ShouldSucceed<IsFs>(t, schemes, false, {
            {"ExternalTable", "/MyRoot/ExternalTable"},
            {"DataSource", "/MyRoot/DataSource"}
        });
    }

    // Column Table (OLAP)
    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(ShouldSucceedOnSingleColumnTable, 2, 1, false, IsFs) {
        const TTypedScheme columnTableScheme = {
            EPathTypeColumnTable,
            R"(
                columns {
                    name: "timestamp"
                    type { type_id: TIMESTAMP }
                    not_null: true
                }
                columns {
                    name: "value"
                    type { optional_type { item { type_id: UTF8 } } }
                }
                primary_key: "timestamp"
            )"
        };

        THashMap<TString, TTestDataWithScheme> bucketContent;
        bucketContent.emplace("", GenerateTestData(columnTableScheme, {{"", 0}}, "", R"({"version": 1})"));

        TImportEnv<IsFs> env(ConvertTestData(bucketContent), {{"", "/MyRoot/ColumnTable"}});

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);

                env.SetupRuntime(runtime);
                runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
            }

            const ui64 importId = ++t.TxId;
            AsyncImport(runtime, importId, "/MyRoot", env.Request);
            t.TestEnv->TestWaitNotification(runtime, importId);

            {
                TInactiveZone inactive(activeZone);
                TestGetImport(runtime, importId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::NOT_FOUND
                });
            }
        });
    }

    Y_UNIT_TEST_WITH_REBOOTS_BUCKETS_TWIN(CancelShouldSucceedOnSingleColumnTable, 2, 1, false, IsFs) {
        const TTypedScheme columnTableScheme = {
            EPathTypeColumnTable,
            R"(
                columns {
                    name: "timestamp"
                    type { type_id: TIMESTAMP }
                    not_null: true
                }
                columns {
                    name: "value"
                    type { optional_type { item { type_id: UTF8 } } }
                }
                primary_key: "timestamp"
            )"
        };

        THashMap<TString, TTestDataWithScheme> bucketContent;
        bucketContent.emplace("", GenerateTestData(columnTableScheme, {{"", 0}}, "", R"({"version": 1})"));

        TImportEnv<IsFs> env(ConvertTestData(bucketContent), {{"", "/MyRoot/ColumnTable"}});

        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            {
                TInactiveZone inactive(activeZone);

                env.SetupRuntime(runtime);
                runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
                TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
            }

            const ui64 importId = ++t.TxId;
            AsyncImport(runtime, importId, "/MyRoot", env.Request);

            t.TestEnv->ReliablePropose(runtime, CancelImportRequest(++t.TxId, "/MyRoot", importId), {
                Ydb::StatusIds::SUCCESS,
                Ydb::StatusIds::NOT_FOUND
            });
            t.TestEnv->TestWaitNotification(runtime, importId);

            {
                TInactiveZone inactive(activeZone);
                const auto response = TestGetImport(runtime, importId, "/MyRoot", {
                    Ydb::StatusIds::SUCCESS,
                    Ydb::StatusIds::CANCELLED,
                    Ydb::StatusIds::NOT_FOUND
                });
                const auto& entry = response.GetResponse().GetEntry();
                if (entry.GetStatus() == Ydb::StatusIds::CANCELLED) {
                    UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(entry.GetIssues()), "Cancelled manually");
                }
            }
        });
    }
}

namespace {

class TBackupStorage {
public:
    explicit TBackupStorage(bool isFs, const TString& algorithm = "AES-128-GCM")
        : IsFs(isFs)
        , Algorithm(algorithm)
        , Key(algorithm == "AES-128-GCM" ? "0123456789012345" : "Very very secret export key!!!!!")
        , Port(Ports.GetPort())
        , S3({}, TS3Mock::TSettings(Port))
    {
        if (!IsFs) {
            UNIT_ASSERT(S3.Start());
        }
    }

    TString ExportRequest(const TVector<std::pair<TString, TString>>& items, bool includeIndexData = true,
            const TString& compression = {}) const {
        TStringBuilder request;
        request << (IsFs ? "ExportToFsSettings {" : R"(ExportToS3Settings { destination_prefix: "export" )")
            << Settings() << " include_index_data: " << (includeIndexData ? "true" : "false");
        if (compression) {
            request << " compression: \"" << compression << "\"";
        }
        for (const auto& [source, destination] : items) {
            request << " items { source_path: \"" << source << "\" "
                << (IsFs ? "destination_path" : "destination_prefix") << ": \"" << destination << "\" }";
        }
        request << " }";
        return request;
    }

    TString ImportRequest(Ydb::Import::ImportFromS3Settings::IndexPopulationMode mode,
            const TVector<TString>& destinations) const {
        TStringBuilder request;
        request << (IsFs ? "ImportFromFsSettings {" : R"(ImportFromS3Settings { source_prefix: "export" )")
            << Settings() << " index_population_mode: " << Ydb::Import::ImportFromS3Settings::IndexPopulationMode_Name(mode);
        for (const auto& destination : destinations) {
            request << " items { " << (IsFs ? "source_path" : "source_prefix")
                << R"(: "backup" destination_path: ")" << destination << "\" }";
        }
        request << " }";
        return request;
    }

    TString Read(const TString& path) {
        if (IsFs) {
            return TFileInput(Dir.Name() + "/" + path).ReadAll();
        }
        const auto* content = S3.GetData().FindPtr("/export/" + path);
        UNIT_ASSERT_C(content, path);
        return *content;
    }

    void Write(const TString& path, const TString& content) {
        if (IsFs) {
            TFileOutput output(Dir.Name() + "/" + path);
            output.Write(content);
            output.Finish();
        } else {
            S3.GetData()["/export/" + path] = content;
        }
    }

    std::pair<TString, NBackup::TEncryptionIV> ReadEncrypted(const TString& path) {
        const TString content = Read(path);
        auto [plain, iv] = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
            NBackup::TEncryptionKey(Key), TBuffer(content.data(), content.size()));
        return {TString(plain.Data(), plain.Size()), iv};
    }

    TString ReadBackupFile(const TString& path) {
        return Algorithm ? ReadEncrypted(path + ".enc").first : Read(path);
    }

    void WriteEncrypted(const TString& path, const TString& plain, const NBackup::TEncryptionIV& iv) {
        const auto ciphertext = NBackup::TEncryptedFileSerializer::EncryptFullFile(
            Algorithm, NBackup::TEncryptionKey(Key), iv, plain);
        Write(path, TString(ciphertext.Data(), ciphertext.Size()));
        Write(NBackup::ChecksumKey(path), NBackup::ComputeChecksum(plain));
    }

    void EditTableMetadata(const std::function<void(NJson::TJsonValue&)>& edit) {
        const TString path = Algorithm ? "backup/metadata.json.enc" : "backup/metadata.json";
        const auto [plain, iv] = Algorithm ? ReadEncrypted(path) : std::make_pair(Read(path), NBackup::TEncryptionIV{});
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(plain, &json));
        edit(json);
        const TString content = NJson::WriteJson(json, false);
        if (Algorithm) {
            WriteEncrypted(path, content, iv);
        } else {
            Write(path, content);
            Write(NBackup::ChecksumKey(path), NBackup::ComputeChecksum(content));
        }
    }

    void RemoveIndexListFromPlaintextMetadata() {
        EditTableMetadata([](NJson::TJsonValue& json) { json.EraseValue("indexes"); });
    }

private:
    TString Settings() const {
        TStringBuilder settings;
        if (IsFs) {
            settings << "base_path: \"" << Dir.Name() << "\"";
        } else {
            settings << "endpoint: \"localhost:" << Port << "\" scheme: HTTP";
        }
        if (Algorithm) {
            settings << " encryption_settings { encryption_algorithm: \"" << Algorithm
                << "\" symmetric_key { key: \"" << Key << "\" } }";
        }
        return settings;
    }

    const bool IsFs;
    const TString Algorithm;
    const TString Key;
    TTempDir Dir;
    TPortManager Ports;
    const ui16 Port;
    TS3Mock S3;
};

void ConfigureIndexBackup(TTestActorRuntime& runtime, bool isFs, bool enableEncryptedExport = true) {
    auto& flags = runtime.GetAppData().FeatureFlags;
    flags.SetEnableFsBackups(isFs);
    flags.SetEnableEncryptedExport(enableEncryptedExport);
    flags.SetEnableExportFiltering(true);
}

auto ObserveIndexBuilds(TTestActorRuntime& runtime, TVector<TString>& builds) {
    return runtime.AddObserver<TEvIndexBuilder::TEvCreateRequest>([&builds](const auto& ev) {
        builds.push_back(ev->Get()->Record.GetSettings().index().name());
    });
}

void CheckRestoredRows(TTestActorRuntime& runtime, const TString& restoredPath, const TString& suffix, ui32 rows) {
    UNIT_ASSERT_VALUES_EQUAL_C(CountRows(runtime, restoredPath + suffix), rows, restoredPath + suffix);
    UNIT_ASSERT_VALUES_EQUAL_C(ReadShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table" + suffix),
        ReadShards(runtime, TTestTxConfig::SchemeShard, restoredPath + suffix), restoredPath + suffix);
}

void CreateVectorIndexTable(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId, const char* name, bool prefixed) {
    TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
        TableDescription {
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "embedding" Type: "String" }
            KeyColumnNames: ["key"]
        }
        IndexDescription {
            Name: "%s"
            Type: EIndexTypeGlobalVectorKmeansTree
            KeyColumnNames: [%s "embedding"]
            VectorIndexKmeansTreeDescription {
                Settings {
                    settings { metric: DISTANCE_COSINE vector_type: VECTOR_TYPE_FLOAT vector_dimension: 2 }
                    clusters: 2
                    levels: 1
                }
            }
        }
    )", name, prefixed ? "\"key\"," : ""));
    env.TestWaitNotification(runtime, txId);
}

enum class EIndexExportEvent {
    None,
    ChangefeedDuringExport,
    RebootBeforeBackupPropose,
    DisableChangefeedsOnLegacyDataShard,
};

enum class EIndexImportScenario {
    RoundTrip,
    SwapScheme,
    SwapData,
    RebootDuringImport,
    RebootBeforeScheme,
    NoIndexIVsInMapping,
    OneIndexIVMissing,
    LegacyMappingWithoutIndexPrefixes,
};

struct TIndexBackupOptions {
    TString Algorithm = "ChaCha20-Poly1305";
    std::optional<bool> ChangefeedsExport = std::nullopt; // No changefeed on the source table by default.
    bool LegacyDataShard = false;
    EIndexExportEvent ExportEvent = EIndexExportEvent::None;
    EIndexImportScenario ImportScenario = EIndexImportScenario::RoundTrip;
    bool EnableTableChecksum = false;
};

enum class EIncompleteIndexStage {
    BeforeExport,
    BeforeMetadata,
    BeforeBackup,
};

auto ObserveTableCopy(TTestActorRuntime& runtime, ui64& copyTxId) {
    return runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&copyTxId](const auto& ev) {
        for (const auto& tx : ev->Get()->Record.GetTransaction()) {
            if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables) {
                copyTxId = ev->Get()->Record.GetTxId();
            }
        }
    });
}

// Reproduce the interval between dropping and replacing an impl table during an in-place rebuild.
void DropIndexImplTable(TTestActorRuntime& runtime, TTestEnv& env, ui64 txId, const TString& indexPath, const TString& implTable) {
    auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, TTestTxConfig::SchemeShard);
    auto& tx = *request->Record.AddTransaction();
    tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropTable);
    tx.SetInternal(true);
    tx.SetWorkingDir(indexPath);
    tx.MutableDrop()->SetName(implTable);
    AsyncSend(runtime, TTestTxConfig::SchemeShard, request.Release());
    TestModificationResult(runtime, txId);
    env.TestWaitNotification(runtime, txId);
}

void CheckIncompleteVectorIndexExport(bool isFs, bool prefixed, EIncompleteIndexStage stage,
        bool isYt = false, bool encrypted = true, bool includeIndexData = true) {
    TBackupStorage storage(isFs, encrypted ? "AES-128-GCM" : "");
    TTestBasicRuntime runtime;
    TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
    ConfigureIndexBackup(runtime, isFs);
    ui64 txId = 100;

    CreateVectorIndexTable(runtime, env, txId, "vector_idx", prefixed);

    const auto removeImplTable = [&] {
        DropIndexImplTable(runtime, env, ++txId, "/MyRoot/Table/vector_idx",
            prefixed ? "indexImplPrefixTable" : "indexImplPostingTable");

        const auto description = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().GetTable().TableIndexesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().GetTable().GetTableIndexes(0)
            .IndexImplTableDescriptionsSize(), prefixed ? 2 : 1);
    };

    ui64 copyTxId = 0;
    auto copyObserver = ObserveTableCopy(runtime, copyTxId);
    TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> mkdir(runtime, [&](const auto& ev) {
        return stage == EIncompleteIndexStage::BeforeMetadata
            && ev->Get()->Record.TransactionSize()
            && ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpMkDir;
    });
    TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> copyComplete(runtime, [&](const auto& ev) {
        return stage == EIncompleteIndexStage::BeforeBackup && copyTxId
            && ev->Get()->Record.GetTxId() == copyTxId;
    });
    // The YT test stops at the proposal because there is no YT server in this fixture.
    TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> backupProposals(runtime, [&](const auto& ev) {
        const auto& record = ev->Get()->Record;
        if (!isYt || !record.TransactionSize()
            || record.GetTransaction(0).GetOperationType() != NKikimrSchemeOp::ESchemeOpBackup) {
            return false;
        }
        const auto& backup = record.GetTransaction(0).GetBackup();
        if (backup.GetTableName() != "0") {
            return false;
        }
        UNIT_ASSERT(backup.HasYTSettings());
        UNIT_ASSERT_VALUES_EQUAL(backup.GetTable().GetTable().GetTableIndexes(0)
            .IndexImplTableDescriptionsSize(), 1);
        runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(),
            new TEvSchemeShard::TEvModifySchemeTransactionResult(NKikimrScheme::StatusSchemeError,
                record.GetTxId(), TTestTxConfig::SchemeShard, "Backup proposal received")));
        return true;
    });

    if (stage == EIncompleteIndexStage::BeforeExport) {
        removeImplTable();
    }
    const ui64 exportTxId = ++txId;
    AsyncExport(runtime, exportTxId, "/MyRoot", isYt ? TString(R"(
        ExportToYtSettings {
            items { source_path: "/MyRoot/Table" destination_path: "//backup" }
        }
    )") : storage.ExportRequest({{"/MyRoot/Table", "backup"}}, includeIndexData));
    TAutoPtr<IEventHandle> handle;
    const auto* response = runtime.GrabEdgeEvent<TEvExport::TEvCreateExportResponse>(handle);
    const auto& entry = response->Record.GetResponse().GetEntry();
    TString issues;
    if (stage == EIncompleteIndexStage::BeforeExport) {
        UNIT_ASSERT_VALUES_EQUAL_C(entry.GetStatus(), Ydb::StatusIds::BAD_REQUEST, entry.GetIssues());
        issues = NYql::IssuesFromMessageAsString(entry.GetIssues());
    } else {
        UNIT_ASSERT_VALUES_EQUAL_C(entry.GetStatus(), Ydb::StatusIds::SUCCESS, entry.GetIssues());
        runtime.WaitFor("export paused before index description", [&] {
            return stage == EIncompleteIndexStage::BeforeMetadata ? !mkdir.empty() : !copyComplete.empty();
        });
        removeImplTable();
        mkdir.Stop().Unblock();
        copyComplete.Stop().Unblock();
        env.TestWaitNotification(runtime, exportTxId);
        if (!isYt && !includeIndexData) {
            TestGetExport(runtime, exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);
            Ydb::Table::CreateTableRequest scheme;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(storage.ReadBackupFile("backup/scheme.pb"), &scheme));
            UNIT_ASSERT_VALUES_EQUAL(scheme.indexes_size(), 1);
            const auto& index = scheme.indexes(0);
            UNIT_ASSERT_VALUES_EQUAL(index.name(), "vector_idx");
            const auto& vector = index.global_vector_kmeans_tree_index();
            UNIT_ASSERT_VALUES_EQUAL(vector.vector_settings().settings().vector_dimension(), 2);
            UNIT_ASSERT(!vector.has_level_table_settings());
            UNIT_ASSERT(!vector.has_posting_table_settings());
            return;
        }
        const auto result = TestGetExport(runtime, exportTxId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        issues = NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues());
    }
    if (isYt) {
        UNIT_ASSERT_VALUES_EQUAL(backupProposals.size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(issues, "Backup proposal received");
    } else {
        UNIT_ASSERT_STRING_CONTAINS(issues, "Incomplete description of index 'vector_idx'");
        UNIT_ASSERT_STRING_CONTAINS(issues, prefixed
            ? "expected at least 3 implementation table descriptions, got 2"
            : "expected at least 2 implementation table descriptions, got 1");
    }

    // Rejection must leave SchemeShard able to process subsequent operations.
    TestMkDir(runtime, ++txId, "/MyRoot", "AfterRejectedExport");
    env.TestWaitNotification(runtime, txId);
}

class TMaterializedIndexBackup {
public:
    TMaterializedIndexBackup(bool isFs, bool encrypted, const TIndexBackupOptions& options)
        : Storage(isFs, encrypted ? options.Algorithm : TString())
        , Env(Runtime, TTestEnvOptions().EnableIndexMaterialization(true))
        , Encrypted(encrypted)
        , ChangefeedsExport(options.ChangefeedsExport)
    {
        ConfigureIndexBackup(Runtime, isFs, encrypted);
        Runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(options.EnableTableChecksum);
    }

    void CreateTables();
    NBackup::TMetadata ExportTables(EIndexExportEvent event, bool legacyDataShard);
    void EditIndexMapping(EIndexImportScenario scenario);
    void SwapIndexFiles(const NBackup::TMetadata& metadata, const TString& file);
    void RestoreTables(Ydb::Import::ImportFromS3Settings::IndexPopulationMode mode, EIndexImportScenario scenario);
    void RestoreWithMissingIndexDigest();

private:
    void AddChangefeed(const char* name);
    NBackup::TMetadata CheckBackup(bool legacyChangefeedsDisabled);

    TBackupStorage Storage;
    TTestBasicRuntime Runtime;
    TTestEnv Env;
    ui64 TxId = 100;
    const bool Encrypted;
    const std::optional<bool> ChangefeedsExport;
    const TVector<TString> IndexNames = {"by_value", "by_payload"};
};

void TMaterializedIndexBackup::AddChangefeed(const char* name) {
    TestCreateCdcStream(Runtime, ++TxId, "/MyRoot", Sprintf(R"(
        TableName: "Table"
        StreamDescription { Name: "%s" Mode: ECdcStreamModeKeysOnly Format: ECdcStreamFormatJson }
    )", name));
    Env.TestWaitNotification(Runtime, TxId);
}

void TMaterializedIndexBackup::CreateTables() {
    TestCreateTable(Runtime, ++TxId, "/MyRoot", R"(
        Name: "Table"
        Columns { Name: "key" Type: "Uint32" }
        Columns { Name: "value" Type: "Utf8" }
        Columns { Name: "payload" Type: "Utf8" }
        KeyColumnNames: ["key"]
    )");
    Env.TestWaitNotification(Runtime, TxId);
    for (ui32 row = 1; row <= 3; ++row) {
        const TString value = row < 3 ? "shared" : "other";
        const TString payload = Sprintf("payload%u", row);
        UploadRow(Runtime, "/MyRoot/Table", 0, {1}, {2, 3}, {TCell::Make(row)}, {
            TCell(value.data(), value.size()),
            TCell(payload.data(), payload.size()),
        });
    }

    // Build from actual rows: writing directly to a DataShard does not populate indexes.
    for (const auto& indexName : IndexNames) {
        Ydb::Table::TableIndex index;
        index.set_name(indexName);
        index.mutable_global_index();
        index.add_index_columns(indexName == "by_value" ? "value" : "payload");
        if (indexName == "by_payload") {
            index.add_data_columns("value");
        }
        TestBuildIndex(Runtime, ++TxId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", index);
        Env.TestWaitNotification(Runtime, TxId);
        const auto result = TestGetBuildIndex(Runtime, TTestTxConfig::SchemeShard, "/MyRoot", TxId);
        UNIT_ASSERT_VALUES_EQUAL(result.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(Runtime, "/MyRoot/Table/" + indexName + "/indexImplTable"), 3);
    }

    if (ChangefeedsExport) {
        // DataShard numbers anonymized index prefixes after the exported changefeeds.
        // SchemeShard must choose the same prefixes for index items in both cases.
        Runtime.GetAppData().FeatureFlags.SetEnableChangefeedsExport(*ChangefeedsExport);
        Runtime.GetAppData().FeatureFlags.SetEnableChangefeedsImport(true);
        AddChangefeed("Stream");
    }

    // Index IVs must not collide with another user item in the same export.
    TestCreateTable(Runtime, ++TxId, "/MyRoot", R"(
        Name: "Other"
        Columns { Name: "key" Type: "Uint32" }
        Columns { Name: "value" Type: "Utf8" }
        KeyColumnNames: ["key"]
    )");
    Env.TestWaitNotification(Runtime, TxId);
    WriteRow(Runtime, ++TxId, "/MyRoot/Other", 0, 1, "another table");
}

NBackup::TMetadata TMaterializedIndexBackup::ExportTables(EIndexExportEvent event, bool legacyDataShard) {
    const bool changefeedDuringExport = event == EIndexExportEvent::ChangefeedDuringExport;
    // Delay the backups of index impl tables: anonymized index prefixes must not
    // depend on the table scheme changes made in the meantime
    TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> indexBackups(Runtime, [&](const auto& ev) {
        const auto& record = ev->Get()->Record;
        if (!changefeedDuringExport || record.TransactionSize() == 0) {
            return false;
        }
        const auto& tx = record.GetTransaction(0);
        return tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpBackup
            && tx.GetBackup().GetTableName().StartsWith("indexImpl");
    });
    // Lose the backup proposals of the tables and restart SchemeShard: it must send
    // the same tasks again, with the encryption settings and the fixed index prefixes
    const bool rebootBeforeBackupPropose = event == EIndexExportEvent::RebootBeforeBackupPropose;
    TBlockEvents<TEvDataShard::TEvProposeTransaction> tableBackups(Runtime, [&](const auto& ev) {
        const auto& record = ev->Get()->Record;
        if (!rebootBeforeBackupPropose || record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
            return false;
        }
        NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
        return schemeTx.ParseFromString(record.GetTxBody())
            && schemeTx.HasBackup()
            && !schemeTx.GetBackup().GetTableName().StartsWith("indexImpl");
    });
    const bool legacyChangefeedsDisabled = event == EIndexExportEvent::DisableChangefeedsOnLegacyDataShard;
    ui32 proposalsWithoutIndexPrefixes = 0;
    auto legacyProposalObserver = Runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
        auto& record = ev->Get()->Record;
        if (!legacyDataShard || record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
            return;
        }
        NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
        if (schemeTx.ParseFromString(record.GetTxBody()) && schemeTx.GetBackup().HasIndexExportPrefixes()) {
            // Exercise the legacy metadata calculation, as when the receiver
            // does not know the new optional protobuf field.
            if (legacyChangefeedsDisabled) {
                Runtime.GetAppData().FeatureFlags.SetEnableChangefeedsExport(false);
            }
            schemeTx.MutableBackup()->ClearIndexExportPrefixes();
            record.SetTxBody(schemeTx.SerializeAsString());
            ++proposalsWithoutIndexPrefixes;
        }
    });
    const ui64 exportTxId = ++TxId;
    TestExport(Runtime, exportTxId, "/MyRoot", Storage.ExportRequest({{"/MyRoot/Table", "backup"}, {"/MyRoot/Other", "other"}}, true, "zstd"));
    if (rebootBeforeBackupPropose) {
        Runtime.WaitFor("table backup proposal", [&] { return !tableBackups.empty(); });
        tableBackups.Stop().clear();
        RebootTablet(Runtime, TTestTxConfig::SchemeShard, Runtime.AllocateEdgeActor());
    }
    if (changefeedDuringExport) {
        Runtime.WaitFor("index impl table backup", [&] { return !indexBackups.empty(); });
        Runtime.GetAppData().FeatureFlags.SetEnableChangefeedsExport(true);
        Runtime.GetAppData().FeatureFlags.SetEnableChangefeedsImport(true);
        AddChangefeed("Stream");
    }
    indexBackups.Stop().Unblock();
    Env.TestWaitNotification(Runtime, exportTxId);
    TestGetExport(Runtime, exportTxId, "/MyRoot", Ydb::StatusIds::SUCCESS);
    if (legacyDataShard) {
        UNIT_ASSERT(proposalsWithoutIndexPrefixes > 0);
    }
    return CheckBackup(legacyChangefeedsDisabled);
}

NBackup::TMetadata TMaterializedIndexBackup::CheckBackup(bool legacyChangefeedsDisabled) {
    THashSet<TString> fileIVs;
    THashMap<TString, NBackup::TEncryptionIV> metadataIVs;
    const auto readBackupFile = [&](const TString& path) {
        if (!Encrypted) {
            return Storage.Read(path);
        }
        auto [plain, iv] = Storage.ReadEncrypted(path + ".enc");
        UNIT_ASSERT_C(fileIVs.insert(iv.GetBinaryString()).second, "Repeated IV in " << path);
        if (path.EndsWith("/metadata.json")) {
            metadataIVs.emplace(path, iv);
        }
        return plain;
    };
    const auto readMetadata = [&](const TString& prefix) {
        return NBackup::TMetadata::Deserialize(readBackupFile(prefix + "/metadata.json"));
    };

    auto metadata = readMetadata("backup");
    UNIT_ASSERT(metadata.GetIndexes());
    UNIT_ASSERT_VALUES_EQUAL(metadata.GetIndexes()->size(), IndexNames.size());
    const auto checkSchema = [&](const TString& prefix) {
        const auto content = readBackupFile(prefix + "/scheme.pb");
        Ydb::Table::CreateTableRequest scheme;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(content, &scheme));
        // Authenticating the data file also checks that it has its own IV.
        UNIT_ASSERT(!readBackupFile(prefix + "/data_00.csv.zst").empty());
    };
    checkSchema("backup");
    ui32 expectedIndexPrefixNumber = ChangefeedsExport.value_or(false) ? 2 : 1;
    THashSet<TString> tablePrefixes;
    THashMap<TString, TString> physicalPrefixes;
    for (const auto& index : *metadata.GetIndexes()) {
        const TString physicalPrefix = Encrypted ? Sprintf("%03u", expectedIndexPrefixNumber) : index.ImplTablePrefix;
        physicalPrefixes.emplace(index.ImplTablePrefix, physicalPrefix);
        const TString prefix = TString("backup/") + physicalPrefix;
        checkSchema(prefix);
        const auto indexMetadata = readMetadata(prefix);
        if (metadata.IsTableChecksumEnabled()) {
            UNIT_ASSERT(indexMetadata.IsTableChecksumEnabled());
            const auto checksum = NBackup::ParseTableChecksumFile(
                readBackupFile(prefix + "/" + NBackup::TableChecksumFileName));
            UNIT_ASSERT_VALUES_EQUAL(checksum.Count, 3);
        }
        if (Encrypted) {
            UNIT_ASSERT_VALUES_EQUAL(index.ExportPrefix, Sprintf("%03u", expectedIndexPrefixNumber - (legacyChangefeedsDisabled ? 1 : 0)));
            ++expectedIndexPrefixNumber;
        }
        UNIT_ASSERT_C(tablePrefixes.insert(index.ExportPrefix).second, index.ExportPrefix);
    }
    if (const auto& changefeeds = metadata.GetChangefeeds()) {
        for (const auto& changefeed : *changefeeds) {
            UNIT_ASSERT_C(tablePrefixes.insert(changefeed.ExportPrefix).second, changefeed.ExportPrefix);
        }
    }

    readMetadata("other");
    checkSchema("other");

    NBackup::TSchemaMapping mapping;
    TString error;
    UNIT_ASSERT_C(mapping.Deserialize(readBackupFile("SchemaMapping/mapping.json"), error), error);
    UNIT_ASSERT_VALUES_EQUAL(mapping.Items.size(), 2);
    THashSet<TString> objectPaths;
    for (const auto& item : mapping.Items) {
        objectPaths.insert(item.ObjectPath);
        if (Encrypted) {
            UNIT_ASSERT(item.IV);
            UNIT_ASSERT(*item.IV == metadataIVs.at(item.ExportPrefix + "/metadata.json"));
            if (item.ObjectPath == "Table") {
                UNIT_ASSERT_VALUES_EQUAL(item.IndexIVs.size(), IndexNames.size());
                for (const auto& index : *metadata.GetIndexes()) {
                    const auto& prefix = physicalPrefixes.at(index.ImplTablePrefix);
                    UNIT_ASSERT_VALUES_EQUAL(item.IndexExportPrefixes.at(index.ImplTablePrefix), prefix);
                    UNIT_ASSERT(item.IndexIVs.at(index.ImplTablePrefix)
                        == metadataIVs.at(TString("backup/") + prefix + "/metadata.json"));
                }
            } else {
                UNIT_ASSERT(item.IndexIVs.empty());
            }
        } else {
            UNIT_ASSERT(item.IndexIVs.empty());
        }
    }
    UNIT_ASSERT(objectPaths.contains("Table"));
    UNIT_ASSERT(objectPaths.contains("Other"));
    return metadata;
}

void TMaterializedIndexBackup::EditIndexMapping(EIndexImportScenario scenario) {
    const TString path = "SchemaMapping/mapping.json.enc";
    const auto [plain, iv] = Storage.ReadEncrypted(path);
    NBackup::TSchemaMapping mapping;
    TString error;
    UNIT_ASSERT_C(mapping.Deserialize(plain, error), error);
    for (auto& item : mapping.Items) {
        switch (scenario) {
        case EIndexImportScenario::OneIndexIVMissing:
            item.IndexIVs.erase("by_value/indexImplTable");
            break;
        case EIndexImportScenario::NoIndexIVsInMapping:
            item.IndexIVs.clear();
            break;
        case EIndexImportScenario::LegacyMappingWithoutIndexPrefixes:
            item.IndexExportPrefixes.clear();
            break;
        default:
            UNIT_FAIL("Unexpected schema mapping edit");
        }
    }
    Storage.WriteEncrypted(path, mapping.Serialize(), iv);
}

void TMaterializedIndexBackup::SwapIndexFiles(const NBackup::TMetadata& metadata, const TString& file) {
    const auto& indexes = *metadata.GetIndexes();
    const TString first = "backup/" + indexes.at(0).ExportPrefix + "/" + file;
    const TString second = "backup/" + indexes.at(1).ExportPrefix + "/" + file;
    // Both files authenticate. Import must also verify which index owns the file.
    const TString content = Storage.Read(first);
    Storage.Write(first, Storage.Read(second));
    Storage.Write(second, content);
}

void TMaterializedIndexBackup::RestoreTables(Ydb::Import::ImportFromS3Settings::IndexPopulationMode mode,
        EIndexImportScenario scenario) {
    const bool noIndexIVs = scenario == EIndexImportScenario::NoIndexIVsInMapping;
    // Exercise both restore engines on the same backup.
    for (const bool directImport : {false, true}) {
        Runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(directImport);
        const TString restoredPath = directImport ? "/MyRoot/RestoredDirect" : "/MyRoot/Restored";
        ui32 indexBuilds = 0;
        auto observer = Runtime.AddObserver<TEvIndexBuilder::TEvCreateRequest>(
            [&](TEvIndexBuilder::TEvCreateRequest::TPtr&) { ++indexBuilds; });
        ui64 createTableTxId = 0;
        auto createObserver = Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>(
            [&](TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev) {
                if (ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexedTable) {
                    createTableTxId = ev->Get()->Record.GetTxId();
                }
            });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> creationComplete(Runtime, [&](const auto& ev) {
            return scenario == EIndexImportScenario::RebootDuringImport
                && createTableTxId && ev->Get()->Record.GetTxId() == createTableTxId;
        });
        TBlockEvents<NKikimr::NSchemeShard::TEvPrivate::TEvImportSchemeReady> schemeReady(Runtime, [&](const auto& ev) {
            // Private event IDs overlap: the executor's TEvLeaseExtend has the same ID.
            return scenario == EIndexImportScenario::RebootBeforeScheme
                && dynamic_cast<NKikimr::NSchemeShard::TEvPrivate::TEvImportSchemeReady*>(ev->GetBase());
        });
        TestImport(Runtime, ++TxId, "/MyRoot", Storage.ImportRequest(mode, {restoredPath}));
        if (scenario == EIndexImportScenario::RebootBeforeScheme) {
            Runtime.WaitFor("scheme getter reply after persisting schema mapping", [&] { return !schemeReady.empty(); });
            UNIT_ASSERT_C(schemeReady.front()->Get()->Success, schemeReady.front()->Get()->Error);
            schemeReady.Stop().clear();
            RebootTablet(Runtime, TTestTxConfig::SchemeShard, Runtime.AllocateEdgeActor());
        } else if (scenario == EIndexImportScenario::RebootDuringImport) {
            Runtime.WaitFor("table creation before restoring index data", [&] { return !creationComplete.empty(); });
            // Child items and their IVs have been persisted, but no restore tasks
            // have been sent yet. Resume must recover their IVs from the database.
            creationComplete.Stop().clear();
            RebootTablet(Runtime, TTestTxConfig::SchemeShard, Runtime.AllocateEdgeActor());
        }
        Env.TestWaitNotification(Runtime, TxId);
        if (scenario == EIndexImportScenario::SwapScheme || scenario == EIndexImportScenario::SwapData) {
            const auto result = TestGetImport(Runtime, TxId, "/MyRoot", Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_C(result.DebugString().Contains("File is corrupted"), result.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(indexBuilds, 0);
            continue;
        }
        if (noIndexIVs && mode == Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT) {
            const auto result = TestGetImport(Runtime, TxId, "/MyRoot", Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_C(result.DebugString().Contains("no index IV in schema mapping"), result.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(indexBuilds, 0);
            continue;
        }
        const auto result = TestGetImport(Runtime, TxId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_C(result.GetResponse().GetEntry().GetIssues().empty(), result.DebugString());
        // Without index IVs AUTO mode must fall back to building the indexes
        const bool expectBuild = mode == Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_BUILD || noIndexIVs;
        const size_t expectedBuilds = expectBuild ? IndexNames.size() : size_t(scenario == EIndexImportScenario::OneIndexIVMissing);
        UNIT_ASSERT_VALUES_EQUAL(indexBuilds, expectedBuilds);

        TestDescribeResult(DescribePath(Runtime, restoredPath), {NLs::PathExist, NLs::IndexesCount(2)});
        CheckRestoredRows(Runtime, restoredPath, "", 3);
        for (const auto& indexName : IndexNames) {
            TestDescribeResult(DescribePrivatePath(Runtime, restoredPath + "/" + indexName), {
                NLs::PathExist,
                NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
            });
            CheckRestoredRows(Runtime, restoredPath, "/" + indexName + "/indexImplTable", 3);
        }
    }
}

void TMaterializedIndexBackup::RestoreWithMissingIndexDigest() {
    const TString restoredPath = "/MyRoot/Restored";
    const TString indexDir = restoredPath + "/by_value";
    ui64 indexRestoreTxId = 0;
    auto proposalObserver =
        Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            for (const auto& tx : record.GetTransaction()) {
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpRestore
                    && tx.GetWorkingDir() == indexDir
                    && tx.GetRestore().GetTableName() == "indexImplTable")
                {
                    indexRestoreTxId = record.GetTxId();
                }
            }
        });

    bool strippedDigest = false;
    auto replyObserver = Runtime.AddObserver<TEvDataShard::TEvSchemaChanged>([&](const auto& ev) {
        auto& record = ev->Get()->Record;
        if (indexRestoreTxId
            && record.GetTxId() == indexRestoreTxId
            && record.GetOpResult().GetSuccess())
        {
            UNIT_ASSERT(!record.GetOpResult().GetDataDigest().empty());
            record.MutableOpResult()->ClearDataDigest();
            strippedDigest = true;
        }
    });

    TestImport(
        Runtime, ++TxId, "/MyRoot",
        Storage.ImportRequest(
            Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT, { restoredPath }));
    Env.TestWaitNotification(Runtime, TxId);
    UNIT_ASSERT(strippedDigest);
    const auto result = TestGetImport(Runtime, TxId, "/MyRoot", Ydb::StatusIds::CANCELLED);
    const auto issues =
        NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues());
    UNIT_ASSERT_STRING_CONTAINS(issues, indexDir + "/indexImplTable: shard: ");
    UNIT_ASSERT_STRING_CONTAINS(issues, ", error: shard did not provide a table digest");
}

void ExportImportMaterializedIndexes(bool isFs, bool encrypted,
        Ydb::Import::ImportFromS3Settings::IndexPopulationMode mode,
        const TIndexBackupOptions& options = {}) {
    TMaterializedIndexBackup backup(isFs, encrypted, options);
    backup.CreateTables();
    const auto metadata = backup.ExportTables(options.ExportEvent, options.LegacyDataShard);
    UNIT_ASSERT_VALUES_EQUAL(metadata.IsTableChecksumEnabled(), options.EnableTableChecksum);
    if (options.ImportScenario == EIndexImportScenario::NoIndexIVsInMapping
            || options.ImportScenario == EIndexImportScenario::OneIndexIVMissing
            || options.ImportScenario == EIndexImportScenario::LegacyMappingWithoutIndexPrefixes) {
        backup.EditIndexMapping(options.ImportScenario);
    } else if (options.ImportScenario == EIndexImportScenario::SwapScheme) {
        backup.SwapIndexFiles(metadata, "scheme.pb.enc");
    } else if (options.ImportScenario == EIndexImportScenario::SwapData) {
        backup.SwapIndexFiles(metadata, "data_00.csv.zst.enc");
    }
    backup.RestoreTables(mode, options.ImportScenario);
}

struct TComplexIndexBackupOptions {
    bool Prefixed = false;
    bool ToggleCompactForExport = false;
    TStringBuf CorruptEncryptedIndexFile = {};
};

void ExportImportComplexIndex(bool isFs, NKikimrSchemeOp::EIndexType type, const TComplexIndexBackupOptions& options = {}) {
    TBackupStorage storage(isFs);
    TTestBasicRuntime runtime;
    const bool isVector = type == NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree;
    const bool compact = type == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact
        || type == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance;
    TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true).EnableCompactFulltextIndex(compact));
    ConfigureIndexBackup(runtime, isFs);
    if (options.CorruptEncryptedIndexFile) {
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(true);
    }
    ui64 txId = 100;

    TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
        Name: "Table"
        Columns { Name: "key" Type: "%s" }
        Columns { Name: "embedding" Type: "String" }
        Columns { Name: "prefix" Type: "Uint32" }
        Columns { Name: "value" Type: "String" }
        KeyColumnNames: ["key"]
    )", isVector ? "Uint32" : "Uint64"));
    env.TestWaitNotification(runtime, txId);
    TVector<TString> indexColumns;
    const ui32 rowCount = isVector ? 200 : 4;
    if (isVector) {
        WriteVectorTableRows(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/Table", 0, 0, rowCount);
        indexColumns = options.Prefixed ? TVector<TString>{"prefix", "embedding"} : TVector<TString>{"embedding"};
        TestBuildVectorIndex(runtime, ++txId, TTestTxConfig::SchemeShard,
            "/MyRoot", "/MyRoot/Table", "index1", indexColumns);
    } else {
        for (ui64 row = 0; row < rowCount; ++row) {
            const TString text = row % 2 ? "green apple" : "red apple and red car";
            UploadRow(runtime, "/MyRoot/Table", 0, {1}, {4}, {TCell::Make(row)}, {TCell(text.data(), text.size())});
        }
        indexColumns = {"value"};
        Ydb::Table::TableIndex index;
        index.set_name("index1");
        index.add_index_columns("value");
        const bool relevance = type == NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance
            || type == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance;
        auto* settings = relevance
            ? index.mutable_global_fulltext_relevance_index()->mutable_fulltext_settings()
            : index.mutable_global_fulltext_plain_index()->mutable_fulltext_settings();
        auto* column = settings->add_columns();
        column->set_column("value");
        column->mutable_analyzers()->set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", index);
    }
    env.TestWaitNotification(runtime, txId);
    const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
    UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

    if (options.ToggleCompactForExport) {
        for (const char* name : {"z_global", "zz_global"}) {
            Ydb::Table::TableIndex global;
            global.set_name(name);
            global.add_index_columns("value");
            global.mutable_global_index();
            TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", global);
            env.TestWaitNotification(runtime, txId);
        }
        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(!compact);
    }
    TestExport(runtime, ++txId, "/MyRoot", storage.ExportRequest({{"/MyRoot/Table", "backup"}}, true, "zstd"));
    env.TestWaitNotification(runtime, txId);
    TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

    if (options.ToggleCompactForExport) {
        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(compact);
    }
    using TSettings = Ydb::Import::ImportFromS3Settings;
    const auto restore = [&](const TString& restoredPath, TSettings::IndexPopulationMode mode) {
        TestImport(runtime, ++txId, "/MyRoot", storage.ImportRequest(mode, {restoredPath}));
        env.TestWaitNotification(runtime, txId);
    };
    if (options.CorruptEncryptedIndexFile) {
        const auto metadata =
            NBackup::TMetadata::Deserialize(storage.ReadBackupFile("backup/metadata.json"));
        UNIT_ASSERT(metadata.IsTableChecksumEnabled());
        UNIT_ASSERT(metadata.GetIndexes());
        const auto& indexes = *metadata.GetIndexes();
        const auto docs = FindIf(indexes, [](const auto& entry) {
            return entry.ImplTablePrefix == "index1/indexImplDocsTable";
        });
        UNIT_ASSERT(docs != indexes.end());
        const TString path = TStringBuilder()
            << "backup/"
            << docs->ExportPrefix
            << "/"
            << options.CorruptEncryptedIndexFile;
        UNIT_ASSERT(!storage.Read(path).empty());
        storage.Write(path, "invalid ciphertext");

        TVector<TString> builds;
        auto observer = ObserveIndexBuilds(runtime, builds);
        restore("/MyRoot/Compatible", TSettings::INDEX_POPULATION_MODE_AUTO);
        const auto failed = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(
            NYql::IssuesFromMessageAsString(failed.GetResponse().GetEntry().GetIssues()),
            path + ": File is corrupted");
        UNIT_ASSERT(builds.empty());

        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(false);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        const TString restoredPath = "/MyRoot/Incompatible";
        restore(restoredPath, TSettings::INDEX_POPULATION_MODE_AUTO);
        TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(builds, (TVector<TString>{ "index1" }));
        CheckRestoredRows(runtime, restoredPath, "", rowCount);
        TestDescribeResult(
            DescribePrivatePath(runtime, restoredPath + "/index1"),
            {
                NLs::PathExist,
                NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance),
                NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
            });
        return;
    }
    const auto implTables = NTableIndex::GetImplTables(type, indexColumns);
    for (const bool directImport : {false, true}) {
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(directImport);
        const TString restoredPath = directImport ? "/MyRoot/RestoredDirect" : "/MyRoot/Restored";
        ui32 indexBuilds = 0;
        auto observer = runtime.AddObserver<TEvIndexBuilder::TEvCreateRequest>(
            [&](auto&) { ++indexBuilds; });
        restore(restoredPath, TSettings::INDEX_POPULATION_MODE_IMPORT);
        TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(indexBuilds, 0);
        CheckRestoredRows(runtime, restoredPath, "", rowCount);
        TestDescribeResult(DescribePrivatePath(runtime, restoredPath + "/index1"), {
            NLs::PathExist,
            NLs::IndexType(type),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
        });
        for (const auto& implTable : implTables) {
            const TString suffix = TStringBuilder() << "/index1/" << implTable;
            // Compare the actual non-empty implementation tables:
            // a rebuilt or silently skipped index must not pass as restored.
            UNIT_ASSERT_C(CountRows(runtime, "/MyRoot/Table" + suffix) > 0, suffix);
            UNIT_ASSERT_VALUES_EQUAL(ReadShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table" + suffix),
                ReadShards(runtime, TTestTxConfig::SchemeShard, restoredPath + suffix));
        }
    }

    if (options.ToggleCompactForExport) {
        // A legacy DataShard uses the runtime flag to list either one extra table or one too few.
        storage.EditTableMetadata([&](NJson::TJsonValue& metadata) {
            auto& indexes = metadata["indexes"].GetArraySafe();
            const TString dictPrefix = "index1/indexImplDictTable";
            if (compact) {
                NJson::TJsonValue dict;
                dict["impl_table_prefix"] = dictPrefix;
                dict["export_prefix"] = dictPrefix;
                indexes.insert(indexes.begin(), std::move(dict));
            } else {
                const auto dict = FindIf(indexes, [&](const auto& entry) { return entry["impl_table_prefix"].GetString() == dictPrefix; });
                UNIT_ASSERT(dict != indexes.end());
                indexes.erase(dict);
            }
            for (size_t i = 0; i < indexes.size(); ++i) {
                indexes[i]["export_prefix"] = Sprintf("%03zu", i + 1);
            }
        });

        const auto checkRejected = [&](const TString& dst, const TString& issue) {
            restore(dst, TSettings::INDEX_POPULATION_MODE_IMPORT);
            const auto result = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues()), issue);
        };
        const auto checkRestored = [&](const TString& dst, TSettings::IndexPopulationMode mode, const TVector<TString>& expectedBuilds) {
            TVector<TString> builds;
            auto observer = ObserveIndexBuilds(runtime, builds);
            restore(dst, mode);
            TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
            Sort(builds);
            UNIT_ASSERT_VALUES_EQUAL(builds, expectedBuilds);
            CheckRestoredRows(runtime, dst, "/z_global/indexImplTable", rowCount);
            CheckRestoredRows(runtime, dst, "/zz_global/indexImplTable", rowCount);
            for (const auto& impl : implTables) {
                const TString suffix = TStringBuilder() << "/index1/" << impl;
                UNIT_ASSERT_VALUES_EQUAL(ReadShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table" + suffix),
                    ReadShards(runtime, TTestTxConfig::SchemeShard, dst + suffix));
            }
        };

        checkRestored("/MyRoot/MappedImport", TSettings::INDEX_POPULATION_MODE_IMPORT, {});
        checkRestored("/MyRoot/MappedAuto", TSettings::INDEX_POPULATION_MODE_AUTO, {});

        const TString path = "SchemaMapping/mapping.json.enc";
        const auto [plain, iv] = storage.ReadEncrypted(path);
        NBackup::TSchemaMapping mapping;
        TString error;
        UNIT_ASSERT_C(mapping.Deserialize(plain, error), error);
        UNIT_ASSERT_VALUES_EQUAL(mapping.Items.size(), 1);
        auto& prefixes = mapping.Items.front().IndexExportPrefixes;
        const TString missing = compact ? "index1/indexImplDocsTable" : "index1/indexImplDictTable";
        UNIT_ASSERT_VALUES_EQUAL(prefixes.erase(missing), 1);
        storage.WriteEncrypted(path, mapping.Serialize(), iv);
        checkRejected("/MyRoot/PartialImport", missing);
        checkRestored("/MyRoot/PartialAuto", TSettings::INDEX_POPULATION_MODE_AUTO, {"index1"});

        prefixes.clear(); // Older backups have no directory mapping.
        storage.WriteEncrypted(path, mapping.Serialize(), iv);
        checkRejected("/MyRoot/LegacyImport", "index1/indexImplDictTable");
        checkRestored("/MyRoot/LegacyAuto", TSettings::INDEX_POPULATION_MODE_AUTO, {"index1", "z_global", "zz_global"});
    }
}

} // namespace

Y_UNIT_TEST_SUITE(TEncryptedMaterializedIndexTests) {
    Y_UNIT_TEST_QUAD(ImportWithoutIndexData, IsFs, Encrypted) {
        TBackupStorage storage(IsFs, Encrypted ? "AES-128-GCM" : "");
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        ConfigureIndexBackup(runtime, IsFs);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        for (ui32 row = 1; row <= 3; ++row) {
            const TString value = Sprintf("value%u", row);
            UploadRow(runtime, "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(row)}, {TCell(value.data(), value.size())});
        }
        Ydb::Table::TableIndex index;
        index.set_name("by_value");
        index.add_index_columns("value");
        index.mutable_global_index();
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", index);
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, "/MyRoot/Table/by_value/indexImplTable"), 3);

        TestExport(runtime, ++txId, "/MyRoot", storage.ExportRequest({{"/MyRoot/Table", "backup"}}, false));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        using TSettings = Ydb::Import::ImportFromS3Settings;
        for (const auto mode : {TSettings::INDEX_POPULATION_MODE_IMPORT,
                TSettings::INDEX_POPULATION_MODE_AUTO, TSettings::INDEX_POPULATION_MODE_BUILD}) {
            const TString restoredPath = TStringBuilder() << "/MyRoot/Restored" << static_cast<int>(mode);
            ui32 indexBuilds = 0;
            auto observer = runtime.AddObserver<TEvIndexBuilder::TEvCreateRequest>([&](auto&) { ++indexBuilds; });
            TestImport(runtime, ++txId, "/MyRoot", storage.ImportRequest(mode, {restoredPath}));
            env.TestWaitNotification(runtime, txId);
            if (mode == TSettings::INDEX_POPULATION_MODE_IMPORT) {
                const auto result = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
                const TString issues = NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues());
                UNIT_ASSERT_STRING_CONTAINS(issues, "materialized index data is missing from the backup");
                UNIT_ASSERT_STRING_CONTAINS(issues, "IMPORT mode requires exported index data");
                UNIT_ASSERT_STRING_CONTAINS(issues, "BUILD or AUTO");
                UNIT_ASSERT_STRING_CONTAINS(issues, "include_index_data=true");
                UNIT_ASSERT_STRING_CONTAINS(issues, "scheme.pb");
                UNIT_ASSERT_VALUES_EQUAL(indexBuilds, 0);
                continue;
            }
            TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(indexBuilds, 1);
            for (const TString suffix : {"", "/by_value/indexImplTable"}) {
                CheckRestoredRows(runtime, restoredPath, suffix, 3);
            }
        }
    }

    void CheckHnswDefinitionAndGlobalIndexData(bool isFs, bool encrypted, bool missingPostingTable) {
        TBackupStorage storage(isFs, encrypted ? "AES-128-GCM" : "");
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        ConfigureIndexBackup(runtime, isFs);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableHnswIndex(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "embedding" Type: "String" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "hnsw_idx" Type: EIndexTypeGlobalHnsw KeyColumnNames: ["key", "embedding"]
                HnswIndexDescription { Settings {
                    settings { metric: DISTANCE_COSINE vector_type: VECTOR_TYPE_UINT8 vector_dimension: 2 m: 24 }
                    clusters: 1 levels: 1
                } }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const ui64 key = 42;
        const char embedding[] = {1, 2, Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8};
        UploadRow(runtime, "/MyRoot/Table", 0, {1}, {2}, {TCell::Make(key)}, {TCell(embedding, sizeof(embedding))});
        Ydb::Table::TableIndex global;
        global.set_name("z_global");
        global.add_index_columns("embedding");
        global.mutable_global_index();
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", global);
        env.TestWaitNotification(runtime, txId);

        if (missingPostingTable) {
            DropIndexImplTable(runtime, env, ++txId, "/MyRoot/Table/hnsw_idx", "indexImplPostingTable");
        }

        // An existing ready index can still be copied after HNSW creation is disabled.
        flags.SetEnableHnswIndex(false);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        TVector<TString> backedUpTables;
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.HasBackup()) {
                    backedUpTables.push_back(tx.GetBackup().GetTableName());
                }
            }
        });
        TestExport(runtime, ++txId, "/MyRoot", storage.ExportRequest({{"/MyRoot/Table", "backup"}}));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        Sort(backedUpTables);
        UNIT_ASSERT_VALUES_EQUAL(backedUpTables, (TVector<TString>{"0", "indexImplTable"}));

        Ydb::Table::CreateTableRequest scheme;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(storage.ReadBackupFile("backup/scheme.pb"), &scheme));
        UNIT_ASSERT_VALUES_EQUAL(scheme.indexes_size(), 2);
        const auto hnsw = FindIf(scheme.indexes(), [](const auto& index) { return index.has_global_hnsw_index(); });
        UNIT_ASSERT(hnsw != scheme.indexes().end());
        UNIT_ASSERT_VALUES_EQUAL(hnsw->name(), "hnsw_idx");
        UNIT_ASSERT_VALUES_EQUAL(hnsw->index_columns_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(hnsw->global_hnsw_index().vector_settings().settings().vector_dimension(), 2);
        UNIT_ASSERT_VALUES_EQUAL(hnsw->global_hnsw_index().vector_settings().settings().m(), 24);
        UNIT_ASSERT_VALUES_EQUAL(hnsw->global_hnsw_index().has_prefix_table_settings(), !missingPostingTable);

        const auto metadata = NBackup::TMetadata::Deserialize(storage.ReadBackupFile("backup/metadata.json"));
        UNIT_ASSERT(metadata.GetIndexes());
        UNIT_ASSERT_VALUES_EQUAL(metadata.GetIndexes()->size(), 1);
        const auto& index = metadata.GetIndexes()->front();
        UNIT_ASSERT_VALUES_EQUAL(index.ImplTablePrefix, "z_global/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(index.ExportPrefix, encrypted ? "001" : "z_global/indexImplTable");
        UNIT_ASSERT_STRING_CONTAINS(storage.ReadBackupFile("backup/" + index.ExportPrefix + "/data_00.csv"), "42");

        if (!encrypted && isFs) {
            // Older plaintext backups have no list of impl tables.
            storage.RemoveIndexListFromPlaintextMetadata();
        }
        TVector<TString> builds;
        auto buildObserver = ObserveIndexBuilds(runtime, builds);
        TestImport(runtime, ++txId, "/MyRoot", storage.ImportRequest(
            Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO, {"/MyRoot/Restored"}));
        env.TestWaitNotification(runtime, txId);
        const auto result = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues()),
            "HNSW index support is disabled (EnableHnswIndex)");
        UNIT_ASSERT_VALUES_EQUAL(builds, (TVector<TString>{"hnsw_idx"}));
    }

    Y_UNIT_TEST_QUAD(ExportHnswDefinitionAndGlobalIndexData, IsFs, Encrypted) {
        CheckHnswDefinitionAndGlobalIndexData(IsFs, Encrypted, false);
    }

    Y_UNIT_TEST(ExportGlobalIndexDataDuringHnswRebuild) {
        CheckHnswDefinitionAndGlobalIndexData(false, true, true);
    }

    Y_UNIT_TEST_QUAD(VectorIndex, IsFs, Prefixed) {
        ExportImportComplexIndex(IsFs, NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, {.Prefixed = Prefixed});
    }

    Y_UNIT_TEST(EncryptedIndexExportReportsSchemeConversionError) {
        TBackupStorage storage(true);
        TTestBasicRuntime runtime;
        TSchemeShard* ss = nullptr;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true),
            [&](const TActorId& tablet, TTabletStorageInfo* info) { return ss = new TSchemeShard(tablet, info); });
        ConfigureIndexBackup(runtime, true);
        ui64 txId = 100;
        CreateVectorIndexTable(runtime, env, txId, "vector_idx", false);
        // Simulate a stored table description that the public scheme converter cannot represent.
        runtime.RunCall([&] {
            const auto table = TPath::Resolve("/MyRoot/Table", ss);
            auto* ttl = ss->Tables.at(table.Base()->PathId)->MutableTTLSettings().MutableEnabled();
            ttl->SetColumnName("key");
            ttl->AddTiers()->SetApplyAfterSeconds(60);
            ss->ClearDescribePathCaches(table.Base(), true);
            return true;
        });
        AsyncExport(runtime, ++txId, "/MyRoot", storage.ExportRequest({{"/MyRoot/Table", "backup"}}));
        TAutoPtr<IEventHandle> handle;
        const auto& entry = runtime.GrabEdgeEvent<TEvExport::TEvCreateExportResponse>(handle)->Record.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL_C(entry.GetStatus(), Ydb::StatusIds::BAD_REQUEST, entry.GetIssues());
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(entry.GetIssues()), "invalid TTL settings: Undefined tier action");
    }

    Y_UNIT_TEST(EncryptedIndexMetadataCommitLimit) {
        TBackupStorage storage(true);
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        ConfigureIndexBackup(runtime, true);
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "id" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["id"]
            }
            IndexDescription { Name: "by_value" Type: EIndexTypeGlobal KeyColumnNames: ["value"] }
        )");
        env.TestWaitNotification(runtime, txId);

        TControlWrapper limit;
        TControlBoard::RegisterSharedControl(limit, runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        limit.Reset(2, 1, 4096);
        const auto runExport = [&](const TVector<std::pair<TString, TString>>& items) {
            TestExport(runtime, ++txId, "/MyRoot", storage.ExportRequest(items));
            env.TestWaitNotification(runtime, txId);
        };
        // The destinations fit in the request, but are persisted in both the settings and mapping.
        TString directory;
        for (ui32 i = 0; i < 12; ++i) {
            directory += TString(240, 'x') + "/";
        }
        runtime.GetAppData().FeatureFlags.SetEnableViewExport(true);
        TVector<std::pair<TString, TString>> items{{"/MyRoot/Table", "backup"}};
        for (ui32 i = 0; i < 200; ++i) {
            const TString name = TStringBuilder() << "View" << i;
            TestCreateView(runtime, ++txId, "/MyRoot", Sprintf(R"(Name: "%s" QueryText: "SELECT 1")", name.c_str()));
            env.TestWaitNotification(runtime, txId);
            items.emplace_back("/MyRoot/" + name, directory + name);
        }
        runExport(items);
        const auto result = TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues()),
            "Encrypted index export metadata exceeds the maximum SchemeShard commit size");
        runExport({{"/MyRoot/Table", "backup"}});
        TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ImportIndexIVsCommitLimit) {
        TBackupStorage storage(true);
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableIndexMaterialization(true));
        ConfigureIndexBackup(runtime, true);
        ui64 txId = 100;

        TStringBuilder table;
        table << R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "id" Type: "Uint32" }
                Columns { Name: "value" Type: "Uint32" }
                KeyColumnNames: ["id"]
            }
        )";
        for (ui32 i : xrange(4)) {
            table << R"(IndexDescription { Name: ")" << TString(220, 'x') << i
                << R"(" Type: EIndexTypeGlobal KeyColumnNames: ["value"] })";
        }
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", table);
        env.TestWaitNotification(runtime, txId);
        TestExport(runtime, ++txId, "/MyRoot", storage.ExportRequest({{"/MyRoot/Table", "backup"}}));
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);

        TControlWrapper limit;
        TControlBoard::RegisterSharedControl(limit, runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        limit.Reset(2, 1, 4096);
        const auto runImport = [&](ui32 destinations) {
            TVector<TString> paths;
            for (ui32 i : xrange(destinations)) {
                paths.push_back(TStringBuilder() << "/MyRoot/Restored" << i);
            }
            TestImport(runtime, ++txId, "/MyRoot", storage.ImportRequest(Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT, paths));
            env.TestWaitNotification(runtime, txId);
        };

        // Every selected destination persists its own IV map. Each map fits by itself.
        runImport(1200);
        const auto checkCancelled = [&] {
            const auto result = TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetResponse().GetEntry().GetIssues()),
                "Index IVs in the import schema mapping exceed the maximum SchemeShard commit size");
        };
        checkCancelled();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        checkCancelled();
        TestLs(runtime, "/MyRoot/Restored0", false, NLs::PathNotExist);
        runImport(1);
        TestGetImport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Restored0"), {NLs::PathExist, NLs::IndexesCount(4)});
    }

    Y_UNIT_TEST_FLAG(FulltextRelevanceLayoutChangedBeforeExport, Compact) {
        const auto type = Compact ? NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance
            : NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance;
        ExportImportComplexIndex(false, type, {.ToggleCompactForExport = true});
    }

    Y_UNIT_TEST_QUAD(FulltextIndex, Compact, Relevance) {
        const auto type = Compact
            ? (Relevance ? NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance : NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact)
            : (Relevance ? NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance : NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain);
        ExportImportComplexIndex(false, type);
    }

    Y_UNIT_TEST(AutoDefersIndexMetadataDecryptionError) {
        ExportImportComplexIndex(
            false, NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance,
            { .CorruptEncryptedIndexFile = "metadata.json.enc" });
    }

    Y_UNIT_TEST(AutoDefersIndexTableChecksumDecryptionError) {
        ExportImportComplexIndex(
            false, NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance,
            { .CorruptEncryptedIndexFile = "table_checksum.json.enc" });
    }

    Y_UNIT_TEST(ShouldNameIndexBackingTableWhenShardDigestIsMissing) {
        TMaterializedIndexBackup backup(false, true, { .EnableTableChecksum = true });
        backup.CreateTables();
        backup.ExportTables(EIndexExportEvent::None, false);
        backup.RestoreWithMissingIndexDigest();
    }

    Y_UNIT_TEST_FLAG(DataShardWithoutIndexPrefixes, IsFs) {
        ExportImportMaterializedIndexes(IsFs, true, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT,
            {.Algorithm = "AES-128-GCM", .ChangefeedsExport = true, .LegacyDataShard = true});
    }

    Y_UNIT_TEST_QUAD(LegacyDataShardWithChangefeedsDisabled, IsFs, Auto) {
        using TSettings = Ydb::Import::ImportFromS3Settings;
        ExportImportMaterializedIndexes(IsFs, true, Auto ? TSettings::INDEX_POPULATION_MODE_AUTO : TSettings::INDEX_POPULATION_MODE_IMPORT,
            {.ChangefeedsExport = true, .LegacyDataShard = true, .ExportEvent = EIndexExportEvent::DisableChangefeedsOnLegacyDataShard,
             .ImportScenario = EIndexImportScenario::RebootBeforeScheme});
    }

    Y_UNIT_TEST(LegacyMappingWithoutIndexPrefixes) {
        ExportImportMaterializedIndexes(true, true, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT,
            {.ChangefeedsExport = true, .ImportScenario = EIndexImportScenario::LegacyMappingWithoutIndexPrefixes});
    }

    Y_UNIT_TEST(YtBackupDuringVectorIndexRebuild) {
        CheckIncompleteVectorIndexExport(false, false, EIncompleteIndexStage::BeforeBackup, true);
    }

    Y_UNIT_TEST_QUAD(BackupWithoutIndexDataDuringVectorIndexRebuild, IsFs, Encrypted) {
        CheckIncompleteVectorIndexExport(IsFs, false, EIncompleteIndexStage::BeforeBackup,
            false, Encrypted, false);
    }

    Y_UNIT_TEST_FLAG(UnencryptedIndexBackupDuringVectorIndexRebuild, IsFs) {
        CheckIncompleteVectorIndexExport(IsFs, false, EIncompleteIndexStage::BeforeBackup,
            false, false, true);
    }

    Y_UNIT_TEST_QUAD(RejectIncompleteVectorIndex, IsFs, Prefixed) {
        CheckIncompleteVectorIndexExport(IsFs, Prefixed, EIncompleteIndexStage::BeforeExport);
    }

    Y_UNIT_TEST_FLAG(RejectIncompleteIndexBeforeMetadata, IsFs) {
        CheckIncompleteVectorIndexExport(IsFs, false, EIncompleteIndexStage::BeforeMetadata);
    }

    Y_UNIT_TEST_FLAG(RejectIncompleteIndexBeforeBackup, IsFs) {
        CheckIncompleteVectorIndexExport(IsFs, false, EIncompleteIndexStage::BeforeBackup);
    }

    Y_UNIT_TEST_QUAD(Build, IsFs, Encrypted) {
        ExportImportMaterializedIndexes(IsFs, Encrypted, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_BUILD);
    }

    Y_UNIT_TEST_QUAD(Import, IsFs, Encrypted) {
        ExportImportMaterializedIndexes(IsFs, Encrypted, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT);
    }

    Y_UNIT_TEST_QUAD(Auto, IsFs, Encrypted) {
        ExportImportMaterializedIndexes(IsFs, Encrypted, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO);
    }

    Y_UNIT_TEST_FLAG(ImportAes, IsFs) {
        ExportImportMaterializedIndexes(
            IsFs, true, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT,
            {.Algorithm = "AES-128-GCM", .EnableTableChecksum = true});
    }

    Y_UNIT_TEST_QUAD(RejectSwappedIndexFiles, IsFs, Data) {
        ExportImportMaterializedIndexes(IsFs, true, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT,
            {.ImportScenario = Data ? EIndexImportScenario::SwapData : EIndexImportScenario::SwapScheme});
    }

    Y_UNIT_TEST_QUAD(ImportWithSchemeShardReboot, IsFs, BeforeScheme) {
        ExportImportMaterializedIndexes(IsFs, true, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT,
            {.ImportScenario = BeforeScheme ? EIndexImportScenario::RebootBeforeScheme : EIndexImportScenario::RebootDuringImport});
    }

    Y_UNIT_TEST_QUAD(ImportWithChangefeed, IsFs, ChangefeedsExport) {
        ExportImportMaterializedIndexes(IsFs, true, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT,
            {.ChangefeedsExport = ChangefeedsExport});
    }

    Y_UNIT_TEST_FLAG(ExportWithRebootBeforeBackupPropose, IsFs) {
        ExportImportMaterializedIndexes(IsFs, true, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT,
            {.ExportEvent = EIndexExportEvent::RebootBeforeBackupPropose});
    }

    Y_UNIT_TEST_FLAG(ChangefeedDuringExport, IsFs) {
        ExportImportMaterializedIndexes(IsFs, true, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT,
            {.ExportEvent = EIndexExportEvent::ChangefeedDuringExport});
    }

    Y_UNIT_TEST(OneMissingIndexIVOnlyRebuildsThatIndex) {
        ExportImportMaterializedIndexes(true, true, Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO,
            {.ImportScenario = EIndexImportScenario::OneIndexIVMissing});
    }

    Y_UNIT_TEST_QUAD(NoIndexIVsInMapping, IsFs, Auto) {
        ExportImportMaterializedIndexes(IsFs, true,
            Auto ? Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO
                 : Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT,
            {.ImportScenario = EIndexImportScenario::NoIndexIVsInMapping});
    }
}
