#include "workload_manager.h"
#include "metadata.h"

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/common/env.h>
#include <util/folder/path.h>
#include <util/generic/algorithm.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/public/api/protos/ydb_value.pb.h>

namespace NKikimr::NBackup {

Y_UNIT_TEST_SUITE(WorkloadManagerBackup) {
    Y_UNIT_TEST(ClassifierPreservesOptionalValuesAndRank) {
        Ydb::ResultSet result;
        for (const auto* column : {"Name", "Rank", "Action", "HasStream", "ResourcePool"}) {
            result.add_columns()->set_name(column);
        }
        auto& row = *result.add_rows();
        row.add_items()->set_text_value("a`b");
        row.add_items()->set_int64_value(5);
        row.add_items()->set_text_value("reject");
        row.add_items()->set_bool_value(false);
        row.add_items()->set_null_flag_value(google::protobuf::NULL_VALUE);
        THashMap<TString, TString> queries;
        BuildClassifierQueries(result, queries);
        UNIT_ASSERT_VALUES_EQUAL(queries.at("a`b"),
            "CREATE RESOURCE POOL CLASSIFIER `a``b` WITH (\n"
            "    rank = '5',\n    action = 'reject',\n    has_stream = 'false'\n);\n");
    }

    Y_UNIT_TEST(ClassifierMetadataTableHasAnOrdinaryMappingPath) {
        UNIT_ASSERT(WorkloadObjectFromPath(".metadata/workload_manager/classifiers/resource_pool_classifiers") == EWorkloadObject::None);
        UNIT_ASSERT(WorkloadObjectFromPath(".../workload_manager/classifiers/resource_pool_classifiers") == EWorkloadObject::Classifier);
    }

    Y_UNIT_TEST(ArchiveWithPoolAndClassifier) {
        const TFsPath root = SRC_("ut/data/workload_manager");
        TSchemaMapping mapping;
        TString error;
        UNIT_ASSERT_C(mapping.Deserialize(TFileInput(root / "SchemaMapping/mapping.json").ReadAll(), error), error);
        UNIT_ASSERT_VALUES_EQUAL(mapping.Items.size(), 2);

        NKikimrSchemeOp::TResourcePoolDescription pool;
        pool.SetName("analytics");
        (*pool.MutableProperties()->MutableProperties())["concurrent_query_limit"] = "4";
        Ydb::ResultSet classifiers;
        for (const auto* column : {"Name", "Rank", "ResourcePool", "HasStream"}) {
            classifiers.add_columns()->set_name(column);
        }
        auto& row = *classifiers.add_rows();
        row.add_items()->set_text_value("analytics");
        row.add_items()->set_int64_value(5);
        row.add_items()->set_text_value("analytics");
        row.add_items()->set_bool_value(false);
        THashMap<TString, TString> queries;
        BuildClassifierQueries(classifiers, queries);

        const auto check = [&](TStringBuf directory, const TString& sql, const NYdb::NDump::NFiles::TFileInfo& file) {
            const TString path = TString(".../workload_manager/") + directory + "/";
            const auto it = FindIf(mapping.Items, [&](const auto& item) {
                return item.ObjectPath == path + "analytics";
            });
            UNIT_ASSERT(it != mapping.Items.end());
            UNIT_ASSERT_VALUES_EQUAL(it->ExportPrefix, path + "001");
            const auto prefix = root / it->ExportPrefix;
            UNIT_ASSERT_VALUES_EQUAL(TFileInput(prefix / file.FileName).ReadAll(), sql);
            UNIT_ASSERT(!TMetadata::Deserialize(TFileInput(prefix / "metadata.json").ReadAll()).GetEnablePermissions());
        };
        check("pools", BuildResourcePoolQuery(pool), NYdb::NDump::NFiles::CreateResourcePool());
        check("classifiers", queries.at("analytics"), NYdb::NDump::NFiles::CreateResourcePoolClassifier());
    }

}

}
