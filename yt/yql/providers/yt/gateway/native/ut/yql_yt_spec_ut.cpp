#include <yt/yql/providers/yt/gateway/native/yql_yt_spec.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYql::NNative {

    Y_UNIT_TEST_SUITE(TYtFileCacheTtl) {
        Y_UNIT_TEST(UsesFileStorageForCluster) {
            auto settings = std::make_shared<TYtSettings>();
            settings->FileCacheTtl = TDuration::Days(5);
            settings->_DefaultFileCacheTtl = TDuration::Days(2);
            settings->TmpFolder["cluster"] = "//tmp/files";
            settings->TablesTmpFolder["cluster"] = "//home/tables";
            auto entry = MakeIntrusive<TTransactionCache::TEntry>();
            entry->Cluster = "cluster";

            NYT::TOperationOptions options;
            FillOperationOptionsImpl(options, settings, entry);
            UNIT_ASSERT_VALUES_EQUAL(options.FileStorage_.GetRef(), "//tmp/files");
            UNIT_ASSERT_VALUES_EQUAL(options.FileExpirationTimeout_.GetRef(), TDuration::Days(2));

            settings->TmpFolder.Clear();
            settings->TablesTmpFolder["cluster"] = "//tmp/tables";
            NYT::TOperationOptions customStorage;
            customStorage.FileStorage("//home/files");
            FillOperationOptionsImpl(customStorage, settings, entry);
            UNIT_ASSERT_VALUES_EQUAL(customStorage.FileExpirationTimeout_.GetRef(), TDuration::Days(5));
        }
    } // Y_UNIT_TEST_SUITE(TYtFileCacheTtl)

} // namespace NYql::NNative
