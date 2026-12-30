#include <yt/yql/providers/yt/common/yql_configuration.h>
#include <yt/yql/providers/yt/common/yql_yt_settings.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYql {

    Y_UNIT_TEST_SUITE(TYtTmpTtl) {
        Y_UNIT_TEST(Defaults) {
            TYtSettings settings;
            UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "cluster"), DEFAULT_TEMP_TABLES_TTL);
            UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), DEFAULT_QUERY_CACHE_TTL);

            settings._DefaultTempTablesTtl = TDuration::Days(2);
            settings._DefaultQueryCacheTtl = TDuration::Days(3);
            UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "cluster"), TDuration::Days(2));
            UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), TDuration::Days(3));
        }

        Y_UNIT_TEST(FolderScope) {
            TYtSettings settings;
            settings.TempTablesTtl = TDuration::Days(5);
            settings.QueryCacheTtl = TDuration::Days(6);
            settings._DefaultTempTablesTtl = TDuration::Days(2);
            settings._DefaultQueryCacheTtl = TDuration::Days(3);
            for (const auto* folder : {"", "//tmp", "//tmp/", "//tmp/user", "tmp/user"}) {
                settings.TmpFolder = folder;
                UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "cluster"), TDuration::Days(2));
                UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), TDuration::Days(3));
            }
            for (const auto* folder : {"//", "//tmp2", "//home/tmp", "tmp-other"}) {
                settings.TmpFolder = folder;
                UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "cluster"), TDuration::Days(5));
                UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), TDuration::Days(6));
            }
            settings.TablesTmpFolder["other"] = "//tmp/user";
            UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "other"), TDuration::Days(2));
            UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "other"), TDuration::Days(3));
        }

        Y_UNIT_TEST(FileCacheStorage) {
            TYtSettings settings;
            UNIT_ASSERT_VALUES_EQUAL(GetFileCacheTtl(settings, "//tmp/files"), DEFAULT_FILE_CACHE_TTL);

            settings._DefaultFileCacheTtl = TDuration::Days(2);
            settings.TablesTmpFolder = "//home/tables";
            for (const auto* folder : {"//tmp", "//tmp/yt_wrapper/file_storage", "tmp/files"}) {
                UNIT_ASSERT_VALUES_EQUAL(GetFileCacheTtl(settings, folder), TDuration::Days(2));
            }
            settings.TablesTmpFolder = "//tmp/tables";
            for (const auto* folder : {"//home/files", "//tmp2", "//home/tmp"}) {
                UNIT_ASSERT_VALUES_EQUAL(GetFileCacheTtl(settings, folder), DEFAULT_FILE_CACHE_TTL);
            }
        }

        Y_UNIT_TEST(FileCacheLimits) {
            TYtSettings settings;
            settings._DefaultFileCacheTtl = TDuration::Days(2);
            settings.FileCacheTtl = TDuration::Days(3);
            UNIT_ASSERT_VALUES_EQUAL(GetFileCacheTtl(settings, "//tmp"), TDuration::Days(2));
            settings.FileCacheTtl = TDuration::Hours(1);
            UNIT_ASSERT_VALUES_EQUAL(GetFileCacheTtl(settings, "//tmp"), TDuration::Hours(1));
            settings.FileCacheTtl = TDuration::Zero();
            UNIT_ASSERT_VALUES_EQUAL(GetFileCacheTtl(settings, "//tmp"), TDuration::Days(2));
            UNIT_ASSERT_VALUES_EQUAL(GetFileCacheTtl(settings, "//home"), TDuration::Zero());

            settings._DefaultFileCacheTtl = TDuration::Zero();
            UNIT_ASSERT_VALUES_EQUAL(GetFileCacheTtl(settings, "//tmp"), TDuration::Zero());
            settings.FileCacheTtl = TDuration::Hours(1);
            UNIT_ASSERT_VALUES_EQUAL(GetFileCacheTtl(settings, "//tmp"), TDuration::Hours(1));
        }

        Y_UNIT_TEST(ZeroDefaultLimits) {
            TYtSettings settings;
            settings._DefaultTempTablesTtl = TDuration::Zero();
            settings._DefaultQueryCacheTtl = TDuration::Zero();
            UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "cluster"), DEFAULT_TEMP_TABLES_TTL);
            UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), TDuration::Zero());

            settings.TempTablesTtl = TDuration::Hours(1);
            settings.QueryCacheTtl = TDuration::Hours(2);
            UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "cluster"), TDuration::Hours(1));
            UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), TDuration::Zero());
            settings.TmpFolder = "//tmp/user";
            UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "cluster"), TDuration::Hours(1));
            UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), TDuration::Zero());

            settings.TmpFolder = "//home/user";
            UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), TDuration::Hours(2));

            settings.TmpFolder.Clear();
            settings.TempTablesTtl = TDuration::Zero();
            settings.QueryCacheTtl = TDuration::Zero();
            UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "cluster"), TDuration::Zero());
            UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), TDuration::Zero());
        }

        Y_UNIT_TEST(ShorterAndZeroTtl) {
            TYtSettings settings;
            settings._DefaultTempTablesTtl = TDuration::Days(2);
            settings._DefaultQueryCacheTtl = TDuration::Days(3);
            settings.TempTablesTtl = TDuration::Hours(1);
            settings.QueryCacheTtl = TDuration::Hours(2);
            UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "cluster"), TDuration::Hours(1));
            UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), TDuration::Hours(2));

            settings.TempTablesTtl = TDuration::Zero();
            settings.QueryCacheTtl = TDuration::Zero();
            UNIT_ASSERT_VALUES_EQUAL(GetTempTablesTtl(settings, "cluster"), TDuration::Days(2));
            UNIT_ASSERT_VALUES_EQUAL(GetQueryCacheTtl(settings, "cluster"), TDuration::Zero());
        }
    } // Y_UNIT_TEST_SUITE(TYtTmpTtl)

} // namespace NYql
