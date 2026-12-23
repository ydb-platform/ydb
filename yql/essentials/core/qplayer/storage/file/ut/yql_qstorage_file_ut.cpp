#include <yql/essentials/core/qplayer/storage/file/yql_qstorage_file.h>

#include <library/cpp/testing/unittest/registar.h>

#include <yql/essentials/core/qplayer/storage/ut_common/yql_qstorage_ut_common.h>

#include <util/folder/path.h>
#include <util/folder/tempdir.h>
#include <util/system/fstat.h>

using namespace NYql;

IQStoragePtr MakeBufferedFileQStorage() {
    TFileQStorageSettings settings;
    settings.BufferUntilCommit = true;
    return MakeFileQStorage({}, settings);
}

IQStoragePtr MakeUnbufferedFileQStorage() {
    TFileQStorageSettings settings;
    settings.BufferUntilCommit = false;
    return MakeFileQStorage({}, settings);
}

IQStoragePtr MakeUnbufferedFileWithFlushIndexQStorage() {
    TFileQStorageSettings settings;
    settings.BufferUntilCommit = false;
    settings.AlwaysFlushIndex = true;
    return MakeFileQStorage({}, settings);
}

Y_UNIT_TEST_SUITE(TQStorageBufferedFileTests) {
GENERATE_TESTS(MakeBufferedFileQStorage, false)
} // Y_UNIT_TEST_SUITE(TQStorageBufferedFileTests)

Y_UNIT_TEST_SUITE(TQStorageUnbufferedFileTests) {
GENERATE_TESTS(MakeUnbufferedFileQStorage, false)
} // Y_UNIT_TEST_SUITE(TQStorageUnbufferedFileTests)

Y_UNIT_TEST_SUITE(TQStorageUnbufferedFileWithFlushIndexTests) {
GENERATE_TESTS(MakeUnbufferedFileWithFlushIndexQStorage, true)

Y_UNIT_TEST(DuplicateKeysDoNotRewriteIndex) {
    TFsPath("tmp").MkDirs();
    const auto directory = TTempDir::NewTempDir("tmp");
    const auto storage = MakeFileQStorage(directory.Name(), {.BufferUntilCommit = false, .AlwaysFlushIndex = true});
    const auto writer = storage->MakeWriter("duplicates", {});
    const TQItemKey key{.Component = "comp", .Label = "label"};
    writer->Put(key, "").GetValueSync();
    const auto indexPath = directory.Path() / "duplicates.idx";
    const TFileStat originalIndex(indexPath);
    UNIT_ASSERT(!originalIndex.IsNull());
    for (const auto* value : {"", "ignored-value"}) {
        writer->Put(key, value).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(TFileStat(indexPath).INode, originalIndex.INode);
    }

    writer->Put({}, "new-value").GetValueSync();
    const TFileStat updatedIndex(indexPath);
    UNIT_ASSERT(!updatedIndex.IsNull());
    UNIT_ASSERT(updatedIndex.INode != originalIndex.INode);
    writer->Commit().GetValueSync();
}
} // Y_UNIT_TEST_SUITE(TQStorageUnbufferedFileWithFlushIndexTests)
