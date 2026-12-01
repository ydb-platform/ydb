#include <ydb/library/backup/restore_path/restore_path.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NBackup {

namespace {

void CheckRewritePath(TStringBuf path, TStringBuf backupRoot, TStringBuf restoreRoot, TStringBuf expected) {
    UNIT_ASSERT_VALUES_EQUAL(RewritePathForRestore(path, backupRoot, restoreRoot), expected);
    UNIT_ASSERT_VALUES_EQUAL(RewritePathForRestore(TPathSplitUnix(path), backupRoot, restoreRoot).Reconstruct(), expected);
}

} // namespace

Y_UNIT_TEST_SUITE(RestorePath) {
    Y_UNIT_TEST(Descendant) {
        CheckRewritePath("/Root/source/folder/table", "/Root/source", "/Root/restored/nested", "/Root/restored/nested/folder/table");
    }

    Y_UNIT_TEST(RootItself) {
        CheckRewritePath("/Root/source", "/Root/source", "/Root/restored", "/Root/restored");
    }

    Y_UNIT_TEST(Sibling) {
        CheckRewritePath("/Root/source/shared", "/Root/source/folder", "/Root/restored/folder", "/Root/restored/shared");
    }

    Y_UNIT_TEST(Ancestor) {
        CheckRewritePath("/Root/source", "/Root/source/folder", "/Root/restored/folder", "/Root/restored");
    }

    Y_UNIT_TEST(ComponentBoundaries) {
        CheckRewritePath("/Root/source2/table", "/Root/source", "/Root/restored/folder", "/Root/restored/source2/table");
    }

    Y_UNIT_TEST(SameRootPreservesOriginalString) {
        UNIT_ASSERT_VALUES_EQUAL(RewritePathForRestore("/Root/source//table", "/Root/source", "/Root/source"), "/Root/source//table");
    }
}

} // namespace NYdb::NBackup
