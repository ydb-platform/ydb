#include <ydb/core/protos/blockstore_config.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/schemeshard/schemeshard_effective_acl.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/local_indexes.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/ydb_coordination.pb.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>
#include <util/string/cast.h>
#include <util/string/printf.h>

#include <locale>


using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

Y_UNIT_TEST_SUITE(TSchemeShardTest) {
    Y_UNIT_TEST(Boot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
    }

    Y_UNIT_TEST(InitRootAgain) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);


        auto result = env.InitRoot(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor(), "MyRoot");
        UNIT_ASSERT_VALUES_EQUAL((ui32)result, (ui32)TEvSchemeShard::TEvInitRootShardResult::StatusAlreadyInitialized);
    }

    Y_UNIT_TEST(InitRootWithOwner) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        TString newOwner = "something@builtin";

        auto result = env.InitRoot(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor(), "MyRoot", {}, newOwner);
        UNIT_ASSERT_VALUES_EQUAL((ui32)result, (ui32)TEvSchemeShard::TEvInitRootShardResult::StatusSuccess);

        auto checkOwner = [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
            const auto& self = record.GetPathDescription().GetSelf();
            UNIT_ASSERT_EQUAL(self.GetOwner(), newOwner);
        };

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {checkOwner});
    }

    Y_UNIT_TEST(MkRmDir) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestMkDir(runtime, ++txId, "/", "DirA", {NKikimrScheme::StatusPathDoesNotExist});
        TestMkDir(runtime, ++txId, "/", "MyRoot", {NKikimrScheme::StatusPathDoesNotExist});
        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        TestMkDir(runtime, ++txId, "/MyRoot", "DirB");
        TestMkDir(runtime, ++txId, "/MyRoot/DirA", "SubDirA");
        TestMkDir(runtime, ++txId, "/MyRoot/DirA/SubDirA", "DirB");

        env.TestWaitNotification(runtime, xrange(txId - 5, txId + 1));
        expectedDomainPaths += 4;

        TestDescribeResult(DescribePath(runtime, "/"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished,
                            NLs::PathsInsideDomain(expectedDomainPaths)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(6)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirB"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/SubDirA"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(5)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/SubDirA/DirB"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3)});

        TestRmDir(runtime, ++txId, "/MyRoot/DirA", "SubDirA", {NKikimrScheme::StatusNameConflict});
        TestRmDir(runtime, ++txId, "/MyRoot/DirA/SubDirA", "DirB");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;

        TestRmDir(runtime, ++txId, "/MyRoot/DirA", "SubDirA");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/SubDirA/DirB"), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/SubDirA"), {NLs::PathNotExist});

        //

        TestMkDir(runtime, ++txId, "/MyRoot/DirA/SubDirA", "DirB", {NKikimrScheme::StatusPathDoesNotExist});

        //

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA", {NKikimrScheme::StatusAlreadyExists});
        TestRmDir(runtime, ++txId, "/MyRoot", "DirA");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished,
                            NLs::PathsInsideDomain(expectedDomainPaths)});

        //

        TestRmDir(runtime, ++txId, "/MyRoot", "DirA");
        TestRmDir(runtime, ++txId, "/MyRoot", "DirB");
        env.TestWaitNotification(runtime, {txId-1, txId});
        expectedDomainPaths -= 2;

        TestRmDir(runtime, ++txId, "/", "MyRoot", {NKikimrScheme::StatusNameConflict});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(1),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(0)});
    }

    Y_UNIT_TEST(PathName) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "NameInEnglish");
        TestMkDir(runtime, ++txId, "/MyRoot", "НазваниеНаРусском", {NKikimrScheme::StatusSchemeError});

        env.TestWaitNotification(runtime, xrange(txId - 1, txId + 1));

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/NameInEnglish"),
                           {NLs::Finished});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/НазваниеНаРусском"),
                           {NLs::PathNotExist});
    }

    class TLocaleGuard {
    public:
        explicit TLocaleGuard(const std::locale& targetLocale)
            : OriginalLocale_(std::locale::global(targetLocale))
        {
        }
        ~TLocaleGuard() {
            std::locale::global(OriginalLocale_);
        }

    private:
        const std::locale OriginalLocale_;
    };

    Y_UNIT_TEST(PathName_SetLocale) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        try {
            TLocaleGuard localeGuard(std::locale("C.UTF-8"));
            TestMkDir(runtime, ++txId, "/MyRoot", "НазваниеНаРусском", {NKikimrScheme::StatusSchemeError});

            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/НазваниеНаРусском"),
                            {NLs::PathNotExist});
        } catch (std::runtime_error) {
            // basic utf-8 locale is absent in the system, abort the test
        }
    }

    using TRuntimeTxFn = std::function<void(TTestBasicRuntime&, ui64)>;

    void DropTwice(const TString& path, TRuntimeTxFn createFn, TRuntimeTxFn dropFn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        createFn(runtime, ++txId);
        env.TestWaitNotification(runtime, txId);

        dropFn(runtime, ++txId);
        dropFn(runtime, ++txId);
        TestModificationResult(runtime, txId - 1);

        auto ev = runtime.GrabEdgeEvent<TEvSchemeShard::TEvModifySchemeTransactionResult>();
        UNIT_ASSERT(ev);

        const auto& record = ev->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrScheme::StatusMultipleModifications);
        UNIT_ASSERT_VALUES_EQUAL(record.GetPathDropTxId(), txId - 1);

        env.TestWaitNotification(runtime, txId - 1);
        TestDescribeResult(DescribePath(runtime, path), {
            NLs::PathNotExist
        });
    }

    Y_UNIT_TEST(RmDirTwice) {
        auto createFn = [](TTestBasicRuntime& runtime, ui64 txId) {
            TestMkDir(runtime, txId, "/MyRoot", "Dir");
        };

        auto dropFn = [](TTestBasicRuntime& runtime, ui64 txId) {
            AsyncRmDir(runtime, txId, "/MyRoot", "Dir");
        };

        DropTwice("/MyRoot/Dir", createFn, dropFn);
    }

    Y_UNIT_TEST(DropTableTwice) {
        auto createFn = [](TTestBasicRuntime& runtime, ui64 txId) {
            TestCreateTable(runtime, txId, "/MyRoot", R"(
                  Name: "Table"
                  Columns { Name: "key"   Type: "Uint64" }
                  Columns { Name: "value" Type: "Utf8" }
                  KeyColumnNames: ["key"]
            )");
        };

        auto dropFn = [](TTestBasicRuntime& runtime, ui64 txId) {
            AsyncDropTable(runtime, txId, "/MyRoot", "Table");
        };

        DropTwice("/MyRoot/Table", createFn, dropFn);
    }

    Y_UNIT_TEST(CacheEffectiveACL) {

        TEffectiveACL firstACL;

        {
            NACLib::TDiffACL diff;
            diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff");
            diff.AddAccess(NACLib::EAccessType::Allow, NACLib::ConnectDatabase, "1@staff", NACLib::InheritNone);
            diff.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "2@staff", NACLib::InheritObject);
            diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "3@staff", NACLib::InheritContainer);
            diff.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "4@staff", NACLib::InheritOnly);
            diff.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "5@staff", NACLib::InheritObject | NACLib::InheritOnly);
            diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "6@staff", NACLib::InheritContainer | NACLib::InheritOnly);
            diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer | NACLib::InheritOnly);

            NACLib::TACL input;
            input.ApplyDiff(diff);

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "2@staff", NACLib::InheritObject);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "4@staff", NACLib::InheritOnly);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "5@staff", NACLib::InheritObject | NACLib::InheritOnly);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff");
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::ConnectDatabase, "1@staff", NACLib::InheritNone);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "3@staff", NACLib::InheritContainer);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "6@staff", NACLib::InheritContainer | NACLib::InheritOnly);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer | NACLib::InheritOnly);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << input.DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), input.DebugString());
            }

            Y_ASSERT(!firstACL);
            firstACL.Init(input.SerializeAsString());
            Y_ASSERT(firstACL);
        }

        {
            // InheritOnly is not filtered from self effective.
            // Record with InheritOnly doesn't counted at CheckAccess
            // InheritOnly flag is eliminated on inheriting
            NACLib::TACL canonic;
            canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "2@staff", NACLib::InheritObject);
            canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "4@staff", NACLib::InheritOnly);
            canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "5@staff", NACLib::InheritObject | NACLib::InheritOnly);

            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff");
            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::ConnectDatabase, "1@staff", NACLib::InheritNone);
            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "3@staff", NACLib::InheritContainer);
            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "6@staff", NACLib::InheritContainer | NACLib::InheritOnly);
            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer | NACLib::InheritOnly);


            Cerr << "canonic: " << canonic.DebugString() << Endl;
            Cerr << "result: " << NACLib::TACL(firstACL.GetForSelf()).DebugString() << Endl;
            UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(firstACL.GetForSelf()).DebugString());
        }

        {
            NACLib::TACL canonic;
            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "3@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "6@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

            Cerr << "canonic: " << canonic.DebugString() << Endl;
            Cerr << "result: " << NACLib::TACL(firstACL.GetForChildren(/*isContainer=*/ true)).DebugString() << Endl;
            UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(firstACL.GetForChildren(/*isContainer=*/ true)).DebugString());
        }

        {
            NACLib::TACL canonic;
            canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "2@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);
            canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "5@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);

            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
            canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

            Cerr << "canonic: " << canonic.DebugString() << Endl;
            Cerr << "result: " << NACLib::TACL(firstACL.GetForChildren(/*isContainer=*/ false)).DebugString() << Endl;
            UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(firstACL.GetForChildren(/*isContainer=*/ false)).DebugString());
        }

        {
            TEffectiveACL secondACL;

            {
                NACLib::TDiffACL diff;
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "00@staff");
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::ConnectDatabase, "11@staff", NACLib::InheritNone);
                diff.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "22@staff", NACLib::InheritObject);
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "33@staff", NACLib::InheritContainer);
                diff.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "44@staff", NACLib::InheritOnly);
                diff.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "55@staff", NACLib::InheritObject | NACLib::InheritOnly);
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "66@staff", NACLib::InheritContainer | NACLib::InheritOnly);
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "77@staff", NACLib::InheritObject | NACLib::InheritContainer | NACLib::InheritOnly);

                NACLib::TACL input;
                input.ApplyDiff(diff);

                Y_ASSERT(!secondACL);
                secondACL.Update(firstACL, input.SerializeAsString(), /*isContainer=*/ true);
                Y_ASSERT(secondACL);
            }

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "22@staff", NACLib::InheritObject);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "44@staff", NACLib::InheritOnly);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "55@staff", NACLib::InheritObject | NACLib::InheritOnly);


                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "3@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "6@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "00@staff");
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::ConnectDatabase, "11@staff", NACLib::InheritNone);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "33@staff", NACLib::InheritContainer);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "66@staff", NACLib::InheritContainer | NACLib::InheritOnly);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "77@staff", NACLib::InheritObject | NACLib::InheritContainer | NACLib::InheritOnly);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForSelf()).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForSelf()).DebugString());
            }

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "3@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "6@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "00@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "33@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "66@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "77@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ true)).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ true)).DebugString());
            }

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "22@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "55@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "00@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "77@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ false)).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ false)).DebugString());
            }
        }

        {
            TEffectiveACL secondACL;

            {
                NACLib::TDiffACL diff;
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "00@staff");
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::ConnectDatabase, "11@staff", NACLib::InheritNone);
                diff.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "22@staff", NACLib::InheritObject);
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "33@staff", NACLib::InheritContainer);
                diff.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "44@staff", NACLib::InheritOnly);
                diff.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "55@staff", NACLib::InheritObject | NACLib::InheritOnly);
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "66@staff", NACLib::InheritContainer | NACLib::InheritOnly);
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "77@staff", NACLib::InheritObject | NACLib::InheritContainer | NACLib::InheritOnly);

                NACLib::TACL input;
                input.ApplyDiff(diff);

                Y_ASSERT(!secondACL);
                secondACL.Update(firstACL, input.SerializeAsString(),  /*isContainer=*/ false);
                Y_ASSERT(secondACL);
            }

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "2@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "5@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "22@staff", NACLib::InheritObject);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "44@staff", NACLib::InheritOnly);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "55@staff", NACLib::InheritObject | NACLib::InheritOnly);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "00@staff");
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::ConnectDatabase, "11@staff", NACLib::InheritNone);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "33@staff", NACLib::InheritContainer);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "66@staff", NACLib::InheritContainer | NACLib::InheritOnly);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "77@staff", NACLib::InheritObject | NACLib::InheritContainer | NACLib::InheritOnly);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForSelf()).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForSelf()).DebugString());
            }

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "00@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "33@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "66@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "77@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ true)).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ true)).DebugString());
            }

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "2@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "5@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "22@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "55@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "00@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "77@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ false)).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ false)).DebugString());
            }
        }

        {
            TEffectiveACL secondACL;

            NACLib::TACL input; // empty

            Y_ASSERT(!secondACL);
            secondACL.Update(firstACL, input.SerializeAsString(),  /*isContainer=*/ true);
            Y_ASSERT(secondACL);

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "3@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "6@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForSelf()).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForSelf()).DebugString());
            }

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "3@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "6@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ true)).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ true)).DebugString());
            }

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "2@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "5@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ false)).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ false)).DebugString());
            }
        }

        {
            TEffectiveACL secondACL;

            NACLib::TACL input; // empty

            Y_ASSERT(!secondACL);
            secondACL.Update(firstACL, input.SerializeAsString(),  /*isContainer=*/ false);
            Y_ASSERT(secondACL);

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "2@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "5@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForSelf()).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForSelf()).DebugString());            }

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "3@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "6@staff", NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ true)).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ true)).DebugString());
            }

            {
                NACLib::TACL canonic;
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericUse, "2@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Deny, NACLib::GenericRead, "5@staff", NACLib::InheritObject); canonic.MutableACE()->rbegin()->SetInherited(true);

                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "0@staff"); canonic.MutableACE()->rbegin()->SetInherited(true);
                canonic.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "7@staff", NACLib::InheritObject | NACLib::InheritContainer); canonic.MutableACE()->rbegin()->SetInherited(true);

                Cerr << "canonic: " << canonic.DebugString() << Endl;
                Cerr << "result: " << NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ false)).DebugString() << Endl;
                UNIT_ASSERT_NO_DIFF(canonic.DebugString(), NACLib::TACL(secondACL.GetForChildren(/*isContainer=*/ false)).DebugString());
            }
        }

        // Verify the ConnectDatabase right handling in TEffectiveACL::Update
        {
            auto aclHasRight = [](const TString& serialized, NACLib::EAccessRights right) {
                NACLib::TACL acl(serialized);
                for (const auto& ace : acl.GetACE()) {
                    if (ace.GetAccessRight() == (ui32)right) {
                        return true;
                    }
                }
                return false;
            };
            auto aclHasConnect = [&](const TString& serialized) {
                return aclHasRight(serialized, NACLib::ConnectDatabase);
            };
            auto aclHasRead = [&](const TString& serialized) {
                return aclHasRight(serialized, NACLib::GenericRead);
            };

            TEffectiveACL parentACL;
            {
                NACLib::TDiffACL diff;
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::ConnectDatabase, "user1@staff",
                    NACLib::DefaultInheritanceType);

                NACLib::TACL input;
                input.ApplyDiff(diff);

                parentACL.Init(input.SerializeAsString());
            }

            UNIT_ASSERT(aclHasConnect(parentACL.GetForSelf()));
            UNIT_ASSERT(aclHasConnect(parentACL.GetForChildren(/*isContainer*/ true)));
            UNIT_ASSERT(aclHasConnect(parentACL.GetForChildren(/*isContainer*/ false)));

            const TString ownACL = [] {
                NACLib::TDiffACL diff;
                diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, "user1@staff",
                    NACLib::DefaultInheritanceType);

                NACLib::TACL input;
                input.ApplyDiff(diff);
                return input.SerializeAsString();
            }();
            const TString emptyOwnACL;

            for (bool isContainer : {true, false}) {
                // Case 1: tenant root, empty self acl (InheritFrom branch).
                // connect right stays in ForSelf but is stripped from children.
                {
                    TEffectiveACL tenantRootACL;
                    tenantRootACL.Update(parentACL, emptyOwnACL, isContainer, /*isTenantRoot*/ true);

                    UNIT_ASSERT_C(aclHasConnect(tenantRootACL.GetForSelf()),
                        "connect right must be present in tenant root ForSelf, isContainer=" << isContainer);
                    UNIT_ASSERT_C(!aclHasConnect(tenantRootACL.GetForChildren(/*isContainer*/ true)),
                        "connect right must be stripped from tenant root ForContainers, isContainer=" << isContainer);
                    UNIT_ASSERT_C(!aclHasConnect(tenantRootACL.GetForChildren(/*isContainer*/ false)),
                        "connect right must be stripped from tenant root ForObjects, isContainer=" << isContainer);
                }

                // Case 2: tenant root, non-empty self acl (MergeWithParent branch).
                // connect right stays in ForSelf and is stripped from children, but the tenant's own
                // ordinary read right keeps propagating to children.
                {
                    TEffectiveACL tenantRootACL;
                    tenantRootACL.Update(parentACL, ownACL, isContainer, /*isTenantRoot*/ true);

                    UNIT_ASSERT_C(aclHasConnect(tenantRootACL.GetForSelf()),
                        "connect right must be present in tenant root ForSelf, isContainer=" << isContainer);
                    UNIT_ASSERT_C(!aclHasConnect(tenantRootACL.GetForChildren(/*isContainer*/ true)),
                        "connect right must be stripped from tenant root ForContainers, isContainer=" << isContainer);
                    UNIT_ASSERT_C(!aclHasConnect(tenantRootACL.GetForChildren(/*isContainer*/ false)),
                        "connect right must be stripped from tenant root ForObjects, isContainer=" << isContainer);
                    UNIT_ASSERT_C(aclHasRead(tenantRootACL.GetForChildren(/*isContainer*/ true)),
                        "read right must survive in ForContainers, isContainer=" << isContainer);
                    UNIT_ASSERT_C(aclHasRead(tenantRootACL.GetForChildren(/*isContainer*/ false)),
                        "read right must survive in ForObjects, isContainer=" << isContainer);
                }

                // Case 3: in-domain path (not tenant root), empty self acl (InheritFrom branch).
                // connect right keeps propagating down to children.
                {
                    TEffectiveACL childACL;
                    childACL.Update(parentACL, emptyOwnACL, isContainer, /*isTenantRoot*/ false);

                    UNIT_ASSERT_C(aclHasConnect(childACL.GetForSelf()),
                        "connect right must be present in ForSelf, isContainer=" << isContainer);
                    UNIT_ASSERT_C(aclHasConnect(childACL.GetForChildren(/*isContainer*/ true)),
                        "connect right must keep propagating to containers, isContainer=" << isContainer);
                    UNIT_ASSERT_C(aclHasConnect(childACL.GetForChildren(/*isContainer*/ false)),
                        "connect right must keep propagating to objects, isContainer=" << isContainer);
                }

                // Case 4: in-domain path (not tenant root), non-empty self acl (MergeWithParent branch).
                // connect right keeps propagating down and the own ordinary read right propagates too.
                {
                    TEffectiveACL childACL;
                    childACL.Update(parentACL, ownACL, isContainer, /*isTenantRoot*/ false);

                    UNIT_ASSERT_C(aclHasConnect(childACL.GetForSelf()),
                        "connect right must be present in ForSelf, isContainer=" << isContainer);
                    UNIT_ASSERT_C(aclHasConnect(childACL.GetForChildren(/*isContainer*/ true)),
                        "connect right must keep propagating to containers, isContainer=" << isContainer);
                    UNIT_ASSERT_C(aclHasConnect(childACL.GetForChildren(/*isContainer*/ false)),
                        "connect right must keep propagating to objects, isContainer=" << isContainer);
                    UNIT_ASSERT_C(aclHasRead(childACL.GetForChildren(/*isContainer*/ true)),
                        "ordinary read right must survive in ForContainers, isContainer=" << isContainer);
                    UNIT_ASSERT_C(aclHasRead(childACL.GetForChildren(/*isContainer*/ false)),
                        "ordinary read right must survive in ForObjects, isContainer=" << isContainer);
                }
            }
        }

    }

    Y_UNIT_TEST(ModifyACL) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(1),
                            NLs::PathVersionEqual(6)});

        {
            AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");
            expectedDomainPaths += 1;

            NACLib::TDiffACL diffACL;
            diffACL.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "user0@builtin");

            AsyncModifyACL(runtime, ++txId, "/MyRoot", "DirA", diffACL.SerializeAsString(), "svc@staff");

            TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusSuccess);

            env.TestWaitNotification(runtime, {txId, txId-1});
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(5),
                            NLs::HasEffectiveRight("+U:user0@builtin")});

        {
            NACLib::TDiffACL diffACL;
            diffACL.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, "user1@builtin", NACLib::InheritNone);

            TestModifyACL(runtime, ++txId, "/", "MyRoot", diffACL.SerializeAsString(), "");
            env.TestWaitNotification(runtime, txId);
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::HasEffectiveRight("+U:user1@builtin:-")});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(6),
                            NLs::HasEffectiveRight("+U:user0@builtin"),
                            NLs::HasNoEffectiveRight("+U:user1@builtin:-")});

        {
            TestMkDir(runtime, ++txId, "/MyRoot/DirA", "DirB");
            env.TestWaitNotification(runtime, txId);
            expectedDomainPaths += 1;
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/DirB"),
                           {NLs::PathVersionEqual(5),
                            NLs::HasEffectiveRight("+U:user0@builtin"),
                            NLs::HasNoEffectiveRight("+U:user1@builtin:-")});

    }

    Y_UNIT_TEST(NameFormat) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table\""
                            "Columns { Name: \"RowId!\"      Type: \"Yson\"}"
                            "KeyColumnNames: [\"RowId\"]",
                        {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table\""
                            "Columns { Name: \"RowId?\"      Type: \"Yson\"}"
                            "KeyColumnNames: [\"RowId\"]",
                        {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table\""
                            "Columns { Name: \"RowId@\"      Type: \"Yson\"}"
                            "KeyColumnNames: [\"RowId\"]",
                        {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table\""
                            "Columns { Name: \"RowId:\"      Type: \"Yson\"}"
                            "KeyColumnNames: [\"RowId\"]",
                        {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table\""
                            "Columns { Name: \"RowId:\"      Type: \"Yson\"}"
                            "KeyColumnNames: [\"RowId\"]",
                        {NKikimrScheme::StatusSchemeError});

        AsyncMkDir(runtime, ++txId, "/MyRoot", "Dir0!");
        AsyncMkDir(runtime, ++txId, "/MyRoot", "Dir0?");
        AsyncMkDir(runtime, ++txId, "/MyRoot", "Dir0@");
        AsyncMkDir(runtime, ++txId, "/MyRoot", "Dir0:");

        TestModificationResult(runtime, txId-3, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);

        env.TestWaitNotification(runtime, {txId, txId-1, txId-2, txId-3});
        expectedDomainPaths += 4;

        TSchemeLimits lowLimits;
        lowLimits.ExtraPathSymbolsAllowed = "_.-";
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        TestMkDir(runtime, ++txId, "/MyRoot", "Dir1!", {NKikimrScheme::StatusSchemeError});
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir1?", {NKikimrScheme::StatusSchemeError});
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir1@", {NKikimrScheme::StatusSchemeError});
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir1:", {NKikimrScheme::StatusSchemeError});

        lowLimits.ExtraPathSymbolsAllowed = "!?@:";
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        AsyncMkDir(runtime, ++txId, "/MyRoot", "Dir1!");
        AsyncMkDir(runtime, ++txId, "/MyRoot", "Dir1@");

        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);

        env.TestWaitNotification(runtime, {txId, txId-1});
        expectedDomainPaths += 2;

        lowLimits.ExtraPathSymbolsAllowed = "!";
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir1!"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir1@"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3)});

        AsyncMkDir(runtime, ++txId, "/MyRoot/Dir1!", "Ok");
        AsyncMkDir(runtime, ++txId, "/MyRoot/Dir1@", "Ok");

        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);

        env.TestWaitNotification(runtime, {txId, txId-1});
        expectedDomainPaths += 2;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ChildrenCount(7)});
    }

    Y_UNIT_TEST(CreateTable) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA", R"(
            Name: "Table1"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");

        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table2\""
                            "Columns { Name: \"key1\"       Type: \"Uint32\"}"
                            "Columns { Name: \"key2\"       Type: \"Utf8\"}"
                            "Columns { Name: \"RowId\"      Type: \"Uint64\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "Columns { Name: \"YaValue\"    Type: \"Yson\"}"
                            "Columns { Name: \"MoreValue\"  Type: \"Json\"}"
                            "KeyColumnNames: [\"RowId\", \"key1\", \"key2\"]"
                        );
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"x/y\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]"
                        );
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table3\""
                            "Columns { Name: \"RowId\"      Type: \"Yson\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"RowId\"]");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table3\""
                            "Columns { Name: \"RowId\"      Type: \"Json\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"RowId\"]");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table3\""
                            "Columns { Name: \"RowId\"      Type: \"Json\"}"
                            "Columns { Name: \"key1\"       Type: \"Uint32\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"RowId\", \"key1\"]");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA/Table1",
                        "Name: \"x/y\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Name with spaces\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"TableN\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "Columns { Name: \"column with spaces\" Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"TableN\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "Columns { Name: \"кокошник\"  Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"*.#\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "Columns { Name: \"!a~\" Type: \"Uint32\"}"
                            "Columns { Name: \"(a+b)*c=5\" Type: \"Uint32\"}"
                            "Columns { Name: \"1-x/y+q^6\" Type: \"Uint32\"}"
                            "Columns { Name: \"!@#$%^&*()_-+=~:;,./?{}|\" Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]");
        AsyncCreateTable(runtime, ++txId, "/NotMyRoot/DirA",
                        "Name: \"Table3\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table3\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\", \"key\"]");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table3\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}");

        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table3\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]"
                            "PartitionConfig {ChannelProfileId: 42}");

        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table3\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]"
                            "PartitionConfig {ChannelProfileId: 1}");

        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table4\""
                            "Columns { Name: \"key\"       Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]"
                            "PartitionConfig {ChannelProfileId: 0}");

        TestModificationResult(runtime, txId-18, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-17, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-16, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-15, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-14, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-13, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-12, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-11, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-10, NKikimrScheme::StatusPathIsNotDirectory);
        TestModificationResult(runtime, txId-9, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-8, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-7, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-6, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-5, NKikimrScheme::StatusPathDoesNotExist);
        TestModificationResult(runtime, txId-4, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-3, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusInvalidParameter);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);

        env.TestWaitNotification(runtime, xrange(txId - 18, txId + 1));

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(2)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(14),
                            NLs::ChildrenCount(5)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/Table1"),
                           {NLs::PathExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/Table2"),
                           {NLs::PathExist});
    }

    Y_UNIT_TEST(CreateTableWithDate) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "DateInColumns"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Date" }
            KeyColumnNames: ["key"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint64 : 200 } }
              }
            }
        )");

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "DateInKeys"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Date" }
            KeyColumnNames: ["key", "value"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint64 : 200 } }
                Tuple { Optional { Uint32 : 678 } }
              }
            }
        )");

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TzDateInKeys"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "TzDate" }
            KeyColumnNames: ["key", "value"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint64 : 200 } }
                Tuple { Optional { Uint32 : 678 } }
              }
            }
        )", {NKikimrScheme::StatusSchemeError}); // Type 'TzDate' specified for column 'value' is not supported by storage

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TzDateInColumns"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "TzDate" }
            KeyColumnNames: ["key"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint64 : 200 } }
              }
            }
        )", {NKikimrScheme::StatusSchemeError}); // Type 'TzDate' specified for column 'value' is not supported by storage

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "DatetimeInKeys"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Datetime" }
            KeyColumnNames: ["key", "value"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint64 : 200 } }
                Tuple { Optional { Uint32 : 678 } }
              }
            }
        )");

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TzDatetimeInKeys"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "TzDatetime" }
            KeyColumnNames: ["key", "value"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint64 : 200 } }
                Tuple { Optional { Uint32 : 678 } }
              }
            }
        )", {NKikimrScheme::StatusSchemeError});

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TimestampInKeys"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Timestamp" }
            KeyColumnNames: ["key", "value"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint64 : 200 } }
                Tuple { Optional { Uint64 : 18446744073709551606 } }
              }
            }
        )");

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TzTimestampInKeys"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "TzTimestamp" }
            KeyColumnNames: ["key", "value"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint64 : 200 } }
                Tuple { Optional { Uint64 : 678 } }
              }
            }
        )", {NKikimrScheme::StatusSchemeError});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "TzTimestampInIndex"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "TzTimestamp" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "TimestampInIndex"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Timestamp" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
        )");

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "IntervalInKeys"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Interval" }
            KeyColumnNames: ["key", "value"]
            SplitBoundary {
              KeyPrefix {
                Tuple { Optional { Uint64 : 200 } }
                Tuple { Optional { Int64 : -9223372036854775807 } }
              }
            }
        )");

        env.TestWaitNotification(runtime, {100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111});

        TestDescribeResult(DescribePath(runtime, "/MyRoot", true, true),
                           {NLs::PathExist,
                            NLs::Finished,
                            NLs::ShardsInsideDomain(12)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DateInColumns", true, true),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DateInKeys", true, true),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TzDateInKeys", true, true),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TzDateInColumns", true, true),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DatetimeInKeys", true, true),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TzDatetimeInKeys", true, true),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TimestampInKeys", true, true),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                                UNIT_ASSERT_EQUAL(record.GetPathDescription()
                                                      .GetTable()
                                                      .GetSplitBoundary(0)
                                                      .GetKeyPrefix()
                                                      .GetTuple(1)
                                                      .GetOptional()
                                                      .GetUint64()
                                                      , ui64(18446744073709551606ul));
                            }});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TzTimestampInIndex", true, true),
                           {NLs::PathNotExist});


        TestDescribeResult(DescribePath(runtime, "/MyRoot/TimestampInIndex", true, true),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::IndexesCount(1)
                            });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TzTimestampInKeys", true, true),
                           {NLs::PathNotExist});


        TestDescribeResult(DescribePath(runtime, "/MyRoot/IntervalInKeys", true, true),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                                UNIT_ASSERT_EQUAL(record.GetPathDescription()
                                                      .GetTable()
                                                      .GetSplitBoundary(0)
                                                      .GetKeyPrefix()
                                                      .GetTuple(1)
                                                      .GetOptional()
                                                      .GetInt64()
                                                      , i64(-9223372036854775807l));
                            }});
    }

    Y_UNIT_TEST(ConsistentCopyTable) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 initialDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");

        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "src1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        AsyncCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "src2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "String" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValues"
              KeyColumnNames: ["value0", "value1"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0CoveringValue1"
              KeyColumnNames: ["value0"]
              DataColumnNames: ["value1"]
            }
            IndexDescription {
              Name: "UserDefinedVectorIndexByValue0CoveringValue1"
              Type: EIndexTypeGlobalVectorKmeansTree
              KeyColumnNames: ["value0"]
              DataColumnNames: ["value1"]
              VectorIndexKmeansTreeDescription {
                Settings {
                  settings {
                    metric: DISTANCE_COSINE
                    vector_type: VECTOR_TYPE_INT8
                    vector_dimension: 2
                  }
                  clusters: 3
                  levels: 5
                }
              }
            }
        )");

        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);

        env.TestWaitNotification(runtime, {txId, txId-1 , txId-2});

        static constexpr ui64 PathsInsideWithoutIndexes = 2;
        static constexpr ui64 PathsInside = PathsInsideWithoutIndexes + 2 + 2 + 2 + 3;
        static constexpr ui64 ShardsInsideWithoutIndexes = 2;
        static constexpr ui64 ShardsInside = ShardsInsideWithoutIndexes + 1 + 1 + 1 + 2;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(8),
                            NLs::Finished,
                            NLs::PathExist,
                            NLs::PathsInsideDomain(initialDomainPaths + 1 + 1 * PathsInside),
                            NLs::ShardsInsideDomain(1 * ShardsInside),
                            NLs::ChildrenCount(2)
                           });

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/dst1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirA/dst2"
                      })");
        env.TestWaitNotification(runtime, txId);

        auto dst1Version = TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/dst1"),
                                              {NLs::PathVersionEqual(3),
                                               NLs::PathExist,
                                               NLs::Finished});

        auto dst2Version = TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/dst2"),
                                              {NLs::PathVersionEqual(3),
                                               NLs::PathExist,
                                               NLs::Finished});

        auto dirAVersion = TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                                              {NLs::PathVersionEqual(13),
                                               NLs::PathExist,
                                               NLs::Finished,
                                               NLs::PathExist,
                                               NLs::PathsInsideDomain(initialDomainPaths + 1 + 2 * PathsInside),
                                               NLs::ShardsInsideDomain(2 * ShardsInside)});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/dst1"
                         DstPath: "/MyRoot/DirA/seconddst1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/dst2"
                        DstPath: "/MyRoot/DirA/seconddst2"
                      }
         )", {NKikimrScheme::StatusAccepted}, {dst1Version, dst2Version, dirAVersion});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(18),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::PathsInsideDomain(initialDomainPaths + 1 + 3 * PathsInside),
                            NLs::ShardsInsideDomain(3 * ShardsInside),
                            NLs::ChildrenCount(6)
                           });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/src1"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::CreatedAt(txId-3)
                           });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/src2"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::CreatedAt(txId-2)
                           });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/dst1"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::CreatedAt(txId-1)
                           });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/dst2"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::CreatedAt(txId-1)
                           });

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/dst2/UserDefinedIndexByValue0CoveringValue1"),
                           {NLs::Finished,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexDataColumns({"value1"})});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/dst2/UserDefinedVectorIndexByValue0CoveringValue1"),
                           {NLs::Finished,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexDataColumns({"value1"})});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/dst2/UserDefinedIndexByValue0CoveringValue1/indexImplTable"),
                           {NLs::Finished});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/seconddst1"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::IndexesCount(0),
                            NLs::CreatedAt(txId)
                           });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/seconddst2"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::IndexesCount(4),
                            NLs::CreatedAt(txId)
                           });

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/seconddst1"
                         DstPath: "/MyRoot/DirA/thirddst1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/seconddst2"
                        DstPath: "/MyRoot/DirA/thirddst2"
                        OmitIndexes: true
                      }
         )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(22),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::PathsInsideDomain(initialDomainPaths + 1 + 3 * PathsInside + PathsInsideWithoutIndexes),
                            NLs::ShardsInsideDomain(3 * ShardsInside + ShardsInsideWithoutIndexes),
                            NLs::ChildrenCount(8)
                           });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/thirddst2"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::IndexesCount(0), //Omit Indexes
                            NLs::CreatedAt(txId)
                           });
    }

    Y_UNIT_TEST(ConsistentCopyTableAwait) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");

        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "src1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "src2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId, txId-1, txId-2});
        expectedDomainPaths += 3;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(7),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ChildrenCount(2),
                            NLs::ShardsInsideDomain(2)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/src1"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/src2"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished});

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirB");
        AsyncConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirB/await1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirB/await2"
                      }
                )");
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-1, txId});
        expectedDomainPaths += 2;

        AsyncConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirB/await1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirB/await2"
                      }
                )");
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(7),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::ChildrenCount(2),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(4)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirB"),
                           {NLs::PathVersionEqual(7),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::ChildrenCount(2)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirB/await1"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::CreatedAt(txId)
                           });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirB/await2"),
                           {NLs::PathVersionEqual(3),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::CreatedAt(txId)
                           });
    }

    Y_UNIT_TEST(ConsistentCopyTableRejects) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "src1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "src2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "src3"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        TestModificationResult(runtime, txId-3, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId-3, txId-2, txId-1, txId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(9),
                            NLs::PathExist,
                            NLs::ChildrenCount(3)
                           });

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/dst1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src1"
                        DstPath: "/MyRoot/DirA/dst2"
                      }
         )", {NKikimrScheme::StatusInvalidParameter});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
         )", {NKikimrScheme::StatusInvalidParameter});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/src1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirA/dst2"
                      }
         )", {NKikimrScheme::StatusSchemeError});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA"
                         DstPath: "/MyRoot/DirA/dst1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirA/dst2"
                      }
         )", {NKikimrScheme::StatusNameConflict});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/dst1"
                       }
                      CopyTableDescriptions {
                        SrcPath: ""
                        DstPath: "/MyRoot/DirA/dst2"
                      }
         )", {NKikimrScheme::StatusPathDoesNotExist});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/dst1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/notExist"
                        DstPath: "/MyRoot/DirA/dst2"
                      }
         )", {NKikimrScheme::StatusPathDoesNotExist});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/src2"
                       }
         )", {NKikimrScheme::StatusSchemeError});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/dst1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/notExist/dst2"
                      }
         )", {NKikimrScheme::StatusPathDoesNotExist});

        {
            TSchemeLimits lowLimits;
            lowLimits.ExtraPathSymbolsAllowed = "-_.";
            SetSchemeshardSchemaLimits(runtime, lowLimits);

            TestConsistentCopyTables(runtime, ++txId, "/", R"(
                           CopyTableDescriptions {
                             SrcPath: "/MyRoot/DirA/src1"
                             DstPath: "/MyRoot/DirA/dst1{not*allowed$symbols!"
                           }
                          CopyTableDescriptions {
                            SrcPath: "/MyRoot/DirA/src2"
                            DstPath: "/MyRoot/DirA/dst2"
                          }
             )", {NKikimrScheme::StatusSchemeError});
        }

        auto dirAVersion = TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                                              {NLs::PathVersionEqual(9),
                                               NLs::PathExist,
                                               NLs::Finished});

        AsyncConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/dst1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirA/dst2"
                      }
         )");
        ui64 copyingTx = txId;
        //Still in fly checks

        //retry, must never happen with the same txId, but check that behavior just in case
        AsyncConsistentCopyTables(runtime, copyingTx, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/dst1"
                       }
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src2"
                         DstPath: "/MyRoot/DirA/dst2"
                       }
         )");

        //retry with different body, just in case
        AsyncConsistentCopyTables(runtime, copyingTx, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src2"
                         DstPath: "/MyRoot/DirA/dst1"
                       }
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/dst2"
                       })");

        //simultaneous
        AsyncConsistentCopyTables(runtime, ++txId, "/", R"(
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src1"
                        DstPath: "/MyRoot/DirA/dst1"
                      }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirA/dst2"
                      })");

        AsyncConsistentCopyTables(runtime, ++txId, "/", R"(
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src3"
                        DstPath: "/MyRoot/DirA/dst1"
                      })");

        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);

        env.TestWaitNotification(runtime, copyingTx);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(13),
                            NLs::PathExist,
                            NLs::Finished,
                            NLs::ChildrenCount(5)});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/x1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirA/x2"
                      }
         )", {NKikimrScheme::StatusPreconditionFailed}, {dirAVersion});

        TestCreateTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "WithEnabledExternalBlobs"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
              PartitionConfig {
                ColumnFamilies {
                  Id: 0
                  ColumnCodec: ColumnCodecLZ4
                  ColumnCache: ColumnCacheEver
                  ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                  StorageConfig {
                    SysLog {
                      PreferredPoolKind: "hdd-1"
                    }
                    Log {
                      PreferredPoolKind: "hdd-1"
                    }
                    Data {
                      PreferredPoolKind: "hdd-1"
                    }
                    External {
                      PreferredPoolKind: "hdd-2"
                    }
                    ExternalThreshold: 5604288
                  }
                }
              })");
        env.TestWaitNotification(runtime, txId);

        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "NotOk", "/MyRoot/DirA/WithEnabledExternalBlobs",
                      NKikimrScheme::StatusPreconditionFailed);
        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/IsOk"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/WithEnabledExternalBlobs"
                        DstPath: "/MyRoot/DirA/NotOk"
                      }
         )", {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, {txId-1, txId});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "IndexedTableWithEnabledExternalBlobs"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
              PartitionConfig {
                ColumnFamilies {
                  Id: 0
                  ColumnCodec: ColumnCodecLZ4
                  ColumnCache: ColumnCacheEver
                  ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                  StorageConfig {
                    SysLog {
                      PreferredPoolKind: "hdd-1"
                    }
                    Log {
                      PreferredPoolKind: "hdd-1"
                    }
                    Data {
                      PreferredPoolKind: "hdd-1"
                    }
                    External {
                      PreferredPoolKind: "hdd-2"
                    }
                    ExternalThreshold: 5604288
                  }
                }
              }
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "NotOk", "/MyRoot/DirA/IndexedTableWithEnabledExternalBlobs",
                      NKikimrScheme::StatusPreconditionFailed);
        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/IsOk"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/IndexedTableWithEnabledExternalBlobs"
                        DstPath: "/MyRoot/DirA/NotOk"
                      }
         )", {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, {txId-1, txId});

        TestAlterTable(runtime, ++txId, "/MyRoot/DirA", R"(
                            Name: "IndexedTableWithEnabledExternalBlobs"
                            PartitionConfig {
                             ColumnFamilies {
                               Id: 0
                               ColumnCodec: ColumnCodecLZ4
                               ColumnCache: ColumnCacheEver
                               ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                               StorageConfig {
                                 ExternalThreshold: 0
                               }
                             }
                            })");
        env.TestWaitNotification(runtime, txId);

        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "NotOk", "/MyRoot/DirA/IndexedTableWithEnabledExternalBlobs",
                      NKikimrScheme::StatusPreconditionFailed);

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/IsOk"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/IndexedTableWithEnabledExternalBlobs"
                        DstPath: "/MyRoot/DirA/NotOk"
                      }
         )", {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, {txId-1, txId});
    }

    Y_UNIT_TEST(ConsistentCopyTableToDeletedPath) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");

        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "src1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "src2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId, txId-1, txId-2});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(7),
                            NLs::PathExist,
                            NLs::ChildrenCount(2)
                           });

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/DirA/src1"
                         DstPath: "/MyRoot/DirA/dst1"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirA/dst2"
                      }
         )");
        env.TestWaitNotification(runtime, txId);

        AsyncDropTable(runtime, ++txId, "/MyRoot/DirA", "dst1");
        AsyncDropTable(runtime, ++txId, "/MyRoot/DirA", "dst2");
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId, txId-1});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src1"
                        DstPath: "/MyRoot/DirA/dst1"
                      }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirA/dst2"
                      }
         )");
        env.TestWaitNotification(runtime, txId);

        //simultaneously
        AsyncDropTable(runtime, ++txId, "/MyRoot/DirA", "dst1");
        AsyncDropTable(runtime, ++txId, "/MyRoot/DirA", "dst2");
        AsyncConsistentCopyTables(runtime, ++txId, "/", R"(
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src1"
                        DstPath: "/MyRoot/DirA/dst1"
                      }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/DirA/src2"
                        DstPath: "/MyRoot/DirA/dst2"
                      }
         )");
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId, txId-1, txId-2});
    }

    Y_UNIT_TEST(CreateIndexedTable) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");
        AsyncCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue1"
              KeyColumnNames: ["value1"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValues"
              KeyColumnNames: ["value0", "value1"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0CoveringValue1"
              KeyColumnNames: ["value0"]
              DataColumnNames: ["value1"]
            }
        )");
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/Table1"),
                           {NLs::NotFinished,
                            NLs::PathVersionEqual(1),
                            NLs::IndexesCount(0)});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/Table1/UserDefinedIndexByValue1"),
                           {NLs::NotFinished});
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId, txId-1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(6),
                            NLs::ChildrenCount(1)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/Table1"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3),
                            NLs::IndexesCount(4)});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/Table1/UserDefinedIndexByValue0"),
                           {NLs::Finished,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value0"})});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/Table1/UserDefinedIndexByValue0/indexImplTable"),
                           {NLs::Finished});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/Table1/UserDefinedIndexByValue1"),
                           {NLs::Finished,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value1"})});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/Table1/UserDefinedIndexByValue1/indexImplTable", true, true),
                           {NLs::Finished,
                            NLs::NoMaxPartitionsCount,
                            NLs::SizeToSplitEqual(2<<30)}); // 2G
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/Table1/UserDefinedIndexByValues"),
                           {NLs::Finished,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value0", "value1"})});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/Table1/UserDefinedIndexByValues/indexImplTable"),
                           {NLs::Finished});


        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/Table1/UserDefinedIndexByValue0CoveringValue1"),
                           {NLs::Finished,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexDataColumns({"value1"})});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/Table1/UserDefinedIndexByValue0CoveringValue1/indexImplTable"),
                           {NLs::Finished});

        TestDropTable(runtime, ++txId, "/MyRoot/DirA", "Table1");
        env.TestWaitNotification(runtime, 103);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathExist,
                            NLs::ChildrenCount(0)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/Table1"),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 10));
    }

    Y_UNIT_TEST(CopyIndexedTable) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue1"
              KeyColumnNames: ["value1"]
            }
            IndexDescription {
             Name: "UserDefinedIndexByValue0CoveringValue1"
             KeyColumnNames: ["value0"]
             DataColumnNames: ["value1"]
           }
        )");
        env.TestWaitNotification(runtime, {txId, txId-1});


        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "copy", "/MyRoot/DirA/Table1");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/copy"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3),
                            NLs::IndexesCount(3)});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/copy/UserDefinedIndexByValue0"),
                           {NLs::Finished,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value0"})});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/copy/UserDefinedIndexByValue0/indexImplTable"),
                           {NLs::Finished});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/copy/UserDefinedIndexByValue1"),
                           {NLs::Finished,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value1"})});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/copy/UserDefinedIndexByValue1/indexImplTable"),
                           {NLs::Finished});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/copy/UserDefinedIndexByValue0CoveringValue1"),
                           {NLs::Finished,
                            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value0"}),
                            NLs::IndexDataColumns({"value1"})});

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/DirA/copy/UserDefinedIndexByValue0CoveringValue1/indexImplTable"),
                           {NLs::Finished});
    }

    Y_UNIT_TEST(CreateIndexedTableRejects) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue1"
              KeyColumnNames: ["value1"]
            }
        )");
        env.TestWaitNotification(runtime, {100, 101, 102});

        //the same table
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue1"
              KeyColumnNames: ["value1"]
            }
        )", {TEvSchemeShard::EStatus::StatusAlreadyExists});

        //the same index name
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value1"]
            }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});

        //value_not_exist
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value_not_exist"]
            }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});

        //no directory
        TestCreateIndexedTable(runtime, txId++, "/MyRoot/USER_0", R"(
                TableDescription {
                  Name: "Table2"
                  Columns { Name: "key"   Type: "Uint64" }
                  Columns { Name: "value0" Type: "Utf8" }
                  KeyColumnNames: ["key"]
                }
                IndexDescription {
                  Name: "UserDefinedIndexByValue0"
                }
            )", {NKikimrScheme::StatusPathDoesNotExist});

        //no key in index descr
        TestCreateIndexedTable(runtime, txId++, "/MyRoot/DirA", R"(
                TableDescription {
                  Name: "Table2"
                  Columns { Name: "key"   Type: "Uint64" }
                  Columns { Name: "value0" Type: "Utf8" }
                  KeyColumnNames: ["key"]
                }
                IndexDescription {
                  Name: "UserDefinedIndexByValue0"
                }
            )", {NKikimrScheme::StatusInvalidParameter});

        //not uniq keys
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0", "value1", "value0"]
            }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});

        //too many keys in index table
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key1"   Type: "Uint64" }
              Columns { Name: "key2"   Type: "Uint64" }
              Columns { Name: "key3"   Type: "Uint64" }
              Columns { Name: "key4"   Type: "Uint64" }
              Columns { Name: "key5"   Type: "Uint64" }
              Columns { Name: "key6"   Type: "Uint64" }
              Columns { Name: "key7"   Type: "Uint64" }
              Columns { Name: "key8"   Type: "Uint64" }
              Columns { Name: "key9"   Type: "Uint64" }
              Columns { Name: "key10"   Type: "Uint64" }
              Columns { Name: "key11"   Type: "Uint64" }
              Columns { Name: "key12"   Type: "Uint64" }
              Columns { Name: "key13"   Type: "Uint64" }
              Columns { Name: "key14"   Type: "Uint64" }
              Columns { Name: "key15"   Type: "Uint64" }
              Columns { Name: "key16"   Type: "Uint64" }
              Columns { Name: "key17"   Type: "Uint64" }
              Columns { Name: "key18"   Type: "Uint64" }
              Columns { Name: "key19"   Type: "Uint64" }
              Columns { Name: "key20"   Type: "Uint64" }
              Columns { Name: "key21"   Type: "Uint64" }
              Columns { Name: "key22"   Type: "Uint64" }
              Columns { Name: "key23"   Type: "Uint64" }
              Columns { Name: "key24"   Type: "Uint64" }
              Columns { Name: "key25"   Type: "Uint64" }
              Columns { Name: "key26"   Type: "Uint64" }
              Columns { Name: "key27"   Type: "Uint64" }
              Columns { Name: "key28"   Type: "Uint64" }
              Columns { Name: "key29"   Type: "Uint64" }
              Columns { Name: "key30"   Type: "Uint64" }

              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key1", "key2", "key3", "key4", "key5", "key6", "key7", "key8", "key9", "key10",
                               "key11", "key12", "key13", "key14", "key15", "key16", "key17", "key18", "key19", "key20",
                               "key21", "key22", "key23", "key24", "key25", "key26", "key27", "key28", "key29", "key30"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
        )", {TEvSchemeShard::EStatus::StatusSchemeError});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Float" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0", "value0"]
            }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Uint64" }
              Columns { Name: "value1" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0CoveringValue1"
              KeyColumnNames: ["value0"]
              DataColumnNames: ["value0"]
            }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Uint64" }
              Columns { Name: "value1" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0CoveringValue1"
              KeyColumnNames: ["value0"]
              DataColumnNames: ["value0", "value1"]
            }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Uint64" }
              Columns { Name: "value1" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0CoveringValue1"
              KeyColumnNames: ["value0"]
              DataColumnNames: ["key"]
            }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Uint64" }
              Columns { Name: "value1" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0CoveringValue1"
              KeyColumnNames: ["value0"]
              DataColumnNames: ["key", "value1"]
            }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Uint64" }
              Columns { Name: "value1" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0CoveringValue1"
              KeyColumnNames: ["value0"]
              DataColumnNames: ["blabla"]
            }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});

        TestCreateTable(runtime, ++txId, "/MyRoot/DirA/Table1", R"(
              Name: "inside_table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )", {TEvSchemeShard::EStatus::StatusPathIsNotDirectory});

        TestCreateTable(runtime, ++txId, "/MyRoot/DirA/Table1/UserDefinedIndexByValue0", R"(
              Name: "inside_index"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )", {TEvSchemeShard::EStatus::StatusNameConflict});

        TestCreateTable(runtime, ++txId, "/MyRoot/DirA/Table1/UserDefinedIndexByValue0/indexImplTable", R"(
              Name: "inside_impl_table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )", {TEvSchemeShard::EStatus::StatusNameConflict});

        TestAlterTable(runtime, ++txId, "/MyRoot/DirA/Table1/UserDefinedIndexByValue0", R"(
              Name: "indexImplTable"
              Columns { Name: "add_1"  Type: "Uint32"}
              Columns { Name: "add_2"  Type: "Uint64"}
        )", {TEvSchemeShard::EStatus::StatusNameConflict});

        TestAlterTable(runtime, ++txId, "/MyRoot/DirA/Table1/UserDefinedIndexByValue0", R"(
              Name: "indexImplTable"
              DropColumns { Name: "key"  Type: "Uint64"}
        )", {TEvSchemeShard::EStatus::StatusNameConflict});

        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "copy_is_ok", "/MyRoot/DirA/Table1");
        env.TestWaitNotification(runtime, txId);

        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "copyImplTable", "/MyRoot/DirA/Table1/UserDefinedIndexByValue0/indexImplTable");
        env.TestWaitNotification(runtime, txId);

        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "copy", "/MyRoot/DirA/Table1/UserDefinedIndexByValue0", TEvSchemeShard::EStatus::StatusNameConflict);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "WithFollowerGroup"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Uint64" }
              KeyColumnNames: ["key"]
              PartitionConfig {
               FollowerGroups {
                 FollowerCount: 1
               }
              }
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "WithFollowerCount"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Uint64" }
              KeyColumnNames: ["key"]
              PartitionConfig {
               FollowerCount: 1
              }
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "WithNoFollowers"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Uint64" }
              KeyColumnNames: ["key"]
              PartitionConfig {
               FollowerGroups {
               }
              }
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "WithNoFollowers"
              PartitionConfig {
                CrossDataCenterFollowerCount: 1
              }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "WithNoFollowers"
              PartitionConfig {
                FollowerCount: 1
              }
        )", {TEvSchemeShard::EStatus::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot/DirA", R"(
              Name: "WithNoFollowers"
              PartitionConfig {
                FollowerGroups {
                  FollowerCount: 1
                }
              }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot/DirA", "WithFollowerGroup");
        TestDropTable(runtime, ++txId, "/MyRoot/DirA", "WithFollowerCount");
        TestDropTable(runtime, ++txId, "/MyRoot/DirA", "WithNoFollowers");
        env.TestWaitNotification(runtime, {txId, txId-1, txId-2});

        TestDropTable(runtime, ++txId, "/", "Table1", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});
        TestDropTable(runtime, ++txId, "", "Table1", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});
        TestDropTable(runtime, ++txId, "", "", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});
        TestDropTable(runtime, ++txId, "/MyRoot/DirA", "", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});
        TestDropTable(runtime, ++txId, "/MyRoot/DirA/Table", "", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});

        TestDropTable(runtime, ++txId, "/MyRoot/not_exist", "Table1", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});
        TestDropTable(runtime, ++txId, "/not_exist/DirA", "Table1", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});
        TestDropTable(runtime, ++txId, "/MyRoot/DirA", "not_exist", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});

        TestDropTable(runtime, ++txId, "/MyRoot/DirA/Table_not_exist", "UserDefinedIndexByValue0", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});
        TestDropTable(runtime, ++txId, "/MyRoot/DirA/Table1", "UserDefinedIndexByValue0_not_exist", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});
        TestDropTable(runtime, ++txId, "/MyRoot/DirA/Table1", "UserDefinedIndexByValue0", {TEvSchemeShard::EStatus::StatusNameConflict});
        TestDropTable(runtime, ++txId, "/MyRoot/DirA/Table1/UserDefinedIndexByValue0", "indexImplTable_not_exist", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});
        TestDropTable(runtime, ++txId, "/MyRoot/DirA/Table1/UserDefinedIndexByValue0", "indexImplTable", {TEvSchemeShard::EStatus::StatusNameConflict});

        AsyncDropTable(runtime, ++txId, "/MyRoot/DirA", "Table1");
        AsyncDropTable(runtime, ++txId, "/MyRoot/DirA", "copy_is_ok");
        AsyncDropTable(runtime, ++txId, "/MyRoot/DirA", "Table1");

        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);

        {
            auto ev = runtime.GrabEdgeEvent<TEvSchemeShard::TEvModifySchemeTransactionResult>();
            UNIT_ASSERT(ev);
            const auto& record = ev->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrScheme::StatusMultipleModifications);
            UNIT_ASSERT_VALUES_EQUAL(record.GetPathDropTxId(), txId - 2);
        }

        env.TestWaitNotification(runtime, {txId-1, txId-2});

        TestDropTable(runtime, ++txId, "/MyRoot/DirA", "Table1", {TEvSchemeShard::EStatus::StatusPathDoesNotExist});

        TestDropTable(runtime, ++txId, "/MyRoot/DirA", "copyImplTable");
        env.TestWaitNotification(runtime, txId);

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 20));
    }

    Y_UNIT_TEST(CreateIndexedTableAndForceDrop) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue1"
              KeyColumnNames: ["value1"]
            }
        )");
        env.TestWaitNotification(runtime, {txId, txId-1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(9),
                            NLs::ChildrenCount(2)});

        auto dirAVersion = TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                                              {NLs::Finished,
                                               NLs::PathVersionEqual(6),
                                               NLs::ChildrenCount(1),
                                               NLs::ShardsInsideDomain(3)});

        TestForceDropUnsafe(runtime, ++txId, dirAVersion.PathId.LocalPathId);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(11),
                            NLs::ChildrenCount(1)});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 5));
    }

    Y_UNIT_TEST(CreateIndexedTableAndForceDropSimultaneously) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        env.TestWaitNotification(runtime, txId);

        auto dirAVersion = TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                                              {NLs::Finished,
                                               NLs::PathVersionEqual(3),
                                               NLs::ChildrenCount(0)});

        AsyncCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue1"
              KeyColumnNames: ["value1"]
            }
        )");
        AsyncForceDropUnsafe(runtime, ++txId, dirAVersion.PathId.LocalPathId);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId, txId-1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished,
                            NLs::ChildrenCount(1)});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 5));
    }

    Y_UNIT_TEST(DropIndexedTableAndForceDropSimultaneously) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue1"
              KeyColumnNames: ["value1"]
            }
        )");
        env.TestWaitNotification(runtime, {txId, txId-1});


        auto dirAVersion = TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                                              {NLs::Finished,
                                               NLs::PathVersionEqual(6),
                                               NLs::ChildrenCount(1)});

        AsyncDropTable(runtime, ++txId, "/MyRoot/DirA", "Table1");
        AsyncForceDropUnsafe(runtime, ++txId, dirAVersion.PathId.LocalPathId);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId, txId-1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished,
                            NLs::ChildrenCount(1)});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 5));
    }

    Y_UNIT_TEST(IgnoreUserColumnIds) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        TestCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"TableIgnoreIds\""
                            "Columns { Name: \"key\"       Type: \"Uint32\" Id: 42}"
                            "Columns { Name: \"col3\"       Type: \"Uint32\" Id: 100500}"
                            "Columns { Name: \"col1\"       Type: \"Uint32\" Id: 100}"
                            "KeyColumnNames: [\"key\"]"
                            "KeyColumnIds: 100500");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/TableIgnoreIds"),
                           {NLs::Finished,
                            NLs::IsTable,
                            [](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                                Cerr << record.ShortDebugString();
                                THashMap<TString, ui32> expectedIds = {{"key", 1}, {"col3", 2}, {"col1", 3}};
                                auto& table = record.GetPathDescription().GetTable();
                                UNIT_ASSERT_VALUES_EQUAL(3, table.ColumnsSize());
                                for (auto& col : table.GetColumns()) {
                                    UNIT_ASSERT_VALUES_EQUAL(col.GetId(), expectedIds[col.GetName()]);
                                }
                                UNIT_ASSERT_VALUES_EQUAL(1, table.KeyColumnIdsSize());
                                UNIT_ASSERT_VALUES_EQUAL(1, table.GetKeyColumnIds(0));
                            }});
    }

#if 0 // KIKIMR-1452
    Y_UNIT_TEST(CreateSameTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {NKikimrScheme::StatusAlreadyExists});

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["value"]
        )", {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "diff"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["diff"]
        )", {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )", {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            PartitionConfig {ChannelProfileId: 0}
        )", {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 10
        )", {NKikimrScheme::StatusSchemeError});
    }
#endif

    Y_UNIT_TEST(CreateTableWithUniformPartitioning) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"PartitionedTable1\""
                            "Columns { Name: \"key1\"       Type: \"Uint32\"}"
                            "Columns { Name: \"key2\"       Type: \"Utf8\"}"
                            "Columns { Name: \"key3\"       Type: \"Uint64\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"key1\", \"key2\", \"key3\"]"
                            "UniformPartitionsCount: 10"
                        );
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/PartitionedTable1"),
                           {NLs::IsTable,
                            NLs::ShardsInsideDomain(10)});

        TestCreateTable(runtime, ++txId, "/MyRoot",
                        R"(Name: "PartitionedTable2"
                            Columns { Name: "key1"       Type: "Uint64"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key1"]
                            UniformPartitionsCount: 10
                            PartitionConfig {
                                TxReadSizeLimit: 1000
                            })");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/PartitionedTable2"),
                           {NLs::IsTable,
                            NLs::ShardsInsideDomain(20)});
    }

    Y_UNIT_TEST(CreateTableWithSplitBoundaries) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;
        ++txId;
        TestCreateTable(runtime, txId, "/MyRoot", R"(
                        Name: "PartitionedTable1"
                            Columns { Name: "key1"       Type: "Uint32"}
                            Columns { Name: "key2"       Type: "Utf8"}
                            Columns { Name: "key3"       Type: "Uint64"}
                            Columns { Name: "key4"       Type: "Int32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key1", "key2", "key3", "key4"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                                Tuple { }                  # NULL
                                Tuple { Optional { Uint64 : 100500 } }
                                Tuple { Optional { Int32 : -100500 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                                Tuple { Optional { Text : "Tinky Winky" } }
                                Tuple { Optional { Uint64 : 200 } }
                            }}
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot//PartitionedTable1", true, true),
                           {NLs::IsTable,
                            NLs::CheckBoundaries});
    }

    Y_UNIT_TEST(CreateTableWithConfig) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"___(
                        Name: "Table1"
                        Columns { Name: "key1"       Type: "Uint32"}
                        Columns { Name: "Value"      Type: "Utf8"}
                        KeyColumnNames: ["key1"]
                        UniformPartitionsCount: 2
                        PartitionConfig {
                            CompactionPolicy {
                                InMemSizeToSnapshot: 1000
                                InMemStepsToSnapshot : 10
                                InMemCompactionBrokerQueue: 0
                                Generation {
                                    GenerationId: 0
                                    SizeToCompact: 10000
                                    CountToCompact: 3
                                    ForceCountToCompact: 5
                                    ForceSizeToCompact: 20000
                                    CompactionBrokerQueue: 1
                                    KeepInCache: true
                                }
                            }
                        })___");
        env.TestWaitNotification(runtime, txId);

        auto t1 = DescribePath(runtime, "/MyRoot/Table1");

        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        auto t2 = DescribePath(runtime, "/MyRoot/Table1");

        UNIT_ASSERT_VALUES_EQUAL(t1.DebugString(), t2.DebugString());
    }

    Y_UNIT_TEST(CreateTableWithNamedConfig) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"___(
                        Name: "Table2"
                        Columns { Name: "key1"       Type: "Uint32"}
                        Columns { Name: "Value"      Type: "Utf8"}
                        KeyColumnNames: ["key1"]
                        UniformPartitionsCount: 2
                        PartitionConfig {
                            NamedCompactionPolicy : "UserTableDefault"
                        })___");
        env.TestWaitNotification(runtime, txId);

        auto t1 = DescribePath(runtime, "/MyRoot/Table2");

        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        auto t2 = DescribePath(runtime, "/MyRoot/Table2");

        UNIT_ASSERT_VALUES_EQUAL(t1.DebugString(), t2.DebugString());
    }

    Y_UNIT_TEST(CreateTableWithUnknownNamedConfig) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"___(
                        Name: "Table2"
                        Columns { Name: "key1"       Type: "Uint32"}
                        Columns { Name: "Value"      Type: "Utf8"}
                        KeyColumnNames: ["key1"]
                        UniformPartitionsCount: 2
                        PartitionConfig {
                            NamedCompactionPolicy : "Default"
                        })___",
                        {NKikimrScheme::StatusInvalidParameter});
    }

    Y_UNIT_TEST(CreateAlterTableWithCodec) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& featureFlags = runtime.GetAppData().FeatureFlags;
        UNIT_ASSERT(!featureFlags.GetEnableRowTableZstdCompression());
        ui64 txId = 123;
        NKikimrSchemeOp::TDescribeOptions describeOptions;
        describeOptions.SetReturnPartitionConfig(true);
        describeOptions.SetReturnPartitioningInfo(false);
        const auto describeTable = [&](const TString& path) {
            auto result = DescribePath(runtime, path, describeOptions);
            UNIT_ASSERT_VALUES_EQUAL(
                result.GetPathDescription().GetTable().GetPartitionConfig().ColumnFamiliesSize(), 1);
            return result;
        };

        TestCreateTable(runtime, ++txId, "/MyRoot", R"_(
                        Name: "Table1"
                        Columns { Name: "key1"       Type: "Uint32"}
                        Columns { Name: "Value"      Type: "Utf8"}
                        KeyColumnNames: ["key1"]
                        UniformPartitionsCount: 2
                        PartitionConfig {
                            NamedCompactionPolicy : "UserTableDefault"
                            ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecLZ4
                                ColumnCache: ColumnCacheNone
                            }
                        })_");
        env.TestWaitNotification(runtime, txId);

        auto t1 = describeTable("/MyRoot/Table1");

        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        auto t2 = describeTable("/MyRoot/Table1");

        UNIT_ASSERT_VALUES_EQUAL(t1.DebugString(), t2.DebugString());

        for (const auto* family : {"Id: 0", "Name: \"archive\""}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"_(
                Name: "DisabledZstd"
                Columns { Name: "key" Type: "Uint32" }
                KeyColumnNames: ["key"]
                PartitionConfig { ColumnFamilies { )_" << family << R"_( ColumnCodec: ColumnCodecZSTD } }
            )_", {NKikimrScheme::StatusInvalidParameter});
            TestAlterTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"_(
                Name: "Table1"
                PartitionConfig { ColumnFamilies { )_" << family << R"_( ColumnCodec: ColumnCodecZSTD } }
            )_", {NKikimrScheme::StatusInvalidParameter});
            TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"_(
                Name: "DisabledZstdCopy"
                CopyFromTable: "/MyRoot/Table1"
                PartitionConfig { ColumnFamilies { )_" << family << R"_( ColumnCodec: ColumnCodecZSTD } }
            )_", {NKikimrScheme::StatusInvalidParameter});
        }
        UNIT_ASSERT_VALUES_EQUAL(t2.DebugString(), describeTable("/MyRoot/Table1").DebugString());
        featureFlags.SetEnableRowTableZstdCompression(true);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"_(
                        Name: "Table1"
                        PartitionConfig {
                            ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecZSTD
                                ColumnCodecLevel: 7
                                ColumnCache: ColumnCacheNone
                            }
                        })_");
        env.TestWaitNotification(runtime, txId);

        auto compressed = describeTable("/MyRoot/Table1");
        const auto& compressedFamily =
            compressed.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies(0);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(compressedFamily.GetColumnCodec()),
            static_cast<int>(NKikimrSchemeOp::ColumnCodecZSTD));
        UNIT_ASSERT_VALUES_EQUAL(compressedFamily.GetColumnCodecLevel(), 7);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        UNIT_ASSERT_VALUES_EQUAL(compressed.DebugString(), describeTable("/MyRoot/Table1").DebugString());

        const auto maxLevel = ZSTD_maxCLevel();
        for (const i32 level : {0, maxLevel}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"_(
                Name: "Table1"
                PartitionConfig { ColumnFamilies { Id: 0 ColumnCodecLevel: )_" << level << " } }");
            env.TestWaitNotification(runtime, txId);
            const auto described = describeTable("/MyRoot/Table1");
            const auto& family = described.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies(0);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(family.GetColumnCodec()),
                static_cast<int>(NKikimrSchemeOp::ColumnCodecZSTD));
            UNIT_ASSERT(family.HasColumnCodecLevel());
            UNIT_ASSERT_VALUES_EQUAL(family.GetColumnCodecLevel(), level);
            RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
            UNIT_ASSERT_VALUES_EQUAL(described.DebugString(), describeTable("/MyRoot/Table1").DebugString());
        }
        for (const i32 level : {-1, maxLevel + 1}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"_(
                Name: "Table1"
                PartitionConfig { ColumnFamilies { Id: 0 ColumnCodecLevel: )_" << level << " } }",
                {NKikimrScheme::StatusInvalidParameter});
        }

        const auto beforeDisable = describeTable("/MyRoot/Table1");
        featureFlags.SetEnableRowTableZstdCompression(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"_(
            Name: "Table1"
            PartitionConfig { ColumnFamilies { Id: 0 ColumnCodecLevel: 0 } }
        )_", {NKikimrScheme::StatusInvalidParameter});
        UNIT_ASSERT_VALUES_EQUAL(beforeDisable.DebugString(), describeTable("/MyRoot/Table1").DebugString());

        TestAlterTable(runtime, ++txId, "/MyRoot", R"_(
                        Name: "Table1"
                        PartitionConfig {
                            ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                            }
                        })_");
        env.TestWaitNotification(runtime, txId);

        auto t3 = describeTable("/MyRoot/Table1");
        UNIT_ASSERT(t2.DebugString() != t3.DebugString());
        UNIT_ASSERT(
            !t3.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies(0).HasColumnCodecLevel());

        featureFlags.SetEnableRowTableZstdCompression(true);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"_(
            Name: "Table1"
            PartitionConfig { ColumnFamilies { Id: 0 ColumnCodecLevel: 5 } }
        )_", {NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot", R"_(
            Name: "Table1"
            PartitionConfig { ColumnFamilies { Name: "archive" ColumnCodecLevel: 5 } }
        )_", {NKikimrScheme::StatusInvalidParameter});

        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        auto t4 = describeTable("/MyRoot/Table1");
        UNIT_ASSERT_VALUES_EQUAL(t3.DebugString(), t4.DebugString());

        TestCreateTable(runtime, ++txId, "/MyRoot", R"_(
                        Name: "Table2"
                        Columns { Name: "key1"       Type: "Uint32"}
                        Columns { Name: "Value"      Type: "Utf8"}
                        KeyColumnNames: ["key1"]
                        UniformPartitionsCount: 2
                        PartitionConfig {
                            NamedCompactionPolicy : "UserTableDefault"
                            ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecZSTD
                                ColumnCache: ColumnCacheNone
                            }
                        })_");
        env.TestWaitNotification(runtime, txId);
        auto created = describeTable("/MyRoot/Table2");
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(created.GetPathDescription().GetTable().GetPartitionConfig()
            .GetColumnFamilies(0).GetColumnCodec()), static_cast<int>(NKikimrSchemeOp::ColumnCodecZSTD));
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        UNIT_ASSERT_VALUES_EQUAL(created.DebugString(), describeTable("/MyRoot/Table2").DebugString());
    }

    Y_UNIT_TEST(CreateAlterTableWithCacheMode) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"_(
                        Name: "Table1"
                        Columns { Name: "key1"       Type: "Uint32"}
                        Columns { Name: "Value"      Type: "Utf8"}
                        KeyColumnNames: ["key1"]
                        UniformPartitionsCount: 2
                        PartitionConfig {
                            NamedCompactionPolicy : "UserTableDefault"
                            ColumnFamilies {
                                Id: 0
                                ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                            }
                        })_");
        env.TestWaitNotification(runtime, txId);

        auto t1 = DescribePath(runtime, "/MyRoot/Table1");

        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        auto t2 = DescribePath(runtime, "/MyRoot/Table1");

        UNIT_ASSERT_VALUES_EQUAL(t1.DebugString(), t2.DebugString());

        TestAlterTable(runtime, ++txId, "/MyRoot", R"_(
                        Name: "Table1"
                        PartitionConfig {
                            ColumnFamilies {
                                Id: 0
                                ColumnCacheMode: ColumnCacheModeRegular
                            }
                        })_");
        env.TestWaitNotification(runtime, txId);

        auto t3 = DescribePath(runtime, "/MyRoot/Table1");
        UNIT_ASSERT(t2.DebugString() != t3.DebugString());

        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        auto t4 = DescribePath(runtime, "/MyRoot/Table1");
        UNIT_ASSERT_VALUES_EQUAL(t3.DebugString(), t4.DebugString());

        TestCreateTable(runtime, ++txId, "/MyRoot", R"_(
                        Name: "Table2"
                        Columns { Name: "key1"       Type: "Uint32"}
                        Columns { Name: "Value"      Type: "Utf8"}
                        KeyColumnNames: ["key1"]
                        UniformPartitionsCount: 2
                        PartitionConfig {
                            NamedCompactionPolicy : "UserTableDefault"
                            ColumnFamilies {
                                Id: 0
                                ColumnCacheMode: ColumnCacheModeRegular
                            }
                        })_");
    }

    Y_UNIT_TEST(DependentOps) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        ++txId;
        AsyncMkDir(runtime, txId, "/MyRoot", "DirA");
        ++txId;
        AsyncMkDir(runtime, txId, "/MyRoot/DirA", "SubDirA");
        ++txId;
        AsyncMkDir(runtime, txId, "/MyRoot/DirA/SubDirA", "AAA");
        ++txId;
        AsyncMkDir(runtime, txId, "/MyRoot", "DirB");
        ++txId;
        AsyncMkDir(runtime, txId, "/MyRoot/DirA/SubDirA/AAA", "aaa");

        env.TestWaitNotification(runtime, {txId, txId-1, txId-2, txId-3, txId-4});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/"),
                           {NLs::Finished,
                            NLs::ChildrenCount(3)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirB"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3),
                            NLs::NoChildren});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(6),
                            NLs::ChildrenCount(1)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/SubDirA"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(6),
                            NLs::ChildrenCount(1)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/SubDirA/AAA"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(5),
                            NLs::ChildrenCount(1)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/SubDirA/AAA/aaa"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3),
                            NLs::NoChildren});
    }

    Y_UNIT_TEST(ParallelCreateTable) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table1\""
                            "Columns { Name: \"RowId\"      Type: \"Uint64\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"RowId\"]"
                        );
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table2\""
                            "Columns { Name: \"key1\"       Type: \"Uint32\"}"
                            "Columns { Name: \"key2\"       Type: \"Utf8\"}"
                            "Columns { Name: \"RowId\"      Type: \"Uint64\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"RowId\", \"key1\", \"key2\"]"
                        );
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);

        env.TestWaitNotification(runtime, {txId, txId-1, txId-2});

        TestDescribe(runtime, "/MyRoot/DirA/Table1");
        TestDescribe(runtime, "/MyRoot/DirA/Table2");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathVersionEqual(7)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/Table1"),
                           {NLs::PathVersionEqual(3)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/Table2"),
                           {NLs::PathVersionEqual(3)});
    }

    Y_UNIT_TEST(ParallelCreateSameTable) { //+
        using ESts = NKikimrScheme::EStatus;

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TString tableConfig = "Name: \"NilNoviSubLuna\""
            "Columns { Name: \"key\"        Type: \"Uint64\"}"
            "Columns { Name: \"value\"      Type: \"Uint64\"}"
            "KeyColumnNames: [\"key\"]"
            "UniformPartitionsCount: 16";

        AsyncCreateTable(runtime, ++txId, "/MyRoot", tableConfig);
        AsyncCreateTable(runtime, ++txId, "/MyRoot", tableConfig);
        AsyncCreateTable(runtime, ++txId, "/MyRoot", tableConfig);

        ui64 sts[3];
        sts[0] = TestModificationResults(runtime, txId-2, {ESts::StatusAccepted, ESts::StatusMultipleModifications, ESts::StatusAlreadyExists});
        sts[1] = TestModificationResults(runtime, txId-1, {ESts::StatusAccepted, ESts::StatusMultipleModifications, ESts::StatusAlreadyExists});
        sts[2] = TestModificationResults(runtime, txId,   {ESts::StatusAccepted, ESts::StatusMultipleModifications, ESts::StatusAlreadyExists});

        for (ui32 i=0; i<3; ++i) {
            if (sts[i] == ESts::StatusAlreadyExists) {
                TestDescribeResult(DescribePath(runtime, "/MyRoot/NilNoviSubLuna"),
                                   {NLs::Finished,
                                    NLs::IsTable});
            }

            if (sts[i] == ESts::StatusMultipleModifications) {
                TestDescribeResult(DescribePath(runtime, "/MyRoot/NilNoviSubLuna"),
                                   {NLs::NotFinished,
                                    NLs::IsTable});
            }
        }

        env.TestWaitNotification(runtime, {txId-2, txId-1, txId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/NilNoviSubLuna"),
                           {NLs::Finished,
                            NLs::IsTable,
                            NLs::PathVersionEqual(3)});

        TestCreateTable(runtime, ++txId, "/MyRoot", tableConfig, {ESts::StatusAlreadyExists});
    }

    Y_UNIT_TEST(CopyTable) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table\""
                            "Columns { Name: \"key1\"       Type: \"Uint32\"}"
                            "Columns { Name: \"key2\"       Type: \"Utf8\"}"
                            "Columns { Name: \"key3\"       Type: \"Uint64\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"key1\", \"key2\", \"key3\"]"
                            "UniformPartitionsCount: 2"
                        );
        env.TestWaitNotification(runtime, txId);

        TestCopyTable(runtime, ++txId, "/MyRoot", "NewTable", "/MyRoot/Table");
        env.TestWaitNotification(runtime, txId);

        TestDescribe(runtime, "/MyRoot/NewTable");

        // Try to Copy over existing table
        TestCopyTable(runtime, ++txId, "/MyRoot", "Table", "/MyRoot/NewTable", NKikimrScheme::StatusAlreadyExists);

        // Try to Copy over existing dir
        AsyncMkDir(runtime, ++txId, "/MyRoot", "Dir");
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "Dir", "/MyRoot/Table");
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusNameConflict);
        env.TestWaitNotification(runtime, {txId-1, txId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::Finished,
                            NLs::IsTable,
                            NLs::PathVersionEqual(3)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/NewTable"),
                           {NLs::Finished,
                            NLs::IsTable,
                            NLs::PathVersionEqual(3)});
    }

    Y_UNIT_TEST(CopyTableTwiceSimultaneously) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table\""
                            "Columns { Name: \"key\"        Type: \"Uint32\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"key\"]"
                            "UniformPartitionsCount: 2"
                        );
        env.TestWaitNotification(runtime, txId);

        // Write some data to the shards in order to prevent their deletion right after merge
        auto fnWriteRow = [&] (ui64 tabletId, ui32 key) {
            TString writeQuery = Sprintf(R"(
                (
                    (let key '( '('key (Uint32 '%u)) ) )
                    (let value '('('Value (Utf8 'aaaaaaaa)) ) )
                    (return (AsList (UpdateRow '__user__Table key value) ))
                )
            )", key);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL(err, "");
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);
        };
        fnWriteRow(TTestTxConfig::FakeHiveTablets, 0);
        fnWriteRow(TTestTxConfig::FakeHiveTablets+1, 0x80000000u);

        AsyncCopyTable(runtime, ++txId, "/MyRoot", "NewTable", "/MyRoot/Table");
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "NewTable2", "/MyRoot/NewTable");
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId, txId-1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/NewTable"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/NewTable2"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished,
                            NLs::ChildrenCount(3)});
    }

    // https://github.com/ydb-platform/ydb/issues/41037, drop during copy
    Y_UNIT_TEST(CopyTableSourceDropRejectedWhileWaitingForProposedParts) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "Value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TVector<THolder<IEventHandle>> suppressed;
        auto prevObserver = SetSuppressObserver(runtime, suppressed, TEvDataShard::TEvSchemaChanged::EventType);

        TestCopyTable(runtime, ++txId, "/MyRoot", "Copy", "/MyRoot/Table", NKikimrScheme::StatusAccepted);
        const ui64 copyTxId = txId;

        WaitForSuppressed(runtime, suppressed, 1, prevObserver);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table", {NKikimrScheme::StatusMultipleModifications});
        const ui64 dropTxId = txId;

        for (auto& msg : suppressed) {
            runtime.Send(msg.Release());
        }
        suppressed.clear();

        env.TestWaitNotification(runtime, {copyTxId, dropTxId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::Finished,
            NLs::IsTable,
        });
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy"), {
            NLs::Finished,
            NLs::IsTable,
        });
    }

    Y_UNIT_TEST(CopyTableAndConcurrentChanges) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestCreateTable(runtime, ++txId, "/MyRoot", //124
                        "Name: \"Table\""
                            "Columns { Name: \"key1\"       Type: \"Uint32\"}"
                            "Columns { Name: \"key2\"       Type: \"Utf8\"}"
                            "Columns { Name: \"key3\"       Type: \"Uint64\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"key1\", \"key2\", \"key3\"]"
                            "UniformPartitionsCount: 2"
                        );
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathVersionEqual(3)});

        // Copy & Drop
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "Copy1", "/MyRoot/Table"); //125
        AsyncDropTable(runtime, ++txId, "/MyRoot", "Table"); //126
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-1, txId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathVersionEqual(3)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy1"),
                           {NLs::PathVersionEqual(3)});

        // Copy & Alter
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "Copy2", "/MyRoot/Table"); //127
        AsyncAlterTable(runtime, ++txId, "/MyRoot", //128
                "Name: \"Table\""
                    "Columns { Name: \"add_1\"  Type: \"Uint32\"}"
                    "Columns { Name: \"add_2\"  Type: \"Uint64\"}"
                );
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-1, txId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathVersionEqual(3)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy2"),
                           {NLs::PathVersionEqual(3)});
        // Alter & Copy
        AsyncAlterTable(runtime, ++txId, "/MyRoot", //129
                "Name: \"Table\""
                    "Columns { Name: \"add_1\"  Type: \"Uint32\"}"
                    "Columns { Name: \"add_2\"  Type: \"Uint64\"}"
                );
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "Copy3", "/MyRoot/Table"); //130
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-1, txId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathVersionEqual(4)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy3"),
                           {NLs::PathNotExist});

        // Copy & Copy
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "Copy4", "/MyRoot/Table"); //131
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "Copy5", "/MyRoot/Table"); //132
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-1, txId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathVersionEqual(4)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy4"),
                           {NLs::PathVersionEqual(3)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy5"),
                           {NLs::PathNotExist});

        // Drop & Copy
        AsyncDropTable(runtime, ++txId, "/MyRoot", "Table"); //133
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "Copy6", "/MyRoot/Table"); //134
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-1, txId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy6"),
                           {NLs::PathNotExist});
    }

    Y_UNIT_TEST(CopyTableAndConcurrentSplit) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            UniformPartitionsCount: 2)");
        env.TestWaitNotification(runtime, txId);

        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
                                SourceTabletId: 72075186233409547
                                SplitBoundary {
                                    KeyPrefix {
                                        Tuple { Optional { Uint32: 3000000000 } }
                                    }
                                })");
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "NewTable", "/MyRoot/Table");
        // New split must be rejected while CopyTable is in progress
        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
                                SourceTabletId: 72075186233409546
                                SplitBoundary {
                                    KeyPrefix {
                                        Tuple { Optional { Uint32: 1000000000 } }
                                    }
                                })");
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-1, txId-2});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/NewTable", true),
                           {NLs::PartitionCount(3),
                            NLs::PathVersionEqual(4)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {NLs::PartitionCount(3),
                            NLs::PathVersionEqual(4)});

        // Delete all tables and wait for everything to be cleaned up
        AsyncDropTable(runtime, ++txId, "/MyRoot", "Table");
        AsyncDropTable(runtime, ++txId, "/MyRoot", "NewTable");
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId-1, txId});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+10));
    }

    Y_UNIT_TEST(CopyTableAndConcurrentMerge) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            UniformPartitionsCount: 3
                            PartitionConfig {
                                PartitioningPolicy {
                                    MinPartitionsCount: 0
                                }
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table",
                            R"(
                                SourceTabletId: 72075186233409547
                                SourceTabletId: 72075186233409548
                            )");
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "NewTable", "/MyRoot/Table");
        // New split must be rejected while CopyTable is in progress
        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table",
                            R"(
                                SourceTabletId: 72075186233409549
                                SplitBoundary {
                                    KeyPrefix {
                                        Tuple { Optional { Uint32: 300 } }
                                    }
                                }
                            )");
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);

        env.TestWaitNotification(runtime, {txId-1, txId-2});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/NewTable", true),
                           {NLs::PartitionCount(2),
                            NLs::PathVersionEqual(4)});

        // Delete all tables and wait for everything to be cleaned up
        AsyncDropTable(runtime, ++txId, "/MyRoot", "Table");
        AsyncDropTable(runtime, ++txId, "/MyRoot", "NewTable");
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId-1, txId});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+10));
    }

    Y_UNIT_TEST(CopyTableAndConcurrentSplitMerge) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            PartitionConfig {
                                PartitioningPolicy {
                                    MinPartitionsCount: 0
                                }
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        // Merge and split so that overall partition count stays the same but shard boundaries change
        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table",
                            R"(
                                SourceTabletId: 72075186233409546
                                SourceTabletId: 72075186233409547
                            )");
        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table",
                            R"(
                                SourceTabletId: 72075186233409548
                                SplitBoundary {
                                    KeyPrefix {
                                        Tuple { Optional { Uint32: 4000 } }
                                    }
                                }
                            )");
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "NewTable", "/MyRoot/Table"); //104
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);

        env.TestWaitNotification(runtime, {txId, txId-1, txId-2});

        auto fnCheckSingleColumnKey = [](TString keyBuf, ui32 val) {
            TSerializedCellVec cells(keyBuf);
            UNIT_ASSERT_VALUES_EQUAL(cells.GetCells().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(*(const ui32*)cells.GetCells()[0].Data(), val);
        };

        TVector<ui32> expectedBoundaries = {200, 4000};

        TestDescribeResult(DescribePath(runtime, "/MyRoot/NewTable", true),
                           {NLs::PartitionCount(expectedBoundaries.size()+1),
                            NLs::PathVersionEqual(4),
                            [&] (auto describeRec) {
                                for (ui32 i = 0; i < expectedBoundaries.size(); ++i) {
                                    fnCheckSingleColumnKey(describeRec.GetPathDescription().GetTablePartitions(i).GetEndOfRangeKeyPrefix(), expectedBoundaries[i]);
                                }
                            }});

        // Delete all tables and wait for everything to be cleaned up
        AsyncDropTable(runtime, ++txId, "/MyRoot", "Table");
        AsyncDropTable(runtime, ++txId, "/MyRoot", "NewTable");
        env.TestWaitNotification(runtime, {txId-1, txId});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 10));
    }

    // KIKIMR-25849: PartitionCount must be filled even when the
    // TablePartitions list is not requested
    Y_UNIT_TEST(DescribeTablePartitionCount) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "Value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 3
        )");
        env.TestWaitNotification(runtime, txId);

        // Without partitioning info: PartitionCount must still be filled
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", false), {
            NLs::Finished,
            NLs::TablePartitionCount(3),
        });

        // With partitioning info: PartitionCount must match the list
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true), {
            NLs::Finished,
            NLs::PartitionCount(3),
            NLs::TablePartitionCount(3),
        });

        // Split one shard and check that PartitionCount follows the actual shard count
        auto describe = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& partitions = describe.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 3u);

        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary {
                KeyPrefix {
                    Tuple { Optional { Uint32: 1000000000 } }
                }
            })",
            partitions[0].GetDatashardId()).c_str()
        );
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", false), {
            NLs::Finished,
            NLs::TablePartitionCount(4),
        });
    }

    // TDropForceUnsafe on a table with an in-progress split must abort the split
    // via AbortUnsafe() and delete all shards. Three variants cover the three
    // distinct dst-tablet states at the time of the drop:
    //   1. TEvCreateTablet not yet sent (Hive unaware, TabletID == InvalidTabletId)
    //   2. TEvCreateTablet sent, reply pending (Hive has pending creation, TabletID == InvalidTabletId)
    //   3. Dst tablet created (TabletID valid, split in ConfigureParts)

    // Variant 1: ForceDropUnsafe while split is in CreateParts and TEvCreateTablet
    // has not yet been sent to Hive (TabletID == InvalidTabletId, Hive unaware).
    Y_UNIT_TEST(SplitMergeAndConcurrentForceDropUnsafeBeforeCreateTabletRequest) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "Value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        )");
        env.TestWaitNotification(runtime, txId);

        const auto& describe = DescribePath(runtime, "/MyRoot/Table", true);
        TestDescribeResult(describe, {
            NLs::Finished,
            NLs::PartitionCount(2),
            NLs::ShardsInsideDomain(2)
        });

        // Suppress TEvCreateTablet: dst shards are in ShardInfos but Hive has
        // never seen them (TabletID == InvalidTabletId).
        TVector<THolder<IEventHandle>> suppressed;
        auto defObserver = SetSuppressObserver(runtime, suppressed, TEvHive::TEvCreateTablet::EventType);

        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
            SourceTabletId: 72075186233409547
            SplitBoundary {
                KeyPrefix {
                    Tuple { Optional { Uint32: 3000000000 } }
                }
            })");
        ui64 splitTxId = txId;

        WaitForSuppressed(runtime, suppressed, 2, defObserver);

        AsyncForceDropUnsafe(runtime, ++txId, describe.GetPathDescription().GetSelf().GetPathId());
        ui64 forceDropTxId = txId;

        for (auto& msg : suppressed) {
            runtime.Send(msg.Release());
        }
        suppressed.clear();

        env.TestWaitNotification(runtime, {splitTxId, forceDropTxId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets,
                                                   TTestTxConfig::FakeHiveTablets + 10));
    }

    // Variant 2: ForceDropUnsafe while split is in CreateParts and TEvCreateTablet
    // was sent but TEvCreateTabletReply is pending (TabletID == InvalidTabletId,
    // Hive has a pending creation to cancel).
    Y_UNIT_TEST(SplitMergeAndConcurrentForceDropUnsafeDuringCreateParts) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "Value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        )");
        env.TestWaitNotification(runtime, txId);

        const auto& describe = DescribePath(runtime, "/MyRoot/Table", true);
        TestDescribeResult(describe, {
            NLs::Finished,
            NLs::PartitionCount(2),
            NLs::ShardsInsideDomain(2)
        });

        // Suppress TEvCreateTabletReply: TEvCreateTablet was sent, Hive has a
        // pending creation, but TabletID has not been assigned yet.
        TVector<THolder<IEventHandle>> suppressed;
        auto defObserver = SetSuppressObserver(runtime, suppressed, TEvHive::EvCreateTabletReply);

        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
            SourceTabletId: 72075186233409547
            SplitBoundary {
                KeyPrefix {
                    Tuple { Optional { Uint32: 3000000000 } }
                }
            })");
        ui64 splitTxId = txId;

        WaitForSuppressed(runtime, suppressed, 2, defObserver);

        AsyncForceDropUnsafe(runtime, ++txId, describe.GetPathDescription().GetSelf().GetPathId());
        ui64 forceDropTxId = txId;

        for (auto& msg : suppressed) {
            runtime.Send(msg.Release());
        }
        suppressed.clear();

        env.TestWaitNotification(runtime, {splitTxId, forceDropTxId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets,
                                                   TTestTxConfig::FakeHiveTablets + 10));
    }

    // Variant 3: ForceDropUnsafe while split is in ConfigureParts (dst tablets
    // created, TEvInitSplitMergeDestination sent but not yet acked).
    Y_UNIT_TEST(SplitMergeAndConcurrentForceDropUnsafe) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "Value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        )");
        env.TestWaitNotification(runtime, txId);

        const auto& describe = DescribePath(runtime, "/MyRoot/Table", true);
        TestDescribeResult(describe, {
            NLs::Finished,
            NLs::PartitionCount(2),
            NLs::ShardsInsideDomain(2)
        });

        // Suppress TEvInitSplitMergeDestination: dst tablets exist (TabletID
        // valid) but ConfigureParts has not completed yet.
        TVector<THolder<IEventHandle>> suppressed;
        auto defObserver = SetSuppressObserver(runtime, suppressed, TEvDataShard::EvInitSplitMergeDestination);

        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
            SourceTabletId: 72075186233409547
            SplitBoundary {
                KeyPrefix {
                    Tuple { Optional { Uint32: 3000000000 } }
                }
            })");
        ui64 splitTxId = txId;

        WaitForSuppressed(runtime, suppressed, 2, defObserver);

        AsyncForceDropUnsafe(runtime, ++txId, describe.GetPathDescription().GetSelf().GetPathId());
        ui64 forceDropTxId = txId;

        for (auto& msg : suppressed) {
            runtime.Send(msg.Release());
        }
        suppressed.clear();

        env.TestWaitNotification(runtime, {splitTxId, forceDropTxId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets,
                                                   TTestTxConfig::FakeHiveTablets + 10));
    }

    Y_UNIT_TEST(CopyTableWithAlterConfig) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TLocalPathId firstTablePathId = GetNextLocalPathId(runtime, txId);
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                        )");
        env.TestWaitNotification(runtime, txId);

        // Cannot have multiple column families without StorageConfig
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                                 Name: "Table"
                                                 PartitionConfig {
                                                   ColumnFamilies {
                                                     Id: 1
                                                     ColumnCodec: ColumnCodecLZ4
                                                     ColumnCache: ColumnCacheNone
                                                     ColumnCacheMode: ColumnCacheModeRegular
                                                   }
                                                 }
                                             )", {NKikimrScheme::StatusInvalidParameter});

        // Cannot have multiple changes for the same column family 0
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                                 Name: "Table"
                                                 PartitionConfig {
                                                   ColumnFamilies {
                                                     Id: 0
                                                     ColumnCodec: ColumnCodecLZ4
                                                     ColumnCache: ColumnCacheNone
                                                     ColumnCacheMode: ColumnCacheModeRegular
                                                   }
                                                   ColumnFamilies {
                                                     Id: 0
                                                     ColumnCodec: ColumnCodecLZ4
                                                     ColumnCache: ColumnCacheNone
                                                     ColumnCacheMode: ColumnCacheModeRegular
                                                   }
                                                 }
                                             )", {NKikimrScheme::StatusInvalidParameter});

        // Cannot switch from legacy table to StorageConfig
        TestAlterTable(runtime, ++txId, "/MyRoot",
                       R"(
                       Name: "Table"
                       PartitionConfig {
                         ColumnFamilies {
                           Id: 0
                           ColumnCodec: ColumnCodecLZ4
                           ColumnCache: ColumnCacheNone
                           ColumnCacheMode: ColumnCacheModeRegular
                           StorageConfig {
                             SysLog {}
                             Log {}
                           }
                         }
                       })", {NKikimrScheme::StatusInvalidParameter});

        // Changing column family settings should be OK
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                                 Name: "Table"
                                                 PartitionConfig {
                                                   ColumnFamilies {
                                                     Id: 0
                                                     ColumnCodec: ColumnCodecLZ4
                                                     ColumnCache: ColumnCacheEver
                                                     ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                                                   }
                                                 }
                                             )");
        env.TestWaitNotification(runtime, txId);

        // Copying table with changed column family settings should be OK
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "CopyTable"
                            CopyFromTable: "/MyRoot/Table"
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecLZ4
                                ColumnCache: ColumnCacheOnce
                                ColumnCacheMode: ColumnCacheModeRegular
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        TestAlterSubDomain(runtime, ++txId,  "/",
                           "StoragePools { "
                           "  Name: \"pool-1\" "
                           "  Kind: \"pool-kind-1\" "
                           "} "
                           "StoragePools { "
                           "  Name: \"pool-2\" "
                           "  Kind: \"pool-kind-2\" "
                           "} "
                           "StoragePools { "
                           "  Name: \"name_USER_0_kind_hdd-1\" "
                           "  Kind: \"hdd-1\" "
                           "} "
                           "StoragePools { "
                           "  Name: \"name_USER_0_kind_hdd-2\" "
                           "  Kind: \"hdd-2\" "
                           "} "
                           "Name: \"MyRoot\"");
        env.TestWaitNotification(runtime, txId);

        // Copy table while changing StorageConfig is OK
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "CopyTable2"
                            CopyFromTable: "/MyRoot/Table"
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecLZ4
                                ColumnCache: ColumnCacheOnce
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {}
                                  Log {}
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        // Changing codecs doesn't change StorageConfig, so it's OK
        TestAlterTable(runtime, ++txId, "/MyRoot",
                       R"(
                       Name: "CopyTable2"
                       PartitionConfig {
                         ColumnFamilies {
                           Id: 0
                           ColumnCodec: ColumnCodecLZ4
                           ColumnCache: ColumnCacheNone
                           ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                         }
                       })");
        env.TestWaitNotification(runtime, txId);

        // Adding column families to StorageConfig based tables is OK
        TestAlterTable(runtime, ++txId, "/MyRoot",
                       R"(
                       Name: "CopyTable2"
                       Columns { Name: "Value"  Family: 1 }
                       PartitionConfig {
                         ColumnFamilies {
                           Id: 1
                           ColumnCodec: ColumnCodecLZ4
                           ColumnCache: ColumnCacheNone
                           ColumnCacheMode: ColumnCacheModeRegular
                         }
                       })");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "CopyTable3"
                            CopyFromTable: "/MyRoot/Table")");
        env.TestWaitNotification(runtime, txId);

        auto checker = [] (NKikimrSchemeOp::EColumnCache cacheType, NKikimrSchemeOp::EColumnCacheMode cacheMode, size_t families = 1) {
            return [=] (const NKikimrSchemeOp::TTableDescription& tableDescription) {
                auto partConfig = tableDescription.GetPartitionConfig();
                Cdbg << "-----------" << Endl << partConfig.DebugString() << "\n~~~~~~\n" << Endl;

                UNIT_ASSERT_VALUES_EQUAL(tableDescription.ColumnsSize(), 2);
                UNIT_ASSERT_VALUES_EQUAL(partConfig.ColumnFamiliesSize(), families);

                const auto& otherFamily = partConfig.GetColumnFamilies(0);
                UNIT_ASSERT_VALUES_EQUAL(otherFamily.GetId(), 0);
                UNIT_ASSERT_EQUAL(otherFamily.GetColumnCache(), cacheType);
                UNIT_ASSERT_EQUAL(otherFamily.GetColumnCacheMode(), cacheMode);

                UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(1).GetFamily(), families - 1);
            };
        };

        // /Root/Table
        for (ui64 tabletId : {TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+1, TTestTxConfig::FakeHiveTablets+2}) {
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, firstTablePathId);
            checker(NKikimrSchemeOp::EColumnCache::ColumnCacheEver, NKikimrSchemeOp::EColumnCacheMode::ColumnCacheModeTryKeepInMemory)(tableDescription);
        }

        // /Root/CopyTable
        for (ui64 tabletId : {TTestTxConfig::FakeHiveTablets+3, TTestTxConfig::FakeHiveTablets+4, TTestTxConfig::FakeHiveTablets+5}) {
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, firstTablePathId + 1);
            checker(NKikimrSchemeOp::EColumnCache::ColumnCacheOnce, NKikimrSchemeOp::EColumnCacheMode::ColumnCacheModeRegular)(tableDescription);
        }

        // /Root/CopyTable2
        for (ui64 tabletId : {TTestTxConfig::FakeHiveTablets+6, TTestTxConfig::FakeHiveTablets+7, TTestTxConfig::FakeHiveTablets+8}) {
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, firstTablePathId + 2);
            checker(NKikimrSchemeOp::EColumnCache::ColumnCacheNone, NKikimrSchemeOp::EColumnCacheMode::ColumnCacheModeTryKeepInMemory, 2)(tableDescription);
        }

        // /Root/CopyTable3
        for (ui64 tabletId : {TTestTxConfig::FakeHiveTablets+9, TTestTxConfig::FakeHiveTablets+10, TTestTxConfig::FakeHiveTablets+11}) {
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, firstTablePathId + 3);
            checker(NKikimrSchemeOp::EColumnCache::ColumnCacheEver, NKikimrSchemeOp::EColumnCacheMode::ColumnCacheModeTryKeepInMemory)(tableDescription);
        }

        auto descrChecker = [] (size_t families) {
            return [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                //Cerr << record.DebugString() << Endl;
                UNIT_ASSERT_EQUAL(record.GetStatus(), NKikimrScheme::StatusSuccess);
                UNIT_ASSERT_EQUAL(families, record.GetPathDescription().GetTable().GetPartitionConfig().ColumnFamiliesSize());
            };
        };

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {descrChecker(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/CopyTable", true),
                           {descrChecker(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/CopyTable2", true),
                           {descrChecker(2)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/CopyTable3", true),
                           {descrChecker(1)});
    }

    Y_UNIT_TEST(CopyTableOmitFollowers) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // create src table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "Value" Type: "Utf8"}
            KeyColumnNames: ["key"]
            PartitionConfig {
                FollowerCount: 1
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true), {
            NLs::Finished,
            NLs::IsTable,
            NLs::FollowerCount(1)
        });

        // simple copy table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CopyTable"
            CopyFromTable: "/MyRoot/Table"
            OmitFollowers: true
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/CopyTable", true), {
            NLs::Finished,
            NLs::IsTable,
            NLs::FollowerCount(0),
            NLs::CrossDataCenterFollowerCount(0),
            NLs::FollowerGroups({NKikimrHive::TFollowerGroup()})
        });

        // consistent copy table
        TestConsistentCopyTables(runtime, ++txId, "/", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table"
                DstPath: "/MyRoot/ConsistentCopyTable"
                OmitFollowers: true
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/ConsistentCopyTable", true), {
            NLs::Finished,
            NLs::IsTable,
            NLs::FollowerCount(0),
            NLs::CrossDataCenterFollowerCount(0),
            NLs::FollowerGroups({NKikimrHive::TFollowerGroup()})
        });
    }

    Y_UNIT_TEST(CopyTableForBackup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        bool splitStarted = false;
        THashSet<ui64> deletedShardIdxs; // used to sanity check at the end of the test

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TEvHive::EvDeleteTabletReply:
                for (const ui64 shardIdx : ev->Get<TEvHive::TEvDeleteTabletReply>()->Record.GetShardLocalIdx()) {
                    deletedShardIdxs.insert(shardIdx);
                }
                return TTestActorRuntime::EEventAction::PROCESS;

            case TEvDataShard::EvGetTableStats:
                splitStarted = true;
                return TTestActorRuntime::EEventAction::DROP; // prevent splitting

            default:
                return TTestActorRuntime::EEventAction::PROCESS;
            }
        });

        // these limits should have no effect on backup tables
        TSchemeLimits limits;
        limits.MaxPaths = 4;
        limits.MaxShards = 4;
        limits.MaxChildrenInDir = 4;
        SetSchemeshardSchemaLimits(runtime, limits);

        // create src table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
            PartitionConfig {
                PartitioningPolicy {
                    SizeToSplit: 100
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true), {
            NLs::IsBackupTable(false),
        });

        // simple copy table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CopyTable"
            CopyFromTable: "/MyRoot/Table"
            IsBackup: true
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/CopyTable", true), {
            NLs::IsBackupTable(true),
        });

        // cannot alter backup table
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CopyTable"
            DropColumns { Name: "value" }
        )", {NKikimrScheme::StatusSchemeError});

        // cannot add cdc stream to backup table
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "CopyTable"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )", {NKikimrScheme::StatusSchemeError});

        // cannot add sequence to backup table
        TestCreateSequence(runtime, ++txId, "/MyRoot/CopyTable", R"(
            Name: "Sequence"
        )", {NKikimrScheme::StatusSchemeError});

        // cannot add index to backup table
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/CopyTable", "Index", {"value"});
        env.TestWaitNotification(runtime, txId);
        {
            auto desc = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
            UNIT_ASSERT_EQUAL(desc.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        }

        // consistent copy table
        TestConsistentCopyTables(runtime, ++txId, "/", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table"
                DstPath: "/MyRoot/ConsistentCopyTable"
                IsBackup: true
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/ConsistentCopyTable", true), {
            NLs::IsBackupTable(true),
        });

        // write some data...
        for (ui32 i = 0; i < 100; ++i) {
            const auto query = Sprintf(R"(
                (
                    (let key '('('key (Uint32 '%u)) ) )
                    (let value '('('value (Utf8 'foobar)) ) )
                    (return (AsList (UpdateRow '__user__Table key value) ))
                )
            )", i);
            NKikimrMiniKQL::TResult result;
            TString err;
            const auto status = LocalMiniKQL(runtime, TTestTxConfig::FakeHiveTablets, query, result, err);
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);
        }

        // ... and wait for the split to start
        if (!splitStarted) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&splitStarted](IEventHandle&) {
                return splitStarted;
            });
            runtime.DispatchEvents(opts);
        }

        // negative tests

        // shards limit
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 4
        )", {NKikimrScheme::StatusResourceExhausted});

        // ok
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);

        // children limit
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table3"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
        )", {NKikimrScheme::StatusResourceExhausted});

        // ok
        TestCreateTable(runtime, ++txId, "/MyRoot/Dir", R"(
            Name: "Table3"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // paths limit
        TestCreateTable(runtime, ++txId, "/MyRoot/Dir", R"(
            Name: "Table4"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
        )", {NKikimrScheme::StatusResourceExhausted});

        // free quota
        TestDropTable(runtime, ++txId, "/MyRoot", "Table2");
        env.TestWaitNotification(runtime, txId);

        // ok
        TestCreateTable(runtime, ++txId, "/MyRoot/Dir", R"(
            Name: "Table4"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // reset limits to default
        SetSchemeshardSchemaLimits(runtime, TSchemeLimits());

        // cannot create new table with 'IsBackup'
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TableForBackup"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
            IsBackup: true
        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "TableForBackup"
              Columns { Name: "key" Type: "Uint32"}
              Columns { Name: "value" Type: "Utf8"}
              KeyColumnNames: ["key"]
              IsBackup: true
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue"
              KeyColumnNames: ["value"]
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        // cannot add 'IsBackup' property to existent table
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            IsBackup: true
        )", {NKikimrScheme::StatusInvalidParameter});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            IsBackup: true
            DropColumns { Name: "value" }
        )", {NKikimrScheme::StatusInvalidParameter});

        // cannot remove 'IsBackup' property from existent table
        AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(AlterTableRequest(++txId, "/MyRoot", R"(
            Name: "CopyTable"
            IsBackup: false
        )")));
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusInvalidParameter});

        AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(AlterTableRequest(++txId, "/MyRoot", R"(
            Name: "CopyTable"
            IsBackup: false
            DropColumns { Name: "value" }
        )")));
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusInvalidParameter});

        // sanity check

        // drop all tables
        TVector<ui64> dropTxIds;
        for (const auto& table : {"Table", "CopyTable", "ConsistentCopyTable"}) {
            TestDropTable(runtime, dropTxIds.emplace_back(++txId), "/MyRoot", table);
        }
        for (const auto& table : {"Table3", "Table4"}) {
            TestDropTable(runtime, dropTxIds.emplace_back(++txId), "/MyRoot/Dir", table);
        }
        // Table2 has already been dropped
        env.TestWaitNotification(runtime, dropTxIds);

        if (deletedShardIdxs.size() != 6) { // 6 tables with one shard each
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&deletedShardIdxs](IEventHandle&) {
                return deletedShardIdxs.size() == 6;
            });
            runtime.DispatchEvents(opts);
        }

        // ok
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(ConsistentCopyTablesForBackup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TSchemeLimits limits;
        limits.MaxConsistentCopyTargets = 1; // should not affect
        SetSchemeshardSchemaLimits(runtime, limits);

        // create two tables
        for (int i = 1; i <= 2; ++i) {
            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "Table%i"
                Columns { Name: "key" Type: "Uint32"}
                Columns { Name: "value" Type: "Utf8"}
                KeyColumnNames: ["key"]
            )", i));
            env.TestWaitNotification(runtime, txId);
        }

        // negative
        TestConsistentCopyTables(runtime, ++txId, "/", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table1"
                DstPath: "/MyRoot/CopyTable1"
            }
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table2"
                DstPath: "/MyRoot/CopyTable2"
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        // positive
        TestConsistentCopyTables(runtime, ++txId, "/", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table1"
                DstPath: "/MyRoot/CopyTable1"
                IsBackup: true
            }
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table2"
                DstPath: "/MyRoot/CopyTable2"
                IsBackup: true
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CopyIndexedTablesForBackup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint32"}
              Columns { Name: "value" Type: "Utf8"}
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable"), {
            NLs::IsBackupTable(false),
        });

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CopyTable"
            CopyFromTable: "/MyRoot/Table"
            IsBackup: true
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/CopyTable/Index/indexImplTable"), {
            NLs::IsBackupTable(true),
        });
    }

    Y_UNIT_TEST(CreateIndexedTablesForRestore) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint32"}
              Columns { Name: "value" Type: "Utf8"}
              KeyColumnNames: ["key"]
              IsRestore: true
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable"), {
            NLs::IsRestoreTable(true),
        });
    }

    Y_UNIT_TEST(CreateIndexedTableAfterBackup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TSchemeLimits limits;
        limits.MaxShards = 3; // for table + table + index
        SetSchemeshardSchemaLimits(runtime, limits);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
            PartitionConfig {
                PartitioningPolicy {
                    SizeToSplit: 100
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        for (int i = 1; i <= 2; ++i) {
            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "CopyTable%i"
                CopyFromTable: "/MyRoot/Table"
                IsBackup: true
            )", i));
            env.TestWaitNotification(runtime, txId);
        }

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key" Type: "Uint32"}
              Columns { Name: "value" Type: "Utf8"}
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue"
              KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CopyLockedTableForBackup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // create src table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32"}
            Columns { Name: "value" Type: "Utf8"}
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        THolder<IEventHandle> delayed;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvModifySchemeTransaction) {
                const auto& record = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->Record;
                if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexBuild) {
                    delayed.Reset(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        // build index
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "Sync", {"value"});
        const auto buildIndexId = txId;

        if (!delayed) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) {
                return bool(delayed);
            });
            runtime.DispatchEvents(opts);
        }

        // table is locked at this point
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CopyTable"
            CopyFromTable: "/MyRoot/Table"
        )", {NKikimrScheme::StatusMultipleModifications});

        // copy table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "CopyTable"
            CopyFromTable: "/MyRoot/Table"
            IsBackup: true
        )");
        env.TestWaitNotification(runtime, txId);

        runtime.SetObserverFunc(prevObserver);
        runtime.Send(delayed.Release(), 0, true);
        env.TestWaitNotification(runtime, buildIndexId);
    }

    Y_UNIT_TEST(AlterTableAndConcurrentSplit) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            UniformPartitionsCount: 3
                            PartitionConfig {
                              PartitioningPolicy {
                                MinPartitionsCount: 0
                              }
                              CompactionPolicy {
                                InMemSizeToSnapshot: 4194304
                                InMemStepsToSnapshot: 300
                                InMemForceStepsToSnapshot: 500
                                InMemForceSizeToSnapshot: 16777216
                                InMemCompactionBrokerQueue: 0
                                ReadAheadHiThreshold: 67108864
                                ReadAheadLoThreshold: 16777216
                                MinDataPageSize: 7168
                                SnapBrokerQueue: 0
                                Generation {
                                  GenerationId: 0
                                  SizeToCompact: 0
                                  CountToCompact: 8
                                  ForceCountToCompact: 8
                                  ForceSizeToCompact: 134217728
                                  CompactionBrokerQueue: 1
                                  KeepInCache: true
                                }
                            }}
                        )");
        env.TestWaitNotification(runtime, txId);

        // Write some data to the shards in order to prevent their deletion right after merge
        auto fnWriteRow = [&] (ui64 tabletId, ui32 key) {
            TString writeQuery = Sprintf(R"(
                (
                    (let key '( '('key (Uint32 '%u)) ) )
                    (let value '('('Value (Utf8 'aaaaaaaa)) ) )
                    (return (AsList (UpdateRow '__user__Table key value) ))
                )
            )", key);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL(err, "");
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);
        };
        fnWriteRow(TTestTxConfig::FakeHiveTablets, 0);
        fnWriteRow(TTestTxConfig::FakeHiveTablets+1, 0x80000000u);

        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
                                SourceTabletId: 72075186233409546
                                SourceTabletId: 72075186233409547
                            )");
        AsyncAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                ExecutorCacheSize: 12121212
                                CompactionPolicy {
                                    InMemSizeToSnapshot: 4194304
                                    InMemStepsToSnapshot: 300
                                    InMemForceStepsToSnapshot: 500
                                    InMemForceSizeToSnapshot: 16777216
                                    InMemCompactionBrokerQueue: 0
                                    ReadAheadHiThreshold: 67108864
                                    ReadAheadLoThreshold: 16777216
                                    MinDataPageSize: 7168
                                    SnapBrokerQueue: 0
                                    Generation {
                                      GenerationId: 0
                                      SizeToCompact: 0
                                      CountToCompact: 8
                                      ForceCountToCompact: 8
                                      ForceSizeToCompact: 134217728
                                      CompactionBrokerQueue: 1
                                      KeepInCache: true
                                    }
                                    Generation {
                                      GenerationId: 1
                                      SizeToCompact: 41943040
                                      CountToCompact: 5
                                      ForceCountToCompact: 8
                                      ForceSizeToCompact: 536870912
                                      CompactionBrokerQueue: 2
                                      KeepInCache: false
                                    }
                                 }
                            }
                        )");
        // New split must be rejected while CopyTable is in progress
        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
                                SourceTabletId: 72075186233409548
                                SplitBoundary {
                                    KeyPrefix {
                                        Tuple { Optional { Uint32: 300 } }
                                    }
                                }
                            )");
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId, txId-1, txId-2});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {NLs::PartitionCount(2)});

        NTabletFlatScheme::TSchemeChanges scheme;
        TString errStr;

        // Check local scheme on datashards
        LocalSchemeTx(runtime, TTestTxConfig::FakeHiveTablets, "", true, scheme, errStr);
        UNIT_ASSERT_VALUES_EQUAL(errStr, "");
        UNIT_ASSERT_C(!ToString(scheme).Contains("ExecutorCacheSize: 12121212"), "Old shard must not participate in ALTER");

        LocalSchemeTx(runtime, TTestTxConfig::FakeHiveTablets+1, "", true, scheme, errStr);
        UNIT_ASSERT_VALUES_EQUAL(errStr, "");
        UNIT_ASSERT_C(!ToString(scheme).Contains("ExecutorCacheSize: 12121212"), "Old shard must not participate in ALTER");

        LocalSchemeTx(runtime, TTestTxConfig::FakeHiveTablets+2, "", true, scheme, errStr);
        UNIT_ASSERT_VALUES_EQUAL(errStr, "");
        UNIT_ASSERT_STRING_CONTAINS_C(ToString(scheme), "ExecutorCacheSize: 12121212", "New shard must participate in ALTER");
        {
            // Read user table schema from new shard;
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, TTestTxConfig::FakeHiveTablets+2, R"(
                                    (
                                        (let range '('('Tid (Uint64 '0) (Void))))
                                        (let select '('LocalTid 'Schema))
                                        (let options '('('ItemsLimit (Uint64 '1))) )
                                        (let result (SelectRange 'UserTables range select options))
                                        (return (AsList (SetResult 'TableInfo result) ))
                                    )
                )", result, err);
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL(err, "");
//            Cerr << result << Endl;
            //  Value { Struct { Optional { Struct { List { Struct { Optional { Uint32: 1001 } } Struct { Optional { Bytes: ".." } } } } } } }
            ui32 localTid = result.GetValue().GetStruct(0).GetOptional().GetStruct(0).GetList(0).GetStruct(0).GetOptional().GetUint32();
            TString schemaStr = result.GetValue().GetStruct(0).GetOptional().GetStruct(0).GetList(0).GetStruct(1).GetOptional().GetBytes();
            UNIT_ASSERT_VALUES_EQUAL(localTid, 1001);
            UNIT_ASSERT(!schemaStr.empty());
            NKikimrSchemeOp::TTableDescription tableDescr;
            bool ok = tableDescr.ParseFromArray(schemaStr.data(), schemaStr.size());
            UNIT_ASSERT(ok);
//            Cerr << tableDescr << Endl;
            UNIT_ASSERT_VALUES_EQUAL(tableDescr.GetPartitionConfig().GetExecutorCacheSize(), 12121212);
            UNIT_ASSERT_VALUES_EQUAL(tableDescr.GetPartitionConfig().GetCompactionPolicy().GenerationSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(tableDescr.GetPartitionConfig().GetCompactionPolicy().GetGeneration(1).GetForceSizeToCompact(), 536870912);
        }

        LocalSchemeTx(runtime, TTestTxConfig::FakeHiveTablets+3, "", true, scheme, errStr);
        UNIT_ASSERT_VALUES_EQUAL(errStr, "");
        UNIT_ASSERT_STRING_CONTAINS_C(ToString(scheme), "ExecutorCacheSize: 12121212", "Non-splitted shard must participate in ALTER");

        // Drop the table and wait for everything to be cleaned up
        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+10));
    }

    Y_UNIT_TEST(DropTableAndConcurrentSplit) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            UniformPartitionsCount: 3
                            PartitionConfig {
                                PartitioningPolicy {
                                    MinPartitionsCount: 0
                                }
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
                                SourceTabletId: 72075186233409547
                                SourceTabletId: 72075186233409548
                            )");
        AsyncDropTable(runtime, ++txId, "/MyRoot", "Table");
        // New split must be rejected while DropTable is in progress
        AsyncSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
                                SourceTabletId: 72075186233409549
                                SplitBoundary {
                                    KeyPrefix {
                                        Tuple { Optional { Uint32: 300 } }
                                    }
                                }
                            )");
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId, txId-1, txId-2});

        // Wait for everything to be cleaned up
        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+10));
    }

    Y_UNIT_TEST(AlterTable) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TSet<TString> cols = {"key1", "key2", "value"};
        TSet<TString> keyCol = {"key1", "key2"};
        TSet<TString> dropCols;

        TestCreateTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "key2"   Type: "Uint32"}
                    Columns { Name: "key1"   Type: "Uint64"}
                    Columns { Name: "value"  Type: "Utf8"}
                    KeyColumnNames: ["key1", "key2"]
                )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        Cdbg << "AlterTable: add column" << Endl;
        cols.insert("add_1");
        cols.insert("add_2");
        cols.insert("add_50");
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "add_1"  Type: "Uint32"}
                    Columns { Name: "add_2"  Type: "Uint64"}
                    Columns { Name: "add_50" Type: "Utf8" Id: 100500}
                )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        Cdbg << "AlterTable: add existed column" << Endl;
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" Columns { Name: "value"  Type: "Utf8"})",
                {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" Columns { Name: "add_1"  Type: "Uint64"})",
                {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        Cdbg << "AlterTable: add wrong column" << Endl;
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" Columns { Name: "кокошник" Type: "Utf8"})",
                {NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" Columns { Name: "name with spaces" Type: "Uint64"})",
                {NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" Columns { Name: "\x10xyz" Type: "Uint64"})",
                {NKikimrScheme::StatusInvalidParameter});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        Cdbg << "AlterTable: add column ignores id" << Endl;
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" Columns { Name: "add_100" Type: "Utf8" Id: 1 })");
        cols.insert("add_100");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        Cdbg << "AlterTable: drop column" << Endl;
        cols.erase("value");
        cols.erase("add_2");
        dropCols.insert("value");
        dropCols.insert("add_2");
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" DropColumns { Name: "value" } DropColumns { Name: "add_2" })");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        Cdbg << "AlterTable: drop column ignores id" << Endl;
        dropCols.insert("add_100");
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" DropColumns { Name: "add_100" Id: 500100 })");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        Cdbg << "AlterTable: drop dropped column" << Endl;
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" DropColumns { Name: "add_2"})",
                {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        Cdbg << "AlterTable: drop key column" << Endl;
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" DropColumns { Name: "key1" })",
                {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        Cdbg << "AlterTable: drop without column name " << Endl;
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table" DropColumns { Id: 3 })",
                {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        Cdbg << "AlterTable: add + drop different column" << Endl;
        cols.insert("add_3");
        dropCols.insert("add_1");
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "add_3"  Type: "Uint32" }
                    DropColumns { Name: "add_1" }
                )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        Cdbg << "AlterTable: add + drop same column (exist)" << Endl;
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "add_3"  Type: "Uint32"}
                    DropColumns { Name: "add_3" }
                )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        Cdbg << "AlterTable: add + drop same column (not exist)" << Endl;
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "add_4"  Type: "Uint32"}
                    DropColumns { Name: "add_4" }
                )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});
    }

    Y_UNIT_TEST(MultiColumnStatistics) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto checkMultiColumnStatistics = [](const TSet<TString>& expectedNames) {
            return [expectedNames](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                const auto& table = record.GetPathDescription().GetTable();
                TSet<TString> names;
                for (const auto& stat : table.GetMultiColumnStatistics()) {
                    names.insert(stat.GetName());
                    // column names must be resolved to ids on persist
                    UNIT_ASSERT_VALUES_EQUAL(stat.ColumnNamesSize(), stat.ColumnIdsSize());
                    UNIT_ASSERT(stat.ColumnNamesSize() > 0);
                    UNIT_ASSERT(stat.TypesSize() > 0);
                    for (const auto type : stat.GetTypes()) {
                        UNIT_ASSERT_EQUAL(
                            static_cast<NKikimrSchemeOp::EMultiColumnStatisticsType>(type),
                            NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH);
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(names, expectedNames);
            };
        };

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "a"   Type: "Uint64" }
            Columns { Name: "b"   Type: "Utf8" }
            KeyColumnNames: ["key"]
            MultiColumnStatistics { Name: "s1" ColumnNames: "a" ColumnNames: "b" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/StatsTable"),
            {NLs::PathExist, NLs::Finished, checkMultiColumnStatistics({"s1"})});

        // MultiColumnStatistics must survive a SchemeShard restart (persist -> load round-trip).
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePath(runtime, "/MyRoot/StatsTable"),
            {NLs::PathExist, NLs::Finished, checkMultiColumnStatistics({"s1"})});

        // ADD STATISTICS
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTable"
            MultiColumnStatistics { Name: "s2" ColumnNames: "a" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/StatsTable"),
            {NLs::PathExist, NLs::Finished, checkMultiColumnStatistics({"s1", "s2"})});

        // DROP STATISTICS
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTable"
            DropMultiColumnStatistics: "s2"
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/StatsTable"),
            {NLs::PathExist, NLs::Finished, checkMultiColumnStatistics({"s1"})});

        // Validation: referencing an unknown column must fail.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTable"
            MultiColumnStatistics { Name: "bad" ColumnNames: "missing" Types: COUNT_MIN_SKETCH }
        )", {NKikimrScheme::StatusInvalidParameter});

        // Validation: duplicate statistics name must fail.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTable"
            MultiColumnStatistics { Name: "s1" ColumnNames: "a" Types: COUNT_MIN_SKETCH }
        )", {NKikimrScheme::StatusInvalidParameter});

        // Validation: dropping a non-existent statistics must fail.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTable"
            DropMultiColumnStatistics: "nope"
        )", {NKikimrScheme::StatusInvalidParameter});

        // A newly declared statistic must resolve against the resulting columns.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTable"
            DropColumns { Name: "a" }
            MultiColumnStatistics { Name: "orphan" ColumnNames: "a" }
        )", {{NKikimrScheme::StatusInvalidParameter, "Undefined column: a"}});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/StatsTable"),
            {NLs::CheckColumns("StatsTable", {"key", "a", "b"}, {}, {"key"}, true), checkMultiColumnStatistics({"s1"})});

        // The old definition of s1 disappears with a. Its name is free for a new definition.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTable"
            DropColumns { Name: "a" }
            MultiColumnStatistics { Name: "s1" ColumnNames: "b" Types: COUNT_MIN_SKETCH }
        )");
        env.TestWaitNotification(runtime, txId);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePath(runtime, "/MyRoot/StatsTable"), {
            NLs::CheckColumns("StatsTable", {"key", "a", "b"}, {"a"}, {"key"}, true),
            checkMultiColumnStatistics({"s1"}),
            NLs::CheckMultiColumnStatistics("s1", {"b"}, {NKikimrSchemeOp::COUNT_MIN_SKETCH}),
        });
    }

    Y_UNIT_TEST(MultiColumnStatisticsWithoutTypesMeansAllTypes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto checkMultiColumnStatistics = [](const TString& expectedName) {
            return [expectedName](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                const auto& table = record.GetPathDescription().GetTable();
                UNIT_ASSERT_VALUES_EQUAL(table.MultiColumnStatisticsSize(), 1);
                const auto& stat = table.GetMultiColumnStatistics(0);
                UNIT_ASSERT_VALUES_EQUAL(stat.GetName(), expectedName);
                UNIT_ASSERT_VALUES_EQUAL(stat.TypesSize(), 0);
            };
        };

        // CREATE TABLE: MultiColumnStatistics entry with no Types.
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTableNoTypes"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "a"   Type: "Uint64" }
            KeyColumnNames: ["key"]
            MultiColumnStatistics { Name: "s1" ColumnNames: "a" }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/StatsTableNoTypes"),
            {NLs::PathExist, NLs::Finished, checkMultiColumnStatistics("s1")});

        // ALTER TABLE ADD STATISTICS: also with no Types.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTableNoTypes"
            DropMultiColumnStatistics: "s1"
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "StatsTableNoTypes"
            MultiColumnStatistics { Name: "s2" ColumnNames: "a" }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/StatsTableNoTypes"),
            {NLs::PathExist, NLs::Finished, checkMultiColumnStatistics("s2")});
    }

    Y_UNIT_TEST(MultiColumnStatisticsEqHeightHistogram) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "EqHeightTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "a"   Type: "Uint64" }
            Columns { Name: "b"   Type: "Utf8" }
            KeyColumnNames: ["key"]
            MultiColumnStatistics { Name: "h1" ColumnNames: "a" ColumnNames: "b" Types: EQ_HEIGHT_HISTOGRAM }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/EqHeightTable"),
            {NLs::PathExist, NLs::Finished,
             NLs::CheckMultiColumnStatistics("h1", {"a", "b"},
                 {NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM})});

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePath(runtime, "/MyRoot/EqHeightTable"),
            {NLs::PathExist, NLs::Finished,
             NLs::CheckMultiColumnStatistics("h1", {"a", "b"},
                 {NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM})});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "EqHeightTable"
            MultiColumnStatistics { Name: "h2" ColumnNames: "a" Types: EQ_HEIGHT_HISTOGRAM }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/EqHeightTable"),
            {NLs::PathExist, NLs::Finished,
             NLs::CheckMultiColumnStatistics("h1", {"a", "b"},
                 {NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM}),
             NLs::CheckMultiColumnStatistics("h2", {"a"},
                 {NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM})});
    }

    Y_UNIT_TEST(MultiColumnStatisticsEqHeightHistogramRejectsJson) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "EqHeightJsonTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "js"  Type: "Json" }
            KeyColumnNames: ["key"]
            MultiColumnStatistics { Name: "h1" ColumnNames: "js" Types: EQ_HEIGHT_HISTOGRAM }
        )", {NKikimrScheme::StatusSchemeError});

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "EqHeightJsonTable"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "js"  Type: "Json" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "EqHeightJsonTable"
            MultiColumnStatistics { Name: "h1" ColumnNames: "js" Types: EQ_HEIGHT_HISTOGRAM }
        )", {NKikimrScheme::StatusInvalidParameter});
    }

    Y_UNIT_TEST(AlterTableDropColumnReCreateSplit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "key"    Type: "Uint32"}
                    Columns { Name: "col1"   Type: "Uint32"}
                    Columns { Name: "col2"   Type: "Uint32"}
                    KeyColumnNames: ["key"]
                )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    DropColumns { Name: "col1" }
                )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "col1"   Type: "Utf8"}
                )");
        env.TestWaitNotification(runtime, txId);

        TestSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
                                SourceTabletId: 72075186233409546
                                SplitBoundary {
                                    KeyPrefix {
                                        Tuple { Optional { Uint32: 3000000000 } }
                                    }
                                })");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterTableDropColumnSplitThenReCreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "key"    Type: "Uint32"}
                    Columns { Name: "col1"   Type: "Uint32"}
                    Columns { Name: "col2"   Type: "Uint32"}
                    KeyColumnNames: ["key"]
                )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    DropColumns { Name: "col1" }
                )");
        env.TestWaitNotification(runtime, txId);

        TestSplitTable(runtime, ++txId, "/MyRoot/Table", R"(
                                SourceTabletId: 72075186233409546
                                SplitBoundary {
                                    KeyPrefix {
                                        Tuple { Optional { Uint32: 3000000000 } }
                                    }
                                })");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "col1"   Type: "Utf8"}
                )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterTableKeyColumns) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TSet<TString> cols = {"key1", "value"};
        TSet<TString> keyCol = {"key1"};
        TSet<TString> dropCols;

        TestCreateTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "key1" Type: "Uint64" }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: ["key1"]
                )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        Cdbg << "AlterTable: add key column (errors)" << Endl;
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "key2" Type: "Uint32" }
                    KeyColumnNames: ["key2", "key1"]
                )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "key1" Type: "Uint64" }
                    KeyColumnNames: ["key1", "key1"]
                )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "some" Type: "Uint32" }
                    KeyColumnNames: ["key1", "value"]
                )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    KeyColumnNames: ["key1"]
                )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "key2" Type: "Uint32" }
                    KeyColumnNames: ["key1", "key2"]
                    PartitionConfig { ChannelProfileId: 1 }
                )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        Cdbg << "AlterTable: add key column" << Endl;
        cols.insert("key2");
        keyCol.insert("key2");
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "key2" Type: "Uint32" }
                    KeyColumnNames: ["key1", "key2"]
                )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        cols.insert("key3");
        cols.insert("value2");
        keyCol.insert("key3");
        dropCols.insert("value");
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "key3"  Type: "Utf8"}
                    Columns { Name: "value2"  Type: "Utf8"}
                    DropColumns { Name: "value" }
                    KeyColumnNames: ["key1", "key2", "key3"]
                )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        cols.insert("value3");
        dropCols.insert("value");
        TestAlterTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "value3"  Type: "Utf8"}
                    KeyColumnNames: ["key1", "key2", "key3"]
                )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});
    }

    Y_UNIT_TEST(AlterTableById) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TSet<TString> cols = {"key1", "key2", "value"};
        TSet<TString> keyCol = {"key1", "key2"};
        TSet<TString> dropCols;

        TestCreateTable(runtime, ++txId, "/MyRoot",
                R"(Name: "Table"
                    Columns { Name: "key2"   Type: "Uint32" }
                    Columns { Name: "key1"   Type: "Uint64" }
                    Columns { Name: "value"  Type: "Utf8" }
                    KeyColumnNames: ["key1", "key2"]
                )");
        env.TestWaitNotification(runtime, txId);

        const auto describeResult = DescribePath(runtime, "/MyRoot/Table");
        const auto tablePathId = describeResult.GetPathId();
        TestDescribeResult(describeResult, {NLs::CheckColumns("Table", cols, dropCols, keyCol)});
        TStringBuilder schema;
        schema << "Id_Deprecated: " << tablePathId << Endl <<
            R"(Columns { Name: "add_1"  Type: "Uint32"})" << Endl <<
            R"(Columns { Name: "add_2"  Type: "Uint64"})";

        // An index alter must not fall back to applying just the columns by Id_Deprecated.
        auto* request = AlterTableRequest(++txId, "not used", schema);
        auto* index = request->Record.MutableTransaction(0)->MutableAlterTableIndex();
        index->SetName("idx");
        index->MutableBloomFilterDescription()->SetFalsePositiveProbability(0.5);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusInvalidParameter);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});

        cols.insert("add_1");
        cols.insert("add_2");
        TestAlterTable(runtime, ++txId, "not used", schema);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::CheckColumns("Table", cols, dropCols, keyCol)});
    }

    Y_UNIT_TEST(AlterTableConfig) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key2"   Type: "Uint32"}
                            Columns { Name: "key1"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key1", "key2"]
                            PartitionConfig {
                                TxReadSizeLimit: 100
                                ExecutorCacheSize: 42
                                ChannelProfileId: 1
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        const auto describeResult = DescribePath(runtime, "/MyRoot/Table");
        const auto tablePathId = describeResult.GetPathId();

        ui64 datashardTabletId = TTestTxConfig::FakeHiveTablets;
        UNIT_ASSERT_VALUES_EQUAL(GetTxReadSizeLimit(runtime, datashardTabletId), 100);
        UNIT_ASSERT_VALUES_EQUAL(GetExecutorCacheSize(runtime, datashardTabletId), 42);

        { // ChannelProfileId
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, datashardTabletId, tablePathId);
            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetPartitionConfig().GetChannelProfileId(), 1);
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                TxReadSizeLimit: 2000
                            }
                       )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(GetTxReadSizeLimit(runtime, datashardTabletId), 2000);
        UNIT_ASSERT_VALUES_EQUAL(GetExecutorCacheSize(runtime, datashardTabletId), 42);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "add_2"  Type: "Uint64"}
                            PartitionConfig {
                                ExecutorCacheSize: 100500
                            }
                       )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(GetTxReadSizeLimit(runtime, datashardTabletId), 2000);
        UNIT_ASSERT_VALUES_EQUAL(GetExecutorCacheSize(runtime, datashardTabletId), 100500);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            DropColumns { Name: "add_2" }
                            PartitionConfig {
                                TxReadSizeLimit: 1000
                            }
                       )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(GetTxReadSizeLimit(runtime, datashardTabletId), 1000);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                    Name: "Table"
                    Columns { Name: "add_1" Type: "Uint64" }
                    DropColumns { Name: "value" }
                    PartitionConfig {
                        PipelineConfig {
                            NumActiveTx: 8
                            EnableOutOfOrder: 1
                        }
                    }
                )");

        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table"
                Columns { Name: "noPartConfig"  Type: "Uint64"}
            )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table"
                PartitionConfig {
                    CrossDataCenterFollowerCount: 1
                }
            )");

        env.TestWaitNotification(runtime, txId);

        { // ChannelProfileId
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, datashardTabletId, tablePathId);
            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetPartitionConfig().GetChannelProfileId(), 1);
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table"
                PartitionConfig {
                    ChannelProfileId: 0
                }
            )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table"
                PartitionConfig {
                    DisableStatisticsCalculation: true
                }
            )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(GetStatDisabled(runtime, datashardTabletId), 1);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table"
                PartitionConfig {
                    DisableStatisticsCalculation: false
                }
            )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(GetStatDisabled(runtime, datashardTabletId), 0);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(11)});
    }

    Y_UNIT_TEST(NamedTiersSurviveAlterAndReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableDataTiering(true);
        flags.SetEnableRowTableZstdCompression(true);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" FamilyName: "archive" }
            KeyColumnNames: ["key"]
            PartitionConfig {
                ColumnFamilies { Id: 0 StorageConfig {
                    SysLog { PreferredPoolKind: "pool-kind-1" }
                    Log { PreferredPoolKind: "pool-kind-1" }
                    Data { PreferredPoolKind: "pool-kind-1" }
                } }
                ColumnFamilies { Name: "archive" }
                Tiers { Family { Name: "default" ColumnCodec: ColumnCodecLZ4 } }
                Tiers {
                    Family {
                        Name: "archive" ColumnCodec: ColumnCodecZSTD ColumnCodecLevel: 4
                        ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                        StorageConfig {
                            Data { PreferredPoolKind: "pool-kind-2" AllowOtherKinds: false }
                            External { PreferredPoolKind: "pool-kind-2" AllowOtherKinds: false }
                        }
                        KeyIndexInDescriptor: true GroupIndexesInDescriptor: false
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto created = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& config = created.GetPathDescription().GetTable().GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.TiersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetTiers(0).GetFamily().GetName(), "archive");
        const ui32 archiveId = config.GetTiers(0).GetFamily().GetId();
        UNIT_ASSERT_UNEQUAL(archiveId, 0u);
        const auto shards = GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
        const auto hotPolicy = runtime.GetAppData().DomainsInfo->GetDefaultUserTablePolicy();

        const auto check = [&](i32 level, size_t expectedFamilies) {
            const auto described = DescribePath(runtime, "/MyRoot/Table", true);
            const auto& current = described.GetPathDescription().GetTable().GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(current.TiersSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(current.ColumnFamiliesSize(), expectedFamilies);
            const auto& tier = current.GetTiers(0).GetFamily();
            UNIT_ASSERT(tier.GetIsNamedTier());
            UNIT_ASSERT_VALUES_EQUAL(tier.GetId(), archiveId);
            UNIT_ASSERT_VALUES_EQUAL(tier.GetName(), "archive");
            UNIT_ASSERT_EQUAL(tier.GetColumnCodec(), NKikimrSchemeOp::ColumnCodecZSTD);
            UNIT_ASSERT_VALUES_EQUAL(tier.GetColumnCodecLevel(), level);
            UNIT_ASSERT_EQUAL(tier.GetColumnCacheMode(), NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
            UNIT_ASSERT_VALUES_EQUAL(tier.GetStorageConfig().GetData().GetPreferredPoolKind(), "pool-kind-2");
            UNIT_ASSERT(!tier.GetStorageConfig().GetData().GetAllowOtherKinds());
            UNIT_ASSERT_VALUES_EQUAL(tier.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "pool-kind-2");
            UNIT_ASSERT(!tier.GetStorageConfig().GetExternal().GetAllowOtherKinds());
            UNIT_ASSERT(!tier.GetGroupIndexesInDescriptor());
            for (const auto& family : current.GetColumnFamilies()) {
                UNIT_ASSERT_UNEQUAL(family.GetId(), archiveId);
                UNIT_ASSERT(!family.GetKeyIndexInDescriptor());
                UNIT_ASSERT(!family.GetGroupIndexesInDescriptor());
                if (family.GetId() == 0) {
                    UNIT_ASSERT_EQUAL(family.GetColumnCodec(), NKikimrSchemeOp::ColumnCodecLZ4);
                }
            }

            const NLocalDb::TCompactionPolicy policy(current.GetCompactionPolicy());
            UNIT_ASSERT_VALUES_EQUAL(policy.Generations.size(), hotPolicy->Generations.size() + 1);
            for (size_t i = 0; i < hotPolicy->Generations.size(); ++i) {
                UNIT_ASSERT(policy.Generations[i] == hotPolicy->Generations[i]);
            }
            UNIT_ASSERT_VALUES_EQUAL(policy.Generations.back().TierId.value_or(0), archiveId);
            const auto localPolicy = GetCompactionPolicy(runtime, shards.front(), 1001);
            UNIT_ASSERT(localPolicy->Generations == policy.Generations);

            const auto local = GetDatashardSchema(runtime, shards.front(), described.GetPathId());
            const auto& families = local.GetPartitionConfig().GetColumnFamilies();
            const auto* primary = FindIfPtr(families, [](const auto& family) { return family.GetId() == 0; });
            const auto* archive = FindIfPtr(families, [=](const auto& family) { return family.GetId() == archiveId; });
            UNIT_ASSERT(primary && archive);
            UNIT_ASSERT(archive->GetIsNamedTier());
            const auto* ordinary = FindIfPtr(families, [](const auto& family) { return family.GetName() == "archive"; });
            UNIT_ASSERT(ordinary && !ordinary->GetIsNamedTier());
            UNIT_ASSERT_UNEQUAL(ordinary->GetId(), archiveId);
            UNIT_ASSERT_EQUAL(primary->GetColumnCodec(), NKikimrSchemeOp::ColumnCodecLZ4);
            for (const auto& family : families) {
                if (family.GetId() != archiveId) {
                    UNIT_ASSERT(!family.GetKeyIndexInDescriptor());
                    UNIT_ASSERT(!family.GetGroupIndexesInDescriptor());
                }
            }
            UNIT_ASSERT_UNEQUAL(archive->GetRoom(), primary->GetRoom());
            UNIT_ASSERT_EQUAL(archive->GetColumnCodec(), NKikimrSchemeOp::ColumnCodecZSTD);
            UNIT_ASSERT_VALUES_EQUAL(archive->GetColumnCodecLevel(), level);
            UNIT_ASSERT_EQUAL(archive->GetColumnCacheMode(), NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
            UNIT_ASSERT(archive->GetKeyIndexInDescriptor());
            UNIT_ASSERT(!archive->GetGroupIndexesInDescriptor());
            for (const auto& column : local.GetColumns()) {
                UNIT_ASSERT_UNEQUAL(column.GetFamily(), archiveId);
            }
        };
        check(4, 2);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig {
                Tiers { Family { Name: "archive" ColumnCodecLevel: 7 } }
                Tiers { Family { Id: 0 KeyIndexInDescriptor: false GroupIndexesInDescriptor: false } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        check(7, 2);

        TestAlterTable(runtime, ++txId, "/MyRoot",
            TStringBuilder() << R"(Name: "Table" Columns { Name: "invalid" Type: "Utf8" Family: )" << archiveId << " }",
            {NKikimrScheme::StatusInvalidParameter});

        flags.SetEnableDataTiering(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "extra" Type: "Utf8" FamilyName: "extra_family" }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        RebootTablet(runtime, shards.front(), sender);
        check(7, 3);
    }

    Y_UNIT_TEST(DefaultTierRejectsIndexesInDescriptor) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataTiering(true);
        ui64 txId = 100;
        const TStringBuf schema = R"(Columns { Name: "key" Type: "Uint64" } KeyColumnNames: ["key"])";
        TestCreateTable(runtime, ++txId, "/MyRoot",
            TStringBuilder() << R"(Name: "Table" )" << schema << R"( PartitionConfig {
                ColumnFamilies { Id: 0 KeyIndexInDescriptor: false GroupIndexesInDescriptor: false
                    StorageConfig {
                        SysLog { PreferredPoolKind: "pool-kind-1" }
                        Log { PreferredPoolKind: "pool-kind-1" }
                        Data { PreferredPoolKind: "pool-kind-1" }
                    }
                }
                ColumnFamilies { Id: 7 Name: "payload" KeyIndexInDescriptor: false GroupIndexesInDescriptor: false }
            })");
        env.TestWaitNotification(runtime, txId);

        const auto reject = [&](const TString& createSetting, const TString& alterSetting) {
            TestCreateTable(runtime, ++txId, "/MyRoot",
                TStringBuilder() << R"(Name: "Invalid" )" << schema << " PartitionConfig { " << createSetting << " }",
                {{NKikimrScheme::StatusInvalidParameter, "must be false for the default tier"}});
            TestAlterTable(runtime, ++txId, "/MyRoot",
                TStringBuilder() << R"(Name: "Table" PartitionConfig { )" << alterSetting << " }",
                {{NKikimrScheme::StatusInvalidParameter, "must be false for the default tier"}});
        };
        for (const char* setting : {"KeyIndexInDescriptor: true", "GroupIndexesInDescriptor: true"}) {
            const TString family = TStringBuilder() << "ColumnFamilies { Id: 0 " << setting << " }";
            reject(family, family);
            const TString payload = TStringBuilder() << R"(ColumnFamilies { Name: "payload" )" << setting << " }";
            reject(TStringBuilder() << "ColumnFamilies { Id: 0 StorageConfig {} } " << payload, payload);
            reject(TStringBuilder() << R"(Tiers { Family { Name: "default" )" << setting << " } }",
                TStringBuilder() << "Tiers { Family { Id: 0 " << setting << " } }");
        }
    }

    Y_UNIT_TEST(NamedTiersShareStorageWithoutSharingGenerations) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataTiering(true);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
            PartitionConfig {
                ColumnFamilies { Id: 0 StorageConfig {
                    SysLog { PreferredPoolKind: "pool-kind-1" }
                    Log { PreferredPoolKind: "pool-kind-1" }
                    Data { PreferredPoolKind: "pool-kind-1" }
                } }
                Tiers {
                    Family {
                        Name: "warm" Id: 42
                        StorageConfig {
                            Data { PreferredPoolKind: "pool-kind-2" }
                            External { PreferredPoolKind: "pool-kind-2" }
                        }
                    }
                }
                CompactionPolicy {
                    Generation {
                        GenerationId: 0
                        SizeToCompact: 16777216 ForceSizeToCompact: 268435456
                    }
                    Generation {
                        GenerationId: 1 TierId: 42 CountToCompact: 9
                        SizeToCompact: 16777216 ForceSizeToCompact: 268435456
                    }
                    Generation {
                        GenerationId: 2 TierId: 42 CountToCompact: 13
                        SizeToCompact: 16777216 ForceSizeToCompact: 268435456
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto shards = GetTableShards(runtime, TTestTxConfig::SchemeShard, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
        const auto initial = GetCompactionPolicy(runtime, shards.front(), 1001);
        UNIT_ASSERT_VALUES_EQUAL(initial->Generations.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(initial->Generations[0].TierId.value_or(0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(initial->Generations[1].TierId.value_or(0), 42u);
        UNIT_ASSERT_VALUES_EQUAL(initial->Generations[1].CountToCompact, 9u);
        UNIT_ASSERT_VALUES_EQUAL(initial->Generations[2].TierId.value_or(0), 42u);
        UNIT_ASSERT_VALUES_EQUAL(initial->Generations[2].CountToCompact, 13u);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" PartitionConfig {
                Tiers {
                    Family {
                        Name: "cold" Id: 7
                        StorageConfig {
                            Data { PreferredPoolKind: "pool-kind-2" }
                            External { PreferredPoolKind: "pool-kind-2" }
                        }
                        KeyIndexInDescriptor: false GroupIndexesInDescriptor: false
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto policy = GetCompactionPolicy(runtime, shards.front(), 1001);
        UNIT_ASSERT_VALUES_EQUAL(policy->Generations.size(), 4);
        for (size_t i = 0; i < initial->Generations.size(); ++i) {
            UNIT_ASSERT(policy->Generations[i] == initial->Generations[i]);
        }
        UNIT_ASSERT_VALUES_EQUAL(policy->Generations.back().TierId.value_or(0), 7u);
        UNIT_ASSERT_VALUES_EQUAL(policy->Generations.back().CountToCompact, 13u);

        const auto path = DescribePath(runtime, "/MyRoot/Table");
        const auto local = GetDatashardSchema(runtime, shards.front(), path.GetPathId());
        const auto& config = local.GetPartitionConfig();
        const auto* warm = FindIfPtr(config.GetColumnFamilies(), [](const auto& f) { return f.GetId() == 42; });
        const auto* cold = FindIfPtr(config.GetColumnFamilies(), [](const auto& f) { return f.GetId() == 7; });
        UNIT_ASSERT(warm && cold);
        UNIT_ASSERT_UNEQUAL(warm->GetRoom(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(warm->GetRoom(), cold->GetRoom());
        UNIT_ASSERT_VALUES_EQUAL(config.StorageRoomsSize(), 2);
        UNIT_ASSERT(warm->GetKeyIndexInDescriptor() && warm->GetGroupIndexesInDescriptor());
        UNIT_ASSERT(!cold->GetKeyIndexInDescriptor() && !cold->GetGroupIndexesInDescriptor());
    }

    Y_UNIT_TEST(NamedTiersAddOrUpdateByNameAndId) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& flags = runtime.GetAppData().FeatureFlags;
        ui64 txId = 100;
        const TString table = R"(
            Name: "Table" Columns { Name: "key" Type: "Uint64" } KeyColumnNames: ["key"]
            PartitionConfig { Tiers { Family { Name: "archive" Id: 42 } } }
        )";
        flags.SetEnableDataTiering(false);
        TestCreateTable(runtime, ++txId, "/MyRoot", table, {NKikimrScheme::StatusInvalidParameter});
        flags.SetEnableDataTiering(true);
        TestCreateTable(runtime, ++txId, "/MyRoot", table);
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" PartitionConfig {
                Tiers { Family { Name: "archive" ColumnCodec: ColumnCodecLZ4 GroupIndexesInDescriptor: false } }
                Tiers { Family { Name: "cold" Id: 7 } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" PartitionConfig {
                Tiers { Family { Id: 42 ColumnCodec: ColumnCodecPlain } }
                Tiers { Family { Name: "cold" Id: 7 ColumnCodec: ColumnCodecLZ4 } }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        flags.SetEnableRowTableZstdCompression(true);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig {
                ColumnFamilies { Id: 0 ColumnCodecLevel: 4 }
                Tiers { Family { Id: 0 ColumnCodec: ColumnCodecZSTD } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto described = DescribePath(runtime, "/MyRoot/Table", true);
        const auto& config = described.GetPathDescription().GetTable().GetPartitionConfig();
        const auto& families = config.GetColumnFamilies();
        UNIT_ASSERT_VALUES_EQUAL(config.TiersSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(config.GetTiers(0).GetFamily().GetName(), "archive");
        UNIT_ASSERT_VALUES_EQUAL(config.GetTiers(0).GetFamily().GetId(), 42u);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(config.GetTiers(0).GetFamily().GetColumnCodec()),
            static_cast<int>(NKikimrSchemeOp::ColumnCodecPlain));
        UNIT_ASSERT(!config.GetTiers(0).GetFamily().GetGroupIndexesInDescriptor());
        UNIT_ASSERT_VALUES_EQUAL(config.GetTiers(1).GetFamily().GetName(), "cold");
        UNIT_ASSERT_VALUES_EQUAL(config.GetTiers(1).GetFamily().GetId(), 7u);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(config.GetTiers(1).GetFamily().GetColumnCodec()),
            static_cast<int>(NKikimrSchemeOp::ColumnCodecLZ4));
        const auto* primary = FindIfPtr(families, [](const auto& family) { return family.GetId() == 0; });
        UNIT_ASSERT(primary);
        UNIT_ASSERT_EQUAL(primary->GetColumnCodec(), NKikimrSchemeOp::ColumnCodecZSTD);
        UNIT_ASSERT_VALUES_EQUAL(primary->GetColumnCodecLevel(), 4);

        const auto reject = [&](TStringBuf settings) {
            TestAlterTable(runtime, ++txId, "/MyRoot",
                TStringBuilder() << "Name: \"Table\" PartitionConfig { " << settings << " }",
                {NKikimrScheme::StatusInvalidParameter});
        };
        reject(R"(Tiers { Family { Id: 43 } })");
        reject(R"(Tiers { Family { Name: "another" Id: 42 } })");
        reject(R"(ColumnFamilies { Name: "ordinary" Id: 42 })");
        reject(R"(Tiers { Family { Name: "archive" Id: 43 } })");
        reject(R"(Tiers { Family { Name: "archive" Id: 7 } })");
        reject(R"(Tiers { Family { Name: "archive" } } Tiers { Family { Id: 42 } })");
        reject(R"(Tiers { Family { Name: "default" } } Tiers { Family { Id: 0 } })");
        reject(R"(ColumnFamilies { Id: 0 ColumnCodec: ColumnCodecPlain }
                  Tiers { Family { Name: "default" ColumnCodec: ColumnCodecLZ4 } })");
        reject(R"(Tiers { Family { Name: "archive" ColumnCodecLevel: 7 } })");
        reject(R"(CompactionPolicy {
            Generation { GenerationId: 0 }
            Generation { GenerationId: 1 }
            Generation { GenerationId: 2 }
            Generation { GenerationId: 3 TierId: 42 }
            Generation { GenerationId: 4 TierId: 7 }
            Generation { GenerationId: 5 TierId: 999 }
        })");
        flags.SetEnableTableCacheModes(false);
        reject(R"(Tiers { Family { Name: "archive" ColumnCacheMode: ColumnCacheModeTryKeepInMemory } })");
        flags.SetEnableDataTiering(false);
        reject(R"(Tiers { Family { Name: "new" } })");
        reject(R"(Tiers { Family { Name: "archive" ColumnCodec: ColumnCodecLZ4 } })");
    }

    Y_UNIT_TEST(ConfigColumnFamily) {
        using NKikimrSchemeOp::EColumnCodec;
        using NKikimrSchemeOp::EColumnCache;
        using NKikimrSchemeOp::EColumnCacheMode;
        using NKikimrSchemeOp::EColumnStorage;

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TVector<ui64> tabletIds = {TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+1};

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key1" Type: "Uint64" }
            Columns { Name: "c1" Type: "Uint32" }
            Columns { Name: "c2" Type: "Uint32" Family: 0 }
            Columns { Name: "c3" Type: "Uint32" Family: 0 }
            KeyColumnNames: ["key1"]
            UniformPartitionsCount: 2
            PartitionConfig {
                ColumnFamilies { Id: 0 Name: "default"
                    Storage: ColumnStorage1
                    ColumnCache: ColumnCacheNone
                    ColumnCacheMode: ColumnCacheModeRegular
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto describeResult = DescribePath(runtime, "/MyRoot/Table");
        const auto tablePathId = describeResult.GetPathId();

        for (ui64 tabletId : tabletIds) {
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, tablePathId);
            auto partConfig = tableDescription.GetPartitionConfig();
            Cdbg << ToString(partConfig) << Endl;
            UNIT_ASSERT_VALUES_EQUAL(tableDescription.ColumnsSize(), 4);
            UNIT_ASSERT_VALUES_EQUAL(partConfig.ColumnFamiliesSize(), 1);

            const auto& defaultFamily = partConfig.GetColumnFamilies(0);
            UNIT_ASSERT_VALUES_EQUAL(defaultFamily.GetId(), 0);
            UNIT_ASSERT_VALUES_EQUAL(defaultFamily.GetName(), "default");
            UNIT_ASSERT_EQUAL(defaultFamily.GetStorage(), EColumnStorage::ColumnStorage1);
            UNIT_ASSERT_EQUAL(defaultFamily.GetColumnCache(), EColumnCache::ColumnCacheNone);
            UNIT_ASSERT_EQUAL(defaultFamily.GetColumnCacheMode(), EColumnCacheMode::ColumnCacheModeRegular);
            UNIT_ASSERT(!defaultFamily.HasStorageConfig());

            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(0).GetName(), "key1");
            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(1).GetName(), "c1");
            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(2).GetName(), "c2");
            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(3).GetName(), "c3");

            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(0).GetFamily(), 0);
            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(1).GetFamily(), 0);
            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(2).GetFamily(), 0);
            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(3).GetFamily(), 0);
        }

        // add family (fails for now)

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig {
                ColumnFamilies { Id: 1 Name: "other" Storage: ColumnStorage1 ColumnCache: ColumnCacheEver ColumnCacheMode: ColumnCacheModeTryKeepInMemory }
            }
        )", {NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusInvalidParameter});

        // change colFamily + change family for columns

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "c1" Family: 0 }
            PartitionConfig {
                ColumnFamilies { Id: 0 ColumnCache: ColumnCacheEver ColumnCacheMode: ColumnCacheModeTryKeepInMemory }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "c1" Family: 0 }
            PartitionConfig {
                ColumnFamilies { Id: 0 ColumnCache: ColumnCacheEver ColumnCacheMode: ColumnCacheModeTryKeepInMemory }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        for (ui64 tabletId : tabletIds) {
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, tablePathId);
            auto partConfig = tableDescription.GetPartitionConfig();
            //Cdbg << ToString(partConfig) << Endl;
            UNIT_ASSERT_VALUES_EQUAL(tableDescription.ColumnsSize(), 4);
            UNIT_ASSERT_VALUES_EQUAL(partConfig.ColumnFamiliesSize(), 1);

            const auto& otherFamily = partConfig.GetColumnFamilies(0);
            UNIT_ASSERT_VALUES_EQUAL(otherFamily.GetId(), 0);
            UNIT_ASSERT_VALUES_EQUAL(otherFamily.GetName(), "default");
            UNIT_ASSERT_EQUAL(otherFamily.GetColumnCache(), EColumnCache::ColumnCacheEver);
            UNIT_ASSERT_EQUAL(otherFamily.GetColumnCacheMode(), EColumnCacheMode::ColumnCacheModeTryKeepInMemory);

            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(1).GetFamily(), 0);
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {NLs::IsTable,
                            [] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                                Cerr << record.DebugString() << Endl;
                                UNIT_ASSERT_EQUAL(record.GetStatus(), NKikimrScheme::StatusSuccess);
                                UNIT_ASSERT_EQUAL(1, record.GetPathDescription().GetTable().GetPartitionConfig().ColumnFamiliesSize());
                            }});
    }

    Y_UNIT_TEST(MultipleColumnFamilies) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestAlterSubDomain(runtime, ++txId,  "/", R"(
                            StoragePools {
                              Name: "pool-1"
                              Kind: "pool-kind-1"
                            }
                            StoragePools {
                              Name: "pool-2"
                              Kind: "pool-kind-2"
                            }
                            StoragePools {
                                Name: "name_USER_0_kind_hdd-1"
                                Kind: "hdd-1"
                            }
                            StoragePools {
                                Name: "name_USER_0_kind_hdd-2"
                                Kind: "hdd-2"
                            }
                            Name: "MyRoot"
                            )");
        env.TestWaitNotification(runtime, txId);

        // Multiple column families with StorageConfig are forbidden
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table0"
                            Columns { Name: "key"    Type: "Uint32" }
                            Columns { Name: "Value"  Type: "Utf8"   Family: 1 }
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {}
                                  Log {}
                                }
                              }
                              ColumnFamilies {
                                Id: 1
                                ColumnCodec: ColumnCodecLZ4
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {}
                                  Log {}
                                }
                              }
                            })", {NKikimrScheme::StatusInvalidParameter});

        // Auto generation column families do not generate by ID
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table0"
                            Columns { Name: "key"    Type: "Uint32" }
                            Columns { Name: "Value"  Type: "Utf8"   Family: 1 }
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {}
                                  Log {}
                                }
                              }
                            })", {NKikimrScheme::StatusSchemeError});

        TLocalPathId firstTablePathId = GetNextLocalPathId(runtime, txId);

        // Creating a table with family should be OK
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "key"    Type: "Uint32" FamilyName: "default" }
                            Columns { Name: "Value"  Type: "Utf8"   FamilyName: "alt" }
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {}
                                  Log {}
                                }
                              }
                              ColumnFamilies {
                                Name: "alt"
                                ColumnCodec: ColumnCodecLZ4
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        // Specifying FamilyName should be enough to autogenerate the family
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table2"
                            Columns { Name: "key"    Type: "Uint32" }
                            Columns { Name: "Value"  Type: "Utf8"   FamilyName: "alt" }
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {}
                                  Log {}
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        // Create a table that has no alternative families initially
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table3"
                            Columns { Name: "key"    Type: "Uint32" }
                            Columns { Name: "Value"  Type: "Utf8"   }
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {}
                                  Log {}
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        // Create a table that has no alternative families initially
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table4"
                            Columns { Name: "key"    Type: "Uint32" }
                            Columns { Name: "Value"  Type: "Utf8"   }
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                Name: ""
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {}
                                  Log {}
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        auto schemaChecker = [] (size_t families = 2) {
            return [=] (const NKikimrSchemeOp::TTableDescription& tableDescription) {
                Cerr << "-----------\n" << tableDescription.DebugString() << "\n~~~~~~\n";

                const auto& partConfig = tableDescription.GetPartitionConfig();

                UNIT_ASSERT_VALUES_EQUAL(tableDescription.ColumnsSize(), 2);
                UNIT_ASSERT_VALUES_EQUAL(partConfig.ColumnFamiliesSize(), families);

                const auto& mainFamily = partConfig.GetColumnFamilies(0);
                UNIT_ASSERT_VALUES_EQUAL(mainFamily.GetId(), 0);
                UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(0).GetFamily(), 0);

                if (families > 1) {
                    const auto& altFamily = partConfig.GetColumnFamilies(1);
                    UNIT_ASSERT_VALUES_EQUAL(altFamily.GetId(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(altFamily.GetName(), "alt");
                    UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(1).GetFamily(), 1);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(1).GetFamily(), 0);
                }
            };
        };

        auto descrChecker = [schemaChecker] (size_t families = 2) {
            return [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                UNIT_ASSERT_EQUAL(record.GetStatus(), NKikimrScheme::StatusSuccess);
                schemaChecker(families)(record.GetPathDescription().GetTable());
            };
        };

        Cerr << "Checking Table1" << Endl;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1", true),
                           {descrChecker()});

        Cerr << "Checking Table2" << Endl;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table2", true),
                           {descrChecker()});

        Cerr << "Checking Table3" << Endl;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table3", true),
                           {descrChecker(1)});

        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        Cerr << "Checking Table1" << Endl;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1", true),
                           {descrChecker()});

        Cerr << "Checking Table2" << Endl;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table2", true),
                           {descrChecker()});

        Cerr << "Checking Table3" << Endl;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table3", true),
                           {descrChecker(1)});

        Cerr << "Checking Table4" << Endl;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table4", true),
                           {descrChecker(1)});

        // Copy table of table with families should succeed
        TestCopyTable(runtime, ++txId, "/MyRoot", "Table2Copy", "/MyRoot/Table2");
        env.TestWaitNotification(runtime, txId);

        // Auto generation column families do not generate by ID
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table3"
                            Columns { Name: "Value"  Family: 1 }
                            )", {NKikimrScheme::StatusInvalidParameter});

        // Auto generation column families do not generate by ID
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table3"
                            Columns { Name: "Value"  Family: 1 FamilyName: "alt" }
                            )", {NKikimrScheme::StatusInvalidParameter});

        // Altering a column should autogenerate the family
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table3"
                            Columns { Name: "Value"  FamilyName: "alt" }
                            )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table4"
                            Columns { Name: "Value"  Family: 0 FamilyName: "" }
                            )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table4"
                            Columns { Name: "Value"  Family: 0 FamilyName: "default" }
                            )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table4"
                            Columns { Name: "Value"  Family: 1 FamilyName: "" }
                            )", {NKikimrScheme::StatusInvalidParameter});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table4"
                            Columns { Name: "Value"  Family: 1 FamilyName: "default" }
                            )", {NKikimrScheme::StatusInvalidParameter});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table4"
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 1
                                Name: ""
                              }
                            })", {NKikimrScheme::StatusInvalidParameter});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table4"
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 1
                                Name: "default"
                              }
                            })", {NKikimrScheme::StatusInvalidParameter});

        // Copy table of table with families should succeed
        TestCopyTable(runtime, ++txId, "/MyRoot", "Table3Copy", "/MyRoot/Table3");
        env.TestWaitNotification(runtime, txId);

        // Trying to specify a non-default column family for key columns should fail
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table3"
                            Columns { Name: "key"  FamilyName: "more" }
                            )", {NKikimrScheme::StatusInvalidParameter});

        Cerr << "Checking Table1" << Endl;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1", true),
                           {descrChecker()});

        Cerr << "Checking Table2" << Endl;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table2", true),
                           {descrChecker()});

        Cerr << "Checking Table3" << Endl;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table3", true),
                           {descrChecker()});

        // /MyRoot/Table1
        Cerr << "Checking tablets for Table1" << Endl;
        for (ui64 tabletId : {TTestTxConfig::FakeHiveTablets+0, TTestTxConfig::FakeHiveTablets+1, TTestTxConfig::FakeHiveTablets+2}) {
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, firstTablePathId);
            schemaChecker()(tableDescription);
        }

        // /MyRoot/Table2
        Cerr << "Checking tablets for Table2" << Endl;
        for (ui64 tabletId : {TTestTxConfig::FakeHiveTablets+3, TTestTxConfig::FakeHiveTablets+4, TTestTxConfig::FakeHiveTablets+5}) {
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, firstTablePathId + 1);
            schemaChecker()(tableDescription);
        }

        // /MyRoot/Table3
        Cerr << "Checking tablets for Table3" << Endl;
        for (ui64 tabletId : {TTestTxConfig::FakeHiveTablets+6, TTestTxConfig::FakeHiveTablets+7, TTestTxConfig::FakeHiveTablets+8}) {
            NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, firstTablePathId + 2);
            schemaChecker()(tableDescription);
        }
    }

    Y_UNIT_TEST(DefaultColumnFamiliesWithNonCanonicName) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestAlterSubDomain(runtime, ++txId,  "/", R"(
                            StoragePools {
                              Name: "pool-1"
                              Kind: "pool-kind-1"
                            }
                            StoragePools {
                              Name: "pool-2"
                              Kind: "pool-kind-2"
                            }
                            StoragePools {
                                Name: "name_USER_0_kind_hdd-1"
                                Kind: "hdd-1"
                            }
                            StoragePools {
                                Name: "name_USER_0_kind_hdd-2"
                                Kind: "hdd-2"
                            }
                            StoragePools {
                                Name: "name_USER_0_kind_hdd-3"
                                Kind: "hdd-3"
                            }
                            Name: "MyRoot"
                            )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "key"    Type: "Uint32" FamilyName: "default" }
                            Columns { Name: "Value"  Type: "Utf8" }
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                Name: "ExtBlobsOnHDD"
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog { PreferredPoolKind: "hdd-1" }
                                  Log { PreferredPoolKind: "hdd-1" }
                                  Data { PreferredPoolKind: "hdd-1" }
                                }
                              }
                            })", {NKikimrScheme::StatusInvalidParameter});

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "key"    Type: "Uint32" }
                            Columns { Name: "Value"  Type: "Utf8" }
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                Name: "ExtBlobsOnHDD"
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog { PreferredPoolKind: "hdd-1" }
                                  Log { PreferredPoolKind: "hdd-1" }
                                  Data { PreferredPoolKind: "hdd-1" }
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        TestCopyTable(runtime, ++txId, "/MyRoot", "Table1Copy", "/MyRoot/Table1");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                Name: "default"
                              }
                            })", {NKikimrScheme::StatusInvalidParameter});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            PartitionConfig {
                              ColumnFamilies {
                                Name: "ExtBlobsOnHDD"
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "key"  Family: 0 FamilyName: "default" }
                            )", {NKikimrScheme::StatusInvalidParameter});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "Value"  Family: 0 FamilyName: "default" }
                            )", {NKikimrScheme::StatusInvalidParameter});

//        KIKIMR-10458
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "key"  Family: 0 FamilyName: "ExtBlobsOnHDD" }
                            )", {NKikimrScheme::StatusInvalidParameter});
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "Value"  Family: 0 FamilyName: "ExtBlobsOnHDD" }
                            )");
        env.TestWaitNotification(runtime, txId);

        auto descrChecker = [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
            const NKikimrSchemeOp::TTableDescription& tableDescription = record.GetPathDescription().GetTable();
            Cerr << "-----------\n" << tableDescription.DebugString() << "\n~~~~~~\n";

            const auto& partConfig = tableDescription.GetPartitionConfig();

            UNIT_ASSERT_VALUES_EQUAL(tableDescription.ColumnsSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(partConfig.ColumnFamiliesSize(), 1);

            const auto& mainFamily = partConfig.GetColumnFamilies(0);
            UNIT_ASSERT_VALUES_EQUAL(mainFamily.GetId(), 0);
            UNIT_ASSERT_VALUES_EQUAL(mainFamily.GetName(), "ExtBlobsOnHDD");

            UNIT_ASSERT_VALUES_EQUAL(tableDescription.GetColumns(0).GetFamily(), 0);
        };

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1", true),
                           {NLs::ColumnFamiliesCount(1),
                            NLs::ColumnFamiliesHas(0, "ExtBlobsOnHDD"),
                            descrChecker});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1Copy", true),
                           {descrChecker,
                            NLs::ColumnFamiliesHas(0, "ExtBlobsOnHDD"),
                            NLs::ColumnFamiliesCount(1)});
    }


    Y_UNIT_TEST(MultipleColumnFamiliesWithStorage) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestAlterSubDomain(runtime, ++txId,  "/", R"(
                            StoragePools {
                              Name: "pool-1"
                              Kind: "pool-kind-1"
                            }
                            StoragePools {
                              Name: "pool-2"
                              Kind: "pool-kind-2"
                            }
                            StoragePools {
                                Name: "name_USER_0_kind_hdd-1"
                                Kind: "hdd-1"
                            }
                            StoragePools {
                                Name: "name_USER_0_kind_hdd-2"
                                Kind: "hdd-2"
                            }
                            StoragePools {
                                Name: "name_USER_0_kind_hdd-3"
                                Kind: "hdd-3"
                            }
                            Name: "MyRoot"
                            )");
        env.TestWaitNotification(runtime, txId);

        struct TColumnExpectation {
            ui32 FamilyId;
        };

        struct TFamilyExpectation {
            ui32 FamilyId;
            TString FamilyName;
            ui32 RoomId;
        };

        struct TRoomExpectation {
            ui32 RoomId;
            ui32 DataChannel;
        };

        struct TSchemaChecker {
            TString CheckName;
            TVector<TColumnExpectation> Columns;
            TVector<TFamilyExpectation> Families;
            TVector<TRoomExpectation> Rooms;

            void operator()(const NKikimrSchemeOp::TTableDescription& tableDescription) const {
                Cerr << "-----------\n" << tableDescription.DebugString() << "\n~~~~~~\n";

                const auto& partConfig = tableDescription.GetPartitionConfig();

                UNIT_ASSERT_VALUES_EQUAL(tableDescription.ColumnsSize(), Columns.size());
                UNIT_ASSERT_VALUES_EQUAL(partConfig.ColumnFamiliesSize(), Families.size());
                UNIT_ASSERT_VALUES_EQUAL(partConfig.StorageRoomsSize(), Rooms.size());

                for (size_t idx = 0; idx < Columns.size(); ++idx) {
                    const auto& protoColumn = tableDescription.GetColumns(idx);
                    const auto& expectedColumn = Columns[idx];
                    UNIT_ASSERT_VALUES_EQUAL_C(protoColumn.GetFamily(), expectedColumn.FamilyId,
                        CheckName << " while checking family of column " << idx);
                }

                for (size_t idx = 0; idx < Families.size(); ++idx) {
                    const auto& protoFamily = partConfig.GetColumnFamilies(idx);
                    const auto& expectedFamily = Families[idx];
                    UNIT_ASSERT_VALUES_EQUAL_C(protoFamily.GetId(), expectedFamily.FamilyId,
                        CheckName << " while checking id of family " << idx);
                    UNIT_ASSERT_VALUES_EQUAL_C(protoFamily.GetName(), expectedFamily.FamilyName,
                        CheckName << " while checking name of family " << idx);
                    UNIT_ASSERT_VALUES_EQUAL_C(protoFamily.GetRoom(), expectedFamily.RoomId,
                        CheckName << " while checking room of family " << idx);
                }

                for (size_t idx = 0; idx < Rooms.size(); ++idx) {
                    const auto& protoRoom = partConfig.GetStorageRooms(idx);
                    const auto& expectedRoom = Rooms[idx];
                    UNIT_ASSERT_VALUES_EQUAL_C(protoRoom.GetRoomId(), expectedRoom.RoomId,
                        CheckName << " while checking id of room " << idx);
                    ui32 syslogChannel = Max<ui32>();
                    ui32 logChannel = Max<ui32>();
                    ui32 dataChannel = Max<ui32>();
                    for (const auto& exp : protoRoom.GetExplanation()) {
                        switch (exp.GetPurpose()) {
                            case NKikimrStorageSettings::TChannelPurpose::SysLog:
                                syslogChannel = exp.GetChannel();
                                break;
                            case NKikimrStorageSettings::TChannelPurpose::Log:
                                logChannel = exp.GetChannel();
                                break;
                            case NKikimrStorageSettings::TChannelPurpose::Data:
                                dataChannel = exp.GetChannel();
                                break;
                            default:
                                break;
                        }
                    }
                    // Primary room must have syslog and log defined correctly
                    // Other rooms must not have any mention of syslog and log
                    ui32 syslogExpected = protoRoom.GetRoomId() == 0 ? 0 : Max<ui32>();
                    ui32 logExpected = protoRoom.GetRoomId() == 0 ? 1 : Max<ui32>();
                    UNIT_ASSERT_VALUES_EQUAL_C(syslogChannel, syslogExpected,
                        CheckName << " while checking syslog channel of room " << idx);
                    UNIT_ASSERT_VALUES_EQUAL_C(logChannel, logExpected,
                        CheckName << " while checking log channel of room " << idx);
                    UNIT_ASSERT_VALUES_EQUAL_C(dataChannel, expectedRoom.DataChannel,
                        CheckName << " while checking data channel of room " << idx);
                }
            }

            void operator()(const NKikimrScheme::TEvDescribeSchemeResult& record) const {
                UNIT_ASSERT_EQUAL(record.GetStatus(), NKikimrScheme::StatusSuccess);

                // Schemeshard must return data without any mention of rooms
                TSchemaChecker derived{ CheckName, Columns, Families, { } };
                for (auto& family : derived.Families) {
                    family.RoomId = 0;
                }

                derived(record.GetPathDescription().GetTable());
            }
        };

        auto checkSchema = [&] (const ui64 localPathId, const TSchemaChecker& checker) {
            Cerr << "Checking tablets for Table1" << Endl;
            for (ui64 tabletId : {TTestTxConfig::FakeHiveTablets+0, TTestTxConfig::FakeHiveTablets+1, TTestTxConfig::FakeHiveTablets+2}) {
                NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, localPathId);
                checker(tableDescription);
            }

            Cerr << "Checking schema for Table1" << Endl;
            TestLs(runtime, "/MyRoot/Table1", true, checker);
        };

        // Creating a table with alt family on a different data storage should be OK
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "key"    Type: "Uint32" FamilyName: "default" }
                            Columns { Name: "Value"  Type: "Utf8"   FamilyName: "alt" }
                            KeyColumnNames: ["key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog { PreferredPoolKind: "hdd-1" }
                                  Log { PreferredPoolKind: "hdd-1" }
                                  Data { PreferredPoolKind: "hdd-1" }
                                }
                              }
                              ColumnFamilies {
                                Name: "alt"
                                ColumnCodec: ColumnCodecLZ4
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  Data { PreferredPoolKind: "hdd-2" }
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        const auto describeResult = DescribePath(runtime, "/MyRoot/Table1");
        const auto tablePathId = describeResult.GetPathId();

        checkSchema(tablePathId,
            {
                "After initial create",
                { { 0 }, { 1 } },
                { { 0, "default", 0 }, { 1, "alt", 1 } },
                { { 0, 1 }, { 1, 2 } }
            });

        // Trying to move default column family to the same storage should add default name
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            PartitionConfig {
                              ColumnFamilies {
                                Name: "default"
                                StorageConfig {
                                  Data { PreferredPoolKind: "hdd-1" }
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        checkSchema(tablePathId,
            {
                "After no-op move of default family",
                { { 0 }, { 1 } },
                { { 0, "default", 0 }, { 1, "alt", 1 } },
                { { 0, 1 }, { 1, 2 } }
            });

        // Trying to move alt column family to the same storage should succeed without changes
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            PartitionConfig {
                              ColumnFamilies {
                                Name: "alt"
                                StorageConfig {
                                  Data { PreferredPoolKind: "hdd-2" }
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        checkSchema(tablePathId,
            {
                "After no-op move of alt family",
                { { 0 }, { 1 } },
                { { 0, "default", 0 }, { 1, "alt", 1 } },
                { { 0, 1 }, { 1, 2 } }
            });

        // Trying to move default column family to a different storage
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            PartitionConfig {
                              ColumnFamilies {
                                Name: "default"
                                StorageConfig {
                                  Data { PreferredPoolKind: "hdd-3" }
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        checkSchema(tablePathId,
            {
                "After moving default family to hdd-3",
                { { 0 }, { 1 } },
                { { 0, "default", 0 }, { 1, "alt", 1 } },
                { { 0, 3 }, { 1, 2 } }
            });

        // Trying to move alt column family to the same different storage should combine rooms
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            PartitionConfig {
                              ColumnFamilies {
                                Name: "alt"
                                StorageConfig {
                                  Data { PreferredPoolKind: "hdd-3" }
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        checkSchema(tablePathId,
            {
                "After moving alt family to hdd-3",
                { { 0 }, { 1 } },
                { { 0, "default", 0 }, { 1, "alt", 0 } },
                { { 0, 3 } }
            });

        // Trying to move alt column family to some older storage should reuse existing channel
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            PartitionConfig {
                              ColumnFamilies {
                                Name: "alt"
                                StorageConfig {
                                  Data { PreferredPoolKind: "hdd-1" }
                                }
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        checkSchema(tablePathId,
            {
                "After moving alt family to hdd-1",
                { { 0 }, { 1 } },
                { { 0, "default", 0 }, { 1, "alt", 1 } },
                { { 0, 3 }, { 1, 1 } }
            });
    }

    NLs::TCheckFunc CheckCompactionPolicy(NKikimr::NLocalDb::TCompactionPolicyPtr expectedPolicy) {
        return [=] (const NKikimrScheme::TEvDescribeSchemeResult& describeRec) {
            NKikimr::NLocalDb::TCompactionPolicy realPolicy(describeRec.GetPathDescription().GetTable().GetPartitionConfig().GetCompactionPolicy());
            UNIT_ASSERT(realPolicy == *expectedPolicy);
        };
    }

    Y_UNIT_TEST(AlterTableCompactionPolicy) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const ui64 datashardTabletId = TTestTxConfig::FakeHiveTablets;
        NKikimr::NLocalDb::TCompactionPolicyPtr defaultUserTablePolicy = NKikimr::NLocalDb::CreateDefaultUserTablePolicy();
        NKikimr::NLocalDb::TCompactionPolicyPtr defaultSystemTablePolicy = NKikimr::NLocalDb::CreateDefaultTablePolicy();

        // Create table with 1-level compaction policy
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key2"   Type: "Uint32"}
                            Columns { Name: "key1"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key1", "key2"]
                            PartitionConfig {
                                NamedCompactionPolicy: "SystemTableDefault"
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        NKikimr::NLocalDb::TCompactionPolicyPtr policyInDatashard;
        policyInDatashard = GetCompactionPolicy(runtime, datashardTabletId, 1001);
        UNIT_ASSERT(*policyInDatashard == *defaultSystemTablePolicy);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {CheckCompactionPolicy(policyInDatashard),
                            NLs::PathVersionEqual(3)});

        // Invalid compaction policy name - should fail
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "add_2"  Type: "Uint64"}
                            PartitionConfig {
                                NamedCompactionPolicy: "Non-existing policy"
                            }
                       )", {NKikimrScheme::StatusInvalidParameter});
        policyInDatashard = GetCompactionPolicy(runtime, datashardTabletId, 1001);
        UNIT_ASSERT(*policyInDatashard == *defaultSystemTablePolicy);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {CheckCompactionPolicy(policyInDatashard),
                            NLs::PathVersionEqual(3)});

        // Valid policy with more levels - should succeed
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "add_2"  Type: "Uint64"}
                            PartitionConfig {
                                NamedCompactionPolicy: "UserTableDefault"
                            }
                       )");
        env.TestWaitNotification(runtime, txId);
        policyInDatashard = GetCompactionPolicy(runtime, datashardTabletId, 1001);
        UNIT_ASSERT(*policyInDatashard == *defaultUserTablePolicy);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {CheckCompactionPolicy(policyInDatashard),
                            NLs::PathVersionEqual(4)});

        // Try to switch back to fewer levels - should fail
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                NamedCompactionPolicy: "SystemTableDefault"
                            }
                       )", {NKikimrScheme::StatusInvalidParameter});
        policyInDatashard = GetCompactionPolicy(runtime, datashardTabletId, 1001);
        UNIT_ASSERT(*policyInDatashard == *defaultUserTablePolicy);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {CheckCompactionPolicy(policyInDatashard),
                            NLs::PathVersionEqual(4)});
    }

    Y_UNIT_TEST(AlterTableFollowers) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                                FollowerCount: 100
                            }
                        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                                FollowerCount: 1
                                CrossDataCenterFollowerCount: 1
                            }
                        )", {NKikimrScheme::StatusInvalidParameter});


        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                                FollowerCount: 1
                                FollowerGroups { }
                            }
                        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                                CrossDataCenterFollowerCount: 1
                                FollowerGroups { }
                            }
                        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                                FollowerCount: 1
                                CrossDataCenterFollowerCount: 1
                                FollowerGroups { }
                            }
                        )", {NKikimrScheme::StatusInvalidParameter});

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                                FollowerGroups { }
                                FollowerGroups { }
                            }
                        )", {NKikimrScheme::StatusInvalidParameter});


        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key"]
                        )");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(0),
                               NLs::CrossDataCenterFollowerCount(0),
                               NLs::AllowFollowerPromotion(true),
                               NLs::FollowerGroups({})
                            });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                        Name: "Table"
                        PartitionConfig {
                            FollowerCount: 100
                            AllowFollowerPromotion: true
                        }
                    )", {NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                        Name: "Table"
                        PartitionConfig {
                            CrossDataCenterFollowerCount: 100
                            AllowFollowerPromotion: true
                        }
                    )", {NKikimrScheme::StatusInvalidParameter});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                FollowerCount: 2
                                AllowFollowerPromotion: true
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(2),
                               NLs::CrossDataCenterFollowerCount(0),
                               NLs::AllowFollowerPromotion(true),
                               NLs::FollowerGroups({})
                           });

        //////////
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            DropColumns { Name: "value" }
                            PartitionConfig {
                                FollowerCount: 1
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(1),
                               NLs::CrossDataCenterFollowerCount(0),
                               NLs::AllowFollowerPromotion(true),
                               NLs::FollowerGroups({})
                           });

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(1)});


        //////////
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "value" Type: "Utf8" }
                            PartitionConfig {
                                AllowFollowerPromotion: false
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(1),
                               NLs::CrossDataCenterFollowerCount(0),
                               NLs::AllowFollowerPromotion(false),
                               NLs::FollowerGroups({})
                           });

        //////////
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                AllowFollowerPromotion: true
                                ExecutorCacheSize: 100500
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(1),
                               NLs::CrossDataCenterFollowerCount(0),
                               NLs::AllowFollowerPromotion(true),
                               NLs::FollowerGroups({})
                           });

        //////////
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                FollowerCount: 0
                                AllowFollowerPromotion: false
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(0),
                               NLs::CrossDataCenterFollowerCount(0),
                               NLs::AllowFollowerPromotion(false),
                               NLs::FollowerGroups({})
                           });

        //////////
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                CrossDataCenterFollowerCount: 1
                                AllowFollowerPromotion: true
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(0),
                               NLs::CrossDataCenterFollowerCount(1),
                               NLs::AllowFollowerPromotion(true),
                               NLs::FollowerGroups({})
                           });

        //////////
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                CrossDataCenterFollowerCount: 0
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(0),
                               NLs::CrossDataCenterFollowerCount(0),
                               NLs::AllowFollowerPromotion(true),
                               NLs::FollowerGroups({})
                           });

        //////////
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                AllowFollowerPromotion: false
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(0),
                               NLs::CrossDataCenterFollowerCount(0),
                               NLs::AllowFollowerPromotion(false),
                               NLs::FollowerGroups({})
                           });

        //////////
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                CrossDataCenterFollowerCount: 2
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(0),
                               NLs::CrossDataCenterFollowerCount(2),
                               NLs::AllowFollowerPromotion(false),
                               NLs::FollowerGroups({})
                           });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            PartitionConfig {
                                FollowerCount: 1
                            }
                        )", {NKikimrScheme::StatusInvalidParameter});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {
                               NLs::FollowerCount(0),
                               NLs::CrossDataCenterFollowerCount(2),
                               NLs::AllowFollowerPromotion(false),
                               NLs::FollowerGroups({})
                           });

        /////////
        {
            TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                PartitionConfig {
                                    FollowerGroups {
                                        FollowerCount: 1
                                    }
                                }
                            )");
            env.TestWaitNotification(runtime, txId);

            NKikimrHive::TFollowerGroup control;
            control.SetFollowerCount(1);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                               {
                                   NLs::FollowerCount(0),
                                   NLs::CrossDataCenterFollowerCount(0),
                                   NLs::AllowFollowerPromotion(false),
                                   NLs::FollowerGroups({control})
                               });
        }

        /////////
        {
            TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                PartitionConfig {
                                    FollowerCount: 1
                                }
                            )", {NKikimrScheme::StatusInvalidParameter});
            env.TestWaitNotification(runtime, txId);

            NKikimrHive::TFollowerGroup control;
            control.SetFollowerCount(1);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                               {
                                   NLs::FollowerCount(0),
                                   NLs::CrossDataCenterFollowerCount(0),
                                   NLs::AllowFollowerPromotion(false),
                                   NLs::FollowerGroups({control})
                               });
        }

        /////////
        {
            TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                PartitionConfig {
                                    CrossDataCenterFollowerCount: 2
                                }
                            )", {NKikimrScheme::StatusInvalidParameter});
            env.TestWaitNotification(runtime, txId);

            NKikimrHive::TFollowerGroup control;
            control.SetFollowerCount(1);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                               {
                                   NLs::FollowerCount(0),
                                   NLs::CrossDataCenterFollowerCount(0),
                                   NLs::AllowFollowerPromotion(false),
                                   NLs::FollowerGroups({control})
                               });
         }

         //////////
         {
             TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                PartitionConfig {
                                    AllowFollowerPromotion: false
                                }
                            )", {NKikimrScheme::StatusInvalidParameter});
             env.TestWaitNotification(runtime, txId);

             NKikimrHive::TFollowerGroup control;
             control.SetFollowerCount(1);

             TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                                {
                                    NLs::FollowerCount(0),
                                    NLs::CrossDataCenterFollowerCount(0),
                                    NLs::AllowFollowerPromotion(false),
                                    NLs::FollowerGroups({control})
                                });
          }

          ////////////
          {
              TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                PartitionConfig {
                                    FollowerGroups {
                                        FollowerCount: 10
                                        AllowLeaderPromotion: false
                                        RequireAllDataCenters: true
                                    }
                                }
                            )", {NKikimrScheme::StatusInvalidParameter});
              env.TestWaitNotification(runtime, txId);

              NKikimrHive::TFollowerGroup control;
              control.SetFollowerCount(1);

              TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                                 {
                                     NLs::FollowerCount(0),
                                     NLs::CrossDataCenterFollowerCount(0),
                                     NLs::AllowFollowerPromotion(false),
                                     NLs::FollowerGroups({control})
                                 });
          }

          ////////////
          {
              TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                PartitionConfig {
                                    FollowerGroups {
                                        LocalNodeOnly: true
                                    }
                                }
                            )", {NKikimrScheme::StatusInvalidParameter});
              env.TestWaitNotification(runtime, txId);

              NKikimrHive::TFollowerGroup control;
              control.SetFollowerCount(1);

              TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                                 {
                                     NLs::FollowerCount(0),
                                     NLs::CrossDataCenterFollowerCount(0),
                                     NLs::AllowFollowerPromotion(false),
                                     NLs::FollowerGroups({control})
                                 });
          }

          ////////////
          {
              TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                PartitionConfig {
                                    FollowerGroups {
                                        RequireDifferentNodes: true
                                    }
                                }
                            )", {NKikimrScheme::StatusInvalidParameter});
              env.TestWaitNotification(runtime, txId);

              NKikimrHive::TFollowerGroup control;
              control.SetFollowerCount(1);

              TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                                 {
                                     NLs::FollowerCount(0),
                                     NLs::CrossDataCenterFollowerCount(0),
                                     NLs::AllowFollowerPromotion(false),
                                     NLs::FollowerGroups({control})
                                 });
          }

          ////////////
          {
              TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                PartitionConfig {
                                    FollowerGroups {
                                        FollowerCount: 3
                                        AllowLeaderPromotion: true
                                        RequireAllDataCenters: true
                                    }
                                    FollowerGroups {
                                        FollowerCount: 3
                                        AllowLeaderPromotion: true
                                        RequireAllDataCenters: true
                                    }
                                }
                            )", {NKikimrScheme::StatusInvalidParameter});
              env.TestWaitNotification(runtime, txId);

              NKikimrHive::TFollowerGroup control;
              control.SetFollowerCount(1);

              TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                                 {
                                     NLs::FollowerCount(0),
                                     NLs::CrossDataCenterFollowerCount(0),
                                     NLs::AllowFollowerPromotion(false),
                                     NLs::FollowerGroups({control})
                                 });
          }

          ////////////
          {
              TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                PartitionConfig {
                                    FollowerGroups {
                                        FollowerCount: 3
                                        AllowLeaderPromotion: true
                                        RequireAllDataCenters: true
                                    }
                                }
                            )");
              env.TestWaitNotification(runtime, txId);

              NKikimrHive::TFollowerGroup control;
              control.SetFollowerCount(3);
              control.SetAllowLeaderPromotion(true);
              control.SetRequireAllDataCenters(true);

              TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                                 {
                                     NLs::FollowerCount(0),
                                     NLs::CrossDataCenterFollowerCount(0),
                                     NLs::AllowFollowerPromotion(false),
                                     NLs::FollowerGroups({control})
                                 });
          }
    }

    Y_UNIT_TEST(AlterTableSizeToSplit) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key"]
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {NLs::SizeToSplitEqual(0)});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                        Name: "Table"
                        PartitionConfig {
                            PartitioningPolicy {
                                SizeToSplit: 100500
                            }
                        }
                    )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {NLs::SizeToSplitEqual(100500)});
    }

    Y_UNIT_TEST(AlterTableSplitSchema) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto schemaChecker = [](TVector<TString> columns) {
            return [=] (const NKikimrSchemeOp::TTableDescription& tableDescription) {
                UNIT_ASSERT_VALUES_EQUAL(tableDescription.ColumnsSize(), columns.size());
                for (size_t idx = 0; idx < tableDescription.ColumnsSize(); ++idx) {
                    UNIT_ASSERT_VALUES_EQUAL_C(tableDescription.GetColumns(idx).GetName(), columns[idx],
                        "While comparing column " << idx);
                }
            };
        };

        auto checkSchema = [&](const ui64 localPathId, TVector<int> tabletIdxs, TVector<TString> columns) {
            auto checker = schemaChecker(std::move(columns));
            for (int tabletIdx : tabletIdxs) {
                ui64 tabletId = TTestTxConfig::FakeHiveTablets + tabletIdx;
                NKikimrSchemeOp::TTableDescription tableDescription = GetDatashardSchema(runtime, tabletId, localPathId);
                checker(tableDescription);
            }
        };

        // Creating a table with initial columns
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "Key"    Type: "Uint32" }
                            Columns { Name: "Value"  Type: "Utf8"   }
                            KeyColumnNames: ["Key"]
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 100 } }
                            }}
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 200 } }
                            }}
                            )");
        env.TestWaitNotification(runtime, txId);

        const auto describeResult = DescribePath(runtime, "/MyRoot/Table1");
        const auto tablePathId = describeResult.GetPathId();

        checkSchema(tablePathId, { 0, 1, 2 }, { "Key", "Value" });

        // Alter table adding more volumes
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "Add1"  Type: "Uint32" }
                            Columns { Name: "Add2"  Type: "Uint32" }
                            )");
        env.TestWaitNotification(runtime, txId);

        checkSchema(tablePathId, { 0, 1, 2 }, { "Key", "Value", "Add1", "Add2" });

        // Split the middle tablet in two
        TestSplitTable(runtime, ++txId, "/MyRoot/Table1", R"(
                            SourceTabletId: 72075186233409547
                            SplitBoundary { KeyPrefix {
                                Tuple { Optional { Uint32 : 150 } }
                            }}
                            )");
        env.TestWaitNotification(runtime, txId);

        checkSchema(tablePathId, { 0, 3, 4, 2 }, { "Key", "Value", "Add1", "Add2" });
    }

    Y_UNIT_TEST(AlterTableSettings) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        struct TCheckExecutorFastLogPolicy {
            bool ExpectedValue;
            void operator ()(const NKikimrScheme::TEvDescribeSchemeResult& describeRec) {
                bool real = describeRec.GetPathDescription().GetTable().GetPartitionConfig().GetExecutorFastLogPolicy();
                UNIT_ASSERT_VALUES_EQUAL(ExpectedValue, real);
            }
        };

        struct TCheckEnableFilterByKey {
            bool ExpectedValue;
            void operator ()(const NKikimrScheme::TEvDescribeSchemeResult& describeRec) {
                bool real = describeRec.GetPathDescription().GetTable().GetPartitionConfig().GetEnableFilterByKey();
                UNIT_ASSERT_VALUES_EQUAL(ExpectedValue, real);
            }
        };

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table"
                            Columns { Name: "key"   Type: "Uint64"}
                            Columns { Name: "value"  Type: "Utf8"}
                            KeyColumnNames: ["key"]
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {TCheckExecutorFastLogPolicy{true},
                            TCheckEnableFilterByKey{false}});
        UNIT_ASSERT_VALUES_EQUAL_C(true, GetFastLogPolicy(runtime, TTestTxConfig::FakeHiveTablets), "FastLogPolicy must be enabled by default");
        UNIT_ASSERT_VALUES_EQUAL_C(false, GetByKeyFilterEnabled(runtime, TTestTxConfig::FakeHiveTablets, 1001), "ByKeyFilter must be disabled by default");

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                        Name: "Table"
                        PartitionConfig {
                            ExecutorFastLogPolicy: false
                        }
                    )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {TCheckExecutorFastLogPolicy{false},
                            TCheckEnableFilterByKey{false}});
        UNIT_ASSERT_VALUES_EQUAL(false, GetFastLogPolicy(runtime, TTestTxConfig::FakeHiveTablets));
        UNIT_ASSERT_VALUES_EQUAL(false, GetByKeyFilterEnabled(runtime, TTestTxConfig::FakeHiveTablets, 1001));

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                        Name: "Table"
                        PartitionConfig {
                            EnableFilterByKey: true
                        }
                    )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {TCheckExecutorFastLogPolicy{false},
                            TCheckEnableFilterByKey{true}});
        UNIT_ASSERT_VALUES_EQUAL(false, GetFastLogPolicy(runtime, TTestTxConfig::FakeHiveTablets));
        UNIT_ASSERT_VALUES_EQUAL(true, GetByKeyFilterEnabled(runtime, TTestTxConfig::FakeHiveTablets, 1001));

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                        Name: "Table"
                        PartitionConfig {
                            EnableEraseCache: true
                        }
                    )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {TCheckExecutorFastLogPolicy{false},
                            TCheckEnableFilterByKey{true}});
        UNIT_ASSERT_VALUES_EQUAL(false, GetFastLogPolicy(runtime, TTestTxConfig::FakeHiveTablets));
        UNIT_ASSERT_VALUES_EQUAL(true, GetByKeyFilterEnabled(runtime, TTestTxConfig::FakeHiveTablets, 1001));
        UNIT_ASSERT_VALUES_EQUAL(true, GetEraseCacheEnabled(runtime, TTestTxConfig::FakeHiveTablets, 1001));

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                        Name: "Table"
                        PartitionConfig {
                            EnableEraseCache: false
                        }
                    )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {TCheckExecutorFastLogPolicy{false},
                            TCheckEnableFilterByKey{true}});
        UNIT_ASSERT_VALUES_EQUAL(false, GetFastLogPolicy(runtime, TTestTxConfig::FakeHiveTablets));
        UNIT_ASSERT_VALUES_EQUAL(true, GetByKeyFilterEnabled(runtime, TTestTxConfig::FakeHiveTablets, 1001));
        UNIT_ASSERT_VALUES_EQUAL(false, GetEraseCacheEnabled(runtime, TTestTxConfig::FakeHiveTablets, 1001));

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                        Name: "Table"
                        PartitionConfig {
                            ExecutorFastLogPolicy: true
                            EnableFilterByKey: false
                        }
                    )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table", true),
                           {TCheckExecutorFastLogPolicy{true},
                            TCheckEnableFilterByKey{false}});
        UNIT_ASSERT_VALUES_EQUAL(true, GetFastLogPolicy(runtime, TTestTxConfig::FakeHiveTablets));
        UNIT_ASSERT_VALUES_EQUAL(false, GetByKeyFilterEnabled(runtime, TTestTxConfig::FakeHiveTablets, 1001));
        UNIT_ASSERT_VALUES_EQUAL(false, GetEraseCacheEnabled(runtime, TTestTxConfig::FakeHiveTablets, 1001));
    }

    Y_UNIT_TEST(AlterTableBloomFilterPrefixes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto getPartitionConfig = [&]() {
            return DescribePath(runtime, "/MyRoot/Table", true)
                .GetPathDescription().GetTable().GetPartitionConfig();
        };

        // Create table with 2 PK columns
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "Key1" Type: "Uint64"}
            Columns { Name: "Key2" Type: "Uint64"}
            Columns { Name: "Value" Type: "Utf8"}
            KeyColumnNames: ["Key1", "Key2"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Initially no bloom filter prefixes
        {
            auto cfg = getPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetEnableFilterByKey(), false);
        }

        // Add prefix bloom filter on first PK column
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig {
                ByKeyFilterPrefixes { PrefixLength: 1 }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            auto cfg = getPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
        }

        // Add another prefix with custom FPP — should accumulate [1, 2]
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig {
                ByKeyFilterPrefixes { PrefixLength: 2 FalsePositiveProbability: 0.05 }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            auto cfg = getPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(1).GetPrefixLength(), 2);
            UNIT_ASSERT_DOUBLES_EQUAL(cfg.GetByKeyFilterPrefixes(1).GetFalsePositiveProbability(), 0.05, 1e-9);
        }

        // Disable KEY_BLOOM_FILTER — should clear all prefixes
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig {
                EnableFilterByKey: false
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            auto cfg = getPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetEnableFilterByKey(), false);
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 0);
        }

    }

    Y_UNIT_TEST_TWIN(CreateTableWithBloomFilterPrefixes, SchemeObjects) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(SchemeObjects);
        ui64 txId = 100;

        auto getPartitionConfig = [&]() {
            return DescribePath(runtime, "/MyRoot/Table", true)
                .GetPathDescription().GetTable().GetPartitionConfig();
        };

        constexpr char schema[] = R"(
            Name: "Table"
            Columns { Name: "Key1" Type: "Uint64"}
            Columns { Name: "Key2" Type: "Uint64"}
            Columns { Name: "Value" Type: "Utf8"}
            KeyColumnNames: ["Key1", "Key2"]
            PartitionConfig {
                %s
                ByKeyFilterPrefixes { PrefixLength: %u FalsePositiveProbability: 0.02 }
            }
        )";
        // Physical prefixes can coexist with a disabled full-key filter on CREATE.
        if (!SchemeObjects) {
            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(schema, "", 3u), {NKikimrScheme::StatusInvalidParameter});
        }
        TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(schema, SchemeObjects ? "" : "EnableFilterByKey: false", 1u));
        env.TestWaitNotification(runtime, txId);
        {
            auto cfg = getPartitionConfig();
            if (!SchemeObjects) {
                UNIT_ASSERT(cfg.HasEnableFilterByKey() && !cfg.GetEnableFilterByKey());
            }
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
            UNIT_ASSERT_DOUBLES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetFalsePositiveProbability(), 0.02, 1e-9);
        }

        // Alter to add second prefix — should accumulate [1, 2]
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig {
                ByKeyFilterPrefixes { PrefixLength: 2 }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            auto cfg = getPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(1).GetPrefixLength(), 2);
        }

        // Disable — should clear all
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig {
                EnableFilterByKey: false
            }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            auto cfg = getPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetEnableFilterByKey(), false);
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 0);
        }
    }

    Y_UNIT_TEST(RowTableLocalBloomIndexMigration) {
        // Tests migration of legacy nameless ByKeyFilterPrefixes to named TTableIndex
        // scheme objects. Migration should be idempotent and leave engine prefixes untouched.
        TTestBasicRuntime runtime;
        TTestEnvOptions options;
        TTestEnv env(runtime, options);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        auto getTable = [&]() {
            return DescribePath(runtime, "/MyRoot/Table", true)
                .GetPathDescription().GetTable();
        };
        // Assert the migrated set matches the legacy prefixes: idx_bloom_1 over (Key1)
        // and idx_bloom_2 over (Key1, Key2).
        auto checkMigratedBloomIndexes = [&]() {
            const auto table = getTable();
            THashMap<TString, TVector<TString>> keysByName;
            for (const auto& idx : table.GetTableIndexes()) {
                if (idx.GetType() != NKikimrSchemeOp::EIndexTypeLocalBloomFilter) {
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(idx.GetState(), NKikimrSchemeOp::EIndexStateReady);
                keysByName[idx.GetName()] = TVector<TString>(
                    idx.GetKeyColumnNames().begin(), idx.GetKeyColumnNames().end());
            }
            UNIT_ASSERT_VALUES_EQUAL(keysByName.size(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(keysByName.at("idx_bloom_1"), (TVector<TString>{"Key1"}));
            UNIT_ASSERT_VALUES_EQUAL(keysByName.at("idx_bloom_2"), (TVector<TString>{"Key1", "Key2"}));
        };

        // Two PK columns and two legacy prefixes (length 1 and 2) - no named indexes specified.
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "Key1" Type: "Uint64"}
            Columns { Name: "Key2" Type: "Uint64"}
            Columns { Name: "Value" Type: "Utf8"}
            KeyColumnNames: ["Key1", "Key2"]
            PartitionConfig {
                ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.02 }
                ByKeyFilterPrefixes { PrefixLength: 2 }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(getTable().GetPartitionConfig().ByKeyFilterPrefixesSize(), 2);

        // Restart SchemeShard to deterministically run/settle the migrator actor.
        TActorId sender = runtime.AllocateEdgeActor();
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.SimulateSleep(TDuration::Seconds(5));

        // After migration: a named scheme object per prefix; engine prefixes unchanged.
        checkMigratedBloomIndexes();
        UNIT_ASSERT_VALUES_EQUAL(getTable().GetPartitionConfig().ByKeyFilterPrefixesSize(), 2);

        // Restart again to verify migration is idempotent (no duplicate scheme objects).
        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.SimulateSleep(TDuration::Seconds(5));
        checkMigratedBloomIndexes();
    }

    Y_UNIT_TEST(RowTableLocalBloomIndexConsistentCopy) {
        // Consistent copy of a row table must carry the prefix bloom filter scheme object
        // to the copy, keeping it consistent with the engine ByKeyFilterPrefixes.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "src"
              Columns { Name: "Key1" Type: "Uint64" }
              Columns { Name: "Key2" Type: "Uint64" }
              Columns { Name: "Value" Type: "Utf8" }
              KeyColumnNames: ["Key1", "Key2"]
              PartitionConfig {
                ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
              }
            }
            IndexDescription {
              Name: "idx_bloom_1"
              Type: EIndexTypeLocalBloomFilter
              State: EIndexStateReady
              KeyColumnNames: ["Key1"]
              BloomFilterDescription { FalsePositiveProbability: 0.01 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto byKeyFilterPrefixesSize = [&](const TString& path) {
            return DescribePath(runtime, path, true).GetPathDescription()
                .GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize();
        };

        // Source has both the scheme object child and the engine prefix.
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/src", "idx_bloom_1",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"Key1"});
        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/src"), 1);

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
            CopyTableDescriptions {
              SrcPath: "/MyRoot/src"
              DstPath: "/MyRoot/dst"
            })");
        env.TestWaitNotification(runtime, txId);

        // The copy carries the bloom scheme object child and the engine prefix.
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/dst", "idx_bloom_1",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"Key1"});
        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/dst"), 1);
    }

    // Creates "/MyRoot/<name>" as a row table with one prefix bloom filter scheme object
    // (idx_bloom_1 over Key1) plus the matching engine ByKeyFilterPrefix.
    static void CreateRowTableWithBloomIndex(TTestBasicRuntime& runtime, NSchemeShardUT_Private::TTestEnv& env,
            ui64& txId, const TString& name)
    {
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "%s"
              Columns { Name: "Key1" Type: "Uint64" }
              Columns { Name: "Key2" Type: "Uint64" }
              Columns { Name: "Value" Type: "Utf8" }
              KeyColumnNames: ["Key1", "Key2"]
              PartitionConfig {
                ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
              }
            }
            IndexDescription {
              Name: "idx_bloom_1"
              Type: EIndexTypeLocalBloomFilter
              State: EIndexStateReady
              KeyColumnNames: ["Key1"]
              BloomFilterDescription { FalsePositiveProbability: 0.01 }
            }
        )", name.c_str()));
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(RowTableLocalBloomIndexCopyTable) {
        // CopyTable of a row table must carry the prefix bloom filter scheme object
        // and the engine ByKeyFilterPrefix.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        auto byKeyFilterPrefixesSize = [&](const TString& path) {
            return DescribePath(runtime, path, true).GetPathDescription()
                .GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize();
        };

        CreateRowTableWithBloomIndex(runtime, env, txId, "src");

        TestCopyTable(runtime, ++txId, "/MyRoot", "dst", "/MyRoot/src");
        env.TestWaitNotification(runtime, txId);

        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/dst", "idx_bloom_1",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"Key1"});
        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/dst"), 1);
    }

    Y_UNIT_TEST(RowTableLocalBloomIndexMoveTable) {
        // Moving a row table keeps its prefix bloom filter scheme object and
        // engine ByKeyFilterPrefix consistent.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        auto byKeyFilterPrefixesSize = [&](const TString& path) {
            return DescribePath(runtime, path, true).GetPathDescription()
                .GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize();
        };

        CreateRowTableWithBloomIndex(runtime, env, txId, "src");

        TestMoveTable(runtime, ++txId, "/MyRoot/src", "/MyRoot/moved");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/src"), {NLs::PathNotExist});
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/moved", "idx_bloom_1",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"Key1"});
        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/moved"), 1);
    }

    Y_UNIT_TEST(RowTableLocalBloomIndexMoveIndex) {
        // Renaming a row-table prefix bloom filter index renames the scheme object;
        // the engine ByKeyFilterPrefix is unaffected.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableMoveIndex(true));
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        auto byKeyFilterPrefixesSize = [&](const TString& path) {
            return DescribePath(runtime, path, true).GetPathDescription()
                .GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize();
        };

        CreateRowTableWithBloomIndex(runtime, env, txId, "Table");

        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "idx_bloom_1", "idx_bloom_renamed", false);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/idx_bloom_1"), {NLs::PathNotExist});
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/Table", "idx_bloom_renamed",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"Key1"});
        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/Table"), 1);

        // Move non-existent index -> error; move to an existing name without overwrite -> error.
        TestMoveIndex(runtime, ++txId, "/MyRoot/Table", "non_existent", "something", false,
            {NKikimrScheme::StatusPathDoesNotExist});
    }

    Y_UNIT_TEST(RowTableLocalBloomIndexCreate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        auto byKeyFilterPrefixesSize = [&](const TString& path) {
            return DescribePath(runtime, path, true).GetPathDescription()
                .GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize();
        };

        CreateRowTableWithBloomIndex(runtime, env, txId, "Table");

        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/Table", "idx_bloom_1",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"Key1"});
        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/Table"), 1);
    }

    Y_UNIT_TEST(RowTableLocalBloomIndexAlterWhileTableBusy) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;
        CreateRowTableWithBloomIndex(runtime, env, txId, "Table");

        auto alterBloom = [&](TEvSchemeShard::EStatus expected) {
            auto* request = AlterTableRequest(++txId, "/MyRoot", R"(Name: "Table")");
            auto* index = request->Record.MutableTransaction(0)->MutableAlterTableIndex();
            index->SetName("idx_bloom_1");
            index->MutableBloomFilterDescription()->SetFalsePositiveProbability(0.5);
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
            TestModificationResult(runtime, txId, expected);
        };
        auto checkBloom = [](const NKikimrSchemeOp::TTableDescription& table, double fpp) {
            UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 1);
            UNIT_ASSERT_DOUBLES_EQUAL(table.GetTableIndexes(0).GetBloomFilterDescription().GetFalsePositiveProbability(), fpp, 1e-9);
            const auto& config = table.GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(config.ByKeyFilterPrefixesSize(), 1);
            UNIT_ASSERT_DOUBLES_EQUAL(config.GetByKeyFilterPrefixes(0).GetFalsePositiveProbability(), fpp, 1e-9);
        };

        const ui64 addColumnTxId = ++txId;
        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposals(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTxId() == addColumnTxId;
        });
        TestAlterTable(runtime, addColumnTxId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "Added" Type: "Uint64" }
        )");
        runtime.WaitFor("ADD COLUMN to reach the shard", [&] { return !proposals.empty(); });

        // The index is idle, but the table proposal must reject the concurrent ALTER.
        const auto before = DescribePath(runtime, "/MyRoot/Table", true).GetPathDescription().GetTable();
        alterBloom(NKikimrScheme::StatusMultipleModifications);
        const auto after = DescribePath(runtime, "/MyRoot/Table", true).GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(after.SerializeAsString(), before.SerializeAsString());

        proposals.Stop().Unblock();
        env.TestWaitNotification(runtime, addColumnTxId);
        const auto added = DescribePath(runtime, "/MyRoot/Table", true);
        TestDescribeResult(added, {
            NLs::CheckColumns("Table", {"Key1", "Key2", "Value", "Added"}, {}, {"Key1", "Key2"}, true),
        });
        checkBloom(added.GetPathDescription().GetTable(), 0.01);

        alterBloom(NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, txId);
        checkBloom(DescribePath(runtime, "/MyRoot/Table", true).GetPathDescription().GetTable(), 0.5);
    }

    Y_UNIT_TEST(RowTableLocalBloomIndexDropIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        auto byKeyFilterPrefixesSize = [&](const TString& path) {
            return DescribePath(runtime, path, true).GetPathDescription()
                .GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize();
        };

        CreateRowTableWithBloomIndex(runtime, env, txId, "Table");

        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/Table"), 1);

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "idx_bloom_1"
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/idx_bloom_1"), {NLs::PathNotExist});
        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/Table"), 0);
    }

    Y_UNIT_TEST(RowTableLocalBloomIndexDropOneOfMany) {
        // Dropping one bloom index must leave the other index and its ByKeyFilterPrefix intact.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        auto byKeyFilterPrefixesSize = [&](const TString& path) {
            return DescribePath(runtime, path, true).GetPathDescription()
                .GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize();
        };

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "Key1" Type: "Uint64" }
              Columns { Name: "Key2" Type: "Uint64" }
              Columns { Name: "Value" Type: "Utf8" }
              KeyColumnNames: ["Key1", "Key2"]
              PartitionConfig {
                ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
                ByKeyFilterPrefixes { PrefixLength: 2 FalsePositiveProbability: 0.01 }
              }
            }
            IndexDescription {
              Name: "idx_bloom_1"
              Type: EIndexTypeLocalBloomFilter
              State: EIndexStateReady
              KeyColumnNames: ["Key1"]
              BloomFilterDescription { FalsePositiveProbability: 0.01 }
            }
            IndexDescription {
              Name: "idx_bloom_2"
              Type: EIndexTypeLocalBloomFilter
              State: EIndexStateReady
              KeyColumnNames: ["Key1", "Key2"]
              BloomFilterDescription { FalsePositiveProbability: 0.01 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/Table"), 2);

        // Drop only idx_bloom_1 (prefix length 1).
        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "idx_bloom_1"
        )");
        env.TestWaitNotification(runtime, txId);

        // idx_bloom_1 gone; idx_bloom_2 and its prefix (length 2, not 1) survive.
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/idx_bloom_1"), {NLs::PathNotExist});
        NLocalIndexes::CheckLocalIndexReady(runtime, "/MyRoot/Table", "idx_bloom_2",
            NKikimrSchemeOp::EIndexTypeLocalBloomFilter, {"Key1", "Key2"});
        {
            const auto cfg = DescribePath(runtime, "/MyRoot/Table", true).GetPathDescription()
                .GetTable().GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 2);
        }
    }

    Y_UNIT_TEST(RowTableLocalBloomIndexDisableFilter) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        auto byKeyFilterPrefixesSize = [&](const TString& path) {
            return DescribePath(runtime, path, true).GetPathDescription()
                .GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize();
        };

        CreateRowTableWithBloomIndex(runtime, env, txId, "Table");

        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/Table"), 1);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            PartitionConfig {
                EnableFilterByKey: false
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/idx_bloom_1"), {NLs::PathNotExist});
        UNIT_ASSERT_VALUES_EQUAL(byKeyFilterPrefixesSize("/MyRoot/Table"), 0);
    }

    Y_UNIT_TEST(CreatePersQueueGroup) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 1000;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", "");
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"PQGroup_2\""
                        "TotalGroupCount: 10 "
                        "PartitionPerTablet: 10 "
                        "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}");
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"PQGroup_3\""
                        "TotalGroupCount: 10 "
                        "PartitionPerTablet: 3 "
                        "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}");
        TestModificationResult(runtime, txId-3, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusSchemeError);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId-3, txId-2, txId-1, txId});
        expectedDomainPaths += 3;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::Finished,
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(7)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/PQGroup_2", true),
                           {NLs::CheckPartCount("PQGroup_2", 10, 10, 1, 10)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/PQGroup_3", true),
                           {NLs::CheckPartCount("PQGroup_3", 10, 3, 4, 10)});

        TestCreatePQGroup(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"PQGroup_1\""
                        "TotalGroupCount: 100 "
                        "PartitionPerTablet: 10 "
                        "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}"
                        );
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/PQGroup_1", true),
                           {NLs::CheckPartCount("PQGroup_1", 100, 10, 10, 100),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(18),
                            NLs::PathVersionEqual(2),
                            NLs::Finished});
    }

    Y_UNIT_TEST(AlterPersQueueGroup) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 1000;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreatePQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "TotalGroupCount: 4 "
                        "PartitionPerTablet: 3 "
                        "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup"),
                           {NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        // invalid params
        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "TotalGroupCount: 3 "
                        "PartitionPerTablet: 3 ",
                         {NKikimrScheme::StatusInvalidParameter});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "TotalGroupCount: 4 "
                        "PartitionPerTablet: 2 ",
                         {NKikimrScheme::StatusInvalidParameter});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "PartitionPerTablet: 1001 ",
                         {{NKikimrScheme::StatusInvalidParameter, "Invalid partition per tablet count"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "TotalGroupCount: 0 ",
                         {{NKikimrScheme::StatusInvalidParameter, "Invalid total groups count specified: 0"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "PartitionPerTablet: 0 ",
                         {{NKikimrScheme::StatusInvalidParameter, "Invalid partition per tablet count specified: 0"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            PQTabletConfig { PartitionConfig { LifetimeSeconds: 0 } }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid retention period"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            PQTabletConfig { PartitionConfig { LifetimeSeconds: 2678401 } }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid retention period"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            PQTabletConfig {}
        )", {{NKikimrScheme::StatusInvalidParameter, "no PartitionConfig"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            PartitionsToDelete: 1
        )", {{NKikimrScheme::StatusInvalidParameter, "deletion of partitions is not supported yet"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            TotalGroupCount: 5
            PartitionsToAdd { PartitionId: 8 GroupId: 5 }
        )", {{NKikimrScheme::StatusInvalidParameter, "providing TotalGroupCount and PartitionsToAdd"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            PartitionsToAdd { PartitionId: 8 GroupId: 5 }
            PartitionsToAdd { PartitionId: 8 GroupId: 5 }
        )", {{NKikimrScheme::StatusInvalidParameter, "several times in PartitionsToAdd"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            PartitionsToAdd { PartitionId: 8 GroupId: 0 }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid partition group id 0"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            PartitionsToAdd { PartitionId: 8 GroupId: 5 }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid partition group id 5"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            PartitionsToAdd { PartitionId: 0 GroupId: 1 }
        )", {{NKikimrScheme::StatusSchemeError, "Partition already exists: 0"}});
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            BootstrapConfig {}
        )", {{NKikimrScheme::StatusInvalidParameter, "Bootstrap config can be passed only upon creation"}});

        // TODO: describe + alter by PathId

        // same sizes - reconfig
        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "PartitionPerTablet: 3 "); // do not change TotalGroupCount
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup", true),
                           {NLs::CheckPartCount("PQGroup", 4, 3, 2, 4),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "TotalGroupCount: 6 "
                        "PartitionPerTablet: 3 "
                        "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 42}}");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup", true),
                           {NLs::CheckPartCount("PQGroup", 6, 3, 2, 6),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(3)});

        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "TotalGroupCount: 8 "); // do not change PartitionPerTablet
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup", true),
                           {NLs::CheckPartCount("PQGroup", 8, 3, 3, 8),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(4)});

        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "TotalGroupCount: 8 "
                        "PartitionPerTablet: 4 ");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup", true),
                           {NLs::CheckPartCount("PQGroup", 8, 4, 3, 8),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(4)});

        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "TotalGroupCount: 14 "
                        "PartitionPerTablet: 4 ");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup", true),
                           {NLs::CheckPartCount("PQGroup", 14, 4, 4, 14),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(5)});

        // Alter + Alter + reboot
        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup\""
                        "TotalGroupCount: 400 "
                        "PartitionPerTablet: 10 ");
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", "Name: \"PQGroup\"",
                         {NKikimrScheme::StatusMultipleModifications});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup", true),
                           {NLs::CheckPartCount("PQGroup", 14, 4, 4, 14, NKikimrSchemeOp::EPathStateAlter),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(41)});


        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        env.TestWaitNotification(runtime, txId-1);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup", true),
                           {NLs::CheckPartCount("PQGroup", 400, 10, 40, 400),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(41)});
    }

    Y_UNIT_TEST(PQGroupsCount) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 1000;

        // Initially the domain has no PQ groups.
        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PQGroupsInsideDomain(0),
                            NLs::PQPartitionsInsideDomain(0)});

        // Create first topic with 4 partitions.
        TestCreatePQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup_1\""
                        "TotalGroupCount: 4 "
                        "PartitionPerTablet: 2 "
                        "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PQGroupsInsideDomain(1),
                            NLs::PQPartitionsInsideDomain(4)});

        // Create second topic with 6 partitions.
        TestCreatePQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup_2\""
                        "TotalGroupCount: 6 "
                        "PartitionPerTablet: 3 "
                        "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PQGroupsInsideDomain(2),
                            NLs::PQPartitionsInsideDomain(10)});

        // Altering an existing topic must not change the topic count
        // even when the partition count grows.
        TestAlterPQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup_2\""
                        "TotalGroupCount: 8 "
                        "PartitionPerTablet: 3 "
                        "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PQGroupsInsideDomain(2),
                            NLs::PQPartitionsInsideDomain(12)});

        // Drop the first topic.
        TestDropPQGroup(runtime, ++txId, "/MyRoot", "PQGroup_1");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PQGroupsInsideDomain(1),
                            NLs::PQPartitionsInsideDomain(8)});

        // Drop the second topic - the domain is empty again.
        TestDropPQGroup(runtime, ++txId, "/MyRoot", "PQGroup_2");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PQGroupsInsideDomain(0),
                            NLs::PQPartitionsInsideDomain(0)});
    }

    Y_UNIT_TEST(PQGroupsCountAfterReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 1000;

        TestCreatePQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup_A\""
                        "TotalGroupCount: 3 "
                        "PartitionPerTablet: 1 "
                        "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}");
        env.TestWaitNotification(runtime, txId);

        TestCreatePQGroup(runtime, ++txId, "/MyRoot",
                        "Name: \"PQGroup_B\""
                        "TotalGroupCount: 5 "
                        "PartitionPerTablet: 1 "
                        "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PQGroupsInsideDomain(2),
                            NLs::PQPartitionsInsideDomain(8)});

        // Reboot SchemeShard - the counter must be recovered from persisted state.
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PQGroupsInsideDomain(2),
                            NLs::PQPartitionsInsideDomain(8)});
    }

    Y_UNIT_TEST(CreatePersQueueGroupWithKeySchema) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Partition count and partition boundaries mismatch
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 2 }
            }
            PartitionBoundaries {
                Tuple { Optional { Uint32: 1000 } }
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        // Missing key schema
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            TotalGroupCount: 2
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
            }
            PartitionBoundaries {
                Tuple { Optional { Uint32: 1000 } }
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        // Invalid partition boundary
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            TotalGroupCount: 2
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 2 }
            }
            PartitionBoundaries {
                Tuple { Optional { Uint32: 1000 } }
                Tuple { Optional { Uint32: 2000 } }
            }
        )", {NKikimrScheme::StatusSchemeError});

        // Invalid type
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            TotalGroupCount: 2
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 0 }
            }
            PartitionBoundaries {
                Tuple { Optional { Uint32: 1000 } }
            }
        )", {NKikimrScheme::StatusSchemeError});

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup1"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 2 }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup1", true), {
            NLs::CheckPartCount("PQGroup1", 1, 1, 1, 1),
        });

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup2"
            TotalGroupCount: 2
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 2 }
            }
            PartitionBoundaries {
                Tuple { Optional { Uint32: 1000 } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup2", true), {
            NLs::CheckPartCount("PQGroup2", 2, 1, 2, 2),
        });

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup3"
            TotalGroupCount: 2
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 2 }
                PartitionKeySchema { Name: "key2" TypeId: 2 }
            }
            PartitionBoundaries {
                Tuple { Optional { Uint32: 1000 } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup3", true), {
            NLs::CheckPartCount("PQGroup3", 2, 1, 2, 2),
        });

        // pg type
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup4"
            TotalGroupCount: 2
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 0x3000 TypeInfo { PgTypeId: 23 } }
            }
            PartitionBoundaries {
                Tuple { Optional { Text: "1000" } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup4", true), {
            NLs::CheckPartCount("PQGroup4", 2, 1, 2, 2),
        });

        // decimal type
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup5"
            TotalGroupCount: 2
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 4865 TypeInfo { DecimalPrecision: 35 DecimalScale: 10 } }
            }
            PartitionBoundaries {
                Tuple { Optional { Low128: 0 Hi128: 0 } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup5", true), {
            NLs::CheckPartCount("PQGroup5", 2, 1, 2, 2),
        });
    }

    Y_UNIT_TEST(AlterPersQueueGroupWithKeySchema) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionKeySchema { Name: "key1" TypeId: 2 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // change partition count
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            TotalGroupCount: 2
        )", {NKikimrScheme::StatusInvalidParameter});

        // add partitions
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            PartitionsToAdd { PartitionId: 1 GroupId: 1 }
        )", {NKikimrScheme::StatusInvalidParameter});

        // change key schema
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            PQTabletConfig {
                PartitionKeySchema { Name: "key2" TypeId: 2 }
            }
        )", {NKikimrScheme::StatusInvalidParameter});
    }

    Y_UNIT_TEST(CreatePersQueueGroupWithInvalidPartitionParams) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                PartitionStrategy {
                    MinPartitionCount: 5
                    MaxPartitionCount: 1
                    PartitionStrategyType: CAN_SPLIT_AND_MERGE
                }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid min and max partition count"}});

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "PQGroup"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
            }
            PartitionsToAdd { PartitionId: 1 GroupId: 1 }
        )", {NKikimrScheme::StatusSchemeError});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQGroup"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(CreatePersQueueGroupValidationBoundaries) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "DeleteOnCreate"
            TotalGroupCount: 1
            PQTabletConfig { PartitionConfig { LifetimeSeconds: 10 } }
            PartitionsToDelete: 1
        )", {{NKikimrScheme::StatusSchemeError, "trying to delete partitions from not created PQGroup"}});
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "ZeroCount"
            TotalGroupCount: 0
            PartitionPerTablet: 1
            PQTabletConfig { PartitionConfig { LifetimeSeconds: 10 } }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid total partition count specified: 0"}});
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "MissingTabletConfig"
            TotalGroupCount: 1
            PartitionPerTablet: 1
        )", {{NKikimrScheme::StatusSchemeError, "No PQTabletConfig specified"}});
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "MissingPartitionConfig"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {}
        )", {{NKikimrScheme::StatusSchemeError, "no PartitionConfig"}});
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "ZeroRetention"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig { PartitionConfig { LifetimeSeconds: 0 } }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid retention period"}});
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "NegativeRetention"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig { PartitionConfig { LifetimeSeconds: -1 } }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid retention period"}});
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "TooLongRetention"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig { PartitionConfig { LifetimeSeconds: 2678401 } }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid retention period"}});
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "ZeroPartsPerTablet"
            TotalGroupCount: 1
            PartitionPerTablet: 0
            PQTabletConfig { PartitionConfig { LifetimeSeconds: 10 } }
        )", {{NKikimrScheme::StatusSchemeError, "Invalid partition per tablet count specified: 0"}});
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "TooManyPartsPerTablet"
            TotalGroupCount: 1
            PartitionPerTablet: 1001
            PQTabletConfig { PartitionConfig { LifetimeSeconds: 10 } }
        )", {{NKikimrScheme::StatusSchemeError, "Invalid partition per tablet count specified: 1001"}});

        TString tooManyChannels = R"(
            Name: "TooManyChannels"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig { PartitionConfig { LifetimeSeconds: 10
        )";
        // Hive supports at most 256 tablet channels.
        for (ui32 i = 0; i <= 256; ++i) {
            tooManyChannels += " ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" }";
        }
        tooManyChannels += "} }";
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", tooManyChannels,
                          {{NKikimrScheme::StatusInvalidParameter, "ExplicitChannelProfiles"}});

        for (const auto& name : {"DeleteOnCreate", "ZeroCount", "MissingTabletConfig", "MissingPartitionConfig", "ZeroRetention",
                                 "NegativeRetention", "TooLongRetention", "ZeroPartsPerTablet", "TooManyPartsPerTablet",
                                 "TooManyChannels"}) {
            TestDescribeResult(DescribePath(runtime, TStringBuilder() << "/MyRoot/" << name), {NLs::PathNotExist});
        }
    }

    Y_UNIT_TEST(PersQueueGroupWriteSpeedLimit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        constexpr ui64 excessiveWriteSpeed = (ui64(1) << 32) + 50 * 1024 * 1024;
        const TString writeSpeed = ToString(excessiveWriteSpeed);

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
            Name: "CreateTooFast"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 3600
                    WriteSpeedInBytesPerSecond: )" << writeSpeed << R"(
                }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid write speed"}});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/CreateTooFast"), {NLs::PathNotExist});

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "AlterTooFast"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig { PartitionConfig { LifetimeSeconds: 3600 } }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterPQGroup(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
            Name: "AlterTooFast"
            PQTabletConfig {
                PartitionConfig {
                    WriteSpeedInBytesPerSecond: )" << writeSpeed << R"(
                }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Invalid write speed"}});
    }

    Y_UNIT_TEST(TopicMeteringMode) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                MeteringMode: METERING_MODE_REQUEST_UNITS
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/Topic1"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
                    UNIT_ASSERT(config.HasMeteringMode());
                    UNIT_ASSERT(config.GetMeteringMode() == NKikimrPQ::TPQTabletConfig::METERING_MODE_REQUEST_UNITS);
                }
            }
        );

        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/Topic1"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
                    UNIT_ASSERT(config.HasMeteringMode());
                    UNIT_ASSERT(config.GetMeteringMode() == NKikimrPQ::TPQTabletConfig::METERING_MODE_RESERVED_CAPACITY);
                }
            }
        );

        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic2"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/Topic2"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
                    UNIT_ASSERT(!config.HasMeteringMode());
                }
            }
        );
    }

    Y_UNIT_TEST(TopicSourceIdMappingById) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableTopicSourceIdMappingById(true);
        UNIT_ASSERT(runtime.GetAppData().PQConfig.GetTopicsAreFirstClassCitizen());
        ui64 txId = 100;

        // On create the topic gets a server-generated unique Id (its LocalPathId)
        // with the sentinel IdTxStep == 0 ("filled at create": no name-keyed fallback
        // for writers).
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        ui64 topicId = 0;
        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/Topic1"), {
                NLs::PathExist,
                NLs::Finished, [&] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
                    UNIT_ASSERT(config.HasId());
                    UNIT_ASSERT(config.GetId().GetId() != 0);
                    UNIT_ASSERT_VALUES_EQUAL(config.GetId().GetOwnerId(), TTestTxConfig::SchemeShard);
                    UNIT_ASSERT_VALUES_EQUAL(config.GetId().GetTxStep(), 0);
                    topicId = config.GetId().GetId();
                }
            }
        );

        // Alter must preserve the existing Id and its IdTxStep.
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 20 }
                Id { Id: 987654321 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/Topic1"), {
                NLs::PathExist,
                NLs::Finished, [&] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
                    UNIT_ASSERT_VALUES_EQUAL(config.GetId().GetId(), topicId);
                    UNIT_ASSERT_VALUES_EQUAL(config.GetId().GetOwnerId(), TTestTxConfig::SchemeShard);
                    UNIT_ASSERT_VALUES_EQUAL(config.GetId().GetTxStep(), 0);
                }
            }
        );

        // With the feature flag off no Id is generated.
        runtime.GetAppData().FeatureFlags.SetEnableTopicSourceIdMappingById(false);
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic2"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/Topic2"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
                    UNIT_ASSERT(!config.HasId());
                }
            }
        );

        // Back-fill with Id is only allowed for federation topics, not FirstClassCitizen topics.
        // For FirstClassCitizen topics, the Id in the alter request is ignored and cleared.
        runtime.GetAppData().FeatureFlags.SetEnableTopicSourceIdMappingById(true);
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic2"
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                Id { Id: 987654321 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/Topic2"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
                    // Id must be cleared for FirstClassCitizen topics; back-fill is only for federation.
                    UNIT_ASSERT(!config.HasId());
                }
            }
        );

        // Federation back-fill: switch to federation mode and create a topic without an Id.
        runtime.GetAppData().PQConfig.SetTopicsAreFirstClassCitizen(false);
        runtime.GetAppData().FeatureFlags.SetEnableTopicSourceIdMappingById(false);
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic3"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                DC: "dc1"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/Topic3"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
                    UNIT_ASSERT(!config.HasId());
                }
            }
        );

        // Back-fill: an alter that fills an empty Id for a federation topic captures the alter's plan step
        // (non-zero) so writers keep the name-keyed fallback during the window.
        runtime.GetAppData().FeatureFlags.SetEnableTopicSourceIdMappingById(true);
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic3"
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                DC: "dc1"
                Id { Id: 987654321, OwnerId: 123456, TxStep: 654321 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        ui64 txStep = 0;
        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/Topic3"), {
                NLs::PathExist,
                NLs::Finished, [&txStep] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
                    UNIT_ASSERT_VALUES_EQUAL(config.GetId().GetId(), 987654321u);
                    UNIT_ASSERT_VALUES_EQUAL(config.GetId().GetOwnerId(), 123456);
                    UNIT_ASSERT(config.GetId().HasTxStep());
                    UNIT_ASSERT(config.GetId().GetTxStep() > 0);
                    UNIT_ASSERT(config.GetId().GetTxStep() != 654321); // ignore provided in alter
                    txStep = config.GetId().GetTxStep();
                }
            }
        );

        // A subsequent alter must not change the back-filled Id or its step.
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic3"
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 30 }
                DC: "dc1"
                Id { Id: 111222333, TxStep: 654321 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(
            DescribePath(runtime, "/MyRoot/Topic3"), {
                NLs::PathExist,
                NLs::Finished, [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
                    UNIT_ASSERT_VALUES_EQUAL(config.GetId().GetId(), 987654321u);
                    UNIT_ASSERT_VALUES_EQUAL(config.GetId().GetTxStep(), txStep);
                }
            }
        );
    }

    Y_UNIT_TEST(DropTable) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 1000;

        TString tcfg1 = "Name: \"Table\""
            "Columns { Name: \"RowId\"      Type: \"Uint64\"}"
            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
            "KeyColumnNames: [\"RowId\"]";

        TString tcfg2 = "Name: \"PartTable\""
                    "Columns { Name: \"key1\"       Type: \"Uint32\"}"
                    "Columns { Name: \"key2\"       Type: \"Utf8\"}"
                    "Columns { Name: \"key3\"       Type: \"Uint64\"}"
                    "Columns { Name: \"value\"      Type: \"Utf8\"}"
                    "KeyColumnNames: [\"key1\", \"key2\", \"key3\"]"
                    "UniformPartitionsCount: 10";

        TestMkDir(runtime, ++txId, "/MyRoot", "Ops");

        TestDropTable(runtime, ++txId, "/MyRoot/Ops", "Table", {NKikimrScheme::StatusPathDoesNotExist});

        Cdbg << "Create, Drop (simple table)" << Endl;
        TestCreateTable(runtime, ++txId, "/MyRoot/Ops", tcfg1);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/Table", true),
                           {NLs::Finished});

        TestRmDir(runtime, ++txId, "/MyRoot", "Ops", {NKikimrScheme::StatusNameConflict});

        TestDropTable(runtime, ++txId, "/MyRoot/Ops", "Table");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/Table"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops"),
                           {NLs::NoChildren});

        env.TestWaitTabletDeletion(runtime, TTestTxConfig::FakeHiveTablets);


        Cdbg << "Create, Drop (partitioned table)" << Endl;
        TestCreateTable(runtime, ++txId, "/MyRoot/Ops", tcfg2);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/PartTable", true),
                           {NLs::Finished});

        TestRmDir(runtime, ++txId, "/MyRoot", "Ops", {NKikimrScheme::StatusNameConflict});

        TestDropTable(runtime, ++txId, "/MyRoot/Ops", "PartTable");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/Table"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops"),
                           {NLs::NoChildren});

        env.TestWaitTabletDeletion(runtime, TTestTxConfig::FakeHiveTablets+1);
    }

    Y_UNIT_TEST(DropTableById) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 1000;

        TString tcfg = "Name: \"Table\""
            "Columns { Name: \"RowId\"      Type: \"Uint64\"}"
            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
            "KeyColumnNames: [\"RowId\"]";

        //

        Cdbg << "Create, Drop (simple table)" << Endl;
        TestCreateTable(runtime, ++txId, "/MyRoot", tcfg);
        env.TestWaitNotification(runtime, txId);

        const auto describeResult = DescribePath(runtime, "/MyRoot/Table");
        const auto tablePathId = describeResult.GetPathId();
        TestDescribeResult(describeResult, {NLs::Finished});

        TestDropTable(runtime, ++txId, tablePathId);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(1)});

        env.TestWaitTabletDeletion(runtime, TTestTxConfig::FakeHiveTablets);
    }

    Y_UNIT_TEST(DropPQ) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 1000;

        TString tableConfig = "Name: \"DropMeBaby\""
            "Columns { Name: \"RowId\"      Type: \"Uint64\"}"
            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
            "KeyColumnNames: [\"RowId\"]";

        TString pqGroupConfig = "Name: \"DropMeBaby\""
            "TotalGroupCount: 100 "
            "PartitionPerTablet: 10 "
            "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}";

        TString pqGroupConfig1 = "Name: \"DropMeBaby\""
            "TotalGroupCount: 2 "
            "PartitionPerTablet: 1 "
            "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}";

        TString pqGroupAlter = "Name: \"DropMeBaby\""
                "TotalGroupCount: 3 ";

        TestMkDir(runtime, ++txId, "/MyRoot", "Ops");

        TestDropPQGroup(runtime, ++txId, "/MyRoot/Ops", "DropMeBaby", {NKikimrScheme::StatusPathDoesNotExist});

        TestCreatePQGroup(runtime, ++txId, "/MyRoot/Ops", pqGroupConfig);
        env.TestWaitNotification(runtime, {txId, txId-1, txId-2});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops"),
                           {NLs::Finished});

        TestRmDir(runtime, ++txId, "/MyRoot", "Ops", {NKikimrScheme::StatusNameConflict});

        TestDropPQGroup(runtime, ++txId, "/MyRoot/Ops", "DropMeBaby");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops"),
                           {NLs::NoChildren});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/DropMeBaby"),
                           {NLs::PathNotExist});

        // check config after Drop

        TestCreatePQGroup(runtime, ++txId, "/MyRoot/Ops", pqGroupConfig1);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/DropMeBaby", true),
                           {NLs::CheckPartCount("DropMeBaby", 2, 1, 2, 2)});

        TestAlterPQGroup(runtime, ++txId, "/MyRoot/Ops", pqGroupAlter);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/DropMeBaby", true),
                           {NLs::CheckPartCount("DropMeBaby", 3, 1, 3, 3)});

        TestDropPQGroup(runtime, ++txId, "/MyRoot/Ops", "DropMeBaby");
        env.TestWaitNotification(runtime, txId);

        TestCreatePQGroup(runtime, ++txId, "/MyRoot/Ops", pqGroupConfig1);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/DropMeBaby", true),
                           {NLs::CheckPartCount("DropMeBaby", 2, 1, 2, 2)});

        TestDropPQGroup(runtime, ++txId, "/MyRoot/Ops", "DropMeBaby");
        env.TestWaitNotification(runtime, txId);

        //

        TestCreateTable(runtime, ++txId, "/MyRoot/Ops", tableConfig);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/DropMeBaby", true),
                           {NLs::Finished});

        TestRmDir(runtime, ++txId, "/MyRoot", "Ops", {NKikimrScheme::StatusNameConflict});

        TestDropTable(runtime, ++txId, "/MyRoot/Ops", "DropMeBaby");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops"),
                           {NLs::NoChildren});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/DropMeBaby"),
                           {NLs::PathNotExist});

        //

        Cdbg << "Create + Drop + Drop" << Endl;
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot/Ops", pqGroupConfig);
        auto pVer = TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/DropMeBaby"));
        AsyncDropPQGroup(runtime, ++txId, "/MyRoot/Ops", "DropMeBaby");
        AsyncForceDropUnsafe(runtime, ++txId, pVer.PathId.LocalPathId);

        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResults(runtime, txId-1, {NKikimrScheme::StatusAccepted, NKikimrScheme::StatusMultipleModifications});
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);

        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        env.TestWaitNotification(runtime, {txId, txId-1, txId-2});
        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+20));

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops/DropMeBaby"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops"),
                           {NLs::NoChildren,
                            NLs::PathExist});

        TestRmDir(runtime, ++txId, "/MyRoot", "Ops");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Ops"),
                           {NLs::PathNotExist});

        TestRmDir(runtime, ++txId, "/MyRoot", "Ops", {NKikimrScheme::StatusPathDoesNotExist});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+40));
    }

    Y_UNIT_TEST(ParallelModifying) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 1000;

        TString pqGroupConfig = "Name: \"Isolda\""
            "TotalGroupCount: 40 "
            "PartitionPerTablet: 10 "
            "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}";

        TString pqGroupAlter = "Name: \"Isolda\""
            "TotalGroupCount: 100 ";

        Cdbg << "Create + Drop + Create" << Endl;
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", pqGroupConfig);
        AsyncDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", pqGroupConfig);
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-2, txId-1, txId});

        TestDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        env.TestWaitNotification(runtime, txId);

        Cdbg << "Create + Create + Drop" << Endl;
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", pqGroupConfig);
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", pqGroupConfig);
        AsyncDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-2, txId-1, txId});

        TestDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        env.TestWaitNotification(runtime, txId);

        Cdbg << "Create + Alter + Drop" << Endl;
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", pqGroupConfig);
        AsyncAlterPQGroup(runtime, ++txId, "/MyRoot", pqGroupAlter);
        AsyncDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-2, txId-1, txId});

        TestDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        env.TestWaitNotification(runtime, txId);

        Cdbg << "Create + Drop + Alter" << Endl;
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", pqGroupConfig);
        AsyncDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        AsyncAlterPQGroup(runtime, ++txId, "/MyRoot", pqGroupAlter);
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-2, txId-1, txId});

        TestDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        env.TestWaitNotification(runtime, txId);

        Cdbg << "Create + Drop + Drop" << Endl;
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", pqGroupConfig);
        AsyncDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        AsyncDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-2, txId-1, txId});

        TestDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        env.TestWaitNotification(runtime, txId);

        Cdbg << "Create + Alter + Create + Drop" << Endl;
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", pqGroupConfig);
        AsyncAlterPQGroup(runtime, ++txId, "/MyRoot", pqGroupAlter);
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", pqGroupConfig);
        AsyncDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        TestModificationResult(runtime, txId-3, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-3, txId-2, txId-1, txId});

        TestDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        env.TestWaitNotification(runtime, txId);

        Cdbg << "Create + Alter + Alter + Drop" << Endl;
        AsyncCreatePQGroup(runtime, ++txId, "/MyRoot", pqGroupConfig);
        AsyncAlterPQGroup(runtime, ++txId, "/MyRoot", pqGroupAlter);
        AsyncAlterPQGroup(runtime, ++txId, "/MyRoot", pqGroupAlter);
        AsyncDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        TestModificationResult(runtime, txId-3, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-3, txId-2, txId-1, txId});

        TestDropPQGroup(runtime, ++txId, "/MyRoot", "Isolda");
        env.TestWaitNotification(runtime, txId);

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+40));
    }

    Y_UNIT_TEST(DropPQFail) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TString pqGroupConfig = "Name: \"Isolda\""
                                "TotalGroupCount: 100 "
                                "PartitionPerTablet: 10 "
                                "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}";

        const char * path = "/MyRoot/A/B/C/D/I/F";
        AsyncMkDir(runtime, ++txId, "/MyRoot", "A");
        AsyncMkDir(runtime, ++txId, "/MyRoot/A", "B");
        AsyncMkDir(runtime, ++txId, "/MyRoot/A/B", "C");
        AsyncMkDir(runtime, ++txId, "/MyRoot/A/B/C", "D");
        AsyncMkDir(runtime, ++txId, "/MyRoot/A/B/C/D", "I");
        AsyncMkDir(runtime, ++txId, "/MyRoot/A/B/C/D/I", "F");
        AsyncCreatePQGroup(runtime, ++txId, path, pqGroupConfig);
        AsyncDropPQGroup(runtime, ++txId, path, "Isolda");
        SkipModificationReply(runtime, 8);
        env.TestWaitNotification(runtime, xrange(txId-7, txId+1));

        TestDescribeResult(DescribePath(runtime, TString(path) + "/Isolda"),
                           {NLs::Finished});

        TestDropPQGroup(runtime, ++txId, path, "Isolda");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, TString(path) + "/Isolda"),
                           {NLs::PathNotExist});

        Cdbg << "Create + Drop (fail) + Drop" << Endl;
        AsyncCreatePQGroup(runtime, ++txId, path, pqGroupConfig);
        AsyncDropPQGroup(runtime, ++txId, path, "Isolda");
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId-1, txId});

        TestDropPQGroup(runtime, ++txId, path, "Isolda");
        env.TestWaitNotification(runtime, txId);

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+5));
    }

    Y_UNIT_TEST(DropPQAbort) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        //using ESts = NKikimrScheme::EStatus;

        const TString basePath = "/MyRoot/A/B/C/D/I/F";
        const TString pqPath = basePath + "/Isolda";

        TString pqGroupConfig = "Name: \"Isolda\""
            "TotalGroupCount: 1 "
            "PartitionPerTablet: 10 "
            "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}";

        TString pqGroupBigConfig = "Name: \"Isolda\""
            "TotalGroupCount: 1000 "
            "PartitionPerTablet: 10 "
            "PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}";

        TString pqGroupBigAlter = "Name: \"Isolda\""
            "TotalGroupCount: 1000 ";

        AsyncMkDir(runtime, ++txId, "/MyRoot", "A");
        AsyncMkDir(runtime, ++txId, "/MyRoot/A", "B");
        AsyncMkDir(runtime, ++txId, "/MyRoot/A/B", "C");
        AsyncMkDir(runtime, ++txId, "/MyRoot/A/B/C", "D");
        AsyncMkDir(runtime, ++txId, "/MyRoot/A/B/C/D", "I");
        AsyncMkDir(runtime, ++txId, "/MyRoot/A/B/C/D/I", "F");
        Cdbg << "N*MkDir + CreatePQ (big) + Drop (abort)" << Endl;
        AsyncCreatePQGroup(runtime, ++txId, basePath, pqGroupBigConfig);
        AsyncDropPQGroup(runtime, ++txId, basePath, "Isolda");
        auto pVer = TestDescribeResult(DescribePath(runtime, pqPath));
        AsyncForceDropUnsafe(runtime, ++txId, pVer.PathId.LocalPathId);
        TestModificationResult(runtime, txId-8, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-7, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-6, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-5, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-4, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-3, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, xrange(txId - 8, txId + 1));

        TestDescribeResult(DescribePath(runtime, pqPath),
                           {NLs::PathNotExist});

        TestCreatePQGroup(runtime, ++txId, basePath, pqGroupBigConfig);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, pqPath),
                           {NLs::PathExist});

        Cdbg << "AlterPQ (big) + Drop (abort)" << Endl;
        AsyncAlterPQGroup(runtime, ++txId, basePath, pqGroupBigAlter);
        AsyncDropPQGroup(runtime, ++txId, basePath, "Isolda");
        pVer = TestDescribeResult(DescribePath(runtime, pqPath));
        AsyncForceDropUnsafe(runtime, ++txId, pVer.PathId.LocalPathId);
        TestModificationResult(runtime, txId-2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusMultipleModifications);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, {txId-2, txId-1, txId});

        TestDescribeResult(DescribePath(runtime, pqPath),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+20));
    }

    Y_UNIT_TEST(PQGroupExplicitChannels) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");

        // Cannot create a group with 2 channels
        TestCreatePQGroup(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"PQGroup_1\""
                        "TotalGroupCount: 10 "
                        "PartitionPerTablet: 10 "
                        "PQTabletConfig { PartitionConfig { "
                        "  LifetimeSeconds : 10 "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "} }",
                        {NKikimrScheme::StatusInvalidParameter});

        // It's ok to create a group with 4 channels
        TestCreatePQGroup(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"PQGroup_1\""
                        "TotalGroupCount: 10 "
                        "PartitionPerTablet: 10 "
                        "PQTabletConfig { PartitionConfig { "
                        "  LifetimeSeconds : 10 "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-2\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-2\" } "
                        "} }");
        env.TestWaitNotification(runtime, txId);

        for (const auto& kv : env.GetHiveState()->Tablets) {
            if (kv.second.Type == ETabletType::PersQueue) {
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels.size(), 4u);
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[0].GetStoragePoolName(), "pool-1");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[1].GetStoragePoolName(), "pool-1");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[2].GetStoragePoolName(), "pool-2");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[3].GetStoragePoolName(), "pool-2");
            }
        }

        // Add more tablets, channels shouldn't change
        TestAlterPQGroup(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"PQGroup_1\""
                        "TotalGroupCount: 11 "
                        "PartitionPerTablet: 11 "
                        "PQTabletConfig { PartitionConfig { "
                        "  LifetimeSeconds : 10 "
                        "} }");
        env.TestWaitNotification(runtime, txId);

        // One more time, we should still use explicit channel profiles
        TestAlterPQGroup(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"PQGroup_1\""
                        "TotalGroupCount: 12 "
                        "PartitionPerTablet: 12 "
                        "PQTabletConfig { PartitionConfig { "
                        "  LifetimeSeconds : 10 "
                        "} }");
        env.TestWaitNotification(runtime, txId);

        for (const auto& kv : env.GetHiveState()->Tablets) {
            if (kv.second.Type == ETabletType::PersQueue) {
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels.size(), 4u);
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[0].GetStoragePoolName(), "pool-1");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[1].GetStoragePoolName(), "pool-1");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[2].GetStoragePoolName(), "pool-2");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[3].GetStoragePoolName(), "pool-2");
            }
        }

        // Add more channels, tablets should be recreated
        TestAlterPQGroup(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"PQGroup_1\""
                        "TotalGroupCount: 12 "
                        "PartitionPerTablet: 12 "
                        "PQTabletConfig { PartitionConfig { "
                        "  LifetimeSeconds : 10 "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-2\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-2\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-2\" } "
                        "} }");
        env.TestWaitNotification(runtime, txId);

        for (const auto& kv : env.GetHiveState()->Tablets) {
            if (kv.second.Type == ETabletType::PersQueue) {
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels.size(), 5u);
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[0].GetStoragePoolName(), "pool-1");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[1].GetStoragePoolName(), "pool-1");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[2].GetStoragePoolName(), "pool-2");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[3].GetStoragePoolName(), "pool-2");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[4].GetStoragePoolName(), "pool-2");
            }
        }

        // Cannot reduce the number of channels back to 4
        TestAlterPQGroup(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"PQGroup_1\""
                        "TotalGroupCount: 12 "
                        "PartitionPerTablet: 12 "
                        "PQTabletConfig { PartitionConfig { "
                        "  LifetimeSeconds : 10 "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-2\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-2\" } "
                        "} }",
                        {NKikimrScheme::StatusInvalidParameter});

        // Changing pool kinds, tablets should be recreated
        TestAlterPQGroup(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"PQGroup_1\""
                        "TotalGroupCount: 12 "
                        "PartitionPerTablet: 12 "
                        "PQTabletConfig { PartitionConfig { "
                        "  LifetimeSeconds : 10 "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "  ExplicitChannelProfiles { PoolKind: \"pool-kind-1\" } "
                        "} }");
        env.TestWaitNotification(runtime, txId);

        for (const auto& kv : env.GetHiveState()->Tablets) {
            if (kv.second.Type == ETabletType::PersQueue) {
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels.size(), 5u);
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[0].GetStoragePoolName(), "pool-1");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[1].GetStoragePoolName(), "pool-1");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[2].GetStoragePoolName(), "pool-1");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[3].GetStoragePoolName(), "pool-1");
                UNIT_ASSERT_VALUES_EQUAL(kv.second.BoundChannels[4].GetStoragePoolName(), "pool-1");
            }
        }
    }

    Y_UNIT_TEST(Restart) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");
        AsyncMkDir(runtime, ++txId, "/MyRoot/DirA", "SubDirA");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA",
                            "Name: \"Table1\""
                            "Columns { Name: \"RowId\"      Type: \"Uint64\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"RowId\"]");
        AsyncMkDir(runtime, ++txId, "/MyRoot/DirA/SubDirA", "AAA");
        AsyncMkDir(runtime, ++txId, "/MyRoot/DirA/SubDirA", "BBB");
        AsyncMkDir(runtime, ++txId, "/MyRoot/DirA/SubDirA", "CCC");

        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::PathExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/SubDirA"),
                           {NLs::PathExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/Table1"),
                           {NLs::PathExist,
                            NLs::IsTable});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/SubDirA"),
                           {NLs::PathExist,
                            NLs::ChildrenCount(3)});

        TestMkDir(runtime, ++txId, "/MyRoot/DirA/SubDirA", "DDD");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/SubDirA/DDD"),
                           {NLs::PathExist});

        env.TestWaitNotification(runtime, xrange(txId-6, txId+1));

    }

    Y_UNIT_TEST(ReadOnlyMode) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        AsyncMkDir(runtime, ++txId, "/MyRoot", "SubDirA");
        AsyncCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table1\""
                            "Columns { Name: \"RowId\"      Type: \"Uint64\"}"
                            "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                            "KeyColumnNames: [\"RowId\"]");
        // Set ReadOnly
        SetSchemeshardReadOnlyMode(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // Verify that table creation successfully finished
        env.TestWaitNotification(runtime, txId);

        // Check that describe works
        TestDescribeResult(DescribePath(runtime, "/MyRoot/SubDirA"),
                           {NLs::Finished});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                           {NLs::Finished,
                            NLs::IsTable});

        // Check that new modifications fail
        TestMkDir(runtime, ++txId, "/MyRoot", "SubDirBBBB", {NKikimrScheme::StatusReadOnly});
        TestCreateTable(runtime, ++txId, "/MyRoot",
                                "Name: \"Table1\""
                                    "Columns { Name: \"RowId\"      Type: \"Uint64\"}"
                                    "Columns { Name: \"Value\"      Type: \"Utf8\"}"
                                    "KeyColumnNames: [\"RowId\"]",
                                {NKikimrScheme::StatusReadOnly});

        // Disable ReadOnly
        SetSchemeshardReadOnlyMode(runtime, false);
        sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // Check that modifications now work again
        TestMkDir(runtime, ++txId, "/MyRoot", "SubDirBBBB");
    }

    Y_UNIT_TEST(PathErrors) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        auto tableDescr = [=] (const TString& name) {
            return Sprintf(R"(Name: "%s"
                Columns { Name: "RowId" Type: "Uint64" }
                KeyColumnNames: ["RowId"]
            )", name.c_str());
        };

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        env.TestWaitNotification(runtime, txId);

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA", {NKikimrScheme::StatusAlreadyExists});
        TestCreateTable(runtime, ++txId, "/MyRoot", tableDescr("DirA"), {NKikimrScheme::StatusNameConflict});
        TestMkDir(runtime, ++txId, "/MyRoot/DirA/SubDirA", "AAA", {NKikimrScheme::StatusPathDoesNotExist});

        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA", tableDescr("Table1"));
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA/", tableDescr("Table1"));
        TestModificationResult(runtime, txId-1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId, txId-1});

        TestCreateTable(runtime, ++txId, "/MyRoot/DirA/", tableDescr("Table1"), {NKikimrScheme::StatusAlreadyExists});
        TestMkDir(runtime, ++txId, "/MyRoot/DirA", "Table1", {NKikimrScheme::StatusNameConflict});
        TestMkDir(runtime, ++txId, "/MyRoot/DirA/Table1", "CCC", {NKikimrScheme::StatusPathIsNotDirectory});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/"),
                           {NLs::Finished});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::Finished});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/Table1"),
                           {NLs::IsTable,
                            NLs::Finished});

        TestCreateTable(runtime, ++txId, "/MyRoot/DirA", tableDescr("/WrongPath"), {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot/DirA", tableDescr("WrongPath/"), {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot/DirA", tableDescr("Table1/WrongPath"), {NKikimrScheme::StatusPathIsNotDirectory});
    }

    Y_UNIT_TEST(SchemeErrors) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table2\""
                            "Columns { Name: \"RowId\"      Type: \"BlaBlaType\"}"
                            "KeyColumnNames: [\"RowId\"]",
                        {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table2\""
                            "Columns { Name: \"RowId\"      Type: \"Uint32\"}",
                        {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table2\""
                            "Columns { Name: \"RowId\"      Type: \"Uint32\"}"
                            "KeyColumnNames: [\"AAAA\"]",
                        {NKikimrScheme::StatusSchemeError});
        TestCreateTable(runtime, ++txId, "/MyRoot/DirA",
                        "Name: \"Table2\""
                            "Columns { Name: \"RowId\"      Type: \"Uint32\"}"
                            "KeyColumnNames: [\"RowId\", \"RowId\"]",
                        {NKikimrScheme::StatusSchemeError});
    }

    Y_UNIT_TEST(ManyDirs) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 initialDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        ui64 num = 500;
        ui64 txId = 123;
        TSet<ui64> ids;

        for (ui32 id = 0; id < num; ++id) {
            AsyncMkDir(runtime, ++txId, "/MyRoot", Sprintf("Dir_%u", id));
            ids.insert(txId);
        }
        env.TestWaitNotification(runtime, ids);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(initialDomainPaths + num),
                            NLs::ChildrenCount(1 + num)});

        ids.clear();
        for (ui32 id = 0; id < num; ++id) {
            AsyncRmDir(runtime, ++txId, "/MyRoot", Sprintf("Dir_%u", id));
            ids.insert(txId);
        }
        env.TestWaitNotification(runtime, ids);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(initialDomainPaths),
                            NLs::ChildrenCount(1)});
    }

    Y_UNIT_TEST(NestedDirs) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 initialDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        ui64 txId = 123;
        TSchemeLimits limits;

        TString path = "/MyRoot";
        TSet<ui64> ids;
        for (ui32 i = 1; i < limits.MaxDepth; ++i) {
            TString name = Sprintf("%u", i);
            TestMkDir(runtime, ++txId, path, name);
            path += '/';
            path += name;
            ids.insert(txId);
        }
        env.TestWaitNotification(runtime, ids);

        TestMkDir(runtime, ++txId, path, "fail", {NKikimrScheme::StatusSchemeError});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(initialDomainPaths + limits.MaxDepth - 1)});
    }

    void VerifyEqualCells(const TCell& a, const TCell& b) {
        UNIT_ASSERT_VALUES_EQUAL_C(a.IsNull(), b.IsNull(), "NULL/not-NULL mismatch");
        UNIT_ASSERT_VALUES_EQUAL_C(a.Size(), b.Size(), "size mismatch");
        if (!a.IsNull()) {
            TString aVal(a.Data(), a.Size());
            TString bVal(b.Data(), b.Size());
//            Cdbg << aVal << Endl;
            UNIT_ASSERT_VALUES_EQUAL_C(aVal, bVal, "data mismatch");
        }
    }

    void TestSerializedCellVec(TVector<TCell>& cells) {
        TString serialized = TSerializedCellVec::Serialize(TArrayRef<const TCell>(cells));
        UNIT_ASSERT_VALUES_EQUAL_C(cells.empty(), serialized.empty(), "Empty/non-empty mismatch");
        TSerializedCellVec deserialized(serialized);
        UNIT_ASSERT_VALUES_EQUAL_C(cells.size(), deserialized.GetCells().size(), "Sizes don't match");
        for (size_t i = 0; i < cells.size(); ++i) {
            VerifyEqualCells(cells[i], deserialized.GetCells()[i]);
        }
    }

    Y_UNIT_TEST(SerializedCellVec) { //+
        TVector<TCell> cells;
        TestSerializedCellVec(cells);

        for (size_t i = 0; i < 100; ++i) {
            cells.push_back(TCell());
            TestSerializedCellVec(cells);
        }

        cells.clear();
        char a[] = "1234728729hadjfhjvnaldjsagjkhsajklghslfkajshfgajklh";
        for (size_t i = 0; i < sizeof(a); ++i) {
            cells.push_back(TCell(a, i));
            TestSerializedCellVec(cells);
        }

        cells.clear();
        for (size_t i = 0; i < sizeof(a); ++i) {
            cells.push_back(TCell(a, i));
            cells.push_back(TCell());
            TestSerializedCellVec(cells);
        }
    }

    Y_UNIT_TEST(CreateFinishedInDescription) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::NotFinished});

        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA"),
                           {NLs::Finished});
    }

    class TSuppressPlanStepObserver : public TNonCopyable {
    public:
        typedef std::function<void(TTestActorRuntime& runtime, bool& suppress)> TEventInjection;

    private:
        ui64 Coordinator;
        ui64 Shard;
        TEventInjection InjectionUnderSuppress;
        bool Injected;
        bool Suppress;

    public:
        TSuppressPlanStepObserver(ui64 fromCoordinator,
                                 ui64 toShard,
                                 TEventInjection injection)
            : Coordinator(fromCoordinator)
            , Shard(toShard)
            , InjectionUnderSuppress(injection)
            , Injected(false)
            , Suppress(true)
        {
        }

        void SetUp(TTestActorRuntime& runtime) {
            runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
                return this->OnEvent(static_cast<TTestActorRuntime&>(runtime), event);
            });
        }

        bool IsPlanStepMessage(TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() != TEvTxProcessing::EvPlanStep) {
                return false;
            }

            NKikimrTx::TEvMediatorPlanStep& record = event->Get<TEvTxProcessing::TEvPlanStep>()->Record;
            if (record.GetTabletID() != Shard)
                return false;

            for(auto &tx: record.GetTransactions()) {
                if (tx.GetCoordinator() == Coordinator)
                    return true;
            }

            return false;
        }

        TTestActorRuntime::EEventAction OnEvent(TTestActorRuntime& runtime, TAutoPtr<IEventHandle>& event) {
            if (!IsPlanStepMessage(event)) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            if (!Injected) {
                Cerr << "!Do injection!\n";
                Injected = true;
                InjectionUnderSuppress(runtime, Suppress);
                Cerr << "!Do injection DONE!\n";
            }

            if (Suppress) {
                Cerr << "!Suppress planStep event!\n";
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        }
    };

    Y_UNIT_TEST(CreateBlockStoreVolume) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();

        // Missing parameters
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", "", {NKikimrScheme::StatusSchemeError});

        vc.SetBlockSize(4096);

        // Creating volumes without partitions not allowed
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                   vdescr.DebugString(),
                                   {NKikimrScheme::StatusSchemeError});

        vc.AddPartitions()->SetBlockCount(16);

        // Specifying config version not allowed
        vc.SetVersion(123);

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                   vdescr.DebugString(),
                                   {NKikimrScheme::StatusSchemeError});

        vc.ClearVersion();

        // No channel profiles
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                   vdescr.DebugString(),
                                   {NKikimrScheme::StatusInvalidParameter});

        // Normal volume with 2 partitions
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.AddPartitions()->SetBlockCount(16);

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(3)});

        // Already exists
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                   vdescr.DebugString(),
                                   {NKikimrScheme::StatusAlreadyExists});
    }

    Y_UNIT_TEST(CreateBlockStoreVolumeWithVolumeChannelsProfiles) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();

        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(16);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        // Too few volume channel profiles
        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-2");

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                   vdescr.DebugString(),
                                   {NKikimrScheme::StatusInvalidParameter});

        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-2");

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});
    }

    Y_UNIT_TEST(CreateBlockStoreVolumeWithNonReplicatedPartitions) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();

        vc.SetBlockSize(4096);

        auto* partition = vc.AddPartitions();
        partition->SetBlockCount(16);
        partition->SetType(NKikimrBlockStore::EPartitionType::NonReplicated);

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(1)});
    }

    Y_UNIT_TEST(AlterBlockStoreVolume) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NChannels(6));
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();

        // Cannot alter missing volumes
        vc.AddPartitions()->SetBlockCount(32);
        vc.AddPartitions()->SetBlockCount(32);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                  vdescr.DebugString(),
                                  {NKikimrScheme::StatusPathDoesNotExist});
        vc.Clear();

        // Create volume with 1 partition
        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(16);
        vc.SetDiskId("foo");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.MutableExplicitChannelProfiles(0)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(1)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(2)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(3)->SetSize(1024);
        vc.MutableExplicitChannelProfiles(3)->SetReadIops(100);
        vc.MutableExplicitChannelProfiles(3)->SetReadBandwidth(100500);
        vc.MutableExplicitChannelProfiles(3)->SetWriteIops(200);
        vc.MutableExplicitChannelProfiles(3)->SetWriteBandwidth(200500);
        vc.MutableExplicitChannelProfiles(3)->SetDataKind(1);
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;
        vc.Clear();

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});

        // Alter it into 2 bigger partitions
        vc.SetVersion(1);
        vc.AddPartitions()->SetBlockCount(32);
        vc.AddPartitions()->SetBlockCount(32);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(3)});

        vc.SetVersion(2);

        // Alter with less partitions not allowed
        vc.AddPartitions()->SetBlockCount(32);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                  vdescr.DebugString(),
                                  {NKikimrScheme::StatusInvalidParameter});

        // Changing block size not allowed
        vc.AddPartitions()->SetBlockCount(32);
        vc.SetBlockSize(8192);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                  vdescr.DebugString(),
                                  {NKikimrScheme::StatusInvalidParameter});
        vc.ClearBlockSize();
        vc.ClearPartitions();

        // Setting media kind for the first time is allowed
        vc.SetStorageMediaKind(1);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        {
            NKikimrBlockStore::TVolumeConfig config;
            TestLs(runtime, "/MyRoot/BSVolume", false, NLs::ExtractVolumeConfig(&config));
            UNIT_ASSERT_VALUES_EQUAL(config.GetStorageMediaKind(), 1);
        }

        vc.SetVersion(3);

        // But changing media kind is not allowed
        vc.SetStorageMediaKind(2);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                  vdescr.DebugString(),
                                  {NKikimrScheme::StatusInvalidParameter});
        vc.ClearStorageMediaKind();

        // Adding channel profiles is allowed
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.MutableExplicitChannelProfiles(0)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(1)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(2)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(3)->SetSize(1024);
        vc.MutableExplicitChannelProfiles(3)->SetReadIops(100);
        vc.MutableExplicitChannelProfiles(3)->SetReadBandwidth(100500);
        vc.MutableExplicitChannelProfiles(3)->SetWriteIops(200);
        vc.MutableExplicitChannelProfiles(3)->SetWriteBandwidth(200500);
        vc.MutableExplicitChannelProfiles(3)->SetDataKind(1);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(4)->SetSize(2048);
        vc.MutableExplicitChannelProfiles(4)->SetReadIops(300);
        vc.MutableExplicitChannelProfiles(4)->SetReadBandwidth(300500);
        vc.MutableExplicitChannelProfiles(4)->SetWriteIops(400);
        vc.MutableExplicitChannelProfiles(4)->SetWriteBandwidth(400500);
        vc.MutableExplicitChannelProfiles(4)->SetDataKind(2);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(5)->SetSize(3072);
        vc.MutableExplicitChannelProfiles(5)->SetReadIops(500);
        vc.MutableExplicitChannelProfiles(5)->SetReadBandwidth(500500);
        vc.MutableExplicitChannelProfiles(5)->SetWriteIops(600);
        vc.MutableExplicitChannelProfiles(5)->SetWriteBandwidth(600500);
        vc.MutableExplicitChannelProfiles(5)->SetDataKind(2);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        vc.SetVersion(4);

        // Deleting channel profiles is not allowed
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.MutableExplicitChannelProfiles(0)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(1)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(2)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(3)->SetSize(1024);
        vc.MutableExplicitChannelProfiles(3)->SetReadIops(100);
        vc.MutableExplicitChannelProfiles(3)->SetReadBandwidth(100500);
        vc.MutableExplicitChannelProfiles(3)->SetWriteIops(200);
        vc.MutableExplicitChannelProfiles(3)->SetWriteBandwidth(200500);
        vc.MutableExplicitChannelProfiles(3)->SetDataKind(1);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(4)->SetSize(2048);
        vc.MutableExplicitChannelProfiles(4)->SetReadIops(300);
        vc.MutableExplicitChannelProfiles(4)->SetReadBandwidth(300500);
        vc.MutableExplicitChannelProfiles(4)->SetWriteIops(400);
        vc.MutableExplicitChannelProfiles(4)->SetWriteBandwidth(400500);
        vc.MutableExplicitChannelProfiles(4)->SetDataKind(2);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                  vdescr.DebugString(),
                                  {NKikimrScheme::StatusInvalidParameter});
        vc.ClearExplicitChannelProfiles();

        // Number of volume channel explicit profiles must be equal to 3
        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                  vdescr.DebugString(),
                                  {NKikimrScheme::StatusInvalidParameter});
        vc.ClearVolumeExplicitChannelProfiles();

        // Changing PoolKind is not allowed
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.MutableExplicitChannelProfiles(0)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(1)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(2)->SetSize(128);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(3)->SetSize(1024);
        vc.MutableExplicitChannelProfiles(3)->SetReadIops(100);
        vc.MutableExplicitChannelProfiles(3)->SetReadBandwidth(100500);
        vc.MutableExplicitChannelProfiles(3)->SetWriteIops(200);
        vc.MutableExplicitChannelProfiles(3)->SetWriteBandwidth(200500);
        vc.MutableExplicitChannelProfiles(3)->SetDataKind(1);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(4)->SetSize(2048);
        vc.MutableExplicitChannelProfiles(4)->SetReadIops(300);
        vc.MutableExplicitChannelProfiles(4)->SetReadBandwidth(300500);
        vc.MutableExplicitChannelProfiles(4)->SetWriteIops(400);
        vc.MutableExplicitChannelProfiles(4)->SetWriteBandwidth(400500);
        vc.MutableExplicitChannelProfiles(4)->SetDataKind(2);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.MutableExplicitChannelProfiles(5)->SetSize(3072);
        vc.MutableExplicitChannelProfiles(5)->SetReadIops(500);
        vc.MutableExplicitChannelProfiles(5)->SetReadBandwidth(500500);
        vc.MutableExplicitChannelProfiles(5)->SetWriteIops(600);
        vc.MutableExplicitChannelProfiles(5)->SetWriteBandwidth(600500);
        vc.MutableExplicitChannelProfiles(5)->SetDataKind(2);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                  vdescr.DebugString(),
                                  {NKikimrScheme::StatusInvalidParameter});

        // Actually, it's allowed if you say a magic word
        vc.SetPoolKindChangeAllowed(true);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        vc.ClearPoolKindChangeAllowed();
        vc.ClearExplicitChannelProfiles();

        vc.SetVersion(5);

        // Modifying fields apart from PoolKind is allowed
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.MutableExplicitChannelProfiles(0)->SetSize(129);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(1)->SetSize(129);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(2)->SetSize(129);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(3)->SetSize(1025);
        vc.MutableExplicitChannelProfiles(3)->SetReadIops(101);
        vc.MutableExplicitChannelProfiles(3)->SetReadBandwidth(100501);
        vc.MutableExplicitChannelProfiles(3)->SetWriteIops(201);
        vc.MutableExplicitChannelProfiles(3)->SetWriteBandwidth(200501);
        vc.MutableExplicitChannelProfiles(3)->SetDataKind(2);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.MutableExplicitChannelProfiles(4)->SetSize(2049);
        vc.MutableExplicitChannelProfiles(4)->SetReadIops(301);
        vc.MutableExplicitChannelProfiles(4)->SetReadBandwidth(300501);
        vc.MutableExplicitChannelProfiles(4)->SetWriteIops(401);
        vc.MutableExplicitChannelProfiles(4)->SetWriteBandwidth(400501);
        vc.MutableExplicitChannelProfiles(4)->SetDataKind(1);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.MutableExplicitChannelProfiles(5)->SetSize(3073);
        vc.MutableExplicitChannelProfiles(5)->SetReadIops(501);
        vc.MutableExplicitChannelProfiles(5)->SetReadBandwidth(500501);
        vc.MutableExplicitChannelProfiles(5)->SetWriteIops(601);
        vc.MutableExplicitChannelProfiles(5)->SetWriteBandwidth(600501);
        vc.MutableExplicitChannelProfiles(5)->SetDataKind(1);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        vc.SetVersion(6);

        // Decreasing BlockCount is not allowed
        vc.AddPartitions()->SetBlockCount(16);
        vc.AddPartitions()->SetBlockCount(32);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                  vdescr.DebugString(),
                                  {NKikimrScheme::StatusInvalidParameter});
        vc.ClearPartitions();

        // Changing Opaque is allowed
        vc.SetOpaque("binary data");
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        {
            NKikimrBlockStore::TVolumeConfig config;
            TestLs(runtime, "/MyRoot/BSVolume", false, NLs::ExtractVolumeConfig(&config));
            UNIT_ASSERT_VALUES_EQUAL(config.GetDiskId(), "foo");
            UNIT_ASSERT_VALUES_EQUAL(config.GetOpaque(), "binary data");
        }

        vc.SetVersion(7);

        // Now change DiskId, FolderId and add some Tags, it shouldn't affect other values
        vc.SetDiskId("foobaz");
        vc.SetFolderId("baz");
        *vc.AddTags() = "tag1";
        *vc.AddTags() = "tag2";
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        vc.SetVersion(8);

        // Changing Tags
        *vc.AddTags() = "tag1";
        *vc.AddTags() = "tag3";
        *vc.AddTags() = "tag4";
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        vc.SetVersion(9);
        // Set volume tablet channels

        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.MutableVolumeExplicitChannelProfiles(0)->SetSize(128);
        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.MutableVolumeExplicitChannelProfiles(1)->SetSize(128);
        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.MutableVolumeExplicitChannelProfiles(2)->SetSize(128);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        vc.SetVersion(10);
        // Changing volume tablet channels

        vc.MutableVolumeExplicitChannelProfiles(0)->SetPoolKind("pool-kind-2");
        vc.MutableVolumeExplicitChannelProfiles(1)->SetPoolKind("pool-kind-2");
        vc.MutableVolumeExplicitChannelProfiles(2)->SetPoolKind("pool-kind-2");
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        {
            NKikimrBlockStore::TVolumeConfig config;
            NLs::ExtractVolumeConfig(&config)(DescribePath(runtime, "/MyRoot/BSVolume"));
            UNIT_ASSERT_VALUES_EQUAL(config.GetBlockSize(), 4096u);
            UNIT_ASSERT_VALUES_EQUAL(config.PartitionsSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(config.GetDiskId(), "foobaz");
            UNIT_ASSERT_VALUES_EQUAL(config.GetFolderId(), "baz");
            UNIT_ASSERT_VALUES_EQUAL(config.GetOpaque(), "binary data");

            UNIT_ASSERT_VALUES_EQUAL(config.TagsSize(), 3);
            UNIT_ASSERT_VALUES_EQUAL(config.GetTags(0), "tag1");
            UNIT_ASSERT_VALUES_EQUAL(config.GetTags(1), "tag3");
            UNIT_ASSERT_VALUES_EQUAL(config.GetTags(2), "tag4");

            UNIT_ASSERT_VALUES_EQUAL(config.ExplicitChannelProfilesSize(), 6);

            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(0).GetPoolKind(), "pool-kind-1");
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(0).GetSize(), 129);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(0).GetReadIops(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(0).GetReadBandwidth(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(0).GetWriteIops(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(0).GetWriteBandwidth(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(0).GetDataKind(), 0);

            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(1).GetPoolKind(), "pool-kind-2");
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(1).GetSize(), 129);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(1).GetReadIops(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(1).GetReadBandwidth(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(1).GetWriteIops(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(1).GetWriteBandwidth(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(1).GetDataKind(), 0);

            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(2).GetPoolKind(), "pool-kind-2");
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(2).GetSize(), 129);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(2).GetReadIops(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(2).GetReadBandwidth(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(2).GetWriteIops(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(2).GetWriteBandwidth(), 0);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(2).GetDataKind(), 0);

            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(3).GetPoolKind(), "pool-kind-2");
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(3).GetSize(), 1025);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(3).GetReadIops(), 101);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(3).GetReadBandwidth(), 100501);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(3).GetWriteIops(), 201);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(3).GetWriteBandwidth(), 200501);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(3).GetDataKind(), 2);

            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(4).GetPoolKind(), "pool-kind-2");
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(4).GetSize(), 2049);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(4).GetReadIops(), 301);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(4).GetReadBandwidth(), 300501);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(4).GetWriteIops(), 401);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(4).GetWriteBandwidth(), 400501);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(4).GetDataKind(), 1);

            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(5).GetPoolKind(), "pool-kind-1");
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(5).GetSize(), 3073);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(5).GetReadIops(), 501);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(5).GetReadBandwidth(), 500501);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(5).GetWriteIops(), 601);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(5).GetWriteBandwidth(), 600501);
            UNIT_ASSERT_VALUES_EQUAL(config.GetExplicitChannelProfiles(5).GetDataKind(), 1);

            UNIT_ASSERT_VALUES_EQUAL(config.GetVolumeExplicitChannelProfiles(0).GetPoolKind(), "pool-kind-2");
            UNIT_ASSERT_VALUES_EQUAL(config.GetVolumeExplicitChannelProfiles(0).GetSize(), 128);

            UNIT_ASSERT_VALUES_EQUAL(config.GetVolumeExplicitChannelProfiles(1).GetPoolKind(), "pool-kind-2");
            UNIT_ASSERT_VALUES_EQUAL(config.GetVolumeExplicitChannelProfiles(1).GetSize(), 128);

            UNIT_ASSERT_VALUES_EQUAL(config.GetVolumeExplicitChannelProfiles(2).GetPoolKind(), "pool-kind-2");
            UNIT_ASSERT_VALUES_EQUAL(config.GetVolumeExplicitChannelProfiles(2).GetSize(), 128);
        }
    }

    Y_UNIT_TEST(AlterBlockStoreVolumeWithNonReplicatedPartitions) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();

        // Create volume with 1 partition
        vc.SetBlockSize(4096);
        {
            auto* partition = vc.AddPartitions();
            partition->SetBlockCount(16);
            partition->SetType(NKikimrBlockStore::EPartitionType::NonReplicated);
        }
        vc.SetDiskId("foo");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;
        vc.Clear();

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(1)});

        // Alter it into 2 bigger partitions
        vc.SetVersion(1);

        for (ui32 i = 0; i < 2; ++i) {
            auto* partition = vc.AddPartitions();
            partition->SetBlockCount(32);
            partition->SetType(NKikimrBlockStore::EPartitionType::NonReplicated);
        }
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(1)});

        vc.SetVersion(2);

        // Alter with less partitions not allowed
        {
            auto* partition = vc.AddPartitions();
            partition->SetBlockCount(32);
            partition->SetType(NKikimrBlockStore::EPartitionType::NonReplicated);
        }
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                  vdescr.DebugString(),
                                  {NKikimrScheme::StatusInvalidParameter});
    }

    Y_UNIT_TEST(DropBlockStoreVolume) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume", 0, {NKikimrScheme::StatusPathDoesNotExist});

        // Create volume with 1 partition
        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(16);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});

        // Drop the volume
        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, {TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(0)});
    }

    Y_UNIT_TEST(DropBlockStoreVolumeWithNonReplicatedPartitions) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();

        // Create volume with 1 partition
        vc.SetBlockSize(4096);
        {
            auto* partition = vc.AddPartitions();
            partition->SetBlockCount(16);
            partition->SetType(NKikimrBlockStore::EPartitionType::NonReplicated);
        }
        vc.SetDiskId("foo");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;
        vc.Clear();

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(1)});

        // Drop the volume
        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, {TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(0)});
    }

    Y_UNIT_TEST(DropBlockStoreVolume2) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        // Create volume with 1 partition
        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(16);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});

        // Drop the volume twice in parallel
        AsyncDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume");
        AsyncDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume");
        TestModificationResult(runtime, txId-1);
        expectedDomainPaths -= 1;

        auto event = runtime.GrabEdgeEvent<TEvSchemeShard::TEvModifySchemeTransactionResult>();
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(event->Record.GetTxId(), txId);
        CheckExpectedStatus(
            { NKikimrScheme::StatusMultipleModifications },
            event->Record.GetStatus(), event->Record.GetReason());

        UNIT_ASSERT_VALUES_EQUAL(event->Record.GetPathDropTxId(), txId-1);

        env.TestWaitNotification(runtime, txId-1);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::PathNotExist});
    }

    Y_UNIT_TEST(DropBlockStoreVolumeWithFillGeneration) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        auto createVolume = [&](const TString& volumeName, bool isFillFinished = false) {
            // Create volume with fill generation 713
            NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
            vdescr.SetName(volumeName);
            auto& vc = *vdescr.MutableVolumeConfig();
            vc.SetBlockSize(4096);
            vc.AddPartitions()->SetBlockCount(16);
            vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
            vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
            vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
            vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
            vc.SetFillGeneration(713);
            vc.SetIsFillFinished(isFillFinished);

            TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
            env.TestWaitNotification(runtime, txId);
            expectedDomainPaths += 1;

            TestDescribeResult(DescribePath(runtime, "/MyRoot/" + volumeName),
                               {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});
        };

        auto successfullyDropVolume = [&](const TString& volumeName, ui64 fillGeneration) {
            TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", volumeName, fillGeneration, {NKikimrScheme::StatusAccepted});
            env.TestWaitNotification(runtime, txId);
            expectedDomainPaths -= 1;

            TestDescribeResult(DescribePath(runtime, "/MyRoot/" + volumeName),
                               {NLs::PathNotExist});
            env.TestWaitTabletDeletion(runtime, {TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+1});
            TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                               {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(0)});
        };

        auto failToDropVolume = [&](const TString& volumeName, ui64 fillGeneration) {
            TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", volumeName, fillGeneration, {NKikimrScheme::StatusSuccess});
            env.TestWaitNotification(runtime, txId);
            TestDescribeResult(DescribePath(runtime, "/MyRoot/" + volumeName),
                               {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});
        };

        createVolume("BSVolume");
        // Try to drop the volume using smaller fill generation
        failToDropVolume("BSVolume", 1);
        failToDropVolume("BSVolume", 712);
        // Drop the volume using equal fill generation
        successfullyDropVolume("BSVolume", 713);

        createVolume("BSVolume_2");
        // Drop the volume using greater fill generation
        successfullyDropVolume("BSVolume_2", 714);

        createVolume("BSVolume_3");
        // Drop the volume using greater fill generation
        successfullyDropVolume("BSVolume_3", 777);

        createVolume("BSVolume_4");
        // Drop the volume using zero fill generation (should be successful)
        successfullyDropVolume("BSVolume_4", 0);

        createVolume("BSVolume_5", true /* isFillFinished */);
        // Can't drop the volume if filling is finished.
        failToDropVolume("BSVolume_5", 100500);
    }

    Y_UNIT_TEST(AssignBlockStoreVolume) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Cannot assign non-existant volume
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume", "Owner123", 0,
                {NKikimrScheme::StatusPathDoesNotExist});

        // Create volume with 1 partition
        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(16);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished});

        // Assign volume to Owner123
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume", "Owner123");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::CheckMountToken("BSVolume", "Owner123")});

        // AssignVolume to Owner124
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume", "Owner124");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::CheckMountToken("BSVolume", "Owner124")});

        // AssignVolume using TokenVersion
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume", "Owner125", 2);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::CheckMountToken("BSVolume", "Owner125")});

        // AssignVolume using wrong TokenVersion
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume", "Owner126", 2,
            {NKikimrScheme::StatusPreconditionFailed});

        // Alter is allowed
        vc.SetVersion(1);
        vc.AddPartitions()->SetBlockCount(32);
        vc.AddPartitions()->SetBlockCount(32);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());

        // Drop is allowed
        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume");
    }

    Y_UNIT_TEST(AssignBlockStoreVolumeDuringAlter) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Create volume with 1 partition
        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(16);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished});

        vc.SetVersion(1);
        vc.AddPartitions()->SetBlockCount(32);
        vc.AddPartitions()->SetBlockCount(32);
        AsyncAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        AsyncAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume", "Owner123");

        TestModificationResult(runtime, txId-1);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusSuccess);

        env.TestWaitNotification(runtime, {txId-1, txId});

        // Mount token should be set correctly
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::CheckMountToken("BSVolume", "Owner123")});
    }

    Y_UNIT_TEST(AssignBlockStoreCheckVersionInAlter) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(16);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        vc.SetVersion(1);
        vc.AddPartitions()->SetBlockCount(24);
        vc.AddPartitions()->SetBlockCount(24);

        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        vc.SetVersion(0);
        vc.AddPartitions()->SetBlockCount(25);
        vc.AddPartitions()->SetBlockCount(25);

        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                       vdescr.DebugString(),
                       {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        vc.SetVersion(1);
        vc.AddPartitions()->SetBlockCount(32);
        vc.AddPartitions()->SetBlockCount(32);

        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                       vdescr.DebugString(),
                       {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        vc.SetVersion(2);
        vc.AddPartitions()->SetBlockCount(48);
        vc.AddPartitions()->SetBlockCount(48);

        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AssignBlockStoreCheckFillGenerationInAlter) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4096);
        vc.SetFillGeneration(1);
        vc.AddPartitions()->SetBlockCount(16);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        vc.SetFillGeneration(1);
        vc.AddPartitions()->SetBlockCount(24);
        vc.AddPartitions()->SetBlockCount(24);

        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        vc.SetFillGeneration(2);
        vc.AddPartitions()->SetBlockCount(25);
        vc.AddPartitions()->SetBlockCount(25);

        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                       vdescr.DebugString(),
                       {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, txId);
        vc.Clear();

        vc.SetFillGeneration(1);
        vc.AddPartitions()->SetBlockCount(48);
        vc.AddPartitions()->SetBlockCount(48);

        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(BlockStoreVolumeSpaceAllocatedSSD) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto checkSpace = [&](ui64 ssdBlocks, ui64 hddBlocks) {
            TUserAttrs attrs;
            if (ssdBlocks + hddBlocks) {
                attrs.emplace_back("__volume_space_allocated", ToString((ssdBlocks + hddBlocks) * 4_KB));
            }
            if (ssdBlocks) {
                attrs.emplace_back("__volume_space_allocated_ssd", ToString(ssdBlocks * 4_KB));
            }
            if (hddBlocks) {
                attrs.emplace_back("__volume_space_allocated_hdd", ToString(hddBlocks * 4_KB));
            }
            auto checkAllocatedAttrs = [attrs](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                NLs::UserAttrsHas(attrs)(record);
                size_t allocatedAttrsCount = 0;
                for (const auto& attr : record.GetPathDescription().GetUserAttributes()) {
                    if (TStringBuf(attr.GetKey()).StartsWith("__volume_space_allocated")) {
                        ++allocatedAttrsCount;
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(allocatedAttrsCount, attrs.size());
            };
            TestDescribeResult(DescribePath(runtime, "/MyRoot"), {checkAllocatedAttrs});

            // Allocated space is reconstructed from volume configs on SchemeShard startup.
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            TestDescribeResult(DescribePath(runtime, "/MyRoot"), {checkAllocatedAttrs});
        };

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("SSDVolume");
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4_KB);
        vc.SetStorageMediaKind(1); // STORAGE_MEDIA_SSD
        vc.SetSizeDecreaseAllowed(true);
        vc.AddPartitions()->SetBlockCount(16);
        vc.AddPartitions()->SetBlockCount(24);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        // Count all SSD partitions without any mixed-blob overhead.
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        checkSpace(40, 0);

        // Hybrid and HDD volumes must not contribute to SSD allocation.
        vdescr.SetName("HybridVolume");
        vc.SetStorageMediaKind(2); // STORAGE_MEDIA_HYBRID
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        checkSpace(40, 40);

        vdescr.SetName("HDDVolume");
        vc.SetStorageMediaKind(3); // STORAGE_MEDIA_HDD
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        checkSpace(40, 80);

        vdescr.SetName("SSDVolume");
        vc.Clear();
        vc.SetVersion(1);
        vc.AddPartitions()->SetBlockCount(8);
        vc.AddPartitions()->SetBlockCount(16);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        checkSpace(24, 80);

        vc.SetVersion(2);
        vc.MutablePartitions(0)->SetBlockCount(32);
        vc.MutablePartitions(1)->SetBlockCount(48);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        checkSpace(80, 80);

        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "SSDVolume");
        env.TestWaitNotification(runtime, txId);
        checkSpace(0, 80);

        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "HybridVolume");
        env.TestWaitNotification(runtime, txId);
        checkSpace(0, 40);

        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "HDDVolume");
        env.TestWaitNotification(runtime, txId);
        checkSpace(0, 0);
    }

    Y_UNIT_TEST(BlockStoreVolumeLimits) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestUserAttrs(runtime, ++txId, "", "MyRoot",
            AlterUserAttrs({{"__volume_space_limit", "131072"}})); /* 32 x 4096 */
        env.TestWaitNotification(runtime, txId);

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(16);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        // Use half of the quota initially
        vdescr.SetName("BSVolume1");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        // Cannot have more than quota
        vdescr.SetName("BSVolume2");
        vc.MutablePartitions(0)->SetBlockCount(17);
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot",
                        vdescr.DebugString(),
                        {NKikimrScheme::StatusPreconditionFailed});

        // It's ok to use quota completely, but only the first create should succeed
        vc.SetSizeDecreaseAllowed(true);
        vc.MutablePartitions(0)->SetBlockCount(16);
        AsyncCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        AsyncCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        TestModificationResult(runtime, txId-1);
        TestModificationResult(runtime, txId, NKikimrScheme::StatusMultipleModifications);
        env.TestWaitNotification(runtime, {txId, txId-1});

        // Cannot increase volume size beyond current quota
        vc.Clear();
        vc.SetVersion(1);
        vc.AddPartitions()->SetBlockCount(17);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                        vdescr.DebugString(),
                        {NKikimrScheme::StatusPreconditionFailed});

        // It's ok to decrease volume size for volumes with the SizeDecreaseAllowed flag
        vc.MutablePartitions(0)->SetBlockCount(8);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        // After successful alter we may use freed quota for more volumes
        vdescr.SetName("BSVolume3");
        vc.Clear();
        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(8);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        // We may drop a volume and then use freed quota in an alter
        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume1");
        env.TestWaitNotification(runtime, txId);

        vdescr.SetName("BSVolume2");
        vc.Clear();
        vc.SetVersion(2);
        vc.AddPartitions()->SetBlockCount(24);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        // Currently quota is full, cannot create even a single block volume
        vdescr.SetName("BSVolume4");
        vc.Clear();
        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(1);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot",
                        vdescr.DebugString(),
                        {NKikimrScheme::StatusPreconditionFailed});

        // It's possible to modify quota size
        TestUserAttrs(runtime, ++txId, "", "MyRoot",
            AlterUserAttrs({{"__volume_space_limit", "135168"}})); /* 33 x 4096 */
        env.TestWaitNotification(runtime, txId);

        // Now single block volume should succeed
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        // Change limit to be specifically about SSD
        TestUserAttrs(runtime, ++txId, "", "MyRoot",
            AlterUserAttrs({{"__volume_space_limit_ssd", "131072"}}, {"__volume_space_limit"})); /* 32 x 4096 */
        env.TestWaitNotification(runtime, txId);

        // Now we should be able to create any size volumes with the default kind
        vdescr.SetName("BSVolume5");
        vc.MutablePartitions(0)->SetBlockCount(128);
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        // But no more than 32 blocks for SSD volumes
        vdescr.SetName("BSVolume6");
        vc.SetStorageMediaKind(1);
        vc.SetSizeDecreaseAllowed(true);
        vc.MutablePartitions(0)->SetBlockCount(33);
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot",
                        vdescr.DebugString(),
                        {NKikimrScheme::StatusPreconditionFailed});
        vc.MutablePartitions(0)->SetBlockCount(32);
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
            NLs::UserAttrsHas({
                {"__volume_space_allocated", "790528"},
                {"__volume_space_allocated_ssd", "131072"}})});

        // It's ok to decrease volume size
        vc.Clear();
        vc.SetVersion(1);
        vc.AddPartitions()->SetBlockCount(8);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
            NLs::UserAttrsHas({
                {"__volume_space_allocated", "692224"},
                {"__volume_space_allocated_ssd", "32768"}})});

        TestMkDir(runtime, txId++, "/MyRoot", "MyDir");
        env.TestWaitNotification(runtime, txId);

        // Now we can create a 24-block volume (in a subdirectory)
        vdescr.SetName("BSVolume7");
        vc.Clear();
        vc.SetBlockSize(4096);
        vc.SetStorageMediaKind(1);
        vc.AddPartitions()->SetBlockCount(24);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot/MyDir", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
            NLs::UserAttrsHas({
                {"__volume_space_allocated", "790528"},
                {"__volume_space_allocated_ssd", "131072"}})});

        // We cannot create another volume in a subdirectory (due to root limits)
        vdescr.SetName("BSVolume8");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot/MyDir",
                        vdescr.DebugString(),
                        {NKikimrScheme::StatusPreconditionFailed});

        // Create a subdomain
        TestCreateSubDomain(runtime, ++txId,  "/MyRoot",
                            "Coordinators: 0 "
                            "Mediators: 0 "
                            "Name: \"NBS\""
                            "StoragePools {"
                            "  Name: \"name_NBS_kind_hdd-1\""
                            "  Kind: \"pool-kind-1\""
                            "}"
                            "StoragePools {"
                            "  Name: \"name_NBS_kind_hdd-2\""
                            "  Kind: \"pool-kind-2\""
                            "}");
        env.TestWaitNotification(runtime, txId);

        // It's ok to create volume in a subdomain (separate limits)
        vdescr.SetName("BSVolume1");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot/NBS", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        // Root allocated attributes must not change
        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
            NLs::UserAttrsHas({
                {"__volume_space_allocated", "790528"},
                {"__volume_space_allocated_ssd", "131072"}})});

        // New volume is counted towards subdomain volume limits
        TestDescribeResult(DescribePath(runtime, "/MyRoot/NBS"), {
            NLs::UserAttrsHas({
                {"__volume_space_allocated", "98304"},
                {"__volume_space_allocated_ssd", "98304"}})});

        // Apply limits on a subdomain
        TestUserAttrs(runtime, ++txId, "/MyRoot", "NBS",
            AlterUserAttrs({{"__volume_space_limit_ssd", "196608"}})); /* 48 x 4096 */
        env.TestWaitNotification(runtime, txId);

        // We should be able to create another 24-block volume
        vdescr.SetName("BSVolume2");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot/NBS", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/NBS"), {
            NLs::UserAttrsHas({
                {"__volume_space_allocated", "196608"},
                {"__volume_space_allocated_ssd", "196608"}})});

        // We shouldn't be able to create more ssd volumes
        vdescr.SetName("BSVolume3");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot/NBS",
                        vdescr.DebugString(),
                        {NKikimrScheme::StatusPreconditionFailed});
    }

    Y_UNIT_TEST(BlockStoreNonreplVolumeLimits) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestUserAttrs(
            runtime,
            ++txId,
            "",
            "MyRoot",
            AlterUserAttrs({{
                "__volume_space_limit_ssd_nonrepl",
                ToString(32 * 4_KB)
            }})
        );
        env.TestWaitNotification(runtime, txId);

        // Other pool kinds should not be affected
        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4_KB);
        vc.AddPartitions()->SetBlockCount(100500);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        vdescr.SetName("BSVolumeOther");
        vc.SetStorageMediaKind(1);
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        // Creating a nonrepl volume
        vdescr.SetName("BSVolume1");
        vc.SetStorageMediaKind(4);
        vc.ClearExplicitChannelProfiles();
        vc.MutablePartitions(0)->SetType(
            NKikimrBlockStore::EPartitionType::NonReplicated
        );
        vc.MutablePartitions(0)->SetBlockCount(16);
        TestCreateBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString()
        );
        env.TestWaitNotification(runtime, txId);

        // Cannot have more than quota
        vdescr.SetName("BSVolume2");
        vc.MutablePartitions(0)->SetBlockCount(17);
        TestCreateBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString(),
            {NKikimrScheme::StatusPreconditionFailed}
        );

        // It's ok to use quota completely, but only the first create should succeed
        vdescr.SetName("BSVolume2");
        vc.MutablePartitions(0)->SetBlockCount(16);
        TestCreateBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString()
        );
        env.TestWaitNotification(runtime, txId);

        // Cannot increase volume size beyond current quota
        vc.Clear();
        vc.AddPartitions()->SetType(
            NKikimrBlockStore::EPartitionType::NonReplicated
        );
        vc.MutablePartitions(0)->SetBlockCount(17);
        vc.SetVersion(1);
        TestAlterBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString(),
            {NKikimrScheme::StatusPreconditionFailed}
        );

        // We may drop a volume and then use freed quota in an alter
        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume1");
        env.TestWaitNotification(runtime, txId);

        vdescr.SetName("BSVolume2");
        vc.Clear();
        vc.AddPartitions()->SetType(
            NKikimrBlockStore::EPartitionType::NonReplicated
        );
        vc.MutablePartitions(0)->SetBlockCount(32);
        vc.SetVersion(1);
        TestAlterBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString()
        );
        env.TestWaitNotification(runtime, txId);

        // Cannot have more than quota
        vdescr.SetName("BSVolume3");
        vc.MutablePartitions(0)->SetBlockCount(1);
        vc.SetStorageMediaKind(4);
        vc.ClearVersion();
        vc.SetBlockSize(4_KB);
        TestCreateBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString(),
            {NKikimrScheme::StatusPreconditionFailed}
        );

        // It's possible to modify quota size
        TestUserAttrs(
            runtime,
            ++txId,
            "",
            "MyRoot",
            AlterUserAttrs({{
                "__volume_space_limit_ssd_nonrepl",
                ToString(33 * 4_KB)
            }})
        );
        env.TestWaitNotification(runtime, txId);

        // Ok
        TestCreateBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString()
        );
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(BlockStoreSystemVolumeLimits) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestUserAttrs(
            runtime,
            ++txId,
            "",
            "MyRoot",
            AlterUserAttrs({{
                "__volume_space_limit_ssd_system",
                ToString(32 * 4_KB)
            }})
        );
        env.TestWaitNotification(runtime, txId);

        // Other pool kinds should not be affected
        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetStorageMediaKind(1);
        vc.SetBlockSize(4_KB);
        vc.AddPartitions()->SetBlockCount(100500);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");

        vdescr.SetName("BSVolumeOther");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        // Creating a SSD system volume
        vdescr.SetName("BSVolume1");
        vc.SetIsSystem(true);
        vc.MutablePartitions(0)->SetBlockCount(16);
        TestCreateBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString()
        );
        env.TestWaitNotification(runtime, txId);

        // Cannot have more than quota
        vdescr.SetName("BSVolume2");
        vc.MutablePartitions(0)->SetBlockCount(17);
        TestCreateBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString(),
            {NKikimrScheme::StatusPreconditionFailed}
        );
        env.TestWaitNotification(runtime, txId);

        // It's ok to use quota completely, but only the first create should succeed
        vdescr.SetName("BSVolume2");
        vc.MutablePartitions(0)->SetBlockCount(16);
        TestCreateBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString()
        );
        env.TestWaitNotification(runtime, txId);

        // We may drop a volume and then use freed quota in an alter
        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume1");
        env.TestWaitNotification(runtime, txId);

        vc.Clear();
        vdescr.SetName("BSVolume2");
        vc.AddPartitions()->SetBlockCount(32);
        vc.SetVersion(1);
        TestAlterBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString()
        );
        env.TestWaitNotification(runtime, txId);

        // Cannot have more than quota
        vdescr.SetName("BSVolume3");
        vc.SetIsSystem(true);
        vc.SetStorageMediaKind(1);
        vc.SetBlockSize(4_KB);
        vc.MutablePartitions(0)->SetBlockCount(1);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.ClearVersion();
        TestCreateBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString(),
            {NKikimrScheme::StatusPreconditionFailed}
        );

        // It's possible to modify quota size
        TestUserAttrs(
            runtime,
            ++txId,
            "",
            "MyRoot",
            AlterUserAttrs({{
                "__volume_space_limit_ssd_system",
                ToString(33 * 4_KB)
            }})
        );
        env.TestWaitNotification(runtime, txId);

        // Ok
        TestCreateBlockStoreVolume(
            runtime,
            ++txId,
            "/MyRoot",
            vdescr.DebugString()
        );
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CreateAlterBlockStoreVolumeWithInvalidPoolKinds) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NChannels(6));
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();

        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(16);
        vc.SetDiskId("foo");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("invalid-pool-kind");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                   vdescr.DebugString(),
                                   {NKikimrScheme::StatusInvalidParameter});

        vc.MutableExplicitChannelProfiles(3)->SetPoolKind("pool-kind-1");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;
        vc.Clear();

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});

        vc.SetVersion(1);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("invalid-pool-kind");
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot",
                                  vdescr.DebugString(),
                                  {NKikimrScheme::StatusInvalidParameter});

        vc.MutableExplicitChannelProfiles(3)->SetPoolKind("pool-kind-1");
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});
    }

    Y_UNIT_TEST(CreateDropKesus) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        // Create two kesus nodes
        TestCreateKesus(runtime, ++txId, "/MyRoot", "Name: \"Kesus1\"");
        TestCreateKesus(runtime, ++txId, "/MyRoot", "Name: \"Kesus2\"");
        env.TestWaitNotification(runtime, {txId, txId-1});
        expectedDomainPaths += 2;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Kesus1"),
                           {NLs::Finished});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Kesus2"),
                           {NLs::Finished});

        // Already exists
        TestCreateKesus(runtime, ++txId, "/MyRoot", "Name: \"Kesus1\"",
            {NKikimrScheme::StatusAlreadyExists});

        // Drop the first one
        TestDropKesus(runtime, ++txId, "/MyRoot", "Kesus1");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Kesus1"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Kesus2"),
                           {NLs::Finished});

        env.TestWaitTabletDeletion(runtime, TTestTxConfig::FakeHiveTablets);
        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(1)});

        // Drop the second one
        TestDropKesus(runtime, ++txId, "/MyRoot", "Kesus2");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Kesus2"),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, TTestTxConfig::FakeHiveTablets + 1);
        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(0)});
    }

    Y_UNIT_TEST(CreateAlterKesus) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateKesus(runtime, ++txId, "/MyRoot",
                        "Name: \"Kesus1\" "
                        "Config: { self_check_period_millis: 1234 session_grace_period_millis: 5678 }");
        env.TestWaitNotification(runtime, txId);


        auto checkKesusConfig = [=] (ui64 a, ui64 b) {
          return [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                const auto& config = record.GetPathDescription().GetKesus().GetConfig();
                UNIT_ASSERT_EQUAL(config.self_check_period_millis(), a);
                UNIT_ASSERT_EQUAL(config.session_grace_period_millis(), b);
            };
        };

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Kesus1"),
                           {NLs::Finished, checkKesusConfig(1234, 5678)});


        // Test the first setting is modified independently
        TestAlterKesus(runtime, ++txId, "/MyRoot",
                        "Name: \"Kesus1\" "
                        "Config: { self_check_period_millis: 2345 }");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Kesus1"),
                           {checkKesusConfig(2345, 5678)});

        // Test the second setting is modified independently
        TestAlterKesus(runtime, ++txId, "/MyRoot",
                        "Name: \"Kesus1\" "
                        "Config: { session_grace_period_millis: 6789 }");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Kesus1"),
                           {checkKesusConfig(2345, 6789)});
    }

    Y_UNIT_TEST(CreateDropSolomon) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateSolomon(runtime, ++txId, "/MyRoot", "Name: \"Solomon\" "
                                                      "PartitionCount: 40 ");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Solomon"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(40),
                           [](const NKikimrScheme::TEvDescribeSchemeResult& result){
                                const auto& desc = result.GetPathDescription().GetSolomonDescription();
                                const auto& boundChannels = desc.GetBoundChannels();
                                UNIT_ASSERT_VALUES_EQUAL(boundChannels.size(), 4);
                                UNIT_ASSERT_VALUES_EQUAL(boundChannels[0].GetStoragePoolName(), "pool-1");
                                UNIT_ASSERT_VALUES_EQUAL(boundChannels[1].GetStoragePoolName(), "pool-1");
                                UNIT_ASSERT_VALUES_EQUAL(boundChannels[2].GetStoragePoolName(), "pool-1");
                                UNIT_ASSERT_VALUES_EQUAL(boundChannels[3].GetStoragePoolName(), "pool-1");
                           }});

        // Already exists
        TestCreateSolomon(runtime, ++txId, "/MyRoot", "Name: \"Solomon\" "
                                                      "PartitionCount: 40 ",
            {NKikimrScheme::StatusAlreadyExists});

        TestDropSolomon(runtime, ++txId, "/MyRoot", "Solomon");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Solomon"),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 40));

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(0)});
    }

    NKikimrSchemeOp::TCreateSolomonVolume
            GenerateAdoptedPartitions(ui32 count
                                      , ui64 ownerIdStart, ui64 ownerIdDelta
                                      , ui64 shardIdStart, ui64 shardIdDelta
                                      , ui64 tabletIdStart, ui64 tabletIdDelta)
    {
        NKikimrSchemeOp::TCreateSolomonVolume volume;


        ui64 ownerId = ownerIdStart;
        ui64 shardId = shardIdStart;
        ui64 tabletId = tabletIdStart;

        for (ui32 i = 0; i < count; ++i) {
            NKikimrSchemeOp::TCreateSolomonVolume::TAdoptedPartition* part = volume.AddAdoptedPartitions();
            part->SetOwnerId(ownerId);
            part->SetShardIdx(shardId);
            part->SetTabletId(tabletId);

            ownerId += ownerIdDelta;
            shardId += shardIdDelta;
            tabletId += tabletIdDelta;
        }

        return volume;
    }

    Y_UNIT_TEST(AdoptDropSolomon) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateSolomon(runtime, ++txId, "/MyRoot", "Name: \"JunkSolomon\" "
                                                      "PartitionCount: 5 ");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(5)});

        NKikimrScheme::TEvDescribeSchemeResult ls = DescribePath(runtime, "/MyRoot/JunkSolomon");
        NLs::Finished(ls);

        auto volumeDescr = TakeTabletsFromAnotherSolomonVol("Solomon", ls.DebugString());

        TestCreateSolomon(runtime, ++txId, "/MyRoot", volumeDescr.DebugString());
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Solomon"),
                           {NLs::Finished,
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(10)});

        TestDropSolomon(runtime, ++txId, "/MyRoot", "Solomon");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;

        TestDropSolomon(runtime, ++txId, "/MyRoot", "JunkSolomon");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Solomon"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/JunkSolomon"),
                           {NLs::PathNotExist});
    }

    Y_UNIT_TEST(CreateAlterDropSolomon) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateSolomon(runtime, ++txId, "/MyRoot", "Name: \"Solomon\" "
                                                      "PartitionCount: 2 ");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Solomon"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});

        TestAlterSolomon(runtime, ++txId, "/MyRoot", "Name: \"Solomon\" "
                                                     "PartitionCount: 4 "
                                                     "ChannelProfileId: 0 ");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Solomon"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(4),
                           [](const NKikimrScheme::TEvDescribeSchemeResult& result){
                                const auto& desc = result.GetPathDescription().GetSolomonDescription();
                                const auto& boundChannels = desc.GetBoundChannels();
                                UNIT_ASSERT_VALUES_EQUAL(boundChannels.size(), 4);
                                UNIT_ASSERT_VALUES_EQUAL(boundChannels[0].GetStoragePoolName(), "pool-1");
                                UNIT_ASSERT_VALUES_EQUAL(boundChannels[1].GetStoragePoolName(), "pool-1");
                                UNIT_ASSERT_VALUES_EQUAL(boundChannels[2].GetStoragePoolName(), "pool-1");
                                UNIT_ASSERT_VALUES_EQUAL(boundChannels[3].GetStoragePoolName(), "pool-1");
                           }});

        TestDropSolomon(runtime, ++txId, "/MyRoot", "Solomon");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Solomon"),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 4));

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(0)});
    }

    void UpdateChannelsBindingSolomon(bool allow) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().AllowUpdateChannelsBindingOfSolomonPartitions(allow));
        ui64 txId = 100;

        auto check = [&](const TString& path, ui64 shards, const TVector<THashMap<TString, ui32>>& expectedChannels) {
            NKikimrSchemeOp::TDescribeOptions opts;
            opts.SetReturnChannelsBinding(true);

            TestDescribeResult(DescribePath(runtime, path, opts), {
                NLs::Finished,
                NLs::ShardsInsideDomain(shards),
                [&expectedChannels] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& desc = record.GetPathDescription().GetSolomonDescription();

                    UNIT_ASSERT_VALUES_EQUAL(expectedChannels.size(), desc.PartitionsSize());

                    for (size_t i = 0; i < desc.PartitionsSize(); ++i) {
                        const auto& partition = desc.GetPartitions(i);

                        THashMap<TString, ui32> channels;
                        for (const auto& channel : partition.GetBoundChannels()) {
                            auto it = channels.find(channel.GetStoragePoolName());
                            if (it == channels.end()) {
                                it = channels.emplace(channel.GetStoragePoolName(), 0).first;
                            }
                            ++it->second;
                        }

                        UNIT_ASSERT_VALUES_EQUAL(expectedChannels.at(i).size(), channels.size());

                        for (const auto& [name, count] : expectedChannels.at(i)) {
                            UNIT_ASSERT_C(channels.contains(name), "Cannot find channel: " << name);
                            UNIT_ASSERT_VALUES_EQUAL(channels.at(name), count);
                        }
                    }
                }
            });
        };

        TestCreateSolomon(runtime, ++txId, "/MyRoot", R"(
            Name: "Solomon"
            PartitionCount: 1
            ChannelProfileId: 2
        )");

        env.TestWaitNotification(runtime, txId);
        check("/MyRoot/Solomon", 1, {{{"pool-1", 4}}});

        // case 1: empty alter
        TestAlterSolomon(runtime, ++txId, "/MyRoot", R"(
            Name: "Solomon"
            ChannelProfileId: 3
        )", {NKikimrScheme::StatusInvalidParameter});

        // case 2: add partition, do not update channels binding
        TestAlterSolomon(runtime, ++txId, "/MyRoot", R"(
            Name: "Solomon"
            ChannelProfileId: 3
            PartitionCount: 2
        )");

        env.TestWaitNotification(runtime, txId);
        check("/MyRoot/Solomon", 2, {{{"pool-1", 4}}, {{"pool-2", 4}}});

        // case 3: just update channels binding
        TestAlterSolomon(runtime, ++txId, "/MyRoot", R"(
            Name: "Solomon"
            ChannelProfileId: 3
            UpdateChannelsBinding: true
        )", {allow ? NKikimrScheme::StatusAccepted : NKikimrScheme::StatusPreconditionFailed});

        if (!allow) {
            return;
        }

        env.TestWaitNotification(runtime, txId);
        check("/MyRoot/Solomon", 2, {{{"pool-2", 4}}, {{"pool-2", 4}}});

        // case 4: add partition & update channels binding
        TestAlterSolomon(runtime, ++txId, "/MyRoot", R"(
            Name: "Solomon"
            ChannelProfileId: 2
            PartitionCount: 3
            UpdateChannelsBinding: true
        )");

        env.TestWaitNotification(runtime, txId);
        check("/MyRoot/Solomon", 3, {{{"pool-1", 4}}, {{"pool-1", 4}}, {{"pool-1", 4}}});
    }

    Y_UNIT_TEST(UpdateChannelsBindingSolomonShouldNotUpdate) {
        UpdateChannelsBindingSolomon(false);
    }

    Y_UNIT_TEST(UpdateChannelsBindingSolomonShouldUpdate) {
        UpdateChannelsBindingSolomon(true);
    }

    void UpdateChannelsBindingSolomonStorageConfig() {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().AllowUpdateChannelsBindingOfSolomonPartitions(true));
        ui64 txId = 100;

        auto check = [&](const TString& path, ui64 shards, const THashMap<TString, ui32>& expectedChannels) {
            NKikimrSchemeOp::TDescribeOptions opts;
            opts.SetReturnChannelsBinding(true);

            auto makeChannels = [](const auto& boundsChannels) {
                THashMap<TString, ui32> channels;
                for (const auto& channel : boundsChannels) {
                    channels[channel.GetStoragePoolName()]++;
                }
                return channels;
            };

            TestDescribeResult(DescribePath(runtime, path, opts), {
                NLs::Finished,
                NLs::ShardsInsideDomain(shards),
                [&expectedChannels, &makeChannels, &shards] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const auto& desc = record.GetPathDescription().GetSolomonDescription();

                    UNIT_ASSERT_VALUES_EQUAL(shards, desc.PartitionsSize());

                    for (size_t i = 0; i < desc.PartitionsSize(); ++i) {
                        const auto& partition = desc.GetPartitions(i);

                        THashMap<TString, ui32> channels = makeChannels(partition.GetBoundChannels());
                        UNIT_ASSERT_VALUES_EQUAL(expectedChannels.size(), channels.size());

                        for (const auto& [name, count] : expectedChannels) {
                            UNIT_ASSERT_C(channels.contains(name), "Cannot find channel: " << name);
                            UNIT_ASSERT_VALUES_EQUAL(channels.at(name), count);
                        }
                    }

                    THashMap<TString, ui32> volumeChannels = makeChannels(desc.GetBoundChannels());
                    UNIT_ASSERT_VALUES_EQUAL(expectedChannels.size(), volumeChannels.size());

                    for (const auto& [name, count] : expectedChannels) {
                        UNIT_ASSERT_C(volumeChannels.contains(name), "Cannot find channel: " << name);
                        UNIT_ASSERT_VALUES_EQUAL(volumeChannels.at(name), count);
                    }
                }
            });
        };

        TestCreateSolomon(runtime, ++txId, "/MyRoot", R"(
            Name: "Solomon"
            PartitionCount: 1
            StorageConfig {
                Channel {
                    PreferredPoolKind: "pool-kind-1"
                }
                Channel {
                    PreferredPoolKind: "pool-kind-1"
                }
                Channel {
                    PreferredPoolKind: "pool-kind-1"
                }
            }
        )");

        env.TestWaitNotification(runtime, txId);
        check("/MyRoot/Solomon", 1, {{{"pool-1", 3}}});
        // case 1: empty alter
        TestAlterSolomon(runtime, ++txId, "/MyRoot", R"(
            Name: "Solomon"
            StorageConfig {
                Channel {
                    PreferredPoolKind: "pool-kind-2"
                }
                Channel {
                    PreferredPoolKind: "pool-kind-2"
                }
                Channel {
                    PreferredPoolKind: "pool-kind-2"
                }
            }
        )", {NKikimrScheme::StatusInvalidParameter});

        // case 2: add partition
        TestAlterSolomon(runtime, ++txId, "/MyRoot", R"(
            Name: "Solomon"
            PartitionCount: 2
            StorageConfig {
                Channel {
                    PreferredPoolKind: "pool-kind-1"
                }
                Channel {
                    PreferredPoolKind: "pool-kind-1"
                }
                Channel {
                    PreferredPoolKind: "pool-kind-1"
                }
            }
        )");

        env.TestWaitNotification(runtime, txId);
        check("/MyRoot/Solomon", 2, {{"pool-1", 3}});

        // case 3: add partition & update channels binding
        TestAlterSolomon(runtime, ++txId, "/MyRoot", R"(
            Name: "Solomon"
            PartitionCount: 3
            UpdateChannelsBinding: true
            StorageConfig {
                Channel {
                    PreferredPoolKind: "pool-kind-2"
                }
                Channel {
                    PreferredPoolKind: "pool-kind-2"
                }
                Channel {
                    PreferredPoolKind: "pool-kind-2"
                }
            }
        )");

        env.TestWaitNotification(runtime, txId);
        check("/MyRoot/Solomon", 3, {{"pool-2", 3}});
    }

    Y_UNIT_TEST(UpdateChannelsBindingSolomonStorageConfig) {
        UpdateChannelsBindingSolomonStorageConfig();
    }

    Y_UNIT_TEST(RejectAlterSolomon) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateSolomon(runtime, ++txId, "/MyRoot", "Name: \"Solomon\" "
                                                      "PartitionCount: 2 ");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Solomon"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});

        TestAlterSolomon(runtime, ++txId, "/MyRoot", "Name: \"Solomon\" "
                                                     "PartitionCount: 100000000 "
                                                     "ChannelProfileId: 0 ",
                         { NKikimrScheme::StatusResourceExhausted });

        TestAlterSolomon(runtime, ++txId, "/MyRoot", "Name: \"Solomon\" "
                                                     "PartitionCount: 4 "
                                                     "ChannelProfileId: 100 ",
                         { NKikimrScheme::StatusInvalidParameter });

        TestAlterSolomon(runtime, ++txId, "/MyRoot", "Name: \"Solomon\" "
                                                     "PartitionCount: 4 ",
                         { NKikimrScheme::StatusInvalidParameter });

        TestAlterSolomon(runtime, ++txId, "/MyRoot", "Name: \"Solomon\" "
                                                     "PartitionCount: 2 "
                                                     "ChannelProfileId: 0 ",
                         { NKikimrScheme::StatusSuccess });

        TestAlterSolomon(runtime, ++txId, "/MyRoot", "Name: \"Solomon\" "
                                                     "PartitionCount: 1 "
                                                     "ChannelProfileId: 0 ",
                         { NKikimrScheme::StatusInvalidParameter });
    }


    Y_UNIT_TEST(CreateTableWithCompactionStrategies) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: [ "key" ]
            PartitionConfig {
                CompactionPolicy {
                    CompactionStrategy: CompactionStrategyGenerational
                }
            }
            )");
        env.TestWaitNotification(runtime, txId);
        TestDescribe(runtime, "/MyRoot/Table1");

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: [ "key" ]
            PartitionConfig {
                CompactionPolicy {
                    CompactionStrategy: CompactionStrategySharded
                }
            }
            )",
            { NKikimrScheme::StatusInvalidParameter });
    }

    Y_UNIT_TEST(CreateTableRejectsZeroCompactionCountWithoutExplicitSizes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        for (const auto* sizes : {"", "ExtraCompactionExpMaxSize: 200", "UpliftPartSize: 200"}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "Table"
                Columns { Name: "key" Type: "Uint32" }
                KeyColumnNames: [ "key" ]
                PartitionConfig {
                    CompactionPolicy {
                        Generation {
                            GenerationId: 0
                            SizeToCompact: 1000
                            CountToCompact: 0
                            %s
                        }
                    }
                }
            )", sizes), {{NKikimrScheme::StatusInvalidParameter,
                          "CountToCompact must be nonzero"}});

            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});
        }
    }

    Y_UNIT_TEST(CreateTableAcceptsZeroCompactionCountWithExplicitSizes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: [ "key" ]
            PartitionConfig {
                CompactionPolicy {
                    Generation {
                        GenerationId: 0
                        SizeToCompact: 1000
                        CountToCompact: 0
                        ForceSizeToCompact: 20000
                        ExtraCompactionExpMaxSize: 200
                        UpliftPartSize: 200
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::IsTable, NLs::Finished});
        const auto policy = GetCompactionPolicy(runtime, TTestTxConfig::FakeHiveTablets, 1001);
        UNIT_ASSERT_VALUES_EQUAL(policy->Generations.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(policy->Generations[0].CountToCompact, 0);
        UNIT_ASSERT_VALUES_EQUAL(policy->Generations[0].ExtraCompactionExpMaxSize, 200);
        UNIT_ASSERT_VALUES_EQUAL(policy->Generations[0].UpliftPartSize, 200);
    }

    Y_UNIT_TEST(CreateTableRejectsInterleavedGenerationTiers) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataTiering(true);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: [ "key" ]
            PartitionConfig {
                Tiers { Family { Name: "warm" Id: 42 } }
                Tiers { Family { Name: "cold" Id: 7 } }
                CompactionPolicy {
                    Generation { GenerationId: 0 SizeToCompact: 1000 CountToCompact: 5 TierId: 42 }
                    Generation { GenerationId: 1 SizeToCompact: 10000 CountToCompact: 5 TierId: 7 }
                    Generation { GenerationId: 2 SizeToCompact: 100000 CountToCompact: 5 TierId: 42 }
                }
            }
        )", {{NKikimrScheme::StatusInvalidParameter,
              "generations of each tier must form a contiguous block"}});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(CreateTableAcceptsOmittedAndExplicitDefaultGenerationTiers) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: [ "key" ]
            PartitionConfig {
                CompactionPolicy {
                    Generation { GenerationId: 0 SizeToCompact: 1000 ForceSizeToCompact: 20000 }
                    Generation { GenerationId: 1 SizeToCompact: 10000 CountToCompact: 5 ForceSizeToCompact: 200000 TierId: 0 }
                    Generation { GenerationId: 2 SizeToCompact: 100000 CountToCompact: 5 ForceSizeToCompact: 2000000 TierId: 0 }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::IsTable, NLs::Finished});
        const auto policy = GetCompactionPolicy(runtime, TTestTxConfig::FakeHiveTablets, 1001);
        UNIT_ASSERT_VALUES_EQUAL(policy->Generations.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(policy->Generations[0].CountToCompact, 5);
        UNIT_ASSERT(!policy->Generations[0].TierId);
        UNIT_ASSERT(policy->Generations[1].TierId);
        UNIT_ASSERT_VALUES_EQUAL(*policy->Generations[1].TierId, 0);
        UNIT_ASSERT(policy->Generations[2].TierId);
        UNIT_ASSERT_VALUES_EQUAL(*policy->Generations[2].TierId, 0);
    }

    Y_UNIT_TEST(AlterTableWithCompactionStrategies) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: [ "key" ]
            PartitionConfig {
                CompactionPolicy {
                }
            }
            )");
        env.TestWaitNotification(runtime, txId);
        TestDescribe(runtime, "/MyRoot/Table1");

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            PartitionConfig {
                CompactionPolicy {
                    CompactionStrategy: CompactionStrategyGenerational
                }
            }
            )");
        env.TestWaitNotification(runtime, txId);
        TestDescribe(runtime, "/MyRoot/Table1");

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            PartitionConfig {
                CompactionPolicy {
                    CompactionStrategy: CompactionStrategySharded
                }
            }
            )",
            { NKikimrScheme::StatusInvalidParameter });
    }

    Y_UNIT_TEST(SimultaneousDropForceDrop) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");

        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathExist});

        auto pathVer = TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                                          {NLs::PathExist,
                                           NLs::PathVersionEqual(3)});

        AsyncDropTable(runtime, ++txId,  "/MyRoot", "Table1");
        AsyncForceDropUnsafe(runtime, ++txId,  pathVer.PathId.LocalPathId);
        env.TestWaitNotification(runtime, {txId, txId-1});
        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(1),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomainOneOf({0, 1})});
    }

    Y_UNIT_TEST(CreateWithIntermediateDirs) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA/DirB");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/DirB"),
                           {NLs::Finished});

        TestMkDir(runtime, ++txId, "/MyRoot/DirA", "DirB/DirC");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/DirA/DirB/DirC"),
                           {NLs::Finished});

        TestCreateTable(runtime, ++txId, "/MyRoot",
            R"( Name: "Tables/Table1"
                Columns { Name: "RowId" Type: "Uint64" }
                KeyColumnNames: ["RowId"]
            )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Tables"),
                          {NLs::Finished});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Tables/Table1"),
                          {NLs::Finished,
                           NLs::IsTable});

        TestCreatePQGroup(runtime, ++txId, "/MyRoot",
            R"( Name: "PQ/Topic1"
                TotalGroupCount: 2
                PartitionPerTablet: 2
                PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10}}
            )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQ"),
                           {NLs::Finished});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/PQ/Topic1"),
                           {NLs::Finished});

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA/DirB", {NKikimrScheme::StatusAlreadyExists});
        TestMkDir(runtime, ++txId, "/MyRoot/DirC", "DirA/DirB", {NKikimrScheme::StatusPathDoesNotExist});
        TestMkDir(runtime, ++txId, "/MyRoot/DirA", "/DirD/DirE", {NKikimrScheme::StatusSchemeError});
        TestMkDir(runtime, ++txId, "/MyRoot/DirA", "DirD/DirE/", {NKikimrScheme::StatusSchemeError});
        TestMkDir(runtime, ++txId, "/MyRoot/Tables/Table1", "DirA/DirB", {NKikimrScheme::StatusPathIsNotDirectory});

        TestMkDir(runtime, ++txId, "/MyRoot", "x/y/z");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/x/y/z"),
                           {NLs::Finished,
                            NLs::CreatedAt(txId)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/x/y"),
                           {NLs::Finished,
                            NLs::CreatedAt(txId)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/x"),
                           {NLs::Finished,
                            NLs::CreatedAt(txId)});

        TestRmDir(runtime, ++txId, "/MyRoot/x/y", "z");
        env.TestWaitNotification(runtime, txId);
        TestRmDir(runtime, ++txId, "/MyRoot/x", "y");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "x/y/z");
        env.TestWaitNotification(runtime, txId);

        TestRmDir(runtime, ++txId, "/MyRoot/x/y", "z");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "x/y/z");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot",
            R"( Name: "WrongTables/Table1"
                Columns { Name: "RowId" Type: "Uint64" }
                KeyColumnNames: ["WrongRowId"]
            )", {NKikimrScheme::StatusSchemeError});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/WrongTables"),
                           {NLs::PathNotExist});
    }

    Y_UNIT_TEST(AlterTableAndAfterSplit) { //+
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 123;

        TestCreateSubDomain(runtime, ++txId,  "/MyRoot",
                            "PlanResolution: 50 "
                            "Coordinators: 1 "
                            "Mediators: 1 "
                            "TimeCastBucketsPerMediator: 2 "
                            "Name: \"USER_0\""
                            "StoragePools {"
                            "  Name: \"name_USER_0_kind_hdd-1\""
                            "  Kind: \"hdd-1\""
                            "}"
                            "StoragePools {"
                            "  Name: \"name_USER_0_kind_hdd-2\""
                            "  Kind: \"hdd-2\""
                            "}");

        TestCreateTable(runtime, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            UniformPartitionsCount: 1
                            PartitionConfig {
                              CompactionPolicy {
                                InMemSizeToSnapshot: 4194304
                                InMemStepsToSnapshot: 300
                                InMemForceStepsToSnapshot: 500
                                InMemForceSizeToSnapshot: 16777216
                                InMemCompactionBrokerQueue: 0
                                ReadAheadHiThreshold: 67108864
                                ReadAheadLoThreshold: 16777216
                                MinDataPageSize: 7168
                                SnapBrokerQueue: 0
                                Generation {
                                  GenerationId: 0
                                  SizeToCompact: 0
                                  CountToCompact: 8
                                  ForceCountToCompact: 8
                                  ForceSizeToCompact: 134217728
                                  CompactionBrokerQueue: 1
                                  KeepInCache: true
                                }
                              }
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {
                                    PreferredPoolKind: "hdd-1"
                                  }
                                  Log {
                                    PreferredPoolKind: "hdd-1"
                                  }
                                  Data {
                                    PreferredPoolKind: "hdd-1"
                                  }
                                  External {
                                    PreferredPoolKind: "hdd-2"
                                  }
                                  ExternalThreshold: 524288
                                }
                              }
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {
                                    PreferredPoolKind: "hdd-1"
                                  }
                                  Log {
                                    PreferredPoolKind: "hdd-1"
                                  }
                                  Data {
                                    PreferredPoolKind: "hdd-1"
                                  }
                                  External {
                                    PreferredPoolKind: "hdd-2"
                                  }
                                  ExternalThreshold: 524288
                                }
                              }
                            }
                        )", {NKikimrScheme::StatusInvalidParameter});
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            UniformPartitionsCount: 1
                            PartitionConfig {
                              CompactionPolicy {
                                InMemSizeToSnapshot: 4194304
                                InMemStepsToSnapshot: 300
                                InMemForceStepsToSnapshot: 500
                                InMemForceSizeToSnapshot: 16777216
                                InMemCompactionBrokerQueue: 0
                                ReadAheadHiThreshold: 67108864
                                ReadAheadLoThreshold: 16777216
                                MinDataPageSize: 7168
                                SnapBrokerQueue: 0
                                Generation {
                                  GenerationId: 0
                                  SizeToCompact: 0
                                  CountToCompact: 8
                                  ForceCountToCompact: 8
                                  ForceSizeToCompact: 134217728
                                  CompactionBrokerQueue: 1
                                  KeepInCache: true
                                }
                              }
                              ColumnFamilies {
                                Id: 0
                                ColumnCodec: ColumnCodecPlain
                                ColumnCache: ColumnCacheNone
                                ColumnCacheMode: ColumnCacheModeRegular
                                StorageConfig {
                                  SysLog {
                                    PreferredPoolKind: "hdd-1"
                                  }
                                  Log {
                                    PreferredPoolKind: "hdd-1"
                                  }
                                  Data {
                                    PreferredPoolKind: "hdd-1"
                                  }
                                  External {
                                    PreferredPoolKind: "hdd-2"
                                  }
                                  ExternalThreshold: 524288
                                }
                              }
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table"
                            PartitionConfig {
                             ColumnFamilies {
                               Id: 0
                               ColumnCodec: ColumnCodecLZ4
                               ColumnCache: ColumnCacheNone
                               ColumnCacheMode: ColumnCacheModeRegular
                               StorageConfig {
                                 SysLog {
                                   PreferredPoolKind: "hdd-1"
                                 }
                                 Log {
                                   PreferredPoolKind: "hdd-1"
                                 }
                                 Data {
                                   PreferredPoolKind: "hdd-1"
                                 }
                                 External {
                                   PreferredPoolKind: "hdd-2"
                                 }
                                 ExternalThreshold: 5204288
                               }
                             }
                            }
                        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/Table", true, true),
                           {[] (auto describeRes) {
                               auto& partConfig = describeRes.GetPathDescription().GetTable().GetPartitionConfig();
                               UNIT_ASSERT_VALUES_EQUAL_C(partConfig.ColumnFamiliesSize(), 1, "ColumnFamilies is uniq");
                               UNIT_ASSERT_VALUES_EQUAL_C(partConfig.GetColumnFamilies(0).GetStorageConfig().GetExternalThreshold(), 5204288, "ExternalThreshold is altered");
                               UNIT_ASSERT_VALUES_EQUAL_C((int)partConfig.GetColumnFamilies(0).GetColumnCodec(), (int)NKikimrSchemeOp::EColumnCodec::ColumnCodecLZ4, "ColumnCodec is altered");
                           }});

        TestSplitTable(runtime, ++txId, "/MyRoot/USER_0/Table", R"(
                                SourceTabletId: 72075186233409548
                                SplitBoundary {
                                    KeyPrefix {
                                        Tuple { Optional { Uint32: 1000 } }
                                    }
                                })");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table"
                            PartitionConfig {
                             ColumnFamilies {
                               Id: 0
                               ColumnCodec: ColumnCodecLZ4
                               ColumnCache: ColumnCacheEver
                               ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                               StorageConfig {
                                 SysLog {
                                   PreferredPoolKind: "hdd-1"
                                 }
                                 Log {
                                   PreferredPoolKind: "hdd-1"
                                 }
                                 Data {
                                   PreferredPoolKind: "hdd-1"
                                 }
                                 External {
                                   PreferredPoolKind: "hdd-2"
                                 }
                                 ExternalThreshold: 5604288
                               }
                             }
                            })");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/Table", true, true),
                           {[] (auto describeRes) {
                               auto& partConfig = describeRes.GetPathDescription().GetTable().GetPartitionConfig();
                               UNIT_ASSERT_VALUES_EQUAL_C(partConfig.ColumnFamiliesSize(), 1, "ColumnFamilies is uniq");
                               UNIT_ASSERT_VALUES_EQUAL_C(partConfig.GetColumnFamilies(0).GetStorageConfig().GetExternalThreshold(), 5604288, "ExternalThreshold is altered");
                               UNIT_ASSERT_VALUES_EQUAL_C((int)partConfig.GetColumnFamilies(0).GetColumnCache(), (int)NKikimrSchemeOp::EColumnCache::ColumnCacheEver, "ColumnCache is altered");
                               UNIT_ASSERT_VALUES_EQUAL_C((int)partConfig.GetColumnFamilies(0).GetColumnCacheMode(), (int)NKikimrSchemeOp::EColumnCacheMode::ColumnCacheModeTryKeepInMemory, "ColumnCacheMode is altered");
                           }});

        TestAlterTable(runtime, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table"
                            PartitionConfig {
                             ColumnFamilies {
                               Id: 0
                               ColumnCodec: ColumnCodecLZ4
                               ColumnCache: ColumnCacheEver
                               ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                               StorageConfig {
                                 ExternalThreshold: 5604289
                               }
                             }
                            })");
        env.TestWaitNotification(runtime, txId);


        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/Table", true, true),
                           {[] (auto describeRes) {
                               auto& partConfig = describeRes.GetPathDescription().GetTable().GetPartitionConfig();
                               UNIT_ASSERT_VALUES_EQUAL_C(partConfig.ColumnFamiliesSize(), 1, "ColumnFamilies is uniq");
                               UNIT_ASSERT_VALUES_EQUAL_C(partConfig.GetColumnFamilies(0).GetStorageConfig().GetExternalThreshold(), 5604289, "ExternalThreshold is altered");
                               UNIT_ASSERT_VALUES_EQUAL_C((int)partConfig.GetColumnFamilies(0).GetColumnCache(), (int)NKikimrSchemeOp::EColumnCache::ColumnCacheEver, "ColumnCache is altered");
                               UNIT_ASSERT_VALUES_EQUAL_C((int)partConfig.GetColumnFamilies(0).GetColumnCacheMode(), (int)NKikimrSchemeOp::EColumnCacheMode::ColumnCacheModeTryKeepInMemory, "ColumnCacheMode is altered");
                               const auto& storageConfig = partConfig.GetColumnFamilies(0).GetStorageConfig();
                               UNIT_ASSERT_VALUES_EQUAL_C(storageConfig.GetSysLog().GetPreferredPoolKind(), "hdd-1", "SysLog pool kind must not be lost");
                               UNIT_ASSERT_VALUES_EQUAL_C(storageConfig.GetLog().GetPreferredPoolKind(), "hdd-1", "Log pool kind must not be lost");
                               UNIT_ASSERT_VALUES_EQUAL_C(storageConfig.GetData().GetPreferredPoolKind(), "hdd-1", "Data pool kind must not be lost");
                               UNIT_ASSERT_VALUES_EQUAL_C(storageConfig.GetExternal().GetPreferredPoolKind(), "hdd-2", "External pool kind must not be lost");
                           }});

        TestAlterTable(runtime, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table"
                            PartitionConfig {
                             ColumnFamilies {
                               Id: 0
                               ColumnCodec: ColumnCodecLZ4
                               ColumnCache: ColumnCacheEver
                               ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                               StorageConfig {
                                   SysLog {
                                     PreferredPoolKind: "hdd-1"
                                   }
                                   Log {
                                     PreferredPoolKind: "hdd-1"
                                   }
                                   Data {
                                     PreferredPoolKind: "hdd-1"
                                   }
                                   External {
                                     PreferredPoolKind: "hdd-2"
                                   }
                                   ExternalThreshold: 5604288
                               }
                             }
                             StorageRooms {}
                            }
                        )", {NKikimrScheme::StatusInvalidParameter});

        // Drop the table and wait for every TFamilyDescription to be cleaned up
        TestDropTable(runtime, ++txId, "/MyRoot/USER_0", "Table");
        env.TestWaitNotification(runtime, txId);
        env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets+2, TTestTxConfig::FakeHiveTablets+10));
    }

    Y_UNIT_TEST_FLAG(RejectSystemViewPath, EnableSystemNamesProtection) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSystemNamesProtection(EnableSystemNamesProtection)
                                               .EnableRealSystemViewPaths(false));

        // Make AdministrationAllowedSIDs not empty to deny anonymous user cluster admin privilege
        // (this test follows the suite of many others to use anonymous user to do stuff).
        runtime.GetAppData().AdministrationAllowedSIDs.push_back("thou-shalt-not-pass");
        // Then, when EnableSystemNamesProtection == false, .sys should be impossible to create because of special check,
        // and when EnableSystemNamesProtection == true, .sys should be impossible to create because client is not an admin.
        //
        // EnableSystemNamesProtection == true allow cluster admin to create any reserved names
        // and there is whole other ut_system_names testsuite that tests behavior around creation of system names.

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \".sys\""
                            "Columns { Name: \"key\" Type: \"Uint32\"}"
                            "KeyColumnNames: [\"key\"]",
                        {NKikimrScheme::StatusSchemeError});

        TestMkDir(runtime, ++txId, "/MyRoot", ".sys", {NKikimrScheme::StatusSchemeError});
        TestMkDir(runtime, ++txId, "/MyRoot", ".sys/partition_stats", {NKikimrScheme::StatusSchemeError});
        TestMkDir(runtime, ++txId, "/MyRoot", "DirA/.sys/partition_stats", {NKikimrScheme::StatusSchemeError});
    }

    Y_UNIT_TEST(DocumentApiVersion) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Document api version must be a number
        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table\" "
                        "Columns { Name: \"Key\" Type: \"Uint64\"} "
                        "Columns { Name: \"Value\" Type: \"Uint64\"} "
                        "KeyColumnNames: [\"Key\"]",
                        {NKikimrScheme::StatusInvalidParameter},
                        AlterUserAttrs({{"__document_api_version", "foo"}}));

        // Document api version cannot be zero
        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table\" "
                        "Columns { Name: \"Key\" Type: \"Uint64\"} "
                        "Columns { Name: \"Value\" Type: \"Uint64\"} "
                        "KeyColumnNames: [\"Key\"]",
                        {NKikimrScheme::StatusInvalidParameter},
                        AlterUserAttrs({{"__document_api_version", "0"}}));

        // Document api version 1 is ok
        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"Table\" "
                        "Columns { Name: \"Key\" Type: \"Uint64\"} "
                        "Columns { Name: \"Value\" Type: \"Uint64\"} "
                        "KeyColumnNames: [\"Key\"]",
                        {NKikimrScheme::StatusAccepted},
                        AlterUserAttrs({{"__document_api_version", "1"}}));
        env.TestWaitNotification(runtime, txId);

        // Changing document api version is not allowed
        TestUserAttrs(runtime, ++txId, "/MyRoot", "Table", {NKikimrScheme::StatusInvalidParameter},
            AlterUserAttrs({{"__document_api_version", "2"}}), { });

        // Removing document api version is not allowed
        TestUserAttrs(runtime, ++txId, "/MyRoot", "Table", {NKikimrScheme::StatusInvalidParameter},
            AlterUserAttrs({{"__document_api_version", ""}}), { });

        // Create a new table without an attribute
        TestCreateTable(runtime, ++txId, "/MyRoot",
                        "Name: \"TableWoDocumentApi\" "
                        "Columns { Name: \"Key\" Type: \"Uint64\"} "
                        "Columns { Name: \"Value\" Type: \"Uint64\"} "
                        "KeyColumnNames: [\"Key\"]");
        env.TestWaitNotification(runtime, txId);

        // Adding document api version is not allowed
        TestUserAttrs(runtime, ++txId, "/MyRoot", "TableWoDocumentApi", {NKikimrScheme::StatusInvalidParameter},
            AlterUserAttrs({{"__document_api_version", "1"}}), { });

        // Creating other objects (e.g. directories) with document api version is not allowed
        TestMkDir(runtime, ++txId, "/MyRoot", "DirA",
            {NKikimrScheme::StatusInvalidParameter},
            AlterUserAttrs({{"__document_api_version", "1"}}));
    }

    Y_UNIT_TEST(ListNotCreatedDirCase) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TVector<THolder<IEventHandle>> suppressed;
        auto defObserver = SetSuppressObserver(runtime, suppressed, TEvTxProcessing::EvPlanStep);
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        WaitForSuppressed(runtime, suppressed, 1, defObserver);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir"),
                           {NLs::NotFinished,
                           NLs::PathVersionEqual(2),
                           NLs::ChildrenCount(0)});

        for (auto &msg : suppressed) {
            runtime.Send(msg.Release());
        }
        suppressed.clear();

        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir"),
                           {NLs::Finished,
                           NLs::PathVersionEqual(3),
                           NLs::ChildrenCount(0)});
    }

    Y_UNIT_TEST(ListNotCreatedIndexCase) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TVector<THolder<IEventHandle>> suppressed;
        auto defObserver = SetSuppressObserver(runtime, suppressed, TEvTxProcessing::EvPlanStep);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Dir/Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "indexed" Type: "Uint64" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndex"
              KeyColumnNames: ["indexed"]
              Type: EIndexTypeGlobalAsync
            }
        )");
        WaitForSuppressed(runtime, suppressed, 1, defObserver);
        expectedDomainPaths += 4;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished,
                           NLs::ChildrenCount(2),
                           NLs::ShardsInsideDomain(2),
                           NLs::PathsInsideDomain(expectedDomainPaths)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir"),
                           {NLs::NotFinished,
                           NLs::PathVersionEqual(4),
                           NLs::ChildrenCount(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir/Table"),
                           {NLs::NotFinished,
                           NLs::PathVersionEqual(1),
                           NLs::ChildrenCount(0)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir/Table/UserDefinedIndex", true, true, true),
                           {NLs::NotFinished,
                           NLs::PathVersionEqual(1),
                           NLs::ChildrenCount(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir/Table/UserDefinedIndex/indexImplTable", true, true, true),
                           {NLs::NotFinished,
                           NLs::PathVersionEqual(1),
                           NLs::ChildrenCount(0)});

        for (auto &msg : suppressed) {
            runtime.Send(msg.Release());
        }
        suppressed.clear();

        env.TestWaitNotification(runtime, txId);


        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished,
                           NLs::ChildrenCount(2),
                           NLs::ShardsInsideDomain(2),
                           NLs::PathsInsideDomain(expectedDomainPaths)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir"),
                           {NLs::Finished,
                           NLs::PathVersionEqual(6),
                           NLs::ChildrenCount(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir/Table"),
                           {NLs::Finished,
                           NLs::PathVersionEqual(3),
                           NLs::ChildrenCount(0)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir/Table/UserDefinedIndex", true, true, true),
                           {NLs::Finished,
                           NLs::PathVersionEqual(2),
                           NLs::ChildrenCount(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Dir/Table/UserDefinedIndex/indexImplTable", true, true, true),
                           {NLs::Finished,
                           NLs::PathVersionEqual(3),
                           NLs::ChildrenCount(0)});
    }

    Y_UNIT_TEST(ConsistentCopyAfterDropIndexes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 1;

        {
            auto fnWriteRow = [&] (ui64 tabletId, ui32 key) {
                TString writeQuery = Sprintf(R"(
                    (
                        (let key '( '('key (Uint64 '%u)) ) )
                        (let value '('('value (Utf8 'aaaaaaaa)) ) )
                        (return (AsList (UpdateRow '__user__Table1 key value) ))
                    )
                )", key);
                NKikimrMiniKQL::TResult result;
                TString err;
                ui32 res = LocalMiniKQL(runtime, tabletId, writeQuery, result, err);
                UNIT_ASSERT_VALUES_EQUAL(err, "");
                UNIT_ASSERT_VALUES_EQUAL(res, 0);
            };
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 0);
        }

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table1", "Sync", {"value"});
        env.TestWaitNotification(runtime, txId, TTestTxConfig::SchemeShard);
        expectedDomainPaths += 2;

        auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        Y_ASSERT(descr.GetIndexBuild().GetState() == Ydb::Table::IndexBuildState::STATE_DONE);

        TestCopyTable(runtime, ++txId, "/MyRoot", "Copy1", "/MyRoot/Table1");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 3;

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table1"
            IndexName: "Sync"
        )");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths -= 2;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(3),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(4)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(8),
                            NLs::CheckColumns("Table1", {"key", "value"}, {}, {"key"}),
                            NLs::IndexesCount(0)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy1"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::CheckColumns("Copy1", {"key", "value"}, {}, {"key"}),
                            NLs::IndexesCount(1)});

        TestConsistentCopyTables(runtime, ++txId, "/", R"(
                       CopyTableDescriptions {
                         SrcPath: "/MyRoot/Table1"
                         DstPath: "/MyRoot/Copy2"
                       }
                      CopyTableDescriptions {
                        SrcPath: "/MyRoot/Copy1"
                        DstPath: "/MyRoot/Copy3"
                      }
         )");
        env.TestWaitNotification(runtime, txId);
        expectedDomainPaths += 4;

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::ChildrenCount(5),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(7)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(8),
                            NLs::IndexesCount(0)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy1"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::IndexesCount(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy2"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::IndexesCount(0)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Copy3"),
                           {NLs::IsTable,
                            NLs::PathVersionEqual(3),
                            NLs::IndexesCount(1)});
    }

    Y_UNIT_TEST(SplitAlterCopy) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        {
            TVector<THolder<IEventHandle>> suppressed;
            auto defObserver = SetSuppressObserver(runtime, suppressed, TEvDataShard::EvInitSplitMergeDestination);

            ++txId;
            TestSplitTable(runtime, 103, "/MyRoot/Table", R"(
                                    SourceTabletId: 72075186233409546
                                    SplitBoundary {
                                        KeyPrefix {
                                            Tuple { Optional { Uint64: 1000 } }
                                        }
                                    })");
            ++txId;
            TestAlterTable(runtime, 102, "/MyRoot",
                    R"(Name: "Table"
                        Columns { Name: "add_1"  Type: "Uint32"}
                    )");

            WaitForSuppressed(runtime, suppressed, 2, defObserver);
        }

        {
            TVector<THolder<IEventHandle>> suppressed;
            auto defObserver = SetSuppressObserver(runtime, suppressed, TEvTxProcessing::EvPlanStep);

            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

            env.TestWaitNotification(runtime, 103);

            TestConsistentCopyTables(runtime, ++txId, "/", R"(
                           CopyTableDescriptions {
                             SrcPath: "/MyRoot/Table"
                             DstPath: "/MyRoot/copy"
                           })", {NKikimrScheme::StatusMultipleModifications});

            WaitForSuppressed(runtime, suppressed, 3, defObserver);
        }

    }

    Y_UNIT_TEST_FLAG(DropNotNullCompositeCoverIndexSchema, CoveredColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key1" Type: "Int32" NotNull: true }
                Columns { Name: "key2" Type: "Int32" NotNull: true }
                Columns { Name: "col1" Type: "Int32" NotNull: true }
                Columns { Name: "col2" Type: "Int32" NotNull: true }
                Columns { Name: "col3" Type: "Int32" NotNull: true }
                Columns { Name: "col4" Type: "Int32" NotNull: true }
                KeyColumnNames: ["key1", "key2"]
            }
            IndexDescription { Name: "i" KeyColumnNames: ["col1", "col2"] DataColumnNames: ["col3", "col4"] }
            IndexDescription { Name: "other" KeyColumnNames: ["col1"] DataColumnNames: ["col3"] }
        )");
        env.TestWaitNotification(runtime, txId);

        const TString column = CoveredColumn ? "col4" : "col2";
        TMap<TString, NKikimrSchemeOp::TTableDescription> before;
        for (const TString& path : {TString("/MyRoot/Table"), TString("/MyRoot/Table/i/indexImplTable"),
                TString("/MyRoot/Table/other/indexImplTable")})
        {
            const auto describe = DescribePrivatePath(runtime, path);
            TestDescribeResult(describe, {NLs::PathExist});
            before[path] = describe.GetPathDescription().GetTable();
        }
        const auto indexVersion = DescribePrivatePath(runtime, "/MyRoot/Table/i")
            .GetPathDescription().GetTableIndex().GetSchemaVersion();
        auto checkSchema = [&](bool dropped) {
            for (const auto& [path, original] : before) {
                const auto describe = DescribePrivatePath(runtime, path);
                TestDescribeResult(describe, {NLs::PathExist});
                const auto& table = describe.GetPathDescription().GetTable();
                const bool affected = path != "/MyRoot/Table/other/indexImplTable";
                UNIT_ASSERT_VALUES_EQUAL_C(table.GetTableSchemaVersion(),
                    original.GetTableSchemaVersion() + (dropped && affected), path);
                UNIT_ASSERT_VALUES_EQUAL_C(table.ColumnsSize(), original.ColumnsSize(), path);
                UNIT_ASSERT_VALUES_EQUAL_C(TVector<TString>(table.GetKeyColumnNames().begin(), table.GetKeyColumnNames().end()),
                    TVector<TString>(original.GetKeyColumnNames().begin(), original.GetKeyColumnNames().end()), path);
                bool found = false;
                for (const auto& col : table.GetColumns()) {
                    UNIT_ASSERT_VALUES_EQUAL_C(col.GetNotNull(), !(dropped && col.GetName() == column),
                        path << ": " << col.GetName());
                    found |= col.GetName() == column;
                }
                UNIT_ASSERT_VALUES_EQUAL_C(found, affected, path);
            }
            const auto index = DescribePrivatePath(runtime, "/MyRoot/Table/i");
            TestDescribeResult(index, {NLs::PathExist, NLs::IndexKeys({"col1", "col2"}),
                NLs::IndexDataColumns({"col3", "col4"}), NLs::ChildrenCount(1)});
            UNIT_ASSERT_VALUES_EQUAL(index.GetPathDescription().GetTableIndex().GetSchemaVersion(), indexVersion + dropped);
            UNIT_ASSERT_VALUES_EQUAL(index.GetPathDescription().GetChildren(0).GetVersion().GetTableSchemaVersion(),
                before.at("/MyRoot/Table/i/indexImplTable").GetTableSchemaVersion() + dropped);
        };
        checkSchema(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", TStringBuilder()
            << "Name: \"Table\" Columns { Name: \"" << column << "\" NotNull: false }");
        env.TestWaitNotification(runtime, txId);
        checkSchema(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        checkSchema(true);
    }

    Y_UNIT_TEST_FLAGS(DropNotNullInternalDocumentId, UseRowId, Compact) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableFulltextIndex(true);
        flags.SetEnableFulltextIndexRowId(true);
        flags.SetEnableCompactFulltextIndex(Compact);
        runtime.GetAppData().AdministrationAllowedSIDs.push_back("root@builtin");
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "%s" NotNull: true }
                Columns { Name: "text" Type: "String" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "i" KeyColumnNames: ["text"] Type: %s
                FulltextIndexDescription {
                    Settings { columns { column: "text" analyzers { tokenizer: STANDARD } } }
                }
            }
        )", UseRowId ? "Utf8" : "Uint64",
            Compact ? "EIndexTypeGlobalFulltextCompactRelevance" : "EIndexTypeGlobalFulltextRelevance"));
        env.TestWaitNotification(runtime, txId);

        const TString column = UseRowId ? "__ydb_row_id" : "key";
        const TString implPath = "/MyRoot/Table/i/indexImplDocsTable";
        const auto indexVersion = DescribePrivatePath(runtime, "/MyRoot/Table/i")
            .GetPathDescription().GetTableIndex().GetSchemaVersion();
        TMap<TString, TString> before;
        for (const TString& path : {TString("/MyRoot/Table"), implPath}) {
            const auto describe = DescribePrivatePath(runtime, path);
            TestDescribeResult(describe, {NLs::PathExist});
            const auto& table = describe.GetPathDescription().GetTable();
            bool found = false;
            for (const auto& col : table.GetColumns()) {
                if (col.GetName() == column) {
                    UNIT_ASSERT_C(col.GetNotNull(), path);
                    found = true;
                }
            }
            UNIT_ASSERT_C(found, path);
            before[path] = table.SerializeAsString();
        }
        // An administrator's direct Internal alter enables private-table access too.
        auto* request = InternalTransaction(AlterTableRequest(++txId, "/MyRoot/Table/i", TStringBuilder()
            << "Name: \"indexImplDocsTable\" Columns { Name: \"" << column << "\" NotNull: false }"));
        request->Record.SetUserToken(NACLib::TUserToken("root@builtin", {}).SerializeAsString());
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed, "requires a non-null document id"}});
        for (const auto& [path, schema] : before) {
            UNIT_ASSERT_VALUES_EQUAL_C(DescribePrivatePath(runtime, path)
                .GetPathDescription().GetTable().SerializeAsString(), schema, path);
        }
        const auto index = DescribePrivatePath(runtime, "/MyRoot/Table/i");
        TestDescribeResult(index, {NLs::PathExist, NLs::CheckPathState(), NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
        UNIT_ASSERT_VALUES_EQUAL(index.GetPathDescription().GetTableIndex().GetSchemaVersion(), indexVersion);
    }

    Y_UNIT_TEST_FLAG(DropNotNullWithMetrics, EnableDetailedMetrics) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDetailedMetrics(EnableDetailedMetrics);
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "Key" Type: "Uint64" }
                Columns { Name: "Value" Type: "Uint64" NotNull: true }
                Columns { Name: "Other" Type: "Uint64" NotNull: true }
                KeyColumnNames: ["Key"]
            }
            IndexDescription { Name: "byValue" KeyColumnNames: ["Value"] }
            IndexDescription { Name: "byOther" KeyColumnNames: ["Other"] }
        )");
        env.TestWaitNotification(runtime, txId);

        TMap<TString, ui64> versions;
        for (const TString& path : {TString("/MyRoot/Table"), TString("/MyRoot/Table/byValue/indexImplTable"),
                TString("/MyRoot/Table/byOther/indexImplTable")})
        {
            versions[path] = DescribePrivatePath(runtime, path).GetPathDescription().GetTable().GetTableSchemaVersion();
        }
        TString alter = R"(Name: "Table" Columns { Name: "Value" NotNull: false })";
        if (EnableDetailedMetrics) {
            alter += R"(DetailedMetricsSettings { Configured { MetricsLevel: MetricsLevelTable } })";
        }
        TestAlterTable(runtime, ++txId, "/MyRoot", alter);
        env.TestWaitNotification(runtime, txId);

        for (const auto& [path, version] : versions) {
            const auto table = DescribePrivatePath(runtime, path).GetPathDescription().GetTable();
            const bool containsValue = path != "/MyRoot/Table/byOther/indexImplTable";
            // Both changes must share one ALTER, with one version increment per table.
            UNIT_ASSERT_VALUES_EQUAL_C(table.GetTableSchemaVersion(),
                version + (containsValue || EnableDetailedMetrics), path);
            UNIT_ASSERT_VALUES_EQUAL_C(table.HasDetailedMetricsSettings(), EnableDetailedMetrics, path);
            if (EnableDetailedMetrics) {
                UNIT_ASSERT_C(table.GetDetailedMetricsSettings().GetConfigured().GetMetricsLevel()
                    == NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable, path);
            }
            bool found = false;
            for (const auto& column : table.GetColumns()) {
                if (column.GetName() == "Value") {
                    UNIT_ASSERT_C(!column.GetNotNull(), path);
                    found = true;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(found, containsValue, path);
        }
    }

    Y_UNIT_TEST_FLAG(DropNotNullWithBusyIndex, ImplementationOnly) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "Key" Type: "Uint64" }
                Columns { Name: "Value" Type: "Uint64" NotNull: true }
                Columns { Name: "Covered" Type: "Uint64" NotNull: true }
                KeyColumnNames: ["Key"]
            }
            IndexDescription { Name: "idx" KeyColumnNames: ["Value"] DataColumnNames: ["Covered"] Type: EIndexTypeGlobal }
        )");
        env.TestWaitNotification(runtime, txId);

        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposals(runtime);
        const ui64 indexTxId = ++txId;
        if (ImplementationOnly) {
            // Start a standalone internal impl-table alter in a multi-transaction request.
            // The preceding indexed-table creation enables access to private paths without
            // altering the target index object, so only its impl table is busy.
            auto request = CreateIndexedTableRequest(indexTxId, "/MyRoot", R"(
                TableDescription {
                    Name: "Unrelated" Columns { Name: "Key" Type: "Uint64" }
                    Columns { Name: "Value" Type: "Uint64" } KeyColumnNames: ["Key"]
                }
                IndexDescription { Name: "idx" KeyColumnNames: ["Value"] }
            )");
            THolder<TEvSchemeShard::TEvModifySchemeTransaction> implAlter(
                InternalTransaction(AlterTableRequest(indexTxId, "/MyRoot/Table/idx", R"(
                    Name: "indexImplTable" Columns { Name: "Covered" NotNull: false }
                )")));
            *request->Record.AddTransaction() = implAlter->Record.GetTransaction(0);
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
            TestModificationResults(runtime, indexTxId, {NKikimrScheme::StatusAccepted});
        } else {
            TestAlterTable(runtime, indexTxId, "/MyRoot/Table/idx", R"(
                Name: "indexImplTable"
                PartitionConfig { PartitioningPolicy { MinPartitionsCount: 2 } }
            )");
        }
        runtime.WaitFor("index alteration to reach the shard", [&] { return proposals.size(); });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/idx"), {
            NLs::CheckPathState(ImplementationOnly ? NKikimrSchemeOp::EPathStateNoChanges : NKikimrSchemeOp::EPathStateAlter),
        });
        const auto before = DescribePrivatePath(runtime, "/MyRoot/Table").GetPathDescription().GetTable();
        const auto indexBefore = DescribePrivatePath(runtime, "/MyRoot/Table/idx/indexImplTable").GetPathDescription().GetTable();
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "Value" NotNull: false }
        )", {NKikimrScheme::StatusMultipleModifications});
        const auto after = DescribePrivatePath(runtime, "/MyRoot/Table").GetPathDescription().GetTable();
        const auto indexAfter = DescribePrivatePath(runtime, "/MyRoot/Table/idx/indexImplTable").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(before.GetTableSchemaVersion(), after.GetTableSchemaVersion());
        UNIT_ASSERT_VALUES_EQUAL(indexBefore.GetTableSchemaVersion(), indexAfter.GetTableSchemaVersion());
        for (const auto* table : {&after, &indexAfter}) {
            bool found = false;
            for (const auto& column : table->GetColumns()) {
                if (column.GetName() == "Value") {
                    UNIT_ASSERT(column.GetNotNull());
                    found = true;
                }
            }
            UNIT_ASSERT(found);
        }
        proposals.Stop().Unblock();
        env.TestWaitNotification(runtime, indexTxId);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "Value" NotNull: false }
        )");
        env.TestWaitNotification(runtime, txId);
        for (const TString& path : {TString("/MyRoot/Table"), TString("/MyRoot/Table/idx/indexImplTable")}) {
            const auto table = DescribePrivatePath(runtime, path).GetPathDescription().GetTable();
            for (const auto& column : table.GetColumns()) {
                if (column.GetName() == "Value") {
                    UNIT_ASSERT(!column.GetNotNull());
                }
            }
        }
    }

    Y_UNIT_TEST(DropNotNullWithBusyUnchangedFulltextIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableFulltextIndex(true);
        flags.SetEnableCompactFulltextIndex(false);
        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "Key" Type: "Uint64" NotNull: true }
                Columns { Name: "Text" Type: "String" NotNull: true }
                Columns { Name: "Covered" Type: "Uint64" NotNull: true }
                KeyColumnNames: ["Key"]
            }
            IndexDescription {
                Name: "idx" KeyColumnNames: ["Text"] DataColumnNames: ["Covered"]
                Type: EIndexTypeGlobalFulltextPlain
                FulltextIndexDescription {
                    Settings { columns { column: "Text" analyzers { tokenizer: STANDARD } } }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const TString indexPath = "/MyRoot/Table/idx";
        const TString implPath = indexPath + "/indexImplTable";
        const ui64 indexTxId = ++txId;
        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposals(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTxId() == indexTxId;
        });
        TestAlterTable(runtime, indexTxId, indexPath, R"(
            Name: "indexImplTable"
            PartitionConfig { PartitioningPolicy { MinPartitionsCount: 2 } }
        )");
        runtime.WaitFor("index alteration to reach the shard", [&] { return !proposals.empty(); });
        const auto implBefore = DescribePrivatePath(runtime, implPath).GetPathDescription().GetTable();
        for (const auto& column : implBefore.GetColumns()) {
            UNIT_ASSERT_VALUES_UNEQUAL(column.GetName(), "Text");
        }
        const auto indexBefore = DescribePrivatePath(runtime, indexPath).GetPathDescription().GetTableIndex();
        auto checkBusyIndex = [&] {
            TestDescribeResult(DescribePrivatePath(runtime, indexPath), {
                NLs::CheckPathState(NKikimrSchemeOp::EPathStateAlter),
            });
            TestDescribeResult(DescribePrivatePath(runtime, implPath), {
                NLs::CheckPathState(NKikimrSchemeOp::EPathStateAlter),
            });
            UNIT_ASSERT_VALUES_EQUAL(DescribePrivatePath(runtime, implPath)
                .GetPathDescription().GetTable().SerializeAsString(), implBefore.SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(DescribePrivatePath(runtime, indexPath)
                .GetPathDescription().GetTableIndex().SerializeAsString(), indexBefore.SerializeAsString());
        };
        checkBusyIndex();

        auto expected = DescribePrivatePath(runtime, "/MyRoot/Table").GetPathDescription().GetTable();
        bool found = false;
        for (auto& column : *expected.MutableColumns()) {
            if (column.GetName() == "Text") {
                UNIT_ASSERT(column.GetNotNull());
                column.SetNotNull(false);
                found = true;
            }
        }
        UNIT_ASSERT(found);
        expected.SetTableSchemaVersion(expected.GetTableSchemaVersion() + 1);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table" Columns { Name: "Text" NotNull: false }
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(DescribePrivatePath(runtime, "/MyRoot/Table")
            .GetPathDescription().GetTable().SerializeAsString(), expected.SerializeAsString());
        checkBusyIndex();

        proposals.Stop().Unblock();
        env.TestWaitNotification(runtime, indexTxId);
        TestDescribeResult(DescribePrivatePath(runtime, indexPath), {NLs::CheckPathState()});
        TestDescribeResult(DescribePrivatePath(runtime, implPath), {NLs::CheckPathState()});
    }

    Y_UNIT_TEST_FLAG(DropNotNullWithMigratedIndex, IndexedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(Name: "Tenant")");
        TestAlterSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "Key" Type: "Uint64" NotNull: true }
                Columns { Name: "Indexed" Type: "Uint64" NotNull: true }
                Columns { Name: "Other" Type: "Uint64" NotNull: true }
                KeyColumnNames: ["Key"]
            }
            IndexDescription { Name: "idx" KeyColumnNames: ["Indexed"] }
        )");
        env.TestWaitNotification(runtime, txId);
        TestUpgradeSubDomain(runtime, ++txId, "/MyRoot", "Tenant");
        env.TestWaitNotification(runtime, txId);
        TestUpgradeSubDomainDecision(runtime, ++txId, "/MyRoot", "Tenant", NKikimrSchemeOp::TUpgradeSubDomain::Commit);
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Tenant"), {
            NLs::IsExternalSubDomain("Tenant"), NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
        });
        UNIT_ASSERT_VALUES_UNEQUAL(tenantSchemeShard, TTestTxConfig::SchemeShard);
        const TString indexPath = "/MyRoot/Tenant/Table/idx";
        const auto indexBefore = DescribePrivatePath(runtime, tenantSchemeShard, indexPath).GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(indexBefore.GetSelf().GetSchemeshardId(), TTestTxConfig::SchemeShard);
        TMap<TString, TString> before;
        for (const TString& path : {TString("/MyRoot/Tenant/Table"), indexPath + "/indexImplTable"}) {
            const auto describe = DescribePrivatePath(runtime, tenantSchemeShard, path);
            TestDescribeResult(describe, {NLs::PathExist});
            const auto& table = describe.GetPathDescription().GetTable();
            for (const auto& column : table.GetColumns()) {
                UNIT_ASSERT_C(column.GetNotNull(), path << ": " << column.GetName());
            }
            before[path] = table.SerializeAsString();
        }

        const TString alter = TStringBuilder()
            << "Name: \"Table\" Columns { Name: \"" << (IndexedColumn ? "Indexed" : "Other") << "\" NotNull: false }";
        if (IndexedColumn) {
            TestAlterTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/Tenant", alter,
                {{NKikimrScheme::StatusPreconditionFailed, "Cannot alter migrated index"}});
        } else {
            TestAlterTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/Tenant", alter);
            env.TestWaitNotification(runtime, txId, tenantSchemeShard);
            NKikimrSchemeOp::TTableDescription expected;
            UNIT_ASSERT(expected.ParseFromString(before.at("/MyRoot/Tenant/Table")));
            for (auto& column : *expected.MutableColumns()) {
                if (column.GetName() == "Other") {
                    column.SetNotNull(false);
                }
            }
            expected.SetTableSchemaVersion(expected.GetTableSchemaVersion() + 1);
            before["/MyRoot/Tenant/Table"] = expected.SerializeAsString();
        }
        auto checkSchema = [&] {
            for (const auto& [path, schema] : before) {
                const auto describe = DescribePrivatePath(runtime, tenantSchemeShard, path);
                TestDescribeResult(describe, {NLs::PathExist, NLs::CheckPathState()});
                UNIT_ASSERT_VALUES_EQUAL_C(describe.GetPathDescription().GetTable().SerializeAsString(), schema, path);
            }
            const auto index = DescribePrivatePath(runtime, tenantSchemeShard, indexPath);
            TestDescribeResult(index, {NLs::PathExist, NLs::CheckPathState()});
            UNIT_ASSERT_VALUES_EQUAL(index.GetPathDescription().GetTableIndex().SerializeAsString(),
                indexBefore.GetTableIndex().SerializeAsString());
        };
        checkSchema();
        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
        checkSchema();
    }

    Y_UNIT_TEST(AlterIndexTableDirectly) {
        TTestBasicRuntime runtime;

        TTestEnvOptions opts;
        opts.EnableBackgroundCompaction(false);
        opts.DataShardStatsReportIntervalSeconds(1);

        TTestEnv env(runtime, opts);

        ui64 txId = 100;

        NDataShard::gDbStatsDataSizeResolution = 10;
        NDataShard::gDbStatsRowCountResolution = 10;

        runtime.GetAppData().AdministrationAllowedSIDs.push_back("true-root@builtin");

        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_DEBUG);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, {txId, txId-1});

        {
            auto fnWriteRow = [&] (ui64 tabletId, ui32 key, TString value, const char* table) {
                TString writeQuery = Sprintf(R"(
                    (
                        (let key   '( '('key   (Uint32 '%u ) ) ) )
                        (let row   '( '('value (Utf8 '%s) ) ) )
                        (return (AsList (UpdateRow '__user__%s key row) ))
                    )
                )", key, value.c_str(), table);
                NKikimrMiniKQL::TResult result;
                TString err;
                NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, writeQuery, result, err);
                UNIT_ASSERT_VALUES_EQUAL(err, "");
                UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);;
            };

            fnWriteRow(TTestTxConfig::FakeHiveTablets, 1, "A", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 2, "B", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 3, "C", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 4, "D", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 5, "E", "table");

            fnWriteRow(TTestTxConfig::FakeHiveTablets, 6, "F", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 7, "G", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 8, "H", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 9, "I", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 10, "J", "table");


            fnWriteRow(TTestTxConfig::FakeHiveTablets, 11, "K", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 12, "L", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 13, "M", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 14, "N", "table");
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 15, "O", "table");
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(0),
                            NLs::PathVersionEqual(3)});

        {
            TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/table", "indexByValue", {"value"});
            ui64 buildIndexId = txId;

            auto listing = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
            Y_ASSERT(listing.EntriesSize() == 1);

            env.TestWaitNotification(runtime, buildIndexId, TTestTxConfig::SchemeShard);

            auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId);
            Y_ASSERT(descr.GetIndexBuild().GetState() == Ydb::Table::IndexBuildState::STATE_DONE);
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(1),
                            NLs::PathVersionEqual(6)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/table/indexByValue", true, true, true),
                           {NLs::PathExist,
                            NLs::PathVersionEqual(3)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/table/indexByValue/indexImplTable", true, true, true),
                           {NLs::PathExist,
                            NLs::PathVersionEqual(4),
                            NLs::PartitionCount(1),
                            NLs::MinPartitionsCountEqual(1),
                            NLs::NoMaxPartitionsCount
                            });


        TestSplitTable(runtime, ++txId, "/MyRoot/table/indexByValue/indexImplTable", R"(
                            SourceTabletId: 72075186233409547
                            SplitBoundary {
                                KeyPrefix {
                                    Tuple { Optional { Text: "B" } }
                                }
                            }
                            SplitBoundary {
                                KeyPrefix {
                                    Tuple { Optional { Text: "D" } } Tuple {}
                                }
                            })");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/table/indexByValue/indexImplTable", true, true, true),
                           {NLs::PathExist,
                            NLs::PathVersionEqual(5),
                            NLs::PartitionCount(3),
                            NLs::MinPartitionsCountEqual(1),
                            NLs::NoMaxPartitionsCount
                            });

        // request direct alter of forbidden fields of indexImplTable
        TestAlterTable(runtime, ++txId, "/MyRoot/table/indexByValue/", R"(
                Name: "indexImplTable"
                KeyColumnNames: ["key", "value"]
                PartitionConfig {
                    PartitioningPolicy {
                        MinPartitionsCount: 1
                        SizeToSplit: 100502
                        FastSplitSettings {
                            SizeThreshold: 100502
                            RowCountThreshold: 100502
                        }
                    }
                }
            )",
            {TEvSchemeShard::EStatus::StatusNameConflict}
        );
        env.TestWaitNotification(runtime, txId);

        // altering non-default column families is not allowed
        TestAlterTable(runtime, ++txId, "/MyRoot/table/indexByValue/", R"(
                Name: "indexImplTable"
                KeyColumnNames: ["key", "value"]
                PartitionConfig {
                    ColumnFamilies {
                        Name: "test1"
                        ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                    }
                }
            )",
            {TEvSchemeShard::EStatus::StatusNameConflict}
        );
        env.TestWaitNotification(runtime, txId);

        {
            TestAlterTable(runtime, ++txId, "/MyRoot/table/indexByValue/", R"(
                        Name: "indexImplTable"
                        PartitionConfig {
                            PartitioningPolicy {
                                MinPartitionsCount: 1
                                SizeToSplit: 100500
                                FastSplitSettings {
                                    SizeThreshold: 100500
                                    RowCountThreshold: 100500
                                }
                            }
                            ColumnFamilies {
                                Name: "default"
                                ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                            }
                        }
               )"
            );
            env.TestWaitNotification(runtime, txId);
        }

        while (true) {
            TVector<THolder<IEventHandle>> suppressed;
            auto prevObserver = SetSuppressObserver(runtime, suppressed, TEvDataShard::TEvPeriodicTableStats::EventType);

            WaitForSuppressed(runtime, suppressed, 10, prevObserver);
            for (auto &msg : suppressed) {
                runtime.Send(msg.Release());
            }
            suppressed.clear();

            bool itIsEnough = false;

            auto descr = DescribePath(runtime, "/MyRoot/table/indexByValue/indexImplTable", true, true, true);

            NLs::TCheckFunc checkPartitionCount = [&] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                if (record.GetPathDescription().TablePartitionsSize() == 1) {
                    itIsEnough = true;
                }
            };

            auto pathVersion = TestDescribeResult(descr, {checkPartitionCount});

            if (itIsEnough) {
                break;
            }

            for (const auto& tPart: descr.GetPathDescription().GetTablePartitions()) {
                TActorId sender = runtime.AllocateEdgeActor();
                auto evTx = new TEvDataShard::TEvCompactBorrowed(pathVersion.PathId);
                ForwardToTablet(runtime, tPart.GetDatashardId(), sender, evTx);
            }
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/table/indexByValue", true, true, true),
                           {NLs::PathExist,
                            NLs::PathVersionEqual(4)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/table/indexByValue/indexImplTable", true, true, true),
                           {NLs::PathExist,
                            NLs::PartitionCount(1),
                            NLs::MinPartitionsCountEqual(1),
                            NLs::NoMaxPartitionsCount,
                            NLs::SizeToSplitEqual(100500),
                            NLs::ColumnFamiliesCount(1),
                            NLs::ColumnFamiliesHas(0),
                            [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                                const NKikimrSchemeOp::TTableDescription& tableDescription = record.GetPathDescription().GetTable();
                                const auto& partConfig = tableDescription.GetPartitionConfig();
                                UNIT_ASSERT_VALUES_EQUAL(
                                    (int)partConfig.GetColumnFamilies(0).GetColumnCacheMode(),
                                    (int)NKikimrSchemeOp::EColumnCacheMode::ColumnCacheModeTryKeepInMemory
                                );
                            }});
    }

    Y_UNIT_TEST(AlterMigratedIndexTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
        )");
        TestAlterSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestUpgradeSubDomain(runtime, ++txId, "/MyRoot", "Tenant");
        env.TestWaitNotification(runtime, txId);

        TestUpgradeSubDomainDecision(runtime, ++txId,  "/MyRoot", "Tenant", NKikimrSchemeOp::TUpgradeSubDomain::Commit);
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Tenant"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("Tenant"),
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
        });

        TestAlterTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/Tenant/Table/Index/", R"(
            Name: "indexImplTable"
            PartitionConfig {
              PartitioningPolicy {
                MinPartitionsCount: 1
                SizeToSplit: 100502
                FastSplitSettings {
                  SizeThreshold: 100502
                  RowCountThreshold: 100502
                }
              }
            }
        )", {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/Tenant/Table"), {
            NLs::PathExist,
        });
    }

    template <typename TCreateFn, typename TDropFn>
    void DisablePublicationsOfDropping(NSchemeCache::TSchemeCacheNavigate::EOp op, TCreateFn&& createFn, TDropFn&& dropFn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // disable publications
        {
            TControlBoard::SetValue(true, runtime.GetAppData().Icb->SchemeShardControls.DisablePublicationsOfDropping);
        }

        createFn(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        {
            auto nav = Navigate(runtime, "/MyRoot/Obj", op);
            const auto& entry = nav->ResultSet.at(0);
            UNIT_ASSERT_VALUES_EQUAL(entry.Status, NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);
        }

        dropFn(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        // still ok
        {
            auto nav = Navigate(runtime, "/MyRoot/Obj", op);
            const auto& entry = nav->ResultSet.at(0);
            UNIT_ASSERT_VALUES_EQUAL(entry.Status, NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);
        }

        // check after reboot (should be removed in process of sync)
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        while (true) {
            auto nav = Navigate(runtime, "/MyRoot/Obj", op);
            const auto& entry = nav->ResultSet.at(0);
            if ((entry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown)) {
                break;
            }

            env.SimulateSleep(runtime, TDuration::MilliSeconds(100));
        }

        // enable publications
        {
            TControlBoard::SetValue(false, runtime.GetAppData().Icb->SchemeShardControls.DisablePublicationsOfDropping);
        }

        createFn(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        {
            auto nav = Navigate(runtime, "/MyRoot/Obj", op);
            const auto& entry = nav->ResultSet.at(0);
            UNIT_ASSERT_VALUES_EQUAL(entry.Status, NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);
        }

        dropFn(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        {
            auto nav = Navigate(runtime, "/MyRoot/Obj", op);
            const auto& entry = nav->ResultSet.at(0);
            UNIT_ASSERT_VALUES_EQUAL(entry.Status, NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown);
        }
    }

    Y_UNIT_TEST(DisablePublicationsOfDropping_Dir) {
        DisablePublicationsOfDropping(NSchemeCache::TSchemeCacheNavigate::EOp::OpPath,
            [](TTestBasicRuntime& runtime, ui64& txId) {
                return TestMkDir(runtime, ++txId, "/MyRoot", "Obj");
            },
            [](TTestBasicRuntime& runtime, ui64& txId) {
                return TestRmDir(runtime, ++txId, "/MyRoot", "Obj");
            }
        );
    }

    Y_UNIT_TEST(DisablePublicationsOfDropping_Table) {
        DisablePublicationsOfDropping(NSchemeCache::TSchemeCacheNavigate::EOp::OpTable,
            [](TTestBasicRuntime& runtime, ui64& txId) {
                return TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                    Name: "Obj"
                    Columns { Name: "key"   Type: "Uint64" }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: ["key"]
                )");
            },
            [](TTestBasicRuntime& runtime, ui64& txId) {
                return TestDropTable(runtime, ++txId, "/MyRoot", "Obj");
            }
        );
    }

    Y_UNIT_TEST(DisablePublicationsOfDropping_IndexedTable) {
        DisablePublicationsOfDropping(NSchemeCache::TSchemeCacheNavigate::EOp::OpTable,
            [](TTestBasicRuntime& runtime, ui64& txId) {
                return TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
                    TableDescription {
                      Name: "Obj"
                      Columns { Name: "key"   Type: "Uint64" }
                      Columns { Name: "value" Type: "Utf8" }
                      KeyColumnNames: ["key"]
                    }
                    IndexDescription {
                      Name: "UserDefinedIndexByValue"
                      KeyColumnNames: ["value"]
                    }
                )");
            },
            [](TTestBasicRuntime& runtime, ui64& txId) {
                return TestDropTable(runtime, ++txId, "/MyRoot", "Obj");
            }
        );
    }

    Y_UNIT_TEST(DisablePublicationsOfDropping_Pq) {
        DisablePublicationsOfDropping(NSchemeCache::TSchemeCacheNavigate::EOp::OpTopic,
            [](TTestBasicRuntime& runtime, ui64& txId) {
                return TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
                    Name: "Obj"
                    TotalGroupCount: 1
                    PartitionPerTablet: 1
                    PQTabletConfig: { PartitionConfig { LifetimeSeconds: 10 } }
                )");
            },
            [](TTestBasicRuntime& runtime, ui64& txId) {
                return TestDropPQGroup(runtime, ++txId, "/MyRoot", "Obj");
            }
        );
    }

    Y_UNIT_TEST(DisablePublicationsOfDropping_Solomon) {
        DisablePublicationsOfDropping(NSchemeCache::TSchemeCacheNavigate::EOp::OpPath,
            [](TTestBasicRuntime& runtime, ui64& txId) {
                return TestCreateSolomon(runtime, ++txId, "/MyRoot", R"(
                    Name: "Obj"
                    PartitionCount: 1
                )");
            },
            [](TTestBasicRuntime& runtime, ui64& txId) {
                return TestDropSolomon(runtime, ++txId, "/MyRoot", "Obj");
            }
        );
    }

    Y_UNIT_TEST(TopicReserveSize) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        const auto AssertReserve = [&] (TString path, ui64 expectedReservedStorage) {
            TestDescribeResult(DescribePath(runtime, path),
                               {NLs::Finished,
                                NLs::TopicReservedStorage(expectedReservedStorage)});
        };

        // create with WriteSpeedInBytesPerSecond
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 19
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 1 * 13 * 19);

        // Change MeteringMode
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 19
                }
                MeteringMode: METERING_MODE_REQUEST_UNITS
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 0);

        // Change MeteringMode
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 19
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 1 * 13 * 19);

        // increase partitions count
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 7
            PartitionPerTablet: 7
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 19
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 7 * 13 * 19);

        // increase WriteSpeedInBytesPerSecond
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 7
            PartitionPerTablet: 7
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 23
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 7 * 13 * 23);

        // decrease WriteSpeedInBytesPerSecond
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 7
            PartitionPerTablet: 7
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 19
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 7 * 13 * 19);

        // increase LifetimeSeconds
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 7
            PartitionPerTablet: 7
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 17
                    WriteSpeedInBytesPerSecond : 23
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 7 * 17 * 23);

        // decrease LifetimeSeconds
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 7
            PartitionPerTablet: 7
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 19
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 7 * 13 * 19);

        // use StorageLimitBytes
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 7
            PartitionPerTablet: 7
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    StorageLimitBytes : 17
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 7 * 17);

        // increase StorageLimitBytes
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 7
            PartitionPerTablet: 7
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    StorageLimitBytes : 23
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 7 * 23);

        // decrease StorageLimitBytes
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 7
            PartitionPerTablet: 7
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    StorageLimitBytes : 17
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 7 * 17);

        // increase partitions count
        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 11
            PartitionPerTablet: 11
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    StorageLimitBytes : 17
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 11 * 17);

        // drop partiotion
        TestDropPQGroup(runtime, ++txId, "/MyRoot", "Topic1");
        env.TestWaitNotification(runtime, txId);


        // create with StorageLimitBytes
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic2"
            TotalGroupCount: 3
            PartitionPerTablet: 3
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    StorageLimitBytes : 17
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic2", 3 * 17);
    }

    Y_UNIT_TEST(TopicWithAutopartitioningReserveSize) {
        TTestEnvOptions opts;

        TTestBasicRuntime runtime;

        TTestEnv env(runtime, opts);
        ui64 txId = 100;

        const auto AssertReserve = [&] (TString path, ui64 expectedReservedStorage) {
            TestDescribeResult(DescribePath(runtime, path),
                               {NLs::Finished,
                                NLs::TopicReservedStorage(expectedReservedStorage)});
        };

        // create with WriteSpeedInBytesPerSecond
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 19
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
                PartitionStrategy {
                    MinPartitionCount: 1
                    MaxPartitionCount: 7
                    PartitionStrategyType: CAN_SPLIT_AND_MERGE
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 1 * 13 * 19);

        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            Split {
                Partition: 0
                SplitBoundary: 'A'
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 2 * 13 * 19); // There are only 2 active partitions

        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            Split {
                Partition: 1
                SplitBoundary: '0'
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 3 * 13 * 19); // There are only 3 active partitions

        TestAlterPQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Topic1"
            Merge {
                Partition: 2
                AdjacentPartition: 4
            }
        )");
        env.TestWaitNotification(runtime, txId);
        AssertReserve("/MyRoot/Topic1", 2 * 13 * 19); // There are only 2 active partitions
    }

    Y_UNIT_TEST(FindSubDomainPathId) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "SubDomenA"
        )");
        env.TestWaitNotification(runtime, txId);

        // create with WriteSpeedInBytesPerSecond
        TestCreatePQGroup(runtime, ++txId, "/MyRoot/SubDomenA", R"(
            Name: "Topic1"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 19
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto subDomainPathId = DescribePath(runtime, "/MyRoot/SubDomenA").GetPathId();
        auto topicTabletId = DescribePath(runtime, "/MyRoot/SubDomenA/Topic1", true, true, true)
                .GetPathDescription().GetPersQueueGroup().GetPartitions()[0].GetTabletId();

        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor(), new TEvSchemeShard::TEvFindTabletSubDomainPathId(topicTabletId));

        TAutoPtr<IEventHandle> handle;
        auto event = runtime.GrabEdgeEvent<TEvSchemeShard::TEvFindTabletSubDomainPathIdResult>(handle, TDuration::Seconds(1));
        UNIT_ASSERT(event);

        UNIT_ASSERT_VALUES_EQUAL(subDomainPathId, event->Record.GetSubDomainPathId());
    }

    Y_UNIT_TEST(FindSubDomainPathIdActor) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "SubDomenA"
        )");
        env.TestWaitNotification(runtime, txId);

        // create with WriteSpeedInBytesPerSecond
        TestCreatePQGroup(runtime, ++txId, "/MyRoot/SubDomenA", R"(
            Name: "Topic1"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 19
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto subDomainPathId = DescribePath(runtime, "/MyRoot/SubDomenA").GetPathId();
        auto topicTabletId = DescribePath(runtime, "/MyRoot/SubDomenA/Topic1", true, true, true)
                .GetPathDescription().GetPersQueueGroup().GetPartitions()[0].GetTabletId();

        runtime.Register(CreateFindSubDomainPathIdActor(runtime.AllocateEdgeActor(), topicTabletId, TTestTxConfig::SchemeShard, false));

        TAutoPtr<IEventHandle> handle;
        auto event = runtime.GrabEdgeEvent<TEvSchemeShard::TEvSubDomainPathIdFound>(handle, TDuration::Seconds(1));
        UNIT_ASSERT(event);

        UNIT_ASSERT_VALUES_EQUAL(subDomainPathId, event->LocalPathId);
    }

    Y_UNIT_TEST(FindSubDomainPathIdActorAsync) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "SubDomenA"
        )");
        env.TestWaitNotification(runtime, txId);

        // create with WriteSpeedInBytesPerSecond
        TestCreatePQGroup(runtime, ++txId, "/MyRoot/SubDomenA", R"(
            Name: "Topic1"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 13
                    WriteSpeedInBytesPerSecond : 19
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto subDomainPathId = DescribePath(runtime, "/MyRoot/SubDomenA").GetPathId();
        auto topicTabletId = DescribePath(runtime, "/MyRoot/SubDomenA/Topic1", true, true, true)
                .GetPathDescription().GetPersQueueGroup().GetPartitions()[0].GetTabletId();

        runtime.Register(CreateFindSubDomainPathIdActor(runtime.AllocateEdgeActor(), topicTabletId, TTestTxConfig::SchemeShard, true, TDuration::Seconds(2)));

        TAutoPtr<IEventHandle> handle;
        auto event = runtime.GrabEdgeEvent<TEvSchemeShard::TEvSubDomainPathIdFound>(handle, TDuration::Seconds(2));
        UNIT_ASSERT(event);

        UNIT_ASSERT_VALUES_EQUAL(subDomainPathId, event->LocalPathId);
    }

    Y_UNIT_TEST(CreateTopicOverDiskSpaceQuotas) {
        TTestBasicRuntime runtime;

        TTestEnvOptions opts;
        opts.DisableStatsBatching(true);
        opts.EnablePersistentPartitionStats(true);
        opts.EnableTopicDiskSubDomainQuota(true);

        TTestEnv env(runtime, opts);

        ui64 txId = 100;

        // Subdomain with a 1-byte data size quota
        TestCreateSubDomain(runtime, ++txId,  "/MyRoot", R"(
                        Name: "USER_1"
                        PlanResolution: 50
                        Coordinators: 1
                        Mediators: 1
                        TimeCastBucketsPerMediator: 2
                        StoragePools {
                            Name: "name_USER_0_kind_hdd-1"
                            Kind: "hdd-1"
                        }
                        StoragePools {
                            Name: "name_USER_0_kind_hdd-2"
                            Kind: "hdd-2"
                        }
                        DatabaseQuotas {
                            data_size_hard_quota: 1
                        }
                )");
        env.TestWaitNotification(runtime, txId);

        TestCreatePQGroup(runtime, ++txId, "/MyRoot/USER_1", R"(
            Name: "Topic1"
            TotalGroupCount: 3
            PartitionPerTablet: 7
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 1
                    WriteSpeedInBytesPerSecond : 121
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )", {{TEvSchemeShard::EStatus::StatusResourceExhausted, "database size limit exceeded"}});
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(AlterTopicOverDiskSpaceQuotas) {
        TTestBasicRuntime runtime;

        TTestEnvOptions opts;
        opts.DisableStatsBatching(true);
        opts.EnablePersistentPartitionStats(true);
        opts.EnableTopicDiskSubDomainQuota(true);

        TTestEnv env(runtime, opts);

        ui64 txId = 100;

        // Subdomain with a 1-byte data size quota
        TestCreateSubDomain(runtime, ++txId,  "/MyRoot", R"(
                        Name: "USER_1"
                        PlanResolution: 50
                        Coordinators: 1
                        Mediators: 1
                        TimeCastBucketsPerMediator: 2
                        StoragePools {
                            Name: "name_USER_0_kind_hdd-1"
                            Kind: "hdd-1"
                        }
                        StoragePools {
                            Name: "name_USER_0_kind_hdd-2"
                            Kind: "hdd-2"
                        }
                        DatabaseQuotas {
                            data_size_hard_quota: 100
                        }
                )");
        env.TestWaitNotification(runtime, txId);

        TestCreatePQGroup(runtime, ++txId, "/MyRoot/USER_1", R"(
            Name: "Topic1"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 1
                    WriteSpeedInBytesPerSecond : 100
                }
                MeteringMode: METERING_MODE_REQUEST_UNITS
            }
        )");
        env.TestWaitNotification(runtime, txId);

        ui64 topicId = DescribePath(runtime, "/MyRoot/USER_1/Topic1").GetPathDescription().GetSelf().GetPathId();

        ui64 generation = 1;
        ui64 round = 1;

        // Now topic use 50 bytes of the storage
        SendTEvPeriodicTopicStats(runtime, topicId, generation, ++round, 50, 0);

        // Now we reserve 150 bytes but limit 100 bytes
        TestAlterPQGroup(runtime, ++txId, "/MyRoot/USER_1", R"(
            Name: "Topic1"
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 1
                    WriteSpeedInBytesPerSecond : 150
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )", {{TEvSchemeShard::EStatus::StatusResourceExhausted, "database size limit exceeded"}});
        env.TestWaitNotification(runtime, txId);

        // Now we reserve 100 bytes and limit 100 bytes
        TestAlterPQGroup(runtime, ++txId, "/MyRoot/USER_1", R"(
            Name: "Topic1"
            PQTabletConfig {
                PartitionConfig {
                    LifetimeSeconds: 1
                    WriteSpeedInBytesPerSecond : 100
                }
                MeteringMode: METERING_MODE_RESERVED_CAPACITY
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CreateSystemColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "SystemColumnForbidden"
            Columns { Name: "__ydb_SomeColumn"   Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["__ydb_SomeColumn", "value"]
        )", {NKikimrScheme::StatusSchemeError});

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "SystemColumnAllowed"
            Columns { Name: "__ydb_SomeColumn"   Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["__ydb_SomeColumn", "value"]
            SystemColumnNamesAllowed: true
        )");

        env.TestWaitNotification(runtime, txId);

        TestCopyTable(runtime, ++txId, "/MyRoot", "SystemColumnInCopyAllowed", "/MyRoot/SystemColumnAllowed");
    }

    Y_UNIT_TEST_FLAG(CopyTableAccessToPrivatePaths, EnableAccessToIndexImplTables) {
        // Test copy behavior for all path types: table, index, indexImplTable, changefeed, streamImpl
        // Only indexImplTable behavior changes based on EnableAccessToIndexImplTables flag.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAccessToIndexImplTables(EnableAccessToIndexImplTables));
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "DirA");
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
        )");
        env.TestWaitNotification(runtime, {101, 102});

        // Create a CDC stream (changefeed) on the table
        TestCreateCdcStream(runtime, ++txId, "/MyRoot/DirA", R"(
            TableName: "Table1"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Copying main table should always succeed (regardless of flag)
        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "copyTable", "/MyRoot/DirA/Table1");
        env.TestWaitNotification(runtime, txId);

        // Copying index path should always fail with StatusNameConflict (it's not a table)
        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "copyIndex", "/MyRoot/DirA/Table1/UserDefinedIndexByValue0", TEvSchemeShard::EStatus::StatusNameConflict);

        // Copying indexImplTable - behavior depends on flag
        if (EnableAccessToIndexImplTables) {
            TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "copyIndexImpl", "/MyRoot/DirA/Table1/UserDefinedIndexByValue0/indexImplTable");
            env.TestWaitNotification(runtime, txId);
        } else {
            TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "copyIndexImpl", "/MyRoot/DirA/Table1/UserDefinedIndexByValue0/indexImplTable", TEvSchemeShard::EStatus::StatusNameConflict);
        }

        // Copying changefeed path should always fail (it's not a table)
        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "copyChangefeed", "/MyRoot/DirA/Table1/Stream", TEvSchemeShard::EStatus::StatusNameConflict);

        // Copying streamImpl path should always fail (it's inside CDC stream path)
        TestCopyTable(runtime, ++txId, "/MyRoot/DirA", "copyStreamImpl", "/MyRoot/DirA/Table1/Stream/streamImpl", TEvSchemeShard::EStatus::StatusNameConflict);
    }

    Y_UNIT_TEST_FLAG(BackupBackupCollection, WithIncremental) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        auto defaultCollectionSettings = []() {
            return TString(R"(
                Name: "MyCollection1"
                ExplicitEntryList {
                    Entries {
                        Type: ETypeTable
                        Path: "/MyRoot/Table1"
                    }
                    Entries {
                        Type: ETypeTable
                        Path: "/MyRoot/DirA/Table2"
                    }
                    Entries {
                        Type: ETypeTable
                        Path: "/MyRoot/DirA/DirB/Table3"
                    }
                }
                Cluster {}
            )") + (WithIncremental ? TString("IncrementalBackupConfig {} \n") : TString());
        };

        AsyncMkDir(runtime, ++txId, "/MyRoot", "DirA");
        AsyncMkDir(runtime, ++txId, "/MyRoot/DirA", "DirB");
        AsyncCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table1"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");
        AsyncCreateIndexedTable(runtime, ++txId, "/MyRoot/DirA", R"(
            TableDescription {
              Name: "Table2"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValues"
              KeyColumnNames: ["value0", "value1"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0CoveringValue1"
              KeyColumnNames: ["value0"]
              DataColumnNames: ["value1"]
            }
        )");
        AsyncCreateTable(runtime, ++txId, "/MyRoot/DirA/DirB", R"(
              Name: "Table3"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              KeyColumnNames: ["key"]
        )");

        TestModificationResult(runtime, txId - 4, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId - 3, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId - 2, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId - 1, NKikimrScheme::StatusAccepted);
        TestModificationResult(runtime, txId - 0, NKikimrScheme::StatusAccepted);

        env.TestWaitNotification(runtime, {txId, txId - 1 , txId - 2, txId - 3, txId - 4});

        TestMkDir(runtime, ++txId, "/MyRoot", ".backups/collections");
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", defaultCollectionSettings());

        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot", R"(
              Name: ".backups/collections/MyCollection1"
        )");

        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/MyCollection1"), {
            NLs::PathExist,
            NLs::IsBackupCollection,
            NLs::ChildrenCount(1),
            NLs::Finished,
        });

        auto descr = DescribePath(runtime, "/MyRoot/.backups/collections/MyCollection1").GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(descr.GetChildren().size(), 1);

        auto backupDirName = descr.GetChildren(0).GetName().c_str();

        // When WithIncremental=true, __ydb_backup_meta directory is created for index backups
        // So we expect 3 children: Table1, DirA, and __ydb_backup_meta
        // When WithIncremental=false, we expect 2 children: Table1 and DirA
        TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s", backupDirName)), {
            NLs::PathExist,
            NLs::ChildrenCount(WithIncremental ? 3 : 2),
            NLs::Finished,
        });

        TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s/Table1", backupDirName)), {
            NLs::PathExist,
            NLs::IsTable,
            NLs::Finished,
        });

        TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s/DirA", backupDirName)), {
            NLs::PathExist,
            NLs::ChildrenCount(2),
            NLs::Finished,
        });

        TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s/DirA/Table2", backupDirName)), {
            NLs::PathExist,
            NLs::IsTable,
            NLs::Finished,
        });

        TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s/DirA/DirB", backupDirName)), {
            NLs::PathExist,
            NLs::ChildrenCount(1),
            NLs::Finished,
        });

        TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s/DirA/DirB/Table3", backupDirName)), {
            NLs::PathExist,
            NLs::IsTable,
            NLs::Finished,
        });

        // TODO: validate no index created
        // TODO: validate no stream created

        if (WithIncremental) {
            // Pass time to prevent stream names clashing
            runtime.AdvanceCurrentTime(TDuration::Seconds(1));

            TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot", R"(
                Name: ".backups/collections/MyCollection1"
            )");

            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/MyCollection1"), {
                NLs::PathExist,
                NLs::IsBackupCollection,
                NLs::ChildrenCount(2),
                NLs::Finished,
            });

            auto descr = DescribePath(runtime, "/MyRoot/.backups/collections/MyCollection1").GetPathDescription();
            UNIT_ASSERT_VALUES_EQUAL(descr.GetChildren().size(), 2);

            const char* incrBackupDirName = nullptr;
            for (auto& dir : descr.GetChildren()) {
                if (dir.GetName().EndsWith("_incremental")) {
                    incrBackupDirName = dir.GetName().c_str();
                }
            }

            // Incremental backup directory contains Table1, DirA, and __ydb_backup_meta
            TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s", incrBackupDirName)), {
                NLs::PathExist,
                NLs::ChildrenCount(3),
                NLs::Finished,
            });

            TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s/Table1", incrBackupDirName)), {
                NLs::PathExist,
                NLs::IsTable,
                NLs::Finished,
            });

            TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s/DirA", incrBackupDirName)), {
                NLs::PathExist,
                NLs::ChildrenCount(2),
                NLs::Finished,
            });

            TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s/DirA/Table2", incrBackupDirName)), {
                NLs::PathExist,
                NLs::IsTable,
                NLs::Finished,
            });

            TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s/DirA/DirB", incrBackupDirName)), {
                NLs::PathExist,
                NLs::ChildrenCount(1),
                NLs::Finished,
            });

            TestDescribeResult(DescribePath(runtime, Sprintf("/MyRoot/.backups/collections/MyCollection1/%s/DirA/DirB/Table3", incrBackupDirName)), {
                NLs::PathExist,
                NLs::IsTable,
                NLs::Finished,
            });
        }
    }

    Y_UNIT_TEST(NewOwnerOnDatabase) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableAlterDatabase(true);

        ui64 txId = 100;

        TString newOwner = "user1";

        TApplyIfUnit applyIfUnit;
        applyIfUnit.PathTypes = {NKikimrSchemeOp::EPathTypeSubDomain, NKikimrSchemeOp::EPathTypeExtSubDomain};
        TApplyIf applyIf = {applyIfUnit};

        auto checkOwner = [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
            const auto& self = record.GetPathDescription().GetSelf();
            UNIT_ASSERT_EQUAL(self.GetOwner(), newOwner);
        };

        {
            TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
                Name: "Subdomain"
            )");

            {
                TestModifyACL(runtime, ++txId, "/MyRoot", "Subdomain", TString(), newOwner, NKikimrScheme::StatusSuccess, applyIf);
                TestDescribeResult(DescribePath(runtime, "/MyRoot/Subdomain"), {checkOwner});
            }
        }

        {
            TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
                Name: "Extsubdomain"
            )");

            {
                TestModifyACL(runtime, ++txId, "/MyRoot", "Extsubdomain", TString(), newOwner, NKikimrScheme::StatusSuccess, applyIf);
                TestDescribeResult(DescribePath(runtime, "/MyRoot/Extsubdomain"), {checkOwner});
            }
        }

        { // last case didnt create external subdomain
            TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
                Name: "Extsubdomain2"
            )");

            TestAlterExtSubDomain(runtime, ++txId, "/MyRoot", R"(
                Name: "Extsubdomain2"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
                StoragePools {
                    Name: "/dc-1/users/tenant-1:hdd"
                    Kind: "hdd"
                }
            )");

            {
                TestModifyACL(runtime, ++txId, "/MyRoot", "Extsubdomain2", TString(), newOwner, NKikimrScheme::StatusSuccess, applyIf);
                TestDescribeResult(DescribePath(runtime, "/MyRoot/Extsubdomain2"), {checkOwner});
            }
        }

        {
            TestCreateTable(runtime, txId, "/MyRoot", R"(
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");

            {
                TestModifyACL(runtime, ++txId, "/MyRoot", "Table", TString(), newOwner, NKikimrScheme::StatusPreconditionFailed, applyIf);
                TestModifyACL(runtime, ++txId, "/MyRoot", "Table", TString(), newOwner, NKikimrScheme::StatusSuccess);
            }
        }
    }

    Y_UNIT_TEST(PreserveColumnOrder) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        static constexpr ui32 columns = 29;

        TStringBuilder schema;
        for (ui32 i = 1; i <= columns; ++i) {
            schema << "Columns { Name: \"" << Sprintf("col%0*" PRIu32, 2, i) << "\" Type: \"Utf8\" }" << Endl;
        }
        schema << "Name: \"Table\"" << Endl;
        schema << "KeyColumnNames: [\"col01\"]" << Endl;

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", schema);
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::PathExist, [&] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                const auto& table = record.GetPathDescription().GetTable();
                UNIT_ASSERT_VALUES_EQUAL(table.ColumnsSize(), columns);
                for (ui32 i = 1; i <= columns; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(i - 1).GetName(), Sprintf("col%0*" PRIu32, 2, i));
                }
            }
        });
    }

    Y_UNIT_TEST(DefaultStorageConfig) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(1));
        ui64 txId = 100;

        TestAlterSubDomain(runtime, ++txId,  "/", R"(
                            StoragePools {
                              Name: "pool-1"
                              Kind: "pool-kind-1"
                            }
                            Name: "MyRoot"
                            )");
        env.TestWaitNotification(runtime, txId);

        // pool-kind-1 used in generated default StorageConfig
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table1"
                            Columns { Name: "key"    Type: "Uint32" }
                            Columns { Name: "Value"  Type: "Utf8" FamilyName: "in_memory"}
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 1
                                Name: "in_memory"
                                ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1", true), {
                NLs::ColumnFamiliesCount(2),
                NLs::ColumnFamiliesHas(0, ""),
                NLs::ColumnFamiliesHas(1, "in_memory"),
                [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const NKikimrSchemeOp::TTableDescription& tableDescription = record.GetPathDescription().GetTable();
                    const auto& partConfig = tableDescription.GetPartitionConfig();
                    UNIT_ASSERT_VALUES_EQUAL(partConfig.ColumnFamiliesSize(), 2);

                    const auto& mainFamily = partConfig.GetColumnFamilies(0);
                    UNIT_ASSERT_VALUES_EQUAL(mainFamily.GetId(), 0);
                    UNIT_ASSERT_STRINGS_EQUAL(mainFamily.GetName(), "");

                    UNIT_ASSERT(!mainFamily.HasStorage());

                    UNIT_ASSERT(mainFamily.HasStorageConfig());
                    UNIT_ASSERT_STRINGS_EQUAL(mainFamily.GetStorageConfig().GetSysLog().GetPreferredPoolKind(), "pool-kind-1");
                    UNIT_ASSERT_STRINGS_EQUAL(mainFamily.GetStorageConfig().GetLog().GetPreferredPoolKind(), "pool-kind-1");
                    UNIT_ASSERT_STRINGS_EQUAL(mainFamily.GetStorageConfig().GetData().GetPreferredPoolKind(), "pool-kind-1");
                }
        });

        // Table creation with legacy Storage parameter should not generate default pool
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "TableLegacyStorage"
                            Columns { Name: "key"    Type: "Uint32" }
                            Columns { Name: "Value"  Type: "Utf8"}
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                              ColumnFamilies {
                                Storage: ColumnStorage1
                              }
                            })");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableLegacyStorage", true), {
                NLs::ColumnFamiliesCount(1),
                NLs::ColumnFamiliesHas(0, ""),
                [=] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
                    const NKikimrSchemeOp::TTableDescription& tableDescription = record.GetPathDescription().GetTable();
                    const auto& partConfig = tableDescription.GetPartitionConfig();
                    UNIT_ASSERT_VALUES_EQUAL(partConfig.ColumnFamiliesSize(), 1);

                    const auto& mainFamily = partConfig.GetColumnFamilies(0);
                    UNIT_ASSERT_VALUES_EQUAL(mainFamily.GetId(), 0);
                    UNIT_ASSERT_STRINGS_EQUAL(mainFamily.GetName(), "");

                    UNIT_ASSERT_EQUAL(mainFamily.GetStorage(), NKikimrSchemeOp::EColumnStorage::ColumnStorage1);

                    UNIT_ASSERT(!mainFamily.HasStorageConfig());
                }
        });

        TestAlterSubDomain(runtime, ++txId,  "/", R"(
                            StoragePools {
                              Name: "pool-1"
                              Kind: "pool-kind-1"
                            }
                            StoragePools {
                              Name: "pool-2"
                              Kind: "pool-kind-2"
                            }
                            Name: "MyRoot"
                            )");
        env.TestWaitNotification(runtime, txId);

        // Can't infer the one default storage pool, so "Column families require StorageConfig specification"
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                            Name: "Table2"
                            Columns { Name: "key"    Type: "Uint32" }
                            Columns { Name: "Value"  Type: "Utf8" FamilyName: "in_memory"}
                            KeyColumnNames: ["key"]
                            PartitionConfig {
                              ColumnFamilies {
                                Id: 1
                                Name: "in_memory"
                                ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                              }
                            })", {TEvSchemeShard::EStatus::StatusInvalidParameter});
    }

    Y_UNIT_TEST(DefaultStorageConfigTableWithChannelProfileIdBuildIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(1));
        ui64 txId = 100;

        // Create a legacy table when there are no storage pools yet
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key"   Type: "Uint32" }
                Columns { Name: "value" Type: "Uint32" }
                KeyColumnNames: ["key"]
                PartitionConfig {
                    ChannelProfileId: 0
                }
            )");
        env.TestWaitNotification(runtime, txId);

        // Add a single storage pool so new tables could have it inferred
        TestAlterSubDomain(runtime, ++txId,  "/", R"(
                Name: "MyRoot"
                StoragePools {
                    Name: "pool-1"
                    Kind: "pool-kind-1"
                }
            )");
        env.TestWaitNotification(runtime, txId);

        // Build index over a legacy table
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table1", "Index", {"value"});
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CannotAddChannelProfileIdToStorageConfigTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(1));
        ui64 txId = 100;

        // Add a single storage pool
        TestAlterSubDomain(runtime, ++txId,  "/", R"(
                Name: "MyRoot"
                StoragePools {
                    Name: "pool-1"
                    Kind: "pool-kind-1"
                }
            )");
        env.TestWaitNotification(runtime, txId);

        // Create a storage config table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key"   Type: "Uint32" }
                Columns { Name: "value" Type: "Uint32" }
                KeyColumnNames: ["key"]
                PartitionConfig {
                    ColumnFamilies {
                        Id: 0
                        StorageConfig {
                            SysLog {
                                PreferredPoolKind: "pool-kind-1"
                            }
                            Log {
                                PreferredPoolKind: "pool-kind-1"
                            }
                            Data {
                                PreferredPoolKind: "pool-kind-1"
                            }
                        }
                    }
                }
            )");
        env.TestWaitNotification(runtime, txId);

        // Specifying ChannelProfileId should be an error
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                PartitionConfig {
                    ChannelProfileId: 0
                }
            )", {TEvSchemeShard::EStatus::StatusInvalidParameter});
    }

    Y_UNIT_TEST(AlterMixedStorageConfigAndChannelProfileIdTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(1));
        ui64 txId = 100;

        // Add a single storage pool
        TestAlterSubDomain(runtime, ++txId,  "/", R"(
                Name: "MyRoot"
                StoragePools {
                    Name: "pool-1"
                    Kind: "pool-kind-1"
                }
            )");
        env.TestWaitNotification(runtime, txId);

        // Create a table that has both default family with both StorageConfig
        // and ChannelProfileId specified. Historically there is no validation
        // for such mixed tables (StorageConfig wins out).
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key"   Type: "Uint32" }
                Columns { Name: "value" Type: "Uint32" }
                KeyColumnNames: ["key"]
                PartitionConfig {
                    ChannelProfileId: 0
                    ColumnFamilies {
                        Id: 0
                        StorageConfig {
                            SysLog {
                                PreferredPoolKind: "pool-kind-1"
                            }
                            Log {
                                PreferredPoolKind: "pool-kind-1"
                            }
                            Data {
                                PreferredPoolKind: "pool-kind-1"
                            }
                        }
                    }
                }
            )");
        env.TestWaitNotification(runtime, txId);

        // It should be possible to alter tables while specifying the same
        // exact mixed settings partition config.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "value2" Type: "Uint32" }
                PartitionConfig {
                    ChannelProfileId: 0
                    ColumnFamilies {
                        Id: 0
                        StorageConfig {
                            SysLog {
                                PreferredPoolKind: "pool-kind-1"
                            }
                            Log {
                                PreferredPoolKind: "pool-kind-1"
                            }
                            Data {
                                PreferredPoolKind: "pool-kind-1"
                            }
                        }
                    }
                }
            )");
        env.TestWaitNotification(runtime, txId);

        // Changing ChannelProfileId should not be allowed
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "value2" Type: "Uint32" }
                PartitionConfig {
                    ChannelProfileId: 1
                }
            )", {TEvSchemeShard::EStatus::StatusInvalidParameter});
    }

    Y_UNIT_TEST(AlterFamilyWithMultipleStoragePools) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().NStoragePools(1));
        ui64 txId = 100;

        // StorageConfig won't be inferred with multiple StoragePools
        TestAlterSubDomain(runtime, ++txId,  "/", R"(
                Name: "MyRoot"
                StoragePools {
                    Name: "pool-1"
                    Kind: "pool-kind-1"
                }
                StoragePools {
                    Name: "pool-2"
                    Kind: "pool-kind-2"
                }
            )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key"   Type: "Uint32" }
                Columns { Name: "value" Type: "Uint32" }
                KeyColumnNames: ["key"]
                PartitionConfig {
                    ColumnFamilies {
                        Id: 0
                        ColumnCodec: ColumnCodecLZ4
                        ColumnCacheMode: ColumnCacheModeTryKeepInMemory
                    }
                }
            )");
        env.TestWaitNotification(runtime, txId);

        // Should fail because there is no StorageConfig
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "value"  FamilyName: "new_family" }
            )", {TEvSchemeShard::EStatus::StatusInvalidParameter});
    }

    Y_UNIT_TEST_TWIN(ClientModificationsUserToken, enableClientModifications) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableClientModifications(enableClientModifications);
        runtime.GetAppData().AdministrationAllowedSIDs = {"admin@builtin", "admins@builtin"};

        const NACLib::TUserToken admin("admin@builtin", {});
        const TVector<TString> tokens = {
            admin.SerializeAsString(),
            NACLib::TUserToken("member@builtin", {"admins@builtin"}).SerializeAsString(),
            NACLib::TUserToken("user@builtin", {}).SerializeAsString(),
            TString(),
        };

        ui64 txId = 100;
        for (size_t i = 0; i < tokens.size(); ++i) {
            const bool allowed = enableClientModifications || i < 2 || tokens[i].empty();
            const TString name = TStringBuilder() << "dir" << i;

            auto* request = MkDirRequest(++txId, "/MyRoot", name);
            request->Record.SetUserToken(tokens[i]);

            // Neither the requested owner nor the audit SID grants administrator privileges.
            request->Record.SetOwner("admin@builtin");
            request->Record.SetUserSID("admin@builtin");
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
            TestModificationResults(runtime, txId, allowed
                ? TVector<TExpectedResult>{{NKikimrScheme::StatusAccepted}}
                : TVector<TExpectedResult>{{NKikimrScheme::StatusPreconditionFailed,
                    "Client schema modifications are disabled for non-administrators"}});

            if (!allowed) {
                TestLs(runtime, "/MyRoot/" + name, false, NLs::PathNotExist);

                // A rejected proposal must not leave an in-flight operation behind.
                request = MkDirRequest(txId, "/MyRoot", name);
                request->Record.SetUserToken(admin.SerializeAsString());
                AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
                TestModificationResult(runtime, txId);
            }

            env.TestWaitNotification(runtime, txId);
            TestLs(runtime, "/MyRoot/" + name, false, NLs::PathExist);
        }
    }
}
