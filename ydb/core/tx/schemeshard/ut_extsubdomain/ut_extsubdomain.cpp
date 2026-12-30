#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/testlib/actors/wait_events.h>  // for TWaitForFirstEvent
#include <ydb/core/testlib/actors/block_events.h>  // for TBlockEvents

#include <ydb/public/lib/value/value.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;


Y_UNIT_TEST_SUITE(TSchemeShardExtSubDomainTest) {
    Y_UNIT_TEST(Fake) {
    }

    Y_UNIT_TEST(Create) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 3
                Mediators: 3
                TimeCastBucketsPerMediator: 2
            )",
            {{NKikimrScheme::StatusInvalidParameter, "only declaration at creation is allowed"}}
        );

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                StoragePools {
                    Name: "/dc-1/users/tenant-1:hdd"
                    Kind: "hdd"
                }
                StoragePools {
                  Name: "/dc-1/users/tenant-1:hdd-1"
                  Kind: "hdd-1"
                }
            )",
            {{NKikimrScheme::StatusInvalidParameter, "only declaration at creation is allowed"}}
        );

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist});
        TestDescribeResult(DescribePath(runtime, "MyRoot/USER_0"),
                           {NLs::PathExist});
    }

    Y_UNIT_TEST(CreateAndWait) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        AsyncMkDir(runtime, ++txId, "MyRoot", "dir");
        expectedDomainPaths += 1;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot/dir",
            R"(Name: "USER_0")"
        );

        expectedDomainPaths += 1;

        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/dir/USER_0"),
                           {NLs::PathExist,
                            NLs::PathVersionEqual(3),
                            NLs::PathsInsideDomain(0),
                            NLs::ShardsInsideDomain(0)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/dir"),
                           {NLs::PathExist,
                            NLs::PathVersionEqual(5),
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(0)});
    }

    Y_UNIT_TEST(CreateItemsInsideExtSubdomainAtGSSwithoutTSS) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        TestMkDir(runtime, ++txId, "/MyRoot/USER_0", "dir_0",
                  {{NKikimrScheme::StatusRedirectDomain}});

        TestCreateTable(runtime, ++txId, "/MyRoot/USER_0/dir_0",
            R"(
                Name: "table_1"
                Columns { Name: "RowId"      Type: "Uint64"}
                Columns { Name: "Value"      Type: "Utf8"}
                KeyColumnNames: ["RowId"]
            )",
            {{NKikimrScheme::StatusRedirectDomain}}
        );

        TestCreateTable(runtime, ++txId, "/MyRoot/USER_0",
            R"(
                Name: "table_0"
                Columns { Name: "RowId"      Type: "Uint64"}
                Columns { Name: "Value"      Type: "Utf8"}
                KeyColumnNames: ["RowId"]
            )",
            {{NKikimrScheme::StatusRedirectDomain}}
        );

        env.TestWaitNotification(runtime, {txId, txId - 1, txId - 2, txId -3});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::IsExternalSubDomain("USER_0"),
                            NLs::PathVersionEqual(3),
                            NLs::PathsInsideDomain(0),
                            NLs::ShardsInsideDomain(0)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/table_0"),
                           {NLs::InExternalSubdomain});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/dir_0"),
                           {NLs::InExternalSubdomain});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/dir_0/table_1"),
                           {NLs::InExternalSubdomain});
    }

    Y_UNIT_TEST_FLAGS(CreateAndAlterWithoutEnablingTx, AlterDatabaseCreateHiveFirst, ExternalHive) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime,
            TTestEnvOptions()
                .EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst)
        );
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "dir");

        TLocalPathId subdomainPathId = GetNextLocalPathId(runtime, txId);
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot/dir",
            R"(Name: "USER_0")"
        );
        TestDescribeResult(DescribePath(runtime, "/MyRoot/dir/USER_0"),
                           {NLs::PathExist,
                            NLs::DomainKey(subdomainPathId, TTestTxConfig::SchemeShard),
                            NLs::DomainCoordinators({}),
                            NLs::DomainMediators({}),
                            NLs::DomainSchemeshard(0)});
        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot/dir",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            ),
            {{NKikimrScheme::StatusInvalidParameter, "ExtSubDomain without coordinators/mediators"}}
        );
    }

    Y_UNIT_TEST_FLAGS(CreateAndAlter, AlterDatabaseCreateHiveFirst, ExternalHive) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;


        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    PlanResolution: 50
                    Coordinators: 3
                    Mediators: 3
                    TimeCastBucketsPerMediator: 2

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            ),
            {{NKikimrScheme::StatusInvalidParameter, "ExtSubDomain without ExternalSchemeShard"}}
        );

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    StoragePools {
                        Name: "pool-1"
                        Kind: "pool-kind-1"
                    }
                    StoragePools {
                        Name: "pool-2"
                        Kind: "pool-kind-2"
                    }
                    StoragePools {
                        Name: "/dc-1/users/tenant-1:hdd"
                        Kind: "hdd"
                    }
                    StoragePools {
                        Name: "/dc-1/users/tenant-1:hdd-1"
                        Kind: "hdd-1"
                    }
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    ExternalSchemeShard: true
                    Name: "USER_0"

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );

        env.TestWaitNotification(runtime, {txId, txId - 1, txId - 2});

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard)});

        UNIT_ASSERT(tenantSchemeShard != 0
                    && tenantSchemeShard != (ui64)-1
                    && tenantSchemeShard != TTestTxConfig::SchemeShard);

        ui64 tenantSchemeShard2 = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/table"),
                           {NLs::InExternalSubdomain,
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard2)});

        UNIT_ASSERT(tenantSchemeShard == tenantSchemeShard2);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0/dir"),
                           {NLs::PathNotExist});

        TestMkDir(runtime, tenantSchemeShard, ++txId,  "/MyRoot/USER_0", "dir");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/USER_0/dir"),
                           {NLs::PathRedirected});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0/dir"),
                           {NLs::PathExist,
                            NLs::Finished});

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0/dir",
            R"(
                Name: "table_1"
                Columns { Name: "RowId"      Type: "Uint64"}
                Columns { Name: "Value"      Type: "Utf8"}
                KeyColumnNames: ["RowId"]
            )"
        );

        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/dir/table_1"),
                           {NLs::PathRedirected});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0/dir/table_1"),
                           {NLs::PathExist,
                            NLs::Finished});
    }

    Y_UNIT_TEST_FLAGS(CreateAndSameAlterTwice, AlterDatabaseCreateHiveFirst, ExternalHive) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;


        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        const TString alterText = Sprintf(R"(
            Name: "USER_0"
            ExternalSchemeShard: true
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            StoragePools {
                Name: "pool-1"
                Kind: "hdd"
            }

            ExternalHive: %s
            )",
            ToString(ExternalHive).c_str()
        );

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot", alterText);
        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot", alterText);
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0"),
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
        });

        UNIT_ASSERT(tenantSchemeShard != 0
            && tenantSchemeShard != (ui64)-1
            && tenantSchemeShard != TTestTxConfig::SchemeShard
        );

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0"),
            NLs::StoragePoolsEqual({"pool-1"}),
        });

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::StoragePoolsEqual({"pool-1"})
        });
    }

    Y_UNIT_TEST_FLAGS(CreateAndAlterAlterAddStoragePool, AlterDatabaseCreateHiveFirst, ExternalHive) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;


        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );

        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }
                    StoragePools {
                        Name: "pool-2"
                        Kind: "hdd-1"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );
        env.TestWaitNotification(runtime, txId);


        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard)});

        UNIT_ASSERT(tenantSchemeShard != 0
                    && tenantSchemeShard != (ui64)-1
                    && tenantSchemeShard != TTestTxConfig::SchemeShard);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::StoragePoolsEqual({"pool-1", "pool-2"})});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::StoragePoolsEqual({"pool-1", "pool-2"})});

        TestUserAttrs(runtime, ++txId,  "/MyRoot", "USER_0", AlterUserAttrs({{"user__attr_1", "value"}}));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::UserAttrsEqual({{"user__attr_1", "value"}})});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::UserAttrsEqual({{"user__attr_1", "value"}})});
    }

    Y_UNIT_TEST_FLAGS(CreateAndAlterAlterSameStoragePools, AlterDatabaseCreateHiveFirst, ExternalHive) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;


        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );

        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }
                    DatabaseQuotas {
                        data_size_hard_quota: 1288490188800
                        data_size_soft_quota: 1224065679360
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );
        env.TestWaitNotification(runtime, txId);


        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0"),
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard)
        });

        UNIT_ASSERT(tenantSchemeShard != 0
            && tenantSchemeShard != (ui64)-1
            && tenantSchemeShard != TTestTxConfig::SchemeShard
        );

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0"),
            NLs::StoragePoolsEqual({"pool-1"})
        });

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::StoragePoolsEqual({"pool-1"})
        });
    }

    Y_UNIT_TEST_FLAGS(AlterWithPlainAlterSubdomain, AlterDatabaseCreateHiveFirst, ExternalHive) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        // Create extsubdomain

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );
        env.TestWaitNotification(runtime, {txId, txId - 1});

        // Altering extsubdomain but with plain altersubdomain should succeed
        // (post tenant migration compatibility)

        //NOTE: SubDomain and not ExtSubdomain
        TestAlterSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST_FLAGS(AlterTwiceAndWithPlainAlterSubdomain, AlterDatabaseCreateHiveFirst, ExternalHive) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );
        env.TestWaitNotification(runtime, {txId, txId - 1});

        AsyncAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );
        // TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
        const auto firstAlterTxId = txId;

        //NOTE: SubDomain vs ExtSubDomain
        TestAlterSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            ),
            {{NKikimrScheme::StatusMultipleModifications}}
        );

        env.TestWaitNotification(runtime, firstAlterTxId);
    }

    Y_UNIT_TEST_FLAG(CreateWithOnlyDotsNotAllowed, SystemNamesProtection) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSystemNamesProtection(SystemNamesProtection));
        ui64 txId = 100;

        TVector<TExpectedResult> expectedSuccess = {{NKikimrScheme::StatusAccepted}};
        TVector<TExpectedResult> expectedDotPrefixError = {{NKikimrScheme::StatusSchemeError, "prefix is reserved by the system: '.'"}};
        TVector<TExpectedResult> expectedAllDotsError = {{NKikimrScheme::StatusSchemeError, "is not allowed path part contains only dots"}};
        auto expectedA = (SystemNamesProtection ? expectedDotPrefixError : expectedAllDotsError);
        auto expectedB = (SystemNamesProtection ? expectedDotPrefixError : expectedSuccess);

        TestMkDir(runtime, ++txId, "/MyRoot", ".", expectedA);
        TestMkDir(runtime, ++txId, "/MyRoot", "..", expectedA);
        TestMkDir(runtime, ++txId, "/MyRoot", "...", expectedA);
        TestMkDir(runtime, ++txId, "/MyRoot", "................", expectedA);
        TestMkDir(runtime, ++txId, "/MyRoot", ".SubDirA", expectedB);
        TestMkDir(runtime, ++txId, "/MyRoot", "SubDirB.", expectedSuccess);
        TestMkDir(runtime, ++txId, "/MyRoot", "a.............", expectedSuccess);
        TestMkDir(runtime, ++txId, "/MyRoot", ".......a......", expectedB);
        TestMkDir(runtime, ++txId, "/MyRoot", ".............a", expectedB);

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(Name: ".")", expectedA);
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(Name: "..")", expectedA);
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(Name: "...")", expectedA);
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(Name: "................")", expectedA);
    }

    Y_UNIT_TEST_FLAG(CreateWithExtraPathSymbolsAllowed, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime,
            TTestEnvOptions()
                .EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst)
        );
        ui64 txId = 100;

        TSchemeLimits lowLimits;
        lowLimits.MaxPathElementLength = 10;
        lowLimits.ExtraPathSymbolsAllowed = ".-";
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER+0")",
            {{NKikimrScheme::StatusSchemeError}}
        );
        env.TestWaitNotification(runtime, txId);

        lowLimits.ExtraPathSymbolsAllowed = ".-+";
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER+0")"
        );

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER+0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                    Name: "pool-1"
                    Kind: "hdd"
                }
            )"
        );

        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER+0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                  Name: "pool-1"
                  Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER+0"
                ExternalSchemeShard: false
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                    Name: "pool-1"
                    Kind: "hdd"
                }
            )",
            {{NKikimrScheme::StatusInvalidParameter, "ExternalSchemeShard could only be added, not removed"}}
        );
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER+0"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                    Name: "pool-1"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER+0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER+0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard)});

        TestMkDir(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER+0", "Dir__!",  {{NKikimrScheme::StatusSchemeError}});
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        lowLimits.ExtraPathSymbolsAllowed = ".-+!";
        SetSchemeshardSchemaLimits(runtime, lowLimits, tenantSchemeShard);

        TestMkDir(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER+0", "Dir__!");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER+0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER+0")});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER+0"),
                           {NLs::PathExist,
                            NLs::ChildrenCount(2)});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER+0/Dir__!"),
                           {NLs::PathExist,
                            NLs::Finished});
    }

    Y_UNIT_TEST_FLAG(CreateAndAlterWithExternalHive, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        // create ext-subdomain point
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );
        env.TestWaitNotification(runtime, txId);

        ui64 rootHiveId = 0;
        {
            // no shards inside root domain
            TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
                NLs::ShardsInsideDomain(0),
                NLs::ExtractDomainHive(&rootHiveId)
            });

            // no tablets in root hive
            UNIT_ASSERT_EQUAL(env.GetHiveState()->Tablets.size(), 0);
        }

        // construct ext-subdomain at its point, with domain hive
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            // (minimally correct ExtSubDomain settings + ExternalHive)
            R"(
                Name: "USER_0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                  Name: "pool-1"
                  Kind: "hdd"
                }

                ExternalHive: true
            )"
        );
        env.TestWaitNotification(runtime, txId);

        struct ExpectedValues {
            ui64 SubdomainVersion;
            ui64 TabletsInsideRootHive;
            ui64 TabletsInsideExtSubdomainHive;
        };

        ExpectedValues expectedFlagSet;
        expectedFlagSet.SubdomainVersion = 3;
        expectedFlagSet.TabletsInsideRootHive = 1;
        expectedFlagSet.TabletsInsideExtSubdomainHive = 3;

        ExpectedValues expectedFlagUnset;
        expectedFlagUnset.SubdomainVersion = 2;
        expectedFlagUnset.TabletsInsideRootHive = 4;
        expectedFlagUnset.TabletsInsideExtSubdomainHive = 0;

        const auto& expected = AlterDatabaseCreateHiveFirst ? expectedFlagSet : expectedFlagUnset;

        ui64 subhiveId = 0;

        // check that all requested domain innards are created:
        // 1 coordinator, 1 mediator, 1 schemeshard and 1 hive
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0"),
            NLs::ShardsInsideDomain(4),
            NLs::ExtractDomainHive(&subhiveId),
            NLs::DomainSettings(50, 2),
            NLs::SubDomainVersion(expected.SubdomainVersion)
        });

        // ...and there are no new shards inside root domain
        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
            NLs::ShardsInsideDomain(0)
        });

        // ...but extsubdomain hive is created
        UNIT_ASSERT(subhiveId != 0
            && subhiveId != (ui64)-1
            && subhiveId != TTestTxConfig::Hive
        );
        UNIT_ASSERT(subhiveId != rootHiveId);

        // ...and global hive holds new subdomain hive but nothing else
        UNIT_ASSERT_VALUES_EQUAL_C(expected.TabletsInsideRootHive, env.GetHiveState()->Tablets.size(), "-- unexpected tablet count in global hive");
        UNIT_ASSERT_VALUES_EQUAL(ETabletType::Hive, env.GetHiveState()->Tablets.begin()->second.Type);

        // ...and extsubdomain hive holds all other tablets (1 coordinator, 1 mediator, 1 schemeshard -- 3 total)
        {
            TActorId senderA = runtime.AllocateEdgeActor();
            runtime.SendToPipe(subhiveId, senderA, new TEvHive::TEvRequestHiveInfo());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);

            UNIT_ASSERT_VALUES_EQUAL_C(expected.TabletsInsideExtSubdomainHive, response->Record.GetTablets().size(), "-- unexpected tablet count in extsubdomain hive");

            if (AlterDatabaseCreateHiveFirst) {
                std::array<ETabletType::EType, 3> expectedTypes = {
                    ETabletType::SchemeShard,
                    ETabletType::Coordinator,
                    ETabletType::Mediator
                };

                for (const auto& tablet : response->Record.GetTablets()) {
                    Cdbg << "extsubdomain hive tablet, type " << tablet.GetTabletType() << Endl;
                    auto found = std::find(expectedTypes.begin(), expectedTypes.end(), tablet.GetTabletType());
                    UNIT_ASSERT_C(found != expectedTypes.end(), "-- extsubdomain hive holds tablet of unexpected type " << tablet.GetTabletType());
                }
            }
        }
    }

    Y_UNIT_TEST_FLAG(AlterCantChangeExternalSchemeShard, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(Name: "USER_0")");
        env.TestWaitNotification(runtime, txId);

        // Minimally correct ExtSubDomain settings
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                  Name: "pool-1"
                  Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSchemeShard: false
            )",
            {{NKikimrScheme::StatusInvalidParameter, "ExternalSchemeShard could only be added, not removed"}}
        );
    }

    Y_UNIT_TEST_FLAG(AlterCantChangeExternalHive, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(Name: "USER_0")");
        env.TestWaitNotification(runtime, txId);

        // Minimally correct ExtSubDomain settings
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                  Name: "pool-1"
                  Kind: "hdd"
                }

                ExternalHive: true
            )"
        );
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalHive: false
            )",
            {{NKikimrScheme::StatusInvalidParameter, "ExternalHive could only be added, not removed"}}
        );
    }

    Y_UNIT_TEST_FLAG(AlterCantChangeExternalSysViewProcessor, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(Name: "USER_0")");
        env.TestWaitNotification(runtime, txId);

        // Minimally correct ExtSubDomain settings
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                  Name: "pool-1"
                  Kind: "hdd"
                }

                ExternalSysViewProcessor: true
            )"
        );
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSysViewProcessor: false
            )",
            {{NKikimrScheme::StatusInvalidParameter, "ExternalSysViewProcessor could only be added, not removed"}}
        );
    }

    Y_UNIT_TEST_FLAG(AlterCantChangeExternalStatisticsAggregator, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(Name: "USER_0")");
        env.TestWaitNotification(runtime, txId);

        // Minimally correct ExtSubDomain settings
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                  Name: "pool-1"
                  Kind: "hdd"
                }

                ExternalStatisticsAggregator: true
            )"
        );
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalStatisticsAggregator: false
            )",
            {{NKikimrScheme::StatusInvalidParameter, "ExternalStatisticsAggregator could only be added, not removed"}}
        );
    }

    Y_UNIT_TEST_FLAG(AlterCantChangeExternalWasmCompileController, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(Name: "USER_0")");
        env.TestWaitNotification(runtime, txId);

        // Minimally correct ExtSubDomain settings
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                  Name: "pool-1"
                  Kind: "hdd"
                }

                ExternalWasmCompileController: true
            )"
        );
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalWasmCompileController: false
            )",
            {{NKikimrScheme::StatusInvalidParameter, "WasmCompileController could only be added, not removed"}}
        );
    }

    Y_UNIT_TEST_FLAG(AlterCantChangeSetParams, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        // create and setup extsubdomain (by altering it the first time)
        // then try to change parameters with a second alter

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(Name: "USER_0")");
        env.TestWaitNotification(runtime, txId);

        // Minimally correct ExtSubDomain settings
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                  Name: "pool-1"
                  Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, txId);

        // Alter treats input TSubDomainSettings structure as a diff to existing state
        // (but most parameters couldn't be changed once set to non default values)

        std::vector<std::tuple<TString, TString, TString, TString>> params = {
            // {param-name, default-value, current-value, next-value}
            {"PlanResolution", "0", "50", "15"},
            {"TimeCastBucketsPerMediator", "0", "2", "3"},
            // {"Coordinators", 1, 2},
            // {"Mediators", 1, 2},
        };

        constexpr char TextTemplateSubDomainSettingsSetSingleParameter[] = R"(
            Name: "USER_0"
            %s: %s
        )";

        auto MakeSubdomainSettings = [=](const TString& name, const TString& value) {
            return Sprintf(TextTemplateSubDomainSettingsSetSingleParameter, name.c_str(), value.c_str());
        };

        for (const auto& i : params) {
            const auto& [name, defaultVal, current, next] = i;

            Cdbg << "==== parameter " << name << Endl;

            {
                // accept current value -- noop
                Cdbg << "==== parameter " << name << ": set current value " << Endl;
                TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                    MakeSubdomainSettings(name, current)
                );
                // reject default value -- can't unset
                Cdbg << "==== parameter " << name << ": set default value" << Endl;
                TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                    MakeSubdomainSettings(name, defaultVal),
                    {{NKikimrScheme::StatusInvalidParameter, "could be set only once"}}
                );
                // reject next value -- can't change
                Cdbg << "==== parameter " << name << ": set next value " << Endl;
                TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                    MakeSubdomainSettings(name, next),
                    {{NKikimrScheme::StatusInvalidParameter, "could be set only once"}}
                );
            }
        }
    }

    Y_UNIT_TEST_FLAG(AlterRequiresParamCombinations, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
            )"
        );
        env.TestWaitNotification(runtime, txId);

        // PlanResolution
        {
            TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 0
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                )",
                {{NKikimrScheme::StatusInvalidParameter, "can not create ExtSubDomain with PlanResolution not set"}}
            );
        }
        // Coordinators and Mediators
        {
            TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                )",
                {{NKikimrScheme::StatusInvalidParameter, "can not create ExtSubDomain with zero Coordinators"}}
            );

            TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 0
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                )",
                {{NKikimrScheme::StatusInvalidParameter, "can not create ExtSubDomain with zero Coordinators"}}
            );

            TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 0
                    TimeCastBucketsPerMediator: 2
                )",
                {{NKikimrScheme::StatusInvalidParameter, "can not create ExtSubDomain with zero Mediators"}}
            );

            TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    TimeCastBucketsPerMediator: 2
                )",
                {{NKikimrScheme::StatusInvalidParameter, "can not create ExtSubDomain with zero Mediators"}}
            );
        }

        // TimeCastBucketsPerMediator with coordinators
        {
            TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "USER_0"
                    ExternalSchemeShard: false
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                )",
                {{NKikimrScheme::StatusInvalidParameter, "can not create ExtSubDomain with TimeCastBucketsPerMediator not set"}}
            );

            TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "USER_0"
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                )",
                {{NKikimrScheme::StatusInvalidParameter, "can not create ExtSubDomain with TimeCastBucketsPerMediator not set"}}
            );
        }
    }

    Y_UNIT_TEST_FLAG(AlterNameConflicts, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        // alter non existing domain

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_1"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
            )",
            {NKikimrScheme::StatusPathDoesNotExist}
        );
    }

    Y_UNIT_TEST_FLAG(CreateNameConflicts, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        // can't create extsubdomain at existing directory
        {
            TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
            env.TestWaitNotification(runtime, txId);
            TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "Dir"
                )",
                {NKikimrScheme::StatusNameConflict}
            );
        }

        // can't create extsubdomain at existing table
        {
            TestCreateTable(runtime, ++txId, "/MyRoot",
                R"(
                    Name: "table"
                    Columns { Name: "RowId"      Type: "Uint64"}
                    Columns { Name: "Value"      Type: "Utf8"}
                    KeyColumnNames: ["RowId"]
                )"
            );
            env.TestWaitNotification(runtime, txId);
            TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "table"
                )",
                {NKikimrScheme::StatusNameConflict}
            );
        }

        // can't create extsubdomain at existing subdomain
        // and can't alter subdomain as extsubdomain
        {
            TestCreateSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "subdomain"
                )"
            );
            env.TestWaitNotification(runtime, txId);
            TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "subdomain"
                )",
                {NKikimrScheme::StatusNameConflict}
            );

            TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "subdomain"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                )",
                {NKikimrScheme::StatusNameConflict}
            );
        }

        // can't create extsubdomain at existing extsubdomain
        {
            TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "extSubdomain"
                )"
            );
            env.TestWaitNotification(runtime, txId);
            TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
                R"(
                    Name: "extSubdomain"
                )",
                {NKikimrScheme::StatusAlreadyExists}
            );
        }
    }

    Y_UNIT_TEST_FLAG(NothingInsideGSS, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );
        env.TestWaitNotification(runtime, txId);

        auto testCreations = [&] () {
                //dir
                TestMkDir(runtime, ++txId, "/MyRoot/USER_0", "DirA", {{NKikimrScheme::StatusRedirectDomain}});

                //table
                TestCreateTable(runtime, ++txId, "/MyRoot/USER_0", R"(
                Name: "Table"
                Columns { Name: "key"   Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )", {{NKikimrScheme::StatusRedirectDomain}});

                //bsv
                TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot/USER_0", R"(
                Name: "BSVolume"
                VolumeConfig: {
                    NumChannels: 1
                    ChannelProfileId: 2
                    BlockSize: 4096
                    Partitions { BlockCount: 16 }
                }
            )", {{NKikimrScheme::StatusRedirectDomain}});

                //extSub
                TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot/USER_0", R"(
                Name: "ExtSubDomain"
            )", {{NKikimrScheme::StatusRedirectDomain}});

                //sub
                TestCreateSubDomain(runtime, ++txId,  "/MyRoot/USER_0", R"(
                Name: "SubDomain"
            )", {{NKikimrScheme::StatusRedirectDomain}});

                //kesus
                TestCreateKesus(runtime, ++txId, "/MyRoot/USER_0", R"(
                Name: "Kesus"
            )", {{NKikimrScheme::StatusRedirectDomain}});

                //rtmr
                TestCreateRtmrVolume(runtime, ++txId,  "/MyRoot/USER_0", R"(
                Name: "rtmr1"
                PartitionsCount: 0
            )", {{NKikimrScheme::StatusRedirectDomain}});

                //solomon
                TestCreateSolomon(runtime, ++txId, "/MyRoot/USER_0", R"(
                Name: "Solomon"
                PartitionCount: 40
            )", {{NKikimrScheme::StatusRedirectDomain}});

                //pq
                TestCreatePQGroup(runtime, ++txId, "/MyRoot/USER_0", R"(
                Name: "PQGroup"
                TotalGroupCount: 2
                PartitionPerTablet: 1
                PQTabletConfig: {PartitionConfig { LifetimeSeconds : 10 } }
            )", {{NKikimrScheme::StatusRedirectDomain}});
        };

        testCreations();

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                    Name: "pool-1"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, txId);

        testCreations();
    }

    Y_UNIT_TEST_FLAGS(Drop, AlterDatabaseCreateHiveFirst, ExternalHive) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime,
            TTestEnvOptions()
                .EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst)
        );
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TLocalPathId subDomainPathId = GetNextLocalPathId(runtime, txId);

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        expectedDomainPaths += 1;

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );

        env.TestWaitNotification(runtime, {txId, txId - 1});
        UNIT_ASSERT(CheckLocalRowExists(runtime, TTestTxConfig::SchemeShard, "Paths", "Id", subDomainPathId));
        UNIT_ASSERT(CheckLocalRowExists(runtime, TTestTxConfig::SchemeShard, "SubDomains", "PathId", subDomainPathId));

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard)});

        UNIT_ASSERT(tenantSchemeShard != 0
                    && tenantSchemeShard != (ui64)-1
                    && tenantSchemeShard != TTestTxConfig::SchemeShard);

        auto initialSubDomainDesc = DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0");
        ui64 expectedSubDomainPaths = initialSubDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        TestMkDir(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", "dir");
        expectedSubDomainPaths += 1;

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0/dir",
            R"(
                Name: "table_1"
                Columns { Name: "RowId"      Type: "Uint64"}
                Columns { Name: "Value"      Type: "Utf8"}
                KeyColumnNames: ["RowId"]
                UniformPartitionsCount: 2
            )"
        );
        expectedSubDomainPaths += 1;

        env.TestWaitNotification(runtime, {txId, txId -1}, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, "/MyRoot" ),
                           {NLs::PathExist,
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(0)});

        const ui64 AdditionalHiveTablet = (ExternalHive ? 1 : 0);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/dir/table_1"),
                           {NLs::PathRedirected,
                            NLs::PathsInsideDomain(0),
                            NLs::ShardsInsideDomain(3 + AdditionalHiveTablet)});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0/dir/table_1"),
                           {NLs::PathExist,
                            NLs::Finished,
                            NLs::PathsInsideDomain(expectedSubDomainPaths),
                            NLs::ShardsInsideDomain(5 + AdditionalHiveTablet)});

        TestForceDropExtSubDomain(runtime, ++txId, "/MyRoot", "USER_0");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0/dir/table_1"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::PathExist,
                            NLs::PathsInsideDomain(expectedDomainPaths),
                            NLs::ShardsInsideDomain(0)});

        // env.TestWaitTabletDeletion(runtime, xrange(TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets + 5));
        UNIT_ASSERT(!CheckLocalRowExists(runtime, TTestTxConfig::SchemeShard, "SubDomains", "PathId", subDomainPathId));
        UNIT_ASSERT(!CheckLocalRowExists(runtime, TTestTxConfig::SchemeShard, "Paths", "Id", subDomainPathId));
    }

    Y_UNIT_TEST_FLAG(DropWithDeadTenantHive, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime,
            TTestEnvOptions()
                .EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst)
        );
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        // EnableAlterDatabaseCreateHiveFirst = false puts extsubdomain's system tablets into the root hive control.
        // EnableAlterDatabaseCreateHiveFirst = true puts extsubdomain's tenant hive into the root hive control
        // and other system tablets into the tenant hive control.

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        expectedDomainPaths += 1;

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
            Name: "USER_0"
            ExternalSchemeShard: true
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            StoragePools {
                Name: "pool-1"
                Kind: "hdd"
            }

            ExternalHive: true
        )");
        env.TestWaitNotification(runtime, {txId, txId - 1});

        ui64 tenantHiveId = 0;
        TPathId subdomainPathId;
        {
            auto describe = DescribePath(runtime, "/MyRoot/USER_0");
            TestDescribeResult(describe, {
                NLs::PathExist,
                NLs::IsExternalSubDomain("USER_0"),
                NLs::ExtractDomainHive(&tenantHiveId),
            });
            const auto& domainKey = describe.GetPathDescription().GetDomainDescription().GetDomainKey();
            subdomainPathId = TPathId::FromDomainKey(domainKey);
        }

        // check that there is a new path in the root schemeshard
        UNIT_ASSERT(CheckLocalRowExists(runtime, TTestTxConfig::SchemeShard, "Paths", "Id", subdomainPathId.LocalPathId));
        UNIT_ASSERT(CheckLocalRowExists(runtime, TTestTxConfig::SchemeShard, "SubDomains", "PathId", subdomainPathId.LocalPathId));

        // check what extsubdomain's system tablets controls root hive
        const auto expectedTabletsInRootHive = [&]() {
            if (AlterDatabaseCreateHiveFirst) {
                return std::vector<ETabletType::EType>({
                    ETabletType::Hive,
                });
            } else {
                return std::vector<ETabletType::EType>{{
                    ETabletType::Hive,
                    ETabletType::SchemeShard,
                    ETabletType::Coordinator,
                    ETabletType::Mediator
                }};
            }
        }();
        {
            const auto& expectedTypes = expectedTabletsInRootHive;
            const auto tablets = HiveGetSubdomainTablets(runtime, TTestTxConfig::Hive, subdomainPathId);
            UNIT_ASSERT_VALUES_EQUAL_C(tablets.size(), expectedTypes.size(), "-- unexpected tablet count in root hive for the tenant");
            for (const auto& tablet : tablets) {
                Cerr << "root hive, tablets for subdomain " << subdomainPathId << ", tablet type " << tablet.GetTabletType() << Endl;
                auto found = std::find(expectedTypes.begin(), expectedTypes.end(), tablet.GetTabletType());
                UNIT_ASSERT_C(found != expectedTypes.end(), "-- root hive holds tablet of unexpected type " << tablet.GetTabletType());
            }
        }

        // check what extsubdomain's system tablets controls tenant hive
        const auto expectedTabletsInTenantHive = [&]() {
            if (AlterDatabaseCreateHiveFirst) {
                return std::vector<ETabletType::EType>{{
                    ETabletType::SchemeShard,
                    ETabletType::Coordinator,
                    ETabletType::Mediator
                }};
            } else {
                return std::vector<ETabletType::EType>{};
            }
        }();
        {
            const auto& expectedTypes = expectedTabletsInTenantHive;
            const auto tablets = HiveGetSubdomainTablets(runtime, tenantHiveId, subdomainPathId);
            UNIT_ASSERT_VALUES_EQUAL_C(tablets.size(), expectedTypes.size(), "-- unexpected tablet count in tenant hive");
            for (const auto& tablet : tablets) {
                Cerr << "tenant hive, tablets for subdomain " << subdomainPathId << ", tablet type " << tablet.GetTabletType() << Endl;
                auto found = std::find(expectedTypes.begin(), expectedTypes.end(), tablet.GetTabletType());
                UNIT_ASSERT_C(found != expectedTypes.end(), "-- root hive holds tablet of unexpected type " << tablet.GetTabletType());
            }
        }

        // extsubdomain drop should be independent of tenant hive's state.
        // It must correctly remove database whether tenant nodes and tablets are alive or not.
        //
        // Make tenant hive inaccessible by stopping its tablet.
        // In real life that could be, for example, due to absence of tenant nodes.
        //
        // Tenant hive is controlled by the root hive (running at node 0).
        HiveStopTablet(runtime, TTestTxConfig::Hive, tenantHiveId, 0);

        // drop extsubdomain
        TestForceDropExtSubDomain(runtime, ++txId, "/MyRoot", "USER_0");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {
            NLs::PathExist,
            NLs::PathsInsideDomain(expectedDomainPaths),
            NLs::ShardsInsideDomain(0)
        });

        // check that extsubdomain's system tablets are deleted from the root hive
        // and not-working state of the tenant hive is unable to hinder that
        {
            const auto tablets = HiveGetSubdomainTablets(runtime, TTestTxConfig::Hive, subdomainPathId);
            UNIT_ASSERT_C(tablets.size() == 0, TStringBuilder()
                << "-- existing subdomain's system tablets in the root hive: expected 0, got " << tablets.size()
            );
        }

        // check that extsubdomain's path is really erased from the root schemeshard

        {
            const auto result = ReadLocalTableRecords(runtime, TTestTxConfig::SchemeShard, "SystemShardsToDelete", "ShardIdx");
            const auto records = NKikimr::NClient::TValue::Create(result)[0]["List"];
            //DEBUG:  Cerr << "TEST: SystemShardsToDelete: " << records.GetValueText<NKikimr::NClient::TFormatJSON>() << Endl;
            //DEBUG:  Cerr << "TEST: " << records.DumpToString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(records.Size(), 0);
        }

        UNIT_ASSERT(!CheckLocalRowExists(runtime, TTestTxConfig::SchemeShard, "SubDomains", "PathId", subdomainPathId.LocalPathId));
        UNIT_ASSERT(!CheckLocalRowExists(runtime, TTestTxConfig::SchemeShard, "Paths", "Id", subdomainPathId.LocalPathId));
    }

    Y_UNIT_TEST_FLAG(CreateThenDropChangesParent, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime,
            TTestEnvOptions()
                .EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst)
        );
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0"),
        });

        const auto& prevParentVersion = DescribePath(runtime, "/MyRoot")
            .GetPathDescription()
            .GetSelf()
            .GetPathVersion()
        ;

        TestForceDropExtSubDomain(runtime, ++txId, "/MyRoot", "USER_0");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {NLs::PathNotExist});

        // Check that drop properly propagated to schemeboard
        {
            auto nav = Navigate(runtime, "/MyRoot", NSchemeCache::TSchemeCacheNavigate::EOp::OpList);
            const auto& entry = nav->ResultSet.at(0);
            UNIT_ASSERT_VALUES_EQUAL(entry.Status, NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);

            UNIT_ASSERT(bool(entry.Self));
            UNIT_ASSERT_VALUES_EQUAL(entry.Self->Info.GetPathVersion(), prevParentVersion + 2);

            UNIT_ASSERT(bool(entry.ListNodeEntry));
            UNIT_ASSERT_VALUES_EQUAL_C(entry.ListNodeEntry->Children.size(), 1, "extsubdomain exist: " << entry.ListNodeEntry->Children.at(0).Name);
        }
    }

    // Regression test for a bug where dropping a tenant while AlterUserAttributes is
    // in-flight (after Propose, before the coordinator plan is applied) left orphaned
    // UserAttributesAlterData rows in the local database.
    // On schemeshard restart, ReadEverything hit Y_VERIFY_S(PathsById.contains(pathId)) and crashed.
    Y_UNIT_TEST_FLAG(DropWhileAlteringUserAttrs, ExternalHive) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Prepare phase.
        // Create extsubdomain

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );
        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0")
        });

        // Alter user attrs but hang it at the right moment.
        // Intercept TEvTxProcessing::TEvPlanStep for the upcoming AlterUserAttrs to keep it in
        // Propose state (UserAttributesAlterData written to DB, but not yet applied).
        const ui64 alterTxId = ++txId;
        TBlockEvents<TEvTxProcessing::TEvPlanStep> blockedPlan(runtime, [alterTxId](const auto& ev) {
            const auto& record = ev->Get()->Record;
            for (const auto& tx : record.GetTransactions()) {
                if (tx.GetTxId() == alterTxId) {
                    return true;
                }
            }
            return false;
        });

        // Send AlterUserAttrs — this writes UserAttributesAlterData rows to the DB.
        TestUserAttrs(runtime, alterTxId, "/MyRoot", "USER_0", AlterUserAttrs({{"key", "value"}}));

        // Wait until the plan is blocked (alter is in Propose, AlterData is persisted).
        runtime.WaitFor("blocked plan", [&] { return !blockedPlan.empty(); });

        // Test body.
        // Drop extsubdomain while alter user attrs is still in progress

        TestForceDropExtSubDomain(runtime, ++txId, "/MyRoot", "USER_0");

        // Unblock the intercepted plan so the runtime does not stall
        blockedPlan.Unblock().Stop();

        env.TestWaitNotification(runtime, {alterTxId, txId});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {NLs::PathNotExist});

        // Reboot root schemeshard.
        // Without the fix, ReadEverything crashes here with Y_VERIFY_S(PathsById.contains(pathId))
        // on the orphaned AlterData rows
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // Verify schemeshard is alive after restart
        TestDescribeResult(DescribePath(runtime, "/MyRoot"), {NLs::PathExist});
    }

    Y_UNIT_TEST_FLAGS(CreateAndAlterThenDropChangesParent, AlterDatabaseCreateHiveFirst, ExternalHive) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime,
            TTestEnvOptions()
                .EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst)
        );
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                    Name: "USER_0"
                    ExternalSchemeShard: true
                    PlanResolution: 50
                    Coordinators: 1
                    Mediators: 1
                    TimeCastBucketsPerMediator: 2
                    StoragePools {
                        Name: "pool-1"
                        Kind: "hdd"
                    }

                    ExternalHive: %s
                )",
                ToString(ExternalHive).c_str()
            )
        );
        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0"),
        });

        const auto& prevParentVersion = DescribePath(runtime, "/MyRoot")
            .GetPathDescription()
            .GetSelf()
            .GetPathVersion()
        ;

        TestForceDropExtSubDomain(runtime, ++txId, "/MyRoot", "USER_0");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {NLs::PathNotExist});

        // Check that drop properly propagated to schemeboard
        {
            auto nav = Navigate(runtime, "/MyRoot", NSchemeCache::TSchemeCacheNavigate::EOp::OpList);
            const auto& entry = nav->ResultSet.at(0);
            UNIT_ASSERT_VALUES_EQUAL(entry.Status, NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);

            UNIT_ASSERT(bool(entry.Self));
            UNIT_ASSERT_VALUES_EQUAL(entry.Self->Info.GetPathVersion(), prevParentVersion + 2);

            UNIT_ASSERT(bool(entry.ListNodeEntry));
            UNIT_ASSERT_VALUES_EQUAL_C(entry.ListNodeEntry->Children.size(), 1, "extsubdomain exist: " << entry.ListNodeEntry->Children.at(0).Name);
        }
    }

    Y_UNIT_TEST_FLAG(SysViewProcessorSync, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        NSchemeShard::TSchemeLimits lowLimits;
        lowLimits.MaxShardsInPath = 3;
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        // check that limits have a power, try create 4 shards
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 2
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
            )",
            {{NKikimrScheme::StatusResourceExhausted}}
        );

        // create 3 shards
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
                StoragePools {
                    Name: "/dc-1/users/tenant-1:hdd"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, {txId, txId - 1});

        lowLimits.MaxShardsInPath = 2;
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        // one more, but for free
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSysViewProcessor: true
            )"
        );

        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        ui64 tenantSVP = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
                            NLs::ExtractTenantSysViewProcessor(&tenantSVP)});

        UNIT_ASSERT(tenantSchemeShard != 0
                    && tenantSchemeShard != (ui64)-1
                    && tenantSchemeShard != TTestTxConfig::SchemeShard);

        UNIT_ASSERT(tenantSVP != 0 && tenantSVP != (ui64)-1);

        ui64 tenantSVPOnTSS = 0;
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantSysViewProcessor(&tenantSVPOnTSS)});

        UNIT_ASSERT_EQUAL(tenantSVP, tenantSVPOnTSS);

        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0",
            R"(
                Name: "table"
                Columns { Name: "RowId"      Type: "Uint64"}
                Columns { Name: "Value"      Type: "Utf8"}
                KeyColumnNames: ["RowId"]
            )"
        );

        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0/table"),
                           {NLs::PathExist});

        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantSysViewProcessor(&tenantSVPOnTSS)});

        UNIT_ASSERT_EQUAL(tenantSVP, tenantSVPOnTSS);
    }

    Y_UNIT_TEST_FLAG(StatisticsAggregatorSync, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        NSchemeShard::TSchemeLimits lowLimits;
        lowLimits.MaxShardsInPath = 3;
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        // check that limits have a power, try create 4 shards
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 2
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
            )",
            {{NKikimrScheme::StatusResourceExhausted}}
        );

        // create 3 shards
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
                StoragePools {
                    Name: "/dc-1/users/tenant-1:hdd"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, {txId, txId - 1});

        lowLimits.MaxShardsInPath = 2;
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        // one more, but for free
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalStatisticsAggregator: true
            )"
        );

        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        ui64 tenantSA = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
                            NLs::ExtractTenantStatisticsAggregator(&tenantSA)});

        UNIT_ASSERT(tenantSchemeShard != 0
                    && tenantSchemeShard != (ui64)-1
                    && tenantSchemeShard != TTestTxConfig::SchemeShard);

        UNIT_ASSERT(tenantSA != 0 && tenantSA != (ui64)-1);

        ui64 tenantSAOnTSS = 0;
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantStatisticsAggregator(&tenantSAOnTSS)});

        UNIT_ASSERT_EQUAL(tenantSA, tenantSAOnTSS);

        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0",
            R"(
                Name: "table"
                Columns { Name: "RowId"      Type: "Uint64"}
                Columns { Name: "Value"      Type: "Utf8"}
                KeyColumnNames: ["RowId"]
            )"
        );

        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0/table"),
                           {NLs::PathExist});

        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantStatisticsAggregator(&tenantSAOnTSS)});

        UNIT_ASSERT_EQUAL(tenantSA, tenantSAOnTSS);
    }

    Y_UNIT_TEST_FLAG(WasmCompileControllerSync, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
                StoragePools {
                    Name: "/dc-1/users/tenant-1:hdd"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalWasmCompileController: true
            )"
        );

        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        ui64 tenantWCC = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
                            NLs::ExtractTenantWasmCompileController(&tenantWCC)});

        UNIT_ASSERT(tenantSchemeShard != 0
                    && tenantSchemeShard != (ui64)-1
                    && tenantSchemeShard != TTestTxConfig::SchemeShard);

        UNIT_ASSERT(tenantWCC != 0 && tenantWCC != (ui64)-1);

        // The tenant schemeshard has to learn the id too: discovery on a dinode
        // reads it from there, not from the root.
        ui64 tenantWCCOnTSS = 0;
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantWasmCompileController(&tenantWCCOnTSS)});

        UNIT_ASSERT_EQUAL(tenantWCC, tenantWCCOnTSS);

        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantWasmCompileController(&tenantWCCOnTSS)});

        UNIT_ASSERT_EQUAL(tenantWCC, tenantWCCOnTSS);
    }

    Y_UNIT_TEST_FLAG(WasmCompileControllerMigration, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        // A database set up the way it was before the controller existed: the
        // alter says nothing about ExternalWasmCompileController.
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
                StoragePools {
                    Name: "/dc-1/users/tenant-1:hdd"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, {txId, txId - 1});

        ui64 tenantSchemeShard = 0;
        ui64 tenantWCC = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
                            NLs::ExtractTenantWasmCompileController(&tenantWCC)});

        // This zero is exactly what discovery on a dinode sees on an unmigrated
        // tenant, and why the migration below has to exist at all.
        UNIT_ASSERT_VALUES_EQUAL(tenantWCC, 0u);

        // The flag is read from AppData when the tablet starts, so turning it on
        // only takes effect on the restart, same as on a real cluster.
        runtime.GetAppData().FeatureFlags.SetEnableWasmCompileController(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // TTabletMigrator sits idle for a while before its first alter so as not
        // to compete with the rest of the startup traffic.
        env.SimulateSleep(runtime, TDuration::Seconds(30));

        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantWasmCompileController(&tenantWCC)});

        UNIT_ASSERT(tenantWCC != 0 && tenantWCC != (ui64)-1);

        // As on the create path, the id has to reach the tenant schemeshard.
        ui64 tenantWCCOnTSS = 0;
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantWasmCompileController(&tenantWCCOnTSS)});

        UNIT_ASSERT_VALUES_EQUAL(tenantWCC, tenantWCCOnTSS);

        // Idempotence: every later start re-checks the id and leaves an already
        // migrated database alone instead of creating a second tablet.
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.SimulateSleep(runtime, TDuration::Seconds(30));

        ui64 tenantWCCAfterRestart = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantWasmCompileController(&tenantWCCAfterRestart)});

        UNIT_ASSERT_VALUES_EQUAL(tenantWCC, tenantWCCAfterRestart);
    }

    // YDBBUGS-1691, producer side: DoUpdateTenant used to set SubdomainVersion
    // on TEvUpdateTenantSchemeShard only when the tenant link was behind, so a
    // private-shard announce (hive, sysview processor, statistics aggregator,
    // graph shard, backup or wasm compile controller) could leave without any
    // version. A tenant whose reported version is ahead of the parent's - the
    // state this test emulates - made every announce versionless. Each announce
    // must carry the parent's current version instead.
    //
    // The WasmCompileController migration is the vehicle: the only shard type
    // with an actively running migration (enabled by the feature flag on
    // restart), so the announce is reachable in a test.
    Y_UNIT_TEST_FLAG(PrivateShardAnnounceSkewedVersion, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
                StoragePools {
                    Name: "/dc-1/users/tenant-1:hdd"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, {txId, txId - 1});

        ui64 tenantSchemeShard = 0;
        ui64 tenantWCC = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
                            NLs::ExtractTenantWasmCompileController(&tenantWCC)});
        UNIT_ASSERT_VALUES_EQUAL(tenantWCC, 0u);

        const auto extractVersion = [](ui64* out) {
            return [out](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                *out = record.GetPathDescription().GetDomainDescription().GetProcessingParams().GetVersion();
            };
        };

        // Emulate a tenant whose reported subdomain version is ahead of the
        // parent's: the state where the parent believed the tenant caught up.
        ui64 versionlessAnnounces = 0;
        const ui64 absentWccId = Max<ui64>(); // what a sync reports while the id is unknown
        const ui64 skewedVersion = ui64(1) << 40;

        runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvSyncTenantSchemeShard) {
                auto& record = ev->Get<TEvSchemeShard::TEvSyncTenantSchemeShard>()->Record;
                if (record.GetTenantWasmCompileController() == absentWccId) {
                    record.SetSubdomainVersion(skewedVersion);
                }
                return false;
            }
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvUpdateTenantSchemeShard) {
                auto& record = ev->Get<TEvSchemeShard::TEvUpdateTenantSchemeShard>()->Record;
                const bool hasPrivateShard = record.HasTenantHive()
                    || record.HasTenantSysViewProcessor()
                    || record.HasTenantStatisticsAggregator()
                    || record.HasTenantGraphShard()
                    || record.HasTenantBackupController()
                    || record.HasTenantWasmCompileController();
                if (hasPrivateShard && record.GetSubdomainVersion() == 0) {
                    ++versionlessAnnounces;
                    return true; // drop: a parent that omits the version is broken
                }
            }
            return false;
        });

        // The flag is read from AppData when the tablet starts, so turning it on
        // only takes effect on the restart, same as on a real cluster.
        runtime.GetAppData().FeatureFlags.SetEnableWasmCompileController(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        env.SimulateSleep(runtime, TDuration::Seconds(30));

        ui64 versionGSS = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantWasmCompileController(&tenantWCC),
                            extractVersion(&versionGSS)});
        UNIT_ASSERT(tenantWCC != 0 && tenantWCC != (ui64)-1);

        UNIT_ASSERT_VALUES_EQUAL_C(versionlessAnnounces, 0,
            "private-shard announce without SubdomainVersion (YDBBUGS-1691)");

        // The announce carried the parent's current version: the tenant adopted
        // it and kept its storage pools (the skewed announce carries no pools
        // payload).
        ui64 tenantWCCOnTSS = 0;
        ui64 versionAfter = 0;
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantWasmCompileController(&tenantWCCOnTSS),
                            NLs::StoragePoolsEqual({"/dc-1/users/tenant-1:hdd"}),
                            extractVersion(&versionAfter)});

        UNIT_ASSERT_VALUES_EQUAL(tenantWCC, tenantWCCOnTSS);
        UNIT_ASSERT_VALUES_EQUAL(versionAfter, versionGSS);
    }

    // YDBBUGS-1691, receiver side: a legacy parent announces a private shard
    // with a version the receiver cannot trust - the old sender produced
    // announces with the field absent, and a receiver must also tolerate an
    // explicitly stale version below its own. A tenant at a positive local
    // version must register the announced shard without aborting, without
    // lowering its version and without losing its storage pools, and the state
    // must survive a restart.
    Y_UNIT_TEST_FLAG(PrivateShardAnnounceLegacy, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
                StoragePools {
                    Name: "/dc-1/users/tenant-1:hdd"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, {txId, txId - 1});

        ui64 tenantSchemeShard = 0;
        ui64 tenantWCC = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
                            NLs::ExtractTenantWasmCompileController(&tenantWCC)});
        UNIT_ASSERT_VALUES_EQUAL(tenantWCC, 0u);

        const auto extractVersion = [](ui64* out) {
            return [out](const NKikimrScheme::TEvDescribeSchemeResult& record) {
                *out = record.GetPathDescription().GetDomainDescription().GetProcessingParams().GetVersion();
            };
        };

        ui64 versionBefore = 0;
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            extractVersion(&versionBefore)});
        UNIT_ASSERT(versionBefore > 1);

        // The first announce arrives with the field absent - the shape the old
        // sender produced; the rest with a positive version below the tenant's
        // local one. A receiver must register the shard in both cases without
        // aborting and without lowering its version.
        ui64 announces = 0;
        const ui64 staleVersion = versionBefore - 1;

        runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvUpdateTenantSchemeShard) {
                auto& record = ev->Get<TEvSchemeShard::TEvUpdateTenantSchemeShard>()->Record;
                const bool hasPrivateShard = record.HasTenantHive()
                    || record.HasTenantSysViewProcessor()
                    || record.HasTenantStatisticsAggregator()
                    || record.HasTenantGraphShard()
                    || record.HasTenantBackupController()
                    || record.HasTenantWasmCompileController();
                if (hasPrivateShard) {
                    if (++announces == 1) {
                        record.ClearSubdomainVersion();
                    } else {
                        record.SetSubdomainVersion(staleVersion);
                    }
                }
            }
            return false;
        });

        runtime.GetAppData().FeatureFlags.SetEnableWasmCompileController(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        env.SimulateSleep(runtime, TDuration::Seconds(30));

        ui64 versionGSS = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantWasmCompileController(&tenantWCC),
                            extractVersion(&versionGSS)});
        UNIT_ASSERT(tenantWCC != 0 && tenantWCC != (ui64)-1);

        // Live tenant state before any reboot: the announces must have
        // registered the shards without aborting, the local version must not
        // have decreased, and the pools must survive - PersistStoragePools
        // only upserts rows, so a post-restart check alone can hide a wiped
        // live state.
        ui64 tenantWCCOnTSS = 0;
        ui64 versionLive = 0;
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantWasmCompileController(&tenantWCCOnTSS),
                            NLs::StoragePoolsEqual({"/dc-1/users/tenant-1:hdd"}),
                            extractVersion(&versionLive)});

        UNIT_ASSERT_VALUES_EQUAL(tenantWCC, tenantWCCOnTSS);
        UNIT_ASSERT_C(versionLive >= versionBefore,
                      "legacy announce lowered the tenant subdomain version"
                          << ": before " << versionBefore << ", live " << versionLive);

        // The tenant caught up only partially while emulated: its last mid-
        // processing sync reported the not-yet-registered shards, so the
        // parent's pending versioned update lands after the next sync - the
        // restart provides one.
        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());
        env.SimulateSleep(runtime, TDuration::Seconds(30));

        ui64 tenantWCCAfterRestart = 0;
        ui64 versionAfterRestart = 0;
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::ExtractTenantWasmCompileController(&tenantWCCAfterRestart),
                            NLs::StoragePoolsEqual({"/dc-1/users/tenant-1:hdd"}),
                            extractVersion(&versionAfterRestart)});

        UNIT_ASSERT_VALUES_EQUAL(tenantWCC, tenantWCCAfterRestart);
        UNIT_ASSERT_VALUES_EQUAL(versionAfterRestart, versionGSS);
    }

    Y_UNIT_TEST_FLAG(SchemeQuotas, AlterDatabaseCreateHiveFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAlterDatabaseCreateHiveFirst(AlterDatabaseCreateHiveFirst));
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
                        Name: "USER_0"
                )");
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
                        Name: "USER_0"
                        ExternalSchemeShard: true
                        PlanResolution: 50
                        Coordinators: 1
                        Mediators: 1
                        TimeCastBucketsPerMediator: 2
                        StoragePools {
                            Name: "/dc-1/users/tenant-1:hdd"
                            Kind: "hdd"
                        }
                        DeclaredSchemeQuotas {
                            SchemeQuotas {
                                BucketSize: 1
                                BucketSeconds: 60
                            }
                            SchemeQuotas {
                                BucketSize: 2
                                BucketSeconds: 600
                            }
                        }
                )");
        env.TestWaitNotification(runtime, {txId, txId - 1});

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("USER_0"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard)});

        // First table should succeed
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table1"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusAccepted});

        // Second table should fail (out of per-minute quota)
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table2"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusQuotaExceeded});

        // After a minute we should be able to create one more table
        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table3"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusAccepted});
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table4"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusQuotaExceeded});

        // After 1 more minute we should still fail because of per 10 minute quota
        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table5"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusQuotaExceeded});

        // After 3 more minutes we should succeed, because enough per 10 minute quota regenerates
        runtime.AdvanceCurrentTime(TDuration::Minutes(3));
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table6"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusAccepted});

        // Quotas consumption is persistent, on reboot they should stay consumed
        {
            TActorId sender = runtime.AllocateEdgeActor();
            RebootTablet(runtime, tenantSchemeShard, sender);
        }
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table7"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusQuotaExceeded});

        // Need 5 more minutes to create a table
        runtime.AdvanceCurrentTime(TDuration::Minutes(5));
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table7"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusAccepted});

        // Change quotas to 2 per minute, use ext alter for that
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot", R"(
                        Name: "USER_0"
                        DeclaredSchemeQuotas {
                            SchemeQuotas {
                                BucketSize: 2
                                BucketSeconds: 60
                            }
                        }
                )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table8"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusAccepted});
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table9"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusAccepted});
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table10"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusQuotaExceeded});

        // After 1 minute we should be able to create more tables
        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table10"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusAccepted});
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table11"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusAccepted});
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", R"(
                            Name: "Table12"
                            Columns { Name: "key"        Type: "Uint32"}
                            Columns { Name: "Value"      Type: "Utf8"}
                            KeyColumnNames: ["key"]
                )", {NKikimrScheme::StatusQuotaExceeded});
    }

    Y_UNIT_TEST(AlterSchemeLimits_EnableAlterDatabase) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime,
            TTestEnvOptions()
                .EnableAlterDatabase(true)
        );
        ui64 txId = 100;
        NSchemeShard::TSchemeLimits defaultLimits;
        defaultLimits.MaxTiers = 5;
        SetSchemeshardSchemaLimits(runtime, defaultLimits);

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
                StoragePools {
                    Name: "/dc-1/users/tenant-1:hdd"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        // test what the parent knows about the subdomain
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0"),
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
            NLs::ShardsInsideDomain(3),
            NLs::PathsInsideDomain(0)
        });

        NSchemeShard::TSchemeLimits directlySetLimits;
        directlySetLimits.MaxTiers = defaultLimits.MaxTiers;
        directlySetLimits.MaxShards = 10;
        directlySetLimits.MaxShardsInPath = 10;
        directlySetLimits.MaxPaths = 10;
        directlySetLimits.MaxChildrenInDir = 10;
        NSchemeShard::TSchemeLimits alteredLimits;
        alteredLimits.MaxTiers = defaultLimits.MaxTiers;
        alteredLimits.MaxShards = 7;
        alteredLimits.MaxShardsInPath = 3;
        alteredLimits.MaxPaths = 5;
        alteredLimits.MaxChildrenInDir = 3;

        // test that subdomain scheme limits are default
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::SchemeLimits(defaultLimits.AsProto()),
        });

        // change subdomain scheme limits the prehistoric way
        SetSchemeshardSchemaLimits(runtime, directlySetLimits, tenantSchemeShard);

        {
            // test that the root knows about the subdomain
            TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
                NLs::PathExist,
                NLs::SchemeLimits(defaultLimits.AsProto()),
            });

            // test that the subdomain scheme limits are changed to prehistoric
            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"), {
                NLs::PathExist,
                NLs::SchemeLimits(directlySetLimits.AsProto())
            });
        }

        TestAlterExtSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "USER_0" SchemeLimits { MaxTiers: 4 MaxPaths: 9 }
        )", {{NKikimrScheme::StatusInvalidParameter, "MaxTiers cannot be changed"}});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::SchemeLimits(defaultLimits.AsProto()),
        });
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"), {
            NLs::SchemeLimits(directlySetLimits.AsProto()),
        });

        TWaitForFirstEvent<TEvSchemeShard::TEvUpdateTenantSchemeShard> syncWaiter(runtime, [](const TEvSchemeShard::TEvUpdateTenantSchemeShard::TPtr& ev) {
            return ev.Get()->Get()->Record.HasSchemeLimits();
        });

        // change subdomain scheme limits with alter-extsubdomain
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                Name: "USER_0"
                SchemeLimits {
                    MaxTiers: %lu
                    MaxShards: %lu
                    MaxShardsInPath: %lu
                    MaxPaths: %lu
                    MaxChildrenInDir: %lu
                }
            )", alteredLimits.MaxTiers, alteredLimits.MaxShards, alteredLimits.MaxShardsInPath, alteredLimits.MaxPaths, alteredLimits.MaxChildrenInDir
        ));
        env.TestWaitNotification(runtime, txId);

        syncWaiter.Wait();
        syncWaiter.Stop();

        {
            // test that the root knows about the subdomain
            TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
                NLs::PathExist,
                NLs::SchemeLimits(alteredLimits.AsProto()),
            });

            // test that the subdomain scheme limits are changed to altered limits
            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"), {
                NLs::PathExist,
                NLs::SchemeLimits(alteredLimits.AsProto())
            });
        }
    }

    Y_UNIT_TEST(AlterSchemeLimits_NoEnableAlterDatabase) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime,
            TTestEnvOptions()
                .EnableAlterDatabase(false)
        );
        ui64 txId = 100;

        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(Name: "USER_0")"
        );
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            R"(
                Name: "USER_0"
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                ExternalSchemeShard: true
                StoragePools {
                    Name: "/dc-1/users/tenant-1:hdd"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        // test what the parent knows about the subdomain
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0"),
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
            NLs::ShardsInsideDomain(3),
            NLs::PathsInsideDomain(0)
        });

        NSchemeShard::TSchemeLimits defaultLimits;
        NSchemeShard::TSchemeLimits directlySetLimits;
        directlySetLimits.MaxShards = 10;
        directlySetLimits.MaxShardsInPath = 10;
        directlySetLimits.MaxPaths = 10;
        directlySetLimits.MaxChildrenInDir = 10;
        NSchemeShard::TSchemeLimits alteredLimits;
        alteredLimits.MaxShards = 7;
        alteredLimits.MaxShardsInPath = 3;
        alteredLimits.MaxPaths = 5;
        alteredLimits.MaxChildrenInDir = 3;

        // test that subdomain scheme limits are default
        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::SchemeLimits(defaultLimits.AsProto()),
        });

        // change subdomain scheme limits the prehistoric way
        SetSchemeshardSchemaLimits(runtime, directlySetLimits, tenantSchemeShard);

        {
            // test that the root knows about the subdomain
            TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
                NLs::PathExist,
                NLs::SchemeLimits(defaultLimits.AsProto()),
            });

            // test that the subdomain scheme limits are changed to prehistoric
            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"), {
                NLs::PathExist,
                NLs::SchemeLimits(directlySetLimits.AsProto())
            });
        }

        TWaitForFirstEvent<TEvSchemeShard::TEvUpdateTenantSchemeShard> syncWaiter(runtime, [](const TEvSchemeShard::TEvUpdateTenantSchemeShard::TPtr& ev) {
            return (ev.Get()->Get()->Record.HasSchemeLimits() == false);
        });

        // try to change subdomain scheme limits with alter-extsubdomain
        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
            Sprintf(R"(
                Name: "USER_0"
                SchemeLimits {
                    MaxShards: %lu
                    MaxShardsInPath: %lu
                    MaxPaths: %lu
                    MaxChildrenInDir: %lu
                }
            )", alteredLimits.MaxShards, alteredLimits.MaxShardsInPath, alteredLimits.MaxPaths, alteredLimits.MaxChildrenInDir
        ));
        env.TestWaitNotification(runtime, txId);

        syncWaiter.Wait();
        syncWaiter.Stop();

        // ...and that should not work.
        // With EnableAlterDatabase=false, alter-extsubdomain will not overwrite limits directly set on the subdomain

        {
            // test that the root knows about the subdomain
            TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
                NLs::PathExist,
                NLs::SchemeLimits(alteredLimits.AsProto()),
            });

            // test that the subdomain scheme limits remain unchanged (directly set limits)
            TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0"), {
                NLs::PathExist,
                NLs::SchemeLimits(directlySetLimits.AsProto())
            });
        }
    }

    Y_UNIT_TEST(ConnectDatabaseRightInheritanceRules) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Grant connect on the root database
        {
            NACLib::TDiffACL diffACL;
            diffACL.AddAccess(NACLib::EAccessType::Allow, NACLib::ConnectDatabase, "user@builtin",
                NACLib::DefaultInheritanceType);
            TestModifyACL(runtime, ++txId, "/", "MyRoot", diffACL.SerializeAsString(), "");
            env.TestWaitNotification(runtime, txId);
        }

        // Create a tenant with its own SchemeShard.
        TestCreateExtSubDomain(runtime, ++txId, "/MyRoot", R"(Name: "USER_0")");
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId, "/MyRoot",
            R"(
                Name: "USER_0"
                ExternalSchemeShard: true
                PlanResolution: 50
                Coordinators: 1
                Mediators: 1
                TimeCastBucketsPerMediator: 2
                StoragePools {
                    Name: "pool-1"
                    Kind: "hdd"
                }
            )"
        );
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/USER_0"), {
            NLs::PathExist,
            NLs::IsExternalSubDomain("USER_0"),
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
        });
        UNIT_ASSERT(tenantSchemeShard != 0
            && tenantSchemeShard != (ui64)-1
            && tenantSchemeShard != TTestTxConfig::SchemeShard);


        const TString connectRight = "+(ConnDB):user@builtin";

        const auto extractEffectiveACL = [](const NKikimrScheme::TEvDescribeSchemeResult& record) -> TString {
            return record.GetPathDescription().GetSelf().GetEffectiveACL();
        };

        // Describe the tenant root from BOTH SchemeShards.
        const auto describeFromDomain = DescribePath(runtime, TTestTxConfig::SchemeShard, "/MyRoot/USER_0");
        const auto describeFromTenant = DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0");

        const TString effAclDomainSide = extractEffectiveACL(describeFromDomain);
        const TString effAclTenantSide = extractEffectiveACL(describeFromTenant);

        UNIT_ASSERT_VALUES_EQUAL_C(
            NACLib::TACL(effAclDomainSide).DebugString(),
            NACLib::TACL(effAclTenantSide).DebugString(),
            "Tenant root EffectiveAcl must be the same from the domain SchemeShard and the tenant SchemeShard");

        TestDescribeResult(describeFromDomain, {NLs::HasEffectiveRight(connectRight)});
        TestDescribeResult(describeFromTenant, {NLs::HasEffectiveRight(connectRight)});

        // Create an object INSIDE the tenant and verify connect is NOT inherited into it.
        TestMkDir(runtime, tenantSchemeShard, ++txId, "/MyRoot/USER_0", "InsideDir");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/USER_0/InsideDir"), {
            NLs::PathExist,
            NLs::HasNoEffectiveRight(connectRight),
        });
    }
}
