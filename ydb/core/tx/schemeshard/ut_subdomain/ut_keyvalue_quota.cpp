#include <ydb/core/keyvalue/keyvalue_const.h>
#include <ydb/core/keyvalue/keyvalue_events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>

using namespace NKikimr;
using namespace NSchemeShardUT_Private;

Y_UNIT_TEST_SUITE(TKeyValueStorageQuota) {

struct TSettings {
    bool SeparatePools = false;
    bool ReportStorageUsage = true;
    bool ExternalSubdomain = false;
};

struct TEnv {
    TTestBasicRuntime Runtime;
    TTestEnv Env{Runtime};
    TActorId Edge = Runtime.AllocateEdgeActor();
    ui64 TxId = 100;
    ui64 SchemeShard = TTestTxConfig::SchemeShard;
    TVector<ui64> Tablets;

    explicit TEnv(TSettings settings = {}) {
        Runtime.GetAppData().FeatureFlags.SetEnableSeparateDiskSpaceQuotas(settings.SeparatePools);
        Runtime.GetAppData().FeatureFlags.SetEnableKeyValueStorageUsageReports(settings.ReportStorageUsage);
        const TString tenant = R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            StoragePools { Name: "data" Kind: "ssd" }
            StoragePools { Name: "cold" Kind: "hdd" }
            StoragePools { Name: "backup" Kind: "virtual" }
            StoragePools { Name: "offsite" Kind: "archive" }
            StoragePools { Name: "fast" Kind: "nvme-fast" }
            StoragePools { Name: "spinning" Kind: "rot-cold" }
            DatabaseQuotas {
                data_size_hard_quota: 10
                storage_quotas { unit_kind: "ssd" data_size_hard_quota: 10 }
                storage_quotas { unit_kind: "hdd" data_size_hard_quota: 20 }
                storage_quotas { unit_kind: "virtual" data_size_hard_quota: 1 }
                storage_quotas { unit_kind: "archive" data_size_hard_quota: 1 }
                storage_quotas { unit_kind: "nvme-fast" data_size_hard_quota: 10 }
                storage_quotas { unit_kind: "rot-cold" data_size_hard_quota: 10 }
            }
        )";
        if (settings.ExternalSubdomain) {
            TestCreateExtSubDomain(Runtime, ++TxId, "/MyRoot", R"(Name: "Tenant")");
            Env.TestWaitNotification(Runtime, TxId);
            TestAlterExtSubDomain(Runtime, ++TxId, "/MyRoot", tenant + "ExternalSchemeShard: true");
            Env.TestWaitNotification(Runtime, TxId);
            TestDescribeResult(DescribePath(Runtime, "/MyRoot/Tenant"), {NLs::ExtractTenantSchemeshard(&SchemeShard)});
        } else {
            TestCreateSubDomain(Runtime, ++TxId, "/MyRoot", tenant);
            Env.TestWaitNotification(Runtime, TxId);
        }

        TestCreateSolomon(Runtime, SchemeShard, ++TxId, "/MyRoot/Tenant", R"(
            Name: "KV"
            PartitionCount: 2
            StorageConfig {
                Channel { PreferredPoolKind: "ssd" }
                Channel { PreferredPoolKind: "ssd" }
                Channel { PreferredPoolKind: "ssd" }
                Channel { PreferredPoolKind: "hdd" }
                Channel { PreferredPoolKind: "virtual" }
                Channel { PreferredPoolKind: "archive" }
                Channel { PreferredPoolKind: "nvme-fast" }
                Channel { PreferredPoolKind: "rot-cold" }
            }
        )");
        Env.TestWaitNotification(Runtime, TxId, SchemeShard);
        const auto desc = DescribePath(Runtime, SchemeShard, "/MyRoot/Tenant/KV");
        for (const auto& part : desc.GetPathDescription().GetSolomonDescription().GetPartitions()) {
            Tablets.push_back(part.GetTabletId());
        }

        UNIT_ASSERT_VALUES_EQUAL(Tablets.size(), 2);
    }

    NKikimrSubDomains::TDomainDescription DescribeDomain() {
        const auto desc = DescribePath(Runtime, SchemeShard, "/MyRoot/Tenant");
        return desc.GetPathDescription().GetDomainDescription();
    }

    void CheckUsage(ui64 bytes, bool exceeded) {
        const auto domain = DescribeDomain();
        UNIT_ASSERT_VALUES_EQUAL_C(domain.GetDiskSpaceUsage().GetKeyValueBytes(), bytes, domain.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(domain.GetDomainState().GetDiskQuotaExceeded(), exceeded);
    }

    template<class TRequest, class TResponse>
    auto Request(ui64 tablet, TRequest* request) {
        ForwardToTablet(Runtime, tablet, Edge, request);
        return Runtime.GrabEdgeEventRethrow<TResponse>(Edge)->Get()->Record;
    }

    NKikimrClient::TResponse LegacyRequest(ui64 tablet, TEvKeyValue::TEvRequest* request) {
        return Request<TEvKeyValue::TEvRequest, TEvKeyValue::TEvResponse>(tablet, request);
    }

    void Refresh(ui64 tablet) {
        ForwardToTablet(Runtime, tablet, Edge, new TEvKeyValue::TEvPeriodicRefresh);
        Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    }

    void ReportUsage(ui32 generation, ui64 round, const TMap<TString, ui64>& bytesByKind) {
        auto* ev = new TEvKeyValue::TEvStorageUsageReport;
        ev->Record.set_tablet_id(Tablets.front());
        ev->Record.set_generation(generation);
        ev->Record.set_round(round);
        for (const auto& [kind, bytes] : bytesByKind) {
            (*ev->Record.mutable_bytes_by_pool_kind())[kind] = bytes;
        }

        ForwardToTablet(Runtime, SchemeShard, Edge, ev);
        Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    }
};

Y_UNIT_TEST(ToggleStorageUsageReports) {
    TEnv env({.ReportStorageUsage = false});
    const ui64 tablet = env.Tablets.front();
    ui64 reports = 0;
    auto observer = env.Runtime.AddObserver<TEvKeyValue::TEvStorageUsageReport>([&](auto& ev) {
        if (ev->Get()->Record.tablet_id() == tablet) {
            ++reports;
        }
    });

    RebootTablet(env.Runtime, tablet, env.Edge);
    env.Refresh(tablet);
    UNIT_ASSERT_VALUES_EQUAL(reports, 0);

    auto& flags = env.Runtime.GetAppData().FeatureFlags;
    flags.SetEnableKeyValueStorageUsageReports(true);
    env.Refresh(tablet);
    UNIT_ASSERT_GT(reports, 0);

    flags.SetEnableKeyValueStorageUsageReports(false);
    const ui64 beforeRefresh = reports;
    env.Refresh(tablet);
    UNIT_ASSERT_VALUES_EQUAL(reports, beforeRefresh);
}

Y_UNIT_TEST(EnforceAcrossPartitionsAndReboot) {
    TEnv env;
    const ui64 first = env.Tablets[0];
    const ui64 second = env.Tablets[1];
    const auto checkWrite = [&](ui64 tablet, NKikimrKeyValue::Statuses::ReplyStatus expected, bool mixed = false) {
        auto request = new TEvKeyValue::TEvExecuteTransaction;
        if (mixed) {
            request->Record.add_commands()->mutable_delete_range()->mutable_range();
        }

        auto* cmd = request->Record.add_commands()->mutable_write();
        cmd->set_key("k");
        cmd->set_value("123456");
        cmd->set_storage_channel(tablet == first ? NKeyValue::InlineStorageChannelInPublicApi : NKeyValue::MainStorageChannelInPublicApi);
        const auto response = env.Request<TEvKeyValue::TEvExecuteTransaction, TEvKeyValue::TEvExecuteTransactionResponse>(tablet, request);
        UNIT_ASSERT_C(response.status() == expected, response.ShortDebugString());
        if (expected == NKikimrKeyValue::Statuses::RSTATUS_DISK_QUOTA_EXCEEDED) {
            UNIT_ASSERT_VALUES_EQUAL(response.issues_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(response.issues(0).issue_code(),
                static_cast<ui32>(NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED));
        }
    };

    checkWrite(first, NKikimrKeyValue::Statuses::RSTATUS_OK);
    env.Refresh(first);
    env.CheckUsage(6, false);
    checkWrite(second, NKikimrKeyValue::Statuses::RSTATUS_OK);
    env.Refresh(second);
    env.CheckUsage(12, true);
    checkWrite(first, NKikimrKeyValue::Statuses::RSTATUS_DISK_QUOTA_EXCEEDED, true);

    auto blockUpdates = env.Runtime.AddObserver<TEvTxProxySchemeCache::TEvWatchNotifyUpdated>([](auto& event) {
        event.Reset();
    });
    RebootTablet(env.Runtime, first, env.Edge);
    checkWrite(first, NKikimrKeyValue::Statuses::RSTATUS_DISK_QUOTA_EXCEEDED);
    auto* patch = new TEvKeyValue::TEvRequest;
    patch->Record.AddCmdPatch();
    UNIT_ASSERT_VALUES_EQUAL(env.LegacyRequest(first, patch).GetStatus(), NMsgBusProxy::MSTATUS_REJECTED);

    auto* read = new TEvKeyValue::TEvRequest;
    read->Record.AddCmdRead()->SetKey("k");
    UNIT_ASSERT_VALUES_EQUAL(env.LegacyRequest(first, read).GetReadResult(0).GetValue(), "123456");

    blockUpdates.Remove();
    auto* del = new TEvKeyValue::TEvRequest;
    del->Record.AddCmdDeleteRange()->MutableRange();
    UNIT_ASSERT_VALUES_EQUAL(env.LegacyRequest(first, del).GetStatus(), NMsgBusProxy::MSTATUS_OK);
    // The first tablet missed its initial watch notification while rebooting.
    RebootTablet(env.Runtime, first, env.Edge);
    env.Refresh(first);
    env.CheckUsage(6, false);
    checkWrite(second, NKikimrKeyValue::Statuses::RSTATUS_OK);

    auto blockRecoveredUpdates = env.Runtime.AddObserver<TEvTxProxySchemeCache::TEvWatchNotifyUpdated>([](auto& event) {
        event.Reset();
    });

    RebootTablet(env.Runtime, first, env.Edge);
    checkWrite(first, NKikimrKeyValue::Statuses::RSTATUS_OK);
}

Y_UNIT_TEST(EnforceExternalSubdomainQuota) {
    TEnv env({.ExternalSubdomain = true});
    const ui64 tablet = env.Tablets.front();
    const auto write = [&](const TString& value) {
        auto* request = new TEvKeyValue::TEvExecuteTransaction;
        auto* cmd = request->Record.add_commands()->mutable_write();
        cmd->set_key("k");
        cmd->set_value(value);
        cmd->set_storage_channel(NKeyValue::InlineStorageChannelInPublicApi);
        return env.Request<TEvKeyValue::TEvExecuteTransaction, TEvKeyValue::TEvExecuteTransactionResponse>(tablet, request);
    };

    auto response = write("12345678901");
    UNIT_ASSERT_C(response.status() == NKikimrKeyValue::Statuses::RSTATUS_OK, response.ShortDebugString());
    env.Refresh(tablet);
    env.CheckUsage(11, true);

    response = write("x");
    UNIT_ASSERT_C(response.status() == NKikimrKeyValue::Statuses::RSTATUS_DISK_QUOTA_EXCEEDED, response.ShortDebugString());
    auto* del = new TEvKeyValue::TEvRequest;
    del->Record.AddCmdDeleteRange()->MutableRange();
    UNIT_ASSERT_VALUES_EQUAL(env.LegacyRequest(tablet, del).GetStatus(), NMsgBusProxy::MSTATUS_OK);
    env.Refresh(tablet);
    env.CheckUsage(0, false);

    response = write("x");
    UNIT_ASSERT_C(response.status() == NKikimrKeyValue::Statuses::RSTATUS_OK, response.ShortDebugString());
}

Y_UNIT_TEST(ReportAllPoolKindsAndApplyOverallDiskQuota) {
    TEnv env;
    const ui64 tablet = env.Tablets.front();
    NKikimrKeyValue::StorageUsageReport report;
    auto observer = env.Runtime.AddObserver<TEvKeyValue::TEvStorageUsageReport>([&](auto& ev) {
        if (ev->Get()->Record.tablet_id() == tablet) {
            report = ev->Get()->Record;
        }
    });

    auto* request = new TEvKeyValue::TEvExecuteTransaction;
    const std::pair<ui32, ui32> writes[] = {
        {1, 2}, {2, 3}, {3, 1}, {4, 17}, {5, 19}, {6, 2}, {7, 1},
    };
    for (const auto& [channel, size] : writes) {
        auto* write = request->Record.add_commands()->mutable_write();
        write->set_key(ToString(channel));
        write->set_value(TString(size, 'v'));
        write->set_storage_channel(channel);
    }

    const auto response = env.Request<TEvKeyValue::TEvExecuteTransaction, TEvKeyValue::TEvExecuteTransactionResponse>(tablet, request);
    UNIT_ASSERT_C(response.status() == NKikimrKeyValue::Statuses::RSTATUS_OK, response.ShortDebugString());
    env.Refresh(tablet);

    const TMap<TString, ui64> expected{
        {"ssd", 5}, {"hdd", 1}, {"virtual", 17}, {"archive", 19}, {"nvme-fast", 2}, {"rot-cold", 1},
    };
    UNIT_ASSERT_VALUES_EQUAL_C(report.bytes_by_pool_kind_size(), expected.size(), report.ShortDebugString());
    UNIT_ASSERT_VALUES_EQUAL(report.bytes_by_channel_size(), 0);
    for (const auto& [kind, bytes] : expected) {
        UNIT_ASSERT_VALUES_EQUAL_C(report.bytes_by_pool_kind().at(kind), bytes, kind);
    }

    env.CheckUsage(45, false);
    const auto domain = env.DescribeDomain();
    const auto& raw = domain.GetDiskSpaceUsage();
    UNIT_ASSERT_VALUES_EQUAL(raw.StoragePoolsUsageSize(), expected.size());
    for (const auto& pool : raw.GetStoragePoolsUsage()) {
        UNIT_ASSERT_VALUES_EQUAL_C(pool.GetDataSize(), expected.at(pool.GetPoolKind()), pool.ShortDebugString());
    }

    const auto& quota = domain.GetDiskSpaceQuotaUsage();
    UNIT_ASSERT_VALUES_EQUAL(quota.EntriesSize(), 1);
    UNIT_ASSERT_VALUES_EQUAL(quota.GetEntries(0).GetUsage(), 9);
    RebootTablet(env.Runtime, env.SchemeShard, env.Edge);
    env.CheckUsage(45, false);
    env.ReportUsage(100, 1, {{"nvme-fast", 9}, {"rot-cold", 2}, {"virtual", 17}, {"archive", 19}});
    env.CheckUsage(47, true);
}

Y_UNIT_TEST(EnforceQuotaForEachDiskPoolKind) {
    TEnv env({.SeparatePools = true});
    ui64 round = 1;
    env.ReportUsage(100, round++, {{"virtual", 30}, {"archive", 50}, {"", 5}});
    env.CheckUsage(85, false);

    const auto domain = env.DescribeDomain();
    const auto& quota = domain.GetDiskSpaceQuotaUsage();
    for (const auto& entry : quota.GetEntries()) {
        UNIT_ASSERT_VALUES_EQUAL_C(entry.GetUsage(), 0, entry.ShortDebugString());
    }

    for (const char* kind : {"ssd", "hdd", "nvme-fast", "rot-cold"}) {
        env.ReportUsage(100, round++, {{kind, 21}, {"virtual", 30}, {"archive", 50}});
        env.CheckUsage(101, true);
        env.ReportUsage(100, round++, {{"virtual", 30}, {"archive", 50}});
        env.CheckUsage(80, false);
    }
}

Y_UNIT_TEST(IgnoreOldReportsAndReleasePoolQuotaOnDrop) {
    TEnv env({.SeparatePools = true});
    auto* legacy = new TEvKeyValue::TEvStorageUsageReport;
    legacy->Record.set_tablet_id(env.Tablets.front());
    legacy->Record.set_generation(100);
    legacy->Record.set_round(2);
    (*legacy->Record.mutable_bytes_by_channel())[2] = 20;
    (*legacy->Record.mutable_bytes_by_channel())[4] = 30;
    ForwardToTablet(env.Runtime, env.SchemeShard, env.Edge, legacy);
    env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    env.CheckUsage(50, true);

    RebootTablet(env.Runtime, env.SchemeShard, env.Edge);
    env.CheckUsage(50, true);
    env.ReportUsage(100, 2, {});
    env.ReportUsage(100, 1, {{"ssd", 4}});
    env.ReportUsage(99, 3, {{"ssd", 1}});
    env.CheckUsage(50, true);

    env.ReportUsage(100, 3, {{"hdd", 12}, {"virtual", 40}});
    env.CheckUsage(52, false);
    env.ReportUsage(100, 4, {});
    env.CheckUsage(0, false);
    env.ReportUsage(101, 1, {{"ssd", 15}, {"archive", 30}});
    env.CheckUsage(45, true);

    TestDropSolomon(env.Runtime, ++env.TxId, "/MyRoot/Tenant", "KV");
    env.Env.TestWaitNotification(env.Runtime, env.TxId);
    env.ReportUsage(101, 2, {{"ssd", 30}});
    env.CheckUsage(0, false);
}

} // Y_UNIT_TEST_SUITE
