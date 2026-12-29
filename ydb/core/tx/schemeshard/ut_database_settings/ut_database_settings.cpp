#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/mon_helpers.h>

#include <ydb/core/cms/console/console.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/schemeshard_database_settings.pb.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>

#include <util/folder/dirut.h>
#include <util/stream/file.h>
#include <util/string/hex.h>
#include <util/string/printf.h>
#include <util/string/strip.h>


using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

// GET a settings page of the given SchemeShard.
TString GetPageHtml(TTestActorRuntime& runtime, ui64 schemeShard, TStringBuf page) {
    const TString query = TStringBuilder()
        << "/app?TabletID=" << schemeShard
        << "&Page=" << page
    ;
    auto response = SendSchemeShardMonRequest(runtime, schemeShard, query, HTTP_METHOD_GET);
    UNIT_ASSERT_C(response.IsHttp(), "Expected HTML page, got: " << response.Body);
    return response.Body;
}

TString GetDatabaseSettingsHtml(TTestActorRuntime& runtime, ui64 schemeShard) {
    return GetPageHtml(runtime, schemeShard, "DatabaseSettings");
}

// POST the ChangeDatabaseSettings action; returns the raw response body
// (a redirect with the DatabaseSettings page on success).
TString PostChangeDatabaseSettings(TTestActorRuntime& runtime, ui64 schemeShard, const TString& params = TString()) {
    const TString query = TStringBuilder()
        << "/app?TabletID=" << schemeShard
        << "&Page=DatabaseSettings"
        << "&Action=ChangeDatabaseSettings"
        << (params ? "&" + params : TString())
    ;
    return SendSchemeShardMonRequest(runtime, schemeShard, query, HTTP_METHOD_POST).Body;
}

// One editor row: stored (from the form input), plus the base / base
// source / effective / effective source text cells that follow it.
struct TKnobRow {
    TString Stored;
    TString Base;
    TString BaseSource;
    TString Effective;
    TString Source;
};

TString StripString(const TString& s) {
    return TString(StripStringLeft(StripStringRight(TStringBuf(s))));
}

TString ReadCell(const TString& html, size_t& pos) {
    const size_t open = html.find("<td>", pos);
    UNIT_ASSERT_C(open != TString::npos, "no cell open tag after pos " << pos);
    const size_t close = html.find("</td>", open);
    UNIT_ASSERT_C(close != TString::npos, "no cell close tag after pos " << pos);
    pos = close + 5;
    return StripString(html.substr(open + 4, close - open - 4));
}

TKnobRow GetKnobRow(const TString& pageHtml, TStringBuf knob) {
    size_t pos = pageHtml.find((TStringBuilder() << "name='" << knob << "'").data());
    UNIT_ASSERT_C(pos != TString::npos, "knob input not found: " << knob);

    TKnobRow row;
    const size_t valuePos = pageHtml.find("value='", pos);
    UNIT_ASSERT_C(valuePos != TString::npos, "no value attribute: " << knob);
    const size_t valueEnd = pageHtml.find('\'', valuePos + 7);
    UNIT_ASSERT_C(valueEnd != TString::npos, "unterminated value attribute: " << knob);
    row.Stored = pageHtml.substr(valuePos + 7, valueEnd - valuePos - 7);

    const size_t cellEnd = pageHtml.find("</td>", valueEnd);
    UNIT_ASSERT_C(cellEnd != TString::npos, "no stored cell end: " << knob);
    size_t p = cellEnd + 5;
    row.Base = ReadCell(pageHtml, p);
    row.BaseSource = ReadCell(pageHtml, p);
    row.Effective = ReadCell(pageHtml, p);
    row.Source = ReadCell(pageHtml, p);
    return row;
}

void SaveHtml(const TString& name, const TString& html) {
    const TString path = RealPath(".") + "/devui_" + name + ".html";
    TUnbufferedFileOutput(path).Write(html);
    Cerr << "\n=== rendered " << name << " -> " << path << " ===\n";
}

} // namespace

Y_UNIT_TEST_SUITE(TSchemeShardDatabaseSettings) {
    Y_UNIT_TEST(RenderSettingsPages) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDatabaseLevelSettings(true);
        ui64 txId = 100;
        const ui64 schemeShard = TTestTxConfig::SchemeShard;

        // a pure subdomain, so the SubdomainsSettings tab has a row to list
        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(Name: "SUBDOMAIN_0")");
        env.TestWaitNotification(runtime, txId);

        // the pages before any override
        SaveHtml("database_settings_empty", GetDatabaseSettingsHtml(runtime, schemeShard));
        SaveHtml("base_settings", GetPageHtml(runtime, schemeShard, "BaseSettings"));
        SaveHtml("subdomains_settings", GetPageHtml(runtime, schemeShard, "SubDomainsSettings"));

        // the shipped form must dispatch: the action dispatch reads the
        // query parameters only for a POST with a body, so the form's action
        // URL must carry Page and Action in the query string
        UNIT_ASSERT_C(
            GetDatabaseSettingsHtml(runtime, schemeShard).Contains("Page=DatabaseSettings&Action=ChangeDatabaseSettings'"),
            "the editor form must carry the dispatch params in the query-string action URL"
        );

        // the action accepts a valid change (redirect back) and rejects a bad
        // one without storing anything
        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(
                runtime, schemeShard,
                "SplitByLoadEnabled=1&MergeByLoadMinUptimeSec=600").Contains("DatabaseSettings"),
            "expected redirect"
        );
        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(runtime, schemeShard, "MergeByLoadMinUptimeSec=nonsense").Contains("Invalid"),
            "expected rejection"
        );

        SaveHtml("database_settings_overridden", GetDatabaseSettingsHtml(runtime, schemeShard));
    }

    // The admin gate must be position-independent: with query and body
    // disagreeing on Page, a body value must not mask the query value the
    // dispatcher acts on — an admin page must not become reachable for a
    // non-admin POST by hiding it behind a monitoring-page value.
    Y_UNIT_TEST(AdminGateSeesAllPageValues) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableTabletDevUiSecurePath(true);
        const ui64 schemeShard = TTestTxConfig::SchemeShard;
        const TString tabletId = ToString(schemeShard);

        // AdminRequest in the query masked by DatabaseSettings in the body:
        // the dispatcher routes on the query value (IsReadOnlyMode toggle),
        // so the gate must classify the request as admin and forbid it.
        const auto masked = SendSchemeShardMonRequestExtended(
            runtime, schemeShard,
            {{"TabletID", tabletId}, {"Page", "AdminRequest"}, {"IsReadOnlyMode", "0"}},
            {{"TabletID", tabletId}, {"Page", "DatabaseSettings"}}
        );
        UNIT_ASSERT_C(masked.Body.Contains("403"), masked.Body);

        // the reverse masking must fail closed too: admin page in the body
        const auto reverse = SendSchemeShardMonRequestExtended(
            runtime, schemeShard,
            {{"TabletID", tabletId}, {"Page", "DatabaseSettings"}},
            {{"TabletID", tabletId}, {"Page", "AdminRequest"}}
        );
        UNIT_ASSERT_C(reverse.Body.Contains("403"), reverse.Body);

        // a clean monitoring-page request still renders
        const auto clean = SendSchemeShardMonRequestExtended(
            runtime, schemeShard,
            {{"TabletID", tabletId}, {"Page", "DatabaseSettings"}},
            {{"TabletID", tabletId}}
        );
        UNIT_ASSERT_C(clean.Body.Contains("DatabaseSettings"), clean.Body);
    }

    Y_UNIT_TEST(ChangeDatabaseSettingsDisabledWithFeatureFlagOff) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()); // flag defaults to off
        const ui64 schemeShard = TTestTxConfig::SchemeShard;

        const auto response = PostChangeDatabaseSettings(runtime, schemeShard, "SplitByLoadEnabled=1");
        UNIT_ASSERT_C(response.Contains("EnableDatabaseLevelSettings feature flag is off"), response);

        // nothing stored: every knob still shows the base values
        const auto page = GetDatabaseSettingsHtml(runtime, schemeShard);
        for (const TStringBuf knob : {"SplitByLoadEnabled", "MergeBySizeEnabled", "MergeByLoadMinUptimeSec", "MergeByLoadMinLowLoadDurationSec"}) {
            const auto row = GetKnobRow(page, knob);
            UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, "", "stored value must be empty, knob: " << knob);
            UNIT_ASSERT_VALUES_EQUAL_C(row.Source, row.BaseSource, "sources must agree with the flag off, knob: " << knob);
            // no console config delivered in the UT, controls are pristine:
            // the base source is the compiled-in default
            UNIT_ASSERT_VALUES_EQUAL_C(row.BaseSource, "CODE", "pristine base source, knob: " << knob);
        }
    }

    Y_UNIT_TEST(SetAndClearEachField) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDatabaseLevelSettings(true);
        const ui64 schemeShard = TTestTxConfig::SchemeShard;

        const TVector<std::pair<TStringBuf, TStringBuf>> knobs = {
            {"SplitByLoadEnabled", "0"},
            {"MergeBySizeEnabled", "0"},
            {"MergeByLoadMinUptimeSec", "123"},
            {"MergeByLoadMinLowLoadDurationSec", "456"},
            {"MaxShardsToMerge", "8"},
        };

        // set: each POST patches one knob, previously set knobs stay stored
        for (size_t i = 0; i < knobs.size(); ++i) {
            const auto& [knob, value] = knobs[i];
            UNIT_ASSERT_C(
                PostChangeDatabaseSettings(runtime, schemeShard, TString(knob) + "=" + value).Contains("DatabaseSettings"),
                "expected redirect for " << knob
            );

            const auto page = GetDatabaseSettingsHtml(runtime, schemeShard);
            for (size_t j = 0; j < knobs.size(); ++j) {
                const auto row = GetKnobRow(page, knobs[j].first);
                if (j <= i) {
                    UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, knobs[j].second, "stored, knob: " << knobs[j].first);
                    UNIT_ASSERT_VALUES_EQUAL_C(row.Effective, knobs[j].second, "effective, knob: " << knobs[j].first);
                    UNIT_ASSERT_VALUES_EQUAL_C(row.Source, "DATABASE", "effective source, knob: " << knobs[j].first);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, "", "not set yet, knob: " << knobs[j].first);
                }
            }
        }

        // clear one field per POST (empty value = inherit); the other fields
        // are absent from the request and stay stored. Cleared in reverse
        // order: knobs after the current one are already cleared, knobs
        // before it must stay stored.
        for (ptrdiff_t i = knobs.size() - 1; i >= 0; --i) {
            const auto& [knob, value] = knobs[i];
            UNIT_ASSERT_C(
                PostChangeDatabaseSettings(runtime, schemeShard, TString(knob) + "=").Contains("DatabaseSettings"),
                "expected redirect for " << knob
            );

            const auto page = GetDatabaseSettingsHtml(runtime, schemeShard);
            for (size_t j = 0; j < knobs.size(); ++j) {
                const auto row = GetKnobRow(page, knobs[j].first);
                if (static_cast<ptrdiff_t>(j) >= i) {
                    UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, "", "stored after clear, knob: " << knobs[j].first);
                    UNIT_ASSERT_VALUES_EQUAL_C(row.Effective, row.Base, "effective must equal base after clear, knob: " << knobs[j].first);
                    UNIT_ASSERT_VALUES_EQUAL_C(row.Source, row.BaseSource, "sources must agree after clear, knob: " << knobs[j].first);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, knobs[j].second, "sibling must stay stored, knob: " << knobs[j].first);
                    UNIT_ASSERT_VALUES_EQUAL_C(row.Source, "DATABASE", "sibling source, knob: " << knobs[j].first);
                }
            }
        }

        // after every field has been cleared individually, nothing is stored
        for (const auto& [knob, value] : knobs) {
            const auto row = GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), knob);
            UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, "", "stored all cleared, knob: " << knob);
            UNIT_ASSERT_VALUES_EQUAL_C(row.Source, row.BaseSource, "sources must agree, knob: " << knob);
        }
    }

    Y_UNIT_TEST(KillSwitchBeatsStoredValue) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDatabaseLevelSettings(true);
        const ui64 schemeShard = TTestTxConfig::SchemeShard;

        // the database stores Enabled=1 for both gates
        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(runtime, schemeShard, "SplitByLoadEnabled=1&MergeBySizeEnabled=1").Contains("DatabaseSettings"),
            "expected redirect"
        );

        // the ICB gate goes down on the node
        TControlBoard::SetValue(0, runtime.GetAppData().Icb->SchemeShardControls.SplitByLoadEnabled);
        TControlBoard::SetValue(0, runtime.GetAppData().Icb->SchemeShardControls.MergeBySizeEnabled);

        // both gates may propagate at different times: wait until each knob
        // shows the gate forced OFF, then assert the full contract
        auto page = GetDatabaseSettingsHtml(runtime, schemeShard);
        for (size_t i = 0; i < 100; ++i) {
            if (GetKnobRow(page, "SplitByLoadEnabled").Effective == "0"
                && GetKnobRow(page, "MergeBySizeEnabled").Effective == "0")
            {
                break;
            }
            // rows render a fresh resolution, but the hot-swapped control
            // still needs runtime ticks to reach the wrappers
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            // a settings write recomputes the cached resolved values too,
            // exercising the runtime-side path
            PostChangeDatabaseSettings(runtime, schemeShard, "SplitByLoadEnabled=1&MergeBySizeEnabled=1");
            page = GetDatabaseSettingsHtml(runtime, schemeShard);
        }

        for (const TStringBuf knob : {"SplitByLoadEnabled", "MergeBySizeEnabled"}) {
            const auto row = GetKnobRow(page, knob);
            UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, "1", "stored, knob: " << knob); // still stored
            UNIT_ASSERT_VALUES_EQUAL_C(row.Effective, "0", "effective: the gate must force OFF, knob: " << knob);
            UNIT_ASSERT_VALUES_EQUAL_C(row.Source, "ICB", "source: the gate reclaims the knob, knob: " << knob);
        }
    }

    Y_UNIT_TEST(SettingsSurviveSchemeShardReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDatabaseLevelSettings(true);
        const ui64 schemeShard = TTestTxConfig::SchemeShard;

        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(
                runtime, schemeShard,
                "SplitByLoadEnabled=0&MergeByLoadMinUptimeSec=123&MergeByLoadMinLowLoadDurationSec=456").Contains("DatabaseSettings"),
            "expected redirect"
        );

        // reboot forces TTxInit to re-load everything from the local DB
        RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());

        const auto page = GetDatabaseSettingsHtml(runtime, schemeShard);
        {
            const auto row = GetKnobRow(page, "SplitByLoadEnabled");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, "0", "stored");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Effective, "0", "effective");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Source, "DATABASE", "source");
        }
        {
            const auto row = GetKnobRow(page, "MergeByLoadMinUptimeSec");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, "123", "stored");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Effective, "123", "effective");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Source, "DATABASE", "source");
        }
        {
            const auto row = GetKnobRow(page, "MergeByLoadMinLowLoadDurationSec");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, "456", "stored");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Effective, "456", "effective");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Source, "DATABASE", "source");
        }
        // untouched knobs still inherit
        {
            const auto row = GetKnobRow(page, "MergeBySizeEnabled");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, "", "stored");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Source, row.BaseSource, "sources agree");
        }
    }

    Y_UNIT_TEST(BadValueRejectedAtomically) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDatabaseLevelSettings(true);
        const ui64 schemeShard = TTestTxConfig::SchemeShard;

        // store a valid value first
        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(runtime, schemeShard, "MergeByLoadMinUptimeSec=900").Contains("DatabaseSettings"),
            "expected redirect"
        );
        UNIT_ASSERT_VALUES_EQUAL(GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), "MergeByLoadMinUptimeSec").Stored, "900");

        // a bad value in any field rejects the whole change
        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(runtime, schemeShard, "MergeByLoadMinUptimeSec=100&MergeByLoadMinLowLoadDurationSec=-1").Contains("Invalid"),
            "expected rejection"
        );
        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(runtime, schemeShard, "SplitByLoadEnabled=maybe").Contains("Invalid"),
            "expected rejection"
        );
        // out-of-range values must hit the admissible-ranges table (both
        // bounds, and the message must name the field)
        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(runtime, schemeShard, "MaxShardsToMerge=100001").Contains("out of range: MaxShardsToMerge"),
            "expected rejection"
        );
        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(runtime, schemeShard, "MaxShardsToMerge=1").Contains("out of range: MaxShardsToMerge"),
            "expected rejection"
        );
        // a duplicated knob parameter must be rejected before parsing
        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(runtime, schemeShard, "MaxShardsToMerge=8&MaxShardsToMerge=9").Contains("Duplicate"),
            "expected rejection"
        );

        // the previously stored value is intact
        UNIT_ASSERT_VALUES_EQUAL(GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), "MergeByLoadMinUptimeSec").Stored, "900");
    }

    // The mirrored knob names drive the config-field join in
    // ResolveSplitMergeSettings: field order and names must mirror
    // ESplitMergeSetting, and every field must exist in SchemeShardControls.
    Y_UNIT_TEST(SplitMergeSettingsMirrorMapping) {
        const auto* splitDescriptor = NKikimrDatabaseSettings::TSplitMergeSettings::descriptor();
        UNIT_ASSERT_VALUES_EQUAL(splitDescriptor->field_count(), 5);

        const TStringBuf expectedNames[] = {
            "SplitByLoadEnabled",
            "MergeBySizeEnabled",
            "MergeByLoadMinUptimeSec",
            "MergeByLoadMinLowLoadDurationSec",
            "MaxShardsToMerge",
        };
        for (int i = 0; i < splitDescriptor->field_count(); ++i) {
            const auto* field = splitDescriptor->field(i);
            UNIT_ASSERT_VALUES_EQUAL_C(field->number(), i + 1, "field numbers must be dense and start at 1");
            UNIT_ASSERT_VALUES_EQUAL_C(TStringBuf(field->name()), expectedNames[size_t(i)], "mirror order broken at " << i);
        }

        const auto& configSection = NKikimrConfig::TImmediateControlsConfig::TSchemeShardControls::default_instance();
        for (int i = 0; i < splitDescriptor->field_count(); ++i) {
            const auto* configField = configSection.GetDescriptor()->FindFieldByName(splitDescriptor->field(i)->name());
            UNIT_ASSERT_C(configField, "no config field for knob: " << splitDescriptor->field(i)->name());
        }
    }

    // Every SchemeShardControls field must join to a rendered BaseSettings
    // row: a config-sourced value must be observable, never silently unrendered.
    Y_UNIT_TEST(SchemeShardControlsRegistryCoverage) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        const auto page = GetPageHtml(runtime, TTestTxConfig::SchemeShard, "BaseSettings");

        const auto& configSection = NKikimrConfig::TImmediateControlsConfig::TSchemeShardControls::default_instance();
        const auto* descriptor = configSection.GetDescriptor();
        for (int i = 0; i < descriptor->field_count(); ++i) {
            const auto* field = descriptor->field(i);
            UNIT_ASSERT_C(
                page.Contains(TStringBuilder() << ">" << field->name() << "<"),
                "config field not rendered on BaseSettings: " << field->name()
            );
        }
    }

    // The feature-flag registry drives the boot bake, ApplyConsoleConfigs and
    // the DevUI section: every key must be a bool scalar field of TFeatureFlags,
    // names must be unique, exactly one member is boot-only.
    Y_UNIT_TEST(FeatureFlagRegistryMatchesProto) {
        UNIT_ASSERT_C(std::size(NSchemeShard::FeatureFlagRegistry) >= 25, "registry unexpectedly small");

        const auto* descriptor = NKikimrConfig::TFeatureFlags::descriptor();
        size_t bootOnly = 0;
        for (size_t i = 0; i < std::size(NSchemeShard::FeatureFlagRegistry); ++i) {
            const auto& desc = NSchemeShard::FeatureFlagRegistry[i];
            const auto* field = descriptor->FindFieldByName(desc.ConfigName);
            UNIT_ASSERT_C(field, "TFeatureFlags has no field: " << desc.ConfigName);
            UNIT_ASSERT_C(
                !field->is_repeated() && field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_BOOL,
                "TFeatureFlags field is not a bool scalar: " << desc.ConfigName
            );
            for (size_t j = i + 1; j < std::size(NSchemeShard::FeatureFlagRegistry); ++j) {
                UNIT_ASSERT_C(NSchemeShard::FeatureFlagRegistry[j].ConfigName != desc.ConfigName, "duplicate registry name: " << desc.ConfigName);
                UNIT_ASSERT_C(NSchemeShard::FeatureFlagRegistry[j].Member != desc.Member, "duplicate registry member: " << desc.ConfigName);
            }
            bootOnly += desc.BootOnly;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(bootOnly, 1, "exactly one boot-only flag expected");
    }

    // The BaseSettings feature-flags section: every registry flag rendered
    // with its read discipline; boot-only flags marked restart required.
    Y_UNIT_TEST(FeatureFlagsDisciplineOnBaseSettings) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        const auto page = GetPageHtml(runtime, TTestTxConfig::SchemeShard, "BaseSettings");

        UNIT_ASSERT_C(page.Contains("Feature flags:"), "feature flags section missing");

        // exact-cell matches (a prefix would also match the ...Serverless
        // variant); aliased members render under their config field names
        UNIT_ASSERT_C(page.Contains(">EnableBackgroundCompaction<"), "first member missing");
        UNIT_ASSERT_C(page.Contains(">EnableVectorIndexTtl<"), "last member missing");
        UNIT_ASSERT_C(page.Contains(">EnableDataErasure<"), "aliased config name missing (EnableShred member)");
        UNIT_ASSERT_C(page.Contains(">EnableUniqConstraint<"), "aliased config name missing (EnableInitialUniqueIndex member)");

        // the boot-only marking must sit on the EnableOnlineAddUniqueIndex
        // row itself, not just somewhere on the page
        const size_t rowStart = page.find("EnableOnlineAddUniqueIndex");
        UNIT_ASSERT_C(rowStart != TString::npos, "the boot-only flag must be rendered");
        const size_t nextRow = page.find("<tr", rowStart + 1);
        UNIT_ASSERT_C(
            nextRow != TString::npos
                && page.substr(rowStart, nextRow - rowStart).Contains("Boot-only (restart required)"),
            "the boot-only marking must be on the same row"
        );

        // the discipline distribution is pinned: exactly one boot-only flag,
        // the rest live
        size_t bootOnly = 0;
        size_t live = 0;
        size_t pos = page.find("Boot-only (restart required)");
        while (pos != TString::npos) {
            ++bootOnly;
            pos = page.find("Boot-only (restart required)", pos + 1);
        }
        pos = page.find("Live (config reload)");
        while (pos != TString::npos) {
            ++live;
            pos = page.find("Live (config reload)", pos + 1);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(bootOnly, 1, "exactly one boot-only flag expected");
        UNIT_ASSERT_VALUES_EQUAL_C(live, 24, "24 live flags expected");
    }

    // Load-bearing for the CODE source label: a control's default must equal
    // the proto ControlOptions.DefaultValue. Two drift traps are pinned:
    // the hand-written ctor defaults of the ICB-control group structs (they
    // rule between construction and registration, where a divergence would
    // make the two layers disagree), and the generated board controls (the
    // shared controls the wrappers bind to). Member addition is caught by the
    // static_asserts next to the structs; the mirror-mapping UT pins the
    // db-overridable subset of the same fields.
    Y_UNIT_TEST(RegisteredControlsDefaultsMatchProto) {
        const auto checkSection = [](
            const google::protobuf::Descriptor& section,
            const std::pair<TStringBuf, const NKikimr::TControlWrapper*>* wrappers,
            size_t wrapperCount
        ) {
            size_t matched = 0;
            for (size_t i = 0; i < wrapperCount; ++i) {
                const auto& [name, wrapper] = wrappers[i];
                const auto* field = section.FindFieldByName(name);
                UNIT_ASSERT_C(field, "control has no proto field: " << name);
                UNIT_ASSERT_C(
                    field->options().HasExtension(NKikimrConfig::ControlOptions),
                    "proto field without ControlOptions: " << name
                );
                const auto& options = field->options().GetExtension(NKikimrConfig::ControlOptions);
                UNIT_ASSERT_C(options.HasDefaultValue(), "proto field without DefaultValue: " << name);
                UNIT_ASSERT_VALUES_EQUAL_C(
                    i64(wrapper->GetDefault()), i64(options.GetDefaultValue()),
                    "ctor default diverged from the proto default, control: " << name
                );
                ++matched;
            }
            return matched;
        };

        // the group structs with hand-written ctor defaults: every member must
        // be pinned to its proto default
        NSchemeShard::TSplitMergeICBControls splitMerge;
        const std::pair<TStringBuf, const NKikimr::TControlWrapper*> splitMergeWrappers[] = {
            {"SplitMergePartCountLimit", &splitMerge.SplitMergePartCountLimit},
            {"FastSplitSizeThreshold", &splitMerge.FastSplitSizeThreshold},
            {"FastSplitRowCountThreshold", &splitMerge.FastSplitRowCountThreshold},
            {"FastSplitCpuPercentageThreshold", &splitMerge.FastSplitCpuPercentageThreshold},
            {"SplitByLoadEnabled", &splitMerge.SplitByLoadEnabled},
            {"SplitByLoadMaxShardsDefault", &splitMerge.SplitByLoadMaxShardsDefault},
            {"MergeByLoadMinUptimeSec", &splitMerge.MergeByLoadMinUptimeSec},
            {"MergeByLoadMinLowLoadDurationSec", &splitMerge.MergeByLoadMinLowLoadDurationSec},
            {"ForceShardSplitDataSize", &splitMerge.ForceShardSplitDataSize},
            {"DisableForceShardSplit", &splitMerge.DisableForceShardSplit},
            {"EnableSplitMergeFairScheduling", &splitMerge.EnableSplitMergeFairScheduling},
            {"MergeBySizeEnabled", &splitMerge.MergeBySizeEnabled},
            {"MaxShardsToMerge", &splitMerge.MaxShardsToMerge},
            {"SplitMergeInFlightLimit", &splitMerge.SplitMergeInFlightLimit},
        };
        UNIT_ASSERT_VALUES_EQUAL(
            checkSection(
                *NKikimrConfig::TImmediateControlsConfig::TSchemeShardControls::descriptor(),
                splitMergeWrappers, std::size(splitMergeWrappers)
            ),
            std::size(splitMergeWrappers)
        );

        NSchemeShard::TIncrementalRestoreSettings incrementalRestore;
        const std::pair<TStringBuf, const NKikimr::TControlWrapper*> incrementalRestoreWrappers[] = {
            {"MaxIncrementalRestoreTablesInFlight", &incrementalRestore.MaxIncrementalRestoreTablesInFlight},
            {"MaxIncrementalRestoreOverallDurationSeconds", &incrementalRestore.MaxIncrementalRestoreOverallDurationSeconds},
            {"MaxIncrementalRestoreStageDurationSeconds", &incrementalRestore.MaxIncrementalRestoreStageDurationSeconds},
        };
        UNIT_ASSERT_VALUES_EQUAL(
            checkSection(
                *NKikimrConfig::TImmediateControlsConfig::TSchemeShardControls::descriptor(),
                incrementalRestoreWrappers, std::size(incrementalRestoreWrappers)
            ),
            std::size(incrementalRestoreWrappers)
        );

        // the generated board controls the wrappers bind to: every admissible
        // field of the consumed sections must exist as a created control
        // carrying the proto default. A local board is enough (the generated
        // controls are per-instance, the defaults come from the same codegen)
        class TDefaultsTestControlBoard: public NKikimr::TControlBoard {
        public:
            using TControlBoardBase::GetAllAvailableControls;
        };
        TDefaultsTestControlBoard board;
        board.CreateConfigControls(true);
        const auto boardControls = board.GetAllAvailableControls();

        const std::pair<const google::protobuf::Descriptor*, TStringBuf> sections[] = {
            {NKikimrConfig::TImmediateControlsConfig::TSchemeShardControls::descriptor(), "SchemeShardControls."},
            {NKikimrConfig::TImmediateControlsConfig::TBackupControls::TBackupToS3Controls::descriptor(), "BackupControls.S3Controls."},
            {NKikimrConfig::TImmediateControlsConfig::TTabletControls::descriptor(), "TabletControls."},
        };
        for (const auto& [section, prefix] : sections) {
            for (int i = 0; i < section->field_count(); ++i) {
                const auto* field = section->field(i);
                const bool admissible = !field->is_repeated() && (
                    field->type() == google::protobuf::FieldDescriptor::TYPE_UINT64
                    || field->type() == google::protobuf::FieldDescriptor::TYPE_INT64
                );
                if (!admissible) {
                    continue;
                }
                const TString name = TString(prefix) + field->name();
                const auto it = boardControls.find(name);
                UNIT_ASSERT_C(it != boardControls.end(), "control not created on the board: " << name);
                UNIT_ASSERT_C(
                    field->options().HasExtension(NKikimrConfig::ControlOptions)
                        && field->options().GetExtension(NKikimrConfig::ControlOptions).HasDefaultValue(),
                    "proto field without ControlOptions/DefaultValue: " << name
                );
                UNIT_ASSERT_VALUES_EQUAL_C(
                    i64(it->second->GetDefault()),
                    i64(field->options().GetExtension(NKikimrConfig::ControlOptions).GetDefaultValue()),
                    "board default diverged from the proto default, control: " << name
                );
            }
        }
    }

    // Legacy SplitMergeSettings bytes on a non-root SubDomains row are
    // stripped at load in memory only: the row must stay untouched (no
    // persist-back), and the post-load validation must not fire.
    Y_UNIT_TEST(LegacyNonRootDatabaseSettingsStrippedOnLoad) {
        std::vector<std::string> logLines;
        TTestBasicRuntime runtime;
        runtime.SetLogBackend(new Tests::TMemoryLogBackend(logLines));
        TTestEnv env(runtime, TTestEnvOptions().SchemeShardLogPriority(NLog::PRI_WARN));
        runtime.GetAppData().FeatureFlags.SetEnableDatabaseLevelSettings(true);
        ui64 txId = 100;
        const ui64 schemeShard = TTestTxConfig::SchemeShard;

        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(Name: "SUBDOMAIN_0")");
        env.TestWaitNotification(runtime, txId);

        const auto describe = DescribePrivatePath(runtime, "/MyRoot/SUBDOMAIN_0", true, true);
        const ui64 nonRootPathId = describe.GetPathDescription().GetSelf().GetPathId();
        UNIT_ASSERT_C(nonRootPathId != 1, "the subdomain must not be the main subdomain (RootPathId)");

        // a legacy blob with split/merge overrides, planted on the non-root
        // row the way only an old binary could
        NKikimrDatabaseSettings::TDatabaseSettings legacy;
        legacy.MutableSplitMergeSettings()->SetSplitByLoadEnabled(true);
        legacy.MutableSplitMergeSettings()->SetMergeBySizeEnabled(true);
        TString serialized;
        UNIT_ASSERT(legacy.SerializeToString(&serialized));

        TString err;
        // the blob is binary: hex string atom (x"..."), since a quoted atom
        // cannot carry arbitrary bytes
        const TString update = Sprintf(
            R"(
                (
                    (let key '('('PathId (Uint64 '%lu))))
                    (let value '('('DatabaseSettings (String 'x"%s"))))
                    (return (AsList (UpdateRow 'SubDomains key value) ))
                )
            )",
            nonRootPathId,
            HexEncode(serialized).c_str()
        );
        NKikimrMiniKQL::TResult result;
        UNIT_ASSERT_VALUES_EQUAL_C(
            LocalMiniKQL(runtime, schemeShard, update, result, err),
            NKikimrProto::EReplyStatus::OK,
            "injection failed: " << err
        );

        // read the row's DatabaseSettings cell back (no-persist-back comparator)
        const auto readRow = [&](TString& out) {
            const TString select = Sprintf(
                R"(
                    (
                        (let key '('('PathId (Uint64 '%lu))))
                        (let row '( 'DatabaseSettings ))
                        (return (AsList (SetResult 'Row (SelectRow 'SubDomains key row)) ))
                    )
                )",
                nonRootPathId
            );
            NKikimrMiniKQL::TResult selectResult;
            UNIT_ASSERT_VALUES_EQUAL_C(
                LocalMiniKQL(runtime, schemeShard, select, selectResult, err),
                NKikimrProto::EReplyStatus::OK,
                "select failed: " << err
            );
            UNIT_ASSERT_C(
                selectResult.SerializeToString(&out)
                    && selectResult.ByteSize() > 0,
                "injected row not found by select"
            );
        };

        TString before;
        readRow(before);

        // the next boot must strip the split/merge settings in memory;
        // the post-load Y_DEBUG_ABORT_UNLESS would fail the test otherwise
        RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());

        // the strip BRANCH is observable in release builds too — the WARN
        // fires per boot while the legacy bytes are on disk. (The Clear call
        // itself is pinned by the post-load Y_DEBUG_ABORT_UNLESS in debug
        // only: no release render reads a non-root subdomain's in-memory
        // settings.) Counted loosely: the WARN is delivered asynchronously.
        const auto countStripWarns = [&] {
            size_t stripped = 0;
            for (const auto& line : logLines) {
                if (line.find("non-root subdomain row are stripped on load") != std::string::npos) {
                    ++stripped;
                }
            }
            return stripped;
        };
        UNIT_ASSERT_C(countStripWarns() >= 1, "the strip WARN must fire on the first reboot");

        // the settings pages render fine (no in-memory split/merge settings
        // for the subdomain)
        UNIT_ASSERT_C(GetDatabaseSettingsHtml(runtime, schemeShard).Contains("SplitByLoadEnabled"), "editor page");
        UNIT_ASSERT_C(GetPageHtml(runtime, schemeShard, "SubDomainsSettings").Contains("SUBDOMAIN_0"), "subdomains page");

        // strip-on-load only: the legacy bytes are still on disk, so this
        // reboot strips again without persisting anything
        RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());
        UNIT_ASSERT_C(countStripWarns() >= 2, "the strip must be idempotent and re-logged on the second reboot");

        // ...and the row is provably untouched
        TString after;
        readRow(after);
        UNIT_ASSERT_VALUES_EQUAL_C(after, before, "no-persist-back violated: the legacy bytes changed");
    }

    // Base-source labeling with CONFIG: a config value credits the layer
    // below only while the control carries the same value; a differing ICB
    // value wins by definition. Delivered via TEvConfigNotificationRequest.
    Y_UNIT_TEST(ConfigLabeling) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDatabaseLevelSettings(true);
        const ui64 schemeShard = TTestTxConfig::SchemeShard;

        // wait for the expected base/source pair (control changes reach the
        // shared wrappers asynchronously)
        const auto waitRow = [&](TStringBuf base, TStringBuf source) {
            for (size_t i = 0; i < 100; ++i) {
                const auto row = GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), "MergeByLoadMinUptimeSec");
                if (row.Base == base && row.BaseSource == source) {
                    return row;
                }
                runtime.SimulateSleep(TDuration::MilliSeconds(100));
            }
            UNIT_ASSERT_C(false, TStringBuilder()
                << "expected base=" << base << " source=" << source
                << ", got: " << GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), "MergeByLoadMinUptimeSec").Base
            );
            return GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), "MergeByLoadMinUptimeSec");
        };

        const auto deliverConfig = [&](bool withKnob) {
            auto ev = new NConsole::TEvConsole::TEvConfigNotificationRequest();
            if (withKnob) {
                ev->Record.MutableConfig()->MutableImmediateControlsConfig()
                    ->MutableSchemeShardControls()->SetMergeByLoadMinUptimeSec(777);
            }
            ForwardToTablet(runtime, schemeShard, runtime.AllocateEdgeActor(), ev);
        };

        // pristine: no config, control at its default -> CODE
        {
            const auto row = GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), "MergeByLoadMinUptimeSec");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Base, "600", "compiled-in default");
            UNIT_ASSERT_VALUES_EQUAL_C(row.BaseSource, "CODE", "pristine source");
        }

        // config delivered, but the control still holds its default: the
        // base stays CODE (config alone cannot move the control)
        deliverConfig(true);
        {
            const auto row = GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), "MergeByLoadMinUptimeSec");
            UNIT_ASSERT_VALUES_EQUAL(row.Base, "600");
            UNIT_ASSERT_VALUES_EQUAL_C(row.BaseSource, "CODE", "config alone cannot move the control");
        }

        // the control takes the config value: the equal value is credited to
        // the config -> CONFIG (the columns fresh-resolve at render time)
        TControlBoard::SetValue(777, runtime.GetAppData().Icb->SchemeShardControls.MergeByLoadMinUptimeSec);
        PostChangeDatabaseSettings(runtime, schemeShard);
        {
            const auto row = waitRow("777", "CONFIG");
            UNIT_ASSERT_VALUES_EQUAL(row.Effective, "777");
            UNIT_ASSERT_VALUES_EQUAL(row.Source, "CONFIG"); // stored is empty: base wins
        }

        // ICB set directly on the node beats the config by definition -> ICB
        TControlBoard::SetValue(999, runtime.GetAppData().Icb->SchemeShardControls.MergeByLoadMinUptimeSec);
        PostChangeDatabaseSettings(runtime, schemeShard);
        waitRow("999", "ICB");

        // config deletion of the field: nothing below changes, still ICB
        deliverConfig(false);
        waitRow("999", "ICB");

        // the dedicated branch: a delivered SchemeShardConfig value on the
        // BaseSettings page is labeled CONFIG_DATABASE — the root database
        // owns its nodes, so a database-scoped redefinition is its own
        {
            auto ev = new NConsole::TEvConsole::TEvConfigNotificationRequest();
            ev->Record.MutableConfig()->MutableSchemeShardConfig()->SetStatsBatchTimeoutMs(555);
            ForwardToTablet(runtime, schemeShard, runtime.AllocateEdgeActor(), ev);
        }
        {
            const auto page = GetPageHtml(runtime, schemeShard, "BaseSettings");
            UNIT_ASSERT_C(page.Contains(">StatsBatchTimeoutMs<"), "the delivered config field is not rendered");
            UNIT_ASSERT_C(
                page.Contains(ToString(ESplitMergeSettingSource::CONFIG_DATABASE)),
                "the delivered config value must be labeled CONFIG_DATABASE"
            );
        }

        // the UT root database owns its nodes (not serverless): no serverless
        // marking, the dedicated CONFIG_DATABASE labeling applies
        UNIT_ASSERT_C(
            !GetDatabaseSettingsHtml(runtime, schemeShard).Contains("serverless database"),
            "the root database must not be marked serverless"
        );
    }

    // Dark-launch reversibility: the feature flag gates the override layer
    // only — turning it off makes the stored overrides inert (the banner says
    // so, effective values fall back to the base), turning it back on
    // re-applies them. The flag is node-level state (AppData), so the test
    // flips it directly.
    Y_UNIT_TEST(FeatureFlagGatesStoredOverrides) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions());
        runtime.GetAppData().FeatureFlags.SetEnableDatabaseLevelSettings(true);
        const ui64 schemeShard = TTestTxConfig::SchemeShard;

        UNIT_ASSERT_C(
            PostChangeDatabaseSettings(runtime, schemeShard, "SplitByLoadEnabled=0").Contains("DatabaseSettings"),
            "expected redirect"
        );
        {
            const auto row = GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), "SplitByLoadEnabled");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Effective, "0", "override in force");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Source, "DATABASE", "override source");
            UNIT_ASSERT_C(!GetDatabaseSettingsHtml(runtime, schemeShard).Contains("feature flag is off"), "no banner expected");
        }

        // the flag goes off: the stored override goes inert, the page says why
        runtime.GetAppData().FeatureFlags.SetEnableDatabaseLevelSettings(false);
        {
            const auto row = GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), "SplitByLoadEnabled");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Effective, "1", "the override is inert, base value in force");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Source, "CODE", "pristine base source");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Stored, "0", "the override is kept");
            UNIT_ASSERT_C(
                GetDatabaseSettingsHtml(runtime, schemeShard).Contains("feature flag is off"),
                "the flag-off banner must appear while overrides are stored"
            );
        }

        // the flag goes back on: the override re-applies, the banner is gone
        runtime.GetAppData().FeatureFlags.SetEnableDatabaseLevelSettings(true);
        {
            const auto row = GetKnobRow(GetDatabaseSettingsHtml(runtime, schemeShard), "SplitByLoadEnabled");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Effective, "0", "the override re-applies");
            UNIT_ASSERT_VALUES_EQUAL_C(row.Source, "DATABASE", "override source");
            UNIT_ASSERT_C(
                !GetDatabaseSettingsHtml(runtime, schemeShard).Contains("feature flag is off"),
                "the banner must disappear"
            );
        }
    }

    // A FeatureFlagsItem delivery is a complete snapshot, not a patch: every
    // flag the snapshot reassigns must produce a NOTICE in the schemeshard log.
    Y_UNIT_TEST(FeatureFlagSnapshotChangeIsLogged) {
        std::vector<std::string> logLines;
        TTestBasicRuntime runtime;
        runtime.SetLogBackend(new Tests::TMemoryLogBackend(logLines));
        TTestEnv env(runtime, TTestEnvOptions().SchemeShardLogPriority(NLog::PRI_NOTICE));
        const ui64 schemeShard = TTestTxConfig::SchemeShard;

        auto ev = new NConsole::TEvConsole::TEvConfigNotificationRequest();
        // both flags have a false compiled-in default: enabling them in the
        // snapshot is a change (a true-default flag would log nothing)
        ev->Record.MutableConfig()->MutableFeatureFlags()->SetEnableDataErasure(true);
        ev->Record.MutableConfig()->MutableFeatureFlags()->SetEnableRebuildIndex(true);
        ForwardToTablet(runtime, schemeShard, runtime.AllocateEdgeActor(), ev);

        runtime.WaitFor(
            "feature flag change NOTICEs",
            [&] {
                size_t changed = 0;
                for (const auto& line : logLines) {
                    if (line.find("ApplyConsoleConfigs: feature flag has been changed") != std::string::npos
                        && line.find("EnableDataErasure") != std::string::npos) {
                        ++changed;
                    }
                }
                return changed > 0;
            },
            TDuration::Seconds(10)
        );

        // both delivered flags must produce NOTICEs carrying old and new
        // values. The total count is deliberately not pinned: an unset
        // true-default flag resolves to its proto default in the snapshot, so
        // a test env that moves any live registry flag off its proto default
        // legitimately adds a third NOTICE.
        size_t erasureChanged = 0;
        size_t rebuildChanged = 0;
        bool shredValues = false;
        for (const auto& line : logLines) {
            if (line.find("ApplyConsoleConfigs: feature flag has been changed") == std::string::npos) {
                continue;
            }
            Cerr << "FLAG CHANGE LINE: " << line << Endl;
            if (line.find("flag=EnableDataErasure") != std::string::npos) {
                ++erasureChanged;
                if (line.find("newValue=true oldValue=false") != std::string::npos) {
                    shredValues = true;
                }
            }
            if (line.find("flag=EnableRebuildIndex") != std::string::npos) {
                ++rebuildChanged;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL_C(erasureChanged, 1, "exactly one EnableDataErasure NOTICE expected");
        UNIT_ASSERT_VALUES_EQUAL_C(rebuildChanged, 1, "exactly one EnableRebuildIndex NOTICE expected");
        UNIT_ASSERT_C(shredValues, "the NOTICE must carry the old and new values");
    }
}
