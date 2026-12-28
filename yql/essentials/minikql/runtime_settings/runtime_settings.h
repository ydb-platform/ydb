#pragma once

#include <yql/essentials/providers/common/config/yql_setting.h>

#include <util/datetime/base.h>
#include <util/generic/map.h>
#include <util/generic/ptr.h>
#include <util/generic/set.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <utility>

namespace NYql {

using TUdfModuleSet = TSet<TString>;

enum class EDatumValidationMode {
    None,
    Cheap,
    Expensive,
};

constexpr EDatumValidationMode DefaultDatumValidationMode = EDatumValidationMode::None;

constexpr EDatumValidationMode DefaultDatumTestValidationMode = EDatumValidationMode::Cheap;

template <typename TType>
class TRuntimeSetting {
public:
    using TConfSetting = NYql::NCommon::TConfSetting<TType, NYql::NCommon::EConfSettingType::Static>;

    explicit TRuntimeSetting(TType value)
        : DefaultValue_(std::move(value))
    {
    }

    const TType& Get() const {
        return Setting_.Get().GetOrElse(DefaultValue_);
    }

    bool IsSet() const {
        return Setting_.Get().Defined();
    }

    void Set(const TType& value) {
        Setting_ = value;
    }

private:
    friend class TRuntimeSettingsConfiguration;

    TConfSetting Setting_;
    TType DefaultValue_;
};

namespace NPrivate {

struct TRuntimeHostSettings {
    TRuntimeSetting<EDatumValidationMode> DatumValidation{DefaultDatumValidationMode};
    // Noop feature.
    // Used for testing only.
    TRuntimeSetting<bool> TestHostSetting{false};
    // UDF call profiling (YQL-21019).
    TRuntimeSetting<bool> UdfProfileEnable{false};
    TRuntimeSetting<TDuration> UdfProfileMinTimeUs{TDuration::MicroSeconds(1000)};
    TRuntimeSetting<ui64> UdfProfileGraceCount{10};
    TRuntimeSetting<TUdfModuleSet> UdfProfileExcludeModules{{}};
    TRuntimeSetting<ui32> UdfProfileHLLPrecision{14};
    TRuntimeSetting<bool> FixedSwitchBehavior{false};
};

} // namespace NPrivate

struct TRuntimeSettings: public NPrivate::TRuntimeHostSettings {
    using TPtr = TSharedPtr<TRuntimeSettings, TAtomicCounter>;
    using TConstPtr = TSharedPtr<const TRuntimeSettings, TAtomicCounter>;

    TRuntimeSettings();
    virtual ~TRuntimeSettings();

    using TUdfSettings = TMap<TString, TString>;

    TStringBuf GetUdfSetting(TStringBuf module, TStringBuf settingName) const {
        const auto moduleIt = ModuleToSettings_.find(module);
        if (moduleIt == ModuleToSettings_.end()) {
            return TStringBuf{};
        }
        const auto settingIt = moduleIt->second.find(settingName);
        if (settingIt == moduleIt->second.end()) {
            return TStringBuf{};
        }
        return settingIt->second;
    }

    void SetUdfSetting(const TString& module, const TString& settingName, const TString& value) {
        ModuleToSettings_[module][settingName] = value;
    }

    const TMap<TString, TUdfSettings>& GetUdfSettings() const {
        return ModuleToSettings_;
    }

private:
    TMap<TString, TUdfSettings> ModuleToSettings_;
};

TRuntimeSettings::TConstPtr MakeRuntimeSettings(auto&&... args) {
    return MakeShared<const TRuntimeSettings, TAtomicCounter>(std::forward<decltype(args)>(args)...);
}

TRuntimeSettings::TPtr MakeRuntimeSettingsMutable(auto&&... args) {
    return MakeShared<TRuntimeSettings, TAtomicCounter>(std::forward<decltype(args)>(args)...);
}

} // namespace NYql

template <>
void Out<NYql::EDatumValidationMode>(IOutputStream& out, NYql::EDatumValidationMode value);
