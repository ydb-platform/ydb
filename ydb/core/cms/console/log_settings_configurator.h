#pragma once
#include "defs.h"

namespace NKikimrConfig {
    class TLogConfig;
}

namespace NKikimr::NConsole {

void ApplyLogSinkSettings(const NKikimrConfig::TLogConfig &config, NLog::TSettings &logSettings);

/**
 * Log Settings Configurator is used to track log config changes and adjust current
 * log setting appropriately.
 */
IActor *CreateLogSettingsConfigurator();

IActor *CreateLogSettingsConfigurator(const TString &pathToConfigCacheFile);

} // namespace NKikimr::NConsole
