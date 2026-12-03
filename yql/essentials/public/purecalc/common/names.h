#pragma once

#include <util/generic/fwd.h>
#include <yql/essentials/public/purecalc/interface/arrow.h>

namespace NYql::NPureCalc {
extern const TStringBuf PurecalcSysColumnsPrefix;
extern const TStringBuf PurecalcSysColumnTablePath;

extern const TStringBuf PurecalcDefaultCluster;
extern const TStringBuf PurecalcDefaultService;

extern const TStringBuf PurecalcInputCallableName;
extern const TStringBuf PurecalcInputTablePrefix;

extern const TStringBuf PurecalcBlockInputCallableName;

extern const TStringBuf PurecalcUdfModulePrefix;
} // namespace NYql::NPureCalc
