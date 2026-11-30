#pragma once

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NKqp {

// Слоты относятся к одному запросу. Два чтения одного пути используют один слот.
struct TPoolPlanKey {
    TString Text;
    TVector<TString> Paths;
};

std::optional<TPoolPlanKey> ExtractPoolPlanKey(const TString& query);

} // namespace NKikimr::NKqp
