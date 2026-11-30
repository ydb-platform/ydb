#pragma once

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <memory>

namespace NKikimr::NKqp {

struct TPoolPlanTemplate {
    TString Graph;
    TVector<TString> Schemas;

    size_t ByteSize() const {
        size_t bytes = Graph.size();
        for (const auto& schema : Schemas) {
            bytes += schema.size();
        }
        return bytes;
    }
};

// Один экземпляр на компиляцию. Опубликованный шаблон доступен только для чтения.
struct TPoolPlanRequest {
    TVector<TString> Paths;
    std::shared_ptr<const TPoolPlanTemplate> Candidate;
    std::shared_ptr<const TPoolPlanTemplate> Captured;
    bool Reused = false;
};

} // namespace NKikimr::NKqp
