#pragma once

#include <ydb/core/kqp/common/kqp.h>

#include <util/generic/vector.h>

#include <memory>

namespace NKikimr::NKqp::NTest {

class TTestQueryReplayBackend : public IQueryReplayBackend {
public:
    explicit TTestQueryReplayBackend(std::shared_ptr<TVector<TString>> collected)
        : Collected(std::move(collected))
    {}

    void Collect(const TString& queryData) override {
        Collected->push_back(queryData);
    }

    void UpdateConfig(const NKikimrConfig::TTableServiceConfig&) override {
    }

    bool IsNull() override {
        return false;
    }

private:
    std::shared_ptr<TVector<TString>> Collected;
};

class TTestQueryReplayBackendFactory : public IQueryReplayBackendFactory {
public:
    explicit TTestQueryReplayBackendFactory(std::shared_ptr<TVector<TString>> collected)
        : Collected(std::move(collected))
    {}

    IQueryReplayBackend* Create(
        const NKikimrConfig::TTableServiceConfig&,
        TIntrusivePtr<TKqpCounters>) override
    {
        return new TTestQueryReplayBackend(Collected);
    }

private:
    std::shared_ptr<TVector<TString>> Collected;
};

} // namespace NKikimr::NKqp::NTest
