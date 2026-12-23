#pragma once
#include "abstract.h"
#include "original.h"
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NSSA {

class TReserveMemoryProcessor: public IResourceProcessor {
private:
    using TBase = IResourceProcessor;

    THashMap<ui32, IDataSource::TDataAddress> DataAddresses;
    THashMap<ui32, IDataSource::TFetchIndexContext> IndexContext;
    std::shared_ptr<IMemoryCalculationPolicy> Policy;

    virtual NJson::TJsonValue DoDebugJson() const override {
        NJson::TJsonValue result = NJson::JSON_MAP;
        if (DataAddresses.size()) {
            auto& arrAddr = result.InsertValue("data", NJson::JSON_ARRAY);
            for (auto&& i : DataAddresses) {
                arrAddr.AppendValue(i.second.DebugJson());
            }
        }
        if (IndexContext.size()) {
            auto& indexesArr = result.InsertValue("indexes", NJson::JSON_ARRAY);
            for (auto&& i : IndexContext) {
                indexesArr.AppendValue(i.second.DebugJson());
            }
        }
        return result;
    }

    virtual TConclusion<TExecutionResult> DoExecute(const TProcessorContext& context, const TExecutionNodeContext& /*nodeContext*/) const override {
        return context.GetDataSource().StartReserveMemory(context, DataAddresses, IndexContext, Policy);
    }

    virtual bool IsAggregation() const override {
        return false;
    }

    virtual ui64 DoGetWeight() const override {
        return 0;
    }

public:
    TReserveMemoryProcessor(const TOriginalColumnDataProcessor& original, const std::shared_ptr<IMemoryCalculationPolicy>& policy)
        : TBase({}, {}, EProcessorType::ReserveMemory)
        , DataAddresses(original.GetDataAddresses())
        , IndexContext(original.GetIndexContext())
        , Policy(policy)
    {
        YDB_LOG_VERIFY_OR_THROW(policy);
    }
};

}   // namespace NKikimr::NArrow::NSSA
