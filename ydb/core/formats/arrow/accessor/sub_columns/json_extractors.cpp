#include "json_extractors.h"

#include <util/charset/utf8.h>
#include <util/string/split.h>
#include <util/string/vector.h>
#include <yql/essentials/types/binary_json/format.h>
#include <yql/essentials/types/binary_json/read.h>
#include <yql/essentials/types/binary_json/write.h>

#include <math.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

TConclusionStatus TArrayExtractor::DoFill(TDataBuilder& dataBuilder, std::deque<std::unique_ptr<IJsonObjectExtractor>>& iterators) {
    ui32 idx = 0;
    while (Iterator.HasNext()) {
        auto value = Iterator.Next();
        const TStringBuf key = dataBuilder.AddKeyOwn(GetPrefix(), "[" + std::to_string(idx++) + "]");
        auto conclusion = AddDataToBuilder(dataBuilder, iterators, key, value);
        if (conclusion.IsFail()) {
            return conclusion;
        }
    }
    return TConclusionStatus::Success();
}

TConclusionStatus TKVExtractor::DoFill(TDataBuilder& dataBuilder, std::deque<std::unique_ptr<IJsonObjectExtractor>>& iterators) {
    while (Iterator.HasNext()) {
        auto [jsonKey, value] = Iterator.Next();
        if (jsonKey.GetType() != NBinaryJson::EEntryType::String) {
            continue;
        }

        const TStringBuf key = dataBuilder.AddKey(GetPrefix(), jsonKey.GetString());
        if (!IsUtf(key)) {
            return TConclusionStatus::Fail("JSON key is not utf8");
        }
        if (key.Contains('\0')) {
            return TConclusionStatus::Fail("JSON key contains null character");
        }

        auto conclusion = AddDataToBuilder(dataBuilder, iterators, key, value);
        if (conclusion.IsFail()) {
            return conclusion;
        }
    }
    return TConclusionStatus::Success();
}

TConclusionStatus IJsonObjectExtractor::AddDataToBuilder(TDataBuilder& dataBuilder,
    std::deque<std::unique_ptr<IJsonObjectExtractor>>& iterators, const TStringBuf key, const NBinaryJson::TEntryCursor& value) const {
    std::variant<NBinaryJson::TBinaryJson, TString> res;
    bool addRes = true;

    if (value.GetType() == NBinaryJson::EEntryType::Container) {
        auto container = value.GetContainer();
        if (ScanDepth == 1 || container.GetType() == NBinaryJson::EContainerType::Array) {
            res = NBinaryJson::SerializeToBinaryJson(value);
        } else if (container.GetType() == NBinaryJson::EContainerType::Object) {
            auto containerIt = container.GetObjectIterator();
            if (!containerIt.HasNext()) {
                res = NBinaryJson::SerializeToBinaryJson("{}");
            } else {
                iterators.emplace_back(std::make_unique<TKVExtractor>(containerIt, key, ScanDepth ? ScanDepth - 1 : 0));
                addRes = false;
            }
        } else {
            return TConclusionStatus::Fail("unexpected top value scalar in container iterator");
        }
    } else {
        res = NBinaryJson::SerializeToBinaryJson(value);
    }

    if (addRes) {
        if (const TString* val = std::get_if<TString>(&res)) {
            return TConclusionStatus::Fail(*val);
        } else if (const NBinaryJson::TBinaryJson* resBinaryJson = std::get_if<NBinaryJson::TBinaryJson>(&res)) {
            dataBuilder.AddKV(key, *resBinaryJson);
        } else {
            return TConclusionStatus::Fail("undefined case for binary json construction");
        }
    }

    return TConclusionStatus::Success();
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
