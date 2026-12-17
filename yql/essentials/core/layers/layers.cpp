#include "layers.h"

#include <util/generic/hash_set.h>

#include <functional>
#include <numeric>

namespace {

using namespace NYql::NLayers;

class TDummyRemoteLayerProvider: public IRemoteLayerProvider {
public:
    explicit TDummyRemoteLayerProvider(TString errorMessage)
        : ErrorMessage_(std::move(errorMessage))
    {
    }

    NThreading::TFuture<TLayerInfo> GetLayerInfo(const TMaybe<TString>&, const TString&) const override {
        return NThreading::MakeErrorFuture<TLayerInfo>(std::make_exception_ptr(yexception() << ErrorMessage_));
    }

private:
    TString ErrorMessage_;
};
} // namespace

namespace NYql::NLayers {

TMaybe<TVector<TLocations>> RemoveDuplicates(const TVector<std::pair<TKey, const TLayerInfo*>>& layers, TStringBuf system, const TString& cluster, TExprContext& ctx) {
    if (layers.empty()) {
        ctx.AddError(NYql::TIssue("No layers passed to RemoveDuplicates"));
        return {};
    }
    // transitive closure
    // [[1, 2], [3, 4], [2, 3]] => [[1, 2, 2, 3, 3, 4]] (in one layer info locations can contain duplicates,
    // but all locations inside one layer info are equivalent)
    TVector<size_t> DSU(layers.size());
    std::iota(DSU.begin(), DSU.end(), 0);
    std::function<size_t(size_t)> getParent = [&](size_t v) {
        return DSU[v] = (DSU[v] == v ? v : getParent(DSU[v]));
    };
    // N*Log(N), can make O(N*ackermann_function^{-1}(N)) when tracking component sizes
    auto unite = [&](size_t a, size_t b) {
        DSU[getParent(b)] = a;
    };

    THashMap<TString, size_t> firstAppearAt;
    THashSet<TString> baseLayerPaths;
    for (size_t i = 0; i < layers.size(); ++i) {
        auto& layer = layers[i];
        bool exists = false;
        for (auto& loc : layer.second->Locations) {
            if (loc.System != system || loc.Cluster != cluster) {
                continue;
            }
            exists = true;
            if (!layers[i].second->Parent) {
                baseLayerPaths.emplace(loc.Path);
            }
            auto [it, emplaced] = firstAppearAt.emplace(loc.Path, i);
            if (getParent(i) != getParent(it->second)) {
                unite(it->second, i);
            }
        }
        if (!exists) {
            ctx.AddError(NYql::TIssue(TStringBuilder() << "No location found for layer=" << layers[i].first.ToString() << ", system=" << system << ", cluster=" << cluster));
            return {};
        }
    }
    THashMap<size_t, size_t> present;
    TVector<TLocations> result;
    for (size_t i = 0; i < layers.size(); ++i) {
        auto [it, emplaced] = present.emplace(getParent(i), result.size());
        if (emplaced) {
            if (i && !layers[i].second->Parent) {
                TStringBuilder err;
                err << "Found base layer, that differs from another base layer (there are no common paths). Choises [";
                for (auto& loc : layers[i].second->Locations) {
                    if (loc.System != system || loc.Cluster != cluster) {
                        continue;
                    }
                    err << loc.Path.Quote();
                    break;
                }
                err << ", " << result.front().front().Path.Quote() << "]";
                ctx.AddError(NYql::TIssue(err));
                return {};
            }
            result.emplace_back();
        }
        for (auto& loc : layers[i].second->Locations) {
            if (loc.System != system || loc.Cluster != cluster) {
                continue;
            }
            result[it->second].emplace_back(loc);
        }
    }
    return result;
}

IRemoteLayerProviderPtr MakeDummyRemoteLayerProvider(TString errorMessage) {
    return MakeIntrusive<TDummyRemoteLayerProvider>(std::move(errorMessage));
}

} // namespace NYql::NLayers
