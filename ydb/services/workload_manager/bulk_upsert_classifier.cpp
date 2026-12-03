#include "bulk_upsert_classifier.h"
#include "classifier_base.h"

namespace NKikimr::NWorkloadManager {

class TBulkUpsertClassifier: public IClassifier, private TClassifierBase {
public:
    TBulkUpsertClassifier(TResourcePoolMapPtr resourcePoolMap, const TString& databaseId, TBulkUpsertContext context)
        : TClassifierBase(std::move(resourcePoolMap), databaseId,
              {
                  .PoolId = std::move(context.PoolId),
                  .AppName = std::move(context.AppName),
                  .UserToken = std::move(context.UserToken),
              })
    {
    }

    TClassifyResult Classify() override {
        if (!Context.PoolId) {
            return TBypass{};
        }

        TClassifyResult result;
        TryResolve(Context.PoolId, result, TResolver::Direct());
        return result;
    }
};

std::shared_ptr<IClassifier> CreateBulkUpsertClassifier(
    TResourcePoolMapPtr resourcePoolMap, const TString& databaseId, TBulkUpsertContext context) {
    return std::make_shared<TBulkUpsertClassifier>(std::move(resourcePoolMap), databaseId, std::move(context));
}

}   // namespace NKikimr::NWorkloadManager
