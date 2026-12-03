#pragma once

#include "classifier.h"

namespace NKikimr::NWorkloadManager {

struct TBulkUpsertContext {
    TString PoolId;
    TString AppName;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TString TablePath;
};

std::shared_ptr<IClassifier> CreateBulkUpsertClassifier(
    TResourcePoolMapPtr resourcePoolMap, const TString& databaseId, TBulkUpsertContext context);

}   // namespace NKikimr::NWorkloadManager
