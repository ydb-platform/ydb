#pragma once

#include "idx_test.h"

#include <functional>

namespace NIdxTest::NDetail {

using TColumns = std::vector<std::string>;
using TRow = std::vector<NYdb::TValue>;
using TConsumeRow = std::function<void(const TRow&)>;
using TReadRows = std::function<void(const TString&, const TColumns&, const TConsumeRow&)>;

// The reader delivers rows synchronously, in the requested column order.
void CheckIndexes(const TString& tableName, const NYdb::NTable::TTableDescription& description,
                  IChecker::EIndexScope scope, const TReadRows& read);

} // namespace NIdxTest::NDetail
