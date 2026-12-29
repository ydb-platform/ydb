#include "db_queries_maker.h"

#include "queries.h"

namespace NKikimr::NSQS {

    TString TDbQueriesMaker::FillQuery(const char* query) const {
        return Sprintf(
            query,
            Root_.c_str(),
            QueueTablesFolder_.c_str(),
            QueueName_.c_str(),
            GetAttrKeys()
        );
    }

    TString TDbQueriesMaker::operator() (EQueryId id) const {
        return FillQuery(GetQueryById(id));
    }

    TString TDbQueriesMaker::GetMatchQueueAttributesQuery() const {
        return FillQuery(MatchQueueAttributesQuery);
    }

} // namespace NKikimr::NSQS
