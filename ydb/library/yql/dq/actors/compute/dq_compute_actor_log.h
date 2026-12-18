#pragma once
#include <ydb/library/services/services.pb.h>

#if defined CA_LOG_D || defined CA_LOG_I || defined CA_LOG_E || defined CA_LOG_C
#   error log macro definition clash
#endif

#define CA_LOG_T(s)                                         \
    YDB_LOG_TRACE_COMP(NKikimrServices::KQP_COMPUTE, "",    \
        {"logPrefix", this->LogPrefix},                     \
        {"s", TStringBuilder() << s})
#define CA_LOG_D(s)                                         \
    YDB_LOG_DEBUG_COMP(NKikimrServices::KQP_COMPUTE, "",    \
        {"logPrefix", this->LogPrefix},                     \
        {"s", TStringBuilder() << s})
#define CA_LOG_I(s)                                         \
    YDB_LOG_INFO_COMP(NKikimrServices::KQP_COMPUTE, "",     \
        {"logPrefix", this->LogPrefix},                     \
        {"s", TStringBuilder() << s})
#define CA_LOG_W(s)                                         \
    YDB_LOG_WARN_COMP(NKikimrServices::KQP_COMPUTE, "",     \
        {"logPrefix", this->LogPrefix},                     \
        {"s", TStringBuilder() << s})
#define CA_LOG_N(s)                                         \
    YDB_LOG_NOTICE_COMP(NKikimrServices::KQP_COMPUTE, "",   \
        {"logPrefix", this->LogPrefix},                     \
        {"s", TStringBuilder() << s})
#define CA_LOG_E(s)                                         \
    YDB_LOG_ERROR_COMP(NKikimrServices::KQP_COMPUTE, "",    \
        {"logPrefix", this->LogPrefix},                     \
        {"s", TStringBuilder() << s})
#define CA_LOG_C(s)                                         \
    YDB_LOG_CRIT_COMP(NKikimrServices::KQP_COMPUTE, "",     \
        {"logPrefix", this->LogPrefix},                     \
        {"s", TStringBuilder() << s})
#define CA_LOG(prio, s)                                     \
    YDB_LOG_COMP(prio, NKikimrServices::KQP_COMPUTE, "",    \
        {"logPrefix", this->LogPrefix},                     \
        {"s", TStringBuilder() << s})

