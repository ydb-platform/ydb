#include "dq_operator_memory_quota.h"

#include <util/system/tls.h>
#include <util/system/yassert.h>

#include <utility>

namespace NYql::NDq {

namespace {

Y_POD_STATIC_THREAD(IDqOperatorMemoryQuota*) TlsOperatorMemoryQuota;

struct TArrowQuotaBinding {
    std::shared_ptr<IMemoryQuotaManager> Manager;
    const IDqOperatorMemoryQuota* Owner = nullptr;
};

thread_local TArrowQuotaBinding TlsArrowMemoryQuota;

} // namespace

IDqOperatorMemoryQuota* GetDqOperatorMemoryQuota() {
    return TlsOperatorMemoryQuota;
}

void UnbindDqOperatorMemoryQuota(const IDqOperatorMemoryQuota* quota) {
    if (TlsOperatorMemoryQuota == quota) {
        TlsOperatorMemoryQuota = nullptr;
    }
}

TDqOperatorMemoryQuotaScope::TDqOperatorMemoryQuotaScope(IDqOperatorMemoryQuota* quota) {
    // One scope per execution, opened by the owner of the computation graph. A nested scope would have to
    // restore the outer binding on exit, and UnbindDqOperatorMemoryQuota cannot reach a saved value: a quota
    // torn down inside the inner scope would come back as a dangling pointer.
    Y_ABORT_UNLESS(!TlsOperatorMemoryQuota, "operator memory quota scopes must not nest");
    TlsOperatorMemoryQuota = quota;
}

TDqOperatorMemoryQuotaScope::~TDqOperatorMemoryQuotaScope() {
    TlsOperatorMemoryQuota = nullptr;
}

const std::shared_ptr<IMemoryQuotaManager>& GetDqArrowMemoryQuota() {
    return TlsArrowMemoryQuota.Manager;
}

void UnbindDqArrowMemoryQuota(const IDqOperatorMemoryQuota* owner) {
    if (TlsArrowMemoryQuota.Owner == owner) {
        TlsArrowMemoryQuota = {};
    }
}

TDqArrowMemoryQuotaScope::TDqArrowMemoryQuotaScope(std::shared_ptr<IMemoryQuotaManager> manager, const IDqOperatorMemoryQuota* owner) {
    Y_ABORT_UNLESS(!TlsArrowMemoryQuota.Manager, "Arrow memory quota scopes must not nest");
    TlsArrowMemoryQuota = {std::move(manager), owner};
}

TDqArrowMemoryQuotaScope::~TDqArrowMemoryQuotaScope() {
    TlsArrowMemoryQuota = {};
}

} // namespace NYql::NDq
