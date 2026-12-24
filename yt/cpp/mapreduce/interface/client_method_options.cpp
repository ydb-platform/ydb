#include "client_method_options.h"

#include "config.h"
#include "tvm.h"

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

template <typename T>
static void MergeMaybe(TMaybe<T>& origin, const TMaybe<T>& patch)
{
    if (patch) {
        origin = patch;
    }
}

void TFormatHints::Merge(const TFormatHints& patch)
{
    if (patch.SkipNullValuesForTNode_) {
        SkipNullValuesForTNode(true);
    }
    MergeMaybe(EnableStringToAllConversion_, patch.EnableStringToAllConversion_);
    MergeMaybe(EnableAllToStringConversion_, patch.EnableAllToStringConversion_);
    MergeMaybe(EnableIntegralTypeConversion_, patch.EnableIntegralTypeConversion_);
    MergeMaybe(EnableIntegralToDoubleConversion_, patch.EnableIntegralToDoubleConversion_);
    MergeMaybe(EnableTypeConversion_, patch.EnableTypeConversion_);
    MergeMaybe(ComplexTypeMode_, patch.ComplexTypeMode_);
}

////////////////////////////////////////////////////////////////////////////////

TCreateClientOptions::TCreateClientOptions() noexcept = default;
TCreateClientOptions::TCreateClientOptions(const TCreateClientOptions&) = default;
TCreateClientOptions::TCreateClientOptions(TCreateClientOptions&&) noexcept = default;
TCreateClientOptions& TCreateClientOptions::operator=(const TCreateClientOptions&) = default;
TCreateClientOptions& TCreateClientOptions::operator=(TCreateClientOptions&&) noexcept = default;
TCreateClientOptions::~TCreateClientOptions() = default;

TCreateClientOptions& TCreateClientOptions::Config(const TConfigPtr& value)
{
    Config_ = value;
    return *this;
}

TCreateClientOptions& TCreateClientOptions::ServiceTicketAuth(const NAuth::IServiceTicketAuthPtrWrapper& wrapper)
{
    ServiceTicketAuth_ = std::make_shared<NAuth::IServiceTicketAuthPtrWrapper>(wrapper);
    return *this;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
