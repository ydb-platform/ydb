#include "yql_solomon_config.h"

#include <ydb/library/yql/providers/solomon/common/constants.h>
#include <ydb/library/yql/providers/solomon/common/util.h>

#include <yql/essentials/providers/common/provider/yql_provider_names.h>

namespace NYql {

using namespace NCommon;

TSolomonConfiguration::TSolomonConfiguration(bool strictConfigValidation)
    : NCommon::TDispatcherAndSettings<TSolomonSettings>(SolomonProviderName, TQContext(), strictConfigValidation)
{
    REGISTER_SETTING(*this, _EnableReading);
    REGISTER_SETTING(*this, _EnableRuntimeListing);
    REGISTER_SETTING(*this, _EnableSolomonClientPostApi);
    REGISTER_SETTING(*this, _TruePointsFindRange);
    REGISTER_SETTING(*this, _MaxListingPageSize);
    REGISTER_SETTING(*this, Auth).ValueSetter([this](TSolomonSettings& settings, const TString&, const TString& value) {
        settings.Auth = value;
        for (auto& token : Tokens) {
            token.second = ComposeStructuredTokenJsonForServiceAccount("", "", value);
        }
    });
    REGISTER_SETTING(*this, MetricsQueueBatchCountLimit);
    REGISTER_SETTING(*this, MetricsQueuePrefetchSize);
    REGISTER_SETTING(*this, ComputeActorBatchSize);
    REGISTER_SETTING(*this, MaxApiInflight);
    REGISTER_SETTING(*this, MaxDataInflightBytes);
    REGISTER_SETTING(*this, MaxPointsPerOneRequest);
    REGISTER_SETTING(*this, PoisonTimeoutSec);
    REGISTER_SETTING(*this, RoundRobinStageTimeoutMs);
    REGISTER_SETTING(*this, LabelsListingLimit);
    REGISTER_SETTING(*this, WriteMetricNameLabel).Validator([](const TSolomonSettings&, const TString&, const TString& value) {
        Y_ENSURE(NSo::IsValidMetricNameLabel(value),
            "solomon.WriteMetricNameLabel must contain 1 to 50 ASCII letters, digits or -_./ and must not be project, cluster or service");
    });
    REGISTER_SETTING(*this, WriteMaxRequestsInflight).Lower(1);
    REGISTER_SETTING(*this, WriteMaxPointsPerRequest).Lower(1).Upper(NSo::NConstants::MaxWritePointsPerRequest);
}

TSolomonSettings::TConstPtr TSolomonConfiguration::Snapshot() const {
    return std::make_shared<const TSolomonSettings>(*this);
}

}   // namespace NYql
