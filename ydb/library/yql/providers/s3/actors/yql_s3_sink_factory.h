#pragma once

#include "yql_s3_actors_factory_impl.h"

namespace NYql::NDq {

<<<<<<< HEAD
void RegisterS3WriteActorFactory(
    TDqAsyncIoFactory& factory,
    ISecuredServiceAccountCredentialsFactory::TPtr credentialsFactory,
    IHTTPGateway::TPtr gateway,
    const IHTTPGateway::TRetryPolicy::TPtr& retryPolicy = GetHTTPDefaultRetryPolicy()) {
        CreateS3ActorsFactory()->RegisterS3WriteActorFactory(factory, credentialsFactory, gateway, retryPolicy);
=======
void RegisterS3WriteActorFactory(TDqAsyncIoFactory& factory, IStructuredTokenCredentialsFactory::TPtr credentialsFactory,
    IHTTPGateway::TPtr gateway,
    const TS3WriteRetryPolicies& retryPolicies = { .Default = GetHTTPDefaultRetryPolicy(), .DataUpload = GetHTTPDefaultRetryPolicy() }) {
    CreateS3ActorsFactory()->RegisterS3WriteActorFactory(factory, credentialsFactory, gateway, retryPolicies);
>>>>>>> 5494db258b3 (Fix S3 upload retries after connection resets (#60550))
}

}
