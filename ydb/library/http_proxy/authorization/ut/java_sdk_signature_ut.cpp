#include <ydb/library/http_proxy/authorization/signature.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/builder.h>

using namespace NKikimr::NSQS;

namespace {

// Requests captured from AWS SDK for Java v1: 1.12.583 speaks the Query protocol and 1.12.797 the AWS JSON 1.0
// protocol. The client endpoint is http://localhost:8771/Root, the signer clock is the AWS SigV4 test
// suite date and the credentials are AKIDEXAMPLE with the test suite secret. QueueUrl calls are sent to
// the QueueUrl path, where the SDK transport escapes every "//" as "/%2F".
constexpr TStringBuf SecretKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";

struct TSdkProtocol {
    TStringBuf ContentType;
    TStringBuf SignedHeaders;
    TStringBuf UserAgent;
    bool JsonTarget;
};

constexpr TSdkProtocol QueryProtocol{
    .ContentType = "application/x-www-form-urlencoded; charset=utf-8",
    .SignedHeaders = "amz-sdk-invocation-id;amz-sdk-request;amz-sdk-retry;host;user-agent;x-amz-date",
    .UserAgent = "aws-sdk-java/1.12.583 Linux/6.8 OpenJDK_64-Bit_Server_VM/17.0.21.1+2 java/17.0.21.1 vendor/Eclipse_Adoptium cfg/retry-mode/legacy",
    .JsonTarget = false,
};

constexpr TSdkProtocol JsonProtocol{
    .ContentType = "application/x-amz-json-1.0",
    .SignedHeaders = "amz-sdk-invocation-id;amz-sdk-request;amz-sdk-retry;content-length;content-type;host;user-agent;x-amz-date;x-amz-target;x-amzn-query-mode",
    .UserAgent = "aws-sdk-java/1.12.797 Linux/6.8 OpenJDK_64-Bit_Server_VM/17.0.21.1+2 java/17.0.21.1 vendor/Eclipse_Adoptium cfg/retry-mode/legacy cfg/auth-source#unknown m/N,P",
    .JsonTarget = true,
};

struct TSdkRequest {
    TStringBuf Action;
    TStringBuf Target;
    TStringBuf InvocationId;
    TStringBuf SdkRequest;
    // QueueUrlHandler moved the call to another endpoint, so the SDK appended "md/redirect".
    bool Redirect;
    TStringBuf Body;
    TStringBuf Signature;
};

TString MakeRawRequest(const TSdkProtocol& protocol, const TSdkRequest& request) {
    TStringBuilder raw;
    raw << "POST " << request.Target << " HTTP/1.1\r\n"
        << "Host: localhost:8771\r\n"
        << "amz-sdk-invocation-id: " << request.InvocationId << "\r\n"
        << "amz-sdk-request: " << request.SdkRequest << "\r\n"
        << "amz-sdk-retry: 0/0/500\r\n"
        << "Authorization: AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/ru-central1/sqs/aws4_request, "
        << "SignedHeaders=" << protocol.SignedHeaders << ", Signature=" << request.Signature << "\r\n"
        << "User-Agent: " << protocol.UserAgent << (request.Redirect ? " md/redirect" : "") << "\r\n"
        << "X-Amz-Date: 20150830T123600Z\r\n"
        << "Content-Type: " << protocol.ContentType << "\r\n";
    if (protocol.JsonTarget) {
        raw << "X-Amz-Target: AmazonSQS." << request.Action << "\r\n"
            << "x-amzn-query-mode: true\r\n";
    }
    raw << "Content-Length: " << request.Body.size() << "\r\n"
        << "Connection: Keep-Alive\r\n"
        << "\r\n"
        << request.Body;
    return raw;
}

void AssertSdkSignatures(const TSdkProtocol& protocol, std::initializer_list<TSdkRequest> requests) {
    for (const auto& request : requests) {
        TAwsRequestSignV4 signature(MakeRawRequest(protocol, request));
        UNIT_ASSERT_VALUES_EQUAL_C(
            signature.CalcSignature(TString{SecretKey}), request.Signature,
            request.Action << " " << request.Target << "\n" << signature.GetCanonicalRequest());
    }
}

} // namespace

Y_UNIT_TEST_SUITE(JavaSdkV1Signature) {
    Y_UNIT_TEST(QueryProtocol) {
        AssertSdkSignatures(QueryProtocol, {
            {"CreateQueue", "/Root/", "b0cf14f4-7c5a-c339-1a8b-a1222f60cf00", "attempt=1;max=1", false, "Action=CreateQueue&Version=2012-11-05&QueueName=q&Attribute.1.Name=VisibilityTimeout&Attribute.1.Value=30", "897dc63f95f3b931017fc9de31c89d596728dd0d8d1123bc3b5cb30002cb3ea2"},
            {"GetQueueUrl", "/Root/", "5a195d43-5580-c3e3-762d-6656692f3948", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=GetQueueUrl&Version=2012-11-05&QueueName=q", "34aa9f1881152717526726f9e5fa75e815188cd04c557a1221e01578275cbe80"},
            {"ListQueues", "/Root/", "27faba9a-2384-a745-7455-cd48ff851f34", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=ListQueues&Version=2012-11-05&QueueNamePrefix=q", "b0f0f3ee28672e8e3f4360c91d650b4f4211ef24a1ef6da8634a7caac20c4c99"},
            {"SendMessage", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "6efd58c7-2f3c-ba18-6b7a-60c9b294c3b8", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=SendMessage&Version=2012-11-05&MessageBody=hello&MessageAttribute.1.Name=attr&MessageAttribute.1.Value.StringValue=v&MessageAttribute.1.Value.DataType=String", "836ce508a3e7698e8bf20f4b50c15c6b86daa6c8fc4332336e6887121f8be8b3"},
            {"SendMessageBatch", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "ebc2c550-53ad-879d-cb30-e852dd514d5a", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=SendMessageBatch&Version=2012-11-05&SendMessageBatchRequestEntry.1.Id=1&SendMessageBatchRequestEntry.1.MessageBody=first&SendMessageBatchRequestEntry.2.Id=2&SendMessageBatchRequestEntry.2.MessageBody=second", "c045b02c66eaa02412fdb39721b92ecaafd8c63a69ddcd25348ad78088a13455"},
            {"ReceiveMessage", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "abfc0ba6-30f4-93c1-7e8d-0159a07a86f4", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=ReceiveMessage&Version=2012-11-05&AttributeName.1=All&MessageAttributeName.1=All&MaxNumberOfMessages=10&VisibilityTimeout=30&WaitTimeSeconds=1", "b45687a7887a8a4655ff0192395d1c7e88a61b16c1a9cd6fe40a61d637e5db1d"},
            {"DeleteMessage", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "9e4ae099-6322-137b-96ad-79e6589d68b8", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=DeleteMessage&Version=2012-11-05&ReceiptHandle=receipt-1", "7f3e9312e042bfdd5745d0adea07dc175067276de54919acc96573b66d236564"},
            {"DeleteMessageBatch", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "1345910e-1f4b-4778-702c-40640fa5ad75", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=DeleteMessageBatch&Version=2012-11-05&DeleteMessageBatchRequestEntry.1.Id=1&DeleteMessageBatchRequestEntry.1.ReceiptHandle=receipt-1&DeleteMessageBatchRequestEntry.2.Id=2&DeleteMessageBatchRequestEntry.2.ReceiptHandle=receipt-2", "65317f59bb7edd7524adee3dfb1cdee05024c34eee8513801adb17ba8587f99a"},
            {"ChangeMessageVisibility", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "773ea7f0-4195-5cfa-7dfc-fcba519cf818", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=ChangeMessageVisibility&Version=2012-11-05&ReceiptHandle=receipt-1&VisibilityTimeout=60", "231246f695f0a95b25d7765d63c5baf772c7dd2dad47e39a84811fe3b9d18b8a"},
            {"ChangeMessageVisibilityBatch", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "b10c7f63-e892-f8fd-f873-a69c0af84d74", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=ChangeMessageVisibilityBatch&Version=2012-11-05&ChangeMessageVisibilityBatchRequestEntry.1.Id=1&ChangeMessageVisibilityBatchRequestEntry.1.ReceiptHandle=receipt-1&ChangeMessageVisibilityBatchRequestEntry.1.VisibilityTimeout=60&ChangeMessageVisibilityBatchRequestEntry.2.Id=2&ChangeMessageVisibilityBatchRequestEntry.2.ReceiptHandle=receipt-2&ChangeMessageVisibilityBatchRequestEntry.2.VisibilityTimeout=60", "aece3b0b45365f99001c09893ed49c47edd2156a4a8e8f55eaf1fb704e365246"},
            {"GetQueueAttributes", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "9d1c3140-234c-d19b-d0ed-ad1f159ce645", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=GetQueueAttributes&Version=2012-11-05&AttributeName.1=All", "ccc9669ddd986be6e5d9234aa40acb34292a5b50fa3de9362f34a357893654b6"},
            {"SetQueueAttributes", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "80de9abc-89ef-f9b1-3f2d-838b54d19d72", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=SetQueueAttributes&Version=2012-11-05&Attribute.1.Name=VisibilityTimeout&Attribute.1.Value=45", "47d3004524a70c1ba7eced3de1012bcef1f0b1fcb5aea94c1d7df66da84635c4"},
            {"PurgeQueue", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "7855676a-4ba2-c2c1-de21-a773b7e27e92", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=PurgeQueue&Version=2012-11-05", "b06ea79f2350b6e71c9d0038b98d8b50cba638b56bf6def13223046d9197080c"},
            {"DeleteQueue", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "61715762-e8ab-5919-c7cd-740af39038b0", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=DeleteQueue&Version=2012-11-05", "724d4977bcdfb218bfada9886329e6cf5d8236fc84b37cb26acf5c39e10a7b38"},
        });
    }

    Y_UNIT_TEST(JsonProtocol) {
        AssertSdkSignatures(JsonProtocol, {
            {"CreateQueue", "/Root/", "8c825fe0-66d1-0a6b-0a12-73ad848e4a71", "attempt=1;max=1", false, "{\"QueueName\":\"q\",\"Attributes\":{\"VisibilityTimeout\":\"30\"}}", "54563e78e50e6865e0e9d28bcedc49796f92a76b012f5ff4ae07caa99ff1b47b"},
            {"GetQueueUrl", "/Root/", "2bd50b27-2b3e-4e95-30a9-a9a318f01d52", "ttl=20150830T123650Z;attempt=1;max=1", false, "{\"QueueName\":\"q\"}", "6c02e4b373ee7c8d7272ed5de86cf9ea18a50efe497611e843f74ddbdaaa0ef9"},
            {"ListQueues", "/Root/", "f0124165-beb0-2e75-d265-041ce3150189", "ttl=20150830T123650Z;attempt=1;max=1", false, "{\"QueueNamePrefix\":\"q\"}", "8a137f8addd0ce606c51ccf4c6b49f5657744414a3466a6919fda3a288c08190"},
            {"SendMessage", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "6d2bd3dd-83a5-578a-515f-6963474298f0", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\",\"MessageBody\":\"hello\",\"MessageAttributes\":{\"attr\":{\"StringValue\":\"v\",\"DataType\":\"String\"}}}", "1f418e253458141c4b7a57b355747cfca75dc870045278755e56d703fdfcc808"},
            {"SendMessageBatch", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "5fb4859b-6d65-3984-2fa0-c7c8a2c40dac", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\",\"Entries\":[{\"Id\":\"1\",\"MessageBody\":\"first\"},{\"Id\":\"2\",\"MessageBody\":\"second\"}]}", "9c8b6f3f6ef0d3973c122706cc3dcbba54f880291628bab3e1baea6fdda98b43"},
            {"ReceiveMessage", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "cbffd6c5-1aa7-1106-6099-c31f9a592490", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\",\"AttributeNames\":[\"All\"],\"MessageAttributeNames\":[\"All\"],\"MaxNumberOfMessages\":10,\"VisibilityTimeout\":30,\"WaitTimeSeconds\":1}", "aad49337432a976aee768b886dbb9d9f075ad767ef08c4a7464463da7a7f61f0"},
            {"DeleteMessage", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "da22b134-8d58-5aad-53a8-456f2c9991c4", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\",\"ReceiptHandle\":\"receipt-1\"}", "0c099c2bb44a2a0448c5f041b5fc4b796bf8e508fd06b9c94a6c393704f37865"},
            {"DeleteMessageBatch", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "2779ca4a-a428-f251-6387-e6e18f2673a1", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\",\"Entries\":[{\"Id\":\"1\",\"ReceiptHandle\":\"receipt-1\"},{\"Id\":\"2\",\"ReceiptHandle\":\"receipt-2\"}]}", "21951c81dadc413875a2d2a3a7b3326f5407af975510f1f5cf8cf8cd9dbe7721"},
            {"ChangeMessageVisibility", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "6b53cdfe-2823-628a-3d4c-610256be17df", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\",\"ReceiptHandle\":\"receipt-1\",\"VisibilityTimeout\":60}", "d2d1c319d60c5321dccaad78fa27992e0b3d93a61a38c773c0fc769065e6e15f"},
            {"ChangeMessageVisibilityBatch", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "3faaa733-3ffc-2876-a0b3-812614e46ef2", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\",\"Entries\":[{\"Id\":\"1\",\"ReceiptHandle\":\"receipt-1\",\"VisibilityTimeout\":60},{\"Id\":\"2\",\"ReceiptHandle\":\"receipt-2\",\"VisibilityTimeout\":60}]}", "d95180dc735cddf8b4f336ede6152aaff9082a4bb4930e89645726dadda67bec"},
            {"GetQueueAttributes", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "b1b87953-442a-efb8-267f-4e28a414d1b0", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\",\"AttributeNames\":[\"All\"]}", "4c24dbf311aa563611ec4066208d0566254606f765c48e2b9fa2f4f2cd99a1d5"},
            {"SetQueueAttributes", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "d5ea1f17-5e8d-0ac3-0760-555be397fd36", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\",\"Attributes\":{\"VisibilityTimeout\":\"45\"}}", "641dd14218a3f08c6a7a4c7f3cd945dec3fe6361074f982f1d6d6f978c7df08b"},
            {"PurgeQueue", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "f07a42a4-b680-ab57-ea03-52bde063690c", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\"}", "081b7765b6a4f9cd0e0498f45e46703be35070df689161dab66eb38c8370bb39"},
            {"DeleteQueue", "/v1/5/%2FRoot/1/q/16/ydb-sqs-consumer", "251d62df-8b5c-9f4b-b854-a869f7155b87", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/1/q/16/ydb-sqs-consumer\"}", "6b3b367adf6316b76ed4aecb57a96748effc6a3908f2ee7aae2e487b9aba5334"},
        });
    }

    // GetQueueUrl of an absolute topic name returns /v1/5//Root/7//Root/q/..., so the path has two "//".
    Y_UNIT_TEST(QueryProtocolAbsoluteTopic) {
        AssertSdkSignatures(QueryProtocol, {
            {"SendMessage", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "020d7fcf-6c32-4565-ceb0-7aaf3ee3ff27", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=SendMessage&Version=2012-11-05&MessageBody=hello&MessageAttribute.1.Name=attr&MessageAttribute.1.Value.StringValue=v&MessageAttribute.1.Value.DataType=String", "3972da372c27faabdb3e0c44b4dc4ce79907225fa5428d3c26bc951387162ebb"},
            {"SendMessageBatch", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "5e254f4d-7ddb-e441-4c56-012a9b55bd81", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=SendMessageBatch&Version=2012-11-05&SendMessageBatchRequestEntry.1.Id=1&SendMessageBatchRequestEntry.1.MessageBody=first&SendMessageBatchRequestEntry.2.Id=2&SendMessageBatchRequestEntry.2.MessageBody=second", "3d8ec1fa4798698ddc74678c8b807899039eea427ad721f442f4a9f493f82fb2"},
            {"ReceiveMessage", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "31d947e3-22fb-70ac-53d8-10fa6f2fdcb0", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=ReceiveMessage&Version=2012-11-05&AttributeName.1=All&MessageAttributeName.1=All&MaxNumberOfMessages=10&VisibilityTimeout=30&WaitTimeSeconds=1", "0a21b6fe393635ed4e615e0bcbc180b853f5c0d819de98445ccba9026b8bbc83"},
            {"DeleteMessage", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "1c2e3d35-1cd9-24a5-9209-52de1e23988e", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=DeleteMessage&Version=2012-11-05&ReceiptHandle=receipt-1", "f41e0d7d819801e6a35fafd3d61ddb3664b12c99ccc62aed1dc3fec0655ebb87"},
            {"DeleteMessageBatch", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "b4a28dda-f0c6-88f2-52bc-1784c01f3ac4", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=DeleteMessageBatch&Version=2012-11-05&DeleteMessageBatchRequestEntry.1.Id=1&DeleteMessageBatchRequestEntry.1.ReceiptHandle=receipt-1&DeleteMessageBatchRequestEntry.2.Id=2&DeleteMessageBatchRequestEntry.2.ReceiptHandle=receipt-2", "aee80aaf0a89dbd34b5f9be37e84973a5950bbde57983f272915e5518f1c9a09"},
            {"ChangeMessageVisibility", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "be97939d-0ec1-f340-58e3-64d8faca3f91", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=ChangeMessageVisibility&Version=2012-11-05&ReceiptHandle=receipt-1&VisibilityTimeout=60", "8fa89df0061d6bb419fd5865559815d35bf324e588140917013e9ec92d347f39"},
            {"ChangeMessageVisibilityBatch", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "28e562dd-7851-428d-d327-0495f21882ca", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=ChangeMessageVisibilityBatch&Version=2012-11-05&ChangeMessageVisibilityBatchRequestEntry.1.Id=1&ChangeMessageVisibilityBatchRequestEntry.1.ReceiptHandle=receipt-1&ChangeMessageVisibilityBatchRequestEntry.1.VisibilityTimeout=60&ChangeMessageVisibilityBatchRequestEntry.2.Id=2&ChangeMessageVisibilityBatchRequestEntry.2.ReceiptHandle=receipt-2&ChangeMessageVisibilityBatchRequestEntry.2.VisibilityTimeout=60", "83f7784902e714b716874954c84342667688a49390d702a408ead473b8aea29b"},
            {"GetQueueAttributes", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "aea68d53-de21-7dca-d891-681c7874b921", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=GetQueueAttributes&Version=2012-11-05&AttributeName.1=All", "2467ca57c86799ca6f4a9959d8ac4ab3bbeac1afda6f935d994dbaa13dcf17d6"},
            {"SetQueueAttributes", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "44f0dc00-53af-38bb-ec17-75867842b9a9", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=SetQueueAttributes&Version=2012-11-05&Attribute.1.Name=VisibilityTimeout&Attribute.1.Value=45", "274f79698219869a9151ce1204a7160284170a77103c5a196f53f70c6ba33b16"},
            {"PurgeQueue", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "530b345d-0e15-e322-a927-91fa4d7e5b99", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=PurgeQueue&Version=2012-11-05", "8531ede454363aa5f5389fe47e840437372d94d7d59a7cf18961d88c7b4982e3"},
            {"DeleteQueue", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "ff001cd2-5462-661b-206e-7d41e743ec4f", "ttl=20150830T123650Z;attempt=1;max=1", false, "Action=DeleteQueue&Version=2012-11-05", "4f6185793d0be6c5df163a13a8746703c43ab1eccd11aa62b26b245b1bb13a0b"},
        });
    }

    Y_UNIT_TEST(JsonProtocolAbsoluteTopic) {
        AssertSdkSignatures(JsonProtocol, {
            {"SendMessage", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "26f5ec8b-7ef6-1d79-18ec-d95f537ce1b5", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\",\"MessageBody\":\"hello\",\"MessageAttributes\":{\"attr\":{\"StringValue\":\"v\",\"DataType\":\"String\"}}}", "514ebfe76ff26db3540fe5ca5678ff258d285c87e4965a4a5f443f9f0a82c923"},
            {"SendMessageBatch", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "7c053fec-c424-3d50-396a-76605fa7479d", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\",\"Entries\":[{\"Id\":\"1\",\"MessageBody\":\"first\"},{\"Id\":\"2\",\"MessageBody\":\"second\"}]}", "4c7b55a04d4210c2841a0ec65aa686d0c234c66391232f9cbc7c7afd9f4e661a"},
            {"ReceiveMessage", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "ffd9637e-3a69-f92a-fdea-db661f048640", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\",\"AttributeNames\":[\"All\"],\"MessageAttributeNames\":[\"All\"],\"MaxNumberOfMessages\":10,\"VisibilityTimeout\":30,\"WaitTimeSeconds\":1}", "2ea32c0340f8f472b31089504732d104991f4240d9442d470f71fd331c0fcf22"},
            {"DeleteMessage", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "4dcf1199-d260-5f71-e29f-9ff31aef22cc", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\",\"ReceiptHandle\":\"receipt-1\"}", "2ef2a1217723470c6880bc97baa48537f4c948990612098a453eb7b4ef1b22e1"},
            {"DeleteMessageBatch", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "cca60e74-6fcb-5f6d-9a53-ae1892d89681", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\",\"Entries\":[{\"Id\":\"1\",\"ReceiptHandle\":\"receipt-1\"},{\"Id\":\"2\",\"ReceiptHandle\":\"receipt-2\"}]}", "b008abfc2b0797b75e8c720fe8f24410027be689794cdd7ede193372e7fea52b"},
            {"ChangeMessageVisibility", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "3f928914-32d9-affa-6dd6-351a1a01f684", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\",\"ReceiptHandle\":\"receipt-1\",\"VisibilityTimeout\":60}", "7ca8f6efdbf3ecefa95e3f01c979765942a22bf14223df95ed3c770b3e049878"},
            {"ChangeMessageVisibilityBatch", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "641508a3-5eef-ed7b-324f-a251fb76c4f3", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\",\"Entries\":[{\"Id\":\"1\",\"ReceiptHandle\":\"receipt-1\",\"VisibilityTimeout\":60},{\"Id\":\"2\",\"ReceiptHandle\":\"receipt-2\",\"VisibilityTimeout\":60}]}", "3467d96645ad0db820cf71c9a745d4ef37be33a001ed483c4806a1c5ea9b8538"},
            {"GetQueueAttributes", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "f20d69e5-a033-230e-f072-c4552cbb3f39", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\",\"AttributeNames\":[\"All\"]}", "71c80bc12d56878ff44cff47329226b7e8c610252cd50d710db04540349dd9f7"},
            {"SetQueueAttributes", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "97c1b107-d396-3301-00fa-7c539ce0bda2", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\",\"Attributes\":{\"VisibilityTimeout\":\"45\"}}", "678e90bf25779fef7024966f87b864f560ee37cdd022a9965aead5e928c2de7c"},
            {"PurgeQueue", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "67d9b39b-2970-d283-8f06-a1c43dc7f831", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\"}", "5f050aa03d67d61c48786be01ae411760fbeb19437edadf3be87621c8a4710bf"},
            {"DeleteQueue", "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer", "9fdcdee0-67de-0c9e-14f0-fc3f998244b1", "ttl=20150830T123650Z;attempt=1;max=1", true, "{\"QueueUrl\":\"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer\"}", "ab61215fae2f9b1bf228f87b18222d10072cc20387feb71b73251fad5e7bfc9c"},
        });
    }
}
