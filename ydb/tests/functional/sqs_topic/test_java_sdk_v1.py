#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""SQS over topics with the requests of AWS SDK for Java v1 1.12, signed and checked by Access Service.

The SDK speaks Query up to 1.12.583 and AWS JSON 1.0 from 1.12.584. QueueUrlHandler sends a call that
has a QueueUrl to the host and path of that URL, and the Apache transport escapes every "//" in the path
as "/%2F". Query also drops QueueUrl from the form. Calls without a QueueUrl go to the client endpoint path.
The signer sees the path before that escaping and normalizes it, so "//" is signed as "/".
"""
import datetime
import hashlib
import hmac
import http.client
import json
import logging
import re
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from concurrent import futures

import grpc
import pytest
from hamcrest import assert_that, equal_to, has_item, has_length, is_not, starts_with

from ydb.public.api.client.yc_private.accessservice import access_service_pb2
from ydb.public.api.client.yc_private.accessservice import access_service_pb2_grpc
from ydb.tests.library.sqs_topic.test_base import DEFAULT_REGION, KikimrSqsTopicTestBase
from ydb.tests.oss.ydb_sdk_import import ydb

logger = logging.getLogger(__name__)

SDK_SECRET = 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY'
SDK_KEY = 'AKIDJAVASDK'
SDK_USER = 'java-sdk-user'
NO_ACCESS_KEY = 'AKIDNOACCESS'
NO_ACCESS_SECRET = 'no-access-secret'
NO_ACCESS_USER = 'java-sdk-no-access-user'

QUERY = 'query'
JSON = 'json'

QUERY_USER_AGENT = (
    'aws-sdk-java/1.12.583 Linux/6.8 OpenJDK_64-Bit_Server_VM/17.0.21.1+2 java/17.0.21.1 '
    'vendor/Eclipse_Adoptium cfg/retry-mode/legacy'
)
JSON_USER_AGENT = (
    'aws-sdk-java/1.12.797 Linux/6.8 OpenJDK_64-Bit_Server_VM/17.0.21.1+2 java/17.0.21.1 '
    'vendor/Eclipse_Adoptium cfg/retry-mode/legacy cfg/auth-source#unknown m/N,P'
)
QUERY_SIGNED_HEADERS = ['amz-sdk-invocation-id', 'amz-sdk-request', 'amz-sdk-retry', 'host', 'user-agent', 'x-amz-date']
JSON_SIGNED_HEADERS = [
    'amz-sdk-invocation-id', 'amz-sdk-request', 'amz-sdk-retry', 'content-length', 'content-type', 'host',
    'user-agent', 'x-amz-date', 'x-amz-target', 'x-amzn-query-mode',
]

# MD5 that the SDK computes over the message attributes it sends (MessageMD5ChecksumHandler).
STRING_ATTRIBUTE_MD5 = 'ae69b6c9cb417492250e3ecf755df56a'  # attr: String "v"
NUMBER_ATTRIBUTE_MD5 = 'e4b3ad2904eb6423cf9c56f5e361d2d8'  # attr: Number "1"


def sdk_url_encode(value, safe=''):
    # SdkHttpUtils.urlEncode: RFC 3986 unreserved characters stay, the rest is %XX.
    return urllib.parse.quote(value, safe='-_.~' + safe)


def sdk_canonical_path(path):
    # AbstractAWSSigner.getCanonicalizedResourcePath: urlEncode keeps "/", URI.normalize() drops empty
    # and "." segments and resolves "..".
    segments = []
    for segment in sdk_url_encode(path, safe='/').split('/'):
        if segment in ('', '.'):
            continue
        if segment == '..':
            if segments:
                segments.pop()
            continue
        segments.append(segment)
    result = '/' + '/'.join(segments)
    if path.endswith('/') and result != '/':
        result += '/'
    return result


def sigv4_signing_key(secret, date, region, service):
    key = ('AWS4' + secret).encode()
    for part in (date, region, service, 'aws4_request'):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    return key


def sdk_signature(secret, resource_path, headers, signed_headers, body, amz_date, region):
    values = {name.lower(): re.sub(r'\s+', ' ', value.strip()) for name, value in headers}
    canonical_request = '\n'.join([
        'POST',
        sdk_canonical_path(resource_path),
        '',
        ''.join('{}:{}\n'.format(name, values[name]) for name in signed_headers),
        ';'.join(signed_headers),
        hashlib.sha256(body).hexdigest(),
    ])
    scope = '{}/{}/sqs/aws4_request'.format(amz_date[:8], region)
    string_to_sign = '\n'.join([
        'AWS4-HMAC-SHA256', amz_date, scope, hashlib.sha256(canonical_request.encode()).hexdigest(),
    ])
    key = sigv4_signing_key(secret, amz_date[:8], region, 'sqs')
    return hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()


def build_sdk_request(protocol, action, endpoint, queue_url, form, json_body, access_key, secret,
                      amz_date, invocation_id='', sdk_request='attempt=1;max=4', region=DEFAULT_REGION):
    """Returns (request target, headers, body) as AWS SDK for Java v1 sends them."""
    if queue_url:
        parsed = urllib.parse.urlsplit(queue_url)
        host = parsed.netloc
        resource_path = parsed.path
    else:
        parsed = urllib.parse.urlsplit(endpoint)
        host = parsed.netloc
        resource_path = parsed.path.rstrip('/') + '/'
    target = resource_path.replace('//', '/%2F')

    if protocol == QUERY:
        params = [('Action', action), ('Version', '2012-11-05')] + list(form)
        body = '&'.join('{}={}'.format(sdk_url_encode(k), sdk_url_encode(v)) for k, v in params).encode()
    else:
        payload = {'QueueUrl': queue_url} if queue_url else {}
        payload.update(json_body or {})
        body = json.dumps(payload, separators=(',', ':')).encode()

    headers = [
        ('Host', host),
        ('amz-sdk-invocation-id', invocation_id or str(uuid.uuid4())),
        ('amz-sdk-request', sdk_request),
        ('amz-sdk-retry', '0/0/500'),
    ]
    if protocol == QUERY:
        headers += [
            ('User-Agent', QUERY_USER_AGENT),
            ('X-Amz-Date', amz_date),
            ('Content-Type', 'application/x-www-form-urlencoded; charset=utf-8'),
        ]
        signed_headers = QUERY_SIGNED_HEADERS
    else:
        headers += [
            ('Content-Type', 'application/x-amz-json-1.0'),
            # The client endpoint has the database path, so QueueUrlHandler always moves the call.
            ('User-Agent', JSON_USER_AGENT + (' md/redirect' if queue_url else '')),
            ('X-Amz-Date', amz_date),
            ('X-Amz-Target', 'AmazonSQS.' + action),
            ('x-amzn-query-mode', 'true'),
            ('Content-Length', str(len(body))),
        ]
        signed_headers = JSON_SIGNED_HEADERS

    signature = sdk_signature(secret, resource_path, headers, signed_headers, body, amz_date, region)
    authorization = 'AWS4-HMAC-SHA256 Credential={}/{}/{}/sqs/aws4_request, SignedHeaders={}, Signature={}'.format(
        access_key, amz_date[:8], region, ';'.join(signed_headers), signature)
    headers.insert(4, ('Authorization', authorization))
    if protocol == QUERY:
        headers.append(('Content-Length', str(len(body))))
    return target, headers, body


def parse_query_response(body):
    root = ET.fromstring(body)

    def tag(node):
        return node.tag.rsplit('}', 1)[-1]

    def flat(node):
        return {tag(child): child.text or '' for child in node if len(child) == 0}

    if tag(root) == 'ErrorResponse':
        error = next(child for child in root if tag(child) == 'Error')
        return {'__type': flat(error).get('Code')}

    result = {}
    for node in root:
        if not tag(node).endswith('Result'):
            continue
        for child in node:
            name = tag(child)
            if name == 'QueueUrl':
                if tag(node) == 'ListQueuesResult':
                    result.setdefault('QueueUrls', []).append(child.text)
                else:
                    result['QueueUrl'] = child.text
            elif name == 'Message':
                result.setdefault('Messages', []).append(flat(child))
            elif name.endswith('BatchResultEntry'):
                result.setdefault('Successful', []).append(flat(child))
            elif name == 'BatchResultErrorEntry':
                result.setdefault('Failed', []).append(flat(child))
            elif name == 'Attribute':
                attribute = flat(child)
                result.setdefault('Attributes', {})[attribute['Name']] = attribute['Value']
            else:
                result[name] = child.text or ''
    return result


class JavaSdkV1Client(object):
    def __init__(self, protocol, endpoint, access_key=SDK_KEY, secret=SDK_SECRET):
        self.protocol = protocol
        self.endpoint = endpoint
        self.access_key = access_key
        self.secret = secret

    def send(self, action, queue_url=None, form=(), json_body=None):
        amz_date = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
        target, headers, body = build_sdk_request(
            self.protocol, action, self.endpoint, queue_url, form, json_body,
            self.access_key, self.secret, amz_date)
        host = dict(headers)['Host']
        connection = http.client.HTTPConnection(host, timeout=60)
        try:
            connection.putrequest('POST', target, skip_host=True, skip_accept_encoding=True)
            for name, value in headers:
                connection.putheader(name, value)
            connection.endheaders(body)
            response = connection.getresponse()
            status, data = response.status, response.read().decode()
        finally:
            connection.close()
        logger.debug('Java SDK %s %s %s -> %s %s', self.protocol, action, target, status, data)
        if self.protocol == QUERY:
            return status, parse_query_response(data)
        return status, json.loads(data) if data else {}

    def call(self, action, queue_url=None, form=(), json_body=None):
        status, result = self.send(action, queue_url, form, json_body)
        assert_that(status, equal_to(200), '{}: {}'.format(action, result))
        return result


class SignatureCheckingAccessService(access_service_pb2_grpc.AccessServiceServicer):
    """Access Service that recomputes the SigV4 signature from the string to sign with the known secret."""

    def __init__(self, users):
        self.users = users  # access key id -> (secret, user account id)
        self.authenticated = []

    def Authenticate(self, request, context):
        signature = request.signature
        user = self.users.get(signature.access_key_id)
        if user is None:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, 'unknown access key')
        secret, account_id = user
        parameters = signature.v4_parameters
        date = parameters.signed_at.ToDatetime().strftime('%Y%m%d')
        key = sigv4_signing_key(secret, date, parameters.region, parameters.service)
        expected = hmac.new(key, signature.string_to_sign.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, signature.signature):
            context.abort(grpc.StatusCode.UNAUTHENTICATED, 'signature mismatch')
        self.authenticated.append(signature.access_key_id)
        return access_service_pb2.AuthenticateResponse(
            subject=access_service_pb2.Subject(user_account=access_service_pb2.Subject.UserAccount(id=account_id)))

    def Authorize(self, request, context):
        context.abort(grpc.StatusCode.PERMISSION_DENIED, 'not expected')


class TestSqsTopicJavaSdkV1(KikimrSqsTopicTestBase):
    @classmethod
    def setup_class(cls):
        cls.access_service = SignatureCheckingAccessService({
            SDK_KEY: (SDK_SECRET, SDK_USER),
            NO_ACCESS_KEY: (NO_ACCESS_SECRET, NO_ACCESS_USER),
        })
        cls.access_service_server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
        access_service_pb2_grpc.add_AccessServiceServicer_to_server(cls.access_service, cls.access_service_server)
        cls.access_service_port = cls.access_service_server.add_insecure_port('[::]:0')
        cls.access_service_server.start()

        super(TestSqsTopicJavaSdkV1, cls).setup_class()

        driver = cls._make_class_ydb_driver()
        try:
            driver.scheme_client.modify_permissions(
                cls.database,
                ydb.ModifyPermissionsSettings().grant_permissions(SDK_USER + '@as', ['ydb.generic.full']),
            )
        finally:
            driver.stop()

    @classmethod
    def teardown_class(cls):
        super(TestSqsTopicJavaSdkV1, cls).teardown_class()
        cls.access_service_server.stop(None)

    @classmethod
    def _setup_config_generator(cls):
        config_generator = super(TestSqsTopicJavaSdkV1, cls)._setup_config_generator()
        auth_config = config_generator.yaml_config.setdefault('auth_config', {})
        auth_config['use_access_service'] = True
        auth_config['use_access_service_tls'] = False
        auth_config['access_service_endpoint'] = 'localhost:{}'.format(cls.access_service_port)
        # stable-26-3-1 leaves this off, so the proxy calls servicecontrol.v1 and this v2 mock answers Method not found.
        config_generator.yaml_config.setdefault('feature_flags', {})['enable_access_service_v2_interface'] = True
        security_config = config_generator.yaml_config['domains_config']['security_config']
        security_config['enforce_user_token_check_requirement'] = True
        return config_generator

    @classmethod
    def _make_class_ydb_driver(cls):
        node = cls.cluster.nodes[1]
        driver = ydb.Driver(ydb.DriverConfig(endpoint='{}:{}'.format(node.host, node.port), database=cls.database))
        driver.wait()
        return driver

    def _sdk(self, protocol, access_key=SDK_KEY, secret=SDK_SECRET):
        return JavaSdkV1Client(protocol, self.sqs_endpoint, access_key, secret)

    @pytest.mark.parametrize('protocol', [QUERY, JSON])
    @pytest.mark.parametrize('absolute_topic', [False, True], ids=['relative_topic', 'absolute_topic'])
    def test_all_methods(self, protocol, absolute_topic):
        topic_name = self._make_queue_name('java_sdk_{}'.format(protocol))
        # GetQueueUrl of an absolute topic name returns /v1/<n>//Root/SqsTopic/<n>//Root/SqsTopic/...,
        # so the SDK escapes two "//".
        queue_name = '{}/{}'.format(self.database, topic_name) if absolute_topic else topic_name
        sdk = self._sdk(protocol)

        queue_url = sdk.call(
            'CreateQueue',
            form=[('QueueName', queue_name), ('Attribute.1.Name', 'VisibilityTimeout'), ('Attribute.1.Value', '30')],
            json_body={'QueueName': queue_name, 'Attributes': {'VisibilityTimeout': '30'}},
        )['QueueUrl']
        self._created_queue_urls.append(queue_url)
        assert_that(urllib.parse.urlsplit(queue_url).path, starts_with('/v1/'))
        assert_that(urllib.parse.urlsplit(queue_url).path.count('//'), equal_to(2 if absolute_topic else 1))

        got = sdk.call('GetQueueUrl', form=[('QueueName', queue_name)], json_body={'QueueName': queue_name})
        assert_that(got['QueueUrl'], equal_to(queue_url))

        listed = sdk.call('ListQueues').get('QueueUrls', [])
        assert_that([url for url in listed if '/{}/'.format(topic_name) in url], has_length(1))

        sent = sdk.call(
            'SendMessage',
            queue_url=queue_url,
            form=[
                ('MessageBody', 'hello'),
                ('MessageAttribute.1.Name', 'attr'),
                ('MessageAttribute.1.Value.StringValue', 'v'),
                ('MessageAttribute.1.Value.DataType', 'String'),
            ],
            json_body={'MessageBody': 'hello', 'MessageAttributes': {'attr': {'StringValue': 'v', 'DataType': 'String'}}},
        )
        assert_that(sent['MessageId'], is_not(equal_to('')))
        assert_that(sent['MD5OfMessageBody'], equal_to(hashlib.md5(b'hello').hexdigest()))
        assert_that(sent['MD5OfMessageAttributes'], equal_to(STRING_ATTRIBUTE_MD5))

        sent_batch = sdk.call(
            'SendMessageBatch',
            queue_url=queue_url,
            form=[
                ('SendMessageBatchRequestEntry.1.Id', '1'),
                ('SendMessageBatchRequestEntry.1.MessageBody', 'first'),
                ('SendMessageBatchRequestEntry.1.MessageAttribute.1.Name', 'attr'),
                ('SendMessageBatchRequestEntry.1.MessageAttribute.1.Value.StringValue', '1'),
                ('SendMessageBatchRequestEntry.1.MessageAttribute.1.Value.DataType', 'Number'),
                ('SendMessageBatchRequestEntry.2.Id', '2'),
                ('SendMessageBatchRequestEntry.2.MessageBody', 'second'),
            ],
            json_body={'Entries': [
                {'Id': '1', 'MessageBody': 'first',
                 'MessageAttributes': {'attr': {'StringValue': '1', 'DataType': 'Number'}}},
                {'Id': '2', 'MessageBody': 'second'},
            ]},
        )
        entries = {entry['Id']: entry for entry in sent_batch['Successful']}
        assert_that(entries['1']['MD5OfMessageBody'], equal_to(hashlib.md5(b'first').hexdigest()))
        assert_that(entries['1']['MD5OfMessageAttributes'], equal_to(NUMBER_ATTRIBUTE_MD5))
        assert_that(entries['2']['MD5OfMessageBody'], equal_to(hashlib.md5(b'second').hexdigest()))

        receipts = {}
        for _ in range(10):
            if len(receipts) == 3:
                break
            received = sdk.call(
                'ReceiveMessage',
                queue_url=queue_url,
                form=[
                    ('AttributeName.1', 'All'),
                    ('MessageAttributeName.1', 'All'),
                    ('MaxNumberOfMessages', '10'),
                    ('VisibilityTimeout', '30'),
                    ('WaitTimeSeconds', '2'),
                ],
                json_body={
                    'AttributeNames': ['All'],
                    'MessageAttributeNames': ['All'],
                    'MaxNumberOfMessages': 10,
                    'VisibilityTimeout': 30,
                    'WaitTimeSeconds': 2,
                },
            )
            for message in received.get('Messages', []):
                assert_that(message['MD5OfBody'], equal_to(hashlib.md5(message['Body'].encode()).hexdigest()))
                if message['Body'] == 'hello':
                    assert_that(message['MD5OfMessageAttributes'], equal_to(STRING_ATTRIBUTE_MD5))
                receipts[message['Body']] = message['ReceiptHandle']
        assert_that(sorted(receipts), equal_to(['first', 'hello', 'second']))

        sdk.call(
            'ChangeMessageVisibility',
            queue_url=queue_url,
            form=[('ReceiptHandle', receipts['hello']), ('VisibilityTimeout', '60')],
            json_body={'ReceiptHandle': receipts['hello'], 'VisibilityTimeout': 60},
        )
        sdk.call(
            'DeleteMessage',
            queue_url=queue_url,
            form=[('ReceiptHandle', receipts['hello'])],
            json_body={'ReceiptHandle': receipts['hello']},
        )

        changed_batch = sdk.call(
            'ChangeMessageVisibilityBatch',
            queue_url=queue_url,
            form=[
                ('ChangeMessageVisibilityBatchRequestEntry.1.Id', '1'),
                ('ChangeMessageVisibilityBatchRequestEntry.1.ReceiptHandle', receipts['first']),
                ('ChangeMessageVisibilityBatchRequestEntry.1.VisibilityTimeout', '60'),
                ('ChangeMessageVisibilityBatchRequestEntry.2.Id', '2'),
                ('ChangeMessageVisibilityBatchRequestEntry.2.ReceiptHandle', receipts['second']),
                ('ChangeMessageVisibilityBatchRequestEntry.2.VisibilityTimeout', '60'),
            ],
            json_body={'Entries': [
                {'Id': '1', 'ReceiptHandle': receipts['first'], 'VisibilityTimeout': 60},
                {'Id': '2', 'ReceiptHandle': receipts['second'], 'VisibilityTimeout': 60},
            ]},
        )
        assert_that(changed_batch['Successful'], has_length(2))

        deleted_batch = sdk.call(
            'DeleteMessageBatch',
            queue_url=queue_url,
            form=[
                ('DeleteMessageBatchRequestEntry.1.Id', '1'),
                ('DeleteMessageBatchRequestEntry.1.ReceiptHandle', receipts['first']),
                ('DeleteMessageBatchRequestEntry.2.Id', '2'),
                ('DeleteMessageBatchRequestEntry.2.ReceiptHandle', receipts['second']),
            ],
            json_body={'Entries': [
                {'Id': '1', 'ReceiptHandle': receipts['first']},
                {'Id': '2', 'ReceiptHandle': receipts['second']},
            ]},
        )
        assert_that(deleted_batch['Successful'], has_length(2))

        attributes = sdk.call(
            'GetQueueAttributes',
            queue_url=queue_url,
            form=[('AttributeName.1', 'All')],
            json_body={'AttributeNames': ['All']},
        )['Attributes']
        assert_that(attributes['VisibilityTimeout'], equal_to('30'))

        sdk.call(
            'SetQueueAttributes',
            queue_url=queue_url,
            form=[('Attribute.1.Name', 'VisibilityTimeout'), ('Attribute.1.Value', '45')],
            json_body={'Attributes': {'VisibilityTimeout': '45'}},
        )
        sdk.call('PurgeQueue', queue_url=queue_url)
        sdk.call('DeleteQueue', queue_url=queue_url)
        self._created_queue_urls.remove(queue_url)

        status, missing = sdk.send('GetQueueUrl', form=[('QueueName', queue_name)], json_body={'QueueName': queue_name})
        assert_that(status, equal_to(400))
        assert_that(missing['__type'], equal_to('AWS.SimpleQueueService.NonExistentQueue'))
        assert_that(self.access_service.authenticated, has_item(SDK_KEY))

    @pytest.mark.parametrize('protocol', [QUERY, JSON])
    def test_wrong_secret_is_rejected(self, protocol):
        queue_name = self._make_queue_name('java_sdk_wrong_secret_{}'.format(protocol))
        queue_url = self._boto_client.create_queue(QueueName=queue_name)['QueueUrl']
        self._queue_url = queue_url
        sdk = self._sdk(protocol, secret='wrong-secret')

        status, error = sdk.send(
            'CreateQueue', form=[('QueueName', queue_name + '-2')], json_body={'QueueName': queue_name + '-2'})
        assert_that(status, equal_to(400))
        assert_that(error['__type'], equal_to('AccessDeniedException'))
        status, error = sdk.send(
            'SendMessage', queue_url=queue_url, form=[('MessageBody', 'x')], json_body={'MessageBody': 'x'})
        assert_that(status, equal_to(400))
        assert_that(error['__type'], equal_to('AccessDeniedException'))

        self._assert_topic_not_exists('{}/{}-2'.format(self.database, queue_name))
        assert_that(self._get_consumer_uncommitted_messages_count(queue_name), equal_to(0))

    @pytest.mark.parametrize('protocol', [QUERY, JSON])
    def test_user_without_access_is_denied(self, protocol):
        queue_name = self._make_queue_name('java_sdk_no_access_{}'.format(protocol))
        queue_url = self._boto_client.create_queue(QueueName=queue_name)['QueueUrl']
        self._queue_url = queue_url
        sdk = self._sdk(protocol, access_key=NO_ACCESS_KEY, secret=NO_ACCESS_SECRET)

        # Without access the queue is reported as missing, so its existence does not leak.
        status, error = sdk.send(
            'SendMessage', queue_url=queue_url, form=[('MessageBody', 'x')], json_body={'MessageBody': 'x'})
        assert_that(status, equal_to(400))
        assert_that(error['__type'], equal_to('AWS.SimpleQueueService.NonExistentQueue'))
        status, _ = sdk.send(
            'CreateQueue', form=[('QueueName', queue_name + '-2')], json_body={'QueueName': queue_name + '-2'})
        assert_that(status, is_not(equal_to(200)))

        assert_that(self.access_service.authenticated, has_item(NO_ACCESS_KEY))
        self._assert_topic_not_exists('{}/{}-2'.format(self.database, queue_name))
        assert_that(self._get_consumer_uncommitted_messages_count(queue_name), equal_to(0))


# Requests captured from AWS SDK for Java v1 1.12.583 (Query) and 1.12.797 (JSON) at the AWS SigV4 test
# suite date with the test suite secret. build_sdk_request must produce the same bytes and signature.
CAPTURED_SDK_REQUESTS = [
    {
        'protocol': 'query',
        'action': 'CreateQueue',
        'target': '/Root/',
        'headers': {
            'Host': 'localhost:8771',
            'amz-sdk-invocation-id': 'b0cf14f4-7c5a-c339-1a8b-a1222f60cf00',
            'amz-sdk-request': 'attempt=1;max=1',
            'amz-sdk-retry': '0/0/500',
            'User-Agent': 'aws-sdk-java/1.12.583 Linux/6.8 OpenJDK_64-Bit_Server_VM/17.0.21.1+2 java/17.0.21.1 vendor/Eclipse_Adoptium cfg/retry-mode/legacy',
            'X-Amz-Date': '20150830T123600Z',
            'Content-Type': 'application/x-www-form-urlencoded; charset=utf-8',
        },
        'body': 'Action=CreateQueue&Version=2012-11-05&QueueName=q&Attribute.1.Name=VisibilityTimeout&Attribute.1.Value=30',
        'signature': '897dc63f95f3b931017fc9de31c89d596728dd0d8d1123bc3b5cb30002cb3ea2',
    },
    {
        'protocol': 'query',
        'action': 'SendMessage',
        'target': '/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer',
        'headers': {
            'Host': 'localhost:8771',
            'amz-sdk-invocation-id': '020d7fcf-6c32-4565-ceb0-7aaf3ee3ff27',
            'amz-sdk-request': 'ttl=20150830T123650Z;attempt=1;max=1',
            'amz-sdk-retry': '0/0/500',
            'User-Agent': 'aws-sdk-java/1.12.583 Linux/6.8 OpenJDK_64-Bit_Server_VM/17.0.21.1+2 java/17.0.21.1 vendor/Eclipse_Adoptium cfg/retry-mode/legacy',
            'X-Amz-Date': '20150830T123600Z',
            'Content-Type': 'application/x-www-form-urlencoded; charset=utf-8',
        },
        'body': 'Action=SendMessage&Version=2012-11-05&MessageBody=hello&MessageAttribute.1.Name=attr&MessageAttribute.1.Value.StringValue=v&MessageAttribute.1.Value.DataType=String',
        'signature': '3972da372c27faabdb3e0c44b4dc4ce79907225fa5428d3c26bc951387162ebb',
    },
    {
        'protocol': 'json',
        'action': 'SendMessage',
        'target': '/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer',
        'headers': {
            'Host': 'localhost:8771',
            'amz-sdk-invocation-id': '26f5ec8b-7ef6-1d79-18ec-d95f537ce1b5',
            'amz-sdk-request': 'ttl=20150830T123650Z;attempt=1;max=1',
            'amz-sdk-retry': '0/0/500',
            'Content-Type': 'application/x-amz-json-1.0',
            'User-Agent': 'aws-sdk-java/1.12.797 Linux/6.8 OpenJDK_64-Bit_Server_VM/17.0.21.1+2 java/17.0.21.1 vendor/Eclipse_Adoptium cfg/retry-mode/legacy cfg/auth-source#unknown m/N,P md/redirect',
            'X-Amz-Date': '20150830T123600Z',
            'X-Amz-Target': 'AmazonSQS.SendMessage',
            'x-amzn-query-mode': 'true',
        },
        'body': '{"QueueUrl":"http://localhost:8771/v1/5//Root/7//Root/q/16/ydb-sqs-consumer","MessageBody":"hello","MessageAttributes":{"attr":{"StringValue":"v","DataType":"String"}}}',
        'signature': '514ebfe76ff26db3540fe5ca5678ff258d285c87e4965a4a5f443f9f0a82c923',
    },
]


@pytest.mark.parametrize('captured', CAPTURED_SDK_REQUESTS, ids=lambda c: '{}-{}'.format(c['protocol'], c['action']))
def test_requests_match_java_sdk(captured):
    headers = captured['headers']
    queue_url = None
    if captured['target'].startswith('/v1/'):
        queue_url = 'http://{}{}'.format(headers['Host'], captured['target'].replace('/%2F', '//'))
    form = []
    json_body = None
    if captured['protocol'] == QUERY:
        form = [tuple(pair.split('=', 1)) for pair in captured['body'].split('&')[2:]]
        form = [(urllib.parse.unquote(k), urllib.parse.unquote(v)) for k, v in form]
    else:
        json_body = json.loads(captured['body'])
        json_body.pop('QueueUrl', None)

    target, built_headers, body = build_sdk_request(
        captured['protocol'], captured['action'], 'http://{}/Root'.format(headers['Host']), queue_url, form, json_body,
        'AKIDEXAMPLE', SDK_SECRET, headers['X-Amz-Date'],
        invocation_id=headers['amz-sdk-invocation-id'], sdk_request=headers['amz-sdk-request'])

    assert_that(target, equal_to(captured['target']))
    assert_that(body.decode(), equal_to(captured['body']))
    built = dict(built_headers)
    authorization = built.pop('Authorization')
    built.pop('Content-Length')
    assert_that(built, equal_to(headers))
    assert_that(authorization.rsplit('Signature=', 1)[1], equal_to(captured['signature']))
