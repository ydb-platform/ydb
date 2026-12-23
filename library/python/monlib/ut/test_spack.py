import json
import struct
import time
from tempfile import TemporaryFile

import pytest

from library.python.monlib.encoder import Compression, TimePrecision, dump, dumps, load, loads
from library.python.monlib.metric_registry import HistogramType, MetricRegistry


@pytest.mark.parametrize('minor', [None, 1, 2, 3, 4])
def test_spack_registry(minor):
    registry = MetricRegistry()
    registry.rate({'name': 'requests'}).add(42)
    options = dict(compression=Compression.Zstd, time_precision=TimePrecision.Millis)
    if minor is not None:
        options['spack_version'] = '1.{}'.format(minor)
    packed = dumps(registry, **options)
    assert packed[:8] == struct.pack('<2sBBHBB', b'SP', minor or 1, 1, 24, 1, 2)

    with TemporaryFile() as fp:
        dump(registry, fp, **options)
        fp.seek(0)
        assert fp.read() == packed
        fp.seek(0)
        assert json.loads(load(fp)) == {'sensors': [{'kind': 'RATE', 'labels': {'name': 'requests'}, 'value': 42}]}


@pytest.mark.parametrize('minor', [1, 2, 3, 4])
def test_convert_to_spack(minor):
    version = '1.{}'.format(minor)
    metric = {'kind': 'RATE', 'labels': {'name': 'hits_summ'}, 'value': 42}
    source = json.dumps({'sensors': [metric]}).encode('ascii')
    packed = loads(source, from_format='json', to_format='spack', spack_version=version)
    assert packed[:4] == struct.pack('<2sBB', b'SP', minor, 1)
    assert json.loads(loads(packed)) == {'sensors': [metric]}

    with TemporaryFile() as fp:
        fp.write(source)
        fp.seek(0)
        assert load(fp, from_format='json', to_format='spack', spack_version=version) == packed


def test_spack12_metric_name():
    packed = loads(b'[["hits_summ",42]]', from_format='unistat', to_format='spack', spack_version='1.2')
    assert json.loads(loads(packed)) == {'sensors': [{'kind': 'RATE', 'labels': {'name': 'hits_summ'}, 'value': 42}]}

    registry = MetricRegistry()
    registry.rate({'other': 'hits_summ'}).add(42)
    with pytest.raises(RuntimeError, match="metric name label 'name' not found"):
        dumps(registry, spack_version='1.2')


def test_spack_conversion_preserves_milliseconds_and_rate_start_times():
    header = struct.pack('<2sHHBBIIII', b'SP', 0x0104, 24, 1, 0, 1, 1, 1, 1)
    labels = b'\x06sensor\x08requests'
    point = struct.pack('<QQ', 123456, 42)
    legacy_header = struct.pack('<2sHHBBIIII', b'SP', 0x0101, 24, 1, 0, 7, 9, 1, 1)
    rate = b'\x0e\x00\x01\x00\x00' + point
    legacy = legacy_header + b'sensor\0requests\0' + struct.pack('<QB', 0, 0) + rate
    upgraded = header + labels + struct.pack('<QIB', 0, 0, 0) + rate
    assert loads(legacy, to_format='spack') == legacy
    assert loads(legacy, to_format='spack', spack_version='1.4') == upgraded

    common_start, metric_start = 100, 120
    common = struct.pack('<QIB', 0, common_start, 0)
    rate = struct.pack('<BBI', 0x0E, 0x02, metric_start) + b'\x01\x00\x00'
    packed = header + labels + common + rate + point
    assert loads(packed, to_format='spack', spack_version='1.4') == packed


@pytest.mark.parametrize(
    'factory,kwargs,types_byte',
    [
        ('rate', {}, 0x0D),
        ('histogram_rate', {'hist_type': HistogramType.Explicit, 'buckets': [1]}, 0x19),
    ],
)
def test_registry_rate_start_time(factory, kwargs, types_byte):
    registry = MetricRegistry()
    create = getattr(registry, factory)
    labels = {'name': 'hits'}
    before = int(time.time())
    assert before <= create(labels, **kwargs).start_time <= int(time.time())

    for start_time in (0, 0xFFFFFFFF):
        registry.remove_metric(labels)
        assert create(labels, start_time=start_time, **kwargs).start_time == start_time
        assert create(labels, **kwargs).start_time == start_time
        assert create(labels, start_time=42, **kwargs).start_time == start_time

        packed = dumps(registry, spack_version='1.4')
        metric_offset = 24 + len(b'\x04name\x04hits') + struct.calcsize('<IIB')
        assert struct.unpack_from('<BBI', packed, metric_offset) == (types_byte, 2, start_time)

    for invalid, error in ((-1, OverflowError), (1 << 32, OverflowError), (1.5, TypeError)):
        with pytest.raises(error):
            create({'name': 'invalid'}, start_time=invalid, **kwargs)


def test_unsupported_spack_version():
    with pytest.raises(ValueError, match='1.9'):
        dumps(MetricRegistry(), spack_version='1.9')
