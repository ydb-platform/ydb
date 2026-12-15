from util.generic.string cimport TString, TStringBuf
from util.generic.ptr cimport THolder

from cython.operator cimport dereference as deref

import sys

from datetime import datetime
from os import dup

if sys.version_info.major >= 3:
    from datetime import timezone
    EPOCH_AWARE = datetime.fromtimestamp(0, tz=timezone.utc)
    EPOCH_NAIVE = EPOCH_AWARE.replace(tzinfo=None)
else:
    EPOCH_NAIVE = datetime.utcfromtimestamp(0)


cdef extern from "util/stream/fwd.h" nogil:
    cdef cppclass TAdaptivelyBuffered[T]:
        TAdaptivelyBuffered(TFile) except +

    ctypedef TAdaptivelyBuffered[TUnbufferedFileOutput] TFileOutput

cdef extern from "util/stream/mem.h" nogil:
    cdef cppclass TMemoryInput:
        TMemoryInput(const TStringBuf buf)


cdef extern from "util/stream/file.h" nogil:
    cdef cppclass TUnbufferedFileOutput:
        TUnbufferedFileOutput(TFile)

    cdef cppclass TFileInput:
        TFileInput(TFile) except +


cdef extern from "util/stream/str.h" nogil:
    cdef cppclass TStringStream:
        const TString& Str() const


cdef class Encoder:
    cdef IMetricEncoder* native(self):
        return self.__wrapped.Get()

    def close(self):
        deref(self.__wrapped.Get()).Close()

    def dumps(self):
        return (<TStringStream&?>deref(self.__stream.Get())).Str()

    cdef _make_stream(self, py_stream):
        if py_stream is not None:
            fd = Duplicate(py_stream.fileno())

            self.__file.Reset(new TFile(fd))
            f = self.__file.Get()
            self.__stream.Reset(<IOutputStream*>(new TFileOutput(deref(f))))
        else:
            self.__stream.Reset(<IOutputStream*>(new TStringStream()))

    @staticmethod
    cdef Encoder create_spack(object stream, ETimePrecision precision, ECompression compression,
                              object spack_version='1.1'):
        cdef Encoder wrapper = Encoder.__new__(Encoder)
        wrapper._make_stream(stream)

        if spack_version == '1.1':
            wrapper.__wrapped = EncoderSpackV1(wrapper.__stream.Get(), precision, compression)
        elif spack_version == '1.2':
            wrapper.__wrapped = EncoderSpackV12(wrapper.__stream.Get(), precision, compression)
        elif spack_version == '1.3':
            wrapper.__wrapped = EncoderSpackV13(wrapper.__stream.Get(), precision, compression)
        elif spack_version == '1.4':
            wrapper.__wrapped = EncoderSpackV14(wrapper.__stream.Get(), precision, compression)
        else:
            raise ValueError("Unsupported SPACK version {!r}".format(spack_version))

        return wrapper

    @staticmethod
    cdef Encoder create_json(object stream, int indent):
        cdef Encoder wrapper = Encoder.__new__(Encoder)
        wrapper._make_stream(stream)

        wrapper.__wrapped = EncoderJson(wrapper.__stream.Get(), indent)

        return wrapper

    @staticmethod
    cdef Encoder create_prometheus(object stream, bytes metricNameLabel):
        cdef Encoder wrapper = Encoder.__new__(Encoder)
        wrapper._make_stream(stream)

        wrapper.__wrapped = EncoderPrometheus(wrapper.__stream.Get(), TStringBuf(metricNameLabel))

        return wrapper


cpdef Encoder create_json_encoder(object stream, int indent):
    return Encoder.create_json(stream, indent)


cdef class TimePrecision:
    Millis = <int>MILLIS
    Seconds = <int>SECONDS

    @staticmethod
    cdef ETimePrecision to_native(int p) except *:
        if p == TimePrecision.Millis:
            return MILLIS
        elif p == TimePrecision.Seconds:
            return SECONDS

        raise ValueError('Unsupported TimePrecision value')

cdef class Compression:
    Identity = <int>IDENTITY
    Lz4 = <int>LZ4
    Zlib = <int>ZLIB
    Zstd = <int>ZSTD

    @staticmethod
    cdef ECompression to_native(int p) except *:
        if p == Compression.Identity:
            return IDENTITY
        elif p == Compression.Lz4:
            return LZ4
        elif p == Compression.Zlib:
            return ZLIB
        elif p == Compression.Zstd:
            return ZSTD

        raise ValueError('Unsupported Compression value')


# XXX: timestamps
def dump(registry, fp, format='spack', **kwargs):
    """
    Dumps metrics held by the metric registry to a file. Output can be additionally
    adjusted using kwargs, which may differ depending on the selected format.

    :param registry: Metric registry object
    :param fp: File descriptor to serialize to
    :param format: Format to serialize to (allowed values: spack, json, prometheus). Default: spack

    Keyword arguments:
    :param time_precision: Time precision (spack)
    :param compression: Compression codec (spack)
    :param spack_version: Output SPACK version ('1.1' by default, '1.2', '1.3' or '1.4').
        Version '1.2' requires a 'name' label on each metric.
    :param indent: Pretty-print indentation for object members and arrays (json)
    :param timestamp: Metric timestamp datetime
    :param metric_name_label: Name of the label used as the prometheus metric name
    :returns: Nothing
    """
    if not hasattr(fp, 'fileno'):
        raise TypeError('Expected a file-like object, but got ' + str(type(fp)))

    if format == 'spack':
        time_precision = TimePrecision.to_native(kwargs.get('time_precision', TimePrecision.Seconds))
        compression = Compression.to_native(kwargs.get('compression', Compression.Identity))
        encoder = Encoder.create_spack(fp, time_precision, compression, kwargs.get('spack_version', '1.1'))
    elif format == 'json':
        indent = int(kwargs.get('indent', 0))
        encoder = Encoder.create_json(fp, indent)
    elif format == 'prometheus':
        metric_name_label = kwargs.get('metric_name_label', 'sensor').encode()
        encoder = Encoder.create_prometheus(fp, metric_name_label)
    timestamp = kwargs.get('timestamp', EPOCH_NAIVE)

    try:
        registry.accept(timestamp, encoder)
    finally:
        encoder.close()


def dumps(registry, format='spack', **kwargs):
    """
    Dumps metrics held by the metric registry to a string. Output can be additionally
    adjusted using kwargs, which may differ depending on the selected format.

    :param registry: Metric registry object
    :param format: Format to serialize to (allowed values: spack, json, prometheus). Default: spack

    Keyword arguments:
    :param time_precision: Time precision (spack)
    :param compression: Compression codec (spack)
    :param spack_version: Output SPACK version ('1.1' by default, '1.2', '1.3' or '1.4').
        Version '1.2' requires a 'name' label on each metric.
    :param indent: Pretty-print indentation for object members and arrays (json)
    :param timestamp: Metric timestamp datetime
    :param metric_name_label: Name of the label used as the prometheus metric name
    :returns: A string of the specified format
    """
    if format == 'spack':
        time_precision = TimePrecision.to_native(kwargs.get('time_precision', TimePrecision.Seconds))
        compression = Compression.to_native(kwargs.get('compression', Compression.Identity))
        encoder = Encoder.create_spack(None, time_precision, compression, kwargs.get('spack_version', '1.1'))
    elif format == 'json':
        indent = int(kwargs.get('indent', 0))
        encoder = Encoder.create_json(None, indent)
    elif format == 'prometheus':
        metric_name_label = kwargs.get('metric_name_label', 'sensor').encode()
        encoder = Encoder.create_prometheus(None, metric_name_label)
    timestamp = kwargs.get('timestamp', EPOCH_NAIVE)

    try:
        registry.accept(timestamp, encoder)
    finally:
        encoder.close()

    s = encoder.dumps()

    return s


def load(fp, from_format='spack', to_format='json', **kwargs):
    """
    Converts metrics from one format to another.

    :param fp: File to load data from
    :param from_format: Source string format (allowed values: json, spack, unistat). Default: spack
    :param to_format: Target format (allowed values: json, spack). Default: json

    Keyword arguments:
    :param spack_version: Target SPACK version, as in loads().
    :param metric_name_label: Name of the label used as the prometheus metric name
    :returns: a string containing metrics in the specified format
    """
    if to_format == 'spack':
        return loads(fp.read(), from_format, to_format, **kwargs)
    if from_format == to_format:
        return fp.read()

    cdef THolder[TFile] file
    file.Reset(new TFile(Duplicate(fp.fileno())))

    cdef THolder[TFileInput] input
    input.Reset(new TFileInput(deref(file.Get())))

    if to_format == 'json':
        encoder = Encoder.create_json(None, 0)
    elif to_format == 'prometheus':
        metric_name_label = kwargs.get('metric_name_label', 'sensor').encode()
        encoder = Encoder.create_prometheus(None, metric_name_label)
    else:
        raise ValueError('Unsupported format ' + to_format)

    if from_format == 'spack':
        DecodeSpackV1(<IInputStream*>(input.Get()), <IMetricConsumer*?>encoder.native())
    elif from_format == 'json':
        s = open(fp, 'r').read()
        DecodeJson(TStringBuf(s), <IMetricConsumer*?>encoder.native())
    elif from_format == 'unistat':
        s = open(fp, 'r').read()
        DecodeJson(TStringBuf(s), <IMetricConsumer*?>encoder.native())

    else:
        raise ValueError('Unsupported format ' + from_format)

    encoder.close()
    s = encoder.dumps()

    return s


def loads(s, from_format='spack', to_format='json', compression=Compression.Identity, **kwargs):
    """
    Converts metrics from one format to another.

    :param s: String to load from
    :param from_format: Source string format (allowed values: json, spack, unistat). Default: spack
    :param to_format: Target format (allowed values: json, spack). Default: json

    Keyword arguments:
    :param spack_version: Target SPACK version ('1.1' by default, '1.2', '1.3' or '1.4').
        When both formats are SPACK, passing a version requests re-encoding.
    :param metric_name_label: Name of the label used as the prometheus metric name
    :returns: a string containing metrics in the specified format
    """
    if from_format == to_format and (to_format != 'spack' or 'spack_version' not in kwargs):
        return s

    if sys.version_info[0] >= 3 and not isinstance(s, bytes):
        s = s.encode('iso-8859-15')

    cdef THolder[TMemoryInput] input

    if to_format == 'json':
        encoder = Encoder.create_json(None, 0)
    elif to_format == 'spack':
        spack_version = kwargs.get('spack_version', '1.1')
        comp = Compression.to_native(compression)
        precision = MILLIS if from_format == 'spack' else SECONDS
        encoder = Encoder.create_spack(None, precision, comp, spack_version)
        if spack_version == '1.4':
            encoder.native().OnCommonStartTimeSeconds(0)
    elif to_format == 'prometheus':
        metric_name_label = kwargs.get('metric_name_label', 'sensor').encode()
        encoder = Encoder.create_prometheus(None, metric_name_label)
    else:
        raise ValueError('Unsupported format ' + to_format)

    cdef IMetricConsumer* consumer = <IMetricConsumer*?>encoder.native()
    try:
        if from_format == 'spack':
            input.Reset(new TMemoryInput(s))
            DecodeSpackV1(<IInputStream*>(input.Get()), consumer)
        elif from_format == 'json':
            DecodeJson(TStringBuf(s), consumer)
        elif from_format == 'unistat':
            if to_format == 'spack' and spack_version == '1.2':
                DecodeUnistat(TStringBuf(s), consumer, TStringBuf(b'name'))
            else:
                DecodeUnistat(TStringBuf(s), consumer)
        else:
            raise ValueError('Unsupported format ' + from_format)
    finally:
        encoder.close()
    s = encoder.dumps()

    return s
