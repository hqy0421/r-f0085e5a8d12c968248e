"""
Shared implementation of :meth:`.TableSet.publish` and :meth:`.TableSet.load`.

A published snapshot is stored as a versioned directory layout::

    <dir_path>/
        current                     # pointer file containing the active version id
        versions/
            <version_id>/
                manifest.json       # structure, keys, types, row names, nulls, checksums
                data/
                    000000-east.csv # one individually readable CSV per leaf table
                    000001-west.csv
                    ...

A version directory is written to a staging directory first and atomically
renamed into place, after which it is never modified again. The ``current``
pointer file is then swapped atomically, so readers always see either the
previous complete version or the new one, never a mixture of the two.
"""

import os
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from uuid import uuid4
from zoneinfo import ZoneInfo

import isodate

from agate.data_types import Boolean, Date, DateTime, Number, Text, TimeDelta
from agate.exceptions import CorruptSnapshotError, SnapshotSerializationError

#: Value of the ``format`` field in the manifest.
MANIFEST_FORMAT = 'agate-tableset-snapshot'

#: Version of the snapshot format written by this version of agate.
FORMAT_VERSION = 1

#: Name of the pointer file containing the active version id.
POINTER_NAME = 'current'

#: Name of the directory containing all published versions.
VERSIONS_DIR_NAME = 'versions'

#: Name of the manifest file within a version directory.
MANIFEST_NAME = 'manifest.json'

#: Name of the directory within a version directory that holds the CSV files.
DATA_DIR_NAME = 'data'

#: Version ids are restricted so they are always safe to use as a single
#: directory name. (Generated ids look like ``20261116T123045.123456-a1b2c3d4``.)
_VERSION_ID_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z')

#: CSV file references in the manifest must match this pattern, which both
#: proves the manifest was written by agate and prevents a damaged manifest
#: from making the reader escape the version directory.
_FILE_RE = re.compile(r'data/[0-9]{6,}-[A-Za-z0-9_-]{1,64}\.csv\Z')

#: Matches the output of ``str(datetime.timedelta)``, e.g. ``1 day, 1:01:01.000005``.
_TIMEDELTA_RE = re.compile(
    r'\A(?:(?P<days>-?\d+) days?, )?(?P<hours>\d+):(?P<minutes>[0-5]\d):(?P<seconds>[0-5]\d)'
    r'(?:\.(?P<microseconds>\d{6}))?\Z'
)

#: Data type classes that can be serialized into a snapshot manifest.
_DATA_TYPE_CLASSES = {
    'Text': Text,
    'Number': Number,
    'Boolean': Boolean,
    'Date': Date,
    'DateTime': DateTime,
    'TimeDelta': TimeDelta,
}


def new_version_id():
    """
    Generate a unique, roughly sortable version identifier.
    """
    return '%s-%s' % (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%f'), uuid4().hex[:8])


def validate_version_id(version):
    """
    Verify that a version identifier is safe to use as a directory name.

    :raises ValueError:
        If the identifier is not valid.
    """
    if not isinstance(version, str) or not _VERSION_ID_RE.match(version) or '..' in version:
        raise ValueError('%r is not a valid snapshot version id.' % (version,))


def is_valid_file_reference(path):
    """
    Verify that a CSV file reference from a manifest has exactly the shape
    agate writes, so loading can never be tricked into reading files outside
    the version directory.
    """
    return isinstance(path, str) and _FILE_RE.match(path) is not None


def sanitize_label(value):
    """
    Reduce a group key to a safe, human-readable file name fragment. The
    result is purely cosmetic: the numeric index in the file name guarantees
    uniqueness, so keys containing path characters, differing only by case
    or even sanitizing to the same text can never collide.
    """
    label = re.sub(r'[^A-Za-z0-9_-]+', '_', str(value)).strip('_')[:64]

    return label or 'table'


def fsync_path(path):
    """
    Best-effort ``fsync`` of a file or directory, ignoring platforms and
    filesystems that do not support it.
    """
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return

    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def encode_data_type(data_type):
    """
    Serialize a :class:`.DataType` instance into a JSON-compatible dict.

    :raises SnapshotSerializationError:
        If the data type is not one of agate's builtin types.
    """
    cls = type(data_type)

    if cls is Text:
        params = {
            'cast_nulls': data_type.cast_nulls,
            'null_values': list(data_type.null_values)
        }
    elif cls is Number:
        params = {
            'locale': str(data_type.locale),
            'group_symbol': data_type.group_symbol,
            'decimal_symbol': data_type.decimal_symbol,
            'currency_symbols': list(data_type.currency_symbols),
            'no_leading_zeroes': data_type.no_leading_zeroes,
            'null_values': list(data_type.null_values)
        }
    elif cls is Boolean:
        params = {
            'true_values': list(data_type.true_values),
            'false_values': list(data_type.false_values),
            'null_values': list(data_type.null_values)
        }
    elif cls is Date:
        params = {
            'date_format': data_type.date_format,
            'locale': data_type.locale,
            'null_values': list(data_type.null_values)
        }
    elif cls is DateTime:
        timezone_value = data_type.timezone

        if timezone_value is not None:
            if isinstance(timezone_value, ZoneInfo):
                timezone_value = timezone_value.key
            elif timezone_value is timezone.utc:
                timezone_value = 'UTC'
            else:
                raise SnapshotSerializationError(
                    'Can not publish a DateTime column with timezone %r. Only zoneinfo.ZoneInfo '
                    'timezones are supported.' % (timezone_value,)
                )

        params = {
            'datetime_format': data_type.datetime_format,
            'timezone': timezone_value,
            'locale': data_type.locale,
            'null_values': list(data_type.null_values)
        }
    elif cls is TimeDelta:
        params = {
            'null_values': list(data_type.null_values)
        }
    else:
        raise SnapshotSerializationError(
            'Can not publish data of type %s. Only agate\'s builtin data types '
            '(Text, Number, Boolean, Date, DateTime, TimeDelta) are supported.' % cls.__name__
        )

    return {
        'class': cls.__name__,
        'params': params
    }


def decode_data_type(spec, context):
    """
    Reconstruct a :class:`.DataType` instance from its serialized form.

    :raises CorruptSnapshotError:
        If the specification is not valid.
    """
    if not isinstance(spec, dict):
        raise CorruptSnapshotError('%s: invalid data type specification %r.' % (context, spec))

    class_name = spec.get('class')
    params = spec.get('params')

    if not isinstance(class_name, str) or not isinstance(params, dict):
        raise CorruptSnapshotError('%s: invalid data type specification %r.' % (context, spec))

    cls = _DATA_TYPE_CLASSES.get(class_name)

    if cls is None:
        raise CorruptSnapshotError('%s: unknown data type class %r.' % (context, class_name))

    params = dict(params)

    if cls is DateTime and params.get('timezone') is not None:
        if not isinstance(params['timezone'], str):
            raise CorruptSnapshotError('%s: invalid DateTime timezone %r.' % (context, params['timezone']))

        try:
            params['timezone'] = ZoneInfo(params['timezone'])
        except Exception:
            raise CorruptSnapshotError('%s: unknown DateTime timezone %r.' % (context, params['timezone']))

    try:
        return cls(**params)
    except Exception as e:
        raise CorruptSnapshotError('%s: can not reconstruct %s data type: %s' % (context, class_name, e))


def encode_value(value):
    """
    Serialize a group key or row name into a JSON-compatible dict, preserving
    its exact type. Numbers are serialized from :class:`decimal.Decimal`
    directly to string so they never pass through :class:`float`.

    :raises SnapshotSerializationError:
        If the value has an unsupported type.
    """
    if value is None:
        return {'type': 'none', 'value': None}
    if isinstance(value, bool):
        return {'type': 'boolean', 'value': value}
    if isinstance(value, str):
        return {'type': 'text', 'value': value}
    if isinstance(value, Decimal):
        return {'type': 'decimal', 'value': str(value)}
    if isinstance(value, int):
        return {'type': 'int', 'value': value}
    if isinstance(value, float):
        return {'type': 'float', 'value': value}
    if isinstance(value, datetime):
        return {'type': 'datetime', 'value': value.isoformat()}
    if isinstance(value, date):
        return {'type': 'date', 'value': value.isoformat()}
    if isinstance(value, timedelta):
        return {'type': 'timedelta', 'value': [value.days, value.seconds, value.microseconds]}

    raise SnapshotSerializationError(
        'Can not publish key %r of type %s. Keys must be text, numbers, dates, datetimes, '
        'timedeltas, booleans or None.' % (value, type(value).__name__)
    )


def decode_value(spec, context):
    """
    Reconstruct a group key or row name from its serialized form.

    :raises CorruptSnapshotError:
        If the specification is not valid.
    """
    if not isinstance(spec, dict):
        raise CorruptSnapshotError('%s: invalid key specification %r.' % (context, spec))

    value_type = spec.get('type')
    value = spec.get('value')

    if value_type == 'none':
        if value is not None:
            raise CorruptSnapshotError('%s: invalid null key %r.' % (context, spec))
        return None
    if value_type == 'boolean':
        if not isinstance(value, bool):
            raise CorruptSnapshotError('%s: invalid boolean key %r.' % (context, spec))
        return value
    if value_type == 'text':
        if not isinstance(value, str):
            raise CorruptSnapshotError('%s: invalid text key %r.' % (context, spec))
        return value
    if value_type == 'decimal':
        if not isinstance(value, str):
            raise CorruptSnapshotError('%s: invalid decimal key %r.' % (context, spec))
        try:
            return Decimal(value)
        except InvalidOperation:
            raise CorruptSnapshotError('%s: invalid decimal key %r.' % (context, spec))
    if value_type == 'int':
        if type(value) is not int:
            raise CorruptSnapshotError('%s: invalid int key %r.' % (context, spec))
        return value
    if value_type == 'float':
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise CorruptSnapshotError('%s: invalid float key %r.' % (context, spec))
        return float(value)
    if value_type == 'date':
        if not isinstance(value, str):
            raise CorruptSnapshotError('%s: invalid date key %r.' % (context, spec))
        try:
            return isodate.parse_date(value)
        except Exception:
            raise CorruptSnapshotError('%s: invalid date key %r.' % (context, spec))
    if value_type == 'datetime':
        if not isinstance(value, str):
            raise CorruptSnapshotError('%s: invalid datetime key %r.' % (context, spec))
        try:
            return isodate.parse_datetime(value)
        except Exception:
            raise CorruptSnapshotError('%s: invalid datetime key %r.' % (context, spec))
    if value_type == 'timedelta':
        if not isinstance(value, list) or len(value) != 3 or any(type(v) is not int for v in value):
            raise CorruptSnapshotError('%s: invalid timedelta key %r.' % (context, spec))
        return timedelta(days=value[0], seconds=value[1], microseconds=value[2])

    raise CorruptSnapshotError('%s: unknown key type %r.' % (context, value_type))


def parse_csv_value(column_type, text, context):
    """
    Parse a single non-null CSV field back into a Python value using the
    canonical serialized form written by :meth:`.DataType.csvify`, rather
    than the column's own (possibly lossy or locale-dependent) casting rules.
    In particular, text values are returned exactly as they appear, so empty
    strings and literal values such as ``NA`` are never converted to
    :code:`None`, and numbers are parsed straight to :class:`decimal.Decimal`
    without passing through :class:`float`.

    :raises CorruptSnapshotError:
        If the field can not be parsed.
    """
    if isinstance(column_type, Boolean):
        if text == 'True':
            return True
        if text == 'False':
            return False
        raise CorruptSnapshotError('%s: invalid boolean value %r.' % (context, text))

    if isinstance(column_type, Number):
        try:
            return Decimal(text)
        except InvalidOperation:
            raise CorruptSnapshotError('%s: invalid number value %r.' % (context, text))

    if isinstance(column_type, DateTime):
        try:
            return isodate.parse_datetime(text)
        except Exception:
            raise CorruptSnapshotError('%s: invalid datetime value %r.' % (context, text))

    if isinstance(column_type, Date):
        try:
            return isodate.parse_date(text)
        except Exception:
            raise CorruptSnapshotError('%s: invalid date value %r.' % (context, text))

    if isinstance(column_type, TimeDelta):
        match = _TIMEDELTA_RE.match(text)

        if match is None:
            raise CorruptSnapshotError('%s: invalid timedelta value %r.' % (context, text))

        return timedelta(
            days=int(match.group('days') or 0),
            hours=int(match.group('hours')),
            minutes=int(match.group('minutes')),
            seconds=int(match.group('seconds')),
            microseconds=int(match.group('microseconds') or 0)
        )

    # Text (and any other type): the CSV field is the value, unmodified.
    return text


def require(spec, key, types, context):
    """
    Fetch a required field from a manifest structure, raising
    :class:`.CorruptSnapshotError` if it is missing or has the wrong type.
    """
    if not isinstance(spec, dict) or key not in spec:
        raise CorruptSnapshotError('%s: missing required field %r.' % (context, key))

    value = spec[key]

    if not isinstance(value, types):
        raise CorruptSnapshotError('%s: field %r has the wrong type.' % (context, key))

    return value
