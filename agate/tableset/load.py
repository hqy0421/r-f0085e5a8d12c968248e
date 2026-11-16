import hashlib
import json
import os
from io import StringIO

from agate.exceptions import CorruptSnapshotError, SnapshotNotFoundError
from agate.rows import Row
from agate.table import Table
from agate.tableset import snapshot


@classmethod
def load(cls, dir_path, version=None, encoding='utf-8', **kwargs):
    """
    Read back a :class:`.TableSet` previously written with
    :meth:`.TableSet.publish`.

    The snapshot is read as a consistent whole: the active version is
    determined once, up front, and every file is then read from that single
    version. Because published versions are immutable, a concurrent publish
    can never cause this method to assemble a mixture of two versions — you
    get either the complete previous version or the complete new one.

    The returned :class:`.TableSet` faithfully reproduces what was
    published: nested groupings, group keys and their types, empty tables,
    row names and each table's column types. Text values are preserved
    exactly — empty strings and literal values such as ``NA`` are *not*
    converted to :code:`None` — and numbers are read straight into
    :class:`decimal.Decimal` without passing through :class:`float`.

    :param dir_path:
        Path to the directory snapshots were published to.
    :param version:
        The identifier of a specific published version to load. If not
        specified, the most recently published (active) version is loaded.
        Older versions are never modified or removed by publishing, so they
        remain loadable.
    :param encoding:
        Character encoding of the CSV files.
    :param kwargs:
        Additional keyword arguments are passed through to the CSV reader,
        for example ``field_size_limit``.
    :returns:
        A new :class:`.TableSet`.
    :raises SnapshotNotFoundError:
        If no complete snapshot (or the requested version) exists at
        :code:`dir_path`.
    :raises CorruptSnapshotError:
        If the snapshot is damaged or inconsistent.
    """
    if version is None:
        version = _read_pointer(dir_path)
        from_pointer = True
    else:
        snapshot.validate_version_id(version)
        from_pointer = False

    version_dir = os.path.join(dir_path, snapshot.VERSIONS_DIR_NAME, version)

    if not os.path.isdir(version_dir):
        if from_pointer:
            raise CorruptSnapshotError(
                'The snapshot pointer in %r refers to version %r, but that version is missing '
                'or incomplete.' % (dir_path, version)
            )

        raise SnapshotNotFoundError('Version %r has not been published to %r.' % (version, dir_path))

    manifest = _read_manifest(version_dir, version)

    return _build_node(manifest['root'], version_dir, version, encoding, 'root', kwargs)


def _read_pointer(dir_path):
    """
    Read the ``current`` pointer file to determine the active version. This
    is the only point at which the active version is resolved, so a load in
    progress is never affected by a concurrent publish.
    """
    pointer_path = os.path.join(dir_path, snapshot.POINTER_NAME)

    if not os.path.lexists(pointer_path):
        raise SnapshotNotFoundError('No complete snapshot has been published to %r.' % (dir_path,))

    try:
        with open(pointer_path, encoding='utf-8') as f:
            version = f.read().strip()
    except OSError as e:
        raise CorruptSnapshotError('The snapshot pointer at %r can not be read: %s' % (pointer_path, e))

    try:
        snapshot.validate_version_id(version)
    except ValueError:
        raise CorruptSnapshotError(
            'The snapshot pointer at %r is corrupt: %r is not a valid version id.' % (pointer_path, version)
        )

    return version


def _read_manifest(version_dir, version):
    """
    Read and validate the manifest of a single snapshot version.
    """
    manifest_path = os.path.join(version_dir, snapshot.MANIFEST_NAME)

    try:
        with open(manifest_path, encoding='utf-8') as f:
            manifest = json.load(f)
    except OSError as e:
        raise CorruptSnapshotError('Snapshot version %r is missing its manifest: %s' % (version, e))
    except ValueError as e:
        raise CorruptSnapshotError('The manifest of snapshot version %r is not valid JSON: %s' % (version, e))

    if not isinstance(manifest, dict) or manifest.get('format') != snapshot.MANIFEST_FORMAT:
        raise CorruptSnapshotError('Snapshot version %r does not contain a valid agate manifest.' % (version,))

    if manifest.get('format_version') != snapshot.FORMAT_VERSION:
        raise CorruptSnapshotError(
            'Snapshot version %r uses unsupported format version %r.' % (version, manifest.get('format_version'))
        )

    if manifest.get('version') != version:
        raise CorruptSnapshotError(
            'The manifest of snapshot version %r declares version %r.' % (version, manifest.get('version'))
        )

    if 'root' not in manifest:
        raise CorruptSnapshotError('The manifest of snapshot version %r has no "root".' % (version,))

    return manifest


def _build_node(spec, version_dir, version, encoding, context, csv_kwargs):
    """
    Rebuild one level of the (possibly nested) TableSet structure from its
    manifest description.
    """
    from agate.tableset import TableSet

    if not isinstance(spec, dict):
        raise CorruptSnapshotError('%s: invalid node specification %r.' % (context, spec))

    kind = spec.get('kind')

    if kind == 'table':
        return _build_table(spec, version_dir, encoding, context, csv_kwargs)

    if kind != 'tableset':
        raise CorruptSnapshotError('%s: unknown node kind %r.' % (context, kind))

    key_name = spec.get('key_name')

    if key_name is not None and not isinstance(key_name, str):
        raise CorruptSnapshotError('%s: invalid key_name %r.' % (context, key_name))

    key_type = snapshot.decode_data_type(snapshot.require(spec, 'key_type', dict, context), context)
    children_spec = snapshot.require(spec, 'children', list, context)

    keys = []
    children = []

    for i, child_spec in enumerate(children_spec):
        child_context = '%s[%i]' % (context, i)

        if not isinstance(child_spec, dict) or 'key' not in child_spec or 'node' not in child_spec:
            raise CorruptSnapshotError('%s: invalid child specification.' % (child_context,))

        keys.append(snapshot.decode_value(child_spec['key'], child_context))
        children.append(_build_node(child_spec['node'], version_dir, version, encoding, child_context, csv_kwargs))

    if not children:
        # A TableSet produced by grouping an empty table has no children;
        # its column structure is recorded on the node itself.
        column_names = _decode_column_names(spec, context)
        column_types = _decode_column_types(spec, context)

        if len(column_names) != len(column_types):
            raise CorruptSnapshotError('%s: column_names and column_types have different lengths.' % (context,))

        empty_table = Table([], column_names, column_types)

        return TableSet([empty_table], [], key_name=key_name, key_type=key_type)

    try:
        return TableSet(children, keys, key_name=key_name, key_type=key_type)
    except ValueError as e:
        raise CorruptSnapshotError('%s: %s' % (context, e))


def _build_table(spec, version_dir, encoding, context, csv_kwargs):
    """
    Rebuild a single leaf table from its manifest description and CSV file,
    verifying the file's checksum and shape before parsing it.
    """
    from agate import csv

    relative_path = snapshot.require(spec, 'file', str, context)

    if not snapshot.is_valid_file_reference(relative_path):
        raise CorruptSnapshotError('%s: invalid CSV file reference %r.' % (context, relative_path))

    expected_checksum = snapshot.require(spec, 'sha256', str, context)
    row_count = snapshot.require(spec, 'row_count', int, context)

    if type(row_count) is not int or row_count < 0:
        raise CorruptSnapshotError('%s: invalid row_count %r.' % (context, row_count))

    column_names = _decode_column_names(spec, context)
    column_types = _decode_column_types(spec, context)

    if len(column_names) != len(column_types):
        raise CorruptSnapshotError('%s: column_names and column_types have different lengths.' % (context,))

    row_names_spec = spec.get('row_names')

    if row_names_spec is not None and not isinstance(row_names_spec, list):
        raise CorruptSnapshotError('%s: invalid row_names.' % (context,))

    nulls_spec = snapshot.require(spec, 'nulls', list, context)
    null_positions = set()

    for position in nulls_spec:
        if not isinstance(position, list) or len(position) != 2 or \
                any(type(coordinate) is not int for coordinate in position):
            raise CorruptSnapshotError('%s: invalid null position %r.' % (context, position))

        row_index, column_index = position

        if row_index < 0 or row_index >= row_count or column_index < 0 or column_index >= len(column_names):
            raise CorruptSnapshotError('%s: null position %r is out of bounds.' % (context, position))

        null_positions.add(tuple(position))

    path = os.path.join(version_dir, relative_path)

    try:
        with open(path, 'rb') as f:
            payload = f.read()
    except OSError as e:
        raise CorruptSnapshotError('%s: can not read CSV file %r: %s' % (context, relative_path, e))

    if hashlib.sha256(payload).hexdigest() != expected_checksum:
        raise CorruptSnapshotError(
            '%s: checksum mismatch for %r. The snapshot is damaged; load an older version instead.'
            % (context, relative_path)
        )

    try:
        text = payload.decode(encoding)
    except UnicodeDecodeError as e:
        raise CorruptSnapshotError('%s: CSV file %r is not valid %s: %s' % (context, relative_path, encoding, e))

    csv_rows = list(csv.reader(StringIO(text), **csv_kwargs))

    if not csv_rows:
        header = None
        data_rows = []
    else:
        header = csv_rows[0]
        data_rows = csv_rows[1:]

    if header is not None and header != column_names:
        raise CorruptSnapshotError(
            '%s: CSV header %r does not match the manifest column names %r.' % (context, header, column_names)
        )

    if header is None and (column_names or row_count):
        raise CorruptSnapshotError('%s: CSV file %r is empty.' % (context, relative_path))

    if len(data_rows) != row_count:
        raise CorruptSnapshotError(
            '%s: expected %i rows but found %i.' % (context, row_count, len(data_rows))
        )

    for row_index, data_row in enumerate(data_rows):
        if len(data_row) != len(column_names):
            raise CorruptSnapshotError(
                '%s: row %i has %i values, expected %i.' % (context, row_index, len(data_row), len(column_names))
            )

    row_names = None

    if row_names_spec is not None:
        if len(row_names_spec) != row_count:
            raise CorruptSnapshotError('%s: row_names does not match row_count.' % (context,))

        row_names = [snapshot.decode_value(name_spec, context) for name_spec in row_names_spec]

    rows = []

    for row_index, data_row in enumerate(data_rows):
        values = []

        for column_index, field in enumerate(data_row):
            if (row_index, column_index) in null_positions:
                values.append(None)
            else:
                values.append(snapshot.parse_csv_value(column_types[column_index], field, context))

        rows.append(Row(values, column_names))

    try:
        return Table(rows, column_names, column_types, row_names=row_names, _is_fork=True)
    except ValueError as e:
        raise CorruptSnapshotError('%s: %s' % (context, e))


def _decode_column_names(spec, context):
    """
    Extract and validate a column_names list from a manifest node.
    """
    column_names = snapshot.require(spec, 'column_names', list, context)

    if any(not isinstance(name, str) for name in column_names):
        raise CorruptSnapshotError('%s: column_names must be strings.' % (context,))

    return list(column_names)


def _decode_column_types(spec, context):
    """
    Extract and validate a column_types list from a manifest node.
    """
    column_type_specs = snapshot.require(spec, 'column_types', list, context)

    return [snapshot.decode_data_type(type_spec, context) for type_spec in column_type_specs]
