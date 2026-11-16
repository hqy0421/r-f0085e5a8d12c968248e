import hashlib
import json
import os
import shutil
from itertools import count
from uuid import uuid4

from agate.exceptions import SnapshotError, SnapshotSerializationError
from agate.table import Table
from agate.tableset import snapshot


def publish(self, dir_path, version=None):
    """
    Atomically publish this :class:`.TableSet` as a complete, self-describing
    snapshot that can be read back with :meth:`.TableSet.load`.

    Unlike :meth:`.TableSet.to_csv`, which overwrites files one by one,
    publishing is all-or-nothing: the data, the (possibly nested) grouping
    structure and all type information take effect together. The snapshot is
    assembled in a private staging directory and atomically moved into place,
    so a failed or interrupted publish leaves readers seeing the previous
    complete version. Once published, a version is never modified, so a
    reader that is still reading an older version can never observe a
    mixture of two versions. Old versions are kept until you delete them
    yourself.

    The layout written is::

        <dir_path>/
            current                     # pointer to the active version
            versions/
                <version_id>/
                    manifest.json       # structure, keys, types, checksums
                    data/
                        000000-east.csv # one readable CSV per leaf table
                        ...

    Each leaf table is written as a plain CSV that can also be read on its
    own (for example with :meth:`.Table.from_csv`). File names are assigned
    sequentially rather than derived from group keys, so keys containing
    path characters (``/``, ``..``, ...) or keys that differ only by type
    can never collide or escape the snapshot directory. The mapping from
    group keys to files is recorded in the manifest.

    :param dir_path:
        Path to the directory that holds (or will hold) the published
        snapshots. Created if it does not exist.
    :param version:
        An explicit version identifier to publish as. If not specified, a
        unique identifier is generated. Reusing an existing identifier is an
        error: published versions are immutable.
    :returns:
        The version identifier that was published.
    """
    if version is None:
        version = snapshot.new_version_id()
    else:
        snapshot.validate_version_id(version)

    versions_dir = os.path.join(dir_path, snapshot.VERSIONS_DIR_NAME)
    final_dir = os.path.join(versions_dir, version)

    if os.path.lexists(final_dir):
        raise SnapshotError(
            'Version %r has already been published to %r. Published versions are immutable; '
            'publish again with a new version id.' % (version, dir_path)
        )

    staging_dir = os.path.join(versions_dir, '.tmp-%s-%s' % (version, uuid4().hex[:8]))
    data_dir = os.path.join(staging_dir, snapshot.DATA_DIR_NAME)

    os.makedirs(data_dir)

    try:
        root = _write_node(self, data_dir, count())

        manifest = {
            'format': snapshot.MANIFEST_FORMAT,
            'format_version': snapshot.FORMAT_VERSION,
            'version': version,
            'root': root
        }

        manifest_path = os.path.join(staging_dir, snapshot.MANIFEST_NAME)

        with open(manifest_path, 'w', encoding='utf-8') as f:
            json.dump(manifest, f, ensure_ascii=False, indent=1)
            f.write('\n')
            f.flush()
            os.fsync(f.fileno())

        snapshot.fsync_path(data_dir)

        # Atomically make the complete version visible...
        os.replace(staging_dir, final_dir)
        snapshot.fsync_path(versions_dir)

        # ...then atomically activate it.
        _write_pointer(dir_path, version)
    except BaseException:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise

    return version


def _write_node(node, data_dir, counter, key_hint=None):
    """
    Serialize one level of the (possibly nested) TableSet structure, writing
    leaf tables to CSV files and returning the manifest description of the
    node.
    """
    if isinstance(node, Table):
        return _write_table(node, data_dir, counter, key_hint)

    if node.key_name is not None and not isinstance(node.key_name, str):
        raise SnapshotSerializationError(
            'Can not publish a TableSet with key_name %r. key_name must be a string or None.' % (node.key_name,)
        )

    children = []

    for key, child in node.items():
        children.append({
            'key': snapshot.encode_value(key),
            'node': _write_node(child, data_dir, counter, key)
        })

    return {
        'kind': 'tableset',
        'key_name': node.key_name,
        'key_type': snapshot.encode_data_type(node.key_type),
        'column_names': list(node.column_names),
        'column_types': [snapshot.encode_data_type(column_type) for column_type in node.column_types],
        'children': children
    }


def _write_table(table, data_dir, counter, key_hint):
    """
    Write a single leaf table to its CSV file and return the manifest
    description of it, including everything CSV can not faithfully
    round-trip: column types, row names and the positions of null values.
    """
    index = next(counter)
    label = snapshot.sanitize_label(key_hint if key_hint is not None else 'table')
    relative_path = '%s/%06d-%s.csv' % (snapshot.DATA_DIR_NAME, index, label)
    path = os.path.join(data_dir, os.path.basename(relative_path))

    table.to_csv(path)
    snapshot.fsync_path(path)

    with open(path, 'rb') as f:
        digest = hashlib.sha256(f.read()).hexdigest()

    nulls = []

    for row_index, row in enumerate(table.rows):
        for column_index, value in enumerate(row):
            if value is None:
                nulls.append([row_index, column_index])

    row_names = table.rows.keys()

    return {
        'kind': 'table',
        'file': relative_path,
        'sha256': digest,
        'row_count': len(table.rows),
        'column_names': list(table.column_names),
        'column_types': [snapshot.encode_data_type(column_type) for column_type in table.column_types],
        'row_names': None if row_names is None else [snapshot.encode_value(name) for name in row_names],
        'nulls': nulls
    }


def _write_pointer(dir_path, version):
    """
    Atomically replace the ``current`` pointer file so it refers to the
    newly published version.
    """
    pointer_path = os.path.join(dir_path, snapshot.POINTER_NAME)
    tmp_path = os.path.join(dir_path, '.%s.tmp-%s' % (snapshot.POINTER_NAME, uuid4().hex[:8]))

    try:
        with open(tmp_path, 'w', encoding='utf-8') as f:
            f.write('%s\n' % version)
            f.flush()
            os.fsync(f.fileno())

        os.replace(tmp_path, pointer_path)
        snapshot.fsync_path(dir_path)
    except BaseException:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        raise
