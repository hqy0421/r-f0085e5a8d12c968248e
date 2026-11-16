import json
import os
import shutil
import sys
import tempfile
from datetime import date, datetime, timedelta
from decimal import Decimal
from unittest import mock

# The package attribute agate.tableset.load is shadowed by the classmethod,
# so the module itself must be fetched from sys.modules.
import agate.tableset.load  # noqa: F401
from agate import Table, TableSet
from agate.data_types import Boolean, Date, DateTime, Number, Text, TimeDelta
from agate.data_types.base import DataType
from agate.exceptions import CorruptSnapshotError, SnapshotError, SnapshotNotFoundError, SnapshotSerializationError
from agate.testcase import AgateTestCase

load_module = sys.modules['agate.tableset.load']


class TestPublish(AgateTestCase):
    def setUp(self):
        self.dir_path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir_path, True)

        self.column_names = ['letter', 'number']
        self.column_types = [Text(), Number()]

        self.tables = {
            'table1': Table((('a', 1), ('a', 3), ('b', 2)), self.column_names, self.column_types),
            'table2': Table((('b', 0), ('a', 2), ('c', 5)), self.column_names, self.column_types),
            'table3': Table((('a', 1), ('a', 2), ('c', 3)), self.column_names, self.column_types)
        }

    def make_tableset(self, **kwargs):
        return TableSet(self.tables.values(), self.tables.keys(), **kwargs)

    def version_dir(self, version):
        return os.path.join(self.dir_path, 'versions', version)

    def test_publish_and_load(self):
        tableset = self.make_tableset(key_name='letter', key_type=Text())

        version = tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertEqual(loaded.keys(), tableset.keys())
        self.assertEqual(loaded.key_name, 'letter')
        self.assertIsInstance(loaded.key_type, Text)

        for name in self.tables:
            self.assertColumnNames(loaded[name], self.column_names)
            self.assertColumnTypes(loaded[name], (Text, Number))
            self.assertEqual(list(loaded[name].rows), list(self.tables[name].rows))

        # The returned version id identifies the snapshot
        self.assertEqual(version, open(os.path.join(self.dir_path, 'current')).read().strip())
        self.assertTrue(os.path.isdir(self.version_dir(version)))

    def test_load_explicit_version(self):
        self.make_tableset().publish(self.dir_path, version='v1')

        loaded = TableSet.load(self.dir_path, version='v1')

        self.assertEqual(loaded.keys(), tuple(self.tables.keys()))

    def test_publish_explicit_version_is_immutable(self):
        tableset = self.make_tableset()
        tableset.publish(self.dir_path, version='v1')

        with self.assertRaises(SnapshotError):
            tableset.publish(self.dir_path, version='v1')

    def test_invalid_version_ids(self):
        tableset = self.make_tableset()

        for bad in ('../evil', 'a/b', 'a\\b', '', '.', '..', '.hidden'):
            with self.assertRaises(ValueError):
                tableset.publish(self.dir_path, version=bad)

            with self.assertRaises(ValueError):
                TableSet.load(self.dir_path, version=bad)

    def test_load_not_published(self):
        with self.assertRaises(SnapshotNotFoundError):
            TableSet.load(self.dir_path)

        with self.assertRaises(SnapshotNotFoundError):
            TableSet.load(os.path.join(self.dir_path, 'does-not-exist'))

        # SnapshotNotFoundError is also an OSError for convenience
        with self.assertRaises(OSError):
            TableSet.load(self.dir_path)

    def test_load_missing_version(self):
        self.make_tableset().publish(self.dir_path)

        with self.assertRaises(SnapshotNotFoundError):
            TableSet.load(self.dir_path, version='no-such-version')

    def test_leaf_csvs_are_individually_readable(self):
        self.make_tableset().publish(self.dir_path, version='v1')

        path = os.path.join(self.version_dir('v1'), 'data', '000000-table1.csv')
        table = Table.from_csv(path)

        self.assertColumnNames(table, self.column_names)
        self.assertEqual(list(table.rows), list(self.tables['table1'].rows))

    def test_old_versions_are_preserved(self):
        v1 = self.make_tableset().publish(self.dir_path)

        changed = {
            'only': Table((('z', 9),), self.column_names, self.column_types)
        }
        v2 = TableSet(changed.values(), changed.keys()).publish(self.dir_path)

        self.assertNotEqual(v1, v2)

        # The active version is the new one...
        loaded = TableSet.load(self.dir_path)
        self.assertEqual(loaded.keys(), ('only',))

        # ...but the old version is still fully intact
        old = TableSet.load(self.dir_path, version=v1)
        self.assertEqual(old.keys(), tuple(self.tables.keys()))
        self.assertEqual(list(old['table1'].rows), list(self.tables['table1'].rows))

    def test_interrupted_publish_keeps_previous_version(self):
        v1 = self.make_tableset().publish(self.dir_path)

        original_to_csv = Table.to_csv
        calls = []

        def failing_to_csv(self, path, **kwargs):
            calls.append(path)
            if len(calls) == 2:
                raise IOError('simulated failure mid-publish')
            return original_to_csv(self, path, **kwargs)

        with mock.patch.object(Table, 'to_csv', failing_to_csv):
            with self.assertRaises(IOError):
                TableSet(self.tables.values(), ('x', 'y', 'z')).publish(self.dir_path)

        # The previous version is still active and complete
        loaded = TableSet.load(self.dir_path)
        self.assertEqual(loaded.keys(), tuple(self.tables.keys()))
        self.assertEqual(list(loaded['table2'].rows), list(self.tables['table2'].rows))

        # The pointer was never touched and no staging residue remains
        self.assertEqual(open(os.path.join(self.dir_path, 'current')).read().strip(), v1)
        self.assertEqual(os.listdir(os.path.join(self.dir_path, 'versions')), [v1])

    def test_concurrent_publish_does_not_mix_snapshot(self):
        tables_v2 = {'v2': Table((('x', 1),), self.column_names, self.column_types)}
        tables_v3 = {'v3': Table((('y', 2),), self.column_names, self.column_types)}

        self.make_tableset().publish(self.dir_path)
        TableSet(tables_v2.values(), tables_v2.keys()).publish(self.dir_path)

        # Simulate a publish of v3 happening in the middle of a load, after
        # the active version has been resolved but before any data is read.
        real_read_pointer = load_module._read_pointer

        def interleaved_read_pointer(dir_path):
            version = real_read_pointer(dir_path)
            TableSet(tables_v3.values(), tables_v3.keys()).publish(dir_path)
            return version

        with mock.patch.object(load_module, '_read_pointer', interleaved_read_pointer):
            loaded = TableSet.load(self.dir_path)

        # The load must see the complete v2 snapshot, not a v2/v3 mixture
        self.assertEqual(loaded.keys(), ('v2',))
        self.assertEqual(list(loaded['v2'].rows), list(tables_v2['v2'].rows))

        # And the next load sees the complete v3
        loaded = TableSet.load(self.dir_path)
        self.assertEqual(loaded.keys(), ('v3',))

    def test_empty_string_and_na_are_not_none(self):
        values = ['', 'NA', 'na', 'N/A', 'null', 'None', 'none', '.', 'real', None]
        column_types = [Text(cast_nulls=False)]
        table = Table([(v,) for v in values], ['text'], column_types)
        tableset = TableSet([table], ['only'])

        tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertEqual([row[0] for row in loaded['only'].rows], values)
        self.assertIs(loaded['only'].rows[0][0], '')
        self.assertIsNone(loaded['only'].rows[9][0])
        self.assertColumnTypes(loaded['only'], (Text,))
        self.assertFalse(loaded['only'].column_types[0].cast_nulls)

    def test_special_characters_in_text_round_trip(self):
        values = ['a,b', 'say "hi"', 'line1\nline2', 'tab\there', '日本語', 'back\\slash', ' padded ', 'NA ']
        table = Table([(v,) for v in values], ['text'], [Text(cast_nulls=False)])
        tableset = TableSet([table], ['only'])

        tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertEqual([row[0] for row in loaded['only'].rows], values)

    def test_decimal_never_passes_through_float(self):
        precise = Decimal('3.1415926535897932384626433832795028841971')
        trailing = Decimal('1.10')
        table = Table([(precise,), (trailing,)], ['number'], [Number()])
        tableset = TableSet([table], ['only'])

        version = tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertEqual(loaded['only'].rows[0][0], precise)
        self.assertIsInstance(loaded['only'].rows[0][0], Decimal)
        self.assertEqual(loaded['only'].rows[1][0], trailing)
        self.assertEqual(str(loaded['only'].rows[1][0]), '1.10')

        # The full precision is in the CSV itself, not just the manifest
        with open(os.path.join(self.version_dir(version), 'data', '000000-only.csv')) as f:
            self.assertIn('3.1415926535897932384626433832795028841971', f.read())

    def test_all_column_types_round_trip(self):
        column_names = ['text', 'number', 'boolean', 'date', 'datetime', 'timedelta']
        column_types = [Text(), Number(), Boolean(), Date(date_format='%Y-%m-%d'), DateTime(), TimeDelta()]
        rows = [
            ('a', Decimal('1.5'), True, date(2024, 1, 15), datetime(2024, 1, 15, 10, 30, 5, 123456),
             timedelta(days=1, seconds=3661, microseconds=5)),
            ('b', Decimal('-2'), False, date(1999, 12, 31), datetime(2000, 1, 1, 0, 0, 0), timedelta(0)),
            (None, None, None, None, None, None)
        ]
        table = Table(rows, column_names, column_types)
        tableset = TableSet([table], ['only'])

        tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)['only']

        self.assertColumnTypes(loaded, (Text, Number, Boolean, Date, DateTime, TimeDelta))
        self.assertEqual(loaded.column_types[3].date_format, '%Y-%m-%d')

        for i, row in enumerate(rows):
            self.assertEqual(tuple(loaded.rows[i]), row)

    def test_type_settings_are_preserved(self):
        column_types = [
            Text(cast_nulls=False, null_values=('nothing',)),
            Number(no_leading_zeroes=True),
            Text()
        ]
        table = Table([('a', 1, 'x')], ['a', 'b', 'c'], column_types)
        tableset = TableSet([table], ['only'])

        tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)['only']

        self.assertFalse(loaded.column_types[0].cast_nulls)
        self.assertEqual(loaded.column_types[0].null_values, ['nothing'])
        self.assertTrue(loaded.column_types[1].no_leading_zeroes)
        self.assertTrue(loaded.column_types[2].cast_nulls)

    def test_locale_and_timezone_type_settings_are_preserved(self):
        from zoneinfo import ZoneInfo

        column_types = [Number(locale='de_DE'), DateTime(timezone=ZoneInfo('Asia/Shanghai'))]
        table = Table([(Decimal('1.5'), datetime(2024, 1, 15, 10, 30))], ['n', 'dt'], column_types)
        tableset = TableSet([table], ['only'])

        tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)['only']

        self.assertEqual(str(loaded.column_types[0].locale), 'de_DE')
        self.assertEqual(loaded.column_types[1].timezone, ZoneInfo('Asia/Shanghai'))
        self.assertEqual(loaded.rows[0][0], Decimal('1.5'))
        self.assertEqual(loaded.rows[0][1], datetime(2024, 1, 15, 10, 30))

    def test_key_name_none_round_trip(self):
        tableset = TableSet(self.tables.values(), self.tables.keys(), key_name=None)

        tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertIsNone(loaded.key_name)
        self.assertEqual(loaded.keys(), tuple(self.tables.keys()))

    def test_empty_table_round_trip(self):
        empty = Table([], self.column_names, self.column_types)
        tableset = TableSet([empty, self.tables['table1']], ['empty', 'table1'])

        tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertEqual(len(loaded['empty'].rows), 0)
        self.assertColumnNames(loaded['empty'], self.column_names)
        self.assertColumnTypes(loaded['empty'], (Text, Number))
        self.assertEqual(list(loaded['table1'].rows), list(self.tables['table1'].rows))

    def test_empty_grouped_tableset_round_trip(self):
        # group_by on an empty table produces a TableSet with no children
        tableset = Table([], self.column_names, self.column_types).group_by('letter')

        self.assertEqual(len(tableset.items()), 0)

        tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertEqual(len(loaded.items()), 0)
        self.assertEqual(loaded.key_name, 'letter')
        self.assertColumnNames(loaded[0], self.column_names)
        self.assertColumnTypes(loaded[0], (Text, Number))

    def test_row_names_round_trip(self):
        table = Table((('a', 1), ('b', 2)), self.column_names, self.column_types, row_names=['r1', 'r2'])
        tableset = TableSet([table], ['only'])

        tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertRowNames(loaded['only'], ('r1', 'r2'))
        self.assertEqual(loaded['only'].rows['r2'][0], 'b')

    def test_typed_row_names_round_trip(self):
        table = Table((('a', 1), ('b', 2)), self.column_names, self.column_types, row_names='number')
        self.assertEqual(table.row_names, (Decimal('1'), Decimal('2')))

        tableset = TableSet([table], ['only'])
        tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertRowNames(loaded['only'], (Decimal('1'), Decimal('2')))
        self.assertIsInstance(loaded['only'].row_names[0], Decimal)

    def test_nested_groupings_round_trip(self):
        rows = [
            ('east', 1, Decimal('10')),
            ('east', 2, Decimal('20')),
            ('west', 1, Decimal('30'))
        ]
        table = Table(rows, ['region', 'month', 'amount'], [Text(), Number(), Number()])
        nested = table.group_by('region').group_by('month')

        nested.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertIsInstance(loaded, TableSet)
        self.assertEqual(loaded.key_name, 'region')
        self.assertIsInstance(loaded.key_type, Text)
        self.assertEqual(loaded.keys(), ('east', 'west'))

        inner = loaded['east']
        self.assertIsInstance(inner, TableSet)
        self.assertEqual(inner.key_name, 'month')
        self.assertIsInstance(inner.key_type, Number)
        self.assertEqual(inner.keys(), (Decimal('1'), Decimal('2')))
        self.assertIsInstance(inner.keys()[0], Decimal)

        leaf = inner[Decimal('2')]
        self.assertIsInstance(leaf, Table)
        self.assertEqual(list(leaf.rows), [('east', Decimal('2'), Decimal('20'))])

    def test_keys_with_path_characters_do_not_cross_files(self):
        keys = ['a/b', '..', '.', 'a\\b', '', 'x.csv', 'a b', 'a..b', '日本語']
        tables = [Table((('x', i),), self.column_names, self.column_types) for i in range(len(keys))]
        tableset = TableSet(tables, keys)

        version = tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertEqual(loaded.keys(), tuple(keys))

        for i, key in enumerate(keys):
            self.assertEqual(loaded[key].rows[0]['number'], Decimal(i))

        # Every written file is inside the version's data directory
        data_dir = os.path.join(self.version_dir(version), 'data')
        for root, dirs, files in os.walk(self.dir_path):
            for name in files:
                path = os.path.join(root, name)
                if name.endswith('.csv'):
                    self.assertEqual(os.path.dirname(path), data_dir)

        # One CSV per table, none collided
        self.assertEqual(len(os.listdir(data_dir)), len(keys))

    def test_same_named_keys_of_different_types_do_not_cross_files(self):
        keys = [Decimal('1'), '1', date(2024, 1, 1), None]
        tables = [Table((('x', i),), self.column_names, self.column_types) for i in range(len(keys))]
        tableset = TableSet(tables, keys, key_type=Number())

        version = tableset.publish(self.dir_path)
        loaded = TableSet.load(self.dir_path)

        self.assertEqual(loaded.keys(), tuple(keys))
        self.assertIsInstance(loaded.keys()[0], Decimal)
        self.assertIsInstance(loaded.keys()[1], str)
        self.assertIsInstance(loaded.keys()[2], date)
        self.assertIsNone(loaded.keys()[3])

        self.assertEqual(loaded[Decimal('1')].rows[0]['number'], Decimal(0))
        self.assertEqual(loaded['1'].rows[0]['number'], Decimal(1))

        self.assertEqual(len(os.listdir(os.path.join(self.version_dir(version), 'data'))), len(keys))

    def test_corrupt_csv_checksum(self):
        version = self.make_tableset().publish(self.dir_path)

        path = os.path.join(self.version_dir(version), 'data', '000000-table1.csv')
        with open(path, 'rb') as f:
            payload = bytearray(f.read())
        payload[-2] = ord('X')
        with open(path, 'wb') as f:
            f.write(payload)

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path)

    def test_truncated_csv(self):
        version = self.make_tableset().publish(self.dir_path)

        path = os.path.join(self.version_dir(version), 'data', '000001-table2.csv')
        with open(path) as f:
            lines = f.readlines()
        with open(path, 'w') as f:
            f.writelines(lines[:-1])

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path)

    def test_missing_csv(self):
        version = self.make_tableset().publish(self.dir_path)

        os.remove(os.path.join(self.version_dir(version), 'data', '000002-table3.csv'))

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path)

    def test_corrupt_manifest_json(self):
        version = self.make_tableset().publish(self.dir_path)

        with open(os.path.join(self.version_dir(version), 'manifest.json'), 'w') as f:
            f.write('{ not json')

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path)

    def test_missing_manifest(self):
        version = self.make_tableset().publish(self.dir_path)

        os.remove(os.path.join(self.version_dir(version), 'manifest.json'))

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path)

    def test_manifest_unknown_data_type(self):
        version = self.make_tableset().publish(self.dir_path)

        manifest_path = os.path.join(self.version_dir(version), 'manifest.json')
        with open(manifest_path) as f:
            manifest = json.load(f)
        manifest['root']['children'][0]['node']['column_types'][0]['class'] = 'NoSuchType'
        with open(manifest_path, 'w') as f:
            json.dump(manifest, f)

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path)

    def test_manifest_unsupported_format_version(self):
        version = self.make_tableset().publish(self.dir_path)

        manifest_path = os.path.join(self.version_dir(version), 'manifest.json')
        with open(manifest_path) as f:
            manifest = json.load(f)
        manifest['format_version'] = 999
        with open(manifest_path, 'w') as f:
            json.dump(manifest, f)

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path)

    def test_pointer_to_missing_version(self):
        self.make_tableset().publish(self.dir_path)

        with open(os.path.join(self.dir_path, 'current'), 'w') as f:
            f.write('some-missing-version')

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path)

    def test_garbage_pointer(self):
        self.make_tableset().publish(self.dir_path)

        with open(os.path.join(self.dir_path, 'current'), 'w') as f:
            f.write('not a valid version!!')

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path)

    def test_corrupt_new_version_leaves_old_version_intact(self):
        v1 = self.make_tableset().publish(self.dir_path)
        v2 = TableSet([self.tables['table1']], ['only']).publish(self.dir_path)

        # Destroy the active version
        os.remove(os.path.join(self.version_dir(v2), 'manifest.json'))

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path)

        # The old result is still there and fully loadable
        old = TableSet.load(self.dir_path, version=v1)
        self.assertEqual(old.keys(), tuple(self.tables.keys()))
        self.assertEqual(list(old['table3'].rows), list(self.tables['table3'].rows))

    def test_custom_data_type_is_a_clear_error(self):
        class Custom(DataType):
            def cast(self, d):
                return d

        table = Table([('a',)], ['x'], [Custom()])
        tableset = TableSet([table], ['only'])

        with self.assertRaises(SnapshotSerializationError):
            tableset.publish(self.dir_path)

        # Nothing was published
        with self.assertRaises(SnapshotNotFoundError):
            TableSet.load(self.dir_path)

    def test_unsupported_key_type_is_a_clear_error(self):
        tableset = TableSet([self.tables['table1']], [('a', 'tuple')])

        with self.assertRaises(SnapshotSerializationError):
            tableset.publish(self.dir_path)

    def test_publish_creates_missing_directories(self):
        target = os.path.join(self.dir_path, 'deeply', 'nested', 'dataset')

        self.make_tableset().publish(target)

        self.assertEqual(TableSet.load(target).keys(), tuple(self.tables.keys()))

    def test_publish_coexists_with_plain_to_csv_output(self):
        # A directory previously written with TableSet.to_csv keeps working:
        # publishing adds its own layout alongside and never touches it.
        tableset = self.make_tableset()
        tableset.to_csv(self.dir_path)

        tableset.publish(self.dir_path)

        self.assertEqual(TableSet.load(self.dir_path).keys(), tuple(self.tables.keys()))
        self.assertTrue(os.path.isfile(os.path.join(self.dir_path, 'table1.csv')))

    def test_published_versions_are_never_modified(self):
        v1 = self.make_tableset().publish(self.dir_path)

        before = {}
        for root, dirs, files in os.walk(self.version_dir(v1)):
            for name in files:
                path = os.path.join(root, name)
                with open(path, 'rb') as f:
                    before[path] = f.read()

        changed = {'only': Table((('z', 9),), self.column_names, self.column_types)}
        TableSet(changed.values(), changed.keys()).publish(self.dir_path)

        for path, payload in before.items():
            with open(path, 'rb') as f:
                self.assertEqual(f.read(), payload, 'publishing modified %s' % path)

    def test_orphaned_staging_directory_is_ignored(self):
        version = self.make_tableset().publish(self.dir_path)

        # Simulate the residue of a publish killed before it completed
        staging = os.path.join(self.dir_path, 'versions', '.tmp-killed-1234')
        os.makedirs(os.path.join(staging, 'data'))
        with open(os.path.join(staging, 'manifest.json'), 'w') as f:
            f.write('{')

        self.assertEqual(TableSet.load(self.dir_path).keys(), tuple(self.tables.keys()))
        self.assertEqual(sorted(os.listdir(os.path.join(self.dir_path, 'versions'))),
                         ['.tmp-killed-1234', version])

    def test_manifest_version_mismatch(self):
        version = self.make_tableset().publish(self.dir_path)

        os.rename(self.version_dir(version), self.version_dir('renamed'))

        with self.assertRaises(CorruptSnapshotError):
            TableSet.load(self.dir_path, version='renamed')
