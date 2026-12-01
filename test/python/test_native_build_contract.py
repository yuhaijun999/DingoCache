"""Compile-database capture gates must distinguish static and shared targets."""
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'deploy/validation'))
import native_build_contract as contract

SOURCE='/opt/dfkv/src/transport/rdma_transport.cc'


def row(target,flags='-g',*,arguments=False):
    command=['c++',*flags.split(),'-o','CMakeFiles/'+target+'.dir/src/transport/rdma_transport.cc.o','-c',SOURCE]
    return dict(directory='/opt/dfkv-build',file=SOURCE,**({'arguments':command}if arguments else {'command':' '.join(command)}))


class NativeBuildContractTest(unittest.TestCase):
    def test_two_real_cmake_targets_are_required_not_one_record_per_source(self):
        result=contract.analyze([row('dfkv_core'),row('dfkv')],SOURCE)
        self.assertTrue(result['passed'],result)
        self.assertEqual(result['matching_entry_count'],2)
        self.assertEqual(set(result['targets']),{'dfkv_core','dfkv'})

    def test_missing_duplicate_unknown_and_wrong_source_fail_with_records(self):
        for rows in ([row('dfkv_core')],[row('dfkv_core'),row('dfkv'),row('dfkv')],
                     [row('dfkv_core'),row('other')],[dict(row('dfkv'),file='/other.cc')]):
            with self.subTest(rows=rows):
                result=contract.analyze(rows,SOURCE)
                self.assertFalse(result['passed']);self.assertTrue(result['errors'])
                self.assertEqual(result['matching_entry_count'],sum(r['file']==SOURCE for r in rows))

    def test_both_targets_must_be_unoptimized_with_full_debug(self):
        for flags in ('-O2 -g','-Og -g','-g -g0','-g1','-g -flto',''):
            with self.subTest(flags=flags):
                result=contract.analyze([row('dfkv_core'),row('dfkv',flags)],SOURCE)
                self.assertFalse(result['passed']);self.assertIn('dfkv',result['targets'])
        self.assertTrue(contract.analyze([row('dfkv_core','-O0 -g'),row('dfkv','-g2')],SOURCE)['passed'])

    def test_relative_files_arguments_and_explicit_output(self):
        core=row('dfkv_core',arguments=True);core.update(directory='/opt/dfkv',file='src/transport/rdma_transport.cc')
        shared=row('dfkv',arguments=True);shared['output']='CMakeFiles/dfkv.dir/src/transport/rdma_transport.cc.o'
        self.assertTrue(contract.analyze([core,shared],SOURCE)['passed'])

    def test_malformed_command_is_failure_not_an_unhandled_assertion(self):
        for bad in (dict(directory='/opt',file=SOURCE,command='c++ "'),
                    dict(directory='/opt',file=SOURCE,arguments=['c++','-g']),
                    dict(row('dfkv'),output='CMakeFiles/dfkv_core.dir/other.o'),
                    dict(row('dfkv'),output=True),dict(row('dfkv'),command=17)):
            with self.subTest(bad=bad):
                result=contract.analyze([row('dfkv_core'),bad],SOURCE)
                self.assertFalse(result['passed']);self.assertTrue(result['errors'])

    def test_uninspected_response_wrong_input_debug_override_and_duplicate_output_rejected(self):
        for flags in ('-g @compile-flags.rsp','-g -gline-tables-only'):
            with self.subTest(flags=flags):
                self.assertFalse(contract.analyze([row('dfkv_core'),row('dfkv',flags)],SOURCE)['passed'])
        for command in ('c++ -g -o CMakeFiles/dfkv.dir/a.o -c /other.cc',
                        'c++ -g -o CMakeFiles/dfkv.dir/a.o -o CMakeFiles/dfkv_core.dir/a.o -c '+SOURCE):
            with self.subTest(command=command):
                self.assertFalse(contract.analyze([row('dfkv_core'),dict(row('dfkv'),command=command)],SOURCE)['passed'])
        alias=row('dfkv_core');alias['command']=alias['command'].replace('dfkv_core.dir/','dfkv_core.dir/../dfkv.dir/')
        self.assertFalse(contract.analyze([alias,row('dfkv')],SOURCE)['passed'])

    def test_actual_local_cmake_database_contains_both_targets(self):
        # This is a real build database, not an invented uniqueness assumption.
        # The local OFF build omits transport, so use a common production TU.
        project=Path(__file__).resolve().parents[2]
        source=str(project/'src/cache/disk_slab_store.cc')
        for database in (Path.cwd()/'compile_commands.json',project/'build-test/compile_commands.json'):
            if not database.is_file():continue
            result=contract.analyze(json.loads(database.read_text()),source)
            if result['matching_entry_count']:break
        else:self.skipTest('configured current-source local build unavailable')
        self.assertEqual(result['matching_entry_count'],2)
        self.assertEqual(set(result['targets']),{'dfkv_core','dfkv'})
        # HOST RelWithDebInfo is intentionally unsupported; target selection
        # must still be complete even when the diagnostic flag gate rejects it.
        self.assertEqual(len(result['targets']),2)


if __name__=='__main__':unittest.main()
