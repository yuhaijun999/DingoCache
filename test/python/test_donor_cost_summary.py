import copy
import json
from pathlib import Path
import sys
import unittest
import xml.etree.ElementTree as ET

TOOLS = Path(__file__).resolve().parents[2] / 'deploy/validation'
sys.path.insert(0, str(TOOLS))
import donor_cost_summary as cost


def fixture():
    root = ET.Element('testsuites')
    suite = ET.SubElement(root, 'testsuite', name='SlabDonorEqualWork')
    for name in ('CounterbalancedCostMatrix', 'FloorStopsSecondMigration',
                 'AllDonorsPinnedForbidPersistence',
                 'FailedPersistenceKeepsEveryResident'):
        case = ET.SubElement(suite, 'testcase', name=name,
                             classname='SlabDonorEqualWork')
        if name != 'CounterbalancedCostMatrix':
            continue
        properties = ET.SubElement(case, 'properties')
        for hot in (0, 1):
            for pair in range(12):
                for position in (0, 1):
                    lifetime = bool(position ^ (pair & 1))
                    extent = 0 if lifetime or not hot else 1
                    row = dict(policy='lifetime' if lifetime else 'legacy',
                               hot=hot, pair=pair, position=position,
                               elapsed_ns=100+pair, residents=1024,
                               slot_bytes=2**30, payload_bytes=1024*4096,
                               persistence_callbacks=1, selected_extent=extent,
                               victim_id_sum=1024*(extent*1024)+1023*1024//2,
                               hot_retained=1024 if hot and extent != 0 else 0)
                    ET.SubElement(properties, 'property',
                                  name=f'sample_{hot}_{pair}_{position}',
                                  value=json.dumps(row))
    return root


class DonorCostSummaryTest(unittest.TestCase):
    def test_complete_counterbalanced_observations(self):
        result = cost.summarize(ET.tostring(fixture()))
        self.assertEqual(result['samples'], 48)
        self.assertEqual(result['populations']['mixed']['legacy']['hot_retained'],
                         12288)
        self.assertEqual(result['populations']['mixed']['lifetime']['hot_retained'],
                         0)
        self.assertEqual(result['populations']['cold']['legacy']['elapsed']['samples'], 12)
        self.assertFalse(result['formal_ab'])

    def test_incomplete_duplicate_order_and_regression_failures(self):
        for mutation in ('missing', 'duplicate', 'order', 'failure', 'skipped',
                         'identity'):
            with self.subTest(mutation=mutation):
                root = fixture()
                props = root.find('.//properties')
                if mutation == 'missing':
                    props.remove(props[0])
                elif mutation == 'duplicate':
                    props.remove(props[-1])
                    props.append(copy.deepcopy(props[0]))
                elif mutation == 'order':
                    row = json.loads(props[0].get('value'))
                    row['policy'] = 'lifetime'
                    props[0].set('value', json.dumps(row))
                elif mutation == 'identity':
                    root.find('.//testcase').set('classname', 'OtherTest')
                else:
                    ET.SubElement(root.find('.//testcase'), mutation)
                with self.assertRaises(ValueError):
                    cost.summarize(ET.tostring(root))

    def test_order_duplicate_json_and_global_failure_are_rejected(self):
        for mutation in ('reverse', 'shuffle', 'duplicate_json', 'root_failure',
                         'root_count', 'suite_count', 'not_run', 'test_count'):
            with self.subTest(mutation=mutation):
                root = fixture()
                props = root.find('.//properties')
                if mutation == 'reverse':
                    props[:] = list(reversed(list(props)))
                elif mutation == 'shuffle':
                    props[0], props[1] = props[1], props[0]
                elif mutation == 'duplicate_json':
                    props[0].set('value', props[0].get('value')[:-1] +
                                 ',"elapsed_ns": 50}')
                elif mutation == 'root_failure':
                    ET.SubElement(root, 'failure')
                elif mutation == 'root_count':
                    root.set('failures', '1')
                elif mutation == 'suite_count':
                    root.find('testsuite').set('errors', '1')
                elif mutation == 'test_count':
                    root.set('tests', '5')
                else:
                    root.find('.//testcase').set('status', 'notrun')
                with self.assertRaises(ValueError):
                    cost.summarize(ET.tostring(root))

    def test_corrupt_work_or_types_cannot_be_cost_evidence(self):
        for key, value in (('elapsed_ns', -1), ('residents', 1023),
                           ('slot_bytes', 0), ('payload_bytes', 0),
                           ('persistence_callbacks', 0), ('victim_id_sum', 0),
                           ('hot_retained', 1), ('selected_extent', 9),
                           ('hot', True), ('pair', 12), ('position', 2)):
            with self.subTest(key=key):
                root = fixture()
                prop = root.find('.//property')
                row = json.loads(prop.get('value'))
                row[key] = value
                prop.set('value', json.dumps(row))
                with self.assertRaises(ValueError):
                    cost.summarize(ET.tostring(root))


if __name__ == '__main__':
    unittest.main()
