"""Synthetic checks for the digest-gated offline Registry inventory builder."""
import io
from pathlib import Path
import runpy
import unittest

builder = runpy.run_path(str(Path(__file__).with_name('rotation-approval-map.py')))


def fixture():
    ids = ['15000011', '15000000', '15000001', '15000002', '15000003', '15000004']
    source = builder['REGISTRY']
    operations = [{'provenance': {'dataset_id': i},
                   'eligibility': {'status': 'approval_required'},
                   'transport': {'endpoint': 'redacted'}} for i in ids]
    operations[2]['eligibility']['status'] = 'excluded'
    operations[3]['transport']['endpoint'] = ''
    operations.append(operations[0])
    manifest = {'source_snapshot': {'sha256': source}, 'operations': operations}
    current = [{'id': i, 'source': {'raw': {'list_id': i, 'org_cd': 'A01', 'org_nm': '기관'}}}
               for i in ids[:-1]]
    shadow = {'candidate_sha256': source, 'per_id': {ids[4]: {'disposition': 'needs_review'}}}
    return manifest, current, shadow


class ApprovalMap(unittest.TestCase):
    def test_filter_deduplicate_sort_and_deny(self):
        rows = builder['inventory'](*fixture())
        self.assertEqual(rows[1:], [[i, 'A01', '기관', 1, 0, 'data_go_kr', 'org:A01', 0]
                                   for i in ('15000000', '15000011')])

    def test_reject_input_drift(self):
        with self.assertRaisesRegex(ValueError, 'digest'):
            builder['checked'](io.BytesIO(b'not JSON'), builder['LIST'])
        for field, value in [('list_id', '15000010'), ('org_nm', '=hidden'), ('org_cd', '')]:
            manifest, current, shadow = fixture()
            current[0]['source']['raw'][field] = value
            with self.assertRaises(ValueError):
                builder['inventory'](manifest, current, shadow)
        manifest, current, shadow = fixture()
        shadow['candidate_sha256'] = '0' * 64
        with self.assertRaises(ValueError):
            builder['inventory'](manifest, current, shadow)


if __name__ == '__main__':
    unittest.main()
