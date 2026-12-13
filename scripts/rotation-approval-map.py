"""Rebuild the offline approval inventory from three reviewed Registry artifacts."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
import re
import sys
import zipfile

MANIFEST = 'b0a3df9ac4470ce81756be30e022e11c6f88fe1a2ae6477dd0b3e3ea539d041e'
LIST = '2d8bf58152f04171b963f546b152a773d77902a54a85e718f8c95f9380409d3f'
SHADOW = 'c9f43208fd1879b364984e3dc2a306ec5897e083801982e45ee015fdf8974fe0'
REGISTRY = '6eb07efbbfa345b0a21ede2ac0a75f3795f8ea3c12781fffc25604d389e719f9'


def checked(stream, expected):
    data = stream.read(160 * 1024 * 1024 + 1)
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError('unreviewed input digest')
    return json.loads(data)


def inventory(manifest, current, evidence):
    if (manifest['source_snapshot']['sha256'] != REGISTRY or
            evidence['candidate_sha256'] != REGISTRY):
        raise ValueError('inconsistent registry source')
    candidates = {row['id']: row['source']['raw'] for row in current}
    if len(candidates) != len(current):
        raise ValueError('duplicate list identifier')
    ids = {op['provenance']['dataset_id'] for op in manifest['operations']
           if op['eligibility']['status'] != 'excluded' and op['transport']['endpoint']}
    ids &= candidates.keys()
    ids -= {key for key, row in evidence['per_id'].items()
            if row['disposition'] == 'needs_review'}
    rows = [['list_id', 'org_cd', 'org_nm', 'max_requests_per_day_including_retries',
             'max_retries', 'key_group', 'agency_group', 'approved_requests_per_day']]
    for item in sorted(ids):
        raw = candidates[item]
        code, agency = raw['org_cd'], raw['org_nm']
        if (item != raw['list_id'] or not re.fullmatch(r'[0-9]{7,8}', item) or
                not re.fullmatch(r'[A-Za-z0-9_-]+', code) or not agency.strip() or
                agency.lstrip()[0] in '=+-@' or not agency.isprintable()):
            raise ValueError('invalid service identity')
        rows.append([item, code, agency, 1, 0, 'data_go_kr', 'org:' + code, 0])
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ('manifest', 'list_zip', 'shadow'):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    with args.manifest.open('rb') as f:
        manifest = checked(f, MANIFEST)
    with zipfile.ZipFile(args.list_zip) as archive, archive.open('candidate.registry.json') as f:
        current = checked(f, LIST)
    with args.shadow.open('rb') as f:
        evidence = checked(f, SHADOW)
    rows = inventory(manifest, current, evidence)
    if len(rows) != 7426:
        raise ValueError('unexpected approval population')
    out = io.StringIO(newline='')
    csv.writer(out, lineterminator='\n').writerows(rows)
    sys.stdout.buffer.write(out.getvalue().encode('utf-8'))


if __name__ == '__main__':
    main()
