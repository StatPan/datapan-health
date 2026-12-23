#!/usr/bin/env python3
"""Exercise the build inventory with synthetic OCI bytes and the real jq policy."""
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().with_name('write-runtime-inventory.py')
WRITER = runpy.run_path(str(SCRIPT))
OCI = WRITER['OCI']
CLI = WRITER['CLI']
IMAGE_LOCK = WRITER['IMAGE_LOCK']
BINARIES = WRITER['BINARIES']
REVISION = 'a' * 40
CLI_REVISION = 'b' * 40
CLI_RELEASE = 'v0.1.44'
REDACTED = 'not-for-inventory'


def encode(value):
    return json.dumps(value).encode()


def checksum(data):
    return hashlib.sha256(data).hexdigest()


def tar_bytes(entries):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode='w') as archive:
        for item, data in entries:
            if isinstance(item, str):
                item = tarfile.TarInfo(item)
                item.mode = 0o755
            item.size = len(data)
            archive.addfile(item, io.BytesIO(data))
    return buffer.getvalue()


class RuntimeInventoryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='health-inventory-test-')
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.output = self.root / 'dist/images'
        self.output.mkdir(parents=True)
        lock = self.root / WRITER['LOCK']
        lock.parent.mkdir()
        self.files = {name: name.encode() for name in BINARIES}
        self.pin = {'release': CLI_RELEASE, 'source_sha': CLI_REVISION, 'linux_binaries': {
            'arm64': {'binary_sha256': checksum(self.files[CLI])},
        }}
        self.lock = encode({'schema_version': 'datapan.health-runtime-dependencies.v1', 'cli': self.pin})
        lock.write_bytes(self.lock)
        self.files[IMAGE_LOCK] = self.lock
        self.go_seen = []
        self.jq_seen = []
        self.mutate_info = lambda name, info: None
        self.run = subprocess.run
        stub = patch.object(subprocess, 'run', side_effect=self.run_tool)
        stub.start()
        self.addCleanup(stub.stop)

    def run_tool(self, args, **kwargs):
        if args[0] == 'go':
            self.assertEqual(args[1:4], ['version', '-m', '-json'])
            self.assertEqual(kwargs['env']['GOTOOLCHAIN'], 'local')
            self.assertEqual(Path(args[4]).stat().st_mode & 0o111, 0)
            name = Path(args[4]).read_bytes().decode()
            module, command = BINARIES[name]
            self.go_seen.append(name)
            settings = {'GOOS': 'linux', 'GOARCH': 'arm64', 'CGO_ENABLED': '0', '-ldflags': REDACTED}
            deps = [{'Path': 'golang.org/x/text', 'Version': 'v0.41.0'}]
            if name == CLI:
                settings.update({'vcs.revision': CLI_REVISION, 'vcs.modified': 'false'})
                deps.append({'Path': 'golang.org/x/net', 'Version': 'v0.64.0'})
            info = {'Path': module + '/cmd/' + command, 'Main': {'Path': module, 'Sum': REDACTED,
                    'Version': CLI_RELEASE if name == CLI else '(devel)'}, 'GoVersion': 'go1.26.12',
                    'Deps': deps, 'Settings': [{'Key': key, 'Value': value} for key, value in settings.items()]}
            self.mutate_info(name, info)
            return subprocess.CompletedProcess(args, 0, stdout=encode(info))
        self.assertEqual(args[0], 'jq')
        self.jq_seen.append(args[4])
        return self.run(args, **kwargs)

    def make_archive(self, *, extra=(), config_revision=REVISION, platform='arm64',
                     nested=True, wrong_diff_id=False, mutate_receipt=None):
        blobs = {}

        def blob(value, media):
            data = value if isinstance(value, bytes) else encode(value)
            digest = checksum(data)
            blobs['blobs/sha256/' + digest] = data
            return {'mediaType': OCI + media, 'digest': 'sha256:' + digest, 'size': len(data)}

        directories = [('opt', b''), ('opt/datapan-cli', b'')]
        first = tar_bytes(self.files.items())
        second = []
        for name, data in directories:
            directory = tarfile.TarInfo(name)
            directory.type = tarfile.DIRTYPE
            second.append((directory, data))
        second = tar_bytes(second + list(extra))
        layers = [blob(gzip.compress(first, mtime=0), 'layer.v1.tar+gzip'), blob(second, 'layer.v1.tar')]
        config = blob({'os': 'linux', 'architecture': platform,
                       'config': {'Labels': {'org.opencontainers.image.revision': config_revision},
                                  'Env': [REDACTED]},
                       'rootfs': {'type': 'layers', 'diff_ids': ['sha256:' + checksum(first),
                                  'sha256:' + ('0' * 64 if wrong_diff_id else checksum(second))]}}, 'config.v1+json')
        manifest = blob({'schemaVersion': 2, 'config': config, 'layers': layers}, 'manifest.v1+json')
        manifest['platform'] = {'os': 'linux', 'architecture': platform}
        if nested:
            attestation = blob({'schemaVersion': 2, 'layers': [], 'config': blob(
                {'os': 'unknown', 'architecture': 'unknown'}, 'config.v1+json')}, 'manifest.v1+json')
            top = blob({'schemaVersion': 2, 'manifests': [attestation, manifest]}, 'index.v1+json')
        else:
            top = manifest
        archive = tar_bytes([('oci-layout', encode({'imageLayoutVersion': '1.0.0'})),
                             ('index.json', encode({'schemaVersion': 2, 'manifests': [top]})), *blobs.items()])
        (self.output / 'runtime.oci.tar').write_bytes(archive)
        receipt = {'schema_version': 'statpan.datapan-health-runtime-build.v1',
                   'published': False, 'deployment_admissible': False,
                   'github': {'source_revision': REVISION, 'repository': 'StatPan/datapan-health',
                              'workflow_path': '.github/workflows/publish-runtime-image.yml', 'run_id': REDACTED},
                   'local_build': {'platform': 'linux/arm64', 'oci_revision_label': REVISION,
                                   'runtime_oci_sha256': checksum(archive), 'oci_manifest_digest': top['digest'],
                                   'dependency_lock_sha256': checksum(self.lock)}}
        if mutate_receipt:
            mutate_receipt(receipt)
        (self.output / 'runtime-build-receipt.json').write_bytes(encode(receipt))
        return top['digest'], manifest['digest']

    def assert_rejected(self, message):
        with self.assertRaisesRegex(ValueError, message):
            WRITER['write_inventory'](self.root)
        self.assertFalse((self.output / 'runtime-inventory.json').exists())

    def test_deterministic_redacted_inventory_from_nested_oci(self):
        top, platform = self.make_archive()
        inventory = WRITER['write_inventory'](self.root)
        self.assertEqual(inventory['oci_manifest_digest'], top)
        self.assertEqual(inventory['oci_platform_manifest_digest'], platform)
        self.assertEqual(inventory['source_revision'], REVISION)
        self.assertEqual(inventory['platform'], 'linux/arm64')
        self.assertEqual(inventory['cli']['binary_sha256'], self.pin['linux_binaries']['arm64']['binary_sha256'])
        self.assertFalse(inventory['published'])
        self.assertFalse(inventory['deployment_admissible'])
        self.assertEqual(self.go_seen, sorted(BINARIES))
        self.assertEqual(self.jq_seen.count('true'), 1)
        self.assertEqual(self.jq_seen.count('false'), len(WRITER['HEALTH_BINARIES']))
        self.assertEqual([item['path'] for item in inventory['binaries']], ['/' + name for name in sorted(BINARIES)])
        self.assertEqual(inventory['go_modules'], [{'path': 'golang.org/x/net', 'version': 'v0.64.0'},
                                                   {'path': 'golang.org/x/text', 'version': 'v0.41.0'}])
        output = self.output / 'runtime-inventory.json'
        original = output.read_bytes()
        self.assertNotIn(REDACTED.encode(), original)
        self.assertNotIn(b'Settings', original)
        WRITER['write_inventory'](self.root)
        self.assertEqual(original, output.read_bytes())

    def test_direct_platform_manifest(self):
        top, platform = self.make_archive(nested=False)
        self.assertEqual(top, platform)
        self.assertEqual(WRITER['write_inventory'](self.root)['oci_platform_manifest_digest'], top)

    def test_receipt_mismatches(self):
        for key, value, message in (
            ('runtime_oci_sha256', '0' * 64, 'runtime SHA-256 mismatch'),
            ('dependency_lock_sha256', '0' * 64, 'dependency lock mismatch'),
            ('oci_revision_label', 'e' * 40, 'invalid build receipt identity'),
            ('oci_manifest_digest', 'sha256:' + 'e' * 64, 'manifest mismatch'),
            ('platform', 'linux/amd64', 'invalid build receipt identity'),
        ):
            with self.subTest(key=key):
                self.make_archive(mutate_receipt=lambda receipt: receipt['local_build'].update({key: value}))
                self.assert_rejected(message)
        self.make_archive(mutate_receipt=lambda receipt: receipt.update(published=True))
        self.assert_rejected('expected build-only receipt')
        self.assertEqual(self.go_seen, [])

    def test_rejects_wrong_oci_revision_platform_or_diff_id(self):
        for changes, message in (({'config_revision': 'c' * 40}, 'source revision mismatch'),
                                 ({'platform': 'amd64'}, 'unexpected OCI image platform'),
                                 ({'wrong_diff_id': True}, 'diff ID mismatch')):
            with self.subTest(changes=changes):
                self.make_archive(**changes)
                self.assert_rejected(message)

    def test_rejects_layer_entries_that_make_inventory_ambiguous(self):
        link = tarfile.TarInfo('opt/datapan-cli')
        link.type = tarfile.SYMTYPE
        link.linkname = '/outside'
        for entry, message in (((link, b''), 'unsupported OCI filesystem entry'),
                               (('opt/datapan-cli/.wh.datapan', b''), 'unsupported whiteout'),
                               (('opt/../datapan', b''), 'unsafe OCI path'),
                               (('health-runner', b'other'), 'OCI filesystem path collision')):
            with self.subTest(entry=entry):
                self.make_archive(extra=(entry,))
                self.assert_rejected(message)

    def test_missing_binary_and_mismatched_embedded_inputs(self):
        binary = self.files.pop('health-runner')
        self.make_archive()
        self.assert_rejected('missing OCI inventory file')
        self.files['health-runner'] = binary
        self.files[IMAGE_LOCK] += b'\n'
        self.make_archive()
        self.assert_rejected('embedded dependency lock mismatch')
        self.files[IMAGE_LOCK] = self.lock
        self.files[CLI] += b' changed'
        self.make_archive()
        self.assert_rejected('CLI binary SHA-256 mismatch')
        self.assertNotIn(CLI, self.go_seen)

    def test_jq_gate_failures(self):
        self.make_archive()
        for name, change in (
            ('health-scheduler', {'GoVersion': 'go1.26.11'}),
            ('health-gatus-config', {'Deps': [{'Path': 'golang.org/x/text', 'Version': 'v0.40.0'}]}),
            (CLI, {'Deps': [{'Path': 'golang.org/x/net', 'Version': 'v0.64.0'}]}),
            (CLI, {'Deps': [{'Path': 'golang.org/x/net', 'Version': 'v0.62.0'},
                            {'Path': 'golang.org/x/text', 'Version': 'v0.43.0'}]}),
            ('health-runner', {'Deps': [{'Path': 'golang.org/x/net', 'Version': 'v0.63.0'}]}),
        ):
            with self.subTest(name=name):
                self.mutate_info = lambda binary, info: info.update(change) if binary == name else None
                self.assert_rejected('Go build metadata or security gate failed')

    def test_unexpected_command_platform_and_unredactable_dep(self):
        self.make_archive()
        for change, message in (
            ({'Path': 'not-the-expected-command'}, 'unexpected Go binary identity'),
            ({'Settings': [{'Key': 'GOOS', 'Value': 'windows'}]}, 'unexpected Go build platform'),
            ({'Deps': [{'Path': '/tmp/private', 'Version': '(devel)'}]}, 'unsupported Go dependency'),
        ):
            with self.subTest(change=change):
                self.mutate_info = lambda name, info: info.update(change) if name == 'health-runner' else None
                self.assert_rejected(message)

    def test_cli_revision_must_match_lock(self):
        self.make_archive()

        def change_revision(name, info):
            if name == CLI:
                for entry in info['Settings']:
                    if entry['Key'] == 'vcs.revision':
                        entry['Value'] = REVISION

        self.mutate_info = change_revision
        self.assert_rejected('CLI build metadata does not match lock')

    def test_cli_uses_repository_root_and_redacts_failures(self):
        receipt = self.output / 'runtime-build-receipt.json'
        receipt.write_text(REDACTED, encoding='utf-8')
        result = self.run([sys.executable, '-I', str(SCRIPT)], cwd=self.root, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stderr, 'runtime inventory validation failed\n')
        self.assertFalse((self.output / 'runtime-inventory.json').exists())
        result = self.run([sys.executable, '-I', str(SCRIPT), '--unexpected'], cwd=self.root, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b'no arguments', result.stderr)


if __name__ == '__main__':
    unittest.main()
