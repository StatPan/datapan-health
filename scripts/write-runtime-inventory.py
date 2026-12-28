#!/usr/bin/env python3
"""Inventory the verified build-only OCI archive without running any image code."""
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zlib


SCRIPTS = Path(__file__).resolve().parent
PLATFORM = 'linux/arm64'
LOCK = 'config/runtime-dependencies.json'
IMAGE_LOCK = 'opt/datapan-health/' + LOCK
CLI = 'opt/datapan-cli/datapan'
HEALTH_MODULE = 'github.com/StatPan/datapan-health'
CLI_MODULE = 'github.com/StatPan/datapan-cli'
HEALTH_BINARIES = (
    'health-gatus-config', 'health-liveness', 'health-pipeline-gate', 'health-product-delivery',
    'health-public', 'health-runner', 'health-runtime-dependencies', 'health-scheduler',
)
BINARIES = {name: (HEALTH_MODULE, name) for name in HEALTH_BINARIES} | {CLI: (CLI_MODULE, 'datapan')}
SHA256 = r'[0-9a-f]{64}'
REVISION = r'[0-9a-f]{40}'
VERSION = r'v[0-9]+\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9.-]+)?(?:\+incompatible)?'
MODULE_PATH = r'[a-zA-Z0-9~_-]+(?:\.[a-zA-Z0-9~_-]+)+/[a-zA-Z0-9~_.-]+(?:/[a-zA-Z0-9~_.-]+)*'
OCI = 'application/vnd.oci.image.'
MAX_JSON = 1024**2
MAX_BINARY = 128 * 1024**2
MAX_LAYER = 512 * 1024**2


def require(condition, message):
    if not condition:
        raise ValueError(message)


def matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def json_object(data):
    def unique(pairs):
        result = dict(pairs)
        require(len(result) == len(pairs), 'duplicate JSON key')
        return result

    require(len(data) <= MAX_JSON, 'oversized metadata')
    result = json.loads(data, object_pairs_hook=unique)
    require(isinstance(result, dict), 'expected an object')
    return result


def read_metadata(path):
    with path.open('rb') as stream:
        return stream.read(MAX_JSON + 1)


def verified_inputs(root):
    output = root / 'dist/images'
    receipt = json_object(read_metadata(output / 'runtime-build-receipt.json'))
    require(receipt['schema_version'] == 'statpan.datapan-health-runtime-build.v1'
            and receipt['published'] is False and receipt['deployment_admissible'] is False,
            'expected build-only receipt')
    github, build = receipt['github'], receipt['local_build']
    revision, digest = github['source_revision'], build['oci_manifest_digest']
    require(github['repository'] == 'StatPan/datapan-health'
            and github['workflow_path'] == '.github/workflows/publish-runtime-image.yml'
            and matches(REVISION, revision) and revision == build['oci_revision_label']
            and build['platform'] == PLATFORM and matches('sha256:' + SHA256, digest),
            'invalid build receipt identity')
    lock = read_metadata(root / LOCK)
    lock_sha = hashlib.sha256(lock).hexdigest()
    require(lock_sha == build['dependency_lock_sha256'], 'build receipt dependency lock mismatch')
    dependencies = json_object(lock)
    require(dependencies['schema_version'] == 'datapan.health-runtime-dependencies.v1',
            'unsupported dependency lock')
    cli = dependencies['cli']
    pin = {'release': cli['release'], 'source_sha': cli['source_sha'],
           'binary_sha256': cli['linux_binaries']['arm64']['binary_sha256']}
    require(matches(VERSION, pin['release']) and matches(REVISION, pin['source_sha'])
            and matches(SHA256, pin['binary_sha256']), 'invalid CLI lock identity')
    archive = output / 'runtime.oci.tar'
    verifier = runpy.run_path(str(SCRIPTS / 'write-runtime-build-receipt.py'))['verify_runtime_archive']
    archive_sha = verifier(archive, revision, digest)
    require(archive_sha == build['runtime_oci_sha256'], 'build receipt runtime SHA-256 mismatch')
    return archive, lock, pin, {
        'source_revision': revision, 'platform': PLATFORM, 'runtime_oci_sha256': archive_sha,
        'oci_manifest_digest': digest, 'dependency_lock_sha256': lock_sha,
    }


def blob(archive, descriptor):
    # The receipt verifier has checked every blob's size and compressed digest.
    digest = descriptor['digest']
    require(matches('sha256:' + SHA256, digest), 'invalid OCI descriptor')
    return archive.extractfile('blobs/sha256/' + digest[7:])


def runtime_manifest(archive):
    def visit(descriptor, depth=0):
        require(depth <= 4, 'OCI index nesting limit')
        with blob(archive, descriptor) as stream:
            document = json_object(stream.read(MAX_JSON + 1))
        if 'manifests' in document:
            require(descriptor['mediaType'] == OCI + 'index.v1+json', 'unsupported OCI index type')
            for child in document['manifests']:
                yield from visit(child, depth + 1)
            return
        with blob(archive, document['config']) as stream:
            config = json_object(stream.read(MAX_JSON + 1))
        if (config['os'], config['architecture']) == ('linux', 'arm64'):
            platform = descriptor.get('platform', {'os': 'linux', 'architecture': 'arm64'})
            require((platform['os'], platform['architecture']) == ('linux', 'arm64')
                    and platform.get('variant', 'v8') == 'v8', 'OCI platform descriptor mismatch')
            require(descriptor['mediaType'] == OCI + 'manifest.v1+json'
                    and document['config']['mediaType'] == OCI + 'config.v1+json',
                    'unsupported OCI runtime manifest or config type')
            yield descriptor['digest'], document['layers'], config['rootfs']

    with archive.extractfile('index.json') as stream:
        index = json_object(stream.read(MAX_JSON + 1))
    require(len(index['manifests']) == 1, 'expected a single top-level runtime descriptor')
    (selected,) = visit(index['manifests'][0])
    return selected


class LayerStream:
    """Hash and bound decompressed OCI bytes, including tar padding."""

    def __init__(self, stream):
        self.stream = stream
        self.digest = hashlib.sha256()
        self.size = 0

    def read(self, size):
        data = self.stream.read(size)
        self.size += len(data)
        require(self.size <= MAX_LAYER, 'OCI uncompressed layer size limit exceeded')
        self.digest.update(data)
        return data


def inspect_layer(stream, seen, files, scratch):
    members = set()
    with tarfile.open(fileobj=stream, mode='r|') as layer:
        for member in layer:
            name = member.name.removeprefix('./')
            if name in ('.', '') and member.isdir():
                continue
            parts = name.split('/')
            require(all(part not in ('', '.', '..') and not part.startswith('.wh.') for part in parts),
                    'unsafe OCI path or unsupported whiteout')
            directory = member.isdir()
            require(directory or (member.isfile() and not member.issparse()),
                    'unsupported OCI filesystem entry')
            require(name not in members and len(members) < 65536, 'duplicate or excessive OCI layer entries')
            members.add(name)
            for end in range(1, len(parts)):
                parent = '/'.join(parts[:end])
                require(seen.setdefault(parent, True), 'OCI path has a non-directory ancestor')
            require(name not in seen or (directory and seen[name]), 'OCI filesystem path collision')
            seen[name] = directory
            if name in BINARIES or name == IMAGE_LOCK:
                limit = MAX_JSON if name == IMAGE_LOCK else MAX_BINARY
                require(not directory and 0 < member.size <= limit, 'invalid OCI inventory file')
                require(name == IMAGE_LOCK or member.mode & 0o111, 'expected executable OCI inventory member')
                destination = scratch / str(len(files))
                # Copy only known files to synthetic non-executable names. No layer path touches the host FS.
                with layer.extractfile(member) as source, destination.open('xb') as target:
                    shutil.copyfileobj(source, target)
                require(destination.stat().st_size == member.size, 'truncated OCI inventory file')
                files[name] = destination


def read_image_files(archive_path, scratch):
    files, seen = {}, {}
    with tarfile.open(archive_path, mode='r:') as archive:
        digest, layers, rootfs = runtime_manifest(archive)
        diff_ids = rootfs['diff_ids']
        require(rootfs['type'] == 'layers' and isinstance(diff_ids, list)
                and 0 < len(layers) == len(diff_ids) <= 64, 'invalid OCI rootfs layers')
        for descriptor, diff_id in zip(layers, diff_ids):
            media = descriptor['mediaType']
            require(media in (OCI + 'layer.v1.tar+gzip', OCI + 'layer.v1.tar'), 'unsupported OCI layer type')
            with blob(archive, descriptor) as raw:
                source = gzip.GzipFile(fileobj=raw) if media.endswith('+gzip') else raw
                with source:
                    stream = LayerStream(source)
                    inspect_layer(stream, seen, files, scratch)
                    while stream.read(1024**2):
                        pass
                require(diff_id == 'sha256:' + stream.digest.hexdigest(), 'OCI layer diff ID mismatch')
    require(files.keys() == BINARIES.keys() | {IMAGE_LOCK}, 'missing OCI inventory file')
    return digest, files


def safe_go_packages(info, name, pin):
    module, command = BINARIES[name]
    require(info['Path'] == module + '/cmd/' + command and info['Main']['Path'] == module,
            'unexpected Go binary identity: ' + name)
    settings = {entry['Key']: entry['Value'] for entry in info['Settings']}
    require(len(settings) == len(info['Settings']) and settings.get('GOOS') == 'linux'
            and settings.get('GOARCH') == 'arm64' and settings.get('CGO_ENABLED') == '0',
            'unexpected Go build platform: ' + name)
    if name == CLI:
        require(info['Main']['Version'] == pin['release'] and settings.get('vcs.revision') == pin['source_sha']
                and settings.get('vcs.modified') == 'false', 'CLI build metadata does not match lock')
    deps = info.get('Deps')
    if deps is None:
        deps = []
    require(isinstance(deps, list), 'invalid Go dependencies: ' + name)
    packages = {}
    for dep in deps:
        path, version = dep['Path'], dep['Version']
        require(matches(MODULE_PATH, path) and '..' not in path and matches(VERSION, version)
                and dep.get('Replace') is None and path not in packages, 'unsupported Go dependency: ' + name)
        packages[path] = version
    return sorted(packages.items())


def go_build_info(path, name):
    # Never invoke the inspected executable, permit toolchain auto-downloads, or log raw build settings.
    env = dict(os.environ, GOTOOLCHAIN='local', GOENV='off', GOWORK='off', GOFLAGS='')
    try:
        parsed = subprocess.run(['go', 'version', '-m', '-json', str(path)], env=env, cwd=path.parent,
                                capture_output=True, check=True, timeout=30).stdout
        subprocess.run(['jq', '-e', '--argjson', 'cli', 'true' if name == CLI else 'false',
                        '-f', str(SCRIPTS / 'check-go-build-info.jq')],
                       input=parsed, capture_output=True, check=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        raise ValueError('Go build metadata or security gate failed: ' + name) from None
    return json_object(parsed)


def write_inventory(root):
    archive, lock, pin, identity = verified_inputs(root)
    binaries, modules = [], set()
    with tempfile.TemporaryDirectory(prefix='health-oci-inventory-') as directory:
        digest, files = read_image_files(archive, Path(directory))
        require(files[IMAGE_LOCK].read_bytes() == lock, 'OCI embedded dependency lock mismatch')
        for name in sorted(BINARIES):
            with files[name].open('rb') as stream:
                checksum = hashlib.file_digest(stream, 'sha256').hexdigest()
            require(name != CLI or checksum == pin['binary_sha256'], 'OCI CLI binary SHA-256 mismatch')
            info = go_build_info(files[name], name)
            packages = safe_go_packages(info, name, pin)
            modules.update(packages)
            binaries.append({'path': '/' + name, 'sha256': checksum, 'go_version': info['GoVersion'],
                             'go_modules': [{'path': path, 'version': version} for path, version in packages]})
    inventory = {
        'schema_version': 'statpan.datapan-health-runtime-inventory.v1',
        'published': False, 'deployment_admissible': False,
        **identity, 'oci_platform_manifest_digest': digest, 'cli': pin, 'binaries': binaries,
        'go_modules': [{'path': path, 'version': version} for path, version in sorted(modules)],
    }
    with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=archive.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(json.dumps(inventory, indent=2, sort_keys=True) + '\n')
            stream.close()
            temporary.replace(archive.with_name('runtime-inventory.json'))
        finally:
            temporary.unlink(missing_ok=True)
    return inventory


if __name__ == '__main__':
    if len(sys.argv) != 1:
        raise SystemExit('usage: scripts/write-runtime-inventory.py (no arguments)')
    try:
        write_inventory(Path.cwd())
    except (KeyError, ValueError, OSError, EOFError, IndexError, AttributeError, tarfile.TarError, TypeError, zlib.error):
        # Decoder and subprocess exceptions can contain archive-controlled values or host paths.
        raise SystemExit('runtime inventory validation failed') from None
