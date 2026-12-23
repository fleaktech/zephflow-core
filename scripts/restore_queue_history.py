"""Fetch only timing data from recent same-repository PR runs, before Gradle starts."""

from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
import json
import os
from pathlib import Path
# Fixed gh executable and read-only API paths, no shell.
import subprocess  # nosec B404
from zipfile import BadZipFile, ZipFile, ZIP_DEFLATED, ZIP_STORED
import zlib

from queue_history import MAX_BYTES


def api(endpoint):
    repo = os.environ['GITHUB_REPOSITORY']
    return subprocess.check_output(  # nosec B603, B607
        ['gh', 'api', f'repos/{repo}/actions/{endpoint}'], timeout=10)


def read_snapshot(data):
    # The archive is untrusted. Never extract paths or load code from an artifact.
    with ZipFile(BytesIO(data)) as archive:
        (entry,) = archive.infolist()
        if (entry.filename != 'queue-times.json' or entry.file_size > MAX_BYTES
                or entry.compress_type not in (ZIP_STORED, ZIP_DEFLATED)):
            raise ValueError('unexpected timing artifact')
        return archive.read(entry)


def fetch(artifact):
    run = artifact['workflow_run']
    if (artifact['expired'] or artifact['size_in_bytes'] > MAX_BYTES
            or run['head_repository_id'] != int(os.environ['GITHUB_REPOSITORY_ID'])):
        return None
    details = json.loads(api(f"runs/{int(run['id'])}"))
    if details['event'] != 'pull_request' or details['path'] != '.github/workflows/publish.yml':
        return None
    return read_snapshot(api(f"artifacts/{int(artifact['id'])}/zip"))


def restore(directory):
    errors = (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError,
              RuntimeError, BadZipFile, zlib.error)
    try:
        items = json.loads(api('artifacts?name=pr-queue-times-v1&per_page=5'))['artifacts']
        directory.mkdir(parents=True, exist_ok=True)
        with ThreadPoolExecutor(max_workers=5) as pool:
            jobs = [pool.submit(fetch, item) for item in items[:5]]
            for index, job in enumerate(jobs):
                try:
                    data = job.result()
                    if data is not None:
                        (directory / f'prior-{index}.json').write_bytes(data)
                        print(f"Restored queue estimates from run {items[index]['workflow_run']['id']}")
                except errors as error:
                    print(f'Ignoring timing artifact: {type(error).__name__}')
    except errors as error:
        print(f'No queue history available: {type(error).__name__}')


if __name__ == '__main__':
    restore(Path(os.environ['CI_QUEUE_HISTORY']))
