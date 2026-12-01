#!/usr/bin/env python3
"""One pass of host-side expiry cleanup for a Docker provider deployment."""
import argparse
import contextlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import time
from pathlib import Path

DEPLOYMENT = 'io.xgovernor.docker-prototype'
CONTAINER_EXPIRY = 'io.xgovernor.expires-at-ms'
SNAPSHOT_EXPIRY = 'io.xgovernor.snapshot-expires-at-ms'


def docker(options, *args, missing=()):
    result = subprocess.run(
        [options.cli, '--host', f'unix://{options.socket}', *args],
        stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30,
        env={'PATH': os.environ.get('PATH', os.defpath)},
    )
    if result.returncode == 0:
        return result.stdout
    if any(error in result.stderr for error in missing):
        return None
    raise RuntimeError(result.stderr.strip())


def verify(resource, wanted):
    labels = resource['Config']['Labels']
    if any(labels.get(key) != value for key, value in wanted.items()):
        raise ValueError('Docker resource labels differ from the expiry ledger')


def reap_containers(db, options, now):
    for name, body in db.execute(
        "SELECT identity, detail FROM docker_control WHERE state IN ('creating','created')"
    ).fetchall():
        intent = json.loads(body)
        expiry = intent.get('expires_at_ms')
        if expiry is None or expiry > now:
            continue
        known_id = intent.get('id')
        output = docker(options, 'container', 'inspect', known_id or name,
                        missing=('No such container:', 'No such object:'))
        if output is None and known_id is None:
            # An in-flight create can still materialize at its stable name.
            continue
        if output is not None:
            container = json.loads(output)[0]
            verify(container, {
                DEPLOYMENT: options.deployment,
                'io.xgovernor.owner': intent['owner'],
                'io.xgovernor.request': intent['request_id'],
                CONTAINER_EXPIRY: str(expiry),
            })
            identity = container['Id']
            if container['Image'] != intent['image_id'] or (known_id and known_id != identity):
                raise ValueError('Docker container identity differs from the expiry ledger')
            docker(options, 'container', 'rm', '-f', identity, missing=('No such container:',))
            print(f'removed expired container {identity}', flush=True)
        with db:
            # Update only the creation intent just reconciled against Docker.
            db.execute(
                "UPDATE docker_control SET state='closed', updated_ms=? "
                "WHERE identity=? AND detail=? AND state IN ('creating','created')",
                (now, name, body),
            )


def mark_snapshot_deleted(db, options, record):
    job = options.state_dir / f'{options.deployment}-jobs' / record['id']
    if not re.fullmatch(r'snapshot-[0-9a-f]{32}', record['id']):
        raise ValueError('invalid Docker snapshot identity')
    if job.exists():
        shutil.rmtree(job)
    record['state'] = 'deleted'
    db.execute('UPDATE snapshots SET body=? WHERE id=?', (json.dumps(record), record['id']))


def reap_snapshots(db, options, now):
    records = [
        json.loads(body) for (body,) in db.execute('SELECT body FROM snapshots')
    ]
    for record in records:
        expiry = record.get('expires_at_ms')
        image_id = record.get('image')
        if (expiry is None or expiry > now or record['state'] not in ('ready', 'deleting')
                or not image_id):
            continue
        if db.execute(
            'SELECT 1 FROM snapshot_loads WHERE snapshot=? AND done=0 LIMIT 1',
            (record['id'],),
        ).fetchone():
            continue
        if any(child['parent_image'] == image_id and child['state'] != 'deleted'
               for child in records):
            continue
        output = docker(options, 'image', 'inspect', image_id,
                        missing=('No such image', 'No such object'))
        if output is None:
            mark_snapshot_deleted(db, options, record)
            continue
        image = json.loads(output)[0]
        verify(image, {
            DEPLOYMENT: options.deployment,
            'io.xgovernor.owner': record['owner'],
            'io.xgovernor.snapshot': record['id'],
            SNAPSHOT_EXPIRY: str(expiry),
        })
        if image['Id'] != image_id:
            raise ValueError('Docker snapshot image differs from the expiry ledger')
        tag = f'xgovernor-snapshot/{options.deployment.lower()}:{record["id"]}'
        if image.get('RepoTags') != [tag]:
            raise ValueError('Docker snapshot does not have its exclusive deployment tag')
        containers = docker(options, 'container', 'ls', '-aq', '--filter', f'ancestor={image_id}')
        if containers.strip():
            continue
        # A non-forced removal also protects containers created after the list.
        docker(options, 'image', 'rm', image_id, missing=('No such image',))
        mark_snapshot_deleted(db, options, record)
        print(f'removed expired snapshot {record["id"]}', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', required=True, type=Path)
    parser.add_argument('--deployment', required=True)
    parser.add_argument('--socket', default='/var/run/docker.sock')
    parser.add_argument('--cli', default='docker')
    options = parser.parse_args()
    if not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}', options.deployment):
        parser.error('invalid deployment')
    if not Path(options.socket).is_absolute():
        parser.error('socket must be an absolute local path')

    now = time.time_ns() // 1_000_000
    for suffix, reap in (('', reap_containers), ('-snapshots', reap_snapshots)):
        path = options.state_dir / f'{options.deployment}{suffix}.sqlite'
        with contextlib.closing(sqlite3.connect(path.resolve().as_uri() + '?mode=rw', uri=True)) as db:
            with db:
                # The snapshot pass excludes new load pins until the engine
                # has resolved each removal. Container expiry is immutable.
                if suffix:
                    db.execute('BEGIN IMMEDIATE')
                reap(db, options, now)


if __name__ == '__main__':
    main()
