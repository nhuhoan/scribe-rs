#!/usr/bin/env python3
"""Convert original Scribe framed local buffer files into Rust retry journals.
Run offline. Does not modify source files. Rejects malformed data and existing outputs.
Original StdFile framing is explicitly little endian (not Thrift network framing).
"""
import argparse, json, os, pathlib, struct, time
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('source', nargs='+', type=pathlib.Path)
parser.add_argument('--destination', type=pathlib.Path, required=True, help='the Rust route spill_dir, with server stopped')
parser.add_argument('--category', help='category for a single-category buffer')
parser.add_argument('--write-category', action='store_true', help='source alternates framed category/newline and framed message records')
args = parser.parse_args()
if args.write_category == bool(args.category): parser.error('choose exactly one of --category and --write-category')
entries = []
for source in args.source:
    data = source.read_bytes(); offset = 0; frames = []
    while offset < len(data):
        if len(data) - offset < 4: raise ValueError(f'{source}: truncated frame header at {offset}')
        size = struct.unpack_from('<I', data, offset)[0]; offset += 4
        if size == 0 or size > len(data) - offset: raise ValueError(f'{source}: invalid frame length at {offset - 4}')
        frames.append(data[offset:offset+size]); offset += size
    if args.write_category:
        if len(frames) % 2: raise ValueError(f'{source}: missing message after category frame')
        records = [(frames[i].removesuffix(b'\n').decode('utf-8'), frames[i+1]) for i in range(0, len(frames), 2)]
    else: records = [(args.category, message) for message in frames]
    entries.extend({'category': category, 'message': message.decode('utf-8', errors='replace'), 'message_bytes': list(message), 'metadata': {}, 'timestamp_ms': 0} for category, message in records)
# Parse everything before any writes. Lock the same directory lock as the Rust daemon.
import fcntl
args.destination.mkdir(parents=True, exist_ok=True)
with (args.destination / '.lock').open('a') as lock:
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    for index in range(0, len(entries), 256):
        target = args.destination / f'spill_migrated_{time.time_ns():020}_{index:020}.json'
        temp = target.with_suffix('.pending')
        with temp.open('x') as output:
            json.dump(entries[index:index+256], output, ensure_ascii=False); output.flush(); os.fsync(output.fileno())
        os.rename(temp, target)
    fd = os.open(args.destination, os.O_RDONLY)
    try: os.fsync(fd)
    finally: os.close(fd)
print(f'Migrated {len(entries)} records. Source files preserved; do not import twice.')
