#!/usr/bin/env python3
"""Lossless, byte-exact LogBlock extension with independent LZ4 blocks.

The public LogBlock artifact is a one-way preprocessor.  This module retains
its column-transposition and four heuristic families, but records an explicit
binary layout so decompression can reconstruct every source byte.  It uses a
versioned container; it does not claim compatibility with any earlier private
``.lz4pack`` implementation.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import struct
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Iterable, Iterator


MAGIC = b"LOGBLOCK-LZ4-V1\x00"
HEADER = struct.Struct("<16sQQ32s")
FRAME = struct.Struct("<QQQ32s")
BLOCK_MAGIC = b"LBB1"
MAX_FRAME_BYTES = 1 << 34

TAG_TO_ID = {"raw": 0, "constant": 1, "delta": 2, "dictionary": 3, "prefix": 4}
ID_TO_TAG = {value: key for key, value in TAG_TO_ID.items()}


DATASET_FORMATS = {
    "HDFS": r"<Year:2><Month:2><Day:2> <Hour:2><Minute:2><Second:2> <Pid> <Level> <Component>: <Content>",
    "Hadoop": r"<Year:4>-<Month:2>-<Day:2> <Hour:2>:<Minute:2>:<Second:2>,<Millisecond:3> <Level> \[<Process>\] <Component>: <Content>",
    "Spark": r"<Year:2>/<Month:2>/<Day:2> <Hour:2>:<Minute:2>:<Second:2> <Level> <Component>: <Content>",
    "Zookeeper": r"<Year:4>-<Month:2>-<Day:2> <Hour:2>:<Minute:2>:<Second:2>,<Millisecond:3> - <Level>  \[<Node>:<Component>@<Id>\] - <Content>",
    "OpenStack": r"nova-<ComponentName>.log(.<Index>)?.<Year1:4>-<Month1:2>-<Day1:2>_<Hour1:2>:<Minute1:2>:<Second1:2> <Year:4>-<Month:2>-<Day:2> <Hour:2>:<Minute:2>:<Second:2>.<Millisecond:3> <Pid> <Level> <Component> \[<ADDR>\] <Content>",
    "BGL": r"<Label> <Timestamp> <Year1:4>.<Month1:2>.<Day1:2> <Node> <Year:4>-<Month:2>-<Day:2>-<Hour:2>.<Minute:2>.<Second:2>.<Millisecond:6> <NodeRepeat> <Type> <Component> <Level> <Content>",
    "HPC": r"<LogId> <Node> <Component> <State> <Time> <Flag> <Content>",
    "Thunderbird": r"<Label> <Timestamp> <DYear:4>.<DMonth:2>.<DDay:2> <User> <Month> <Day> <Hour:2>:<Minute:2>:<Second:2> <Location> <Component>(\[<PID>\])?: <Content>",
    "Windows": r"<Year:4>-<Month:2>-<Day:2> <Hour:2>:<Minute:2>:<Second:2>, <Level>                  <Component>    <Content>",
    "Linux": r"<Month> <Date> <Hour:2>:<Minute:2>:<Second:2> <Level> <Component>(\[<PID>\])?: <Content>",
    "Mac": r"<Month>  <Date> <Hour:2>:<Minute:2>:<Second:2> <User> <Component>\[<PID>\]( \(<Address>\))?: <Content>",
    "Android": r"<Month:2>-<Day:2> <Hour:2>.<Minute:2>.<Second:2>.<Millisecond:3>  <Pid>  <Tid> <Level> <Component>: <Content>",
    "Android_v1": r"<Month:2>-<Day:2> <Hour:2>.<Minute:2>.<Second:2>.<Millisecond:3>  <Pid>  <Tid> <Level> <Component>: <Content>",
    "HealthApp": r"<Year:4><Month:2><Day:2>-<Hour:2>:<Minute:2>:<Second:2>:<Millisecond:3>\|<Component>\|<Pid>\|<Content>",
    "Apache": r"\[<Date:3> <Month:3> <Day:2> <Hour:2>:<Minute:2>:<Second:2> <Year:4>\] \[<Level>\] <Content>",
    "OpenSSH": r"<Date> <Day> <Hour:2>:<Minute:2>:<Second:2> <Component> sshd\[<Pid>\]: <Content>",
    "Proxifier": r"\[<Month:2>.<Day:2> <Hour:2>:<Minute:2>:<Second:2>\] <Program> - <Content>",
    "oceanbase": r"\[<Year:4>-<Month:2>-<Day:2> <Hour:2>:<Minute:2>:<Second:2>.<Microsecond:6>\] <Level>  \[<Module>\] <Content>",
}


class ArchiveError(RuntimeError):
    pass


@dataclass(frozen=True)
class EncodedColumn:
    tag: str
    payload: bytes


def encode_uvarint(value: int) -> bytes:
    if value < 0:
        raise ValueError("uvarint cannot encode a negative value")
    output = bytearray()
    while value >= 0x80:
        output.append((value & 0x7F) | 0x80)
        value >>= 7
    output.append(value)
    return bytes(output)


def read_uvarint(data: bytes, position: int) -> tuple[int, int]:
    value = 0
    shift = 0
    for _ in range(10):
        if position >= len(data):
            raise ArchiveError("truncated varint")
        byte = data[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            return value, position
        shift += 7
    raise ArchiveError("varint is too long")


def encode_svarint(value: int) -> bytes:
    return encode_uvarint((value << 1) ^ (value >> (value.bit_length() + 1)))


def decode_svarint(data: bytes, position: int) -> tuple[int, int]:
    value, position = read_uvarint(data, position)
    return (value >> 1) ^ -(value & 1), position


def pack_bytes(value: bytes) -> bytes:
    return encode_uvarint(len(value)) + value


def unpack_bytes(data: bytes, position: int) -> tuple[bytes, int]:
    length, position = read_uvarint(data, position)
    end = position + length
    if end > len(data):
        raise ArchiveError("truncated byte string")
    return data[position:end], end


def pack_list(values: Iterable[bytes]) -> bytes:
    return b"".join(pack_bytes(value) for value in values)


_CANONICAL_INTEGER = re.compile(rb"-?(?:0|[1-9][0-9]*)\Z")


def encode_column(values: list[bytes]) -> EncodedColumn:
    if not values:
        return EncodedColumn("raw", b"")
    if all(value == values[0] for value in values):
        return EncodedColumn("constant", pack_bytes(values[0]))
    if all(_CANONICAL_INTEGER.fullmatch(value) for value in values):
        numbers = [int(value) for value in values]
        previous = 0
        payload = bytearray()
        for index, value in enumerate(numbers):
            delta = value if index == 0 else value - previous
            payload.extend(encode_svarint(delta))
            previous = value
        return EncodedColumn("delta", bytes(payload))

    unique: list[bytes] = []
    indices: dict[bytes, int] = {}
    for value in values:
        if value not in indices:
            indices[value] = len(unique)
            unique.append(value)
    if len(unique) <= max(1, int(0.1 * len(values))):
        payload = bytearray(encode_uvarint(len(unique)))
        payload.extend(pack_list(unique))
        payload.extend(b"".join(encode_uvarint(indices[value]) for value in values))
        return EncodedColumn("dictionary", bytes(payload))

    prefix = os.path.commonprefix(values)
    if prefix:
        return EncodedColumn("prefix", pack_bytes(prefix) + pack_list(value[len(prefix) :] for value in values))
    return EncodedColumn("raw", pack_list(values))


def decode_column(tag: str, payload: bytes, count: int) -> list[bytes]:
    position = 0
    if tag == "constant":
        value, position = unpack_bytes(payload, position)
        values = [value] * count
    elif tag == "delta":
        values = []
        current = 0
        for index in range(count):
            delta, position = decode_svarint(payload, position)
            current = delta if index == 0 else current + delta
            values.append(str(current).encode("ascii"))
    elif tag == "dictionary":
        size, position = read_uvarint(payload, position)
        dictionary = []
        for _ in range(size):
            value, position = unpack_bytes(payload, position)
            dictionary.append(value)
        values = []
        for _ in range(count):
            index, position = read_uvarint(payload, position)
            if index >= len(dictionary):
                raise ArchiveError("dictionary index is out of range")
            values.append(dictionary[index])
    elif tag == "prefix":
        prefix, position = unpack_bytes(payload, position)
        values = []
        for _ in range(count):
            suffix, position = unpack_bytes(payload, position)
            values.append(prefix + suffix)
    elif tag == "raw":
        values = []
        for _ in range(count):
            value, position = unpack_bytes(payload, position)
            values.append(value)
    else:
        raise ArchiveError(f"unknown column codec {tag!r}")
    if position != len(payload):
        raise ArchiveError(f"trailing bytes in {tag} column")
    return values


def _write_length(output: bytearray, length: int) -> None:
    while length >= 255:
        output.append(255)
        length -= 255
    output.append(length)


def lz4_compress(data: bytes) -> bytes:
    """Encode a standards-compatible raw LZ4 block using a greedy matcher."""
    if not data:
        return b"\x00"
    output = bytearray()
    table: dict[bytes, int] = {}
    anchor = 0
    cursor = 0
    # LZ4 requires the last five source bytes to be literals and the final
    # match to start at least twelve bytes before the end of the block.  Some
    # permissive decoders accept streams that violate this, but the reference
    # decoder correctly rejects them.
    match_start_limit = len(data) - 12
    limit = len(data) - 4
    while cursor <= limit:
        if cursor > match_start_limit:
            break
        key = data[cursor : cursor + 4]
        previous = table.get(key)
        table[key] = cursor
        if previous is None or cursor - previous > 65535 or data[previous : previous + 4] != key:
            cursor += 1
            continue

        match_end = cursor + 4
        source = previous + 4
        literal_tail_start = len(data) - 5
        while match_end < literal_tail_start and data[source] == data[match_end]:
            source += 1
            match_end += 1
        literal_length = cursor - anchor
        match_length = match_end - cursor
        output.append((min(literal_length, 15) << 4) | min(match_length - 4, 15))
        if literal_length >= 15:
            _write_length(output, literal_length - 15)
        output.extend(data[anchor:cursor])
        output.extend(struct.pack("<H", cursor - previous))
        if match_length - 4 >= 15:
            _write_length(output, match_length - 4 - 15)

        update = cursor + 1
        cursor = match_end
        while update < cursor and update <= limit:
            table[data[update : update + 4]] = update
            update += 1
        anchor = cursor

    literal_length = len(data) - anchor
    output.append(min(literal_length, 15) << 4)
    if literal_length >= 15:
        _write_length(output, literal_length - 15)
    output.extend(data[anchor:])
    return bytes(output)


def _read_lz4_length(data: bytes, position: int, base: int) -> tuple[int, int]:
    length = base
    if base != 15:
        return length, position
    while True:
        if position >= len(data):
            raise ArchiveError("truncated LZ4 length")
        value = data[position]
        position += 1
        length += value
        if value != 255:
            return length, position


def lz4_decompress(data: bytes, expected_size: int) -> bytes:
    output = bytearray()
    position = 0
    while position < len(data):
        token = data[position]
        position += 1
        literal_length, position = _read_lz4_length(data, position, token >> 4)
        end = position + literal_length
        if end > len(data):
            raise ArchiveError("truncated LZ4 literals")
        output.extend(data[position:end])
        position = end
        if position == len(data):
            break
        if position + 2 > len(data):
            raise ArchiveError("truncated LZ4 offset")
        offset = struct.unpack_from("<H", data, position)[0]
        position += 2
        if offset == 0 or offset > len(output):
            raise ArchiveError("invalid LZ4 offset")
        match_length, position = _read_lz4_length(data, position, token & 0x0F)
        match_length += 4
        for _ in range(match_length):
            output.append(output[-offset])
        if len(output) > expected_size:
            raise ArchiveError("LZ4 block expands beyond its declared size")
    if len(output) != expected_size:
        raise ArchiveError(
            f"LZ4 size mismatch: expected {expected_size} bytes, decoded {len(output)}"
        )
    return bytes(output)


def compile_log_format(log_format: str) -> tuple[list[str], re.Pattern[bytes]]:
    headers: list[str] = []
    splitters = re.split(r"(<[^<>]+>)", log_format)
    pattern = ""
    for index, splitter in enumerate(splitters):
        if index % 2 == 0:
            pattern += re.sub(" +", r"\\s+", splitter)
            continue
        descriptor = splitter.strip("<>")
        parts = descriptor.split(":", 1)
        header = parts[0]
        if header in headers:
            raise ValueError(f"duplicate log-format field {header!r}")
        headers.append(header)
        pattern += f"(?P<{header}>.{{{int(parts[1])}}})" if len(parts) == 2 else f"(?P<{header}>.*?)"
    try:
        return headers, re.compile(("^" + pattern + "$").encode("ascii"))
    except (UnicodeEncodeError, re.error) as exc:
        raise ValueError(f"invalid ASCII LogBlock format: {log_format!r}: {exc}") from exc


def split_record(record: bytes) -> tuple[bytes, bytes]:
    if record.endswith(b"\r\n"):
        return record[:-2], b"\r\n"
    if record.endswith(b"\n"):
        return record[:-1], b"\n"
    return record, b""


def iter_blocks(stream: BinaryIO, target_bytes: int) -> Iterator[list[bytes]]:
    block: list[bytes] = []
    size = 0
    for record in stream:
        if block and size + len(record) > target_bytes:
            yield block
            block = []
            size = 0
        block.append(record)
        size += len(record)
    if block:
        yield block


def _components(record: bytes, headers: list[str], regex: re.Pattern[bytes]) -> list[bytes] | None:
    match = regex.search(record)
    if match is None:
        return None
    output: list[bytes] = []
    cursor = 0
    for header in headers:
        start, end = match.span(header)
        if start < 0:
            output.extend((b"", b""))
            continue
        output.extend((record[cursor:start], record[start:end]))
        cursor = end
    output.append(record[cursor:])
    return output


def encode_block(records: list[bytes], headers: list[str], regex: re.Pattern[bytes]) -> tuple[bytes, int]:
    component_count = 2 * len(headers) + 1
    columns: list[list[bytes]] = [[] for _ in range(3 + component_count)]
    unmatched = 0
    for record_with_ending in records:
        record, ending = split_record(record_with_ending)
        parts = _components(record, headers, regex)
        matched = parts is not None
        columns[0].append(b"1" if matched else b"0")
        columns[1].append(ending)
        columns[2].append(b"" if matched else record)
        if matched:
            for column, value in zip(columns[3:], parts):
                column.append(value)
        else:
            unmatched += 1
            for column in columns[3:]:
                column.append(b"")

    output = bytearray(BLOCK_MAGIC)
    output.extend(encode_uvarint(len(records)))
    output.extend(encode_uvarint(component_count))
    output.extend(encode_uvarint(len(columns)))
    for values in columns:
        encoded = encode_column(values)
        output.append(TAG_TO_ID[encoded.tag])
        output.extend(pack_bytes(encoded.payload))
    return bytes(output), unmatched


def decode_block(payload: bytes) -> bytes:
    if not payload.startswith(BLOCK_MAGIC):
        raise ArchiveError("invalid LogBlock block magic")
    position = len(BLOCK_MAGIC)
    record_count, position = read_uvarint(payload, position)
    component_count, position = read_uvarint(payload, position)
    column_count, position = read_uvarint(payload, position)
    if column_count != component_count + 3:
        raise ArchiveError("invalid LogBlock column count")
    columns: list[list[bytes]] = []
    for _ in range(column_count):
        if position >= len(payload):
            raise ArchiveError("truncated LogBlock column tag")
        tag_id = payload[position]
        position += 1
        tag = ID_TO_TAG.get(tag_id)
        if tag is None:
            raise ArchiveError(f"unknown LogBlock column tag {tag_id}")
        encoded, position = unpack_bytes(payload, position)
        columns.append(decode_column(tag, encoded, record_count))
    if position != len(payload):
        raise ArchiveError("trailing bytes in LogBlock block")

    output = bytearray()
    for row in range(record_count):
        flag = columns[0][row]
        if flag == b"1":
            output.extend(b"".join(column[row] for column in columns[3:]))
        elif flag == b"0":
            output.extend(columns[2][row])
        else:
            raise ArchiveError("invalid matched-record flag")
        output.extend(columns[1][row])
    return bytes(output)


def _temporary_path(path: Path) -> Path:
    return path.with_name(path.name + f".tmp-{os.getpid()}")


def compress_file(
    source: Path,
    archive: Path,
    *,
    log_format: str,
    block_bytes: int,
) -> dict[str, int | str]:
    if block_bytes <= 0:
        raise ValueError("block_bytes must be positive")
    headers, regex = compile_log_format(log_format)
    temporary = _temporary_path(archive)
    archive.parent.mkdir(parents=True, exist_ok=True)
    source_digest = hashlib.sha256()
    source_size = 0
    block_count = 0
    oversize_blocks = 0
    unmatched_records = 0
    container_bytes = 0
    try:
        with source.open("rb") as input_stream, temporary.open("w+b") as output:
            output.write(HEADER.pack(MAGIC, 0, 0, b"\x00" * 32))
            for records in iter_blocks(input_stream, block_bytes):
                raw_block = b"".join(records)
                source_digest.update(raw_block)
                source_size += len(raw_block)
                if len(records) == 1 and len(raw_block) > block_bytes:
                    oversize_blocks += 1
                block_payload, unmatched = encode_block(records, headers, regex)
                compressed = lz4_compress(block_payload)
                output.write(
                    FRAME.pack(
                        len(raw_block),
                        len(block_payload),
                        len(compressed),
                        hashlib.sha256(raw_block).digest(),
                    )
                )
                output.write(compressed)
                block_count += 1
                unmatched_records += unmatched
                container_bytes += len(block_payload)
            output.seek(0)
            output.write(HEADER.pack(MAGIC, block_count, source_size, source_digest.digest()))
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, archive)
    except BaseException:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        raise
    return {
        "operation": "compress",
        "format": "logblock-lossless-lz4-v1",
        "backend": "lz4-block",
        "processed_blocks": block_count,
        "oversize_blocks": oversize_blocks,
        "unmatched_records": unmatched_records,
        "container_bytes": container_bytes,
        "source_bytes": source_size,
        "archive_bytes": archive.stat().st_size,
        "source_sha256": source_digest.hexdigest(),
    }


def _read_exact(stream: BinaryIO, size: int, label: str) -> bytes:
    data = stream.read(size)
    if len(data) != size:
        raise ArchiveError(f"truncated {label}")
    return data


def decompress_file(archive: Path, restored: Path) -> dict[str, int | str]:
    temporary = _temporary_path(restored)
    restored.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    restored_size = 0
    try:
        with archive.open("rb") as input_stream:
            magic, block_count, source_size, expected_digest = HEADER.unpack(
                _read_exact(input_stream, HEADER.size, "LogBlock header")
            )
            if magic != MAGIC:
                raise ArchiveError("unsupported LogBlock archive magic/version")
            with temporary.open("wb") as output:
                for block_index in range(block_count):
                    raw_size, payload_size, compressed_size, block_digest = FRAME.unpack(
                        _read_exact(input_stream, FRAME.size, f"frame {block_index} header")
                    )
                    if payload_size > MAX_FRAME_BYTES or compressed_size > MAX_FRAME_BYTES:
                        raise ArchiveError("LogBlock frame length exceeds safety limit")
                    compressed = _read_exact(input_stream, compressed_size, f"frame {block_index}")
                    payload = lz4_decompress(compressed, payload_size)
                    raw = decode_block(payload)
                    if len(raw) != raw_size or hashlib.sha256(raw).digest() != block_digest:
                        raise ArchiveError(f"frame {block_index} reconstructed-byte checksum mismatch")
                    output.write(raw)
                    digest.update(raw)
                    restored_size += len(raw)
                if input_stream.read(1):
                    raise ArchiveError("trailing bytes after final LogBlock frame")
                output.flush()
                os.fsync(output.fileno())
        if restored_size != source_size or digest.digest() != expected_digest:
            raise ArchiveError("complete reconstructed file checksum mismatch")
        os.replace(temporary, restored)
    except BaseException:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        raise
    return {
        "operation": "decompress",
        "format": "logblock-lossless-lz4-v1",
        "backend": "lz4-block",
        "processed_blocks": block_count,
        "restored_bytes": restored_size,
        "restored_sha256": digest.hexdigest(),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="operation", required=True)
    compress = subparsers.add_parser("compress")
    compress.add_argument("--input", required=True, type=Path)
    compress.add_argument("--output", required=True, type=Path)
    compress.add_argument("--dataset", required=True, choices=sorted(DATASET_FORMATS))
    compress.add_argument("--block-bytes", required=True, type=int)
    decompress = subparsers.add_parser("decompress")
    decompress.add_argument("--input", required=True, type=Path)
    decompress.add_argument("--output", required=True, type=Path)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.operation == "compress":
        stats = compress_file(
            args.input,
            args.output,
            log_format=DATASET_FORMATS[args.dataset],
            block_bytes=args.block_bytes,
        )
    else:
        stats = decompress_file(args.input, args.output)
    print(json.dumps(stats, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ArchiveError, OSError, ValueError) as exc:
        print(f"logblock-lossless: {exc}", file=sys.stderr)
        raise SystemExit(2)
