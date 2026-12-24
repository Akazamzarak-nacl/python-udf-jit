"""Small synthetic ELF fixtures for codec acceleration unit tests."""
from __future__ import annotations

import struct

_ELF_HEADER = struct.Struct("<16sHHIQQQIHHHHHH")
_SECTION_HEADER = struct.Struct("<IIQQQQIIQQ")
_SYMBOL_ENTRY = struct.Struct("<IBBHQQ")
_DYNAMIC_ENTRY = struct.Struct("<qQ")


def synthetic_elf(
    *,
    soname: str | None = "libx265.so.199",
    symbols: tuple[str, ...] = (
        "x265_api_get_199",
        "x265_encoder_open_199",
    ),
    machine: int = 183,
    object_type: int = 3,
) -> bytes:
    """Return a minimal 64-bit little-endian ELF shared-object fixture."""

    strings = bytearray(b"\0")

    def add_string(value: str) -> int:
        offset = len(strings)
        strings.extend(value.encode("utf-8") + b"\0")
        return offset

    soname_offset = add_string(soname) if soname is not None else None
    symbol_blobs = [b"\0" * _SYMBOL_ENTRY.size]
    for name in symbols:
        name_offset = add_string(name)
        symbol_blobs.append(
            _SYMBOL_ENTRY.pack(
                name_offset,
                (1 << 4) | 2,  # STB_GLOBAL | STT_FUNC
                0,
                1,
                0,
                0,
            )
        )
    symbol_table = b"".join(symbol_blobs)
    dynamic_entries = []
    if soname_offset is not None:
        dynamic_entries.append(_DYNAMIC_ENTRY.pack(14, soname_offset))
    dynamic_entries.append(_DYNAMIC_ENTRY.pack(0, 0))
    dynamic_table = b"".join(dynamic_entries)

    content = bytearray(b"\0" * _ELF_HEADER.size)

    def append_section(data: bytes, alignment: int) -> tuple[int, int]:
        while len(content) % alignment:
            content.append(0)
        offset = len(content)
        content.extend(data)
        return offset, len(data)

    dynstr_offset, dynstr_size = append_section(bytes(strings), 8)
    dynsym_offset, dynsym_size = append_section(symbol_table, 8)
    dynamic_offset, dynamic_size = append_section(dynamic_table, 8)

    sections = [
        (0, 0, 0, 0, 0, 0, 0),
        (0, 3, dynstr_offset, dynstr_size, 0, 0, 1),
        (0, 11, dynsym_offset, dynsym_size, 1, 1, 8),
        (0, 6, dynamic_offset, dynamic_size, 1, 0, 8),
    ]
    while len(content) % 8:
        content.append(0)
    section_table_offset = len(content)
    for _name, section_type, offset, size, link, info, alignment in sections:
        entsize = (
            _SYMBOL_ENTRY.size
            if section_type == 11
            else _DYNAMIC_ENTRY.size
            if section_type == 6
            else 0
        )
        content.extend(
            _SECTION_HEADER.pack(
                _name,
                section_type,
                0,
                0,
                offset,
                size,
                link,
                info,
                alignment,
                entsize,
            )
        )
    ident = b"\x7fELF" + bytes([2, 1, 1, 0]) + b"\0" * 8
    header = _ELF_HEADER.pack(
        ident,
        object_type,
        machine,
        1,
        0,
        0,
        section_table_offset,
        0,
        _ELF_HEADER.size,
        0,
        0,
        _SECTION_HEADER.size,
        len(sections),
        0,
    )
    content[: _ELF_HEADER.size] = header
    return bytes(content)
