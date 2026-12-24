"""Minimal ELF introspection for the AArch64 x265 codec acceleration library.

The native self-check must work on deployment machines that do not install
binutils, so this module parses the ELF section table using only ``struct``.
It intentionally accepts only 64-bit little-endian ``ET_DYN`` objects with a
normal section table; anything it cannot inspect is reported as an explicit
failure instead of being treated as valid.
"""
from __future__ import annotations

import re
import struct
from dataclasses import dataclass

ELF_MAGIC = b"\x7fELF"
ELFCLASS64 = 2
ELFDATA2LSB = 1
ET_DYN = 3
EM_AARCH64 = 183

_SHT_STRTAB = 3
_SHT_DYNAMIC = 6
_SHT_NOBITS = 8
_SHT_DYNSYM = 11
_DT_NULL = 0
_DT_SONAME = 14
_STB_GLOBAL = 1
_STB_WEAK = 2
_SHN_UNDEF = 0
_SYMBOL_NAME_NONE = 0

_ELF_HEADER = struct.Struct("<16sHHIQQQIHHHHHH")
_SECTION_HEADER = struct.Struct("<IIQQQQIIQQ")
_DYNAMIC_ENTRY = struct.Struct("<qQ")
_SYMBOL_ENTRY = struct.Struct("<IBBHQQ")
_SONAME_FILENAME = re.compile(r"^libx265\.so\.(\d+)$")


class ElfError(ValueError):
    """The payload is not an ELF object this inspector can verify."""


@dataclass(frozen=True)
class ElfDynamicInfo:
    machine: int
    soname: str | None
    exported_symbols: frozenset[str]


@dataclass(frozen=True)
class NativeLibraryCheck:
    issue: str | None
    info: ElfDynamicInfo | None


@dataclass(frozen=True)
class _Section:
    section_type: int
    offset: int
    size: int
    link: int
    entry_size: int


def _unpack(header: struct.Struct, payload: bytes, offset: int):
    if offset < 0 or offset + header.size > len(payload):
        raise ElfError("truncated ELF structure")
    return header.unpack_from(payload, offset)


def _decode_c_string(table: bytes, offset: int) -> str:
    if offset < 0 or offset >= len(table):
        raise ElfError("string offset outside table")
    end = table.find(b"\0", offset)
    if end < 0:
        raise ElfError("unterminated string in ELF string table")
    try:
        return table[offset:end].decode("utf-8")
    except UnicodeDecodeError as error:
        raise ElfError("non-UTF-8 ELF string") from error


def inspect_elf(payload: bytes) -> ElfDynamicInfo:
    if len(payload) < _ELF_HEADER.size:
        raise ElfError("short ELF header")
    (
        ident,
        object_type,
        machine,
        version,
        _entry,
        _program_offset,
        section_offset,
        _flags,
        header_size,
        _program_entry_size,
        _program_count,
        section_entry_size,
        section_count,
        _section_names_index,
    ) = _unpack(_ELF_HEADER, payload, 0)
    if ident[:4] != ELF_MAGIC or version != 1:
        raise ElfError("bad ELF identification")
    if ident[4] != ELFCLASS64 or ident[5] != ELFDATA2LSB:
        raise ElfError("unsupported ELF class or byte order")
    if object_type != ET_DYN:
        raise ElfError("ELF object is not a shared library")
    if header_size != _ELF_HEADER.size:
        raise ElfError("unexpected ELF header size")
    if section_entry_size != _SECTION_HEADER.size or section_count == 0:
        raise ElfError("missing ELF section table")
    if section_offset + section_count * section_entry_size > len(payload):
        raise ElfError("ELF section table outside payload")

    sections: list[_Section] = []
    for index in range(section_count):
        (
            _name,
            section_type,
            _section_flags,
            _address,
            offset,
            size,
            link,
            _info,
            _alignment,
            entry_size,
        ) = _unpack(
            _SECTION_HEADER,
            payload,
            section_offset + index * section_entry_size,
        )
        if section_type not in (0, _SHT_NOBITS):
            if offset + size > len(payload):
                raise ElfError("ELF section outside payload")
        sections.append(_Section(section_type, offset, size, link, entry_size))

    def _linked_strings(section: _Section) -> bytes:
        if section.link >= len(sections):
            raise ElfError("section link outside table")
        target = sections[section.link]
        if target.section_type != _SHT_STRTAB:
            raise ElfError("linked section is not a string table")
        return payload[target.offset : target.offset + target.size]

    soname: str | None = None
    exported: set[str] = set()
    found_dynamic = False
    found_symbols = False
    for section in sections:
        if section.section_type == _SHT_DYNAMIC:
            found_dynamic = True
            if section.entry_size != _DYNAMIC_ENTRY.size:
                raise ElfError("unexpected dynamic entry size")
            strings = _linked_strings(section)
            for offset in range(section.offset, section.offset + section.size, _DYNAMIC_ENTRY.size):
                tag, value = _unpack(_DYNAMIC_ENTRY, payload, offset)
                if tag == _DT_NULL:
                    break
                if tag == _DT_SONAME:
                    soname = _decode_c_string(strings, value)
        elif section.section_type == _SHT_DYNSYM:
            found_symbols = True
            if section.entry_size != _SYMBOL_ENTRY.size:
                raise ElfError("unexpected symbol entry size")
            strings = _linked_strings(section)
            for offset in range(section.offset, section.offset + section.size, _SYMBOL_ENTRY.size):
                name_offset, info, _other, index, _value, _size = _unpack(
                    _SYMBOL_ENTRY,
                    payload,
                    offset,
                )
                if name_offset == _SYMBOL_NAME_NONE or index == _SHN_UNDEF:
                    continue
                if (info >> 4) not in (_STB_GLOBAL, _STB_WEAK):
                    continue
                exported.add(_decode_c_string(strings, name_offset))

    if not found_dynamic or not found_symbols:
        raise ElfError("missing dynamic or dynsym section")
    return ElfDynamicInfo(
        machine=machine,
        soname=soname,
        exported_symbols=frozenset(exported),
    )


def required_symbols(filename: str) -> tuple[str, str] | None:
    match = _SONAME_FILENAME.fullmatch(filename)
    if match is None:
        return None
    version = match.group(1)
    return f"x265_api_get_{version}", f"x265_encoder_open_{version}"


def check_native_library(payload: bytes, expected_filename: str) -> NativeLibraryCheck:
    """Check SONAME and x265 C ABI exports against a manifest filename."""

    expected_symbols = required_symbols(expected_filename)
    if expected_symbols is None:
        return NativeLibraryCheck("manifest_invalid", None)
    try:
        info = inspect_elf(payload)
    except ElfError:
        return NativeLibraryCheck("native_elf_invalid", None)
    if info.machine != EM_AARCH64:
        return NativeLibraryCheck("native_arch_mismatch", info)
    if info.soname != expected_filename:
        return NativeLibraryCheck("native_soname_mismatch", info)
    if not set(expected_symbols).issubset(info.exported_symbols):
        return NativeLibraryCheck("native_abi_mismatch", info)
    return NativeLibraryCheck(None, info)
