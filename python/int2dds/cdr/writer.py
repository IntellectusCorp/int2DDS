"""
CDR/XCDR2 Writer for serializing DDS data types.
"""

from __future__ import annotations

import struct
import sys
from contextlib import contextmanager
from enum import IntEnum
from typing import TYPE_CHECKING, Iterator, Sequence

if TYPE_CHECKING:
    from int2dds.cdr.float128 import Float128


class Extensibility(IntEnum):
    """DDS extensibility kinds for type encoding."""

    FINAL = 0
    APPENDABLE = 1
    MUTABLE = 2


# Encapsulation IDs (big-endian in header)
_ENCAP_CDR_BE = 0x0000
_ENCAP_CDR_LE = 0x0001
_ENCAP_PL_CDR_BE = 0x0002  # PL_CDR BE (Mutable, XCDR1)
_ENCAP_PL_CDR_LE = 0x0003  # PL_CDR LE (Mutable, XCDR1)
_ENCAP_CDR2_BE = 0x0006  # PLAINCDR2 BE (Final)
_ENCAP_CDR2_LE = 0x0007  # PLAINCDR2 LE (Final)
_ENCAP_DCDR2_BE = 0x0008  # DELIMITED_CDR2 BE (Appendable)
_ENCAP_DCDR2_LE = 0x0009  # DELIMITED_CDR2 LE (Appendable)
_ENCAP_PL_CDR2_BE = 0x000A  # PL_CDR2 BE (Mutable)
_ENCAP_PL_CDR2_LE = 0x000B  # PL_CDR2 LE (Mutable)

# Mutable member-header markers (shared by XCDR1 PL_CDR and XCDR2 EMHEADER paths)
MEMBER_ID_SENTINEL = 0x3F02
PID_EXTENDED = 0x3F01  # PL_CDR v1 long-form member header marker
MAX_SHORT_MEMBER_ID = 0x3F00  # member ids above this need the long form
MAX_SHORT_LENGTH = 0xFFFF  # content lengths above this need the long form
_MU_FLAG = 0x4000  # must-understand bit in a PL_CDR pid

_HOST_IS_LE = sys.byteorder == "little"

# struct format character -> element kind. Buffer bytes are reused only within one kind.
_PRIM_KINDS = {
    **dict.fromkeys("?", "bool"),
    **dict.fromkeys("bhilqn", "signed"),
    **dict.fromkeys("BHILQN", "unsigned"),
    **dict.fromkeys("fd", "float"),
}


class CdrWriter:
    """
    CDR/XCDR2 serialization writer.

    Writes data in CDR (Common Data Representation) format with optional
    XCDR2 extensions for appendable and mutable types.

    Example:
        >>> writer = CdrWriter(extensibility=Extensibility.APPENDABLE)
        >>> writer.write_u32(42)
        >>> writer.write_string("hello")
        >>> data = writer.to_bytes()
    """

    __slots__ = ("_buf", "_le", "_xcdr2", "_origin", "_extensibility")

    def __init__(
        self,
        extensibility: Extensibility = Extensibility.APPENDABLE,
        little_endian: bool = True,
        xcdr2: bool = False,
    ) -> None:
        """
        Initialize a CDR writer.

        Args:
            extensibility: Type extensibility (FINAL, APPENDABLE, MUTABLE)
            little_endian: Use little-endian byte order (default True)
            xcdr2: Use XCDR2 encoding (default False; effective write default is XCDR1)
        """
        self._buf = bytearray()
        self._le = little_endian
        self._xcdr2 = xcdr2
        self._extensibility = extensibility
        self._origin = 0

        # Write encapsulation header
        self._write_encapsulation()

    def _write_encapsulation(self) -> None:
        """Write the CDR encapsulation header."""
        if self._xcdr2:
            if self._extensibility == Extensibility.FINAL:
                encap_id = _ENCAP_CDR2_LE if self._le else _ENCAP_CDR2_BE
            elif self._extensibility == Extensibility.APPENDABLE:
                encap_id = _ENCAP_DCDR2_LE if self._le else _ENCAP_DCDR2_BE
            else:  # MUTABLE
                encap_id = _ENCAP_PL_CDR2_LE if self._le else _ENCAP_PL_CDR2_BE
        elif self._extensibility == Extensibility.MUTABLE:
            # XCDR1 mutable is PL_CDR (PID member headers), not PLAIN_CDR.
            encap_id = _ENCAP_PL_CDR_LE if self._le else _ENCAP_PL_CDR_BE
        else:
            encap_id = _ENCAP_CDR_LE if self._le else _ENCAP_CDR_BE

        # Encapsulation header is always big-endian: [encap_id(2), options(2)]
        self._buf.extend(struct.pack(">HH", encap_id, 0))
        self._origin = 4

    def _require_xcdr2(self, what: str) -> None:
        """Guard XCDR2-only constructs against misuse on an XCDR1 writer."""
        if not self._xcdr2:
            raise ValueError(
                f"{what} is XCDR2-only; this writer is XCDR1. XCDR1 mutable "
                "types use PL_CDR (PID member headers), not EMHEADER."
            )

    def _align(self, alignment: int) -> None:
        """Align the write position to the given boundary."""
        if alignment <= 1:
            return

        # XCDR2: max alignment capped at 4 bytes
        actual = min(alignment, 4) if self._xcdr2 else alignment

        # Alignment is relative to data start (after encapsulation header),
        # or to the XCDR1 member value start
        stream_pos = len(self._buf) - self._origin
        padding = (actual - (stream_pos % actual)) % actual

        if padding > 0:
            self._buf.extend(b"\x00" * padding)

    # -------------------------------------------------------------------------
    # Primitive writes
    # -------------------------------------------------------------------------

    def write_bool(self, val: bool) -> None:
        """Write a boolean value (1 byte)."""
        self._buf.append(1 if val else 0)

    def write_u8(self, val: int) -> None:
        """Write an unsigned 8-bit integer."""
        self._buf.append(val & 0xFF)

    def write_i8(self, val: int) -> None:
        """Write a signed 8-bit integer."""
        self._buf.extend(struct.pack("b", val))

    def write_u16(self, val: int) -> None:
        """Write an unsigned 16-bit integer."""
        self._align(2)
        fmt = "<H" if self._le else ">H"
        self._buf.extend(struct.pack(fmt, val))

    def write_i16(self, val: int) -> None:
        """Write a signed 16-bit integer."""
        self._align(2)
        fmt = "<h" if self._le else ">h"
        self._buf.extend(struct.pack(fmt, val))

    def write_u32(self, val: int) -> None:
        """Write an unsigned 32-bit integer."""
        self._align(4)
        fmt = "<I" if self._le else ">I"
        self._buf.extend(struct.pack(fmt, val))

    def write_i32(self, val: int) -> None:
        """Write a signed 32-bit integer."""
        self._align(4)
        fmt = "<i" if self._le else ">i"
        self._buf.extend(struct.pack(fmt, val))

    def write_u64(self, val: int) -> None:
        """Write an unsigned 64-bit integer."""
        self._align(4 if self._xcdr2 else 8)  # XCDR2 caps at 4-byte alignment
        fmt = "<Q" if self._le else ">Q"
        self._buf.extend(struct.pack(fmt, val))

    def write_i64(self, val: int) -> None:
        """Write a signed 64-bit integer."""
        self._align(4 if self._xcdr2 else 8)
        fmt = "<q" if self._le else ">q"
        self._buf.extend(struct.pack(fmt, val))

    def write_f32(self, val: float) -> None:
        """Write a 32-bit float."""
        self._align(4)
        fmt = "<f" if self._le else ">f"
        self._buf.extend(struct.pack(fmt, val))

    def write_f64(self, val: float) -> None:
        """Write a 64-bit double."""
        self._align(4 if self._xcdr2 else 8)
        fmt = "<d" if self._le else ">d"
        self._buf.extend(struct.pack(fmt, val))

    def write_f128(self, val: Float128) -> None:
        """Write an IEEE binary128 (``float128``)."""
        self._align(4 if self._xcdr2 else 8)
        self._buf.extend(val.to_bytes(self._le))

    def write_char(self, val: str) -> None:
        """Write a single character (1 byte)."""
        self._buf.append(ord(val[0]) if val else 0)

    # -------------------------------------------------------------------------
    # String and sequence
    # -------------------------------------------------------------------------

    def write_string(self, val: str) -> None:
        """
        Write a string with length prefix.

        The string is encoded as UTF-8 with a null terminator.
        Length includes the null terminator.
        """
        encoded = val.encode("utf-8") + b"\x00"
        self.write_u32(len(encoded))
        self._buf.extend(encoded)

    def write_wstring(self, val: str) -> None:
        """
        Write a wide string (UTF-16) with length prefix.

        Length is the number of bytes (XTypes 1.3 7.4.1.1.2). No null terminator.
        """
        encoding = "utf-16-le" if self._le else "utf-16-be"
        encoded = val.encode(encoding)
        self.write_u32(len(encoded))
        self._align(2)
        self._buf.extend(encoded)

    def write_seq_header(self, count: int) -> None:
        """Write a sequence header (element count as u32)."""
        self.write_u32(count)

    def write_prim_seq(self, values: Sequence[float], fmt_char: str) -> None:
        """
        Write a sequence of numeric primitives in a single struct call.

        Args:
            values: Element values
            fmt_char: struct format character of the element (? b B h H i I q Q f d)
        """
        self.write_seq_header(len(values))
        self.write_prim_array(values, fmt_char, len(values))

    def write_prim_array(self, values: Sequence[float], fmt_char: str, count: int) -> None:
        """
        Write ``count`` numeric primitives in a single struct call, without a length prefix.

        A buffer object (bytes, array.array, numpy array) whose elements already have
        the wire layout is copied as-is instead of being packed element by element.

        Raises:
            struct.error: If ``len(values)`` differs from ``count`` or a value is out of range
        """
        if count == 0:
            return

        size = struct.calcsize("<" + fmt_char)
        self._align(size)

        view = self._wire_layout_view(values, fmt_char, size)
        if view is None:
            order = "<" if self._le else ">"
            self._buf += struct.pack(f"{order}{count}{fmt_char}", *values)
            return

        if len(view) != count:
            raise struct.error(f"expected {count} elements, got {len(view)}")
        self._buf += view

    def _wire_layout_view(self, values: object, fmt_char: str, size: int) -> memoryview | None:
        """Return ``values`` as a memoryview if its bytes equal the wire bytes, else None."""
        try:
            view = memoryview(values)  # type: ignore[arg-type]
        except TypeError:
            return None

        buffer_format = view.format
        is_buffer_le = _HOST_IS_LE
        if buffer_format[:1] in "<>":
            is_buffer_le = buffer_format[0] == "<"
        buffer_char = buffer_format.lstrip("@=<>")

        is_same_kind = _PRIM_KINDS.get(buffer_char) == _PRIM_KINDS[fmt_char]
        if (
            view.ndim == 1
            and view.c_contiguous
            and view.itemsize == size
            and is_same_kind
            and (is_buffer_le == self._le or size == 1)
        ):
            return view
        return None

    def write_bytes(self, data: bytes | bytearray) -> None:
        """Write raw bytes without length prefix."""
        self._buf.extend(data)

    def write_enum(self, discriminant: int) -> None:
        """Write an enum discriminant value (i32)."""
        self.write_i32(discriminant)

    # -------------------------------------------------------------------------
    # XCDR2 DHEADER (Delimited Header for Appendable/Mutable types)
    # -------------------------------------------------------------------------

    @contextmanager
    def dheader(self) -> Iterator[None]:
        """
        Context manager for writing a DHEADER block.

        Used for appendable and mutable types. Writes a size placeholder,
        yields for content writing, then backpatches the size.

        Example:
            >>> with writer.dheader():
            ...     writer.write_u32(value1)
            ...     writer.write_string(value2)
        """
        self._align(4)
        token = len(self._buf)
        # Write placeholder for object size
        self._buf.extend(b"\x00\x00\x00\x00")
        yield
        # Backpatch the size
        object_size = len(self._buf) - token - 4
        fmt = "<I" if self._le else ">I"
        struct.pack_into(fmt, self._buf, token, object_size)

    def write_dheader_begin(self) -> int:
        """
        Begin a DHEADER block and return a token for finalization.

        Returns:
            Token to pass to write_dheader_finalize()
        """
        self._align(4)
        token = len(self._buf)
        self._buf.extend(b"\x00\x00\x00\x00")
        return token

    def write_dheader_finalize(self, token: int) -> None:
        """Finalize a DHEADER block by backpatching the size."""
        object_size = len(self._buf) - token - 4
        fmt = "<I" if self._le else ">I"
        struct.pack_into(fmt, self._buf, token, object_size)

    # -------------------------------------------------------------------------
    # XCDR2 EMHEADER (Element Member Header for Mutable types)
    # -------------------------------------------------------------------------

    def write_emheader(
        self, member_id: int, data_length: int, must_understand: bool = False
    ) -> None:
        """
        Write an EMHEADER for a mutable type field using LC=4 (NEXTINT) encoding.

        Args:
            member_id: Field member ID (0..0x0FFFFFFF, 28 bits)
            data_length: Length of the field data
            must_understand: Whether the field must be understood
        """
        self._require_xcdr2("EMHEADER")
        if member_id > 0x0FFFFFFF:
            raise ValueError(f"EMHEADER member_id exceeds 28 bits: 0x{member_id:X}")
        mu_bit = 0x80000000 if must_understand else 0
        header = mu_bit | (4 << 28) | (member_id & 0x0FFFFFFF)
        self.write_u32(header)
        self.write_u32(data_length)

    @contextmanager
    def emheader(self, member_id: int, must_understand: bool = False) -> Iterator[None]:
        """
        Context manager for writing an EMHEADER block.

        Example:
            >>> with writer.emheader(member_id=0):
            ...     writer.write_u32(field_value)
        """
        token = self.write_emheader_begin(member_id, must_understand)
        yield
        self.write_emheader_finalize(token)

    def write_emheader_begin(self, member_id: int, must_understand: bool = False) -> int:
        """
        Begin an EMHEADER block and return a token for finalization.

        Always uses LC=4 format (8 bytes) for easy backpatching.

        Returns:
            Token to pass to write_emheader_finalize()
        """
        self._require_xcdr2("EMHEADER")
        if member_id > 0x0FFFFFFF:
            raise ValueError(f"EMHEADER member_id exceeds 28 bits: 0x{member_id:X}")
        mu_bit = 0x80000000 if must_understand else 0
        header = mu_bit | (4 << 28) | (member_id & 0x0FFFFFFF)
        self.write_u32(header)
        token = len(self._buf)
        self._buf.extend(b"\x00\x00\x00\x00")  # Placeholder for length
        return token

    def write_emheader_finalize(self, token: int) -> None:
        """Finalize an EMHEADER block by backpatching the length."""
        data_length = len(self._buf) - token - 4
        fmt = "<I" if self._le else ">I"
        struct.pack_into(fmt, self._buf, token, data_length)

    def write_sentinel(self) -> None:
        """Write a sentinel marker (end of mutable struct fields)."""
        self._require_xcdr2("Sentinel")
        self.write_u32(MEMBER_ID_SENTINEL)

    # -------------------------------------------------------------------------
    # XCDR1 PL_CDR member headers (Mutable types under XCDR1)
    # -------------------------------------------------------------------------

    @contextmanager
    def member_v1(self, member_id: int, must_understand: bool = False) -> Iterator[None]:
        """
        Context manager for a PL_CDR v1 member (XCDR1 mutable). Mirrors the Rust
        core's ``write_member_with_v1``: a 4-byte short header when the id and
        content fit, otherwise a 12-byte long (PID_EXTENDED) header.

        Example:
            >>> with writer.member_v1(member_id=0):
            ...     writer.write_u32(field_value)
        """
        token = self.write_member_v1_begin(member_id)
        yield
        self.write_member_v1_finalize(token, member_id, must_understand)

    def write_member_v1_begin(self, member_id: int) -> int:
        """Begin a PL_CDR v1 member: 4-align and reserve the header. Returns a token."""
        if member_id > 0x0FFFFFFF:
            raise ValueError(f"member_id exceeds 28 bits: 0x{member_id:X}")
        self._align(4)
        if member_id <= MAX_SHORT_MEMBER_ID:
            self._buf.extend(b"\x00\x00\x00\x00")
        else:
            self._buf.extend(b"\x00" * 12)
        token = self._origin
        self._origin = len(self._buf)
        return token

    def write_member_v1_finalize(
        self, token: int, member_id: int, must_understand: bool = False
    ) -> None:
        """Backpatch a PL_CDR v1 member header, promoting to long form if needed."""
        flags = _MU_FLAG if must_understand else 0
        fmt16 = "<H" if self._le else ">H"
        fmt32 = "<I" if self._le else ">I"
        short_reserved = member_id <= MAX_SHORT_MEMBER_ID
        content_start = self._origin
        header_pos = content_start - (4 if short_reserved else 12)
        self._origin = token
        content_len = len(self._buf) - content_start
        if short_reserved and content_len <= MAX_SHORT_LENGTH:
            pid = flags | (member_id & 0x3FFF)
            struct.pack_into(fmt16, self._buf, header_pos, pid)
            struct.pack_into(fmt16, self._buf, header_pos + 2, content_len)
            return
        if short_reserved:
            # Content too large for the short form: make room for 8 more header bytes.
            self._buf[header_pos + 4 : header_pos + 4] = b"\x00" * 8
        pid_ext = flags | PID_EXTENDED
        struct.pack_into(fmt16, self._buf, header_pos, pid_ext)
        struct.pack_into(fmt16, self._buf, header_pos + 2, 8)
        struct.pack_into(fmt32, self._buf, header_pos + 4, member_id)
        struct.pack_into(fmt32, self._buf, header_pos + 8, content_len)

    def end_mutable_struct(self) -> None:
        """Write the PL_CDR sentinel that terminates an XCDR1 mutable struct."""
        self._align(4)
        fmt16 = "<H" if self._le else ">H"
        self._buf.extend(struct.pack(fmt16, MEMBER_ID_SENTINEL))
        self._buf.extend(struct.pack(fmt16, 0))

    # -------------------------------------------------------------------------
    # Output
    # -------------------------------------------------------------------------

    def to_bytes(self) -> bytes:
        """Return the serialized data as bytes."""
        return bytes(self._buf)

    def __len__(self) -> int:
        """Return the current size of the serialized data."""
        return len(self._buf)
