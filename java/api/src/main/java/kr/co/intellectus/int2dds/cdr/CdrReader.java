package kr.co.intellectus.int2dds.cdr;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * CDR decoder over a caller-owned {@link ByteBuffer}.
 *
 * <p>Does not copy and does not own the buffer. The receive path wraps a native sample loan in a
 * direct buffer and hands it here; tests hand it a heap buffer. The caller keeps the buffer valid
 * for the reader's lifetime — for a loan, that means until the loan is returned.
 */
public final class CdrReader {

    private static final int ENCAP_CDR_BE = 0x0000;
    private static final int ENCAP_CDR_LE = 0x0001;
    private static final int ENCAP_PL_CDR_BE = 0x0002;
    private static final int ENCAP_PL_CDR_LE = 0x0003;
    private static final int ENCAP_CDR2_BE = 0x0006;
    private static final int ENCAP_CDR2_LE = 0x0007;
    private static final int ENCAP_D_CDR2_BE = 0x0008;
    private static final int ENCAP_D_CDR2_LE = 0x0009;
    private static final int ENCAP_PL_CDR2_BE = 0x000A;
    private static final int ENCAP_PL_CDR2_LE = 0x000B;

    private final ByteBuffer data;
    private final int limit;
    private final boolean xcdr2;
    private int origin;
    private int pos;

    private CdrReader(ByteBuffer data, boolean littleEndian, boolean xcdr2, int headerSize) {
        this.data = data.slice();
        this.data.order(littleEndian ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN);
        this.limit = this.data.remaining();
        this.xcdr2 = xcdr2;
        this.origin = headerSize;
        this.pos = headerSize;
    }

    /** Parses the 4-byte encapsulation header to pick endianness and version. */
    public static CdrReader of(ByteBuffer data) {
        ByteBuffer slice = data.slice();
        if (slice.remaining() < 4) {
            throw new CdrUnderflowException("Data too short for encapsulation header.");
        }
        // The encapsulation id is always big-endian, whatever follows it is not.
        // Read from indices 0 and 1 of the slice, where 0 is the window's start.
        int encapId = ((slice.get(0) & 0xFF) << 8) | (slice.get(1) & 0xFF);

        boolean littleEndian;
        boolean xcdr2;
        switch (encapId) {
            case ENCAP_CDR_LE:
            case ENCAP_PL_CDR_LE:
                littleEndian = true;
                xcdr2 = false;
                break;
            case ENCAP_CDR_BE:
            case ENCAP_PL_CDR_BE:
                littleEndian = false;
                xcdr2 = false;
                break;
            case ENCAP_CDR2_LE:
            case ENCAP_D_CDR2_LE:
            case ENCAP_PL_CDR2_LE:
                littleEndian = true;
                xcdr2 = true;
                break;
            case ENCAP_CDR2_BE:
            case ENCAP_D_CDR2_BE:
            case ENCAP_PL_CDR2_BE:
                littleEndian = false;
                xcdr2 = true;
                break;
            default:
                throw new CdrInvalidEncapsulationException(
                        "Unrecognized encapsulation ID: 0x" + String.format("%04X", encapId));
        }
        return new CdrReader(slice, littleEndian, xcdr2, 4);
    }

    /** Convenience for a {@code byte[]} payload. */
    public static CdrReader of(byte[] data) {
        return of(ByteBuffer.wrap(data));
    }

    /** A reader over data with no encapsulation header, e.g. a serialized key. */
    public static CdrReader ofRaw(ByteBuffer data, boolean littleEndian, boolean xcdr2) {
        return new CdrReader(data, littleEndian, xcdr2, 0);
    }

    public int remaining() {
        return Math.max(0, limit - pos);
    }

    public int position() {
        return pos;
    }

    public boolean isXcdr2() {
        return xcdr2;
    }

    /** Advances without decoding. */
    public void skip(int count) {
        require(count);
        pos += count;
    }

    // ---- alignment and guards -------------------------------------------

    private void align(int alignment) {
        if (alignment <= 1) {
            return;
        }
        int actual = xcdr2 ? Math.min(alignment, 4) : alignment;
        int streamPos = pos - origin;
        int aligned = (streamPos + actual - 1) & ~(actual - 1);
        int newPos = aligned + origin;
        if (newPos > limit) {
            throw new CdrUnderflowException("Alignment would exceed buffer.");
        }
        pos = newPos;
    }

    private void require(int count) {
        if (count < 0) {
            throw new CdrUnderflowException("Negative byte count: " + count);
        }
        if ((long) pos + count > limit) {
            throw new CdrUnderflowException(
                    "Need " + count + " bytes but only " + remaining() + " remaining.");
        }
    }

    // ---- primitives -----------------------------------------------------

    public boolean readBool() {
        return readI8() != 0;
    }

    public byte readI8() {
        require(1);
        byte v = data.get(pos);
        pos += 1;
        return v;
    }

    /** The byte widened to its unsigned value, 0..255. */
    public int readU8() {
        return readI8() & 0xFF;
    }

    public short readI16() {
        align(2);
        require(2);
        short v = data.getShort(pos);
        pos += 2;
        return v;
    }

    /** The short widened to its unsigned value, 0..65535. */
    public int readU16() {
        return readI16() & 0xFFFF;
    }

    public int readI32() {
        align(4);
        require(4);
        int v = data.getInt(pos);
        pos += 4;
        return v;
    }

    /** The raw 32 bits. Use {@code Integer.toUnsignedLong} for the numeric value. */
    public int readU32() {
        return readI32();
    }

    public long readI64() {
        align(8);
        require(8);
        long v = data.getLong(pos);
        pos += 8;
        return v;
    }

    /** The raw 64 bits. Use {@code Long.toUnsignedString} for the numeric value. */
    public long readU64() {
        return readI64();
    }

    public float readF32() {
        return Float.intBitsToFloat(readI32());
    }

    public double readF64() {
        return Double.longBitsToDouble(readI64());
    }

    /** Reads an IEEE binary128 ({@code float128}) with 8-byte alignment. */
    public Float128 readF128() {
        align(8);
        require(16);
        long first = data.getLong(pos);
        long second = data.getLong(pos + 8);
        pos += 16;
        return data.order() == ByteOrder.LITTLE_ENDIAN
                ? new Float128(first, second)
                : new Float128(second, first);
    }

    // ---- strings, sequences, raw bytes -----------------------------------

    private static final java.nio.charset.Charset UTF8 = java.nio.charset.Charset.forName("UTF-8");

    /**
     * Reads a CDR string: a uint32 length including the terminator, then that many bytes, of which
     * the trailing NUL is dropped.
     */
    public String readString() {
        int lenWithNul = readI32();
        if (lenWithNul <= 0) {
            throw new CdrUnderflowException("Invalid string length: " + lenWithNul);
        }
        require(lenWithNul);
        int contentLen = lenWithNul - 1;
        byte[] bytes = new byte[contentLen];
        for (int i = 0; i < contentLen; i++) {
            bytes[i] = data.get(pos + i);
        }
        pos += lenWithNul; // includes the terminator
        return new String(bytes, UTF8);
    }

    /**
     * Reads a CDR wstring: a uint32 length in bytes (XTypes 1.3 7.4.1.1.2), then that many bytes
     * as u16 units. No terminator, unlike {@link #readString}, so a length of zero is the empty
     * wstring and not a malformed one.
     */
    public String readWString() {
        long needed = Integer.toUnsignedLong(readU32());
        if (needed > remaining()) {
            throw new CdrUnderflowException(
                    "wstring claims " + needed + " bytes but only " + remaining() + " remain");
        }
        int units = (int) (needed / 2);
        char[] chars = new char[units];
        for (int i = 0; i < units; i++) {
            chars[i] = (char) readU16();
        }
        return new String(chars);
    }

    /**
     * Reads a sequence header and returns the element count.
     *
     * <p>Every element costs at least one byte on the wire, so a count exceeding the remaining
     * bytes cannot be genuine; rejected alongside a negative count.
     */
    public int readSeqHeader() {
        int count = readI32();
        if (count < 0) {
            throw new CdrUnderflowException("Invalid sequence count: " + count);
        }
        if (count > remaining()) {
            throw new CdrUnderflowException(
                    "Sequence count " + count + " exceeds " + remaining() + " remaining bytes.");
        }
        return count;
    }

    /** Reads raw bytes with no alignment. */
    public byte[] readBytes(int length) {
        if (length < 0) {
            throw new CdrUnderflowException("negative byte count: " + length);
        }
        require(length);
        byte[] out = new byte[length];
        for (int i = 0; i < length; i++) {
            out[i] = data.get(pos + i);
        }
        pos += length;
        return out;
    }

    /** Reads an enum discriminant. */
    public int readEnum() {
        return readI32();
    }

    // ---- aggregates ------------------------------------------------------

    private static final int MEMBER_ID_SENTINEL = 0x3F02;
    private static final int PID_EXTENDED = 0x3F01;
    private static final int MU_FLAG = 0x4000;

    /** A DHEADER's declared size and the position immediately after it. */
    public static final class Dheader {
        public final int objectSize;
        public final int startPos;

        Dheader(int objectSize, int startPos) {
            this.objectSize = objectSize;
            this.startPos = startPos;
        }
    }

    /**
     * Reads a DHEADER. Under XCDR1, where there is no DHEADER on the wire, nothing is consumed and
     * {@code objectSize} is {@code 0} — matching {@code CdrReader.ReadDheader} in the C#
     * implementation. Mirrors {@link CdrWriter#dheaderBegin()}, so version-agnostic caller code
     * needs no branch here either.
     */
    public Dheader readDheader() {
        if (!xcdr2) {
            return new Dheader(0, pos);
        }
        int size = readI32();
        return new Dheader(size, pos);
    }

    /**
     * Skips to the end of a DHEADER-delimited aggregate. A no-op under XCDR1, mirroring {@link
     * CdrWriter#dheaderFinalize(int)}.
     *
     * <p>This is what makes APPENDABLE work: a writer that added members this reader does not know
     * about leaves bytes behind, and this steps over them instead of decoding them.
     */
    public void readDheaderEnd(Dheader d) {
        if (!xcdr2) {
            return;
        }
        long end = (long) d.startPos + d.objectSize;
        if (d.objectSize < 0 || end > limit) {
            throw new CdrUnderflowException(
                    "DHEADER claims "
                            + d.objectSize
                            + " bytes from "
                            + d.startPos
                            + " but the buffer ends at "
                            + limit);
        }
        pos = (int) end;
    }

    /** A decoded EMHEADER. */
    public static final class Emheader {
        public final int memberId;
        public final int dataLength;
        public final boolean mustUnderstand;

        Emheader(int memberId, int dataLength, boolean mustUnderstand) {
            this.memberId = memberId;
            this.dataLength = dataLength;
            this.mustUnderstand = mustUnderstand;
        }
    }

    /**
     * Reads an EMHEADER and its length.
     *
     * <p>Length codes 0..3 encode the length implicitly; 4 puts it in a following NEXTINT word.
     * Length codes 5, 6, 7 peek their NEXTINT without consuming, as those bytes belong to the
     * member's data. This writer only emits 4, but a peer may use any of them, so all are decoded.
     */
    public Emheader readEmheader() {
        int header = readI32();
        boolean mustUnderstand = (header & 0x80000000) != 0;
        int lc = (header >>> 28) & 0x07;
        int memberId = header & 0x0FFFFFFF;
        long dataLength;
        switch (lc) {
            case 0:
                dataLength = 1;
                break;
            case 1:
                dataLength = 2;
                break;
            case 2:
                dataLength = 4;
                break;
            case 3:
                dataLength = 8;
                break;
            case 4:
                // Length is a NEXTINT: consume and validate.
                dataLength = readI32();
                if (dataLength < 0 || (long) pos + dataLength > limit) {
                    throw new CdrUnderflowException("EMHEADER NEXTINT extends beyond buffer.");
                }
                break;
            case 5:
                // Length is the NEXTINT value; peek it without consuming.
                require(4);
                dataLength = Integer.toUnsignedLong(data.getInt(pos));
                if ((long) pos + dataLength > limit) {
                    throw new CdrUnderflowException("EMHEADER LC 5 length extends beyond buffer.");
                }
                break;
            case 6:
                // Length is 4 + 4 * NEXTINT; peek it without consuming.
                require(4);
                long count6 = Integer.toUnsignedLong(data.getInt(pos));
                dataLength = 4 + 4 * count6;
                if ((long) pos + dataLength > limit) {
                    throw new CdrUnderflowException("EMHEADER LC 6 length extends beyond buffer.");
                }
                break;
            case 7:
                // Length is 4 + 8 * NEXTINT; peek it without consuming.
                require(4);
                long count7 = Integer.toUnsignedLong(data.getInt(pos));
                dataLength = 4 + 8 * count7;
                if ((long) pos + dataLength > limit) {
                    throw new CdrUnderflowException("EMHEADER LC 7 length extends beyond buffer.");
                }
                break;
            default:
                throw new CdrUnderflowException("Unrecognized EMHEADER length code: " + lc);
        }
        if (dataLength > Integer.MAX_VALUE) {
            throw new CdrUnderflowException("EMHEADER length overflows int: " + dataLength);
        }
        return new Emheader(memberId, (int) dataLength, mustUnderstand);
    }

    /** True when the next word is the XCDR2 sentinel. Does not consume. */
    public boolean isSentinel() {
        int streamPos = pos - origin;
        int aligned = ((streamPos + 3) & ~3) + origin;
        if (aligned + 4 > limit) {
            return false;
        }
        int header = data.getInt(aligned);
        return (header & 0x0FFFFFFF) == MEMBER_ID_SENTINEL;
    }

    /** A decoded XCDR1 PL_CDR parameter header. */
    public static final class ParameterHeader {
        public final int memberId;
        public final int length;
        public final boolean mustUnderstand;
        public final boolean sentinel;

        ParameterHeader(int memberId, int length, boolean mustUnderstand, boolean sentinel) {
            this.memberId = memberId;
            this.length = length;
            this.mustUnderstand = mustUnderstand;
            this.sentinel = sentinel;
        }
    }

    /** Reads an XCDR1 PL_CDR parameter header, short or extended form. */
    public ParameterHeader readParameterHeader() {
        align(4);
        require(4);
        int pid = readU16();
        int len = readU16();
        boolean mustUnderstand = (pid & MU_FLAG) != 0;
        int id = pid & 0x3FFF;

        if (id == MEMBER_ID_SENTINEL) {
            return new ParameterHeader(id, 0, mustUnderstand, true);
        }
        if (id == PID_EXTENDED) {
            if (pos + 8 > limit) {
                throw new CdrUnderflowException("PL_CDR long member header extends beyond buffer.");
            }
            int fullId = readI32();
            int fullLen = readI32();
            if (fullLen < 0 || (long) pos + fullLen > limit) {
                throw new CdrUnderflowException(
                        "PL_CDR extended header length is negative or extends beyond buffer: "
                                + fullLen);
            }
            return new ParameterHeader(fullId, fullLen, mustUnderstand, false);
        }
        return new ParameterHeader(id, len, mustUnderstand, false);
    }

    public int memberV1Begin() {
        int token = origin;
        origin = pos;
        return token;
    }

    public void memberV1End(int token) {
        origin = token;
    }
}
