#ifndef INT2DDS_WIDE_IO_DECLARED
#define INT2DDS_WIDE_IO_DECLARED
#include <cmath>
#include <limits>
namespace int2dds {
namespace detail {

// The wire carries UTF-16 units, while wchar_t is 4 bytes on most non-Windows platforms.
inline bool write_wchar(Int2DdsCdrWriter& writer, wchar_t value) {
    const uint32_t c = static_cast<uint32_t>(value);
    return c <= 0xFFFFu && int2dds_cdr_write_u16(&writer, static_cast<uint16_t>(c));
}

inline bool read_wchar(Int2DdsCdrReader& reader, wchar_t& value) {
    uint16_t c = 0;
    if (!int2dds_cdr_read_u16(&reader, &c)) return false;
    value = static_cast<wchar_t>(c);
    return true;
}

inline bool write_wstring(Int2DdsCdrWriter& writer, const std::wstring& value, size_t limit) {
    size_t units = value.size();
    for (wchar_t w : value) {
        const uint32_t c = static_cast<uint32_t>(w);
        if (c > 0x10FFFFu) return false;
        if (c > 0xFFFFu) ++units;
    }
    if (units > limit || !int2dds_cdr_write_u32(&writer, static_cast<uint32_t>(units * 2))) return false;
    for (wchar_t w : value) {
        uint32_t c = static_cast<uint32_t>(w);
        if (c > 0xFFFFu) {
            c -= 0x10000u;
            if (!int2dds_cdr_write_u16(&writer, static_cast<uint16_t>(0xD800u + (c >> 10)))) return false;
            c = 0xDC00u + (c & 0x3FFu);
        }
        if (!int2dds_cdr_write_u16(&writer, static_cast<uint16_t>(c))) return false;
    }
    return true;
}

inline bool read_wstring(Int2DdsCdrReader& reader, std::wstring& value, size_t limit) {
    uint32_t bytes = 0;
    if (!int2dds_cdr_read_u32(&reader, &bytes)) return false;
    if (bytes % 2 != 0 || bytes > int2dds_cdr_reader_remaining(&reader) || bytes / 2 > limit) return false;
    value.clear();
    value.reserve(bytes / 2);
    for (uint32_t i = 0; i < bytes / 2; ++i) {
        uint16_t c = 0;
        if (!int2dds_cdr_read_u16(&reader, &c)) return false;
        const uint32_t high = value.empty() ? 0u : static_cast<uint32_t>(value.back());
        if (sizeof(wchar_t) > 2 && c >= 0xDC00u && c <= 0xDFFFu && high >= 0xD800u && high <= 0xDBFFu) {
            value.back() = static_cast<wchar_t>(0x10000u + ((high - 0xD800u) << 10) + (c - 0xDC00u));
        } else {
            value.push_back(static_cast<wchar_t>(c));
        }
    }
    return true;
}

// long double is 80-bit on x86 and 64-bit on MSVC, so it is converted to and from binary128.
inline bool write_long_double(Int2DdsCdrWriter& writer, long double value) {
    uint64_t high = 0;
    uint64_t low = 0;
    uint64_t exponent = 0;
    if (std::isnan(value)) {
        exponent = 0x7FFF;
        high = 0x800000000000ull;
    } else if (std::isinf(value)) {
        exponent = 0x7FFF;
    } else if (value != 0) {
        int e = 0;
        long double fraction = std::frexp(std::fabs(value), &e);
        if (e > -16382) {
            exponent = static_cast<uint64_t>(e + 16382);
            fraction = fraction * 2 - 1;
        } else {
            fraction = std::ldexp(fraction, e + 16382);
        }
        fraction = std::ldexp(fraction, 48);
        high = static_cast<uint64_t>(fraction);
        low = static_cast<uint64_t>(std::ldexp(fraction - static_cast<long double>(high), 64));
    }
    high |= (exponent << 48) | (std::signbit(value) ? 0x8000000000000000ull : 0ull);
    Int2DdsFloat128 raw;
    for (int i = 0; i < 8; ++i) {
        raw.bytes[i] = static_cast<uint8_t>(low >> (8 * i));
        raw.bytes[8 + i] = static_cast<uint8_t>(high >> (8 * i));
    }
    return int2dds_cdr_write_f128(&writer, raw);
}

inline bool read_long_double(Int2DdsCdrReader& reader, long double& value) {
    Int2DdsFloat128 raw;
    if (!int2dds_cdr_read_f128(&reader, &raw)) return false;
    uint64_t high = 0;
    uint64_t low = 0;
    for (int i = 7; i >= 0; --i) {
        low = (low << 8) | raw.bytes[i];
        high = (high << 8) | raw.bytes[8 + i];
    }
    const bool negative = (high >> 63) != 0;
    const int exponent = static_cast<int>((high >> 48) & 0x7FFF);
    const uint64_t top = high & 0xFFFFFFFFFFFFull;
    if (exponent == 0x7FFF) {
        value = (top | low) != 0 ? std::numeric_limits<long double>::quiet_NaN()
                                 : std::numeric_limits<long double>::infinity();
    } else {
        const long double fraction = std::ldexp(static_cast<long double>(top), -48) +
                                     std::ldexp(static_cast<long double>(low), -112);
        value = exponent == 0 ? std::ldexp(fraction, -16382) : std::ldexp(1 + fraction, exponent - 16383);
    }
    if (negative) value = -value;
    return true;
}

}  // namespace detail
}  // namespace int2dds
#endif

