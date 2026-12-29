#ifndef INT2DDS_OMG_TYPES_DECLARED
#define INT2DDS_OMG_TYPES_DECLARED
#include <limits>
#include <type_traits>
#if __cplusplus >= 201703L
#include <optional>
#include <string_view>
#endif
namespace omg {
namespace types {

template <typename T> using sequence = std::vector<T>;
template <typename T, std::size_t N> using bounded_sequence = std::vector<T>;
using string = std::string;
template <std::size_t N> using bounded_string = std::string;
using wstring = std::wstring;
template <std::size_t N> using bounded_wstring = std::wstring;
template <typename T, std::size_t N> using array = std::array<T, N>;
template <typename K, typename T> using map = std::map<K, T>;
template <typename K, typename T, std::size_t N> using bounded_map = std::map<K, T>;
template <typename T> using ref_type = std::shared_ptr<T>;
template <typename T> using weak_ref_type = std::weak_ptr<T>;

#if __cplusplus >= 201703L
using string_view = std::string_view;
using wstring_view = std::wstring_view;
#else
template <typename C>
class basic_string_view {
public:
    typedef C value_type;
    typedef const C* const_iterator;
    typedef std::size_t size_type;
    static constexpr size_type npos = static_cast<size_type>(-1);
    constexpr basic_string_view() noexcept : m_data(nullptr), m_size(0) {}
    constexpr basic_string_view(const C* s, size_type n) : m_data(s), m_size(n) {}
    basic_string_view(const C* s) : m_data(s), m_size(std::char_traits<C>::length(s)) {}
    basic_string_view(const std::basic_string<C>& s) noexcept : m_data(s.data()), m_size(s.size()) {}
    constexpr const C* data() const noexcept { return m_data; }
    constexpr size_type size() const noexcept { return m_size; }
    constexpr size_type length() const noexcept { return m_size; }
    constexpr bool empty() const noexcept { return m_size == 0; }
    constexpr const C& operator[](size_type i) const { return m_data[i]; }
    constexpr const C& front() const { return m_data[0]; }
    constexpr const C& back() const { return m_data[m_size - 1]; }
    constexpr const_iterator begin() const noexcept { return m_data; }
    constexpr const_iterator end() const noexcept { return m_data + m_size; }
    basic_string_view substr(size_type pos, size_type n = npos) const {
        assert(pos <= m_size);
        return basic_string_view(m_data + pos, n < m_size - pos ? n : m_size - pos);
    }
    int compare(basic_string_view o) const {
        const int c = std::char_traits<C>::compare(m_data, o.m_data, m_size < o.m_size ? m_size : o.m_size);
        return c != 0 ? c : (m_size == o.m_size ? 0 : (m_size < o.m_size ? -1 : 1));
    }
    size_type find(basic_string_view o, size_type pos = 0) const {
        for (; pos <= m_size && o.m_size <= m_size - pos; ++pos) {
            if (std::char_traits<C>::compare(m_data + pos, o.m_data, o.m_size) == 0) return pos;
        }
        return npos;
    }
    explicit operator std::basic_string<C>() const { return std::basic_string<C>(m_data, m_size); }
    friend bool operator==(basic_string_view a, basic_string_view b) { return a.compare(b) == 0; }
    friend bool operator!=(basic_string_view a, basic_string_view b) { return a.compare(b) != 0; }
    friend bool operator<(basic_string_view a, basic_string_view b) { return a.compare(b) < 0; }
    friend bool operator>(basic_string_view a, basic_string_view b) { return a.compare(b) > 0; }
    friend bool operator<=(basic_string_view a, basic_string_view b) { return a.compare(b) <= 0; }
    friend bool operator>=(basic_string_view a, basic_string_view b) { return a.compare(b) >= 0; }

private:
    const C* m_data;
    size_type m_size;
};
template <typename C> constexpr typename basic_string_view<C>::size_type basic_string_view<C>::npos;
using string_view = basic_string_view<char>;
using wstring_view = basic_string_view<wchar_t>;
#endif

struct nullopt_t {
    explicit constexpr nullopt_t(int) {}
};
constexpr nullopt_t nullopt{0};

// One type for every language standard keeps headers built with different -std settings compatible.
template <typename T>
class optional {
public:
    typedef T value_type;
    optional() noexcept : m_has(false) {}
    optional(nullopt_t) noexcept : m_has(false) {}
    optional(const T& v) : m_has(false) { emplace(v); }
    optional(T&& v) : m_has(false) { emplace(std::move(v)); }
    optional(const optional& o) : m_has(false) {
        if (o.m_has) emplace(*o);
    }
    optional(optional&& o) noexcept(std::is_nothrow_move_constructible<T>::value) : m_has(false) {
        if (o.m_has) emplace(std::move(*o));
    }
#if __cplusplus >= 201703L
    optional(const std::optional<T>& o) : m_has(false) {
        if (o) emplace(*o);
    }
    operator std::optional<T>() const { return m_has ? std::optional<T>(**this) : std::optional<T>(); }
#endif
    ~optional() { reset(); }
    optional& operator=(nullopt_t) noexcept {
        reset();
        return *this;
    }
    optional& operator=(const optional& o) {
        if (this != &o) {
            if (o.m_has) assign(*o); else reset();
        }
        return *this;
    }
    optional& operator=(optional&& o) noexcept(std::is_nothrow_move_constructible<T>::value &&
                                              std::is_nothrow_move_assignable<T>::value) {
        if (this != &o) {
            if (o.m_has) assign(std::move(*o)); else reset();
        }
        return *this;
    }
    optional& operator=(const T& v) {
        assign(v);
        return *this;
    }
    optional& operator=(T&& v) {
        assign(std::move(v));
        return *this;
    }
    template <typename... A>
    T& emplace(A&&... a) {
        reset();
        new (static_cast<void*>(m_storage)) T(std::forward<A>(a)...);
        m_has = true;
        return *ptr();
    }
    void reset() noexcept {
        if (m_has) {
            ptr()->~T();
            m_has = false;
        }
    }
    bool has_value() const noexcept { return m_has; }
    explicit operator bool() const noexcept { return m_has; }
    T& value() {
        assert(m_has);
        return *ptr();
    }
    const T& value() const {
        assert(m_has);
        return *ptr();
    }
    template <typename U>
    T value_or(U&& fallback) const {
        return m_has ? *ptr() : static_cast<T>(std::forward<U>(fallback));
    }
    T& operator*() { return value(); }
    const T& operator*() const { return value(); }
    T* operator->() { return &value(); }
    const T* operator->() const { return &value(); }

private:
    template <typename U>
    void assign(U&& v) {
        if (m_has) *ptr() = std::forward<U>(v); else emplace(std::forward<U>(v));
    }
    T* ptr() { return reinterpret_cast<T*>(m_storage); }
    const T* ptr() const { return reinterpret_cast<const T*>(m_storage); }
    alignas(T) unsigned char m_storage[sizeof(T)];
    bool m_has;
};
template <typename T>
bool operator==(const optional<T>& a, const optional<T>& b) {
    return a.has_value() == b.has_value() && (!a.has_value() || *a == *b);
}
template <typename T>
bool operator!=(const optional<T>& a, const optional<T>& b) {
    return !(a == b);
}

template <typename T> struct value_type { typedef T type; };
template <typename T> struct in_type {
    typedef typename std::conditional<std::is_scalar<T>::value, T, const T&>::type type;
};
template <typename T> struct out_type { typedef T& type; };
template <typename T> struct inout_type { typedef T& type; };

template <typename T> struct is_bounded;
template <typename T> struct bound;
template <typename T, typename A> struct is_bounded<std::vector<T, A>> : std::false_type {};
template <typename C, typename R, typename A> struct is_bounded<std::basic_string<C, R, A>> : std::false_type {};
template <typename K, typename T, typename L, typename A> struct is_bounded<std::map<K, T, L, A>> : std::false_type {};
typedef std::integral_constant<std::size_t, std::numeric_limits<std::size_t>::max()> unbounded;
template <typename T, typename A> struct bound<std::vector<T, A>> : unbounded {};
template <typename C, typename R, typename A> struct bound<std::basic_string<C, R, A>> : unbounded {};
template <typename K, typename T, typename L, typename A> struct bound<std::map<K, T, L, A>> : unbounded {};

template <typename T> struct key;
template <typename T> struct elements;
template <typename K, typename T, typename L, typename A> struct key<std::map<K, T, L, A>> { typedef K type; };
template <typename K, typename T, typename L, typename A> struct elements<std::map<K, T, L, A>> { typedef T type; };

template <typename T> struct dimensions;
namespace detail {
template <typename T> struct rank : std::integral_constant<std::size_t, 0> {};
template <typename T, std::size_t N>
struct rank<std::array<T, N>> : std::integral_constant<std::size_t, 1 + rank<T>::value> {};
}  // namespace detail
template <typename T, std::size_t N>
struct dimensions<std::array<T, N>> : detail::rank<std::array<T, N>> {};

template <typename T> struct bit_bound;
template <typename T> struct underlying_type;

template <typename T> using value_type_t = typename value_type<T>::type;
template <typename T> using in_type_t = typename in_type<T>::type;
template <typename T> using out_type_t = typename out_type<T>::type;
template <typename T> using inout_type_t = typename inout_type<T>::type;
template <typename T> using key_t = typename key<T>::type;
template <typename T> using elements_t = typename elements<T>::type;
template <typename T> using underlying_type_t = typename underlying_type<T>::type;
#if __cplusplus >= 201402L
template <typename T> constexpr bool is_bounded_v = is_bounded<T>::value;
template <typename T> constexpr std::size_t bound_v = bound<T>::value;
template <typename T> constexpr std::size_t dimensions_v = dimensions<T>::value;
template <typename T> constexpr uint32_t bit_bound_v = bit_bound<T>::value;
#endif

}  // namespace types
}  // namespace omg
#endif

