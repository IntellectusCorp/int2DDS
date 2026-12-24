# int2dds-derive

Procedural macros for [int2DDS](https://crates.io/crates/int2dds), a Rust implementation of the
OMG Data Distribution Service (DDS) with RTPS protocol support.

This crate provides `#[derive(DdsType)]`, which generates the type support a Rust type needs to be
used as a DDS topic type: XCDR serialization, key handling, and the XTypes TypeObject.

## Installation

```toml
[dependencies]
int2dds = "1.0.1"
```

## Usage

```rust,ignore
use int2dds::DdsType;

#[derive(DdsType)]
#[dds_type(final)] // extensibility: final, appendable (default) or mutable
struct SensorReading {
    #[dds(key)] // key member
    sensor_id: u32,
    value: f64,
    #[dds(optional)] // optional member
    unit: Option<String>,
}
```

The derive also implements `Debug`, `Clone`, `PartialEq`, `Default` and `speedy::Writable`/`speedy::Readable` for the type.
Use `#[dds_type(no_default)]`, `#[dds_type(no_partialeq)]` or `#[dds_type(no_additional_derives)]`
to opt out.

### Bounded members

`#[dds(bound = N)]` limits a member, and the TypeObject declares the bound:

| Member type | Limit |
| --- | --- |
| `String` | N bytes (UTF-8) |
| `WString` | N UTF-16 code units |
| `Vec<T>` | N elements |
| `HashMap<K, V>`, `BTreeMap<K, V>` | N entries |

The bound applies through `Option<T>` and `Box<T>` to the type inside. `bound = 0` means unbounded.
`bound` on any other member type, or on a `non_serialized` or `parent` field, is a compile error.

Writing a sample with a member over its bound fails. A received member over its bound is handled by
`try_construct`:

- `"discard"` (default): the sample is rejected.
- `"use_default"`: the member takes its default value.
- `"trim"`: the member is cut to the bound. A map is discarded instead, because which entries
  remained would depend on iteration order.

```rust,ignore
#[derive(DdsType)]
struct Device {
    #[dds(bound = 32)]
    name: String,
    #[dds(bound = 8, try_construct = "trim")]
    readings: Vec<f64>,
}
```

For more examples and usage with int2DDS, see the [int2DDS repository](https://github.com/IntellectusCorp/int2DDS).

## License

Licensed under the [Apache License 2.0](https://github.com/IntellectusCorp/int2DDS/blob/main/LICENSE).
