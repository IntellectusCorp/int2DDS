# Int2Dds

C# binding for int2DDS. It wraps the core's C ABI in a DDS-shaped .NET API through
P/Invoke, loading `int2dds_ffi` — the same native library the Python binding and the Java
FFM backend use.

## Installation

```bash
dotnet add package Int2Dds
```

One package covers every supported .NET version. It carries a managed assembly per target
framework, and NuGet picks the closest one for the project that references it:

| Your project targets | Assembly NuGet picks |
|---|---|
| .NET 10 or later | `net10.0` |
| .NET 8, 9 | `net8.0` |
| .NET 6, 7 | `net6.0` |
| .NET Core 3.x, .NET 5 | `netstandard2.1` |
| .NET Core 2.x | `netstandard2.0` |
| .NET Framework 4.8 or later | `net48` |
| .NET Framework 4.5 – 4.7.2 | `net45` |

The `net45` and `net48` assemblies have no `Int2Dds.Async` namespace.

The package also bundles the native library, so no environment variable is needed on the
platforms below.

| OS | Bundled runtime identifiers |
|---|---|
| Windows | `win-x64`, `win-x86`, `win-arm64` |
| Linux (glibc 2.28 or later) | `linux-x64`, `linux-arm64`, `linux-arm` |
| Linux (musl) | `linux-musl-x64`, `linux-musl-arm64` |
| macOS | `osx-x64` (10.12 or later), `osx-arm64` (11.0 or later) |

How the native library reaches the output directory depends on the runtime:

- **.NET Core and .NET 5+** pick `runtimes/<rid>/native/` for the running platform, or for
  the runtime identifier the application is published with.
- **.NET Framework** has no such selection, so the package's build targets copy
  `int2dds_ffi.dll` next to the executable — on Windows only. The architecture follows
  `PlatformTarget`:
  `x86` takes `win-x86`, `ARM64` takes `win-arm64`, anything else takes `win-x64`.

> **Bitness on .NET Framework:** the native library must match the process. An `AnyCPU`
> executable with `Prefer32Bit` enabled — the Visual Studio default for EXE projects —
> runs as a 32-bit process, so the build targets copy `win-x86` for it. A mismatch
> surfaces as `BadImageFormatException` on the first call into the binding.

### Using another native library

The other platforms the release archives cover (Linux armhf musl, Windows `-gnu`) are not
bundled, and a source build bundles nothing. In both cases put the library next to the
executable, or set `INT2DDS_FFI_PATH` to the **directory** that holds it. A file path, which
the Python binding also accepts, does not work here.

On Linux and macOS, also export that directory in `LD_LIBRARY_PATH` / `DYLD_LIBRARY_PATH`
before launching: the dynamic loader reads those once at process start.

> Run from an ASCII path — the FFI loader currently fails silently on paths containing
> non-ASCII characters (e.g. Korean).

## Requirements

Only for building from source:

- **.NET SDK 10.0** or later. The projects multi-target `net45` through `net10.0`, and an
  older SDK rejects the project even when building a single framework with `-f`. The
  .NET Framework reference assemblies come from NuGet, so no targeting pack is needed.
- A Rust toolchain to build the native library.

## Building

```bash
# From the repository root
cargo build --release -p int2dds-ffi
# -> target/release/int2dds_ffi.dll / libint2dds_ffi.{so,dylib}

dotnet build csharp/Int2Dds.sln -c Release
```

A source build does **not** copy the native library. Copy it next to each executable
before running:

```bash
# Windows; adjust the target framework (net8.0, net6.0, ...) as needed
cp target/release/int2dds_ffi.dll csharp/examples/HelloWorldPub/bin/Release/net8.0/
cp target/release/int2dds_ffi.dll csharp/examples/HelloWorldSub/bin/Release/net8.0/
```

## Running the examples

```bash
# From the repository root
dotnet run -c Release --project csharp/examples/HelloWorldSub -f net8.0   # subscriber, in one terminal
dotnet run -c Release --project csharp/examples/HelloWorldPub -f net8.0   # publisher, in another

# custom domain + reliable QoS
dotnet run -c Release --project csharp/examples/HelloWorldSub -f net8.0 -- --domain 10 --reliable
dotnet run -c Release --project csharp/examples/HelloWorldPub -f net8.0 -- --domain 10 --reliable
```

Both take `-d`/`--domain <id>` (default 0) and `--reliable` (default `BEST_EFFORT`); pass
the same reliability on both sides for the two to match. They use the same topic and type
name as the Rust, Python and Java hello_world examples, so any pair of them interoperates
on the wire.

## Quick start

### 1. Define your type

Types implement `IDdsType`. Write one by hand, or generate it — see
[Using IDL code generation](#using-idl-code-generation) below.

```csharp
using Int2Dds.Cdr;
using Int2Dds.Types;

// Type name, extensibility (0 = Final, 1 = Appendable, 2 = Mutable), keyed
[DdsType("HelloWorld", 1, false)]
public class HelloWorld : IDdsType
{
    public uint Index { get; set; }
    public string Message { get; set; } = "";

    public byte[] SerializeCdr() => SerializeCdr(false);

    public byte[] SerializeCdr(bool xcdr2)
    {
        var w = new CdrWriter(Extensibility.Appendable, xcdr2: xcdr2);
        var dheader = w.DheaderBegin();
        w.WriteU32(Index);
        w.WriteString(Message);
        w.DheaderFinalize(dheader);
        return w.ToBytes();
    }

    public static HelloWorld DeserializeCdr(byte[] data)
    {
        var r = new CdrReader(data);
        var obj = new HelloWorld();
        var (size, start) = r.ReadDheader();
        obj.Index = r.ReadU32();
        obj.Message = r.ReadString();
        r.ReadDheaderEnd(size, start);
        return obj;
    }

    public byte[] SerializeKey() => new byte[0];
}
```

A type needs a public parameterless constructor and a public static
`DeserializeCdr(byte[])`, which `DataReader<T>` looks up by name. The `[DdsType]`
attribute supplies the type name, extensibility and key flag; without it the class name
is used.

### 2. Publisher

```csharp
using System;
using Int2Dds.Conditions;
using Int2Dds.Core;

using var dp = new DomainParticipant(domainId: 0);
using var topic = dp.CreateTopic<HelloWorld>("hello_world_topic");
using var pub = dp.CreatePublisher();
using var writer = pub.CreateDataWriter(topic);

// Wait for a reader to connect
using var condition = writer.GetStatusCondition();
condition.EnabledStatuses = StatusMask.PublicationMatched;
using var waitset = new WaitSet();
waitset.Attach(condition);
while (writer.MatchedReaders == 0)
{
    waitset.Wait(TimeSpan.FromSeconds(1));
}

for (uint i = 0; i < 10; i++)
{
    writer.Write(new HelloWorld { Index = i, Message = "Hello from C#!" });
}
```

Entities are `IDisposable`; the `using` declarations above release them in reverse
creation order.

### 3. Subscriber

```csharp
using System;
using Int2Dds.Conditions;
using Int2Dds.Core;

using var dp = new DomainParticipant(domainId: 0);
using var topic = dp.CreateTopic<HelloWorld>("hello_world_topic");
using var sub = dp.CreateSubscriber();
using var reader = sub.CreateDataReader(topic);

using var condition = reader.GetStatusCondition();
condition.EnabledStatuses = StatusMask.DataAvailable;
using var waitset = new WaitSet();
waitset.Attach(condition);

while (waitset.Wait(TimeSpan.FromSeconds(5)))      // false when the timeout expires
{
    foreach (var sample in reader.Take())
    {
        if (sample.ValidData && sample.Data != null)   // no data on a dispose/unregister notification
        {
            Console.WriteLine($"{sample.Data.Index}: {sample.Data.Message}");
        }
    }
}
```

### 4. Listener instead of a WaitSet

```csharp
using System;
using Int2Dds.Core;
using Int2Dds.Listeners;

class Printer : DataReaderListenerBase
{
    public override void OnDataAvailable(object reader)
    {
        foreach (var sample in ((DataReader<HelloWorld>)reader).Take())
        {
            if (sample.ValidData && sample.Data != null)
            {
                Console.WriteLine(sample.Data.Message);
            }
        }
    }
}
```

```csharp
using var reader = sub.CreateDataReader(topic, null, new Printer());
```

Callbacks run on DDS threads and receive the entity the listener is installed on. With no
status mask a reader's listener receives every status; pass one as the fourth argument
(for example `(uint)StatusMask.DataAvailable`) to narrow it.

## Using IDL code generation

Generate C# from an `.idl` file:

```bash
int2dds-idl HelloWorld.idl --csharp HelloWorld.cs --csharp-namespace MyApp.Types
```

`int2dds-idl` is in the `bin/` directory of each release archive. From a source checkout:

```bash
# From the repository root
cargo run -p int2dds-idl -- idl/input/HelloWorld.idl \
    --csharp csharp/examples/HelloWorldPub/HelloWorld.cs \
    --csharp-namespace HelloWorldPub
```

> The bundled `examples/*/HelloWorld.cs` files are generated this way from
> `idl/input/HelloWorld.idl`; they carry a `DO NOT EDIT` header.

Generated types also declare `DdsTypeInfoFields`, a description of their members.
`CreateTopic` uses it to advertise the same TypeObject the Rust, Python and Java bindings
advertise for that IDL, which is what lets strict XTypes peers match structurally. A
hand-written type without it is matched by type name.

See the [int2dds-idl guide](https://github.com/IntellectusCorp/int2DDS/blob/main/idl/README.md)
for every option.

## QoS configuration

```csharp
using System;
using Int2Dds.Qos;

// Reliable writer with transient-local durability
var writerQos = new DataWriterQos
{
    Reliability = new Reliability(ReliabilityKind.Reliable, TimeSpan.FromSeconds(1)),
    Durability = new Durability(DurabilityKind.TransientLocal),
    History = new History(HistoryKind.KeepLast, 10),
};
using var writer = pub.CreateDataWriter(topic, writerQos);

// Best-effort reader
var readerQos = new DataReaderQos
{
    Reliability = new Reliability(ReliabilityKind.BestEffort),
};
using var reader = sub.CreateDataReader(topic, readerQos);
```

An entity created without a QoS object takes the default QoS profile when one is loaded.
`Env.SetQosProfile` names the profile file and `Env.SetDefaultQosProfile` selects
`"Library::Profile"` from it; both go before the first participant. The `...WithProfile`
variants (`CreateDataWriterWithProfile`, `CreateDataReaderWithProfile`, ...) pick a
profile per entity instead.

## XML-defined runtime types

Load a type from an XML file at runtime — the same `XmlTypeRegistry` workflow as the Rust
and C APIs — and publish/subscribe it with **no compile-time IDL**. The XML dialects of
other DDS vendors parse through the same registry.

```csharp
using System;
using Int2Dds.Core;
using Int2Dds.Xtypes;

using var reg = XmlTypeRegistry.FromFile("sensor_data.xml");
using var support = reg.GetTypeSupport("SensorData");

using var dp = new DomainParticipant(domainId: 0);
using var topic = dp.CreateTopicDynamic("SensorTopic", support);
using var pub = dp.CreatePublisher();
using var sub = dp.CreateSubscriber();
using var writer = pub.CreateDataWriterDynamic(topic, support);
using var reader = sub.CreateDataReaderDynamic(topic, support);

using (var data = support.CreateData())
{
    data.SetI32("sensor_id", 42);
    data.SetF64("temperature", 23.5);
    writer.Write(data);
}

using var sample = reader.Take();        // DynamicData, or null when nothing is available
if (sample != null)
{
    Console.WriteLine($"{sample.GetI32("sensor_id")} {sample.GetF64("temperature")}");
}
```

`DynamicData` exposes flat `Set*`/`Get*` accessors (by dotted/indexed path, e.g.
`"pos.x"`, `"items[2]"`). For nested structs, sequences, arrays, maps, unions, enums,
bitmask/bitset and wide strings, build a `DynamicValue` tree and attach it with
`SetValue`; read it back with `GetValue`:

```csharp
var seq = DynamicValue.Sequence();
seq.Push(DynamicValue.I32(100)).Push(DynamicValue.I32(200));
data.SetValue("samples", seq);
data.SetValue("mode", DynamicValue.Enum("ON", 1));

using (var samples = sample.GetValue("samples"))
using (var first = samples.Element(0))
{
    Console.WriteLine(first.AsI32());        // -> 100
}
using (var mode = sample.GetValue("mode"))
{
    Console.WriteLine(mode.AsEnum());        // -> (ON, 1)
}
```

See the `xtypes` examples in [int2DDS-examples](https://github.com/IntellectusCorp/int2DDS-examples)
for a runnable pub/sub pair.

## Environment configuration

`Int2Dds.Core.Env` wraps the underlying `INT2DDS_*` environment variables the Rust core
consults during participant creation. Set them **before** creating the first
`DomainParticipant`.

```csharp
using Int2Dds.Core;

// Equivalent to INT2DDS_MULTICAST_TTL=32 in the process environment.
// Used as a fallback only when QoS does not set multicast_ttl explicitly.
Env.SetMulticastTtl(32);
byte? ttl = Env.GetMulticastTtl();      // 32, or null when unset

using var dp = new DomainParticipant(domainId: 0);
```

See the [environment variable reference](https://github.com/IntellectusCorp/int2DDS/blob/main/docs/guide/env.md)
for the full list.

## Error handling

A failing native call throws a `DdsException` subclass from `Int2Dds.Exceptions`, one per
DDS return code (`DdsTimeoutException`, `DdsPreconditionNotMetException`,
`DdsImmutablePolicyException`, ...). `WaitSet.Wait` reports a timeout by returning `false`
instead.

## Layout

`src/Int2Dds` is the library; each folder is a namespace of the same name under `Int2Dds`.

| Folder | Contents |
|---|---|
| `Core` | `DomainParticipant`, `Publisher`, `Subscriber`, `Topic<T>`, `DataWriter<T>`, `DataReader<T>`, samples, loans, `InstanceHandle`, `Env` |
| `Qos` | QoS objects and policies for every entity |
| `Conditions` | `WaitSet`, `StatusCondition`, `ReadCondition`, `QueryCondition`, `GuardCondition`, `StatusMask` |
| `Listeners` | `IDataReaderListener` / `IDataWriterListener`, their no-op base classes, status types |
| `Cdr` | `CdrWriter` / `CdrReader`, the XCDR1 and XCDR2 codec generated types call |
| `Types` | `IDdsType` and the attributes generated types carry |
| `Xtypes` | `XmlTypeRegistry`, `DynamicData`, `DynamicValue`, dynamic topics, writers and readers |
| `Discovery` | Builtin topic data for discovered participants, publications and subscriptions |
| `Async` | `AsyncDataReader`, `AsyncWaitSet` (not built for `net45` / `net48`) |
| `Exceptions` | `DdsException` and its subclasses |
| `Interop` | Internal P/Invoke declarations for the C ABI |

`examples/` holds `HelloWorldPub` / `HelloWorldSub`, and `tests/` the xUnit suite.

The `[DllImport]` declarations in `Interop` are hand-written and nothing checks them
against `ffi/include/int2dds-ffi.h`: a missing or mistyped entry only surfaces when that
function is first called.

## Tests

```bash
# From the repository root
cargo build --release -p int2dds-ffi
dotnet build csharp/Int2Dds.sln -c Release
cp target/release/int2dds_ffi.dll csharp/tests/Int2Dds.Tests/bin/Release/net8.0/
dotnet test csharp/tests/Int2Dds.Tests/Int2Dds.Tests.csproj -c Release -f net8.0
```

The test project targets `net45`, `net48`, `net6.0`, `net8.0` and `net10.0`; the native
library has to be in the output directory of each framework under test. The tests create
real participants, so they bind UDP sockets and run discovery.

## Documentation

The DDS concepts, QoS semantics and entity model are documented with the Rust API at
[docs.rs/int2dds](https://docs.rs/int2dds). The C# API mirrors it under .NET naming:
`create_publisher` is `CreatePublisher`, `DataWriterQos` keeps its name.
