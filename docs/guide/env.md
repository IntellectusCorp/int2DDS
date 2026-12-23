# Environment Variables

This document describes the environment variables available in int2DDS.

## Environment Variables Summary

| Environment Variable                 | Description                                | Default                 |
| ------------------------------------ | ------------------------------------------ | ----------------------- |
| `INT2DDS_TRANSPORT`                  | Transport protocol (udp, tcp, hybrid, shm) | udp                     |
| `INT2DDS_LOG_TYPE`                   | Log output type (console, file, all, none) | none                    |
| `INT2DDS_CONSOLE_LOG_LEVEL`          | Console log level                          | info                    |
| `INT2DDS_FILE_LOG_LEVEL`             | File log level                             | info                    |
| `INT2DDS_NETWORK_INTERFACE`          | Network interface name                     | auto                    |
| `INT2DDS_NETWORK_IP`                 | Network IP address                         | auto                    |
| `INT2DDS_USE_LOOPBACK_INTERFACE`     | Enable loopback interface                  | false                   |
| `INT2DDS_FORCE_LOOPBACK_MULTICAST`   | Force multicast egress via 127.0.0.1       | false                   |
| `INT2DDS_DISABLE_SAME_HOST_LOOPBACK` | Send to every locator a same-host peer announced | false             |
| `INT2DDS_UDP_SOCKET_BUFFER`          | UDP receive and send buffer size (bytes)   | OS default, see below   |
| `INT2DDS_UDP_RECV_BUFFER`            | UDP receive buffer size (bytes)            | `INT2DDS_UDP_SOCKET_BUFFER` |
| `INT2DDS_UDP_SEND_BUFFER`            | UDP send buffer size (bytes)               | `INT2DDS_UDP_SOCKET_BUFFER` |
| `INT2DDS_SHM_BUFFER_SIZE`            | Shared-memory ring buffer size (bytes)     | 1048576 (1MB)           |
| `INT2DDS_DATA_FRAG_SIZE`             | DATA_FRAG fragment size (bytes)            | 65000                   |
| `INT2DDS_MAX_MESSAGE_SIZE`           | Max RTPS message size (bytes)              | 65000                   |
| `INT2DDS_MULTICAST_TTL`              | IPv4 multicast TTL fallback (0-255)        | 1                       |
| `INT2DDS_DISABLE_PREEMPTIVE`         | Disable preemptive ACKNACK/HEARTBEAT       | false                   |
| `INT2DDS_NACK_FRAG_RESPONSE_DELAY_MS` | Reader delay before first NACK_FRAG (ms)  | 5                       |
| `INT2DDS_NACK_FRAG_RETRY_MS`         | Reader NACK_FRAG retry interval (ms)       | 200                     |
| `INT2DDS_NACK_FRAG_MAX_RETRIES`      | Reader NACK_FRAG retries before yielding   | 10                      |
| `INT2DDS_SEND_CREDIT_BACKSTOP_MS`    | Writer send-credit backstop (ms)           | 250                     |
| `INT2DDS_ENABLE_SEND_WINDOW`         | Bound fragment sends by peer receive buffer | false                  |
| `INT2DDS_XTYPES_RTI_KEY_COMPAT`      | Skip XTypes key member rules (RTI Connext) | false                   |
| `INT2DDS_NACK_RESPONSE_DELAY_MS`     | Writer delay before repair reply (ms)      | 0                       |
| `INT2DDS_DISABLE_PIGGYBACK_HEARTBEAT_DEFAULT` | Writer piggyback HEARTBEAT off    | false                   |
| `INT2DDS_SEDP_HEARTBEAT_MS`          | SEDP heartbeat period (ms)                 | heartbeat_period (2000) |
| `INT2DDS_EXTENDED_DISCOVERY`         | Enable extended discovery                  | false                   |
| `INT2DDS_INITIAL_PEERS`              | Initial peer list                          | none                    |
| `INT2DDS_INITIAL_PEERS_MULTICAST`    | Use SPDP multicast alongside initial peers | true                    |
| `INT2DDS_THREAD_MONITORING`          | Enable thread monitoring                   | false                   |
| `INT2DDS_THREAD_MONITORING_LOG_PATH` | Thread monitoring log path                 | ./thread_monitoring.log |
| `INT2DDS_FUNCTION_TIMING`            | Enable function timing                     | false                   |
| `INT2DDS_FUNCTION_TIMING_LOG_PATH`   | Function timing log path                   | ./function_timing.log   |
| `INT2DDS_EXTERNAL_ADDRESS`           | Public IPv4 advertised in SPDP (NAT/WAN)   | none                    |

---

## Transport Settings

### INT2DDS_TRANSPORT

Sets the transport protocol type.

| Value    | Description                                      |
| -------- | ------------------------------------------------ |
| `udp`    | UDP transport (default)                          |
| `tcp`    | TCP transport                                    |
| `hybrid` | UDP + TCP simultaneous use                       |
| `shm`    | Shared memory for high-performance intra-host    |

#### Configuration

```powershell
# Windows PowerShell - Environment variable
$env:INT2DDS_TRANSPORT = "tcp"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS - Environment variable
export INT2DDS_TRANSPORT=tcp

cargo run --example hello_world_pub
```

---

## Logging Settings

### INT2DDS_LOG_TYPE

Sets the log output type.

| Value     | Description               |
| --------- | ------------------------- |
| `none`    | Disable logging (default) |
| `console` | Console output only       |
| `file`    | File output only          |
| `all`     | Console + file output     |

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_LOG_TYPE = "console"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_LOG_TYPE=console

cargo run --example hello_world_pub
```

### INT2DDS_CONSOLE_LOG_LEVEL

Sets the console log level.

| Value   | Description              |
| ------- | ------------------------ |
| `error` | Error only               |
| `warn`  | Warning and above        |
| `info`  | Info and above (default) |
| `debug` | Debug and above          |
| `trace` | All logs                 |

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_CONSOLE_LOG_LEVEL = "debug"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_CONSOLE_LOG_LEVEL=debug

cargo run --example hello_world_pub
```

### INT2DDS_FILE_LOG_LEVEL

Sets the file log level. Values are the same as `INT2DDS_CONSOLE_LOG_LEVEL`.

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_FILE_LOG_LEVEL = "trace"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_FILE_LOG_LEVEL=trace

cargo run --example hello_world_pub
```

---

## Network Settings

### INT2DDS_NETWORK_INTERFACE

Specifies the network interface name to use (e.g., eth0, wlan0, en0).
The first non-loopback IPv4 address of that interface is used for every socket.
If not specified, all available interfaces will be used.

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_NETWORK_INTERFACE = "Ethernet"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_NETWORK_INTERFACE=eth0

cargo run --example hello_world_pub
```

### INT2DDS_NETWORK_IP

Directly specifies the IPv4 address to use for every socket.
If not specified, all available addresses will be used.

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_NETWORK_IP = "192.168.1.100"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_NETWORK_IP=192.168.1.100

cargo run --example hello_world_pub
```

### Network selection rules

1. `INT2DDS_NETWORK_IP` is checked first. A non-loopback IPv4 address pins every
   socket (send, receive and the addresses announced to other participants) to it.
2. Otherwise `INT2DDS_NETWORK_INTERFACE` is checked. An interface with a
   non-loopback IPv4 address pins every socket to that address.
3. Otherwise all available interfaces are used.

A value that cannot be used (malformed, empty, IPv6, loopback, or an interface
without an IPv4 address) logs a warning and is ignored, as if it were not set.
Release builds keep only error logs, so there the value is ignored without any log.
While an address is pinned, `INT2DDS_USE_LOOPBACK_INTERFACE` does not add 127.0.0.1.

### INT2DDS_USE_LOOPBACK_INTERFACE

Enables the loopback interface for endpoint communication. <br>
When enabled, the loopback address (127.0.0.1) is added to the available IP address list.

This is useful when the NIC may go down during communication—previously matched entities can continue exchanging data via loopback.
However, new participants will not be discovered since loopback multicast discovery is still not supported in int2DDS.

#### Interaction with Other Settings

- While `INT2DDS_NETWORK_IP` or `INT2DDS_NETWORK_INTERFACE` pins an address, this setting is ignored and 127.0.0.1 is not added.
- If no network interfaces are available (e.g., WiFi and Ethernet disconnected), loopback is automatically used without setting this variable.

#### Configuration

```powershell
# Windows PowerShell - Environment variable
$env:INT2DDS_USE_LOOPBACK_INTERFACE = "true"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS - Environment variable
export INT2DDS_USE_LOOPBACK_INTERFACE=true

cargo run --example hello_world_pub
```

### INT2DDS_FORCE_LOOPBACK_MULTICAST

Forces multicast egress to go out through the loopback interface (127.0.0.1) instead of the interface
resolved from the OS routing table. Intended for local-only testing, where every participant runs on the
same host and multicast traffic must not leave the machine.

#### Interaction with Other Settings

- While `INT2DDS_NETWORK_IP` or `INT2DDS_NETWORK_INTERFACE` pins an address, this setting is ignored and multicast goes out through the pinned address.
- Use together with `INT2DDS_USE_LOOPBACK_INTERFACE=true`. The multicast group is joined on each working IP, so 127.0.0.1 must be in the working IP list for the loopback-sent multicast to be received.

#### Configuration

```powershell
# Windows PowerShell - Environment variable
$env:INT2DDS_USE_LOOPBACK_INTERFACE = "true"
$env:INT2DDS_FORCE_LOOPBACK_MULTICAST = "true"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS - Environment variable
export INT2DDS_USE_LOOPBACK_INTERFACE=true
export INT2DDS_FORCE_LOOPBACK_MULTICAST=true

cargo run --example hello_world_pub
```

### INT2DDS_DISABLE_SAME_HOST_LOOPBACK

Turns off the same-host narrowing of a peer's unicast locators.

By default, a remote participant running on the same host is reached at a single destination instead of one locator per interface.
Its unicast locators that point at an address of this host are rewritten to that destination and the resulting duplicates are removed.
Locators pointing at other hosts and multicast locators are left as announced.

When set to `true`, packets are sent to every locator the peer announced, as with a peer on another host.

#### Configuration

```powershell
# Windows PowerShell - Environment variable
$env:INT2DDS_DISABLE_SAME_HOST_LOOPBACK = "true"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS - Environment variable
export INT2DDS_DISABLE_SAME_HOST_LOOPBACK=true

cargo run --example hello_world_pub
```

### INT2DDS_UDP_SOCKET_BUFFER

Sets both the UDP receive (`SO_RCVBUF`) and send (`SO_SNDBUF`) buffer sizes in bytes.

When unset, the OS default is kept unless it is below a floor, in which case the floor is requested:

| Direction | Default                                                           |
|-----------|-------------------------------------------------------------------|
| Receive   | OS default (`net.core.rmem_default`); 1 MiB requested if smaller  |
| Send      | OS default (`net.core.wmem_default`); 64 KiB requested if smaller |

The floor is a request like any other, so `net.core.rmem_max` / `net.core.wmem_max` still cap it.

A configured size is always requested. Linux caps a requested size at `net.core.rmem_max` /
`net.core.wmem_max` and then doubles it, so the size it reports is twice the capped request.
A socket left at the OS default reports the default as is.

The OS caps the size silently. On Linux the default `net.core.rmem_max` / `net.core.wmem_max`
is 212992 bytes (208 KiB), so a larger request has no effect until the limit is raised. A 1 MB
sample is sent as about 17 datagrams of 64 KB; they overflow a 208 KiB receive buffer and are
dropped, which shows up as `RcvbufErrors` in `nstat` or `netstat -su`. For large samples raise
the limits, and persist them in `/etc/sysctl.d/`:

```bash
sudo sysctl -w net.core.rmem_max=16777216 net.core.wmem_max=16777216
```

On macOS the limit is `kern.ipc.maxsockbuf`. When a size set through these variables is capped,
int2DDS logs one error per direction (receive, send) for the process; logging must be enabled
with `INT2DDS_LOG_TYPE` to see it. The default floor is not reported, since a stock kernel caps
it on every socket.

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_UDP_SOCKET_BUFFER = "1048576"  # 1MB

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_UDP_SOCKET_BUFFER=1048576

cargo run --example hello_world_pub
```

### INT2DDS_UDP_RECV_BUFFER, INT2DDS_UDP_SEND_BUFFER

Set one direction only: `INT2DDS_UDP_RECV_BUFFER` the receive (`SO_RCVBUF`) size,
`INT2DDS_UDP_SEND_BUFFER` the send (`SO_SNDBUF`) size, in bytes.

Either one overrides `INT2DDS_UDP_SOCKET_BUFFER` for its own direction. A direction left unset
falls back to `INT2DDS_UDP_SOCKET_BUFFER`, and without that to the floor policy described above.
A size set here is always requested, subject to the same OS cap.

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_UDP_RECV_BUFFER = "8388608"  # 8MB receive
$env:INT2DDS_UDP_SEND_BUFFER = "262144"   # 256KB send

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_UDP_RECV_BUFFER=8388608
export INT2DDS_UDP_SEND_BUFFER=262144

cargo run --example hello_world_pub
```

### INT2DDS_SHM_BUFFER_SIZE

Sets the shared-memory transport's ring buffer size in bytes. Only applies when
the SHM transport is in use. Default: 1048576 (1MB).

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_SHM_BUFFER_SIZE = "2097152"  # 2MB

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_SHM_BUFFER_SIZE=2097152

cargo run --example hello_world_pub
```


### INT2DDS_DATA_FRAG_SIZE

Sets the RTPS DATA_FRAG fragment size, in bytes, used by DataWriters whose QoS
does not specify one. A `data_frag.max_size` of `1` or greater, set in code or in
a QoS profile, always wins over this fallback.

- Valid range: `1` - `65000`
- Values outside the range, or values that do not parse as an integer, are
  logged at warn level and ignored — the built-in default `65000` is used.
  The value is **not** clamped.

#### Resolution order

1. DataWriter QoS `data_frag.max_size` (code) / QoS profile entry, when `>= 1`
2. `INT2DDS_DATA_FRAG_SIZE` env var
3. Default `65000`

A `max_size` of `0` — the default — means "unspecified". Negative values are
treated the same way, so they do not override the env var. `int2dds_datawriter_qos_get_data_frag()`
and the Python/C# `data_frag` accessors return the value as set, not the resolved
size, so they report `0` for a QoS that never set it.

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_DATA_FRAG_SIZE = "8000"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_DATA_FRAG_SIZE=8000

cargo run --example hello_world_pub
```

The Rust core consumes the env var inside `DataFragQosPolicy::effective_max_size`
when the RTPS writer is created, so the value must be set **before** the
DataWriter is created.

### INT2DDS_MAX_MESSAGE_SIZE

Sets the maximum RTPS message size, in bytes: the threshold above which a
DataWriter fragments a sample. A sample whose serialized payload exceeds this
size is split into DATA_FRAG fragments of `INT2DDS_DATA_FRAG_SIZE` bytes each. A
sample at or below it is sent as a single DATA submessage.

`INT2DDS_DATA_FRAG_SIZE` sizes each fragment. This variable decides when
fragmentation starts and how much payload one message carries, so keep it at or
above `INT2DDS_DATA_FRAG_SIZE`.

- Valid range: `1` - `65000`
- Values that do not parse as an integer are logged at warn level and ignored;
  values outside the range are ignored without a warning. Either way the
  built-in default `65000` is used.

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_MAX_MESSAGE_SIZE = "14720"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_MAX_MESSAGE_SIZE=14720

cargo run --example hello_world_pub
```

The send path resolves this value once and keeps it. A new value set through
`env::set_max_message_size` takes effect for samples written afterward; a value
written straight into the process environment after the first sample is sent
is not picked up.

### INT2DDS_MULTICAST_TTL

Sets the IPv4 multicast TTL (Time-To-Live) used when no explicit
`int2dds.transport.UDPv4.multicast_ttl` `PropertyQosPolicy` entry is present.
Explicit code or JSON-profile QoS settings always win over this fallback.

| Value   | Description                                          |
| ------- | ---------------------------------------------------- |
| `0`     | Restricted to the local host (no network forwarding) |
| `1`     | Same subnet only (default, RFC 1112 link-local)      |
| `2-255` | Cross-router multicast hop limit                     |

#### Resolution order

1. `property.set_multicast_ttl(N)` (code) / JSON profile entry
2. `INT2DDS_MULTICAST_TTL` env var
3. Default `1`

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_MULTICAST_TTL = "32"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_MULTICAST_TTL=32

cargo run --example hello_world_pub
```

#### Language bindings

```python
from int2dds import env
env.set_multicast_ttl(32)
```

```csharp
Int2Dds.Core.Env.SetMulticastTtl(32);
```

The Rust core consumes the env var inside `TransportConfig::from_property` at
participant creation, so the value must be set **before** the first
`DomainParticipant` is created.

### INT2DDS_DISABLE_PREEMPTIVE

Disables the two one-shot messages sent when a new endpoint match is made: the
reader's preemptive ACKNACK and the writer's preemptive HEARTBEAT. Accepts
`true`/`false`/`1`/`0`, case-insensitive; anything else is logged at warn level
and treated as `false`.

Both remain enabled by default. Disabling them removes discovery-time traffic at
the cost of first-sample latency: a reader then learns the writer's sequence
range from the first periodic HEARTBEAT instead of from an immediate one.
Reliability is unaffected — periodic HEARTBEAT and the normal
HEARTBEAT/ACKNACK repair loop still run, and a HEARTBEAT arriving from a peer is
still answered.

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_DISABLE_PREEMPTIVE = "true"

cargo run --example hello_world_sub
```

```bash
# Linux/macOS
export INT2DDS_DISABLE_PREEMPTIVE=true

cargo run --example hello_world_sub
```

The Rust core reads the env var when an endpoint match is made, so the value must
be set **before** the DataReader/DataWriter that should skip it is matched.

### INT2DDS_SEDP_HEARTBEAT_MS

Period of the SEDP heartbeat sent to each discovered participant. A lost
endpoint announcement waits one period before the peer's reader NACKs for it,
so a shorter period shortens the worst-case discovery stall at the cost of
more metatraffic. SPDP keeps its own repeat interval either way.

- Default: the writer's `heartbeat_period` (2000 milliseconds)
- Values that are not a positive integer are ignored
- Read once per process, so it must be set before the first participant is
  created

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_SEDP_HEARTBEAT_MS = "500"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_SEDP_HEARTBEAT_MS=500

cargo run --example hello_world_pub
```

### INT2DDS_EXTENDED_DISCOVERY

Controls the ability to send DDS discovery messages via extended discovery.

#### Configuration

```powershell
# Windows PowerShell - Environment variable
$env:INT2DDS_EXTENDED_DISCOVERY = "true"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS - Environment variable
export INT2DDS_EXTENDED_DISCOVERY=true

cargo run --example hello_world_pub
```

#### Behavior

- **When extended discovery is disabled** (default):

  - Discovery messages: Sent via multicast only
  - Send interval: 2 seconds

- **When extended discovery is enabled**:
  - Discovery messages: Sent via both multicast and extended discovery
  - Send interval: Same as multicast (TODO: needs adjustment)

#### Valid Values

- `"true"`, `"1"`: Enabled
- `"false"`, `"0"`, not set: Disabled (default)
- Case-insensitive

### INT2DDS_INITIAL_PEERS

Sets the initial peer list for SPDP unicast discovery. When set, SPDP messages are sent via unicast to these peers in addition to the default multicast (see [INT2DDS_INITIAL_PEERS_MULTICAST](#int2dds_initial_peers_multicast) to turn the multicast off). Works with all transport modes. Format is comma-separated socket addresses.

- Format: `ip:port,ip:port,...`
- The port must be the remote participant's **metatraffic unicast port** (discovery unicast port)
- Port calculation: `7400 + (250 * domain_id) + 10 + (2 * participant_id)`
  - `participant_id` is assigned sequentially starting from 0 for each participant created on the same host
- When the remote peer is behind NAT, point this at its `INT2DDS_EXTERNAL_ADDRESS` and metatraffic unicast port (see [NAT / WAN Traversal Settings](#nat--wan-traversal-settings))

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_INITIAL_PEERS = "192.168.1.100:17410,192.168.1.100:17412"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_INITIAL_PEERS="192.168.1.100:17410,192.168.1.100:17412"

cargo run --example hello_world_pub
```

### INT2DDS_INITIAL_PEERS_MULTICAST

Whether SPDP keeps using multicast while initial peers are set. `false` sends SPDP to the initial peers only and does not join the discovery or user multicast group, so a participant is discovered only by peers it names or that name it.

- Values: `true` (default), `false`
- Precedence: participant property `int2dds.initial_peers.multicast` → this env var
- Applies on the UDP and SHM transports; the property is set per participant, the env var covers every participant in the process
- Ignored (multicast stays on, with a warning) when no unicast IPv4 initial peer is set, and on the hybrid transport
- Naming a peer on one side is enough: the named participant answers by unicast
- Participants on the same host are discovered only when they are in the peer list (e.g. `127.0.0.1:7412`)

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_INITIAL_PEERS = "192.168.1.100:7410"
$env:INT2DDS_INITIAL_PEERS_MULTICAST = "false"
```

```bash
# Linux/macOS
export INT2DDS_INITIAL_PEERS="192.168.1.100:7410"
export INT2DDS_INITIAL_PEERS_MULTICAST=false
```

---

## Reliability Tuning

These control how a reliable pair recovers what was lost. The reader-side
three tune its NACK_FRAG loop: the request sent to ask a matched writer to
resend a sample's missing fragments. The writer-side three tune how it
answers and how hard it pushes.

All but `INT2DDS_SEND_CREDIT_BACKSTOP_MS` map to a
`ReaderReliabilityExtensionQosPolicy` or `WriterReliabilityExtensionQosPolicy`
field; an explicit QoS setting always wins over the env fallback, and an
invalid or out-of-range value is ignored in favor of the default rather than
propagating.

### INT2DDS_NACK_FRAG_RESPONSE_DELAY_MS

Delay before the reader sends its first NACK_FRAG for a sample reported
incomplete by a HEARTBEAT. Maps to `nack_frag_response_delay`.

- Default: `5` (milliseconds)

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_NACK_FRAG_RESPONSE_DELAY_MS = "150"

cargo run --example hello_world_sub
```

```bash
# Linux/macOS
export INT2DDS_NACK_FRAG_RESPONSE_DELAY_MS=150

cargo run --example hello_world_sub
```

### INT2DDS_NACK_FRAG_RETRY_MS

Delay before the reader re-asks when a NACK_FRAG produced no fragments. Maps
to `nack_frag_retry_delay`.

- Default: `200` (milliseconds)

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_NACK_FRAG_RETRY_MS = "300"

cargo run --example hello_world_sub
```

```bash
# Linux/macOS
export INT2DDS_NACK_FRAG_RETRY_MS=300

cargo run --example hello_world_sub
```

### INT2DDS_NACK_FRAG_MAX_RETRIES

How many times the reader re-asks before handing an incomplete fragmented
sample back to the writer's periodic HEARTBEAT. Maps to
`nack_frag_max_retries`.

- Default: `10`

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_NACK_FRAG_MAX_RETRIES = "5"

cargo run --example hello_world_sub
```

```bash
# Linux/macOS
export INT2DDS_NACK_FRAG_MAX_RETRIES=5

cargo run --example hello_world_sub
```

### INT2DDS_ENABLE_SEND_WINDOW

Whether a writer bounds a fragmented send by the receive buffer of the peer it
is sending to. Writer-side, with no QoS field. Off by default, so a fragmented
sample goes out in one burst unless this is set.

Set it to `true` and a writer puts at most two thirds of that peer's receive
buffer on the wire in one go -- the value the peer advertised in SPDP, else this
participant's own socket value, else a 128 KB floor -- and the fragments past it
are dropped rather than queued. The reader learns the sample's fragment count
from any `DATA_FRAG` it did receive, so the dropped tail already reads as
missing to it, and the `HEARTBEAT` riding the window's last datagram is its
trigger to ask for the rest. The transfer then completes one window per round.

Bounding trades send rate for a peer socket that is never overrun. Turn it on
where a reader cannot drain fast enough and the loss is showing up as
`receive buffer errors` in `netstat -su` on the receiving host. Left off, the
peer's socket has to absorb the whole sample at once, and whatever it cannot
hold is lost in the kernel and recovered by `NACK_FRAG`.

The send path resolves this value once and keeps it. A new value set through
`env::set_enable_send_window` takes effect on the next sample written; a value
written straight into the process environment after the first sample is sent
is not picked up.

- Default: `false`
- Values other than `true`/`1` and `false`/`0` are logged at warn level and
  ignored -- the default `false` is used.

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_ENABLE_SEND_WINDOW = "true"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_ENABLE_SEND_WINDOW=true

cargo run --example hello_world_pub
```

### INT2DDS_XTYPES_RTI_KEY_COMPAT

Whether type matching skips the key member rules of DDS-XTypes 1.3 Table 19.
By default a writer type is assignable to a reader type only if its key maps
onto the reader's key without loss:

- every literal of a `@key` enum on the writer exists on the reader,
- a `@key` string, sequence or map has a reader bound at least as large, even
  when `ignore_string_bounds`/`ignore_sequence_bounds` is set,
- a `@key` struct keeps the same key members (KeyHolder) on both sides,
- every union case of a `@key` union selects a reader case.

RTI Connext does not apply these rules and matches such pairs. Set this to
`true` to match the same way when talking to Connext; key bounds then follow
the `ignore_*_bounds` flags. Read each time a writer and reader are matched.

- Default: `false`
- Values other than `true`/`1` and `false`/`0` are logged at warn level and
  ignored -- the default `false` is used.

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_XTYPES_RTI_KEY_COMPAT = "true"
```

```bash
# Linux/macOS
export INT2DDS_XTYPES_RTI_KEY_COMPAT=true
```

### INT2DDS_SEND_CREDIT_BACKSTOP_MS

How long wire bytes sent toward a remote participant keep counting against
that participant's send window when it never answers. A reliable reader's
ACKNACK or NACK_FRAG hands the window back at once; this covers the peer
that goes silent. Writer-side, with no QoS field.

Keep it above one whole reader retry cycle -- `INT2DDS_NACK_FRAG_RESPONSE_DELAY_MS`
plus `INT2DDS_NACK_FRAG_RETRY_MS`, 205 ms at their defaults. Below that, a
lost round is recovered by this timeout rather than by the reader's answer.

The send path resolves this value once and keeps it. A new value set through
`env::set_send_credit_backstop_ms` takes effect on the next send; a value
written straight into the process environment after the first sample is sent
is not picked up.

- Default: `250` (milliseconds)

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_SEND_CREDIT_BACKSTOP_MS = "300"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_SEND_CREDIT_BACKSTOP_MS=300

cargo run --example hello_world_pub
```

### INT2DDS_NACK_RESPONSE_DELAY_MS

Delay before the writer answers a reader's ACKNACK or NACK_FRAG with the
resend it asked for. Maps to `nack_response_delay`.

- Default: `0` (milliseconds)

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_NACK_RESPONSE_DELAY_MS = "20"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_NACK_RESPONSE_DELAY_MS=20

cargo run --example hello_world_pub
```

### INT2DDS_DISABLE_PIGGYBACK_HEARTBEAT_DEFAULT

Sets the default for the `disable_piggyback_heartbeat` writer QoS. When true,
a HEARTBEAT no longer rides along with DATA and only the periodic heartbeat
timer sends one: less traffic, but a reader waits longer to learn what it is
missing. Must be set before the DataWriter QoS is constructed to take effect.

- Default: `false`
- Accepts `true`, `false`, `1`, `0` (case-insensitive)

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_DISABLE_PIGGYBACK_HEARTBEAT_DEFAULT = "true"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_DISABLE_PIGGYBACK_HEARTBEAT_DEFAULT=true

cargo run --example hello_world_pub
```

---

## NAT / WAN Traversal Settings

When two int2DDS hosts need to communicate across the public Internet (WAN)
and at least one of them sits behind a NAT, the SPDP-advertised locator must
carry the *publicly reachable* address rather than the local NIC IP. LAN-only
deployments do not need any of these settings — the default behavior works.

| Variable                    | Effect                                        |
| --------------------------- | --------------------------------------------- |
| `INT2DDS_EXTERNAL_ADDRESS`  | Replaces the IP advertised in SPDP locators   |
| `INT2DDS_INITIAL_PEERS`     | Sends SPDP via unicast to the listed peers    |

Sockets still bind to the local NIC IP (or `0.0.0.0`); only the *advertised*
address changes. The ports themselves come from the RTPS port formula, whose
parameters are participant QoS properties (see
[Port parameters](#port-parameters)).

### INT2DDS_INITIAL_PEERS (required for WAN)

SPDP defaults to multicast, which does not cross the public Internet. Each
side must list the *other* side's `EXTERNAL_ADDRESS` and metatraffic unicast
port so the initial discovery packet is sent via unicast. Without this, no
participant data (DATA(p)) is ever exchanged. See the full description in
[INT2DDS_INITIAL_PEERS](#int2dds_initial_peers).

### INT2DDS_EXTERNAL_ADDRESS

Public IPv4 advertised in unicast SPDP locators in place of every local NIC
IP. When unset, every working NIC IP is advertised (default behavior).

- Format: a single IPv4 address (e.g. `203.0.113.50`)
- An invalid value is logged at error level and the default is used.

### Port parameters

Every port int2DDS binds comes from the RTPS port formula (RTPS 2.5, 9.6.2):

```
discovery multicast = PB + DG * domain_id + d0
discovery unicast   = PB + DG * domain_id + d1 + PG * pid
user multicast      = PB + DG * domain_id + d2
user unicast        = PB + DG * domain_id + d3 + PG * pid
TCP listen          = PB + DG * domain_id + PG * pid
```

`pid` is the participant id. The first participant on a host takes 0, and a
participant whose ports are already bound moves on to the next id, so
participants in separate processes on one host never compete for a port.

The seven parameters are participant `PropertyQosPolicy` entries. There is no
environment variable for them.

| Property                                      | Parameter | Default |
| --------------------------------------------- | --------- | ------- |
| `int2dds.transport.port_base`                 | PB        | 7400    |
| `int2dds.transport.domain_id_gain`            | DG        | 250     |
| `int2dds.transport.participant_id_gain`       | PG        | 2       |
| `int2dds.transport.discovery_multicast_offset`| d0        | 0       |
| `int2dds.transport.discovery_unicast_offset`  | d1        | 10      |
| `int2dds.transport.user_multicast_offset`     | d2        | 1       |
| `int2dds.transport.user_unicast_offset`       | d3        | 11      |

A value that does not parse as an unsigned integer, or a PG of 0, is logged at
warn level and the default is kept. A port the formula pushes past 65535 fails
participant creation with the computed port in the error.

The id search stops at the last participant id whose ports still belong to
the domain (119 with the defaults). Only a port already in use moves the
search on. Any other bind error, such as a port inside a reserved range, fails
participant creation at once. `int2dds.participant_id` pins the id instead of
searching: only that id is tried, and creation fails when its ports are taken.

For NAT, `port_base` is usually the only parameter to change. With the other
defaults and domain 0, the unicast ports of N participants on one host fall in
the single contiguous range:

```
[port_base + 10, port_base + 10 + 2N - 1]
```

so a NAT router needs only **one range-forwarding rule**.

#### Configuration

```rust
let mut qos = DomainParticipantQos::default();
qos.property.add_property("int2dds.transport.port_base", "55000", false);
```

```json
{
  "property": {
    "value": [
      { "name": "int2dds.transport.port_base", "value": "55000", "propagate": false }
    ]
  }
}
```

### Example: AWS EC2 talking to a remote peer at `198.51.100.7`

On the EC2 instance, with `int2dds.transport.port_base` = `55000` in the
participant QoS of both sides:

```bash
export INT2DDS_EXTERNAL_ADDRESS=3.34.X.Y
export INT2DDS_INITIAL_PEERS=198.51.100.7:55010   # remote peer's discovery unicast port
```

Security Group inbound rule: allow UDP `55010-55011` (or `55010-55019` for
up to 5 participants).

### Example: Home/office router talking to a remote peer at `3.34.X.Y`

```bash
export INT2DDS_EXTERNAL_ADDRESS=203.0.113.50
export INT2DDS_INITIAL_PEERS=3.34.X.Y:55010       # remote peer's discovery unicast port
```

NAT rule on the router (single host, single participant):

```
WAN 203.0.113.50:55010-55011 (UDP) -> LAN <private IP>:55010-55011
```

For N participants on the same host, widen the range to `55010` through
`55010 + 2N - 1`. Participants in different processes on that host take the
next participant id automatically, so one `port_base` covers all of them.


---

## Performance Monitoring

### INT2DDS_THREAD_MONITORING

Enables thread monitoring.

- Default: false

#### Configuration

```powershell
# Windows PowerShell - Environment variable
$env:INT2DDS_THREAD_MONITORING = "true"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS - Environment variable
export INT2DDS_THREAD_MONITORING=true

cargo run --example hello_world_pub
```

### INT2DDS_THREAD_MONITORING_LOG_PATH

Sets the thread monitoring log file path.

- Default: `./thread_monitoring.log`

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_THREAD_MONITORING_LOG_PATH = "C:\logs\thread.log"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_THREAD_MONITORING_LOG_PATH=/var/log/thread_monitoring.log

cargo run --example hello_world_pub
```

### INT2DDS_FUNCTION_TIMING

Enables function execution time measurement.

- Default: false

#### Configuration

```powershell
# Windows PowerShell - Environment variable
$env:INT2DDS_FUNCTION_TIMING = "true"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS - Environment variable
export INT2DDS_FUNCTION_TIMING=true

cargo run --example hello_world_pub
```

### INT2DDS_FUNCTION_TIMING_LOG_PATH

Sets the function timing log file path.

- Default: `./function_timing.log`

#### Configuration

```powershell
# Windows PowerShell
$env:INT2DDS_FUNCTION_TIMING_LOG_PATH = "C:\logs\timing.log"

cargo run --example hello_world_pub
```

```bash
# Linux/macOS
export INT2DDS_FUNCTION_TIMING_LOG_PATH=/var/log/function_timing.log

cargo run --example hello_world_pub
```

---

## Related Files

- [dds/src/common/env.rs](../../dds/src/common/env.rs) - Environment variable parsing and application
- [dds/src/common/log.rs](../../dds/src/common/log.rs) - Logging configuration
- [dds/src/rtps/transport/mod.rs](../../dds/src/rtps/transport/mod.rs) - Transport type definition
- [dds/src/rtps/transport/transport_config.rs](../../dds/src/rtps/transport/transport_config.rs) - Multicast TTL resolution
- [dds/src/dcps/infrastructure/qos_policy.rs](../../dds/src/dcps/infrastructure/qos_policy.rs) - DATA_FRAG fragment size and NACK_FRAG timing resolution
- [dds/src/rtps/transport/udp/udp_sender.rs](../../dds/src/rtps/transport/udp/udp_sender.rs) - UDP transport settings
