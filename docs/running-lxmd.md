# Running LxmdDaemon

`LxmdDaemon` is a Java port of the Python `lxmd` utility. It starts an LXMF message
router that can optionally act as a Propagation Node, receive inbound messages, and
forward them to an external program.

---

## Building

```
mvn package -DskipTests
```

This produces two JARs in `target/`:

| File | Purpose |
|------|---------|
| `lightweight-extensible-message-format-<version>.jar` | Library artifact (no dependencies) |
| `lightweight-extensible-message-format-<version>-lxmd.jar` | Self-contained executable JAR with all dependencies bundled |

---

## Running

### Option A — fat JAR (recommended for deployment)

```bash
java -jar target/lightweight-extensible-message-format-*-lxmd.jar [options]
```

This is the simplest way to run the daemon. No classpath management required.

### Option B — Maven exec (convenient during development)

```bash
mvn exec:java -Dexec.mainClass=examples.LxmdDaemon -Dexec.args="[options]"
```

No separate build step needed; Maven resolves the classpath automatically.

---

## Command-line options

| Flag | Description |
|------|-------------|
| `--config DIR` | Path to lxmd config directory (default: `~/.lxmd`) |
| `--rnsconfig DIR` | Path to Reticulum config directory (default: `~/.reticulum`) |
| `-p`, `--propagation-node` | Enable the LXMF Propagation Node |
| `-i PATH`, `--on-inbound PATH` | External program to run when a message is received |
| `-v`, `--verbose` | Increase log verbosity (repeatable) |
| `-q`, `--quiet` | Decrease log verbosity (repeatable) |
| `-s`, `--service` | Log to `<configdir>/logfile` instead of stdout |
| `--status` | Display the status of a propagation node |
| `--peers` | Display the peers of a propagation node |
| `--sync HASH` | Make a propagation node sync with this peer now |
| `-b HASH`, `--break HASH` | Make a propagation node break peering with this peer |
| `-r HASH`, `--remote HASH` | Propagation node to query or control (default: the one of this config directory) |
| `--identity PATH` | Identity file for remote requests (default: the one of this config directory) |
| `--timeout SECONDS` | Timeout for remote requests (default: 5 for `--status` and `--peers`, otherwise 10) |
| `--version` | Print the version and exit |
| `--exampleconfig` | Print a fully-commented example config to stdout and exit |

---

## Configuration

On first run, a default `config.properties` is created in the config directory
(`~/.lxmd/config.properties`). Print a fully-commented example at any time with:

```bash
java -jar target/*-lxmd.jar --exampleconfig
```

The file uses flat `section.key = value` syntax. Comments need a line of their own:

```properties
# ── LXMF delivery destination ────────────────────────────────
lxmf.display_name = My Node
lxmf.announce_at_start = false
# Minutes between announces; omit to disable
# lxmf.announce_interval = 360
# Stamp cost (proof of work) requested from senders
# lxmf.stamp_cost = 12

# Maximum message size accepted directly from peers (kilobytes)
lxmf.delivery_transfer_max_accepted_size = 1000

# Run an external program on every received message.
# The saved message path is passed as the first argument.
# lxmf.on_inbound = /usr/local/bin/my-handler

# ── Propagation Node ──────────────────────────────────────────
propagation.enable_node = false
propagation.announce_at_start = true
# Minutes between announces
propagation.announce_interval = 360
propagation.autopeer = true
propagation.autopeer_maxdepth = 6
# propagation.node_name = My Propagation Node
# Megabytes
# propagation.message_storage_limit = 500
# propagation.max_peers = 20

# Costs may be fractional
# propagation.propagation_stamp_cost_target = 22.5
# propagation.propagation_stamp_cost_flexibility = 3.0
# propagation.peering_cost = 23.2
# propagation.remote_peering_cost_max = 31.5

# Limits for syncs from other nodes
# Minutes to refuse a node that delivered invalid stamps (at least 5)
# propagation.propagation_stamp_throttle = 5
# propagation.sequential_pn_stamp_validation = true
# propagation.static_peers_bypass_sequential = true
# propagation.max_inbound_syncs = 3

# ── Logging ───────────────────────────────────────────────────
# From 0 (critical) to 7 (extreme)
logging.loglevel = 4
```

### Sidecar files

Two optional plain-text files are read from the config directory:

| File | Purpose |
|------|---------|
| `ignored` | Destination hashes to silently drop (one 32-character hex hash per line) |
| `allowed` | Identity hashes allowed to sync when `propagation.auth_required = true` |

---

## Common examples

### Basic peer — receive messages, write to `~/.lxmd/storage/messages/`

```bash
java -jar target/*-lxmd.jar
```

### Peer with a custom handler for inbound messages

```bash
java -jar target/*-lxmd.jar --on-inbound /path/to/handler.sh
```

The handler receives the full path to the saved `.lxmf` message file as `$1`.

### Start a Propagation Node

```bash
java -jar target/*-lxmd.jar --propagation-node
```

Or set `propagation.enable_node = true` in the config file and run without `-p`.

### Use a non-default config directory

```bash
java -jar target/*-lxmd.jar --config /etc/lxmd --rnsconfig /etc/reticulum
```

### Increase verbosity for debugging

```bash
java -jar target/*-lxmd.jar -v -v
```

### Query or control a Propagation Node

```bash
java -jar target/*-lxmd.jar --status --peers
java -jar target/*-lxmd.jar --status --remote <destination hash> --identity /path/to/identity
```

Without `--remote`, the commands address the node of the config directory. A node only
answers its own identity and those listed in `propagation.control_allowed`. Requests
from other identities get no answer and end in a timeout.

The commands connect with the interfaces of the Reticulum configuration, so the node
must be reachable through one of them. A Java node can't be reached through a shared
instance yet, because `reticulum-network-stack` 1.7.2 closes such connections at once.
To query a node on the same machine, give the node a `TCPServerInterface` and use
`--rnsconfig` with a configuration that has a matching `TCPClientInterface`.

---

## Data layout

All runtime state is stored under the config directory:

```
~/.lxmd/
├── config.properties   configuration file
├── identity            Ed25519 key pair (created on first run)
├── ignored             optional: destination hashes to ignore
├── allowed             optional: identity hashes allowed to sync
└── storage/
    ├── lxmf/           LXMRouter internal state (ratchets, peers, stamps)
    └── messages/       received messages as .lxmf files
```

---

## Running as a systemd service

### System-wide Service

Create `/etc/systemd/system/lxmd.service`:

```ini
[Unit]
Description=LXMF Message Daemon
After=network.target

[Service]
ExecStart=/usr/bin/java -jar /opt/lxmd/lxmd.jar --config /etc/lxmd --service
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Then:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now lxmd
sudo journalctl -u lxmd -f
```

Copy the fat JAR to `/opt/lxmd/lxmd.jar` and create `/etc/lxmd/config.properties`
(use `--exampleconfig` to generate a starting point).

### Userspace Service

Create `$HOME/.config/systemd/user/lxmd.service`:

```ini
[Unit]
Description=LXMF Message Daemon
After=network.target

[Service]
ExecStart=/usr/bin/java -jar /opt/lxmd/lxmd.jar --config /etc/lxmd --service
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Then:

```bash
systemctl --user daemon-reload
systemctl --user enale --now lxmd.service
```

If you want to automatically start lxmd without having to log in as USERNAMEHERE, do:

``` bash
sudo loginctl enable-linger USERNAMEHERE
systemctl --user enable lxmd.service
```

Copy the fat JAR to `/opt/lxmd/lxmd.jar` and create `/etc/lxmd/config.properties`
(use `--exampleconfig` to generate a starting point).
