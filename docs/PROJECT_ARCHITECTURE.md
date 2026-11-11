# Corelink Orchestrator — Full Project Architecture

> **Last updated:** October 26, 2026  
> **Audience:** Team members, presenters, and reviewers  
> **Repository:** `exp-orchestrator/` inside the Corelink VIP workspace

---

## Table of Contents

1. [What Is This Project?](#1-what-is-this-project)
2. [The Two Halves: Corelink Server vs. Exp-Orchestrator](#2-the-two-halves)
3. [High-Level Architecture](#3-high-level-architecture)
4. [Control Plane vs. Data Plane](#4-control-plane-vs-data-plane)
5. [Component Deep Dive](#5-component-deep-dive)
6. [Plugin System](#6-plugin-system)
7. [CLI Command Reference](#7-cli-command-reference)
8. [App Controller REST API](#8-app-controller-rest-api)
9. [Container Lifecycle & Readiness Handshake](#9-container-lifecycle--readiness-handshake)
10. [End-to-End Workflow Walkthrough](#10-end-to-end-workflow-walkthrough)
11. [YAML Configuration Reference](#11-yaml-configuration-reference)
12. [File Map](#12-file-map)

---

## 1. What Is This Project?

The **NYU High-Speed Research Network (HSRN) / Corelink VIP (Vertically Integrated Projects)** system enables researchers to:

1. **Stream real-time data** between robots, VR headsets, sensors, and laptops with ultra-low latency (under 5 milliseconds).
2. **Run algorithms (plugins) on that live data automatically** in isolated Docker containers without writing complex networking code.

Think of it as a **central switchboard + container management platform** for live scientific data streams.

---

## 2. The Two Halves

The workspace contains two repositories that together form the complete system:

```
/Users/sumitshah/Corelink-vip/
├── corelink-server/       ← THE HIGHWAY (Fast Data Relay)
└── exp-orchestrator/      ← THE DISPATCHER (Container & Pipeline Manager)
```

```mermaid
graph LR
    subgraph Corelink_VIP_Workspace
        A["corelink-server/\n━━━━━━━━━━━\nLow-latency UDP/WebRTC\npacket relay engine"]
        B["exp-orchestrator/\n━━━━━━━━━━━\nPipeline orchestration,\nCLI, web canvas,\ncontainer management"]
    end

    A -- "Data Plane\n(binary streams)" --> A
    B -- "Control Plane\n(REST API)" --> A
    B -- "launches containers\nthat connect to" --> A

    style A fill:#1a1a2e,stroke:#e94560,stroke-width:2px,color:#fff
    style B fill:#1a1a2e,stroke:#0f3460,stroke-width:2px,color:#fff
```

| Component | Repository | Role | Analogy |
| :--- | :--- | :--- | :--- |
| **Corelink Server** | `corelink-server/` | Fast packet relay (UDP, TCP, WebSockets, WebRTC). Moves raw data between senders and receivers. Does **no** heavy data processing. | **The Highway** |
| **Exp-Orchestrator** | `exp-orchestrator/` | Launches Docker/Kubernetes containers, manages plugin lifecycles, validates pipeline connections. Includes a CLI and a web canvas UI. | **The Dispatcher** |
| **Plugins** | e.g. `numeric-scale`, `caesar-cipher` | User-defined algorithms (computer vision, SLAM, filters) packaged in Docker containers. | **The Workers** |

---

## 3. High-Level Architecture

```mermaid
flowchart TB
    subgraph USER["User / Researcher"]
        CLI["Corelink CLI\n./bin/corelink app run ..."]
        WEB["Web Canvas UI\n(Next.js Frontend)"]
    end

    subgraph CONTROL["Control Plane (exp-orchestrator)"]
        API["FastAPI Backend\nmain.py + app_controller.py"]
        SCHEMA["Pydantic Schemas\napp_schemas.py"]
        EXEC["Executor Engine\n(Docker / Kubernetes)"]
    end

    subgraph DATA["Data Plane (corelink-server)"]
        CL["Corelink Server\nUDP :20011 - TCP :20010\nWS :20012 - STUN :3478"]
    end

    subgraph CONTAINERS["Docker Containers"]
        P1["Plugin 1\n(e.g. Edge Detector)"]
        P2["Plugin 2\n(e.g. Numeric Scale)"]
    end

    subgraph DEVICES["Lab Devices"]
        ROBOT["Robot Camera"]
        VR["VR Headset"]
        LAPTOP["Laptop / Browser"]
    end

    CLI -->|"HTTP REST"| API
    WEB -->|"HTTP REST"| API
    API --> SCHEMA
    API -->|"docker run"| EXEC
    EXEC -->|"launches"| P1
    EXEC -->|"launches"| P2

    ROBOT -->|"UDP stream"| CL
    VR -->|"WebRTC"| CL
    CL <-->|"binary data"| P1
    CL <-->|"binary data"| P2
    CL -->|"relays result"| LAPTOP

    style USER fill:#16213e,stroke:#e94560,color:#fff
    style CONTROL fill:#0f3460,stroke:#53a8b6,color:#fff
    style DATA fill:#1a1a2e,stroke:#e94560,color:#fff
    style CONTAINERS fill:#533483,stroke:#e94560,color:#fff
    style DEVICES fill:#222,stroke:#888,color:#fff
```

> **Key insight:** The CLI and web canvas **never touch the data**. They only send management commands (start, stop, plan, status) to the backend. The actual sensor/robot data flows directly between devices → Corelink Server → containers, completely bypassing the control plane.

---

## 4. Control Plane vs. Data Plane

This is the single most important concept in the architecture.

```mermaid
flowchart LR
    subgraph CP["Control Plane"]
        direction TB
        C1["CLI / Web Canvas"]
        C2["FastAPI Backend"]
        C3["Docker Executor"]
        C1 -->|"REST API"| C2
        C2 -->|"docker run"| C3
    end

    subgraph DP["Data Plane"]
        direction TB
        D1["Robot Sensor"]
        D2["Corelink Server"]
        D3["Plugin Container"]
        D4["Laptop / Display"]
        D1 -->|"UDP packets"| D2
        D2 -->|"subscribe"| D3
        D3 -->|"publish result"| D2
        D2 -->|"relay"| D4
    end

    CP -.->|"launches and monitors"| DP

    style CP fill:#0f3460,stroke:#53a8b6,color:#fff
    style DP fill:#1a1a2e,stroke:#e94560,color:#fff
```

| Aspect | Control Plane | Data Plane |
| :--- | :--- | :--- |
| **What it does** | Manages container lifecycle, validates configs, tracks status | Moves raw binary data between devices and containers |
| **Protocol** | HTTP REST (JSON) | UDP / WebRTC / WebSocket (binary) |
| **Latency** | Doesn't matter (seconds is fine) | Critical (< 5ms target) |
| **Goes through** | CLI → FastAPI → Docker/K8s API | Device → Corelink Server → Container |
| **Code location** | `app_controller.py`, `cli.py` | `corelink-server/` |

---

## 5. Component Deep Dive

### 5.1 FastAPI Backend (`backend/main.py`)

The existing orchestrator backend handles:
- Deployment planning and execution (the original NATS-era workflows)
- Plugin validation and Docker image allowlisting
- Message relay for the web canvas live view

**Lines 37–38** mount the new App Controller router into this existing server:
```python
from app_controller import router as app_controller_router
app.include_router(app_controller_router)
```

### 5.2 App Controller (`backend/app_controller.py`)

The App Controller is a FastAPI `APIRouter` that implements the full Plugin Framework specification:

```mermaid
flowchart TD
    subgraph AppControllerRouter["/api/v1"]
        PR["/plugins/register\nPOST"]
        PL["/plugins\nGET"]
        AP["/apps/plan\nPOST"]
        AR["/apps/run\nPOST"]
        AS["/apps/id/status\nGET"]
        AL["/apps/id/logs\nGET"]
        AStop["/apps/id/stop\nPOST"]
        AD["/apps/id\nDELETE"]
    end

    CLI["CLI / Web UI"] --> PR
    CLI --> PL
    CLI --> AP
    CLI --> AR
    CLI --> AS
    CLI --> AL
    CLI --> AStop
    CLI --> AD

    subgraph InMemoryStores["In-Memory Stores"]
        REG["Plugin Registry\n_plugin_registry"]
        INST["Active Instances\n_app_instances"]
    end

    PR --> REG
    PL --> REG
    AP --> REG
    AR --> REG
    AR --> INST
    AS --> INST
    AL --> INST
    AStop --> INST
    AD --> INST

    style CLI fill:#16213e,stroke:#e94560,color:#fff
```

**Pre-loaded fixtures:** On startup, the controller registers two built-in sample plugins:
- `numeric-scale@1.0.0` — multiplies input numbers by a configurable factor
- `caesar-cipher@1.0.0` — applies a Caesar cipher shift to text streams

### 5.3 Pydantic Schemas (`backend/app_schemas.py`)

All YAML configuration files are validated against strict Pydantic models:

```mermaid
classDiagram
    class PluginManifest {
        +str apiVersion
        +str kind
        +str name
        +str version
        +str image
        +Dict inputs
        +Dict outputs
        +Dict parameters
        +ResourceRequirements resources
        +ProcessingPolicy processing
    }

    class AppTemplate {
        +str apiVersion
        +str kind
        +str name
        +str version
        +Dict inputs
        +Dict plugins
        +List connections
        +Dict outputs
    }

    class AppBindings {
        +str apiVersion
        +str kind
        +str server
        +Dict inputs
    }

    class PortDefinition {
        +str schema_id
        +str encoding
        +bool required
    }

    class ResourceRequirements {
        +float cpu
        +int memoryMiB
        +int gpuCount
    }

    class ProcessingPolicy {
        +int queueMessages
        +int queueBytes
        +str overflow
        +str state
    }

    class Connection {
        +str from_port
        +str to_port
    }

    PluginManifest --> PortDefinition : inputs/outputs
    PluginManifest --> ResourceRequirements
    PluginManifest --> ProcessingPolicy
    AppTemplate --> Connection
    AppTemplate --> PortDefinition : inputs
    AppBindings --> StreamBinding
```

### 5.4 CLI (`corelink_cli/cli.py` + `bin/corelink`)

The CLI is built with **Click** (command parsing) and **Rich** (formatted terminal output). It communicates with the App Controller over HTTP REST.

```mermaid
flowchart LR
    subgraph BashLauncher["bin/corelink bash"]
        BASH["Resolves venv python\nSets PYTHONPATH\nExecutes cli.py"]
    end

    subgraph ClickCLI["corelink_cli/cli.py Click"]
        ROOT["cli root"]
        PLUGIN["plugin group"]
        APP["app group"]

        ROOT --> PLUGIN
        ROOT --> APP

        PLUGIN --> PI["init"]
        PLUGIN --> PV["validate"]
        PLUGIN --> PReg["register"]
        PLUGIN --> PLst["list"]

        APP --> AV["validate"]
        APP --> APlan["plan"]
        APP --> ARun["run"]
        APP --> AStat["status"]
        APP --> ALogs["logs"]
        APP --> AEv["events"]
        APP --> AStop["stop"]
        APP --> ADel["delete"]
    end

    BASH --> ROOT

    style BASH fill:#1a1a2e,stroke:#e94560,color:#fff
```

> **Note:** Three commands work **offline** (no running server needed): `plugin init`, `plugin validate`, and `app validate`. These only parse YAML locally. All other commands send HTTP requests to the App Controller.

---

## 6. Plugin System

A **plugin** is a researcher's algorithm packaged as a Docker container. The framework handles all the networking, authentication, and lifecycle management.

### What a Plugin Author Creates

```
my-edge-detector/
├── plugin.yaml       ← Manifest declaring inputs, outputs, resources
├── main.py           ← The actual algorithm (e.g. OpenCV edge detection)
└── Dockerfile        ← Container packaging
```

### What Runs Inside the Container

```mermaid
flowchart TB
    subgraph CONTAINER["Docker Container"]
        subgraph RUNTIME["Runtime Helper - The Plumber"]
            R1["1. Authenticates with Corelink using temp token"]
            R2["2. Subscribes to input stream IDs"]
            R3["3. Manages packet queues - prevents overflow"]
            R4["4. Reports health status back to controller"]
        end

        subgraph ALGO["Algorithm - The Brain"]
            A1["process data and produce result"]
            A2["e.g. reading x factor = scaled_value"]
        end

        R1 --> R2 --> R3
        R3 -->|"clean data"| A1
        A1 -->|"result"| R4
        R4 -->|"publishes back to Corelink"| OUT["Output Stream"]
    end

    IN["Input Stream\nfrom sensor"] -->|"raw data"| R1

    style CONTAINER fill:#533483,stroke:#e94560,color:#fff
    style RUNTIME fill:#0f3460,stroke:#53a8b6,color:#fff
    style ALGO fill:#1a1a2e,stroke:#e94560,color:#fff
```

### Resource Isolation & Safety

| Feature | How It Works |
| :--- | :--- |
| **CPU/Memory limits** | Docker enforces `--cpus` and `--memory` from the manifest's `resources` section |
| **Queue overflow protection** | If messages arrive faster than the algorithm can process, the `processing.overflow` policy kicks in: either `fail` (error out) or `drop_oldest` (discard stale data) |
| **Isolated crash domains** | A plugin crash never affects the Corelink Server or other running containers |
| **Temporary credentials** | Each container receives a one-time Corelink auth token scoped to its workspace; revoked on stop |

---

## 7. CLI Command Reference

### Plugin Commands

| Command | Purpose | Needs Server? |
| :--- | :--- | :---: |
| `corelink plugin init <name>` | Scaffold a new plugin project (creates `plugin.yaml`, `main.py`, `Dockerfile`) | No |
| `corelink plugin validate <file>` | Validate a plugin manifest against the v1alpha1 schema | No |
| `corelink plugin register <file>` | Register a plugin in the App Controller catalog | Yes |
| `corelink plugin list` | List all registered plugins in a formatted table | Yes |

### App / Pipeline Commands

| Command | Purpose | Needs Server? |
| :--- | :--- | :---: |
| `corelink app validate <file>` | Check template YAML syntax, port names, and connections | No |
| `corelink app plan <file> [--bindings <file>]` | Dry-run: resolve plugins, check schema compatibility, calculate total resources | Yes |
| `corelink app run <file> [--bindings <file>] [--wait]` | Deploy containers, provision Corelink tokens, bind streams, wait until ready | Yes |
| `corelink app status <id>` | Inspect running state, container health, resource usage | Yes |
| `corelink app logs <id> [--plugin <name>]` | Fetch stdout/stderr logs from containers | Yes |
| `corelink app events <id>` | Display audit trail (boot, handshake, connect, stop events) | Yes |
| `corelink app stop <id>` | Gracefully stop containers and revoke credentials | Yes |
| `corelink app delete <id>` | Delete instance record and release all resources | Yes |

---

## 8. App Controller REST API

All endpoints are prefixed with `/api/v1`.

### Plugin Registry

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/plugins/register` | Register a new `PluginManifest` |
| `GET` | `/plugins` | List all registered plugins |

### App Lifecycle

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/apps/plan` | Validate and dry-run a deployment plan |
| `POST` | `/apps/run` | Create and start an App instance |
| `GET` | `/apps` | List all active App instances |
| `GET` | `/apps/{id}/status` | Get instance status, plugin health, stream info |
| `GET` | `/apps/{id}/logs` | Get container logs (optionally filtered by plugin alias) |
| `POST` | `/apps/{id}/stop` | Stop all containers in an instance |
| `DELETE` | `/apps/{id}` | Delete instance record and clean up resources |

### Planning Flow Detail

```mermaid
sequenceDiagram
    participant CLI as CLI / Web UI
    participant AC as App Controller
    participant REG as Plugin Registry

    CLI->>AC: POST /apps/plan with template and bindings
    AC->>REG: Lookup each plugin reference
    REG-->>AC: PluginManifest (image, ports, resources)
    AC->>AC: Validate connections (schema compatibility)
    AC->>AC: Check for circular dependencies
    AC->>AC: Sum total resource requirements
    AC-->>CLI: AppPlanResult with status, resolved_plugins, warnings, errors
```

---

## 9. Container Lifecycle & Readiness Handshake

A container being in Docker's "running" state is **not** sufficient. The system implements a multi-step readiness protocol:

```mermaid
sequenceDiagram
    participant CLI as CLI
    participant AC as App Controller
    participant EX as Docker Executor
    participant CT as Container
    participant CL as Corelink Server

    CLI->>AC: POST /apps/run
    AC->>AC: Run planning and validation
    AC->>EX: Launch container via docker run
    EX->>CT: Start container with env vars
    CT->>CT: Boot runtime helper
    CT->>CL: Authenticate with temp token
    CL-->>CT: Auth OK
    CT->>CL: Subscribe to input streams
    CL-->>CT: Subscribed
    CT->>CL: Register output streams
    CT->>AC: Health check READY
    AC-->>CLI: Instance status READY

    Note over CT,CL: Data starts flowing via data plane

    CLI->>AC: POST /apps/stop
    AC->>EX: Send SIGTERM
    EX->>CT: Graceful shutdown signal
    CT->>CT: Drain remaining queue
    CT->>CL: Disconnect streams
    CT->>CT: Exit cleanly
    AC-->>CLI: Status STOPPED
```

### Instance Status Lifecycle

```mermaid
stateDiagram-v2
    [*] --> starting : POST /apps/run
    starting --> ready : All containers pass health check
    starting --> failed : Container crash or timeout
    ready --> degraded : One container unhealthy
    degraded --> ready : Recovery
    ready --> stopping : POST /apps/stop
    degraded --> stopping : POST /apps/stop
    stopping --> stopped : All containers exited
    stopped --> [*] : DELETE /apps/id
    failed --> [*] : DELETE /apps/id
```

---

## 10. End-to-End Workflow Walkthrough

### Example: Running the `scale-demo` Pipeline

This example uses a simple pipeline: a sensor sends numeric readings, the `numeric-scale` plugin multiplies each by 2, and the result is published as an output stream.

```mermaid
flowchart LR
    SENSOR["Robot Sensor\nSends: value 4"]
    SCALER["numeric-scale\nContainer\nfactor = 2"]
    OUTPUT["Laptop\nReceives: value 8"]

    SENSOR -->|"Corelink Stream 1234"| SCALER
    SCALER -->|"Corelink Stream 5678"| OUTPUT

    style SENSOR fill:#16213e,stroke:#e94560,color:#fff
    style SCALER fill:#533483,stroke:#e94560,color:#fff
    style OUTPUT fill:#0f3460,stroke:#53a8b6,color:#fff
```

#### Step-by-step CLI session

```bash
# 1. Validate the template file locally (no server needed)
$ ./bin/corelink app validate fixtures/scale-demo.yaml
✔ AppTemplate 'scale-demo' (v1.0.0) is valid!
  • Plugins: ['scaler']
  • Connections: 1
  • External Inputs: ['sensor']
  • External Outputs: ['result']

# 2. Start the FastAPI backend (in a separate terminal)
$ cd backend && uvicorn main:app --reload

# 3. Dry-run the deployment plan
$ ./bin/corelink app plan fixtures/scale-demo.yaml --bindings fixtures/robot-1.yaml

# 4. Deploy and run the pipeline
$ ./bin/corelink app run fixtures/scale-demo.yaml --bindings fixtures/robot-1.yaml --wait
→ Submitting App 'scale-demo' to controller...
✔ Instance 'app-a1b2c3d4' created! (Workspace: scale-demo-app-a1b2c3d4)
✔ App instance 'app-a1b2c3d4' is READY!
Published Outputs:
  • result ──► Stream ID: stream-e5f6g7 (Workspace: scale-demo-app-a1b2c3d4)

# 5. Check status
$ ./bin/corelink app status app-a1b2c3d4

# 6. View live logs
$ ./bin/corelink app logs app-a1b2c3d4

# 7. Stop when done
$ ./bin/corelink app stop app-a1b2c3d4
✔ Instance 'app-a1b2c3d4' stopped successfully

# 8. Clean up
$ ./bin/corelink app delete app-a1b2c3d4
✔ Instance 'app-a1b2c3d4' deleted and all owned resources released
```

---

## 11. YAML Configuration Reference

### Plugin Manifest (`plugin.yaml`)

```yaml
apiVersion: corelink.plugins/v1alpha1
kind: Plugin
name: numeric-scale
version: 1.0.0
image: registry.example.org/corelink/numeric-scale:1.0.0
inputs:
  reading:                                   # Port name
    schema: corelink.example.numeric-reading/1
    encoding: application/json
    required: true
outputs:
  scaled:                                    # Port name
    schema: corelink.example.numeric-reading/1
    encoding: application/json
parameters:
  factor: 2                                  # Default parameter value
resources:
  cpu: 1.0                                   # CPU cores limit
  memoryMiB: 256                             # RAM limit
  gpuCount: 0
processing:
  queueMessages: 16                          # Max queued messages
  queueBytes: 1048576                        # Max queue size (1 MiB)
  overflow: fail                             # 'fail' or 'drop_oldest'
  state: stateless                           # 'stateless' or 'stateful'
```

### App Template (`scale-demo.yaml`)

```yaml
apiVersion: corelink.plugins/v1alpha1
kind: AppTemplate
name: scale-demo
version: 1.0.0
inputs:
  sensor:                                    # External input port
    schema: corelink.example.numeric-reading/1
    encoding: application/json
plugins:
  scaler:                                    # Alias for this plugin instance
    plugin: numeric-scale@1.0.0              # Registry reference
    parameters:
      factor: 2                              # Override default parameter
connections:
  - from: inputs.sensor                      # Wire external input to plugin
    to: scaler.reading
outputs:
  result:                                    # External output port
    from: scaler.scaled                      # Expose plugin output
```

### App Bindings (`robot-1.yaml`)

```yaml
apiVersion: corelink.plugins/v1alpha1
kind: AppBindings
server: lab-corelink                         # Corelink server name
inputs:
  sensor:                                    # Maps to AppTemplate input port
    workspace: robot-1-sensors               # Corelink workspace name
    streamId: 1234                           # Live stream ID to subscribe to
```

### How the Three Files Relate

```mermaid
flowchart TD
    PM["plugin.yaml\nPluginManifest\nDefines what one algorithm\ncan do - ports, resources"]
    AT["scale-demo.yaml\nAppTemplate\nWires plugins together\ninto a pipeline"]
    AB["robot-1.yaml\nAppBindings\nMaps external live streams\nto template input ports"]

    PM -->|"referenced by"| AT
    AB -->|"bound to"| AT

    AT -->|"submitted to"| API["App Controller\n/api/v1/apps/run"]

    style PM fill:#533483,stroke:#e94560,color:#fff
    style AT fill:#0f3460,stroke:#53a8b6,color:#fff
    style AB fill:#16213e,stroke:#e94560,color:#fff
    style API fill:#1a1a2e,stroke:#e94560,color:#fff
```

---

## 12. File Map

```
exp-orchestrator/
├── backend/
│   ├── main.py                  ← FastAPI server entry point (mounts app_controller router)
│   ├── app_controller.py        ← NEW: App Controller REST API (/api/v1/...)
│   ├── app_schemas.py           ← NEW: Pydantic models (PluginManifest, AppTemplate, etc.)
│   ├── executors.py             ← Docker/Kubernetes executor abstraction
│   ├── executor.py              ← DAG execution engine
│   ├── deployment.py            ← Deployment workflow logic
│   ├── health.py                ← Docker health checks
│   ├── inventory.py             ← Node inventory management
│   ├── plugin_validation.py     ← Image validation & registry login
│   ├── workflow_types.py        ← Legacy workflow type definitions
│   └── .venv/                   ← Python virtual environment
│
├── bin/
│   └── corelink                 ← NEW: Executable CLI launcher (bash wrapper)
│
├── corelink_cli/
│   ├── __init__.py              ← NEW: Package init
│   └── cli.py                   ← NEW: Click + Rich CLI implementation (456 lines)
│
├── fixtures/
│   ├── scale-demo.yaml          ← NEW: Sample AppTemplate pipeline
│   ├── robot-1.yaml             ← NEW: Sample AppBindings for a robot sensor
│   └── numeric-scale/
│       └── plugin.yaml          ← NEW: Sample PluginManifest
│
├── frontend/                    ← Next.js web canvas (drag-and-drop pipeline UI)
│   ├── middleware.ts             ← Modified: relaxed auth for /create route
│   └── ...
│
└── docs/
    ├── PROJECT_ARCHITECTURE.md  ← THIS FILE
    └── plans/
        ├── 2026-04-28-post-corelink-architecture.md
        └── 2026-04-28-rd-lab-architecture.md
```

---

**For presentations:** The diagrams in sections 3, 4, 6, 9, and 10 map directly to recommended presentation slides. The Mermaid diagrams render in GitHub, VS Code preview, and most modern Markdown viewers.

**Why both a CLI and a Web Canvas?**
- The **Web Canvas** is for interactive, visual pipeline design — drag-and-drop nodes, connecting ports, and viewing live data flows.
- The **CLI** exists for headless environments: robots without screens, SSH sessions on remote servers, automated CI/CD pipelines, and batch benchmarking scripts. Both interfaces call the exact same REST API endpoints.
