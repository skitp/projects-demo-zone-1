flowchart LR
    subgraph Domain["Domain Workspace"]
        DN[Domain Notebook<br/>or Pipeline]
        AP[Activator<br/>Reflex Rule]
        DP[Domain Downstream<br/>Pipeline]
    end

    subgraph Platform["Platform Workspace"]
        REST[Fabric REST API<br/>Notebook Job Start]
        PN[Platform Notebook<br/>imports custom library]
        LIB[Custom Library<br/>Transform · Strategy<br/>Identity · DQ · Quarantine]
        OBS[(Observability<br/>job_status Delta)]
    end

    YAML[(YAML<br/>data product)]

    DN -->|1. Submit job<br/>YAML path + context| REST
    REST -->|2. Start parameterized<br/>notebook with jobId| PN
    PN -->|3. Load & validate YAML<br/>Pydantic| YAML
    PN -->|4. Execute transform| LIB
    LIB -->|5. Write results<br/>+ metrics| OBS
    PN -->|6. Write terminal status<br/>Succeeded / Failed| OBS
    OBS -->|7. Event / change| AP
    AP -->|8. Filter domain + status<br/>Trigger on terminal| DP

    style Domain fill:#e3f2fd
    style Platform fill:#f3e5f5
    style YAML fill:#fff3e0
    style OBS fill:#e8f5e9


**Fishbone diagram for the proposed solution**




The diagram shows the desired outcome on the right (head of the fish) and the six major contributing categories that make the design work:

- **Domain Interaction** — lightweight notebook, YAML only, REST start, no wheel  
- **Platform Entry Point** — parameterized notebook + Fabric REST API  
- **Event-Driven Completion** — job_status + Activator filters/condition → trigger domain pipeline  
- **Platform Execution** — custom library, YAML processing, identity, DQ, cross-workspace  
- **Observability & Governance** — platform-owned metrics and status  
- **Security & Isolation** — wheel stays inside the platform notebook, RBAC, workspace identity  

This captures the full proposed architecture in cause-and-effect form.


┌─────────────────────┐         ┌──────────────────────┐         ┌─────────────────────────────┐
│   Domain Notebook   │  REST   │    Platform API      │  Invoke │   Platform Notebook         │
│   (new, lightweight)│ ──────► │    (new)             │ ──────► │   (imports custom library)  │
│                     │         │                      │         │                             │
│ - Upload/validate   │         │ - Auth / RBAC        │         │ - Load YAML                 │
│   YAML              │         │ - Validate YAML      │         │ - Transform engine          │
│ - Call API          │         │ - Orchestrate job    │         │ - Strategy / CDC / SCD      │
│ - Poll status       │         │ - Return job ID      │         │ - Durable identity map      │
│                     │         │ - Status / logs      │         │ - DQ + Quarantine           │
└─────────────────────┘         └──────────────────────┘         └─────────────────────────────┘
                                         │
                                         ▼
                              Platform Observability
                              (Delta tables, logs, metrics)
