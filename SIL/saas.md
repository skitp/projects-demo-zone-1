**Proposal for Head of Platform consideration**

**Subject: Opportunity to evolve toward a Platform-as-a-Service model for Domains**

As we migrate to the 3-workspace topology (code / data / SM-reports), the majority of the required deployment machinery is already in place. This creates a natural window to evaluate a shift from the current “release code into Domain repos” model to a **Platform-as-a-Service** operating model.

### Current model (summary)
Platform releases artifacts and pipelines into Domain-owned repositories. Domains merge the release branch, maintain wrappers, and are responsible for deploying both Platform and their own artifacts. Domains are not permitted to modify Platform artifacts.

### Proposed model
- Platform owns infrastructure provisioning, workspace configuration (including security), and the deployment of its own artifacts (pipelines, notebooks, metadata/observability lakehouse, variable library) directly into known Domain workspaces (starting at INT).
- Domains retain a lightweight CI/CD pipeline solely for their own artifacts and configuration.
- Development flow: Platform deploys the latest release into the Domain INT workspace and enables Git. Domain developers branch out to feature workspaces for isolated work and raise PRs containing only their own code/config.

### Why this is worth considering now
The 3-workspace topology already creates clearer boundaries (code vs. data vs. semantic models/reports). Combined with existing deployment automation, the incremental lift to have Platform deploy its artifacts directly is relatively low. The change primarily shifts ownership of deployment responsibility rather than requiring new infrastructure.

### Expected advantages
1. **Simpler Domain experience** — Domains no longer manage a second (Platform) codebase, merge release branches, or maintain wrappers around Platform workflows. Their surface area shrinks to their own artifacts and a light pipeline.
2. **Clearer ownership and accountability** — Platform deploys and updates what it owns; Domains focus on their data products. This reduces the current “you run it but you can’t change it” friction.
3. **Development experience remains familiar** — Domains continue to work primarily through configuration (JSON/YAML) and Fabric portal items. The Branch Out + feature workspace pattern (already available in Fabric) provides isolation without requiring Domains to host Platform code.
4. **Better alignment with Variable Libraries and environment configuration** — Platform-owned variable libraries with value sets can supply environment-specific values (lakehouse/workspace IDs, shortcut targets, connections) without code changes, supporting the SaaS-style “same artifacts, different config” model.
5. **Reduced operational burden on Domains** and potentially faster, more consistent rollout of Platform updates across Domains.

### Key considerations / risks
- Git integration is workspace-scoped. Selective branching and permissions/PR gates will be needed to prevent Domains from modifying Platform items when they branch out.
- Cross-workspace references and object IDs still require parameterization (Variable Libraries help here).
- Platform needs sustained deployment rights and a clear versioning/rollout mechanism into Domain workspaces.
- Capacity impact of feature workspaces should be monitored.

### Recommendation
Given that the 3-workspace migration and deployment machinery are already underway, this is a low-regret moment to evaluate the SaaS-oriented model. A short proof-of-concept with one or two Domains (deploy Platform artifacts to INT, enable Git, validate Branch Out + selective protection of Platform items) would surface any practical gaps before broader commitment.

Happy to expand on any of the technical or operating-model points if useful.
