# Automate Activator Rules for SIL Daily Success (Pull Model)

This script creates Fabric Activator (Reflex) items in domain workspaces that listen for the SIL Daily pipeline's `ItemJobSucceeded` Job Event and trigger the domain pipeline.

## What it does

For each domain in `domains.json` it:
1. Builds a `ReflexEntities.json` definition that subscribes to `Microsoft.Fabric.JobEvents.ItemJobSucceeded` on the SIL Daily pipeline.
2. Creates a Reflex item in the domain workspace via the Fabric REST API.
3. Configures an "On every event" rule that runs the domain pipeline.

This implements the pull model: SIL has no knowledge of the domains; each domain owns its Activator.

## Prerequisites

- Service Principal with:
  - Contributor on each domain workspace (to create the Activator).
  - Permission to subscribe to Job Events on the SIL workspace (see Fabric docs for subscribe permissions).
- SIL Daily pipeline has run at least once (so it appears as a valid source).
- Same region for SIL workspace and domain workspaces (Job Events are not cross-region).

## Setup

```bash
pip install requests azure-identity
```

Set environment variables:

```bash
export TENANT_ID="..."
export CLIENT_ID="..."
export CLIENT_SECRET="..."
export SIL_WORKSPACE_ID="..."
export SIL_PIPELINE_ID="..."
export DOMAIN_CONFIG_PATH="domains.json"   # optional, defaults to domains.json
```

Edit `domains.json` with real workspace and pipeline IDs.

## Run

```bash
python create_activator_job_events.py
```

## Notes

- The Activator is created in the **domain workspace** (so the domain owns it).
- Parameters are currently empty; extend the `parameters` array in the rule if the domain pipeline requires them.
- After creation, open the Activator in the Fabric UI and confirm the rule is started (or start it via API if needed).
- Idempotency is not handled; re-running creates additional Activators. Add a check for existing items if you need it.

## References

- [Consume events with Activator REST APIs](https://learn.microsoft.com/en-us/fabric/real-time-hub/consume-events-activator-rest-api)
- [Reflex definition](https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/reflex-definition)
