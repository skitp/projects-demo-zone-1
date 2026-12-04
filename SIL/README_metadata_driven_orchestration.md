# Metadata-Driven Cross-Workspace Pipeline Orchestration in Microsoft Fabric

## Overview

This solution implements a metadata-driven approach for triggering data pipelines across different Microsoft Fabric workspaces. A master orchestration pipeline (hosted in the SIL workspace) reads target pipeline configuration from a JSON file, iterates over enabled targets, and invokes them asynchronously using the Invoke Pipeline activity. Environment-specific values (file name, environment) are resolved via the Fabric Variable Library.

The pattern supports fire-and-forget (no-wait) triggering under a shared Service Principal connection, with validation, logging, and handling of disabled targets.

## Architecture

![Architecture Diagram](imagine_images/80a80806-858a-4a58-b417-38f600b685f5.jpg)

### Key Components

- **SIL Daily Pipeline**: Triggers the master orchestration pipeline on successful completion.
- **SIL Workspace / Master Pipeline** (`domain_orchestration_pipeline`):
  - Lookup activity loads `metadata_targets.json` (or environment-specific variant resolved via Variable Library).
  - ForEach activity iterates over the `pipelines` array.
  - Invoke Pipeline activity (new / non-Legacy) dynamically invokes each target with `Wait on completion = False`.
- **JSON Metadata** (`metadata_targets.json`): Configuration contract defining targets.
- **Fabric Variable Library**: Resolves `ENV` and `FILE_NAME` (or equivalent) for environment-specific config.
- **Shared Service Principal Connection**: Used by all Invoke Pipeline activities for consistent, non-user identity.
- **Target Domain Workspaces**: Host the worker pipelines (e.g., Claims, PrdandPrc, PPM, Distribution-PartnerPerfMgmt).

## JSON Metadata Schema

Example structure (`metadata_targets.json`):

```json
{
  "pipelines": [
    {
      "enabled": true,
      "workspaceName": "Distribution-PartnerPerfMgmt-PRD",
      "workspaceId": "d019d245-d88a-4b93-a278-e5d2de9eff01",
      "pipelineName": "dfa_pln_dpr_001_agency_perf_dp_scheduled",
      "pipelineId": "0f34e7c4-15a9-4965-87ac-e89266c3f24a",
      "parameters": {
        "Feed_Name": "ppm_agency_perf_dp",
        "Product_Name": "ppm_agency_perf_dp"
      }
    }
  ]
}
```

### Field Descriptions

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `enabled` | boolean | Yes | If `false`, the target is skipped. |
| `workspaceName` | string | No | Human-readable workspace name (for logging). |
| `workspaceId` | string (GUID) | Yes | Target workspace ID for Invoke Pipeline. |
| `pipelineName` | string | No | Human-readable pipeline name (for logging). |
| `pipelineId` | string (GUID) | Yes | Target pipeline ID for Invoke Pipeline. |
| `parameters` | object | No | Key-value pairs passed as pipeline parameters. |

## Pipeline Flow

1. SIL Daily Pipeline completes successfully → triggers master pipeline.
2. Lookup activity reads the JSON file (path resolved via Variable Library, e.g., based on `ENV` and `FILE_NAME`).
3. Validation: Check required fields, skip disabled entries, log invalid rows.
4. ForEach (configurable sequential or parallel) over valid pipelines.
5. For each item:
   - Invoke Pipeline activity:
     - Connection: Shared Service Principal
     - Workspace: `@item().workspaceId`
     - Pipeline: `@item().pipelineId`
     - Parameters: mapped from `@item().parameters`
     - Wait on completion: `False`
6. Logging of success/failure per target; overall pipeline status reflects orchestration outcome.

## Estimation Validation

**ADO Estimate: 5 Story Points / 17 hours**

| Task | Estimate | Assessment |
|------|----------|------------|
| Define JSON metadata schema and orchestration contract | 2 hrs | Reasonable |
| Configure Fabric Variable Library for ENV / FILE_NAME | 1 hr | Reasonable |
| Implement Lookup-based JSON configuration loading | 2 hrs | Reasonable |
| Implement ForEach metadata-driven target processing | 2 hrs | Reasonable |
| Implement cross-workspace pipeline invocation | 3 hrs | Reasonable (includes dynamic expressions + connection) |
| Add validation, error handling, logging, and disabled-target handling | 3 hrs | Reasonable |
| DEV functional testing with multiple target pipelines | 2 hrs | Reasonable |
| QA/PROD deployment validation and documentation | 2 hrs | Reasonable |
| **Total** | **17 hrs** | **Acceptable** for the stated scope |

### Assumptions Validation

- Fabric authentication/connection mechanism already exists. → **Valid** (shared SP connection is a prerequisite).
- Required cross-workspace permissions can be granted without additional security engineering. → **Valid** (Contributor on target workspaces + tenant settings for SP).
- CI/CD for Fabric artifacts and Variable Library already exists. → **Valid** (assumed available).
- Initial scope is sequential/parallel triggering, not dependency graphs or DAG-style orchestration. → **Valid** (explicitly limited).
- Target pipeline parameters can be represented directly in the JSON metadata. → **Valid** (supported by Invoke Pipeline parameters).

**Overall**: Estimates and assumptions are realistic for the defined scope. Contingency for SP connection quirks or Variable Library nuances is lightly covered by the validation/error-handling task.

## Prerequisites

- Service Principal with Contributor access to SIL workspace and all target workspaces.
- Tenant settings enabling Service Principals to use Fabric APIs.
- Shared Fabric connection authenticated with the Service Principal.
- Variable Library configured with environment-specific values (`ENV`, `FILE_NAME` or equivalent).
- JSON metadata file deployed to a location accessible by the Lookup activity (OneLake / Files).

## Deployment Notes

- Promote the master pipeline, Variable Library values, and JSON file via existing CI/CD.
- Validate workspace/pipeline GUIDs after promotion (they are environment-specific).
- Test with at least one disabled target and one target with parameters.

## Monitoring

- Parent run appears in Monitoring Hub.
- Child pipeline runs are visible independently (since Wait on completion = False).
- Custom logging recommended for orchestration audit trail.

## Future Enhancements (Out of Scope)

- Dependency-aware ordering / DAG.
- Dynamic parameter mapping beyond simple key-value.
- Retry policies per target.
- Integration with Activator / event-driven triggers.
