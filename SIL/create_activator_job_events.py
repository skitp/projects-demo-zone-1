#!/usr/bin/env python3
"""
Automate creation of Fabric Activator (Reflex) rules that listen for
SIL Daily Pipeline JobSucceeded events and trigger domain pipelines.

Based on the official Activator REST API definition structure:
https://learn.microsoft.com/en-us/fabric/real-time-hub/consume-events-activator-rest-api

Requirements:
  pip install requests azure-identity

Usage:
  Set environment variables or pass arguments:
    TENANT_ID, CLIENT_ID, CLIENT_SECRET
    SIL_WORKSPACE_ID, SIL_PIPELINE_ID
    DOMAIN_CONFIG_PATH (JSON list of domains)

  python create_activator_job_events.py
"""

import os
import json
import base64
import uuid
import requests
from azure.identity import ClientSecretCredential

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TENANT_ID = os.getenv("TENANT_ID", "")
CLIENT_ID = os.getenv("CLIENT_ID", "")
CLIENT_SECRET = os.getenv("CLIENT_SECRET", "")

# SIL Daily (producer) – source of the Job Event
SIL_WORKSPACE_ID = os.getenv("SIL_WORKSPACE_ID", "")
SIL_PIPELINE_ID = os.getenv("SIL_PIPELINE_ID", "")

# Optional: path to JSON file listing domains to onboard
# Example content:
# [
#   {
#     "domain": "Claims",
#     "workspaceId": "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
#     "pipelineId": "yyyyyyyy-yyyy-yyyy-yyyy-yyyyyyyyyyyy",
#     "activatorName": "Claims_SIL_Daily_Success"
#   },
#   ...
# ]
DOMAIN_CONFIG_PATH = os.getenv("DOMAIN_CONFIG_PATH", "domains.json")

FABRIC_API = "https://api.fabric.microsoft.com/v1"
SCOPE = "https://api.fabric.microsoft.com/.default"


def get_token() -> str:
    """Acquire Fabric API token via Service Principal."""
    if not all([TENANT_ID, CLIENT_ID, CLIENT_SECRET]):
        raise ValueError("Set TENANT_ID, CLIENT_ID, and CLIENT_SECRET")
    credential = ClientSecretCredential(TENANT_ID, CLIENT_ID, CLIENT_SECRET)
    return credential.get_token(SCOPE).token


def build_reflex_entities(
    sil_workspace_id: str,
    sil_pipeline_id: str,
    domain_workspace_id: str,
    domain_pipeline_id: str,
    tenant_id: str,
) -> list:
    """
    Build the ReflexEntities.json array for a Job Event → Pipeline trigger.
    Adapted from the official Microsoft example for ItemJobSucceeded.
    """
    # Stable GUIDs for entities (can be regenerated if needed)
    container_id = str(uuid.uuid4())
    source_id = str(uuid.uuid4())
    event_view_id = str(uuid.uuid4())
    rule_id = str(uuid.uuid4())
    action_id = str(uuid.uuid4())

    entities = [
        # 1. Container
        {
            "uniqueIdentifier": container_id,
            "type": "container-v1",
            "payload": {
                "name": "SIL Daily Success",
                "type": "rthSubscriptions",
            },
        },
        # 2. Real-Time Hub source (Job Events on SIL Daily pipeline)
        {
            "uniqueIdentifier": source_id,
            "type": "realTimeHubSource-v1",
            "payload": {
                "name": "SIL Daily JobSucceeded",
                "connection": {
                    "scope": "Artifact",
                    "tenantId": tenant_id,
                    "workspaceId": sil_workspace_id,
                    "artifactId": sil_pipeline_id,
                    "eventGroupType": "Microsoft.Fabric.JobEvents",
                },
                "filterSettings": {
                    "eventTypes": [
                        {"name": "Microsoft.Fabric.JobEvents.ItemJobSucceeded"}
                    ],
                    "filters": [],
                },
                "parentContainer": {"targetUniqueIdentifier": container_id},
            },
        },
        # 3. Event view
        {
            "uniqueIdentifier": event_view_id,
            "type": "timeSeriesView-v1",
            "payload": {
                "name": "SIL Daily Succeeded Event",
                "parentContainer": {"targetUniqueIdentifier": container_id},
                "definition": {
                    "type": "Event",
                    "instance": json.dumps(
                        {
                            "templateId": "SourceEvent",
                            "templateVersion": "1.2.4",
                            "steps": [
                                {
                                    "name": "SourceEventStep",
                                    "id": str(uuid.uuid4()),
                                    "rows": [
                                        {
                                            "name": "SourceSelector",
                                            "kind": "SourceReference",
                                            "arguments": [
                                                {
                                                    "name": "entityId",
                                                    "type": "string",
                                                    "value": source_id,
                                                }
                                            ],
                                        }
                                    ],
                                }
                            ],
                        }
                    ),
                },
            },
        },
        # 4. Rule (On every event → invoke pipeline)
        {
            "uniqueIdentifier": rule_id,
            "type": "timeSeriesView-v1",
            "payload": {
                "name": "Trigger domain pipeline on SIL success",
                "parentContainer": {"targetUniqueIdentifier": container_id},
                "definition": {
                    "type": "Rule",
                    "instance": json.dumps(
                        {
                            "templateId": "EventTrigger",
                            "templateVersion": "1.2.4",
                            "steps": [
                                {
                                    "name": "FieldsDefaultsStep",
                                    "id": str(uuid.uuid4()),
                                    "rows": [
                                        {
                                            "name": "EventSelector",
                                            "kind": "Event",
                                            "arguments": [
                                                {
                                                    "name": "event",
                                                    "type": "complex",
                                                    "kind": "EventReference",
                                                    "arguments": [
                                                        {
                                                            "name": "entityId",
                                                            "type": "string",
                                                            "value": event_view_id,
                                                        }
                                                    ],
                                                }
                                            ],
                                        }
                                    ],
                                },
                                {
                                    "name": "EventDetectStep",
                                    "id": str(uuid.uuid4()),
                                    "rows": [
                                        {
                                            "name": "OnEveryValue",
                                            "kind": "OnEveryValue",
                                            "arguments": [],
                                        }
                                    ],
                                },
                                {
                                    "name": "ActStep",
                                    "id": str(uuid.uuid4()),
                                    "rows": [
                                        {
                                            "name": "FabricItemBinding",
                                            "kind": "FabricItemInvocation",
                                            "arguments": [
                                                {
                                                    "name": "workspaceId",
                                                    "type": "string",
                                                    "value": domain_workspace_id,
                                                },
                                                {
                                                    "name": "itemId",
                                                    "type": "string",
                                                    "value": domain_pipeline_id,
                                                },
                                                {
                                                    "name": "itemType",
                                                    "type": "string",
                                                    "value": "Pipeline",
                                                },
                                                {
                                                    "name": "jobType",
                                                    "type": "string",
                                                    "value": "Pipeline",
                                                },
                                                {
                                                    "name": "fabricJobConnectionDocumentId",
                                                    "type": "string",
                                                    "value": action_id,
                                                },
                                                {
                                                    "name": "additionalInformation",
                                                    "type": "array",
                                                    "values": [],
                                                },
                                                {
                                                    "name": "parameters",
                                                    "type": "array",
                                                    "values": [],
                                                },
                                            ],
                                        }
                                    ],
                                },
                            ],
                        }
                    ),
                    "settings": {
                        "shouldRun": True,
                        "shouldApplyRuleOnUpdate": False,
                    },
                },
            },
        },
        # 5. Fabric item action (the pipeline to run)
        {
            "uniqueIdentifier": action_id,
            "type": "fabricItemAction-v1",
            "payload": {
                "name": "Run domain pipeline",
                "fabricItem": {
                    "itemId": domain_pipeline_id,
                    "workspaceId": domain_workspace_id,
                    "itemType": "Pipeline",
                },
                "jobType": "Pipeline",
                "parentContainer": {"targetUniqueIdentifier": container_id},
            },
        },
    ]
    return entities


def create_activator(
    token: str,
    target_workspace_id: str,
    display_name: str,
    entities: list,
) -> dict:
    """Create a Reflex (Activator) item in the target workspace."""
    entities_json = json.dumps(entities, separators=(",", ":"))
    payload_b64 = base64.b64encode(entities_json.encode("utf-8")).decode("utf-8")

    body = {
        "displayName": display_name,
        "description": "Auto-created: triggers on SIL Daily JobSucceeded",
        "type": "Reflex",
        "definition": {
            "parts": [
                {
                    "path": "ReflexEntities.json",
                    "payload": payload_b64,
                    "payloadType": "InlineBase64",
                }
            ]
        },
    }

    url = f"{FABRIC_API}/workspaces/{target_workspace_id}/items"
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }

    resp = requests.post(url, headers=headers, json=body, timeout=60)
    if resp.status_code not in (200, 201, 202):
        raise RuntimeError(
            f"Failed to create Activator '{display_name}' in {target_workspace_id}: "
            f"{resp.status_code} {resp.text}"
        )
    return resp.json()


def load_domains(path: str) -> list:
    if not os.path.exists(path):
        raise FileNotFoundError(f"Domain config not found: {path}")
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def main():
    if not all([SIL_WORKSPACE_ID, SIL_PIPELINE_ID, TENANT_ID]):
        raise ValueError(
            "Set SIL_WORKSPACE_ID, SIL_PIPELINE_ID, and TENANT_ID"
        )

    token = get_token()
    domains = load_domains(DOMAIN_CONFIG_PATH)

    results = []
    for domain in domains:
        name = domain.get("activatorName") or f"{domain['domain']}_SIL_Daily_Success"
        print(f"Creating Activator '{name}' in workspace {domain['workspaceId']}...")

        entities = build_reflex_entities(
            sil_workspace_id=SIL_WORKSPACE_ID,
            sil_pipeline_id=SIL_PIPELINE_ID,
            domain_workspace_id=domain["workspaceId"],
            domain_pipeline_id=domain["pipelineId"],
            tenant_id=TENANT_ID,
        )

        result = create_activator(
            token=token,
            target_workspace_id=domain["workspaceId"],
            display_name=name,
            entities=entities,
        )
        results.append({"domain": domain["domain"], "activatorId": result.get("id"), "name": name})
        print(f"  Created: {result.get('id')}")

    print("\nSummary:")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
