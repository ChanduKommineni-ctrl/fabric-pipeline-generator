# Fabric Pipeline Generator

A Python browser app that turns user instructions and work tickets into Microsoft Fabric DataPipeline items through a staged, human-approved workflow. It calls a model deployed in Microsoft Foundry and uses the remote Fabric Core MCP server for Fabric operations. The Data Factory MCP server has been removed from this setup.

## Architecture

- **Streamlit** provides the browser request form and final approval gate.
- **Microsoft Agent Framework for Python** connects a Python coordinator and its planner, Fabric discovery, designer, validator, creator, and read-back subagents to the deployed Foundry model.
- **Fabric Core MCP** provides live workspace/item discovery and generic item creation and definition operations.
- **Azure CLI** supplies delegated tokens for local Foundry and Fabric development.

The user starts with one ticket or request. The coordinator runs planning, read-only Fabric discovery, design, and validation automatically. It can ask the designer to correct issues and revalidate before showing one consolidated proposal. Only genuine user choices should return as clarification questions. The user reviews that proposal and approves it before the creator runs. The creator and read-back validator receive the complete live Fabric Core tool catalog; the discovery agent is instructed to use read-only tools. The creator also has a helper that polls Fabric long-running operations and retrieves their results, so dependent item creation can continue after asynchronous operations finish. Notebook definition payloads can be decoded for cell-level verification; the creator must supply approved notebook content and verify it before creating a dependent pipeline. For a simple Wait-to-Notebook pipeline, Python builds and Base64-encodes the Fabric definition, then decodes the saved definition for read-back checks.

Ticket intake is separate from the workflow: the current UI is the intake path, and a future scheduled Azure DevOps integration can submit tickets marked Ready into the same coordinator and pause at the same approval gate.

The app exposes the complete live Fabric Core MCP tool catalog without an application-level tool allow-list. This includes workspace, item, folder, permissions, capacity, and OneLake operations. Fabric Core exposes generic `create_item` and `update_item_definition` operations, and Fabric REST supports `DataPipeline` as an item type with a definition. The live MCP tool catalog and schemas remain authoritative.

This Core-only setup does not expose Data Factory-specific pipeline run or schedule operations. It creates and edits pipeline artifacts; it does not run, monitor, or schedule them.

## Setup

Prerequisites: Python 3.11+, `uv`, a Microsoft Foundry project with a deployed model, and access to a Fabric workspace with the required permissions/capacity.

1. Install Python dependencies with `uv sync`. If uv's default cache is locked or inaccessible, use a workspace-local cache:

   ```powershell
   uv --cache-dir .uv-cache sync
   ```

2. Copy `.env.example` to `.env` and set `FOUNDRY_PROJECT_ENDPOINT` and `FOUNDRY_MODEL`.
3. For local development, set `AZURE_AUTH_MODE=azure_cli` and sign in with `az login`.
4. Start the browser app:

   ```powershell
   uv --cache-dir .uv-cache run streamlit run app.py
   ```

   `uv run --no-sync` skips dependency installation; use it only after the environment already has the project dependencies.
5. Paste a ticket or describe a Fabric task. The coordinator prepares the plan, checks relevant Fabric details, designs, and validates automatically. Review the consolidated proposal and select **Approve and create in Fabric** to authorize its listed operations. If the coordinator reports a genuine unresolved choice, answer that question and it will prepare an updated proposal.

Never commit `.env` or put secrets in tickets or pipeline definitions. Use existing Fabric connections for data-source credentials.

## Deployment identity

The app uses one Entra identity for both Foundry model calls and Fabric Core MCP calls. `AZURE_AUTH_MODE` selects it explicitly:

- **`managed_identity` (recommended on Azure):** enable a system-assigned identity on the host, or set `AZURE_CLIENT_ID` for a user-assigned identity. No client secret is needed.
- **`service_principal`:** set `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, and `AZURE_CLIENT_SECRET` in the host's secret/environment configuration. Do not commit the secret or store it in source control; prefer a managed identity when the host supports one.
- **`azure_cli`:** for local development only; requires `az login`.

For service principals and managed identities, a Fabric administrator must enable the tenant setting **Service principals can use Fabric APIs**, and the identity must have the required workspace permissions. Grant the identity appropriate access to the Foundry project/model as well. Fabric checks token scopes and the identity's resource permissions on each tool call; the required tenant setting and workspace access are described in Microsoft's [Fabric Core authentication guide](https://learn.microsoft.com/en-us/rest/api/fabric/articles/mcp-servers/core-remote/permissions-core-mcp-server).

## Troubleshooting

- If the Foundry call fails, check the project endpoint/deployment name in `.env` and confirm the selected identity is authorized for the Foundry project.
- If Fabric Core returns an authorization error, verify the selected identity's Fabric workspace permissions and required API scopes. For `azure_cli`, check the signed-in account with `az account show`.
- An `MCPDeprecationWarning` about `ping` comes from the Agent Framework/MCP compatibility liveness check. It is separate from model authorization and does not by itself mean the Fabric Core connection failed.

## Files

- `app.py` — Streamlit UI, Foundry model client, and Fabric Core MCP connection.
- `.env.example` — local configuration template.
- `.github/agents/fabric-pipeline-generator.agent.md` — optional Copilot agent reference.
- `.vscode/mcp.json` — optional Fabric Core connection for inspecting the server in VS Code.

## References checked

- [Foundry model provider for Microsoft Agent Framework](https://learn.microsoft.com/en-us/agent-framework/integrations/by-component/model-providers/microsoft-foundry)
- [Agent Framework local MCP tools](https://learn.microsoft.com/en-us/agent-framework/agents/tools/local-mcp-tools)
- [Fabric Core MCP setup](https://learn.microsoft.com/en-us/rest/api/fabric/articles/mcp-servers/core-remote/get-started-core)
- [Fabric Core MCP tool catalog](https://learn.microsoft.com/en-us/rest/api/fabric/articles/mcp-servers/core-remote/tools-core-mcp-server)
- [Fabric Core item creation](https://learn.microsoft.com/en-us/rest/api/fabric/core/items/create-item)
- [Fabric long-running operations](https://learn.microsoft.com/en-us/rest/api/fabric/articles/long-running-operation)
- [Fabric notebook definition format](https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/notebook-definition)
- [DataPipeline definition format](https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/datapipeline-definition)
