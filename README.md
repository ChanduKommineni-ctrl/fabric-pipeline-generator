# Fabric Pipeline Generator

A Python browser app that turns user instructions and work tickets into Microsoft Fabric DataPipeline items through a staged, human-approved workflow. It calls a model deployed in Microsoft Foundry and keeps Fabric Core and Microsoft Data Factory MCP as separate servers.

## Architecture

- **Streamlit** provides a browser chat interface and final approval gate.
- **Microsoft Agent Framework for Python** connects a Python coordinator and its planner, Fabric discovery, designer, validator, creator, and read-back subagents to the deployed Foundry model.
- **Fabric Core MCP** provides live workspace/item discovery and generic item creation and definition operations.
- **Microsoft Data Factory MCP** runs as a separate local stdio server with `--pipeline` enabled. The app uses it for an explicit, user-initiated pipeline run and status check.
- **Azure CLI** supplies delegated tokens for local Foundry and Fabric development.

The user starts with a ticket or request in chat. The **Clarification agent** first checks for essential user decisions; if the target workspace is missing or ambiguous, it lists workspace names for the user to choose and pauses before planning or design. It does not inspect capacity, permissions, or item definitions at this stage. Other missing user decisions are asked together; discoverable Fabric facts are left for the discovery phase. Once the request is clear, the coordinator runs planning, read-only Fabric discovery, design, and validation automatically. Each agent receives up to the 12 most recent chat turns (capped at 8,000 characters) for resolving references and prior requirements; current instructions and the approved proposal remain authoritative. The coordinator can ask the designer to correct issues and revalidate before showing one consolidated proposal. Clarifications can be answered in the same conversation. The user reviews the proposal and can approve with the button or an explicit chat reply such as “go ahead”; creation starts only after that approval. The creator and read-back validator receive the complete live Fabric Core tool catalog; the discovery agent is instructed to use read-only tools. Python builds and Base64-encodes approved multi-cell notebook definitions, including default-lakehouse IDs when requested, and dynamic pipeline definitions with multiple activity types and dependencies. Notebook read-back reports verify the saved cells and lakehouse binding; pipeline creation stops if an approved binding cannot be confirmed. Helpers also poll Fabric long-running operations and retrieve their results. Data Factory MCP is started separately and its live catalog is checked before the agent receives it. The sidebar provides a read-only catalog/authentication check and a separate sign-in action. An explicit chat request to run a named pipeline is routed to Data Factory MCP; the app never runs a pipeline automatically after creation.

Ticket intake is separate from the workflow: the current UI is the intake path, and a future scheduled Azure DevOps integration can submit tickets marked Ready into the same coordinator and pause at the same approval gate.

The app exposes the complete live Fabric Core MCP tool catalog without an application-level tool allow-list. This includes workspace, item, folder, permissions, capacity, and OneLake operations. Fabric Core exposes generic `create_item` and `update_item_definition` operations, and Fabric REST supports `DataPipeline` as an item type with a definition. The live MCP tool catalog and schemas remain authoritative. Data Factory MCP remains a separate process and adds pipeline run and run-status tools when started with `--pipeline`.

Pipeline execution is a separate user action through Data Factory MCP. The user must explicitly ask to run a named pipeline in chat; the agent then runs only that pipeline and checks its status. Pipeline execution and schedules require a Fabric workspace assigned to supported capacity.

See [the agent architecture diagram](docs/agent-architecture.md) for the workflow, approval boundary, MCP responsibilities, and future Azure DevOps intake path.

## Setup

Prerequisites: Python 3.11+, `uv`, .NET 10 SDK, the Microsoft.DataFactory.MCP .NET tool, a Microsoft Foundry project with a deployed model, and access to a Fabric workspace with the required permissions/capacity.

1. Install the Data Factory MCP server globally:

   ```powershell
   dotnet tool install --global Microsoft.DataFactory.MCP
   ```

   If it is already installed, update it with `dotnet tool update --global Microsoft.DataFactory.MCP`. Confirm the tool command is on `PATH` and the pipeline feature is enabled by the app's `--pipeline` argument.
2. Install Python dependencies with `uv sync`. If uv's default cache is locked or inaccessible, use a workspace-local cache:

   ```powershell
   uv --cache-dir .uv-cache sync
   ```

3. Copy `.env.example` to `.env` and set `FOUNDRY_PROJECT_ENDPOINT` and `FOUNDRY_MODEL`. The default Data Factory command is `DataFactory.MCP.exe --pipeline`; set `DATAFACTORY_MCP_COMMAND` and `DATAFACTORY_MCP_ARGS` if your installation uses a different command.
4. For local development, set `AZURE_AUTH_MODE=azure_cli` and sign in with `az login` for Foundry and Fabric Core.
5. Start the browser app:

   ```powershell
   uv --cache-dir .uv-cache run streamlit run app.py
   ```

   `uv run --no-sync` skips dependency installation; use it only after the environment already has the project dependencies.
6. Paste a ticket or describe a Fabric task. The coordinator prepares the plan, checks relevant Fabric details, designs, and validates automatically. Review the consolidated proposal and select **Approve and create in Fabric** to authorize its listed operations. If the coordinator reports a genuine unresolved choice, answer that question and it will prepare an updated proposal.
7. Select **Check Data Factory MCP** to inspect the live tool catalog and authentication status without signing in. Select **Connect / sign in to Data Factory MCP** if you want to authenticate. Data Factory MCP manages its own authentication separately from the app's Azure CLI credential. To run a pipeline, explicitly ask to run its name in the chat after it has been created.

Never commit `.env` or put secrets in tickets or pipeline definitions. Use existing Fabric connections for data-source credentials.

## Deployment identity

The app uses one Entra identity for both Foundry model calls and Fabric Core MCP calls. `AZURE_AUTH_MODE` selects it explicitly:

- **`managed_identity` (recommended on Azure):** enable a system-assigned identity on the host, or set `AZURE_CLIENT_ID` for a user-assigned identity. No client secret is needed.
- **`service_principal`:** set `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, and `AZURE_CLIENT_SECRET` in the host's secret/environment configuration. Do not commit the secret or store it in source control; prefer a managed identity when the host supports one.
- **`azure_cli`:** for local development only; requires `az login`.

For service principals and managed identities, a Fabric administrator must enable the tenant setting **Service principals can use Fabric APIs**, and the identity must have the required workspace permissions. Grant the identity appropriate access to the Foundry project/model as well. Fabric checks token scopes and the identity's resource permissions on each tool call; the required tenant setting and workspace access are described in Microsoft's [Fabric Core authentication guide](https://learn.microsoft.com/en-us/rest/api/fabric/articles/mcp-servers/core-remote/permissions-core-mcp-server).

Data Factory MCP runs as a separate .NET process with its own authentication state. Use **Connect Data Factory MCP** to check its status and start interactive sign-in. For unattended deployment, configure the Data Factory MCP server's service-principal authentication separately using its supported authentication flow and a secret manager.

## Troubleshooting

- If the Foundry call fails, check the project endpoint/deployment name in `.env` and confirm the selected identity is authorized for the Foundry project.
- If Fabric Core returns an authorization error, verify the selected identity's Fabric workspace permissions and required API scopes. For `azure_cli`, check the signed-in account with `az account show`.
- If Data Factory MCP fails to start, confirm .NET 10+ and the `DataFactory.MCP.exe` command are available. If the server starts but pipeline tools are missing, confirm `DATAFACTORY_MCP_ARGS=--pipeline`.
- If Data Factory MCP reports unauthenticated, use **Connect Data Factory MCP** and complete its browser/device-code flow. This sign-in is separate from `az login`.
- An `MCPDeprecationWarning` about `ping` comes from the Agent Framework/MCP compatibility liveness check. It is separate from model authorization and does not by itself mean the Fabric Core connection failed.

## Files

- `app.py` — Streamlit UI, Foundry model client, Fabric Core HTTP MCP, and Data Factory stdio MCP connections.
- `.env.example` — local configuration template.
- `.github/agents/fabric-pipeline-generator.agent.md` — optional Copilot agent reference.
- `.vscode/mcp.json` — Fabric Core and Data Factory MCP server configuration for VS Code.

## References checked

- [Foundry model provider for Microsoft Agent Framework](https://learn.microsoft.com/en-us/agent-framework/integrations/by-component/model-providers/microsoft-foundry)
- [Agent Framework local MCP tools](https://learn.microsoft.com/en-us/agent-framework/agents/tools/local-mcp-tools)
- [Fabric Core MCP setup](https://learn.microsoft.com/en-us/rest/api/fabric/articles/mcp-servers/core-remote/get-started-core)
- [Fabric Core MCP tool catalog](https://learn.microsoft.com/en-us/rest/api/fabric/articles/mcp-servers/core-remote/tools-core-mcp-server)
- [Fabric Core item creation](https://learn.microsoft.com/en-us/rest/api/fabric/core/items/create-item)
- [Fabric long-running operations](https://learn.microsoft.com/en-us/rest/api/fabric/articles/long-running-operation)
- [Fabric notebook definition format](https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/notebook-definition)
- [DataPipeline definition format](https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/datapipeline-definition)
- [Manage Fabric pipelines with Data Factory MCP](https://learn.microsoft.com/en-us/fabric/data-factory/pipelines-manage-vs-code)
