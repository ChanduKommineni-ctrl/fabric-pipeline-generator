# Fabric Pipeline Generator: Agent Architecture

This document describes the current Python/Streamlit application. The user interacts with one chat interface. A Python workflow controller invokes role-specific Foundry agents for each step; users do not need to manage the agents individually.

## End-to-end workflow

```mermaid
flowchart TD
    USER[User: pipeline request or ticket] --> UI[Streamlit chat]
    UI --> ORCH[Python workflow controller<br/>run_coordinator]

    subgraph PREP[Before a proposal is planned]
        ORCH --> CLARIFY[Clarification agent<br/>collect missing decisions first]
        CLARIFY -->|Workspace missing or ambiguous| WS[Fabric Core MCP<br/>list workspace choices only]
        WS --> CLARIFY
        CLARIFY -->|Questions remain| ASK[Ask user in chat]
        ASK --> UI
        CLARIFY -->|Required choices resolved| PLAN[Planner agent]
    end

    subgraph DESIGN[Proposal preparation]
        PLAN --> DISC[Fabric discovery agent<br/>read-only]
        DISC <--> FC[Fabric Core MCP<br/>workspace, folder, item, capacity discovery]
        DISC --> DESIGNER[Pipeline designer agent]
        DESIGNER --> CHECK[Pre-creation validator agent]
        CHECK -->|Fixable issue; revise, up to 3 rounds| DESIGNER
        CHECK -->|Pass or user decision required| COORD[Proposal coordinator agent]
    end

    COORD -->|Clarification needed| UI
    UI -->|User answer| ORCH
    COORD -->|Passing proposal| REVIEW[Show proposal in chat]
    REVIEW --> HUMAN{Human approval}
    HUMAN -->|Changes requested| UI
    HUMAN -->|Explicit approval| CREATE[Creator agent]
    CREATE <--> FC
    CREATE --> POST[Post-creation validator agent]
    POST <--> FC
    POST --> RESULT[Show created items and read-back results]

    subgraph EXEC[Separate Data Factory actions]
        UI -.->|Check MCP/auth or sign in| DFHELP[Data Factory check/auth agent]
        UI -->|Explicit request to run a pipeline| RUN[Pipeline runner agent]
        RUN <--> DFMCP[Microsoft Data Factory MCP<br/>run and status tools]
        RUN --> RUNRESULT[Show run ID and final status]
    end

    ADO[Future: scheduled Azure DevOps intake<br/>tickets marked Ready] -.->|Future request source| ORCH
```

The **Clarification agent** runs before planning and design. It gathers the currently apparent user decisions in one pass. If the workspace is missing, it may use Fabric Core only to list workspace choices, then pauses for the user's selection. It does not inspect capacity, permissions, folders, or items until the required user decisions are resolved.

Once intake is clear, planning and discovery run, then the designer and validator refine the proposal. A passing proposal is shown for approval. The creator can change Fabric only after explicit approval, and the post-creation validator reads the saved definitions back. Pipeline execution is a separate user action through Data Factory MCP; creating a pipeline never runs it automatically.

## Agent roles

| Agent role | When it runs | Tools and boundaries |
| --- | --- | --- |
| **Clarification agent** | First; repeats after the user answers a clarification | No planning or creation. May call Fabric Core `list_workspaces` to offer workspace choices. Asks for user decisions together before planning/design. |
| **Planner** | After intake is clear | No MCP tools. Summarizes approach, assumptions, and risks. |
| **Fabric discovery** | After planning | Fabric Core MCP. Resolves workspace/folder/item IDs and checks relevant existing items, capacity, and definitions. Read-only by instruction. |
| **Pipeline designer** | After discovery | No MCP tools. Produces activity and notebook designs using the request and discovery results. |
| **Pre-creation validator** | After each design; up to three design/revalidation rounds | No MCP tools. Checks IDs, dependencies, completeness, and blockers. Runtime checks are reported as follow-up. |
| **Proposal coordinator** | After validation | No MCP tools. Combines agent results into the approval proposal and preserves validator status. |
| **Creator** | Only after explicit approval | Fabric Core MCP plus Python helpers for multi-cell notebook definitions, dynamic pipeline activity graphs, and long-running operation polling. Adds approved lakehouse binding metadata to notebooks and verifies it from read-back; stops and gives manual attach steps if Fabric doesn't retain the binding. Performs only approved operations. |
| **Post-creation validator** | After creation | Fabric Core MCP. Reads items and definitions back; does not modify or run them. |
| **Data Factory check agent** | When the user selects the sidebar check action | Data Factory MCP. Checks the live tool catalog and authentication status; does not modify Fabric. |
| **Data Factory auth agent** | When the user selects the sidebar sign-in action | Data Factory MCP. Checks status and starts interactive authentication if needed. |
| **Pipeline runner** | On an explicit pipeline run request | Data Factory MCP. Resolves and runs only the requested pipeline, then checks run status. |

## Connections

- **Foundry model:** shared model endpoint used by the role-specific agents.
- **Fabric Core MCP:** workspace/item discovery and approved item definition operations.
- **Data Factory MCP:** separate stdio server for pipeline execution and run status.
- **Conversation context:** agents receive up to the 12 most recent chat turns, capped at 8,000 characters, to resolve references and retain requirements. Current instructions and the approved proposal remain authoritative.

## Future ticket intake

The dashed Azure DevOps path is not implemented yet. A future scheduled service can submit tickets marked **Ready** to the same workflow controller and stop at the same human approval gate.
