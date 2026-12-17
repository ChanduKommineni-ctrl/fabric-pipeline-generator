# Fabric Pipeline Generator: Agent Architecture

This diagram describes the current Python and Streamlit application. The user sees one chat interface; the workflow invokes focused Foundry agents behind it. Azure DevOps intake is shown as a future extension.

```mermaid
flowchart TD
    U[User: pipeline request or ticket] --> UI[Streamlit chat interface]
    UI --> CO[Workflow coordinator<br/>run_coordinator]

    subgraph WF[Foundry agent workflow]
        CO --> PL[Planner<br/>turn request into a plan]
        PL --> DI[Fabric discovery agent<br/>read-only lookup]
        DI <--> FC[Fabric Core MCP<br/>workspaces, folders, items, definitions]
        DI --> DE[Pipeline designer<br/>activities, dependencies, definitions]
        DE --> VA[Pre-creation validator]
        VA -->|Needs fix; up to 3 iterations| DE
        VA -->|Pass or genuine user choice| CO2[Coordinator consolidates proposal]
    end

    CO2 -->|Needs user clarification| UI
    UI -->|Clarification| CO
    CO2 -->|Passing proposal| HUMAN{Human reviews proposal}
    HUMAN -->|Requests changes| UI
    UI -->|Updated request| CO
    HUMAN -->|Explicit approval| CREATE[Creator agent]
    CREATE <--> FC
    CREATE --> POST[Read-back validator]
    POST <--> FC
    POST --> RESULT[Show creation and validation results in chat]

    subgraph DF[Separate Data Factory MCP path]
        UI -.->|Check tools or sign in| DFHELP[Data Factory check/auth agent]
        UI -->|Explicit request to run a named pipeline| RUN[Pipeline runner agent]
        RUN <--> DFMCP[Microsoft Data Factory MCP<br/>pipeline run and status tools]
        DFMCP --> RUN
        RUN --> RUNRESULT[Show run ID and final status in chat]
    end

    ADO[Future: scheduled Azure DevOps intake<br/>tickets marked Ready] -.->|Submit request| CO
```

## Flow at a glance

1. The user submits a pipeline request in chat. The coordinator runs planning, read-only Fabric discovery, design, and pre-creation validation.
2. The validator can send fixable design issues back for revision. A genuine unresolved choice is returned to the user as a clarification.
3. When validation passes, the coordinator presents a proposal naming the target workspace/folder and the requested items. No creation happens yet.
4. The user approves the proposal in chat or with the approval button. The creator performs only the approved operations through Fabric Core MCP.
5. The read-back validator checks the created items and definitions, then reports the result in chat.
6. Pipeline execution is a separate, explicit action through Data Factory MCP. The app does not automatically run a pipeline after creating it.

## Responsibilities and boundaries

| Component | Responsibility |
| --- | --- |
| Streamlit chat | Request intake, clarifications, proposal review, approval, and result display |
| Planner / designer / validators | Prepare and check a concrete pipeline proposal; they do not create Fabric items |
| Fabric discovery agent | Resolve workspace, folder, item IDs, and relevant Fabric facts using read-only Fabric Core tools |
| Creator agent | Carry out the operations listed in the approved proposal using Fabric Core tools |
| Post-creation validator | Read created items back and compare them with the approved design |
| Data Factory check/auth agent | Inspect Data Factory MCP availability/authentication or start its sign-in flow |
| Pipeline runner agent | Run only a user-requested pipeline and poll its run status through Data Factory MCP |

Fabric Core and Data Factory MCP are separate connections. Fabric Core is used for discovery and item definitions; Data Factory MCP is used for pipeline execution and run status. A successful read-back validates the saved definition, while runtime execution is verified only by a separate pipeline run.

## Future ticket automation

The dashed Azure DevOps path is not implemented in the current interface. A future scheduled intake can submit tickets marked **Ready** to the same coordinator and pause at the same human approval gate before any Fabric creation.
