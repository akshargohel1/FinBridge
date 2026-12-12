# FinBridge: Governed Event-Driven & Agentic AI Middleware (.NET 10 + Kafka + MCP)

**FinBridge** is a complete, runnable enterprise reference architecture demonstrating how legacy ERP systems synchronize financial records with **Microsoft Dynamics** via **Apache Kafka**, while exposing zero-trust diagnostic tools to **Claude AI** through a custom **C# Model Context Protocol (MCP) Server**.

## Architecture Overview

```text
[FinBridge.Simulator (Legacy ERP)]
        │  1. Saves invoice + outbox event in one transaction
        ▼
[PostgreSQL Source Invoices + Outbox]
        │  2. Outbox relay publishes after commit
        ▼
  [Apache Kafka]  ──(Poison / Failed Events)──▶ [finance.invoices.dlq]
        │
        ▼  3. Idempotent .NET 10 Consumer validates & syncs
[FinBridge.SyncWorker] ──▶ [Mock Microsoft Dynamics API]
        │
        ▼  4. Persists ledger state, idempotency keys & discrepancies
[PostgreSQL Ledger]
        ▲
        │  4. Read-only, RBAC-secured MCP Tools + Audit Trail
[FinBridge.McpServer (.NET 10)] ◀──(HTTP / JSON-RPC)──▶ [Claude Desktop / AI Client]
```

## Solution Projects
1. **`FinBridge.Contracts`**: Shared event schemas (`InvoiceCreatedEvent`), DTOs, and Kafka topic constants.
2. **`FinBridge.SyncWorker`**: Hosts the Kafka outbox relay and background invoice consumer, implementing **idempotency checks**, business rule validation, simulated Microsoft Dynamics API synchronization, and **Dead Letter Queue (DLQ)** routing.
3. **`FinBridge.McpServer`**: ASP.NET Core MCP Server built with the official `ModelContextProtocol.AspNetCore` SDK, enforcing **RBAC role checks** (`FinanceAuditor`) and **PostgreSQL audit logging** on every AI tool invocation.
4. **`FinBridge.Simulator`**: CLI tool that saves sample ERP invoices and their Kafka events atomically to PostgreSQL using the transactional outbox, including intentional edge cases (negative amounts, unknown customer codes, and duplicate event IDs).

## Quick Start in VS Code

### Prerequisites
- [.NET 10 SDK](https://dotnet.microsoft.com/download)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/)

### Step 1: Start Kafka, Kafka UI, and PostgreSQL
Set the same local-only password and connection string in each terminal you use to run FinBridge. These values are supplied at runtime and are not stored in the repository:
```bash
export FINBRIDGE_POSTGRES_PASSWORD='choose-a-local-password'
export ConnectionStrings__LedgerDb="Host=localhost;Port=5432;Database=finbridge_ledger;Username=finbridge;Password=$FINBRIDGE_POSTGRES_PASSWORD"
```

Then start the services:
```bash
docker-compose up -d
```
- **Kafka UI** is available at `http://localhost:8080`
- **PostgreSQL** automatically initializes all ledger and audit tables via `init.sql`.
- If PostgreSQL already has a data volume, apply the idempotent schema updates with `docker compose exec -T postgres psql -U finbridge -d finbridge_ledger < init.sql`.

### Step 2: Build the Solution
```bash
dotnet build FinBridge.sln
```

### Run the Tests
```bash
dotnet test FinBridge.sln
```
The unit tests run without external services. Integration tests start disposable Kafka and PostgreSQL containers and require Docker Desktop. They also verify that source invoices and outbox records commit atomically and that the outbox relay publishes events.

### Step 3: Run the Kafka Sync Worker (Terminal 1)
In this terminal, set the same two environment variables shown in Step 1 before starting the worker.
```bash
dotnet run --project src/FinBridge.SyncWorker
```

### Step 4: Run the C# MCP Server (Terminal 2)
In this terminal, set the same two environment variables shown in Step 1 before starting the server.
```bash
dotnet run --project src/FinBridge.McpServer
```
The MCP endpoint runs at `http://localhost:5050/mcp`.

### Step 5: Save Sample ERP Invoices (Terminal 3)

In this terminal, set the same `ConnectionStrings__LedgerDb` environment variable from Step 1 before starting the simulator. The simulator writes the source invoice and outbox event in one transaction. The SyncWorker relay publishes committed outbox events to Kafka.
```bash
dotnet run --project src/FinBridge.Simulator
```
Watch Terminal 1 process valid invoices into the ledger, skip duplicate event IDs, and route invalid records to `finance.invoices.dlq`.

### Step 6: Connect Claude Desktop to Your C# MCP Server
Add this to your `claude_desktop_config.json`:
```json
{
  "mcpServers": {
    "finbridge-reconciliation": {
      "command": "npx",
      "args": [
        "-y",
        "mcp-remote",
        "http://localhost:5050/mcp",
        "--header",
        "X-Demo-User: akshar.gohel",
        "--header",
        "X-Demo-Role: FinanceAuditor"
      ]
    }
  }
}
```
Ask Claude:
> *"Check our finance sync pipeline for any failed or mismatched invoices, explain why they failed, and summarize the recent audit log."*
