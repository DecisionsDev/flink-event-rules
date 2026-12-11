# Agent Pattern Design

Authoritative reference for the Agent pattern used by Event Rule: how `agents.json` is
structured (agents plus use-case metadata) and how it drives execution inside the Apache Flink
job and the BFF/dashboard.

> For step-by-step tutorials, see [`../TUTORIAL.md`](../TUTORIAL.md).
> For chaining, multi-input, parallel-processing, and other non-core patterns, see
> [`ADVANCED_PATTERNS.md`](ADVANCED_PATTERNS.md).

## Table of Contents

1. [Overview](#1-overview)
2. [Conceptual Model](#2-conceptual-model)
3. [`agents.json` — Agent Descriptor Schema](#3-agentsjson--agent-descriptor-schema)
4. [`agents.json` — Use-Case Properties](#4-agentsjson--use-case-properties)
5. [How the Job and the BFF Use `agents.json`](#5-how-the-job-and-the-bff-use-agentsjson)
6. [State Management](#6-state-management)
7. [Rule Execution Context](#7-rule-execution-context)
   - 7.1 [The `entityField` Contract — Input and Output](#71-the-entityfield-contract--input-and-output)
   - 7.2 [The `outbounds` Contract — Data Model JSON Names](#72-the-outbounds-contract--data-model-json-names)
   - 7.3 [Decision Service Design Guide](#73-decision-service-design-guide)
   - 7.4 [Scheduling](#74-scheduling)
   - 7.5 [Enrichment Mechanisms](#75-enrichment-mechanisms)
   - 7.6 [Reference-Data Enrichment](#76-reference-data-enrichment)
   - 7.7 [SQL-Based Enrichment](#77-sql-based-enrichment) (DataStream runtime only)
8. [Flink DAG Architecture](#8-flink-dag-architecture)
9. [Agent Descriptor Field Reference](#9-agent-descriptor-field-reference)
10. [Best Practices](#10-best-practices)
11. [Further Reading](#11-further-reading)

---

## 1. Overview

Event Rule processes Kafka event streams through **Agents**: stateful Flink processing units
configured entirely by JSON, with no application code required per use case. A single descriptor
file drives everything:

| Part of `agents.json`                                  | Consumed by        | Purpose                                                                          |
|---------------------------------------------------------|--------------------|-----------------------------------------------------------------------------------|
| `agents[]`                                              | Flink (backend)    | Defines the Agents: subscriptions, state, ruleset wiring, and outputs            |
| Top-level properties (`name`, `topics[]`, …) | BFF (frontend API), Flink | Use-case metadata: how the dashboard names and labels the inbound topics, and per-topic source idleness |

The file lives under `samples/<use-case>/agents.json`. See
[`samples/banking-fraud-agent/`](../samples/banking-fraud-agent/) for a complete working example.

## 2. Conceptual Model

### Agent

An **Agent** is a stateful processing unit that:

- Subscribes to one or more event types, each on a single Kafka topic
- Maintains state for a specific entity type (account, customer, product, etc.), keyed by an
  extracted entity ID
- Keeps a bounded event history per subscription, governed by a configurable *horizon*
- Applies a ruleset (an IBM Decision Intelligence archive) to process events with full context
- Generates outbound events, routed to designated Kafka topics by event type

### Event Rule

An **Event Rule** is a business rule, authored in IBM Decision Designer, that decides what to do
with an event given everything the Agent already knows about the related entity. Rules are
packaged into a Decision Service Archive (a `.jar`) referenced by `agents.json`. The Agent itself
is a neutral execution engine — it does not interpret rule logic, it only builds the input context
and applies the archive.

---

## 3. `agents.json` — Agent Descriptor Schema

`agents.json` is a JSON document (either a bare array of agents or an object with a top-level
`agents` array) consumed by `AgentBasedDataStreamJob`, the Flink entry point. It defines one or
more Agents.

> **Note:** The abbreviated example below uses generic field names (`$.accountId`,
> `account-updates`) to illustrate the schema shape. The canonical banking fraud reference
> implementation uses `$.accountNumber` and topic `agent-account-events`. Refer to
> [`../samples/banking-fraud-agent/agents.json`](../samples/banking-fraud-agent/agents.json) for
> the real field names.

The `operation` field is **required** on every subscription. It names the IBM Decision
Intelligence operation that processes events of that type. Use an **empty string** (`""`) when an
event should be added to the Agent's history for context but must not trigger any rule-engine
processing (see *Subscribe-for-context pattern* below).

```json
{
  "agents": [
    {
      "agentId": "fraud-detection-agent",
      "name": "Fraud Detection Agent",
      "entityType": "account",
      "entityKeyExtractor": "$.accountId",
      "subscriptions": [
        {
          "eventType": "transaction",
          "topic": "transactions",
          "operation": "EvaluateTransaction",
          "horizon": {
            "type": "hybrid",
            "countLimit": 100,
            "timeLimit": "24h",
            "description": "Keep last 100 transactions or 24 hours"
          }
        },
        {
          "eventType": "account-update",
          "topic": "account-updates",
          "operation": "",
          "horizon": {
            "type": "count",
            "value": 1,
            "description": "Keep only latest account update (context only — no processing)"
          }
        }
      ],
      "ruleset": {
        "path": "/opt/rulesets/fraud-detection.jar",
        "archiveControlTopic": "agent-banking-archive-control",
        "operations": [
          {
            "operation": "EvaluateTransaction",
            "entityField": "theAccount",
            "currentEventField": "theTransaction",
            "history": [
              { "eventType": "transaction", "field": "thePastTransactions" }
            ],
            "outbounds": [
              { "field": "theFraudAlerts", "eventType": "Alert" }
            ]
          }
        ]
      },
      "outputs": [
        { "eventType": "Alert", "topic": "fraud-alerts" },
        { "eventType": "approved-transaction", "topic": "approved-transactions" }
      ],
      "stateConfig": {
        "ttl": "30d",
        "backend": "rocksdb"
      },
      "parallelism": 8
    }
  ]
}
```

### Subscription field reference

| Field            | Required | Description                                                                                                                                                                                    |
|------------------|----------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `eventType`      | yes      | Logical event-type label; used as the history-map key.                                                                                                                                       |
| `topic`          | yes      | Single Kafka topic whose events belong to this subscription.                                                                                                                                  |
| `operation`      | **yes**  | IBM Decision Intelligence operation name to invoke. Set to `""` (or any blank string) to subscribe for context only — the rule engine is **not** invoked and no output event is emitted.     |
| `horizon`        | no       | Controls how many historical events are retained per entity. Defaults to `{"type":"count","value":0}` (no history).                                                                          |
| `enrichment`     | no       | Optional reference-data enrichment steps (CSV lookups declared with the agent-level `references`) applied to events **before** they reach the Agent processor. Available in both the PTF and DataStream engines. See [§7.6](#76-reference-data-enrichment). |
| `sqlEnrichment`  | no       | Optional Flink SQL enrichment step applied to events **before** they reach the Agent processor. When set, incoming events are projected through a SQL script that can join with reference data and reshape the payload. The topic must have a `schema` entry in the top-level `topics[]`. **DataStream runtime only** (ignored by the PTF engine). See [§7.7](#77-sql-based-enrichment). When `sqlEnrichment` is set, the reference-data `enrichment` of the same subscription is ignored in the DataStream engine, see [§7.5](#75-enrichment-mechanisms). |

### Subscribe-for-context pattern

An agent may subscribe to an event type purely for context — the event must be present in
history when a subsequent event triggers processing, but its own arrival should not invoke the
rule engine. Set `"operation": ""` to achieve this:

```json
{
  "eventType": "account-created",
  "topic": "account-created-events",
  "operation": "",
  "horizon": { "type": "count", "value": 1, "description": "Keep latest account record" }
}
```

When an `account-created` event arrives:

1. The event is added to the agent's history for the `account-created` bucket.
2. Horizon eviction is applied normally.
3. The rule engine is **not** invoked.
4. No output event is emitted.

The accumulated history is then available as context when a later event (e.g. `transaction`)
arrives and triggers the configured operation.

### One operation per event type

Each operation in a Decision Service processes exactly one event type. If a Decision Service must
handle several event types, declare one subscription per event type, each with its own distinct
`operation` name. Assigning the same operation name to two subscriptions within the same agent is
invalid and is rejected at startup.

---

## 4. `agents.json` — Use-Case Properties

Besides the `agents` array, the top level of `agents.json` accepts optional **use-case
properties**. They are read by the BFF (`event-rule-frontend/bff/server.js`) to auto-discover a
use case and drive the dashboard: which topics to subscribe to, how to label them, and where to
route decisions. The job also reads `topics[].idleness` to configure the event sources.

There is no separate descriptor file: every property below lives next to `agents` in the same
`agents.json`. **All of them are optional.** When a property is missing, the BFF derives it from
the agents (see *Defaults* below).

```json
{
  "name": "Banking — Fraud Detection Agent",
  "flinkJobName": "Banking Fraud Detection Agent",
  "description": "Detect potentially fraudulent transactions.",
  "consumerGroupId": "event-rule-bff-banking-fraud-detection-agent",
  "topics": [
    { "name": "agent-transactions",   "type": "Transaction",  "label": "Transaction Events" },
    { "name": "agent-account-events", "type": "AccountEvent", "label": "Account Events", "idleness": "30s" }
  ],
  "agents": [ … ]
}
```

### Field reference

| Field                       | Required | Description                                                                                                             |
|------------------------------|----------|---------------------------------------------------------------------------------------------------------------------------|
| `name`                       | no       | Human-readable use-case name, shown in the use-case selector.                                                          |
| `description`                | no       | Short description shown on the use-case tile.                                                                          |
| `icon`                       | no       | Icon shown on the use-case tile.                                                                                       |
| `flinkJobName`               | no       | Must match the Flink job display name so the BFF can detect whether the job is running.                                |
| `consumerGroupId`            | no       | Kafka consumer group ID for this use case.                                                                             |
| `topics[].name`              | yes (if `topics` is set) | Kafka topic to consume (an inbound/input topic — mirrors a `subscriptions[].topic` in `agents`).       |
| `topics[].type`              | yes (if `topics` is set) | Logical event-type label shown in the UI and used as the WebSocket `topicType`.                        |
| `topics[].label`             | yes (if `topics` is set) | Display label in the dashboard.                                                                         |
| `topics[].idleness`          | no       | Flink watermark idleness of this topic's source, e.g. `"5mn"`. Default `1mn`. Same format as `horizon.timeLimit` (`m` = months, use `mn` for minutes). Needed so quiet topics do not hold back event-time schedule timers. Read by the job, so it requires `topics` to be declared. See [§7.4](#74-scheduling). |

### Defaults

When a use-case property is omitted, the BFF computes it from `agents` (the same computation is
applied to agents created through the wizard / REST API):

| Property          | Default                                                                                                           |
|-------------------|--------------------------------------------------------------------------------------------------------------------|
| `name`            | The agent's `name` for a single-agent use case, otherwise the title-cased use-case folder name.                    |
| `flinkJobName`    | `<use-case>-job`                                                                                                   |
| `consumerGroupId` | `event-rule-bff-<use-case>`                                                                                        |
| `topics`          | Every `subscriptions[].topic` of every agent (de-duplicated), labelled with its `eventType`.                       |

Declaring `topics` explicitly lets you set friendlier labels and the source `idleness`. When an
agent is added, replaced or removed through the BFF REST API, the declared `topics` are dropped from
the file (they would be stale) and derived again; re-add them by hand if you need custom labels or
idleness.

### Outbound topics

Outbound topics are **not declared at the top level**. The BFF always derives them from the agents
(any top-level `outboundTopics` in an older file is ignored):

| Dashboard property | Derived from                                                                                                      |
|--------------------|-------------------------------------------------------------------------------------------------------------------|
| `name`             | `outputs[].topic`, or `stateConfig.changeLogTopic`                                                                |
| `type`             | `outputs[].eventType`, or `entity-changelog` for a changelog topic (`entity-changelog-<agentId>` for the 2nd+)    |
| `label`            | `outputs[].label`, else `outputs[].description`, else `eventType`; `Entity Changelog (<entityType>)` for a changelog topic |
| `filterKey`, `filterValue`, `filterLabel` | Same-named optional properties of the `outputs[]` entry. They hide events whose `filterKey` field equals `filterValue` in the dashboard. |

A topic shared by several agents (for example a common error topic) appears once.

See [`event-rule-frontend/bff/README.md`](../event-rule-frontend/bff/README.md) for the full BFF REST API that reads
and writes this file.

---

## 5. How the Job and the BFF Use `agents.json`

```
samples/<use-case>/agents.json
├── agents[]                 ──► AgentBasedDataStreamJob (Flink) ──► reads Kafka topics, applies rules,
│                                                                    writes Kafka output topics
└── name, topics[], …        ──► BFF server.js ──► same Kafka topics (by name) ──► WebSocket ──► Dashboard
    (use-case properties)    ──► AgentBasedDataStreamJob: topics[].idleness (source idleness)
```

- `agents` is the **execution** contract: it tells Flink what to subscribe to, how much
  history to keep, which Decision Service operation to invoke, and where to publish results.
- The top-level use-case properties are the **presentation** contract: they tell the BFF/dashboard
  which of those same Kafka topics to display, and how to label them.
- Topic names declared in `topics[]` must agree with those used by the agents. The agents are
  the source of truth for what actually runs; when the use-case properties are omitted the BFF
  derives them from the agents. Outbound topics are always derived from the agents.
- A single event's journey: **Kafka → Flink Agent (`agents`-driven) → Decision Service
  archive → Kafka output topic → BFF (`topics` / `outputs`-driven) → WebSocket → Dashboard.**

---

## 6. State Management

### Entity Type

- Defines the business entity the agent manages (e.g., `account`, `customer`, `order`, `product`)
- Used as the keying strategy for Flink state partitioning
- All events for the same entity are processed by the same agent instance, ensuring consistent
  state access and updates

### Entity Key Extractor

A JSONPath expression (`entityKeyExtractor`) used to extract the entity ID from each event, e.g.:

- `$.accountId` — extract the `accountId` field
- `$.customer.customerId` — extract a nested `customerId`
- `$.order.orderId` — extract `orderId` from an `order` object

It can be set at agent level (applies to every subscription) and overridden per subscription
(`subscriptions[].entityKeyExtractor`) when topics carry the entity ID at different paths. A
subscription without its own value inherits the agent-level one; every non-`Schedule`
subscription must resolve to a value (`""` is the explicit single-partition opt-in). All
subscriptions must yield the **same entity ID** for the same real-world entity, because events
are keyed after the subscription streams are merged.

### Event History Horizon

Controls how many events are kept in history per subscription.

**Count-based:**
```json
{ "horizon": { "type": "count", "value": 100, "description": "Keep last 100 events" } }
```
Maintains a fixed-size deque; when a new event arrives and size exceeds the limit, the oldest
event is evicted. O(1) insertion and eviction.

**Time-based:**
```json
{ "horizon": { "type": "time", "timeLimit": "24h", "description": "Keep events from last 24 hours" } }
```
Supported time units: `s` (seconds), `mn` (minutes), `h` (hours), `d` (days), `m` (**months**,
30 days). Note that `m` is months, not minutes. Events older than the
horizon are evicted using the current event's timestamp as the reference.

**Hybrid:**
```json
{ "horizon": { "type": "hybrid", "countLimit": 1000, "timeLimit": "7d", "description": "Keep up to 1000 events or 7 days" } }
```
Combines both limits, preventing unbounded state growth. **Recommended for production.**

**Default:** `{"type": "count", "value": 0}` (no history retained).

### Agent State Structure

Each Agent persists one `AgentState` object per entity in Flink keyed state (RocksDB):

- **Entity data** — the mutable business object (e.g. `Account`), read/written via the
  `entityField` name configured in `ruleset.operations[]`
- **Event histories** — a map of event-type → bounded deque of historical payloads
- **Metadata** — entity ID, entity type, creation/update timestamps, event count

---

## 7. Rule Execution Context

The `generic` context format is the standard execution contract between an Agent and the Decision
Service. It is generic by design — the same signature works for any domain (banking, retail,
IoT, etc.) without modification. Domain-specific field names are exposed via aliases configured
per-operation in `ruleset.operations[]`.

| Parameter               | Type            | Direction | Description                                                                                                                                       |
|--------------------------|-----------------|-----------|-----------------------------------------------------------------------------------------------------------------------------------------------------|
| `entity`                 | Object          | Input     | Nullable correlated object (e.g. account profile). `null` for new entities. Placed in the input context under the alias from `entityField` (e.g. `"theAccount"`; `"entity"` when unset). After execution the framework reads the updated entity from the result under `outboundEntityField` if set, otherwise under `entityField`, and persists it. See [§7.1](#71-the-entityfield-contract--input-and-output). |
| `currentEvent`           | Object          | Input     | The event that triggered this processing cycle. Placed in the input context under the alias from `currentEventField` (e.g. `"theTransaction"`).  |
| `now`                    | ISO-8601 String | Input     | Timestamp of the triggering event, derived from the Kafka payload. Deterministic; checkpoint-safe.                                                |
| `processingTime`         | ISO-8601 String | Input     | Wall-clock time at which the Decision Service executes. May differ from `now` under late arrival or replay.                                       |
| `<historyField>`         | Object[]        | Input     | Per-event-type history arrays, named by `history[].field` mappings (e.g. `thePastTransactions`). Present in the input context; not read from the result. |
| `<outbounds[n].field>`   | Object[]        | Output    | Events produced by the Decision Service. The framework reads each field declared in `outbounds[].field` from the **result object** — these fields are never pre-populated in the input. Defaults to `"outputEvents"` when blank. See [§7.2](#72-the-outbounds-contract--data-model-json-names). |

**Example input context** for the banking `EvaluateTransaction` operation
(`entityField: "theAccount"`, `currentEventField: "theTransaction"`,
history mappings: `thePastTransactions`, `thePastAccountEvents`):

```json
{
  "now":                  "2025-01-15T14:22:00Z",
  "processingTime":       "2025-01-15T14:22:00.050Z",
  "theAccount":           { "accountNumber": "ACC-42", "balance": 4000.00, "status": "ACTIVE" },
  "theTransaction":       { "amount": 3500.00, "country": "Germany", "channel": "ONLINE" },
  "thePastTransactions":  [ { "amount": 200.00 } ],
  "thePastAccountEvents": []
}
```

The `theFraudAlerts` field is **not** present in the input context — it is a field in the
Decision Service result object, read by the framework after execution (see [§7.2](#72-the-outbounds-contract--data-model-json-names)).

The rule engine returns a result object. The framework reads back the entity field (updated
entity state persisted to RocksDB) and the outbound-events field (emitted to Kafka as separate
events). The Agent does not interpret the rule logic — it is a neutral execution engine.

### 7.1 The `entityField` Contract — Input and Output

Two optional properties of `ruleset.operations[]` connect the entity in the Decision Service
input with the entity in the Decision Service output:

| Property              | Direction | Role                                                                                         |
|-----------------------|-----------|-------------------------------------------------------------------------------------------------|
| `entityField`         | Input (and Output by default) | Name under which the entity is placed in the input context. Also the name read from the result unless `outboundEntityField` is set. |
| `outboundEntityField` | Output    | Optional. Name under which the Decision Service result carries the updated entity. When unset or blank, `entityField` is used. |

By default the **same field name** is used in both directions; set `outboundEntityField` when the
Decision Service data model uses a different name for the entity in its result type than in its
input.

**Input — building the context:**

Before invoking the Decision Service, `GenericContextBuilder` reads the entity object from
`AgentState.entityData` (the value persisted from the previous processing cycle, or `null` for a
new entity) and places it in the input context under the field name configured by `entityField`.
If `entityField` is unset the alias `"entity"` is used; if it is explicitly blank (`""`) no entity
is injected.

**Output — reading the result:**

After the Decision Service returns, `StatefulAgentProcessor.updateEntityState()` looks for the
entity in the result object under `outboundEntityField` when set (non-blank), otherwise under
`entityField`. If the field is present and contains a JSON object, its value replaces
`AgentState.entityData` and is persisted to RocksDB. If the field is not a JSON object it is
ignored with a warning.

If the result does not contain the entity, the runtime falls back to the field named
`entityField` in the **inbound event payload**: when that is a JSON object, it is persisted as the
new entity state. This supports context-accumulation operations whose decision output is not the
entity itself. When neither source yields an object, entity state is left unchanged.

**Example with different input and output names** — `entityField: "theCustomer"`,
`outboundEntityField: "customer"` (from the retail sample):

```json
{
  "operation": "ProcessPurchaseEvent",
  "entityField": "theCustomer",
  "outboundEntityField": "customer",
  "currentEventField": "thePurchase"
}
```

The entity is sent to the Decision Service as `theCustomer`, and the updated entity is read back
from `result["customer"]`.

**Concrete example** — `entityField: "account"` (no `outboundEntityField`, so `account` is used
in both directions):

*`agents.json` configuration:*
```json
{
  "operation": "HandleAccountEvent",
  "entityField": "account",
  "currentEventField": "accountEvent",
  "history": [
    { "eventType": "AccountEvent", "field": "pastAccountEvents" }
  ],
  "outbounds": [
    { "field": "outboundEvents", "eventType": "AccountAlert" }
  ]
}
```

*Decision Service input (assembled by the rule engine):*
```json
{
  "now": "2025-06-01T10:00:00Z",
  "processingTime": "2025-06-01T10:00:00.012Z",
  "account": {
    "accountNumber": "ACC-001",
    "balance": 8000,
    "status": "ACTIVE"
  },
  "accountEvent": {
    "accountNumber": "ACC-001",
    "type": "BALANCE_UPDATE",
    "balance": 9500
  },
  "pastAccountEvents": []
}
```

*Decision Service output — entity updated, outbound events produced:*
```json
{
  "account": {
    "accountNumber": "ACC-001",
    "balance": 9500,
    "status": "ACTIVE"
  },
  "outboundEvents": [
    {
      "alertType": "BALANCE_CHANGE",
      "previousBalance": 8000,
      "newBalance": 9500
    }
  ]
}
```

The framework reads `result["account"]` → persists updated entity state (`entityField` is used
because `outboundEntityField` is not set).
The framework reads `result["outboundEvents"]` → emits each element as an outbound Kafka event.

**Allowed return combinations:**

The Decision Service result may contain the entity, outbound events, both, or neither. All
combinations are valid:

| Result contains                                          | Entity state | Kafka output   |
|----------------------------------------------------------|--------------|----------------|
| Entity field only (`outboundEntityField` or `entityField`) | Updated    | None emitted   |
| `outbounds` fields only                                  | Unchanged¹   | Events emitted |
| Both fields                                              | Updated      | Events emitted |
| Neither field                                            | Unchanged¹   | None emitted   |

¹ Unless the inbound event payload carries a JSON object under `entityField`, in which case that
object is persisted (payload fallback described above).

---

### 7.2 The `outbounds` Contract — Data Model JSON Names

`outbounds` is a list of entries, each mapping one **result-field name** in the serialized
Decision Service result to the **event type** that will be assigned to every element emitted from
that array. An operation can declare multiple `outbounds` entries when it returns several
distinct event-type arrays in a single rule invocation.

Each `outbounds` entry has two fields:

| Field       | Description                                                                                         |
|-------------|------------------------------------------------------------------------------------------------------|
| `field`     | **JSON name** of the data-model attribute in the Decision Service result that holds the events array |
| `eventType` | Event type label assigned to every element emitted from that array                                   |

The `field` value must match the **JSON name** of the corresponding attribute — not the
attribute's display name, and not necessarily its Java property name.

#### How Decision Designer names become JSON field names

IBM Decision Designer lets you assign two distinct names to a data model attribute:

- **Display name** (or attribute name) — the human-readable label used inside Decision Designer
  (e.g. `the fraud alert`). This name is used when writing rules.
- **JSON name** — the field name that appears in the serialized JSON payload when the Decision
  Service runs. This is the name the rule engine sees when it reads the result object.

These two names are not required to be identical. When configuring `outbounds[].field`, you
must use the **JSON name**.

#### Banking sample walkthrough — `EvaluateTransaction` and `FraudAssessment`

In the banking fraud detection sample, the `EvaluateTransaction` operation returns a
`FraudAssessment` result object. Inside the `FraudAssessment` data model, there is an attribute
that holds the list of fraud alerts produced by the rules:

```
Data model attribute
  Display name:  "the fraud alert"       ← used when writing rules in Decision Designer
  JSON name:     "theFraudAlerts"        ← appears in the serialized result JSON
```

Because the JSON name is `theFraudAlerts`, the serialized `FraudAssessment` result looks like:

```json
{
  "theAccount":    { "accountNumber": "ACC-42", "balance": 3500.00, "status": "ACTIVE" },
  "theFraudAlerts": [
    {
      "alertType": "LARGE_TRANSACTION",
      "riskScore": 30,
      "decision":  "REQUIRES_VERIFICATION"
    }
  ]
}
```

The descriptor must therefore reference this JSON name in the `outbounds` array:

```json
{
  "operation":         "EvaluateTransaction",
  "entityField":       "theAccount",
  "currentEventField": "theTransaction",
  "history": [
    { "eventType": "Transaction",   "field": "thePastTransactions" },
    { "eventType": "AccountEvent",  "field": "thePastAccountEvents" }
  ],
  "outbounds": [
    { "field": "theFraudAlerts", "eventType": "Alert" }
  ]
}
```

An operation that returns two distinct event-type arrays would declare two entries:

```json
"outbounds": [
  { "field": "fraudAlerts",   "eventType": "FraudAlert" },
  { "field": "approvedTxns",  "eventType": "ApprovedTransaction" }
]
```

The complete flow for each `outbounds` entry is:

```
EvaluateTransaction(...)
       ↓ returns
FraudAssessment
       ↓ serialized JSON field (JSON name of the data-model attribute)
FraudAssessment.theFraudAlerts
       ↓ referenced by
outbounds[0].field = "theFraudAlerts"
       ↓
StatefulAgentProcessor reads result["theFraudAlerts"] and emits each element
as an outbound Kafka event with eventType = outbounds[0].eventType = "Alert"
```

`StatefulAgentProcessor.buildOutputEvents()` iterates every `outbounds` entry and performs the
lookup `ruleResult.get(entry.field)`. If the field name does not exactly match the JSON name on
the result object, the lookup returns `null`, no events are emitted for that entry, and no error
is raised. When `outbounds` is absent or empty, the processor falls back to reading a single
`"outputEvents"` array with event type `"object"`.

> **Key rule:** `outbounds[].field` must match the **JSON name** of the data-model attribute
> — the name that appears in the serialized result, not the display name used inside
> Decision Designer and not a Java property name derived from it.

---

### 7.3 Decision Service Design Guide

This section explains how to design a Decision Service operation so that it contracts correctly
with the `agents.json` configuration.

#### What an operation receives

The Decision Service operation receives an input object assembled by `GenericContextBuilder`. For
the operation to work with the entity, it must declare an input parameter whose name matches
`entityField`. All other input fields (`currentEventField`, history arrays, `now`,
`processingTime`) follow the same aliasing pattern, using the names configured for each in
`ruleset.operations[]`.

#### What an operation must return

An operation **must** return a result object. That result may contain:

- The entity, exposed under `outboundEntityField` if configured, otherwise under the **same field
  name** as `entityField` — the framework reads this field to persist the updated entity back to
  Flink state.
- One or more outbound events arrays, each described by an `outbounds` entry — the framework
  iterates every entry, reads `result[entry.field]`, and emits each array element as a separate
  Kafka event with `eventType = entry.eventType`.
- Both of the above, for operations that both mutate the entity and emit events.
- Neither, for operations whose only effect is read-only rule evaluation with no side effects
  (though this is unusual in practice).

> **Key rule:** When the operation returns an entity, it must be exposed under the field name
> configured by `outboundEntityField` (or `entityField` when `outboundEntityField` is not set).
> When the operation emits events, each array must be under the
> field name configured in the matching `outbounds[].field` entry. Using a different name in
> either case means the framework will not find the value, and the entity state or the outbound
> events will be silently ignored.

#### How the data model connects to `agents.json`

The overall data flow from Decision Designer to the rule engine is:

```
Data model attribute
   ↓  JSON name (set in Decision Designer)
Decision Service result object field
   ↓  referenced by
agents.json ruleset.operations[] field
   ↓  used by
StatefulAgentProcessor to extract entity state and outbound events
```

| `agents.json` field                              | Decision Service equivalent                                              |
|--------------------------------------------------|---------------------------------------------------------------------------|
| `ruleset.operations[].operation`                 | Operation name in `META-INF/decisions/*.json`                             |
| `ruleset.operations[].entityField`               | JSON name of the input attribute carrying the entity (also the result attribute unless `outboundEntityField` is set) |
| `ruleset.operations[].outboundEntityField`       | JSON name of the result attribute carrying the updated entity (optional; defaults to `entityField`) |
| `ruleset.operations[].currentEventField`         | JSON name of the input attribute carrying the triggering event             |
| `ruleset.operations[].history[].field`           | JSON name of the input attribute carrying that event type's history array  |
| `ruleset.operations[].outbounds[].field`         | JSON name of the result attribute carrying one outbound events array       |
| `ruleset.operations[].outbounds[].eventType`     | Event type label assigned to each element of that array                    |

#### Banking sample walkthrough — `HandleAccountEvent`

In the banking fraud detection sample, the `HandleAccountEvent` operation is configured as:

```json
{
  "operation": "HandleAccountEvent",
  "entityField": "account",
  "currentEventField": "accountEvent",
  "history": [
    { "eventType": "AccountEvent", "field": "pastAccountEvents" }
  ]
}
```

The Decision Service operation `handleAccountEvent` is therefore designed to:

1. Receive the current `Account` entity under the input parameter named `account`.
2. Receive the triggering `AccountEvent` under the input parameter named `accountEvent`.
3. Apply rules to update the account from the event (e.g. update balance, status, profile fields).
4. Return a result object (`AccountEventProcessingResult`) that exposes the updated account under
   a JSON field also named `account`.

Here `account` is used both as the input parameter name and as the result field name because no
`outboundEntityField` is configured, so the `entityField` name applies in both directions (see
[§7.1](#71-the-entityfield-contract--input-and-output)).
This operation has no outbound events — the `outbounds` array is omitted — so the result type
need not include any events array.

For the complementary case that does emit events, see the `EvaluateTransaction` walkthrough in
[§7.2](#72-the-outbounds-contract--data-model-json-names): its result type
(`FraudAssessment`) exposes the entity under `theAccount` (`entityField`, also used for the result) and the alerts under
`theFraudAlerts` (`outbounds[0].field`).

#### Checklist for a correctly designed Decision Service operation

- [ ] The operation name matches `ruleset.operations[].operation` exactly (case-sensitive).
- [ ] The entity input parameter JSON name matches `entityField`.
- [ ] If the operation can modify the entity, the result object's JSON field name for the entity
      matches `outboundEntityField` (or `entityField` when `outboundEntityField` is not set).
- [ ] If the operation emits events, each array's JSON field name matches the corresponding
      `outbounds[].field` entry (use the JSON name from the data model, not the display name).
- [ ] Each element of every outbound events array is a plain object matching the schema expected
      by downstream consumers of the corresponding `outbounds[].eventType`.
- [ ] If the operation does not emit events, omit `outbounds` (or set it to `[]`) in `agents.json`
      and the result type need not include any events array.

---

### 7.4 Scheduling

A rule can ask the Agent to be woken up later for the current entity. The rule returns a list of
**`ScheduleRequest`** objects; when a requested time is reached, the Agent injects a **`Schedule`**
event for the same entity and runs the matching operation. Use it for reminders, timeouts,
follow-ups, and expiry checks.

#### Data model

The Decision Service data model must contain these two types.

`ScheduleRequest` — returned by a rule:

| Field         | Type   | Description                                                                                       |
|---------------|--------|-----------------------------------------------------------------------------------------------------|
| `id`          | String | Identifier, unique per entity. Required for `START`, `UPDATE` and `CANCEL`.                       |
| `description` | String | Free text, handed back unchanged in the `Schedule` event.                                         |
| `timepoint`   | String | ISO-8601 UTC date-time, e.g. `2026-10-18T23:29:16Z`. Required for `START` and `UPDATE`.           |
| `status`      | String | `START`, `UPDATE`, `CANCEL` or `CANCELALL`.                                                       |

`Schedule` — the event received when a schedule fires:

| Field         | Type   | Description                                                                                       |
|---------------|--------|-----------------------------------------------------------------------------------------------------|
| `timestamp`   | String | The timer timestamp, ISO-8601 UTC, e.g. `2026-10-18T23:29:16Z`.                                   |
| `id`          | String | Id of the `ScheduleRequest` that fired.                                                            |
| `description` | String | Description of the `ScheduleRequest` that fired.                                                   |

#### Configuration

Scheduling is wired in `agents.json` with two additions. Neither exists unless you add it, so
existing agents are unaffected.

```json
{
  "subscriptions": [
    { "eventType": "Order", "topic": "orders", "operation": "HandleOrder",
      "horizon": { "type": "count", "value": 10 } },
    { "eventType": "Schedule", "operation": "HandleSchedule" }
  ],
  "ruleset": {
    "operations": [
      {
        "operation": "HandleOrder",
        "entityField": "order",
        "currentEventField": "orderEvent",
        "scheduleRequestsField": "scheduleRequests"
      },
      {
        "operation": "HandleSchedule",
        "entityField": "order",
        "currentEventField": "schedule"
      }
    ]
  }
}
```

- `ruleset.operations[].scheduleRequestsField` names the attribute of the operation's result that
  holds the `ScheduleRequest` list. Any operation may return schedule requests, including the
  operation that processes `Schedule` events (to re-arm a timer).
- The `Schedule` subscription declares **no `topic` and no `horizon`**. No Kafka source is created
  for it; the events are produced by the Agent itself. Its `operation` names the decision
  operation that processes the schedule. Specifying a `topic` on it is rejected at startup.

A decision operation such as `HandleSchedule` receives the `Schedule` event under
`currentEventField` and the entity under `entityField`, like any other operation, and can update
the entity, emit outbound events, or return further `ScheduleRequest` objects.

#### Changelog

When the agent has a `stateConfig.changeLogTopic`, schedule request changes are published on that
topic next to the entity snapshots. The envelope `eventType` is `entity-changelog`, the Kafka key is the
entity id, and the payload carries a `scheduleRequest` object instead of an `entity`:

```json
{ "entityId": "A1", "entityType": "Order", "timestamp": 1760830156000,
  "scheduleRequest": { "id": "reminder-1", "timepoint": "2026-10-18T23:29:16Z", "status": "START" } }
```

| `scheduleRequest.status` | Published when                                                                                  |
|--------------------------|-------------------------------------------------------------------------------------------------|
| `START`                  | A schedule is created. `timepoint` is the new time.                                             |
| `UPDATE`                 | An existing schedule is moved. `timepoint` is the new time.                                     |
| `CANCEL`                 | A schedule is removed by `CANCEL`, `CANCELALL` or an entity reset (one event per schedule). `timepoint` is the time it had. |
| `FIRED`                  | The schedule fired and its `Schedule` event is about to be processed. `timepoint` is the fired time; `timestamp` is the same time. |

`UPDATE` or `CANCEL` of an unknown id is ignored and not published. Consumers tell a schedule
request change from an entity snapshot by the presence of `scheduleRequest` (versus `entity`).

#### Part 1 — handling `ScheduleRequest` results

After the rule engine returns, `StatefulAgentProcessor` reads `scheduleRequestsField` from the result and
processes each request in order. Invalid requests (unknown status, missing `id` for `START`, `UPDATE` or
`CANCEL`, missing or unparsable `timepoint` for `START` or `UPDATE`, non-string `description`) are logged at
`WARN` and skipped; they never fail the event.

| Status      | Behaviour                                                                                                                       |
|-------------|-----------------------------------------------------------------------------------------------------------------------------------|
| `START`     | Registers a Flink **event-time** timer at `timepoint` for the current entity. If a request with the same `id` exists, it is cancelled first and replaced. |
| `UPDATE`    | Updates the timepoint (and description if provided) of an existing schedule with that `id`, cancelling the timer at the previous timepoint and scheduling a new timer for the new timepoint. If no schedule with that `id` exists, it is ignored. |
| `CANCEL`    | If a request with that `id` exists for the entity, it is removed; otherwise nothing happens.                                    |
| `CANCELALL` | Removes every schedule requests registered for the current entity.                                                                        |

#### Part 2 — firing

When Flink calls `onTimer()` for an event-time timer, the Agent takes every `ScheduleRequest`
registered at that timestamp, removes it from state, builds a `Schedule` event for each one
(`timestamp` is the timestamp passed to `onTimer()`; `id` and `description` come from the request)
and calls `processElement()` with it. From there the event follows the normal path: operation
lookup through the `Schedule` subscription, rule execution, state update, output emission, and
any new `ScheduleRequest`s.

#### Watermarks and idleness

Event-time timers fire only when the operator's watermark passes the timepoint. The watermark is
the minimum over all inputs, so an input that never advances (a quiet topic) would hold timers
back indefinitely. Each Kafka source therefore marks itself **idle** after a period without
events, letting the watermark advance with the other inputs. The archive-control broadcast input is
always idle.

The idleness is set per topic in the top-level `topics[]` of `agents.json`, default **1 minute**:

```json
"topics": [
  { "name": "orders",  "type": "Order",  "label": "Orders",  "idleness": "5mn" },
  { "name": "returns", "type": "Return", "label": "Returns" }
]
```

The format is the same as `horizon.timeLimit`: `s`, `mn`, `h`, `d`. Note that `m` means
**months**, so one minute is `1mn`, not `1m`. A missing `topics` section or `idleness` falls back
to the default; an invalid or non-positive value fails startup.

Because event time comes from the event timestamps, a timer fires when events (on any non-idle
input) carry the watermark past its timepoint. A schedule set far in the future therefore fires
when the stream's event time reaches it, not when the wall clock does.

To make schedules more efficient, each time an event is received, the agent processor checks if some overdue timer should be triggered. If some are found, they fire immediately, anticipating the watermark. 

#### State and timer semantics

- Requests are kept in keyed state, per entity: by `id`, and by timepoint.
- Several requests may share a timepoint. They share one Flink timer. The timer is deleted
  (`deleteEventTimeTimer`) **only when no request is left at that timepoint**, whether through
  `CANCEL`, replacement by a `START` with a new timepoint, `CANCELALL`, or firing.
- A fired request is removed from state, so it fires once.
- An entity reset (the BFF reset sentinel) also cancels all schedules of that entity.
- The existing **processing-time** timer that enforces the event horizon is unchanged. The two
  timers are told apart by their time domain in `onTimer()`.

#### Checklist

- [ ] The data model has `ScheduleRequest` and `Schedule` types, with the JSON names above.
- [ ] The operation result exposes the request list under the name set in `scheduleRequestsField`.
- [ ] `agents.json` has a `Schedule` subscription with an `operation` and no `topic`.
- [ ] A decision operation for that name exists and is declared in `ruleset.operations[]`.
- [ ] `timepoint` values are UTC, in the `2026-10-18T23:29:16Z` form.
- [ ] Topics that can stay quiet have a suitable `idleness` in the top-level `topics[]` of `agents.json`.

---

### 7.5 Enrichment Mechanisms

An agent can enrich the events it receives (per subscription) and the events it publishes (per
output) with reference data. Two mechanisms exist, declared with different properties in
`agents.json`:

| | Reference-data enrichment ([§7.6](#76-reference-data-enrichment)) | SQL enrichment ([§7.7](#77-sql-based-enrichment)) |
|---|---|---|
| Declared with | `references` (agent level) + `enrichment` (subscription / output) | `sqlEnrichment` (subscription / output) |
| Data sources | CSV files | Anything Flink SQL can read (CSV, JDBC, …) |
| Logic | Declarative lookup steps (JSONPath) | Free-form Flink SQL script |
| **PTF engine** | applied (`EVENT_ENRICH` scalar function; open source Flink and Confluent Cloud) | **not available** (ignored with a warning) |
| **DataStream engine** | applied (`map` operator) | applied |

> **SQL enrichment is only available when the DataStream runtime is used.** It needs the Flink
> Table API, which the PTF engine does not rely on. Under the PTF engine a `sqlEnrichment` is
> ignored and a warning is logged.

The two mechanisms are alternatives, not complements. When both are declared on the same
subscription or output:

| Declared on a subscription or an output | PTF engine | DataStream engine |
|---|---|---|
| `enrichment` only | applied | applied |
| `sqlEnrichment` only | ignored (warning) | applied |
| **both** | `enrichment` applied, `sqlEnrichment` ignored (warning) | **`sqlEnrichment` applied, `enrichment` ignored (warning)** |

In the DataStream engine `sqlEnrichment` therefore **takes precedence**: when it is declared on a
subscription or an output, that subscription's or output's `enrichment` (and nothing else) is not
taken into account. The decision is made per subscription and per output; `references` are not
affected and other subscriptions and outputs of the same agent keep their own mechanism. The
`airline-agent` sample declares both on purpose, so it uses `sqlEnrichment` in the DataStream
engine and `enrichment` in the PTF engine.

---

### 7.6 Reference-Data Enrichment

Reference-data enrichment is declared in `agents.json` with `references` and `enrichment`. It is
available in both runtimes, which share the same engine (`Enricher`) and so behave identically:

- **PTF engine**: inside the SQL pipeline, through one scalar function, `EVENT_ENRICH`. It works
  on open source Flink and on Confluent Cloud for Apache Flink.
- **DataStream engine**: through a plain `map` operator (`EnrichEnvelopeFunction`) before the
  union of the subscriptions and before each Kafka sink. It does not use the Table API.

#### Descriptor

```json
{
  "agentId": "airline-agent",
  "references": [
    { "name": "flights",    "type": "csv", "file": "samples/airline-agent/enrichment/flights.csv" },
    { "name": "roster",     "type": "csv", "file": "samples/airline-agent/enrichment/flight_passengers.csv" },
    { "name": "passengers", "type": "csv", "file": "samples/airline-agent/enrichment/passengers.csv" }
  ],
  "subscriptions": [{
    "eventType": "FlightEvent", "topic": "agent-flight-events", "operation": "ProcessFlightEvent",
    "enrichment": [
      { "reference": "flights", "key": "flightNumber", "on": "$.flightNumber",
        "when": "$[?(@.type == 'FLIGHTOPEN')]",
        "into": "$.flight", "fields": ["aircraftId", "origin", "destination"] },
      { "reference": "roster", "key": "flightNumber", "on": "$.flightNumber",
        "when": "$[?(@.type == 'FLIGHTOPEN')]",
        "into": "$.flight.passengers", "cardinality": "many",
        "fields": ["passengerId", { "checkInStatus": "check-inStatus" }, "travelClass"] },
      { "reference": "passengers", "key": "passengerId", "on": "$.passengerId",
        "into": "$.flight.passengers[*]", "fields": ["name", "loyaltyStatus"] }
    ]
  }],
  "outputs": [{
    "eventType": "PassengerNotification", "topic": "agent-passenger-notifications",
    "enrichment": [
      { "reference": "passengers", "key": "passengerId", "on": "$.passengerNumber",
        "into": "$", "fields": ["name", "loyaltyStatus", "email", "contactPreference"] }
    ]
  }]
}
```

The complete example is [`samples/airline-agent/agents.json`](../samples/airline-agent/agents.json).

#### `references`

| Property | Meaning |
|---|---|
| `name` | Unique within the agent. Used by `enrichment[].reference`. |
| `type` | `csv` (default, the only type). |
| `file` | Path of the file. Resolved from the **classpath** first, then the filesystem (as given, relative to the working directory, then to its parent). |
| `types` | Optional `{ "column": "string\|long\|double\|boolean" }`. |

The first line of the CSV holds the column names. RFC 4180 quoting, CRLF and a BOM are handled.
A column that is not listed in `types` is typed from its values: `long`/`double` when every
non-empty value is a canonical number, `boolean` for `true`/`false`, otherwise `string`. **A
column used as `key` by any step is always written as a string** (an identifier must not become a
number) unless its type is declared.

#### `enrichment` steps

| Property | Meaning |
|---|---|
| `reference` | Name of a reference. |
| `key` | Column of the reference matched against the value found by `on`. |
| `on` | JSONPath of the lookup value in the event. With a `[*]` target it is relative to each array element. |
| `when` | Optional JSONPath filter, e.g. `$[?(@.type == 'FLIGHTOPEN')]`. The step runs when it selects something. Attributes of the current node are written `@.name` (`@name` is rejected). With a `[*]` target it is evaluated on each element. |
| `into` | Where the fields are written: `$`, `$.a.b` or `$.a.b[*]` (see below). |
| `fields` | Columns to copy: `"name"`, or `{ "column": "newName" }` to rename. |
| `cardinality` | `one` or `many`. Absent: `many` when the reference has several rows for one key, else `one`. Not allowed with `$` or `[*]`. |

`into`:

- `$`: merged into the event itself.
- `$.a.b`: merged into the object `a.b` (created when absent). With `cardinality: many`, `a.b`
  becomes an **array** with one object per matching row.
- `$.a.b[*]`: merged into **every object element** of the existing array `a.b`. The array itself
  must be in the event or be created by another step.

Only these three forms are supported for `into`.

#### Where it applies

| Section | Value enriched |
|---|---|
| `subscriptions[].enrichment` | The inbound event payload, **before** the agent receives it. |
| `outputs[].enrichment` | The `payload` of the outbound event, **after** the agent produced it (the envelope is not touched). |

#### Semantics

- **Dependency order.** Steps are not necessarily run in declared order. A `[*]` step runs after
  the step that fills that array, and a step whose `on` reads below the `into` of another step
  runs after it. Otherwise declared order is kept. A cycle is rejected when the descriptor is
  validated. In the example, `roster` always runs before `passengers`, wherever they are declared.
- **No match leaves the event alone.** If the `when` does not match, the `on` value is missing,
  or the CSV has no row for the key, the step does nothing and the **next steps still run**. In a
  `[*]` step each element is handled independently: an element without a row stays un-enriched.
- **Empty cells** are not written.
- **Failures are fail-open.** A step that throws while enriching is logged and skipped; a value
  that is not valid JSON is passed through unchanged. Configuration errors (unknown reference,
  key or field column, bad path) are rejected when the descriptor is validated.
- **First row wins** for `one`; a duplicate key does not fail.

#### How it runs — PTF engine

```mermaid
flowchart LR
  K[Kafka topic] --> S["source view<br/>EVENT_FIELD(...)"]
  S --> E["EVENT_ENRICH(payload, spec)"]
  E --> I["agent_in"]
  I --> P["PTF event_rule_agent"]
  P --> O["agent_out"]
  O --> W["EVENT_ENRICH(envelope, spec)<br/>root = payload"]
  W --> T[Kafka sink]
```

`AgentSqlPipelineBuilder` turns the steps of a subscription or output into an `EnrichmentSpec`
(JSON: `root`, the references used, the steps) and passes it as a SQL literal to
`EVENT_ENRICH(json, spec)` ([`EventEnrichFunction`](../event-rule-backend/src/main/java/com/ibm/di/event/agent/ptf/EventEnrichFunction.java)).
The function is a **scalar** function: a table function would change the number of rows, and
arrays are handled inside the function by building the JSON array. All the work is done by
[`Enricher`](../event-rule-backend/src/main/java/com/ibm/di/event/agent/enrichment/Enricher.java),
which does not depend on Flink. A CSV is loaded once per JVM and indexed by key column.

The enrichment of a subscription keeps the time attribute `event_ts` untouched, so watermarks and
timers are not affected. The step order is computed at build time by `EnrichmentPlanner`.

#### How it runs — DataStream engine

```mermaid
flowchart LR
  K[Kafka source] --> M["map: EnrichEnvelopeFunction<br/>(subscription enrichment)"]
  M --> U[union] --> A[StatefulAgentProcessor]
  A --> F[filter by eventType] --> N["map: EnrichEnvelopeFunction<br/>(output enrichment)"] --> T[Kafka sink]
```

`AgentBasedDataStreamJob.wireAgent` adds one `Enrich[<agent>/<eventType>]` operator per
subscription or output with an `enrichment` **and without a `sqlEnrichment`** (when both are
declared, `sqlEnrichment` wins and the `enrichment` is ignored with a warning, see
[§7.5](#75-enrichment-mechanisms)). The operator builds its `Enricher` in `open()` from
the serialised `EnrichmentSpec`, so the CSV files are read on the task manager (they must be
reachable there, from the classpath or the filesystem). It enriches a copy of the payload and
returns a new `EventEnvelope`; the entity id, timestamp and metadata are kept, and an event that
needs no enrichment is passed on as it is. The entity id is extracted **before** enrichment, from
the raw event.

Migrating a subscription or output from `sqlEnrichment` to `enrichment` therefore means
**removing** its `sqlEnrichment` (and, if nothing else uses them, its `schema` and SQL file).

The same limits as the PTF engine apply: events received through an agent chain are not
enriched, and an output without `eventType` is not enriched (a warning is logged). The output
enrichment applies to the `payload` of the envelope written to the Kafka sink only: a chained
downstream agent receives the event as the agent produced it, not enriched.

#### Confluent Cloud

- The function is created with `CREATE FUNCTION \`EVENT_ENRICH\` AS '...EventEnrichFunction' USING JAR ...`,
  added to the generated script only when an agent uses enrichment.
- Confluent Cloud functions have **no filesystem**: the CSV files must be **bundled in the UDF
  JAR** at the path given in `file`, for instance `samples/airline-agent/enrichment/flights.csv`
  at the root of the JAR. The reference data is therefore **static per deployment**: changing a
  CSV means uploading a new artifact version and re-creating the function. Copying the CSVs into
  the JAR is not automated yet.
- The function uses no Flink class beyond the function API and has no dependency on `flink-csv`
  (the CSV reader is built in).
- Artifact size and runtime limits of Confluent Cloud UDFs have not been verified. Keep the CSVs
  small: each file is held in memory in every task.

#### Limits

- Lookups are in memory and exact-match on a single column.
- A chain of agents does not enrich the intermediate event types (a warning is logged).
- A wildcard output (no `eventType`) cannot be enriched (a warning is logged).
- Arrays inside arrays (`$.a[*].b[*]`) are not supported.

#### Tests

`event-rule-backend/src/test/java/com/ibm/di/event/agent/`:

- `enrichment/EnricherTest`: the airline scenario end to end, ordering, no match, missing
  elements, outbound merge, typing, configuration errors.
- `enrichment/ReferenceTableTest`: CSV, typing, lookup, registry, `into` grammar, planner, field
  mapping.
- `enrichment/EnrichmentValidatorTest`: descriptor validation.
- `ptf/AgentSqlPipelineBuilderTest`: `EVENT_ENRICH` in the generated SQL (both dialects).
- `datastream/EnrichEnvelopeFunctionTest`: the DataStream operator (new envelope, unchanged cases,
  a local job) and the operators `wireAgent` adds for the airline sample.
- `ptf/PtfLocalRunTest`: `EVENT_ENRICH` executed in a local Flink SQL query, and the generated
  SQL of every sample accepted by the planner.

---


### 7.7 SQL-Based Enrichment

> **DataStream runtime only.** SQL enrichment needs the Flink Table API and is only available
> when the DataStream runtime is used. The PTF engine ignores `sqlEnrichment` (with a warning);
> use [reference-data enrichment](#76-reference-data-enrichment) there. See
> [§7.5](#75-enrichment-mechanisms) for the comparison and the precedence rules.

A subscription can optionally route its incoming Kafka events through a **Flink SQL enrichment
step** before they reach the [`StatefulAgentProcessor`](../event-rule-backend/src/main/java/com/ibm/di/event/agent/datastream/StatefulAgentProcessor.java). This lets you join events against
reference data (CSV files, JDBC tables, other Flink-accessible data sources) and reshape payloads
using standard Flink SQL — all without touching the Decision Intelligence archive or writing any
Java code.

The same step can also be applied to the events an agent **emits**, per output, before they are
written to Kafka — see [Outbound enrichment](#outbound-enrichment). The sections up to that one
describe the inbound case; the script and column contracts apply to both.

#### When to use it

Use SQL enrichment when the raw Kafka event is incomplete and must be augmented with data from an
external source before your rules can act on it. Typical cases:

- A flight-open event carries only a `flightNumber`; the passenger manifest, catering counts, and
  aircraft specifications live in reference CSV files that must be joined in before the rules run.
- An order event lacks product details that need to be looked up from a static catalog file.
- A sensor reading needs geo-location data merged in before classification rules execute.

If the raw event is already self-contained, you do not need SQL enrichment.

#### How it works

When a subscription declares `sqlEnrichment`, `AgentBasedDataStreamJob` replaces the standard
Kafka-source-to-envelope path for that subscription with a Flink Table/SQL subgraph wired by
[`SqlEnrichmentRunner`](../event-rule-backend/src/main/java/com/ibm/di/event/agent/enrichment/sql/SqlEnrichmentRunner.java):

```
Kafka topic
    │  raw JSON strings
    ▼
SentinelFilterFunction
    │  ├── __eventType events (reset sentinels, etc.) → side output → bypass SQL → EventEnvelope
    │  └── normal events → continue
    ▼
JsonToRowMapper (JSON Schema → Flink Row)
    │  typed Row stream, watermarked on `timestamp` field
    ▼
StreamTableEnvironment.createTemporaryView(<inputViewName>)
    │  SQL script executed statement by statement:
    │    CREATE TABLE ...  (reference data connectors)
    │    CREATE TEMPORARY VIEW ...  (intermediate joins / aggregations)
    │    CREATE TEMPORARY VIEW <outputViewName> ...  (final enriched view)
    ▼
tableEnv.from(<outputViewName>) → toChangelogStream()
    │  changelog rows
    ▼
ChangelogDeduplicationFunction (collapses INSERT/UPDATE_AFTER pairs)
    │  deduplicated enriched rows
    ▼
Row → EventEnvelope  (reads timestamp / entity_id / payload_json columns)
    │
    ├── union with sentinel side output
    ▼
watermarked DataStream<EventEnvelope>
    │
    ▼ (normal path from here)
StatefulAgentProcessor
```

**Sentinels are bypassed.** Any event that carries a `__eventType` field (reset sentinels,
`__ENTITY_RESET__`, etc.) is detected before the SQL layer, wrapped directly into an
`EventEnvelope`, and unioned back with the SQL-enriched stream. This ensures that entity resets
work correctly even on SQL-enriched subscriptions.

<a id="sql-enrichment-configuration"></a>

#### Configuration

Add a `sqlEnrichment` object to the subscription in `agents.json` (to enrich the events an agent
emits instead, see [Outbound enrichment](#outbound-enrichment)):

```json
{
  "eventType": "FlightEvent",
  "topic": "agent-flight-events",
  "operation": "ProcessFlightEvent",
  "horizon": { "type": "time", "timeLimit": "96h" },
  "sqlEnrichment": {
    "sqlFile":        "samples/airline-agent/enrichment/enrich_flight_events.sql",
    "inputViewName":  "raw_flight_events",
    "outputViewName": "enriched_flight_events"
  }
}
```

The JSON Schema of the topic payload is used to derive the Flink Table column types. Give it
either on the subscription itself (`"schema": "…"`, which takes precedence) or as a `schema` entry
for the topic in the top-level `topics[]` of `agents.json`; one of the two is **required**:

```json
"topics": [
  {
    "name":   "agent-flight-events",
    "type":   "FlightEvent",
    "label":  "Flight Events",
    "schema": "samples/airline-agent/schemas/flight-event.schema.json"
  }
]
```

| `sqlEnrichment` field | Required | Default            | Description |
|-----------------------|----------|--------------------|-------------|
| `sqlFile`             | **yes**  | —                  | Path to the `.sql` file containing DDL statements and view definitions. Resolved against the working directory, then the classpath. |
| `inputViewName`       | no       | `"raw_events"`     | Name of the temporary view registered for the incoming stream. Reference this name in your SQL as the source of raw events. |
| `outputViewName`      | no       | `"enriched_events"` | Name of the view or table whose rows are consumed as enriched output. Must be defined by the SQL script (as the last `CREATE TEMPORARY VIEW`). |

#### The JSON Schema requirement

`JsonSchemaToFlinkConverter` reads the topic's JSON Schema (draft-07 / draft-2020-12) and derives
the Flink Table column definitions automatically. The following JSON Schema types are mapped:

| JSON Schema `type` | Flink SQL type  |
|--------------------|-----------------|
| `string`           | `STRING`        |
| `integer`          | `BIGINT`        |
| `number`           | `DOUBLE`        |
| `boolean`          | `BOOLEAN`       |
| `array`            | `ARRAY<...>`    |
| `object`           | `ROW<...>`      |
| *(unrecognised)*   | `STRING`        |

Two synthetic columns are always appended regardless of the schema:

| Column       | Type         | Purpose |
|--------------|--------------|---------|
| `raw_payload` | `STRING`    | The original unparsed JSON string. Use this in the `ELSE` branch of a `CASE WHEN` to pass events through untouched. |
| `proc_time`  | `TIMESTAMP_LTZ(3) NOT NULL` (processing time) | Available for temporal lookup joins (e.g. `FOR SYSTEM_TIME AS OF proc_time`). |

#### The SQL script contract

The SQL script is split on `;` and each statement is executed in order via
`tableEnv.executeSql()`. Comments (lines starting with `--`, and inline `--` suffixes) are
stripped before execution. The script must:

1. Declare any reference-data tables using `CREATE TABLE ... WITH ('connector' = ...)`.
2. Optionally define intermediate `CREATE TEMPORARY VIEW` helpers (aggregations, joins).
3. Define a final `CREATE TEMPORARY VIEW <outputViewName> AS SELECT ...` whose column set
   matches the output contract below.

Relative file paths inside `WITH ('path' = '...')` clauses are resolved to absolute paths at
startup using the same search order as `sqlFile` (working directory, then parent directory).

#### Output view column contract

The final view named by `outputViewName` must project exactly three columns in this order:

| Column       | Type     | Description |
|--------------|----------|-------------|
| `timestamp`  | `STRING` or `BIGINT` | Event timestamp. ISO-8601 string (e.g. `2026-10-01T20:29:16Z`) or epoch milliseconds. |
| `entity_id`  | `STRING` | Entity key for this row. When blank or `"unknown"`, the agent-level `entityKeyExtractor` is applied to `payload_json` as a fallback. |
| `payload_json` | `STRING` | The enriched event as a JSON string. This becomes the `EventEnvelope` payload passed to the rule engine. |

Use the `raw_payload` column for events that should pass through without enrichment:

```sql
CREATE TEMPORARY VIEW enriched_flight_events AS
SELECT
    r.`timestamp`  AS `timestamp`,
    r.flightNumber AS entity_id,
    CASE
        WHEN r.`type` = 'FLIGHTOPEN' THEN
            JSON_OBJECT(
                'timestamp'    VALUE r.`timestamp`,
                'flightNumber' VALUE r.flightNumber,
                'type'         VALUE r.`type`,
                'flight'       VALUE JSON_OBJECT(
                    'flightNumber' VALUE r.flightNumber,
                    'aircraftId'   VALUE spec.aircraftId,
                    -- ... more joined fields ...
                    'passengers'   VALUE pax.passengers_json
                )
            )
        ELSE
            r.raw_payload  -- non-FLIGHTOPEN events pass through unchanged
    END AS payload_json
FROM raw_flight_events AS r
LEFT JOIN csv_flights AS spec ON r.`type` = 'FLIGHTOPEN' AND r.flightNumber = spec.flightNumber
LEFT JOIN passengers_per_flight AS pax ON r.`type` = 'FLIGHTOPEN' AND r.flightNumber = pax.flightNumber;
```

> **JSON string escaping:** In Flink 2.2, `JSON_OBJECT` treats any `STRING` value as a literal
> string, even when it contains a serialised JSON array or object (e.g. the output of
> `JSON_ARRAYAGG`). `SqlEnrichmentRunner` automatically re-parses any string-valued field whose
> content starts with `[` or `{` back into a proper JSON node, so rules see a real array or object
> rather than an escaped string. No special handling is needed in the SQL script.

#### Changelog deduplication

Streaming LEFT JOINs in Flink produce **changelog rows** — `INSERT`, `UPDATE_BEFORE`, and
`UPDATE_AFTER` — as the right-side tables finish loading. `ChangelogDeduplicationFunction`
suppresses `INSERT` rows that are immediately followed by an `UPDATE_AFTER` for the same
`(timestamp, entity_id)` key, so the downstream agent processor sees each logical event exactly
once with its fully enriched content.

<a id="outbound-enrichment"></a>

#### Outbound enrichment

An **output** can run the same kind of SQL step on the events the agent emits, after the
[`StatefulAgentProcessor`](../event-rule-backend/src/main/java/com/ibm/di/event/agent/datastream/StatefulAgentProcessor.java)
and before the Kafka sink. Use it to add data the rules should not have to know about — for
example contact details looked up from a reference file, or a payload reshaped for the consumer
of the topic — without changing the Decision Service.

The step reuses the same engine, SQL script contract, output view column contract and changelog
deduplication as inbound enrichment (`SqlEnrichmentRunner.enrichStream`). Only the way the
input is built and the place in the DAG differ:

```
StatefulAgentProcessor
    │  EventEnvelope stream (all output event types)
    ▼
Filter by outputs[].eventType
    │  envelopes of this event type only
    ▼
EventEnvelope.payload → JSON string
    │
    ▼
SentinelFilterFunction  (payloads with __eventType bypass the SQL)
    │
    ▼
JsonToRowMapper (outputs[].schema)
    │  typed Row stream
    ▼
StreamTableEnvironment.createTemporaryView(<inputViewName>)
    │  SQL script executed, final view <outputViewName>
    ▼
ChangelogDeduplicationFunction
    │
    ▼
Row → EventEnvelope  (timestamp / entity_id / payload_json)
    │
    ▼
Kafka sink (outputs[].topic)
```

Add `schema` and `sqlEnrichment` to the output in `agents.json`:

```json
{
  "eventType":   "PassengerNotification",
  "topic":       "agent-passenger-notifications",
  "description": "Real-time passenger notification",
  "schema":      "samples/airline-agent/schemas/passenger-notification.schema.json",
  "sqlEnrichment": {
    "sqlFile":        "samples/airline-agent/enrichment/enrich_passenger_notifications.sql",
    "inputViewName":  "raw_passenger_notifications",
    "outputViewName": "enriched_passenger_notifications"
  }
}
```

The `sqlEnrichment` fields and their defaults are those of the
[subscription table above](#sql-enrichment-configuration). What differs from inbound enrichment:

| Aspect | Inbound (`subscriptions[]`) | Outbound (`outputs[]`) |
|--------|-----------------------------|------------------------|
| Runs | Before the agent processor | After the agent processor, before the Kafka sink |
| Input view contains | Raw Kafka events of the subscription's topic | Payloads of the events the agent emitted with this `eventType` |
| JSON Schema | `subscriptions[].schema`, else `topics[].schema` of the topic | `outputs[].schema` — **required**, there is no `topics[]` fallback |
| Entity key fallback | Subscription or agent `entityKeyExtractor` | Agent-level `entityKeyExtractor` |
| Sentinel bypass | Payloads with a `__eventType` field skip the SQL | Same |

Things to be aware of:

- **Only this output is affected.** Other outputs, the `agent-error` sink and the entity changelog
  topic are written as before. Agents chained in-process to this agent receive the events as the
  agent emitted them, **not** the enriched version; the enrichment applies to what is written to
  the Kafka topic.
- **Declare `timestamp` in the schema.** The input view is watermarked on its `timestamp` column
  (ISO-8601 string or epoch milliseconds); when it is missing or unparseable the current time is
  used. The schema is also the only source of the columns your SQL can reference, so list every
  payload field the script needs.
- **The event type is kept.** The enriched envelope keeps the output's `eventType` (unless the
  enriched payload carries its own `__eventType`) and its `sourceTopic` is the output topic. It is
  serialised by the same sink serializer as a non-enriched output.
- **Watermark idleness** of the output step is taken from the `idleness` declared in `topics[]`
  for the output's topic name, otherwise the default.
- **Each enrichment adds a Flink Table subgraph.** Add `sqlEnrichment` only to the outputs that
  need it.

#### Worked example — Airline Agent

The [`samples/airline-agent`](../samples/airline-agent/) use case demonstrates both directions.

- **Inbound:** the `FlightEvent` subscription. `FLIGHTOPEN` events are enriched with four
  reference tables (flight specs, passenger registry, flight–passenger join, and catering), while
  all other event types (`FLIGHTDELAYED`, `FLIGHTINFO`, …) pass through using `raw_payload`. The
  SQL script is
  [`samples/airline-agent/enrichment/enrich_flight_events.sql`](../samples/airline-agent/enrichment/enrich_flight_events.sql).
- **Outbound:** the `PassengerNotification` output. Each notification carries only
  `flightNumber`, `passengerNumber` and `message`; the SQL script
  [`enrich_passenger_notifications.sql`](../samples/airline-agent/enrichment/enrich_passenger_notifications.sql)
  `LEFT JOIN`s it with `passengers.csv` on `passengerNumber` and adds `name`, `loyaltyStatus`,
  `email`, `phone` and `contactPreference` before the notification is written to
  `agent-passenger-notifications`. A passenger missing from the registry still gets the
  notification, with the contact fields absent. The payload is typed by
  [`passenger-notification.schema.json`](../samples/airline-agent/schemas/passenger-notification.schema.json).

#### Checklist

**Inbound (subscription)**

- [ ] The subscription has a `schema`, or its topic has a `schema` field in the top-level `topics[]` of `agents.json`.
- [ ] The subscription's `topic` is set (a `Schedule` subscription has none and cannot be enriched).
- [ ] The `eventType` on the subscription matches the `__eventType` that will be assigned to enriched envelopes (or rely on the payload's own `__eventType` field to override it).

**Outbound (output)**

- [ ] The output has a `schema` describing the emitted payload, including its `timestamp`.
- [ ] The output's `eventType` and `topic` are set.
- [ ] The SQL script reads the emitted events from `sqlEnrichment.inputViewName` (default `raw_events`).
- [ ] Nothing downstream relies on an in-process chained agent receiving the enriched payload.

**Both**

- [ ] `sqlEnrichment.sqlFile` points to an existing `.sql` file (resolved relative to working dir).
- [ ] The SQL script defines a final view named `sqlEnrichment.outputViewName`.
- [ ] That view projects three columns in order: `timestamp`, `entity_id`, `payload_json`.
- [ ] Events that should not be enriched use `raw_payload` in the `ELSE` branch of a `CASE WHEN`.
- [ ] Reference-data file paths in `WITH ('path' = '...')` clauses are resolvable from the working directory.

---


## 8. Flink DAG Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         Kafka Topics                            │
│  [transactions] [account-events] [orders] [product-views]       │
└────────────┬────────────────┬──────────────┬────────────────────┘
             │                │              │
             ▼                ▼              ▼
    ┌────────────────┐ ┌──────────────┐ ┌──────────────┐
    │ Kafka Source 1 │ │Kafka Source 2│ │Kafka Source 3│
    └────────┬───────┘ └──────┬───────┘ └──────┬───────┘
             │                │                 │
             ▼                ▼                 ▼
    ┌─────────────────────────────────────────────────────┐
    │   Union Stream (per-agent) + optional chained edge  │
    └────────────────────┬────────────────────────────────┘
                         ▼
    ┌─────────────────────────────────────────────────────┐
    │         KeyBy Entity ID (entityKeyExtractor)        │
    └────────────────────┬────────────────────────────────┘
                         ▼
    ┌───────────────────────────────────────-----────────────────────┐
    │   StatefulAgentProcessor (KeyedBroadcastProcessFunction)       │
    │   ┌─────────────────────────────────────────────────────────┐  │
    │   │ RocksDB keyed state: entity data + history + schedules  │  │
    │   └─────────────────────────────────────────────────────────┘  │
    │   1. Load/init state        2. Fire due schedules              │
    │   3. Resolve operation      4. Evict expired events            │
    │   5. Build rule context     6. Execute rules                   │
    │   7. Update entity state    8. Emit changelog output           │
    │   9. Apply schedule reqs   10. Update event history            │
    │  11. Persist state         12. Emit output events              │
    │  13. Register cleanup timer                                    │
    └────────┬───────────────────────────────────────────────────────┘
             ▼
    ┌────────────────────────────────────────────────────┐
    │   Output Router — filter by declared outputs[]     │
    │   (optional per-output SQL enrichment, see §7.7)   │
    └─────┬──────────────┬──────────────┬────────────────┘
          ▼              ▼              ▼
    [fraud-alerts] [risk-scores] [approved-transactions]
```

Key points:

- One Kafka source per subscription (no shared global consumer).
- `StatefulAgentProcessor` connects the keyed event stream with a **broadcast stream** of
  `ArchiveControlCmd` messages, enabling live archive hot-swap without job restart. Every `LOAD` /
  `ROLLBACK` is acknowledged by each subtask on `<archiveControlTopic>-status` (`archive-status` event:
  `status` `LOADED`|`FAILED`, `requestId`, `activeVersion`, `subtask`, `parallelism`, `error`), which is how
  the dashboard learns which archive the job really runs. A failed load keeps the previous rules.
- Agent chaining (an Agent's output feeding another Agent's input, in-process) is resolved by
  `AgentChainBuilder.resolveTopology()`. Each agent is wired exactly once in a single pass;
  the chain topology (edges, entity-key normalisation, Kafka source suppression) is computed
  from descriptor metadata before any stream is created. See
  [`ADVANCED_PATTERNS.md`](ADVANCED_PATTERNS.md) for the full mechanics and examples.
- Checkpointing: `CHECKPOINT_INTERVAL_MS` env var (default `60000` ms), `EXACTLY_ONCE` mode.
- Job-level parallelism: top-level `"parallelism"` field in the descriptor, or `FLINK_PARALLELISM`.

---

## 9. Agent Descriptor Field Reference

```json
{
  "parallelism": 4,
  "agents": [
    {
      "agentId":            "my-agent",
      "name":               "My Agent (human-readable label)",
      "entityType":         "MyEntity",
      "entityKeyExtractor": "$.entityId",
      "parallelism":        0,
      "chainingEnabled":    true,
      "subscriptions": [
        {
          "eventType": "my-event",
          "topic":     "my-topic",
          "operation": "MyOperation",
          "horizon": {
            "type":        "hybrid",
            "countLimit":  100,
            "timeLimit":   "24h",
            "description": "Keep last 100 events or 24 hours"
          },
          "sqlEnrichment": {
            "sqlFile":        "samples/my-use-case/enrichment/enrich_my_events.sql",
            "inputViewName":  "raw_my_events",
            "outputViewName": "enriched_my_events"
          }
        },
        {
          "eventType": "Schedule",
          "operation": "HandleSchedule"
        }
      ],
      "ruleset": {
        "path":                "samples/my-use-case/MyService.jar",
        "archiveControlTopic": "my-archive-control",
        "operations": [
          {
            "operation":           "MyOperation",
            "entityField":         "myEntity",
            "outboundEntityField": "updatedMyEntity",
            "currentEventField":   "myEvent",
            "history": [
              { "eventType": "my-event", "field": "pastMyEvents" }
            ],
            "outbounds": [
              { "field": "myOutputEvents", "eventType": "MyOutput" }
            ],
            "scheduleRequestsField": "scheduleRequests"
          },
          {
            "operation":         "HandleSchedule",
            "entityField":       "myEntity",
            "currentEventField": "schedule"
          }
        ]
      },
      "outputs": [
        { "eventType": "MyOutput",    "topic": "output-topic", "description": "Processed output" },
        { "eventType": "agent-error", "topic": "error-topic",  "description": "Processing errors" }
      ],
      "stateConfig": {
        "ttl":                "30d",
        "backend":            "rocksdb",
        "checkpointInterval": "1m",
        "changeLogTopic":     "my-agent-entity-changelog"
      }
    }
  ]
}
```

| Field                                      | Required            | Description                                                                                     |
|--------------------------------------------|---------------------|---------------------------------------------------------------------------------------------------|
| `parallelism` (top-level)                  | No                  | Job-level Flink parallelism; overrides `FLINK_PARALLELISM` env var. Only read when the file is an object with an `agents` array (not a bare array). |
| `agentId`                                  | **Yes**             | Unique Agent identifier. Used as the Flink operator UID (`agent-processor-<agentId>`). Must be unique across all agents in the same job. |
| `name`                                     | No                  | Human-readable label for Flink operator display names and logs                                  |
| `entityType`                               | No                  | Informational entity label (e.g. `Account`, `Customer`)                                         |
| `entityKeyExtractor`                       | Conditional         | JSONPath (Jayway JsonPath) to extract the entity key from each event (e.g. `$.accountNumber`). Default for all subscriptions; required unless every subscription sets its own. |
| `parallelism` (agent-level)                | No                  | Flink task parallelism for this agent; `0` = inherit job default                                |
| `chainingEnabled`                          | No                  | Default `true`. When `false` the agent always reads from Kafka and its output is never forwarded in-process to another agent; no chain edges are created for it. See [`ADVANCED_PATTERNS.md`](ADVANCED_PATTERNS.md). |
| `subscriptions[].eventType`                | **Yes**             | Logical event-type label — used as the history-map key                                          |
| `subscriptions[].topic`                    | **Yes** (except `Schedule`) | Single Kafka topic to consume for this event type. Must be omitted on the `Schedule` subscription. |
| `subscriptions[].operation`                | **Yes**             | IBM Decision Intelligence operation name to invoke; `""` for history-only (no rule invocation)  |
| `subscriptions[].entityKeyExtractor`       | No                  | Overrides the agent-level `entityKeyExtractor` for this subscription's events. Omit to inherit. |
| `subscriptions[].horizon`                  | No                  | History retention. Defaults to `{"type":"count","value":0}` (no history retained)               |
| `subscriptions[].horizon.type`             | No                  | `count` (default), `time`, or `hybrid`                                                          |
| `subscriptions[].horizon.value`            | For `count`         | Max events to keep                                                                              |
| `subscriptions[].horizon.countLimit`       | For `hybrid`        | Max event count                                                                                 |
| `subscriptions[].horizon.timeLimit`        | For `time`/`hybrid` | Max age: number + unit `s` (seconds), `mn` (minutes), `h` (hours), `d` (days) or `m` (**months**, 30 days), e.g. `30s`, `5mn`, `24h`, `7d`, `1m` |
| `subscriptions[].horizon.description`      | No                  | Human-readable description for observability / logging                                          |
| `subscriptions[].schema`                   | No                  | Path to the JSON Schema of the subscription's topic payload. Used by `sqlEnrichment`; takes precedence over the `schema` declared for the topic in `topics[]`. Written by the Agent Wizard. |
| `subscriptions[].sqlEnrichment`            | No                  | Optional SQL enrichment step executed before the event reaches the Agent processor. Requires a JSON Schema, either `subscriptions[].schema` or a `schema` entry for the topic in `topics[]`. See [§7.7](#77-sql-based-enrichment). |
| `subscriptions[].sqlEnrichment.sqlFile`    | **Yes** (when set)  | Path to the `.sql` file. Resolved against the working directory, then the classpath. |
| `subscriptions[].sqlEnrichment.inputViewName` | No              | Temporary view name for the raw incoming stream. Default: `"raw_events"`. |
| `subscriptions[].sqlEnrichment.outputViewName` | No             | View name from which enriched rows are read. Must be defined by the SQL script. Default: `"enriched_events"`. |
| `ruleset.path`                             | **Yes**             | Path to the Decision Intelligence archive JAR                                                   |
| `ruleset.archiveControlTopic`              | No                  | Kafka topic for zero-downtime archive reload; omit to disable. Acknowledgements are published on `<topic>-status` |
| `ruleset.defaultPath`                      | No                  | Written by the dashboard's *Refresh Rules* the first time it loads another archive: the jar the use case shipped with (the previous `ruleset.path`). *Restore default* reloads it. `ruleset.path` always names the archive the job confirmed it loaded |
| `ruleset.operations[].operation`           | **Yes** (per op)    | IBM Decision Intelligence operation name this mapping applies to                                |
| `ruleset.operations[].entityField`         | No                  | Field name used for the entity in the Decision Service **input**. Also the field read from the result to persist updated entity state, unless `outboundEntityField` is set. Unset → input alias defaults to `"entity"`; blank (`""`) → no entity is injected into the input. See [§7.1](#71-the-entityfield-contract--input-and-output). |
| `ruleset.operations[].outboundEntityField` | No                  | Field name under which the Decision Service **result** carries the updated entity, when it differs from the input name (`entityField`). Unset or blank → `entityField` is used for the result too. See [§7.1](#71-the-entityfield-contract--input-and-output). |
| `ruleset.operations[].currentEventField`   | No                  | Domain-specific field name for the current event in the rule input (e.g. `"theTransaction"`). Unset → `"currentEvent"`; blank (`""`) → **spread mode**: every field of the event payload is merged directly into the root of the input context. |
| `ruleset.operations[].history[].eventType` | No                  | Event type whose history is mapped to a domain field                                            |
| `ruleset.operations[].history[].field`     | No                  | Domain field name for the per-type history array (e.g. `"thePastTransactions"`)                 |
| `ruleset.operations[].outbounds`           | No                  | List of outbound event descriptors. Each entry maps one result-field name to an event type. An operation may declare multiple entries to emit several distinct event types. Omit (or use `[]`) when the operation emits no events. See [§7.2](#72-the-outbounds-contract--data-model-json-names). |
| `ruleset.operations[].outbounds[].field`   | No                  | JSON name of the data-model attribute in the Decision Service result that carries one outbound events array. Must match the JSON name exactly (not the display name). Defaults to `"outputEvents"` when blank. |
| `ruleset.operations[].outbounds[].eventType` | No                | Event type assigned to every element emitted from that array. Defaults to `"object"` when blank. |
| `outputs[].eventType`                      | **Yes**             | Event type to route to this Kafka topic                                                         |
| `outputs[].topic`                          | **Yes**             | Kafka topic to publish matching output events to                                                |
| `outputs[].label`                          | No                  | Name of this output in the dashboard (presentation only, ignored by the job). Defaults to `description`, then to `eventType`. |
| `outputs[].description`                    | No                  | Human-readable description for logging and monitoring                                           |
| `outputs[].schema`                         | When `sqlEnrichment` is set | Path to the JSON Schema of the output event payload. Types the columns of the input view of the outbound SQL script. See [§7.7](#outbound-enrichment). |
| `outputs[].enrichment`                     | No                  | Optional reference-data enrichment steps applied to the `payload` of events of this `eventType` after the Agent processor and before the Kafka sink. Both engines. See [§7.6](#76-reference-data-enrichment). |
| `outputs[].sqlEnrichment`                  | No                  | **DataStream runtime only.** Optional SQL enrichment step applied to events of this `eventType` after the Agent processor and before the Kafka sink. Same fields as `subscriptions[].sqlEnrichment`. See [§7.7](#outbound-enrichment). |
| `stateConfig.ttl`                          | No                  | How long to retain entity state after last event (e.g. `"30d"`, `"24h"`). Default: no TTL (state retained indefinitely). |
| `stateConfig.backend`                      | No                  | Preferred state backend hint: `"rocksdb"` or `"heap"`. Informational — actual backend is determined by the Flink job configuration. |
| `stateConfig.checkpointInterval`           | No                  | Preferred checkpoint interval hint (same format as `ttl`, e.g. `"1m"`). Informational — the global `CHECKPOINT_INTERVAL_MS` env var always takes precedence. |
| `stateConfig.changeLogTopic`               | No                  | Kafka topic name for entity-state change events. When set, the Flink job publishes a side-output record to this topic every time the rule engine returns a non-null, updated entity. Each record is a JSON object: `{ "entityId": "...", "entityType": "...", "timestamp": <epoch-ms>, "entity": { ... } }`. The same topic also carries schedule request changes (`START`, `UPDATE`, `CANCEL`, `FIRED`) as `{ "entityId": "...", "entityType": "...", "timestamp": <epoch-ms>, "scheduleRequest": { "id": "...", "timepoint": "...", "status": "..." } }` (see [§7.4](#74-scheduling)). The Kafka record key is the entity ID (UTF-8). When absent or blank, no changelog is published. See [§10](#10-best-practices). |
| `ruleset.operations[].scheduleRequestsField` | No               | JSON name of the Decision Service result attribute carrying the list of `ScheduleRequest` objects returned by the rule. Omit to disable scheduling for the operation. See [§7.4](#74-scheduling). |
| `subscriptions[]` with `eventType: "Schedule"` | No             | Declares the event synthesised when a schedule fires. Must have **no** `topic` (no Kafka source is created) and needs no `horizon`. See [§7.4](#74-scheduling). |

The top-level use-case properties of `agents.json` (`name`, `topics[]`, …) are
described in [§4](#4-agentsjson--use-case-properties); they include an optional
`topics[].idleness` (duration, default `1mn`) that sets the Flink watermark idleness of that
topic's source. A JSON Schema file is required when a subscription declares `sqlEnrichment`:
either `subscriptions[].schema` or the `topics[].schema` of its topic. An output that declares
`sqlEnrichment` always needs its own `outputs[].schema`. See also [§7.4](#74-scheduling) and [§7.7](#77-sql-based-enrichment).



---

## 10. Best Practices

1. **Horizon selection** — count-based for fixed-size patterns, time-based for temporal patterns,
   hybrid for safety (prevents unbounded growth).
2. **Entity design** — choose an entity type that aligns with business logic; ensure the entity ID
   is always present in events.
3. **State management** — always configure TTL; use RocksDB for production; enable incremental
   checkpoints.
4. **Rule design** — access history efficiently, update entity state incrementally, and return the
   updated entity under the configured `entityField` so the framework persists it as new state.
5. **Testing** — test with realistic event volumes, verify horizon eviction, and test state
   recovery from checkpoints.
6. **Event type naming** — use clear, hierarchical naming (e.g. `banking.transaction.credit`).
7. **Agent granularity** — keep agents focused on single responsibilities.
8. **Error handling** — always define error output topics for failed processing.
9. **Idempotency** — design rulesets to be idempotent for exactly-once processing.
10. **Entity changelog** — add `stateConfig.changeLogTopic` to any agent whose entity state
    should be observable downstream or auditable outside of Flink. The changelog stream allows
    other systems to consume the evolving entity state without reading Flink checkpoints. Name
    the topic clearly (e.g. `<agentId>-entity-changelog`) and ensure it exists in Kafka before
    starting the job (the BFF auto-creates it when the agent is managed via the REST API).

---

## 11. Further Reading

| Document                                                                  | Contents                                                                    |
|-----------------------------------------------------------------------------|------------------------------------------------------------------------------|
| [`ADVANCED_PATTERNS.md`](ADVANCED_PATTERNS.md)                              | Agent chaining, multi-input agents, parallel processing, worked examples    |
| [`../TUTORIAL.md`](../TUTORIAL.md)                                          | Step-by-step guide to building a new use case                               |
| [`RULE_ENGINE.md`](RULE_ENGINE.md)                                          | IBM Decision Intelligence `RuleEngineRunner` internals, archive hot-swap    |
| [`../README.md`](../README.md)                                              | Project overview, quick start, architecture                                 |

