/*
 *
 *   Copyright IBM Corp. 2026
 *
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 *
 */
const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const { Kafka, Partitioners } = require('kafkajs');
const cors = require('cors');
const syncFs = require('fs');
const fs = require('fs').promises;
const path = require('path');
const crypto = require('crypto');
const multer = require('multer');

const app = express();

// ── CORS ─────────────────────────────────────────────────────────────────────
// Restrict allowed origins to the values declared in ALLOWED_ORIGINS (comma-
// separated list).  Defaults to the local Vite dev server when unset so that
// development still works without extra configuration.
// Never use the open wildcard in production — the BFF exposes destructive
// mutation endpoints (create/stop/delete agents, purge Kafka topics).
const ALLOWED_ORIGINS = process.env.ALLOWED_ORIGINS
  ? process.env.ALLOWED_ORIGINS.split(',').map(o => o.trim()).filter(Boolean)
  : ['http://localhost:3010'];

app.use(cors({
  origin: (origin, callback) => {
    // Allow requests with no Origin header (e.g. same-host fetches, Postman, curl)
    if (!origin) return callback(null, true);
    if (ALLOWED_ORIGINS.includes(origin)) return callback(null, true);
    callback(new Error(`CORS: origin '${origin}' not allowed`));
  },
  methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
  allowedHeaders: ['Content-Type', 'Authorization'],
}));

app.use(express.json({ limit: '512kb' }));

const server = http.createServer(app);

// ── WebSocket push server ─────────────────────────────────────────────────────
// Clients connect to ws://<host>/ws and send:
//   { type: 'subscribe', useCase: '<id>' }
// The server then pushes:
//   { type: 'events', useCase: '<id>', data: { [topicName]: Array<event> } }
// whenever new Kafka messages arrive for that use-case.
// A 'pong' message is sent in response to any 'ping' to keep the connection alive.
const wss = new WebSocketServer({ server, path: '/ws' });

// Map<useCase, Set<WebSocket>> — tracks which sockets are subscribed to each use-case
const wsSubscriptions = new Map();

wss.on('connection', (ws) => {
  let subscribedUseCase = null;

  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (msg.type === 'subscribe' && msg.useCase) {
        // Unsubscribe from any previous use-case
        if (subscribedUseCase && wsSubscriptions.has(subscribedUseCase)) {
          wsSubscriptions.get(subscribedUseCase).delete(ws);
        }
        subscribedUseCase = msg.useCase;
        if (!wsSubscriptions.has(subscribedUseCase)) {
          wsSubscriptions.set(subscribedUseCase, new Set());
        }
        wsSubscriptions.get(subscribedUseCase).add(ws);

        // Start the Kafka consumer for this use-case (idempotent — safe to call multiple times).
        // Without this, the consumer would only be started by the HTTP-poll fallback path
        // (GET /api/use-cases/:useCase/events), meaning events published while a WebSocket
        // client is connected would never be stored or broadcast.
        ensureConsumerForUseCase(subscribedUseCase)
          .then(async () => {
            // Send the current event snapshot immediately so the client does not have to wait
            // for the next Kafka message before seeing already-stored events.
            const descriptor = await getUseCaseDescriptor(subscribedUseCase).catch(() => null);
            if (!descriptor) return;
            const useCaseStore = eventStore.get(subscribedUseCase) || new Map();
            const data = {};
            for (const t of descriptor.topics ?? []) {
              data[t.name] = useCaseStore.get(t.name) || [];
            }
            for (const ot of descriptor.outboundTopics ?? []) {
              if (ot.name) data[ot.name] = useCaseStore.get(ot.name) || [];
            }
            if (ws.readyState === ws.OPEN) {
              ws.send(JSON.stringify({ type: 'events', useCase: subscribedUseCase, data }));
            }
          })
          .catch(err => console.error(`[ws] Failed to start consumer for '${subscribedUseCase}':`, err.message));
      } else if (msg.type === 'ping') {
        ws.send(JSON.stringify({ type: 'pong' }));
      }
    } catch { /* ignore malformed frames */ }
  });

  ws.on('close', () => {
    if (subscribedUseCase && wsSubscriptions.has(subscribedUseCase)) {
      wsSubscriptions.get(subscribedUseCase).delete(ws);
    }
  });
});

/**
 * Broadcasts the current event snapshot for a use-case to all subscribed WebSocket clients.
 * Called by the Kafka consumer each time a new event is stored.
 * Silently drops dead connections (readyState !== OPEN).
 */
function broadcastEvents(useCase, descriptor) {
  const subs = wsSubscriptions.get(useCase);
  if (!subs || subs.size === 0) return;

  const useCaseStore = eventStore.get(useCase) || new Map();
  const data = {};
  if (descriptor) {
    for (const t of descriptor.topics ?? []) {
      data[t.name] = useCaseStore.get(t.name) || [];
    }
    for (const ot of descriptor.outboundTopics ?? []) {
      if (ot.name) data[ot.name] = useCaseStore.get(ot.name) || [];
    }
  }
  const payload = JSON.stringify({ type: 'events', useCase, data });

  for (const ws of subs) {
    if (ws.readyState === ws.OPEN) {
      ws.send(payload);
    } else {
      subs.delete(ws); // prune stale connection
    }
  }
}

// Configuration
const KAFKA_BROKER = process.env.KAFKA_BOOTSTRAP_SERVERS || 'localhost:9092';
const PORT = process.env.PORT || 8080;
const SAMPLES_DIR = process.env.SAMPLES_DIR || path.join(__dirname, '../../samples');
const FLINK_URL   = process.env.FLINK_URL || null; // e.g. http://jobmanager:8081
// After a PTF job reaches RUNNING, the Kafka source subtasks still need time to
// join the consumer group, complete partition assignment, and start polling.
// This mirrors the STARTUP_WAIT variable in launch-demo-scenario-ptf.sh (default 5s).
const PTF_STARTUP_WAIT_MS = parseInt(process.env.PTF_STARTUP_WAIT_MS || '5000', 10);

// ── Path-traversal guard ──────────────────────────────────────────────────────
// All file operations that accept user-supplied identifiers must resolve their
// final path through safeJoin() to guarantee they stay within SAMPLES_DIR.
// This prevents directory-traversal attacks even if isValidAgentId() somehow
// allows a character sequence that resolves outside the base directory.
function safeJoin(...parts) {
  const resolved = path.resolve(...parts);
  const base     = path.resolve(SAMPLES_DIR);
  if (!resolved.startsWith(base + path.sep) && resolved !== base) {
    throw Object.assign(new Error(`Path traversal detected: '${resolved}' is outside SAMPLES_DIR`), { code: 'ETRAVERSAL' });
  }
  return resolved;
}

// ── DI Runtime configuration ─────────────────────────────────────────────────
// DI_RUNTIMES is a JSON array of runtime objects:
//   [{ "id": "di-prod", "name": "DI Production", "url": "https://di.example.com",
//      "username": "...", "apiKey": "...", "token": "..." }]
// Authentication can use either `token` (Bearer authorization) or `username` + `apiKey` (ZenApiKey).
// When omitted the env var defaults to an empty array (no runtimes configured).
// IMPORTANT: credentials are intentionally never logged — only id/name/url are
// emitted in warning messages to avoid leaking secrets to stdout/log aggregators.

// Detect if running inside a Docker/container environment.
// When inside a container, loopback addresses (localhost/127.0.0.1/::1) in DI_RUNTIMES
// point to the container itself, so we rewrite them to host.docker.internal to reach
// services running on the host machine. Outside Docker, loopback addresses are preserved.
const isInsideDocker = () => {
  if (process.env.IN_DOCKER === 'true' || process.env.RUNNING_IN_DOCKER === 'true') return true;
  try {
    return syncFs.existsSync('/.dockerenv');
  } catch {
    return false;
  }
};

function resolveDiRuntimes(raw, inDocker = false) {
  if (!raw || !raw.trim()) return [];
  try {
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) {
      // Log structure error without echoing the raw value (may contain passwords)
      console.warn('[ads] DI_RUNTIMES must be a JSON array — ignoring');
      return [];
    }
    return parsed
      .filter(r => r && typeof r.id === 'string' && typeof r.url === 'string')
      .map(r => {
        if (inDocker) {
          try {
            const parsedUrl = new URL(r.url);
            if (['localhost', '127.0.0.1', '::1', '[::1]'].includes(parsedUrl.hostname)) {
              parsedUrl.hostname = 'host.docker.internal';
              return { ...r, url: parsedUrl.toString().replace(/\/$/, '') };
            }
          } catch {
            // Keep original url if invalid URL format
          }
        }
        return r;
      });
  } catch (e) {
    // Do NOT log `e.message` here — it may contain portions of the raw JSON including credentials
    console.warn('[ads] Failed to parse DI_RUNTIMES JSON (check for syntax errors)');
    return [];
  }
}

const DI_RUNTIMES = resolveDiRuntimes(process.env.DI_RUNTIMES, isInsideDocker());

// Fat JAR path — explicit env var wins (Docker mount); otherwise auto-resolved from the
// local build output so local-dev works without any extra env configuration.
const JAR_PATH = (() => {
  if (process.env.JAR_PATH) return process.env.JAR_PATH;
  const targetDir = path.join(__dirname, '../../event-rule-backend/target');
  try {
    const entries = require('fs').readdirSync(targetDir);
    const jar = entries.find(f => /^event-rule-backend-.*(?<!original)\.jar$/.test(f));
    if (jar) return path.join(targetDir, jar);
  } catch { /* target dir not built yet — JAR_PATH stays null */ }
  return null;
})();

// Topic configuration applied to every topic created by this service
const TOPIC_PARTITIONS        = parseInt(process.env.TOPIC_PARTITIONS        || '3', 10);
const TOPIC_REPLICATION       = parseInt(process.env.TOPIC_REPLICATION_FACTOR || '1', 10);

// Initialize Kafka
const kafka = new Kafka({
  clientId: 'event-rule-bff',
  brokers: [KAFKA_BROKER],
  retry: {
    initialRetryTime: 100,
    retries: 8
  }
});

// ── Shared Kafka producer ─────────────────────────────────────────────────────
// A single long-lived producer is reused across all event-injection requests.
// Creating a producer per request (connect + send + disconnect) wastes TCP
// connections and is slow; this is connected once at startup and torn down on
// graceful server shutdown.
//
// Reconnect handling: KafkaJS fires a DISCONNECT event when the broker
// connection drops.  We listen for it to reset sharedProducerReady so the
// next send() call triggers a fresh connect() rather than failing silently
// against a stale connection.
const sharedProducer = kafka.producer({ createPartitioner: Partitioners.LegacyPartitioner });
let sharedProducerReady = false;

// Reset the ready flag whenever KafkaJS tells us the producer disconnected.
// ensureProducerConnected() will reconnect transparently on the next send.
sharedProducer.on(sharedProducer.events.DISCONNECT, () => {
  sharedProducerReady = false;
  _producerConnectPromise = null;
  console.warn('[kafka] Shared producer disconnected — will reconnect on next send');
});

// Serialises concurrent connect() calls so that two simultaneous requests that
// both observe sharedProducerReady===false cannot race into a double-connect.
let _producerConnectPromise = null;

async function ensureProducerConnected() {
  if (sharedProducerReady) return;
  if (_producerConnectPromise) return _producerConnectPromise;
  _producerConnectPromise = sharedProducer.connect()
    .then(() => {
      sharedProducerReady = true;
      _producerConnectPromise = null;
      console.log('[kafka] Shared producer connected');
    })
    .catch(err => {
      _producerConnectPromise = null;
      throw err;
    });
  return _producerConnectPromise;
}

// Maximum number of events retained per topic (ring-buffer cap)
const MAX_EVENTS_PER_TOPIC = 50;

// Monotonically incrementing sequence number for stable event card keys (M-2).
// Using a per-process counter rather than timestamps avoids key collisions for
// events that arrive within the same millisecond.
let _eventSeq = 0;
const nextSeq = () => ++_eventSeq;

// Maximum entity snapshots retained per agent in entityStateStore.
// When the cap is reached the oldest-updated entity is evicted (LRU-style).
// Override via MAX_ENTITIES_PER_AGENT env var.
const MAX_ENTITIES_PER_AGENT = parseInt(process.env.MAX_ENTITIES_PER_AGENT || '1000', 10);

// ─── Flink runtime implementation option ─────────────────────────────────────
// Controls which Flink job entry class is submitted:
//   - 'datastream' (default): com.ibm.di.event.agent.datastream.AgentBasedDataStreamJob
//   - 'ptf':                  com.ibm.di.event.agent.ptf.AgentBasedPTFJob
let flinkRuntime = (process.env.EVENT_RULE_RUNTIME || process.env.FLINK_RUNTIME || 'datastream').toLowerCase() === 'ptf'
  ? 'ptf'
  : 'datastream';

function resolveFlinkEntryClass(runtime) {
  const norm = String(runtime || flinkRuntime).trim().toLowerCase();
  return (norm === 'ptf' || norm === 'sql')
    ? 'com.ibm.di.event.agent.ptf.AgentBasedPTFJob'
    : 'com.ibm.di.event.agent.datastream.AgentBasedDataStreamJob';
}

function getFlinkRuntime() {
  return flinkRuntime;
}

function setFlinkRuntime(runtime) {
  const norm = String(runtime || '').trim().toLowerCase();
  if (norm !== 'datastream' && norm !== 'ptf') {
    throw new Error("Invalid Flink runtime: must be 'datastream' or 'ptf'");
  }
  flinkRuntime = norm;
  return flinkRuntime;
}

// Store for latest events (in-memory cache) - organized by use-case and topic
const eventStore = new Map(); // Map<useCase, Map<topicName, Array<events>>>

// ── Entity state store ────────────────────────────────────────────────────────
// Persistent map of the latest entity snapshots received from changelog topics.
// The value for a given entity is simply overwritten each time a newer changelog
// message arrives.  When an agent's entity map exceeds MAX_ENTITIES_PER_AGENT
// the oldest (by timestamp) entry is evicted to prevent unbounded memory growth.
//
// Structure: Map<useCaseId, Map<agentId, Map<entityId, snapshot>>>
//   snapshot = { entityId, entityType, agentId, entityData, timestamp }
//
// Scoped by agentId so that two agents in the same use-case that happen to share
// the same entityType string (e.g. two pipelines both processing "Account") remain
// completely independent.
const entityStateStore = new Map(); // Map<useCaseId, Map<agentId, Map<entityId, snapshot>>>

/**
 * Returns (creating if needed) the inner Map<entityId, snapshot> for a given
 * use-case + agent combination.
 */
function getEntityAgentMap(useCaseId, agentId) {
  if (!entityStateStore.has(useCaseId)) entityStateStore.set(useCaseId, new Map());
  const byAgent = entityStateStore.get(useCaseId);
  if (!byAgent.has(agentId)) byAgent.set(agentId, new Map());
  return byAgent.get(agentId);
}

/**
 * Upserts a changelog envelope into entityStateStore.
 * Keeps only the snapshot with the highest timestamp for each entityId.
 *
 * @param {string} useCaseId
 * @param {string} agentId      - owning agent (from agents.json)
 * @param {string} entityType   - e.g. "Account", "Aircraft"
 * @param {object} envelope     - raw Kafka value as parsed JSON
 *                                (EventEnvelope shape: { entityId, timestamp, payload: { entity, ... } })
 */
function upsertEntityState(useCaseId, agentId, entityType, envelope) {
  // EventEnvelope shape: { agentEventType, entityId, sourceTopic, timestamp, payload: { entityId, entityType, timestamp, entity } }
  const inner   = envelope.payload || envelope;
  const entityId = inner.entityId || envelope.entityId;
  const entity   = inner.entity;
  if (!entityId || !entity) return;

  const tsMs = typeof inner.timestamp === 'number' && inner.timestamp > 0
    ? inner.timestamp
    : (typeof envelope.timestamp === 'number' && envelope.timestamp > 0 ? envelope.timestamp : null);

  const agentMap = getEntityAgentMap(useCaseId, agentId);
  const existing = agentMap.get(entityId);

  // Replace when the incoming snapshot is newer or equal-timestamp (last-write-wins).
  // Using >= (not >) ensures that scenario replays with identical timestamps correctly
  // overwrite the previous snapshot rather than silently retaining stale state.
  if (!existing || !existing.timestamp || (tsMs !== null && tsMs >= existing.timestamp)) {
    agentMap.set(entityId, {
      entityId,
      entityType:  inner.entityType || entityType || null,
      agentId,
      entityData:  entity,
      timestamp:   tsMs,
    });

    // LRU eviction: when cap is exceeded, remove the entity with the oldest timestamp.
    if (agentMap.size > MAX_ENTITIES_PER_AGENT) {
      let oldestKey = null;
      let oldestTs  = Infinity;
      for (const [key, snap] of agentMap) {
        const t = snap.timestamp || 0;
        if (t < oldestTs) { oldestTs = t; oldestKey = key; }
      }
      if (oldestKey !== null) agentMap.delete(oldestKey);
    }
  }
}

// Active Kafka consumers by use-case — started lazily on first poll, kept alive permanently
const activeConsumers = new Map(); // Map<useCase, consumer>
const consumerInitPromises = new Map(); // Map<useCase, Promise<void>>

// ── Agent job-state registry ──────────────────────────────────────────────────
// Map<agentId, { jobId: string, startedAt: number }>
// Persisted to samples/<id>/.job-state.json so it survives BFF restarts.
const agentJobState = new Map();

async function loadAgentJobStates() {
  try {
    const entries = await fs.readdir(SAMPLES_DIR, { withFileTypes: true });
    for (const e of entries) {
      if (!e.isDirectory()) continue;
      const stateFile = path.join(SAMPLES_DIR, e.name, '.job-state.json');
      try {
        const raw = await fs.readFile(stateFile, 'utf8');
        agentJobState.set(e.name, JSON.parse(raw));
      } catch { /* no state file yet — skip */ }
    }
  } catch { /* SAMPLES_DIR not readable yet — skip */ }
}

async function persistAgentJobState(agentId, state) {
  const stateFile = safeJoin(SAMPLES_DIR, agentId, '.job-state.json');
  await fs.writeFile(stateFile, JSON.stringify(state, null, 2), 'utf8');
}

async function removeAgentJobState(agentId) {
  agentJobState.delete(agentId);
  const stateFile = safeJoin(SAMPLES_DIR, agentId, '.job-state.json');
  await fs.unlink(stateFile).catch(() => {});
  await removePtfSqlSnapshot(agentId);
}

// ── PTF SQL snapshot ──────────────────────────────────────────────────────────
// When a job is deployed on the PTF runtime, the SQL script that AgentBasedPTFJob
// builds from agents.json is generated by the BFF (print-only mode, no Kafka or
// Flink needed) and stored in samples/<id>/.ptf-sql.json next to .job-state.json.
// The snapshot is what the dashboard "SQL View" shows, so it stays correct even if
// agents.json is edited while the job keeps running.
//
//   { script, statements, dialect, generatedAt, descriptorHash, jarSize, chainingEnabled, jobId }
// `statements` is [{ kind, agentId, sql }] (kind: function|table|view|insert; agentId is null
// for statements shared by all agents).  Snapshots written before it existed lack it.
const PTF_SQL_FILE      = '.ptf-sql.json';
const PTF_SQL_MAX_BYTES = 2 * 1024 * 1024; // refuse to buffer more than 2 MiB of SQL

/**
 * Runs AgentBasedPTFJob in print-only JSON mode (PTF_PRINT_SQL=json) and resolves with the
 * generated SQL: the whole script plus the individual statements attributed to their agent.
 *
 * Same log-suppression approach as invokeArchiveSampleGenerator: Log4j2 would otherwise
 * write INFO lines to stdout, in front of the SQL.  The working directory is the parent of
 * SAMPLES_DIR so that the relative `samples/<id>/...` paths of a descriptor resolve exactly
 * as they do for the Flink job.  The environment is inherited, so CHAINING_ENABLED (which
 * changes the generated topology) must be set on the BFF as it is on the Flink containers.
 *
 * @param {string}   jarPath        path to the fat JAR
 * @param {string}   descriptorPath absolute path of the agents.json to render
 * @param {Function} [spawnFn]      injectable child_process.spawn for unit tests
 * @returns {Promise<{script: string, statements: Array<{kind: string, agentId: (string|null), sql: string}>}>}
 */
function generatePtfSql(jarPath, descriptorPath, spawnFn) {
  const spawnImpl = spawnFn || require('child_process').spawn;
  return new Promise((resolve, reject) => {
    const child = spawnImpl('java', [
      '-Dconsole.log.level=OFF',
      '-cp', jarPath,
      'com.ibm.di.event.agent.ptf.AgentBasedPTFJob',
      KAFKA_BROKER,
      descriptorPath,
    ], {
      cwd:     path.dirname(path.resolve(SAMPLES_DIR)),
      timeout: 30000,
      env: {
        ...process.env,
        PTF_PRINT_SQL:           'json',
        PTF_DIALECT:             '',      // open-source dialect: that is what the job runs
        KAFKA_BOOTSTRAP_SERVERS: KAFKA_BROKER,
        AGENT_DESCRIPTOR_PATH:   descriptorPath,
      },
    });

    let stdout = '';
    let stderr = '';
    let tooLarge = false;
    child.stdout.on('data', d => {
      stdout += d;
      if (stdout.length > PTF_SQL_MAX_BYTES && !tooLarge) {
        tooLarge = true;
        if (typeof child.kill === 'function') child.kill();
      }
    });
    child.stderr.on('data', d => { stderr += d; });

    child.on('close', (code, signal) => {
      if (tooLarge) return reject(new Error(`generated SQL exceeds ${PTF_SQL_MAX_BYTES} bytes`));
      if (code !== 0) {
        const reason = signal ? `killed by signal ${signal}` : `exit ${code}`;
        return reject(new Error(`${reason}: ${stderr.trim().slice(0, 500)}`));
      }
      if (!stdout.trim()) return reject(new Error('PTF SQL generation produced no output'));
      let parsed;
      try { parsed = JSON.parse(stdout); } catch (err) {
        return reject(new Error(`PTF SQL generation produced invalid JSON: ${err.message}`));
      }
      if (!parsed || typeof parsed.script !== 'string' || !Array.isArray(parsed.statements)) {
        return reject(new Error('PTF SQL generation produced an unexpected JSON shape'));
      }
      resolve({ script: parsed.script, statements: parsed.statements });
    });

    child.on('error', err => reject(err));
  });
}

/** Generates the PTF SQL of a use case; the result is what is stored as the snapshot. */
async function capturePtfSql(agentId) {
  if (!JAR_PATH) throw new Error('JAR_PATH is not configured — fat JAR not found');
  const descriptorPath = safeJoin(SAMPLES_DIR, agentId, 'agents.json');
  const raw    = await fs.readFile(descriptorPath, 'utf8');
  const { script, statements } = await generatePtfSql(JAR_PATH, descriptorPath);
  let jarSize = null;
  try { jarSize = require('fs').statSync(JAR_PATH).size; } catch { /* unverifiable */ }
  return {
    script,
    statements,
    dialect:         'open-source',
    generatedAt:     Date.now(),
    descriptorHash:  crypto.createHash('sha256').update(raw).digest('hex'),
    jarSize,
    // Mirrors EnvUtils.boolEnvOr: only the literal "false" disables chaining.
    chainingEnabled: String(process.env.CHAINING_ENABLED ?? '').trim().toLowerCase() !== 'false',
  };
}

async function savePtfSqlSnapshot(agentId, snapshot) {
  await fs.writeFile(safeJoin(SAMPLES_DIR, agentId, PTF_SQL_FILE), JSON.stringify(snapshot, null, 2), 'utf8');
}

async function readPtfSqlSnapshot(agentId) {
  try {
    return JSON.parse(await fs.readFile(safeJoin(SAMPLES_DIR, agentId, PTF_SQL_FILE), 'utf8'));
  } catch { return null; }
}

async function removePtfSqlSnapshot(agentId) {
  await fs.unlink(safeJoin(SAMPLES_DIR, agentId, PTF_SQL_FILE)).catch(() => {});
}

/**
 * Best-effort: generate and store the SQL snapshot of a PTF deployment.  The SQL view is
 * auxiliary, so a failure here is logged and never fails the deployment.
 */
async function snapshotPtfSql(agentId, jobId) {
  try {
    await savePtfSqlSnapshot(agentId, { ...(await capturePtfSql(agentId)), jobId });
  } catch (err) {
    console.warn(`[ptf] Could not store SQL snapshot for agentId=${agentId}: ${err.message}`);
  }
}

/**
 * ensureConsumerForUseCase
 *
 * Lazily starts the Kafka consumer + historical backfill for a use case the
 * first time it is polled.  Subsequent calls are no-ops.  The consumer is
 * kept alive for the lifetime of the BFF process — there is no per-client
 * reference counting and no stop/restart cycle, which eliminates the
 * duplicated-event bug that arose when a restarting consumer replayed
 * already-backfilled messages.
 */
async function ensureConsumerForUseCase(useCase) {
  if (activeConsumers.has(useCase)) return; // already running
  if (consumerInitPromises.has(useCase)) {
    return consumerInitPromises.get(useCase); // join in-flight initialization
  }

  const initPromise = (async () => {
    const descriptor = await getUseCaseDescriptor(useCase);
    if (!descriptor) throw new Error(`Use case '${useCase}' not found`);

    if (!eventStore.has(useCase)) {
      eventStore.set(useCase, new Map());
    }

    // Build changelog topic → { agentId, entityType } lookup for this use-case.
    // If agents.json can't be read we fall back to an empty map — no entityStateStore updates.
    let changelogTopicAgentMap = new Map(); // topicName → { agentId, entityType }
    try {
      const raw = await fs.readFile(safeJoin(SAMPLES_DIR, useCase, 'agents.json'), 'utf8');
      const agentsJson = JSON.parse(raw);
      for (const agent of (agentsJson.agents || [])) {
        const clf = agent.stateConfig?.changeLogTopic;
        if (clf && clf.trim() && agent.agentId) {
          changelogTopicAgentMap.set(clf.trim(), {
            agentId:    agent.agentId,
            entityType: agent.entityType || null,
          });
        }
      }
    } catch { /* agents.json absent or malformed — proceed without changelog upserts */ }

    await fetchHistoricalEvents(useCase, descriptor, changelogTopicAgentMap).catch(err =>
      console.warn(`[history] Backfill failed for '${useCase}' (non-fatal): ${err.message}`)
    );
    await startKafkaConsumerForUseCase(useCase, descriptor, changelogTopicAgentMap);
    // Register in activeConsumers immediately after the consumer starts, while
    // the initPromise is still in consumerInitPromises.  This closes the window
    // where a second concurrent caller could see neither map populated and spin
    // up a duplicate consumer + backfill.
    // (startKafkaConsumerForUseCase also calls activeConsumers.set, so this is
    //  an idempotent double-set — the value is identical.)
  })().finally(() => {
    consumerInitPromises.delete(useCase);
  });

  consumerInitPromises.set(useCase, initPromise);
  return initPromise;
}

// Get list of available use cases
// ─── Flink job probe ─────────────────────────────────────────────────────────
// Returns a Set of RUNNING Flink job names, or null when Flink is unreachable.
// null means "no filter" — all use cases are shown (safe fallback).

async function getRunningFlinkJobs() {
  if (!FLINK_URL) return null;
  try {
    const res = await fetch(`${FLINK_URL}/jobs/overview`, { signal: AbortSignal.timeout(3000) });
    if (!res.ok) return null;
    const { jobs } = await res.json();
    const running = jobs.filter(j => j.state === 'RUNNING');
    return {
      // Set of job names — used by UseCaseSelector Flink poll and existing descriptors
      names: new Set(running.map(j => j.name)),
      // Set of job IDs (jid) — used for exact matching of wizard-created agents
      ids:   new Set(running.map(j => j.jid)),
    };
  } catch {
    // Flink not reachable — degrade gracefully, show all tiles
    return null;
  }
}

// Backwards-compat wrapper: returns Set<name> or null (used by /api/flink/status)
async function getRunningFlinkJobNames() {
  const result = await getRunningFlinkJobs();
  return result ? result.names : null;
}

// ── Active-agent guard ────────────────────────────────────────────────────────

/**
 * Returns true when the agent identified by `id` is currently running in Flink.
 * Always returns false when Flink is unreachable so that operations are never
 * silently blocked due to infra issues.
 *
 * @param {string} id  use-case folder name / agentId
 * @returns {Promise<boolean>}
 */
async function isAgentActivelyRunning(id) {
  if (!FLINK_URL) return false;
  try {
    const stored = agentJobState.get(id);
    const overviewRes = await fetch(`${FLINK_URL}/jobs/overview`, { signal: AbortSignal.timeout(5000) });
    if (!overviewRes.ok) return false;
    const { jobs } = await overviewRes.json();
    const ACTIVE = new Set(['RUNNING', 'RESTARTING', 'CREATED', 'INITIALIZING', 'RECONCILING']);

    if (stored) {
      // Wizard-created agent: match by the exact job ID we submitted.
      return (jobs || []).some(j => j.jid === stored.jobId && ACTIVE.has(j.state));
    }
    // Agent without a stored job ID: match by the flinkJobName declared in the descriptor.
    const descriptor = await getUseCaseDescriptor(id);
    if (!descriptor?.flinkJobName) return false;
    return (jobs || []).some(j => j.name === descriptor.flinkJobName && ACTIVE.has(j.state));
  } catch {
    // Flink not reachable — do not block operations.
    return false;
  }
}

async function getUseCases() {
  try {
    const [entries, flinkRunning] = await Promise.all([
      fs.readdir(SAMPLES_DIR, { withFileTypes: true }),
      getRunningFlinkJobs(),
    ]);
    const useCases = [];
    
    for (const entry of entries) {
      if (entry.isDirectory()) {
        try {
          const descriptor = await getUseCaseDescriptor(entry.name);
          if (!descriptor) {
            // Skip directories without agents.json
            console.log(`Skipping ${entry.name}: no agents.json found`);
            continue;
          }

          // Gate: only show tile when the corresponding Flink job is RUNNING.
          // If Flink is unreachable (flinkRunning === null) show all tiles as fallback.
          if (flinkRunning !== null && descriptor.flinkJobName) {
            const stored = agentJobState.get(entry.name);
            let isRunning = false;

            if (stored) {
              // Wizard-created agent: match by the exact job ID we submitted.
              // The Flink display name is always the compiled-in DEFAULT_JOB_NAME
              // ("Agent-Based Event Processor") regardless of pipeline.name config,
              // so name-based matching never works for agent jobs.
              isRunning = flinkRunning.ids.has(stored.jobId);
            } else {
              // Static/pre-configured use case (agent-banking, agent-retail):
              // no stored job ID — match by the flinkJobName declared in agents.json.
              isRunning = flinkRunning.names.has(descriptor.flinkJobName);
            }

            if (!isRunning) continue;
          }

          useCases.push({
            id:          entry.name,
            name:        descriptor.name,
            topics:      descriptor.topics,
            // Optional display metadata — hand-authored agents.json files can set these as
            // top-level properties.
            ...(descriptor.description && { description: descriptor.description }),
            ...(descriptor.icon        && { icon:        descriptor.icon }),
          });
        } catch (err) {
          console.log(`Skipping ${entry.name}: ${err.message}`);
        }
      }
    }
    
    return useCases;
  } catch (error) {
    console.error('Error reading use cases:', error);
    return [];
  }
}

// Get the use-case descriptor (name, topics, outboundTopics, …) for a specific use case.
// It is computed from samples/<useCase>/agents.json — there is no separate descriptor file.
async function getUseCaseDescriptor(useCase) {
  try {
    const agentsPath = safeJoin(SAMPLES_DIR, useCase, 'agents.json');
    const content = await fs.readFile(agentsPath, 'utf8');
    return buildUseCaseDescriptor(useCase, JSON.parse(content));
  } catch (error) {
    if (error.code !== 'ENOENT') console.error(`Error reading agents.json for ${useCase}:`, error.message);
    return null;
  }
}

/**
 * fetchHistoricalEvents
 *
 * Reads every message currently stored in Kafka (up to MAX_EVENTS_PER_TOPIC
 * per topic type) and populates the in-memory eventStore for the given use
 * case.  Must be called BEFORE the live consumer starts so that the
 * `initial` WebSocket snapshot contains all pre-existing events.
 *
 * Strategy:
 *  1. Use the admin client to fetch the current high-water mark (end offset)
 *     for every partition of every topic.
 *  2. If all partitions are empty (high == '0') there is nothing to fetch —
 *     return immediately.
 *  3. Spin up a throwaway consumer with a unique group ID (a UUID suffix) so
 *     it never shares committed offsets with the live consumer group.
 *  4. Manually seek each partition to offset 0, consume up to the high-water
 *     mark, then stop.  Events are written into the eventStore exactly like
 *     the live consumer does (ring-buffer cap, sentinel suppression).
 *  5. Disconnect and discard the throwaway consumer — it leaves no trace in
 *     Kafka's consumer-group registry that would affect the live consumer.
 */
async function fetchHistoricalEvents(useCase, descriptor, changelogTopicAgentMap = new Map()) {
  const outboundTopics = descriptor.outboundTopics || [];
  const topicNames = [
    ...descriptor.topics.map(t => t.name),
    ...outboundTopics.filter(ot => ot.name).map(ot => ot.name),
  ];

  // Build topic → type mapping (same as the live consumer uses)
  const topicTypeMap = new Map();
  descriptor.topics.forEach(t => topicTypeMap.set(t.name, t.type));
  outboundTopics.forEach(ot => { if (ot.name) topicTypeMap.set(ot.name, ot.type); });

  // ── Step 1: fetch high-water marks via admin ──────────────────────────────
  const admin = kafka.admin();
  let offsetsByTopic; // Map<topicName, Map<partition, { low: bigint, high: bigint }>>
  try {
    await admin.connect();
    offsetsByTopic = new Map();
    for (const topic of topicNames) {
      let offsets;
      try {
        offsets = await admin.fetchTopicOffsets(topic);
      } catch (err) {
        if (isUnknownTopicError(err)) continue; // topic not yet created
        throw err;
      }
      const partMap = new Map();
      for (const { partition, low, high } of offsets) {
        partMap.set(partition, {
          low:  BigInt(low ?? '0'),
          high: BigInt(high ?? '0'),
        });
      }
      offsetsByTopic.set(topic, partMap);
    }
  } finally {
    await admin.disconnect().catch(() => {});
  }

  // If every partition has low === high (or high === 0) there are no accessible messages to replay
  const hasMessages = [...offsetsByTopic.values()].some(pm =>
    [...pm.values()].some(({ low, high }) => high > low)
  );
  if (!hasMessages) {
    console.log(`[history] No pre-existing messages for use case '${useCase}' — skipping backfill`);
    return;
  }

  // ── Step 2: create a throwaway consumer ──────────────────────────────────
  // Unique group ID → no committed offsets → safe to seek from 0
  const throwawayGroupId = `event-rule-bff-history-${useCase}-${Date.now()}`;
  const histConsumer = kafka.consumer({
    groupId: throwawayGroupId,
    sessionTimeout: 30000,
    heartbeatInterval: 3000,
    // Reading from the beginning, we want low latency — small fetch wait
    maxWaitTimeInMs: 100,
  });

  try {
    await histConsumer.connect();

    // Subscribe with fromBeginning so KafkaJS assigns all partitions
    const topicsWithMessages = [...offsetsByTopic.keys()].filter(t =>
      [...offsetsByTopic.get(t).values()].some(({ low, high }) => high > low)
    );
    await histConsumer.subscribe({ topics: topicsWithMessages, fromBeginning: true });

    const useCaseStore = eventStore.get(useCase);

    // Track partitions that still have messages to consume up to high-water mark
    const remaining = new Map(); // topic → Set<partition>
    for (const [topic, partMap] of offsetsByTopic) {
      if (!topicsWithMessages.includes(topic)) continue;
      const parts = new Set();
      for (const [partition, { low, high }] of partMap) {
        if (high > low) parts.add(partition);
      }
      if (parts.size > 0) remaining.set(topic, parts);
    }

    let totalFetched = 0;

    // Safety timeout: if the backfill promise hasn't resolved within 30 s (e.g., a consumer
    // rebalance prevents the last partition message from being delivered), resolve anyway so
    // ensureConsumerForUseCase does not hang indefinitely.
    await new Promise((resolve, reject) => {
      const safetyTimer = setTimeout(() => {
        console.warn(`[history] Backfill timed out for '${useCase}' after 30 s — resolving with partial results (${totalFetched} events fetched)`);
        resolve();
      }, 30_000);

      const resolveOnce = () => { clearTimeout(safetyTimer); resolve(); };

      // Seek every assigned partition to its low-water mark (or 0) once the consumer joins the group
      histConsumer.on(histConsumer.events.GROUP_JOIN, () => {
        for (const [topic, partMap] of offsetsByTopic) {
          for (const [partition, { low }] of partMap) {
            histConsumer.seek({ topic, partition, offset: low.toString() });
          }
        }
      });

      histConsumer.run({
        eachMessage: async ({ topic, partition, message }) => {
          try {
            const topicType = topicTypeMap.get(topic);
            if (!topicType) return;

            const msgOffset = BigInt(message.offset);
            const partOffsets = offsetsByTopic.get(topic)?.get(partition);
            const hwm = partOffsets?.high ?? 0n;

            const value = JSON.parse(message.value.toString());

            // Store the event — regardless of whether its offset is before or after
            // the HWM snapshot.  Messages at/beyond the HWM arrived after the snapshot
            // was taken but before the live consumer started; the live consumer starts
            // fromBeginning:false so it will NOT deliver them again.  Dropping them
            // here would leave the UI missing real events.
            if (value.__eventType !== '__ENTITY_RESET__') {
              if (!useCaseStore.has(topic)) useCaseStore.set(topic, []);
              const topicEvents = useCaseStore.get(topic);
              topicEvents.push({ ...value, _seq: nextSeq() });
              if (topicEvents.length > MAX_EVENTS_PER_TOPIC) {
                topicEvents.splice(0, topicEvents.length - MAX_EVENTS_PER_TOPIC);
              }
              totalFetched++;

              // Upsert entityStateStore for changelog topics
              const changelogAgent = changelogTopicAgentMap.get(topic);
              if (changelogAgent) {
                upsertEntityState(useCase, changelogAgent.agentId, changelogAgent.entityType, value);
              }
            }

            // Mark partition done when we have consumed up to or past its HWM.
            const parts = remaining.get(topic);
            if (parts && msgOffset >= hwm - 1n) {
              parts.delete(partition);
              if (parts.size === 0) remaining.delete(topic);
            }

            // All partitions of all topics consumed up to their HWM → done
            if (remaining.size === 0) resolveOnce();
          } catch (err) {
            clearTimeout(safetyTimer);
            reject(err);
          }
        },
      }).catch(err => { clearTimeout(safetyTimer); reject(err); });
    });

    console.log(`[history] Backfilled ${totalFetched} event(s) for use case '${useCase}'`);
  } finally {
    await histConsumer.disconnect().catch(() => {});
  }
}

// Kafka consumer setup for a specific use case
async function startKafkaConsumerForUseCase(useCase, descriptor, changelogTopicAgentMap = new Map()) {
  // Use a session-unique group ID so this consumer always starts from the
  // latest offset (fromBeginning: false) and never replays messages that
  // were already loaded into the store by fetchHistoricalEvents.
  // A stable group ID retains committed offsets across restarts, which
  // causes those already-backfilled messages to be delivered again and
  // duplicated in the event panels.
  const consumerGroupId = `event-rule-bff-${useCase}-${Date.now()}`;
  console.log(`Creating Kafka consumer with group ID: ${consumerGroupId}`);
  
  const consumer = kafka.consumer({
    groupId: consumerGroupId,
    sessionTimeout: 30000,
    heartbeatInterval: 3000
  });

  await consumer.connect();
  console.log(`Kafka consumer connected for use case: ${useCase}`);

  // Subscribe to inbound topics
  const topicNames = descriptor.topics.map(t => t.name);
  
  // Add all outbound topics
  const outboundTopics = descriptor.outboundTopics || [];
  for (const ot of outboundTopics) {
    if (ot.name) topicNames.push(ot.name);
  }
  console.log(`Subscribing to topics: ${topicNames.join(', ')}`);
  
  await consumer.subscribe({
    topics: topicNames,
    fromBeginning: false
  });
  
  console.log(`Successfully subscribed to ${topicNames.length} topics`);

  // Create topic type mapping for inbound topics
  const topicTypeMap = new Map();
  descriptor.topics.forEach(topic => {
    topicTypeMap.set(topic.name, topic.type);
  });
  
  // Add all outbound topic mappings
  for (const ot of outboundTopics) {
    if (ot.name) topicTypeMap.set(ot.name, ot.type);
  }

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const value = JSON.parse(message.value.toString());
        const topicType = topicTypeMap.get(topic);
        
        if (!topicType) {
          console.warn(`Unknown topic: ${topic}`);
          return;
        }

        // Suppress reset sentinels from the eventStore and UI.
        // Additionally clear any stale entityStateStore snapshot for the reset entity
        // so that the next changelog event after the reset is always accepted,
        // regardless of whether its timestamp equals the pre-reset snapshot's timestamp.
        if (value.__eventType === '__ENTITY_RESET__') {
          const keyField = Object.keys(value).find(k => k !== '__eventType');
          if (keyField) {
            const resetEntityId = String(value[keyField]);
            // Clear from every agent's state map, not just agents whose changelog
            // topic matches this message's topic.  A reset sentinel travels on an
            // inbound topic; the stale snapshot lives in entityStateStore keyed by
            // agentId.  Iterating all agents in the use-case store ensures every
            // agent's view of that entity is invalidated.
            const useCaseAgents = entityStateStore.get(useCase);
            if (useCaseAgents) {
              for (const agentMap of useCaseAgents.values()) {
                agentMap.delete(resetEntityId);
              }
            }
          }
          return;
        }
        
        // Get or create event store for this use case and topic name.
        // The store entry may have been deleted by reset-topics while the consumer
        // keeps running — re-initialise it transparently so incoming events are
        // never silently dropped.
        if (!eventStore.has(useCase)) {
          eventStore.set(useCase, new Map());
        }
        const useCaseStore = eventStore.get(useCase);
        if (!useCaseStore.has(topic)) {
          useCaseStore.set(topic, []);
        }

        // Store the event — trim to ring-buffer cap to prevent unbounded growth.
        // Attach a stable monotonic sequence number for use as a React key (M-2).
        const event = { ...value, _seq: nextSeq() };
        const topicEvents = useCaseStore.get(topic);
        topicEvents.push(event);
        if (topicEvents.length > MAX_EVENTS_PER_TOPIC) {
          topicEvents.splice(0, topicEvents.length - MAX_EVENTS_PER_TOPIC);
        }

        // Upsert entityStateStore for changelog topics — live path
        const changelogAgent = changelogTopicAgentMap.get(topic);
        if (changelogAgent) {
          upsertEntityState(useCase, changelogAgent.agentId, changelogAgent.entityType, value);
        }

        // Push the updated snapshot to all subscribed WebSocket clients.
        broadcastEvents(useCase, descriptor);

        console.log(`Received ${topicType} event for ${useCase}`);
      } catch (error) {
        console.error('Error processing message:', error);
      }
    },
  });

  activeConsumers.set(useCase, consumer);
}

// ── Modular route registrations ──────────────────────────────────────────────
// Self-contained route groups are extracted into routes/ modules.
// Each factory receives only the dependencies it needs, keeping routes testable
// in isolation without requiring the full server context.
const { createAdsRouter }       = require('./routes/di_route');
const { createScenariosRouter } = require('./routes/scenarios');
const { createArchiveAckWaiter } = require('./routes/archive_status');

const adsRouter = createAdsRouter({
  diRuntimes:    DI_RUNTIMES,
  samplesDir:    SAMPLES_DIR,
  isValidAgentId,
  // Archive-control commands (live rules refresh) are published with the shared producer.
  publishControlMessage: async (topic, value) => {
    await ensureProducerConnected();
    await sharedProducer.send({ topic, messages: [{ value }] });
  },
  // The running job acknowledges each command on <archiveControlTopic>-status.
  awaitArchiveAcks: createArchiveAckWaiter({ kafka }),
  ackTimeoutMs: Number(process.env.ARCHIVE_ACK_TIMEOUT_MS) || 30000,
  // Where ./samples is mounted in the Flink containers (docker-compose.yml).
  flinkSamplesMount: process.env.FLINK_SAMPLES_MOUNT || '/opt/flink/samples',
});
app.use('/api/ads-runtimes', adsRouter);
app.use('/api/use-cases/:useCase/scenarios',  createScenariosRouter({
  samplesDir:    SAMPLES_DIR,
  isValidAgentId,
}));

// REST endpoints

// GET /api/flink/status
// Returns the set of currently RUNNING Flink job names.
// The frontend polls this to detect when a new job starts and re-fetch use cases.
app.get('/api/flink/status', async (req, res) => {
  const running = await getRunningFlinkJobNames();
  // running is null when Flink is unreachable — return empty array so the
  // client knows "no confirmed running jobs" without treating it as an error.
  res.json({ jobs: running ? [...running] : [] });
});

app.get('/api/use-cases', async (req, res) => {
  try {
    const useCases = await getUseCases();
    res.json(useCases);
  } catch (error) {
    console.error('Error fetching use cases:', error);
    res.status(500).json({ error: 'Failed to fetch use cases' });
  }
});

app.get('/api/use-cases/:useCase/descriptor', async (req, res) => {
  const { useCase } = req.params;
  if (!isValidAgentId(useCase)) return res.status(400).json({ error: 'Invalid use case id' });
  try {
    const descriptor = await getUseCaseDescriptor(useCase);
    if (descriptor) {
      res.json(descriptor);
    } else {
      res.status(404).json({ error: 'Use case not found' });
    }
  } catch (error) {
    console.error('Error fetching descriptor:', error);
    res.status(500).json({ error: 'Failed to fetch descriptor' });
  }
});

/**
 * GET /api/use-cases/:useCase/events
 * Returns the current in-memory event snapshot for every topic of the use case.
 * Lazily starts the Kafka consumer + historical backfill on the first call.
 * The UI polls this endpoint every 2 seconds instead of using WebSockets.
 *
 * Response: { [topicType]: Array<event> }
 */
app.get('/api/use-cases/:useCase/events', async (req, res) => {
  const { useCase } = req.params;
  if (!isValidAgentId(useCase)) return res.status(400).json({ error: 'Invalid use case id' });
  try {
    await ensureConsumerForUseCase(useCase);
    const descriptor = await getUseCaseDescriptor(useCase);
    const useCaseStore = eventStore.get(useCase) || new Map();
    const data = {};
    descriptor.topics.forEach(t => {
      data[t.name] = useCaseStore.get(t.name) || [];
    });
    const outboundTopics = descriptor.outboundTopics || [];
    for (const ot of outboundTopics) {
      if (ot.name) data[ot.name] = useCaseStore.get(ot.name) || [];
    }
    res.json(data);
  } catch (err) {
    console.error(`[events] Error fetching events for '${useCase}':`, err);
    res.status(500).json({ error: err.message || 'Failed to fetch events' });
  }
});

/**
 * POST /api/use-cases/:useCase/events
 * Body: { events: [ { topic: string, payload: {...} }, ... ], delayMs?: number }
 *
 * Publishes each event to its designated Kafka topic in declaration order so
 * the Flink pipeline receives them in the exact sequence defined by the scenario.
 * Used by the frontend "Run Scenario" button.
 *
 * delayMs (optional, default 0): milliseconds to wait between consecutive
 * events, so the Flink pipeline can process each one before the next arrives.
 */
app.post('/api/use-cases/:useCase/events', async (req, res) => {
  const { useCase } = req.params;
  if (!isValidAgentId(useCase)) return res.status(400).json({ error: 'Invalid use case id' });
  const { events, delayMs } = req.body;

  if (!Array.isArray(events) || events.length === 0) {
    return res.status(400).json({ error: 'events must be a non-empty array' });
  }
  if (events.some(e => typeof e?.topic !== 'string' || !e.topic)) {
    return res.status(400).json({ error: 'each event must have a non-empty topic field' });
  }

  try {
    const descriptor = await getUseCaseDescriptor(useCase);
    if (!descriptor) {
      return res.status(404).json({ error: `Use case '${useCase}' not found` });
    }

    // Validate all referenced topics are declared in the descriptor (inbound or outbound)
    const knownTopics = new Set([
      ...descriptor.topics.map(t => t.name),
      ...(descriptor.outboundTopics || []).filter(ot => ot.name).map(ot => ot.name),
    ]);
    const unknownTopics = [...new Set(events.map(e => e.topic))].filter(t => !knownTopics.has(t));
    if (unknownTopics.length > 0) {
      return res.status(400).json({
        error: `Unknown topic(s) for use case '${useCase}': ${unknownTopics.join(', ')}`,
        knownTopics: [...knownTopics]
      });
    }

    await ensureProducerConnected();

    // Publish events one at a time in declaration order, with an optional delay
    // between each send so the Flink pipeline can process each event before the
    // next one arrives — regardless of which topic it targets.
    const interEventDelay = typeof delayMs === 'number' && delayMs > 0 ? delayMs : 0;
    let published = 0;
    for (const event of events) {
      if (published > 0 && interEventDelay > 0) {
        await new Promise(resolve => setTimeout(resolve, interEventDelay));
      }
      await sharedProducer.send({
        topic: event.topic,
        messages: [{ value: JSON.stringify(event.payload) }]
      });
      published++;
    }

    console.log(`Injected ${published} event(s) for use case '${useCase}'`);
    res.json({ published });
  } catch (error) {
    console.error('Error injecting events:', error);
    res.status(500).json({ error: 'Failed to publish events' });
  }
});

/**
 * POST /api/use-cases/:useCase/reset-entities
 * Resets Flink entity state for every distinct entity key touched by a scenario.
 *
 * The sentinel is published to the same Kafka topic as the scenario's first event
 * (resolved from the event's explicit "topic" field, then by matching eventType in
 * agents.json subscriptions, then falling back to subscriptions[0].topic).  This
 * guarantees that Flink's per-partition ordering delivers the sentinel before the
 * first real event of the same scenario — regardless of which topics other events
 * use — eliminating the race condition that arose when the sentinel and the first
 * scenario event were published to different topics.
 *
 * Body: { scenarioId: string }
 */
app.post('/api/use-cases/:useCase/reset-entities', async (req, res) => {
  const { useCase } = req.params;
  if (!isValidAgentId(useCase)) return res.status(400).json({ error: 'Invalid use case id' });

  const { scenarioId } = req.body || {};
  if (!scenarioId || typeof scenarioId !== 'string') {
    return res.status(400).json({ error: 'scenarioId is required' });
  }

  try {
    // Read agents.json to find entityKeyExtractor and subscription topics.
    // Multi-agent use-cases: iterate ALL agents so every agent's entities are reset.
    const agentsPath = safeJoin(SAMPLES_DIR, useCase, 'agents.json');
    let agentsJson;
    try {
      agentsJson = JSON.parse(await fs.readFile(agentsPath, 'utf8'));
    } catch (err) {
      if (err.code === 'ENOENT') return res.status(404).json({ error: `agents.json not found for '${useCase}'` });
      throw err;
    }

    const allAgents = agentsJson.agents || [];
    if (allAgents.length === 0) return res.status(404).json({ error: `No agents defined in agents.json for '${useCase}'` });

    // Read demo-scenarios.json and find the target scenario
    const scenariosPath = safeJoin(SAMPLES_DIR, useCase, 'demo-scenarios.json');
    let scenarios;
    try {
      scenarios = JSON.parse(await fs.readFile(scenariosPath, 'utf8'));
    } catch (err) {
      if (err.code === 'ENOENT') return res.status(404).json({ error: `demo-scenarios.json not found for '${useCase}'` });
      throw err;
    }

    const scenario = scenarios.find(s => s.id === scenarioId);
    if (!scenario) return res.status(404).json({ error: `Scenario '${scenarioId}' not found` });

    await ensureProducerConnected();

    let totalReset = 0;
    const allEntityIds = [];
    const sentinelTopics = [];

    // Only simple top-level fields (e.g. "$.accountNumber") are supported.  Nested paths
    // like "$.customer.id" cannot be resolved with a plain bracket lookup against the
    // flat payload object.  Returns the field name, or null when unsupported/absent.
    const simpleKeyField = extractor =>
      (extractor || '').match(/^\$\.([a-zA-Z_][a-zA-Z0-9_]*)$/)?.[1] ?? null;

    // Subscription-level entityKeyExtractor overrides the agent-level one.
    const effectiveExtractor = (agent, sub) => sub?.entityKeyExtractor ?? agent.entityKeyExtractor;

    // Process each agent independently so multi-agent use-cases reset all entities
    for (const agent of allAgents) {
      // Resolve the topic for the reset sentinel.  The sentinel MUST travel on the same
      // Kafka topic as the scenario's first event so that Flink's per-partition ordering
      // guarantees the sentinel is processed before that event.
      //
      // Resolution order (most- to least-specific):
      //   1. Explicit "topic" field on the first event in the scenario
      //   2. agents.json subscription whose eventType matches the first event's type
      //   3. agents.json subscriptions[0].topic  (fallback)
      const subscriptions = agent.subscriptions || [];
      const fallbackSub = subscriptions.find(s => s.topic);
      const firstEvent = (scenario.events || [])[0];

      // Subscription that feeds an event: matched by explicit topic, else by event type.
      const subForEvent = e => (e?.topic && subscriptions.find(s => s.topic === e.topic))
        || (e?.type && subscriptions.find(s => s.eventType === e.type))
        || null;

      const firstSub = subForEvent(firstEvent);
      const sentinelTopic = firstEvent?.topic || firstSub?.topic || fallbackSub?.topic;

      if (!sentinelTopic) {
        console.warn(`[reset-entities] agentId=${agent.agentId}: no topic resolved — skipping`);
        continue;
      }

      // The sentinel is deserialized by the sentinel topic's subscription, so its key field
      // is named by that subscription's effective extractor (subscription over agent).
      const sentinelSub = subscriptions.find(s => s.topic === sentinelTopic) || firstSub || fallbackSub;
      const sentinelExtractor = effectiveExtractor(agent, sentinelSub) || '';
      const keyField = simpleKeyField(sentinelExtractor);
      if (!keyField) {
        // Skip agents with unsupported extractors rather than failing the whole request
        console.warn(`[reset-entities] agentId=${agent.agentId}: entityKeyExtractor '${sentinelExtractor}' is not a simple top-level field — skipping`);
        continue;
      }

      // Collect distinct entity key values from all event payloads in this scenario.  Each
      // event is read with the extractor of its own subscription, falling back to the
      // sentinel topic's field for events that match no subscription of this agent.
      const entityIds = [...new Set(
        (scenario.events || [])
          .map(e => {
            const sub = subForEvent(e);
            const field = sub ? simpleKeyField(effectiveExtractor(agent, sub)) : keyField;
            return field ? e.payload?.[field] : undefined;
          })
          .filter(v => v != null && v !== '')
      )];

      if (entityIds.length === 0) continue;

      // The sentinel must have an event-time (payload "timestamp") that is strictly
      // earlier than every scenario event so that the PTF — which processes in
      // event-time order — always handles the reset before the first real event.
      // Without this, a scenario event whose payload carries a past "timestamp"
      // would be processed first, set entity state, and the sentinel (which falls
      // back to the Kafka rec_ts = now) would then wipe that state.
      // We set it to 1 ms before the earliest scenario event timestamp.
      const earliestEventMs = (scenario.events || [])
        .map(e => {
          const ts = e.payload?.timestamp;
          if (!ts) return null;
          if (typeof ts === 'number') return ts;
          try { return new Date(ts).getTime(); } catch { return null; }
        })
        .filter(ms => ms != null && Number.isFinite(ms))
        .reduce((min, ms) => Math.min(min, ms), Infinity);
      const sentinelTimestamp = Number.isFinite(earliestEventMs) ? earliestEventMs - 1 : undefined;

      // Publish one sentinel per entity key to the resolved topic
      for (const entityId of entityIds) {
        const sentinelPayload = { __eventType: '__ENTITY_RESET__', [keyField]: String(entityId) };
        if (sentinelTimestamp !== undefined) sentinelPayload.timestamp = sentinelTimestamp;
        await sharedProducer.send({
          topic: sentinelTopic,
          messages: [{ value: JSON.stringify(sentinelPayload) }]
        });
      }
      totalReset += entityIds.length;
      allEntityIds.push(...entityIds);
      if (!sentinelTopics.includes(sentinelTopic)) sentinelTopics.push(sentinelTopic);
    }

    if (totalReset === 0) {
      return res.json({ reset: 0, message: 'No entity keys found in scenario — nothing to reset' });
    }

    console.log(`[reset-entities] Reset ${totalReset} entity/entities (${allEntityIds.join(', ')}) ` +
      `via topic(s) '${sentinelTopics.join(', ')}' for use case '${useCase}' scenario '${scenarioId}'`);
    res.json({ reset: totalReset, entityIds: allEntityIds, topics: sentinelTopics });
  } catch (error) {
    console.error('[reset-entities] Error:', error);
    res.status(500).json({ error: 'Failed to reset entities' });
  }
});

/**
 * POST /api/use-cases/:useCase/reset-topics
 * Purges all messages from every Kafka topic associated with the use case
 * (both inbound and outbound topics from agents.json) and clears the
 * in-memory event store so the UI topic panels are immediately emptied.
 *
 * The topics are NOT deleted — they remain with the same configuration,
 * only their message history is wiped via deleteTopicRecords.
 */
app.post('/api/use-cases/:useCase/reset-topics', async (req, res) => {
  const { useCase } = req.params;
  if (!isValidAgentId(useCase)) return res.status(400).json({ error: 'Invalid use case id' });

  try {
    const descriptor = await getUseCaseDescriptor(useCase).catch(() => null);
    let agentsJson = null;
    try {
      const agentsPath = safeJoin(SAMPLES_DIR, useCase, 'agents.json');
      agentsJson = JSON.parse(await fs.readFile(agentsPath, 'utf8'));
    } catch (err) {
      if (err.code !== 'ENOENT') throw err;
    }

    if (!descriptor && !agentsJson) {
      return res.status(404).json({ error: `Use case descriptor not found for '${useCase}'` });
    }

    // Collect all topics from agents.json (including error and outbound topics)
    const topicSet = new Set();
    if (agentsJson) {
      for (const t of collectTopicsFromAgentsJson(agentsJson)) topicSet.add(t);
    }
    if (descriptor?.topics) {
      for (const t of descriptor.topics) if (t.name) topicSet.add(t.name);
    }
    if (descriptor?.outboundTopics) {
      for (const t of descriptor.outboundTopics) if (t.name) topicSet.add(t.name);
    }

    const topics = [...topicSet];
    if (topics.length > 0) {
      const admin = kafka.admin();
      try {
        await admin.connect();
        for (const topic of topics) {
          await purgeTopicMessages(admin, topic);
        }
      } finally {
        await admin.disconnect().catch(() => {});
      }
    }

    // Clear the in-memory event cache and entity state snapshot cache for this use case
    eventStore.delete(useCase);
    entityStateStore.delete(useCase);

    // Immediately push empty event snapshot to all connected WebSocket subscribers
    if (descriptor) {
      broadcastEvents(useCase, descriptor);
    }

    console.log(`[reset-topics] Purged ${topics.length} topic(s) for use case '${useCase}': ${topics.join(', ')}`);
    res.json({ purged: topics.length, topics });
  } catch (error) {
    console.error('[reset-topics] Error:', error);
    res.status(500).json({ error: 'Failed to reset topics' });
  }
});



/**
 * POST /api/use-cases/:useCase/redeploy
 *
 * PTF-only: cancels the running Flink job, resets Kafka consumer-group offsets
 * to the latest position, re-submits the job from scratch, and waits until the
 * job is RUNNING before responding.  This mirrors the restart sequence performed
 * by scripts/launch-demo-scenario-ptf.sh and must be called by the frontend
 * before injecting scenario events when the PTF runtime is active.
 *
 * Returns 204 when the runtime is NOT ptf (no-op — caller can safely always call
 * this endpoint and skip the redeploy when it returns 204).
 *
 * Returns 503 when FLINK_URL is not configured.
 */
app.post('/api/use-cases/:useCase/redeploy', async (req, res) => {
  const { useCase } = req.params;
  if (!isValidAgentId(useCase)) return res.status(400).json({ error: 'Invalid use case id' });

  // No-op when not in PTF mode — frontend can always call this endpoint
  if (getFlinkRuntime() !== 'ptf') return res.status(204).end();

  if (!FLINK_URL) return res.status(503).json({ error: 'FLINK_URL not configured — cannot redeploy PTF job' });

  const agentsPath = safeJoin(SAMPLES_DIR, useCase, 'agents.json');
  let agentsJson;
  try {
    agentsJson = JSON.parse(await fs.readFile(agentsPath, 'utf8'));
  } catch (err) {
    if (err.code === 'ENOENT') return res.status(404).json({ error: `agents.json not found for '${useCase}'` });
    throw err;
  }

  try {
    await ptfRestartJob(useCase, agentsJson);
    res.json({ redeployed: true });
  } catch (err) {
    console.error(`[ptf] Redeploy failed for useCase=${useCase}:`, err.message);
    res.status(500).json({ error: `PTF redeploy failed: ${err.message}` });
  }
});

// ─── Config endpoint ──────────────────────────────────────────────────────────
// Exposes read-only BFF configuration so frontend clients can align their
// display limits with the server-side caps without hard-coding duplicates.
app.get('/api/config', (req, res) => {
  res.json({
    maxEventsPerTopic: MAX_EVENTS_PER_TOPIC,
    flinkRuntime,
    availableRuntimes: [
      { id: 'datastream', name: 'DataStream', entryClass: 'com.ibm.di.event.agent.datastream.AgentBasedDataStreamJob', description: 'Standard DataStream API engine (supports hot reload & SQL enrichment)' },
      { id: 'ptf', name: 'Process Table Function (PTF)', entryClass: 'com.ibm.di.event.agent.ptf.AgentBasedPTFJob', description: 'Flink SQL Process Table Function engine (Confluent Cloud compatible)' },
    ],
  });
});

// ── GET /api/flink/runtime — get current Flink runtime implementation ────────
app.get('/api/flink/runtime', (req, res) => {
  res.json({
    runtime: flinkRuntime,
    entryClass: resolveFlinkEntryClass(flinkRuntime),
  });
});

// ── PUT /api/flink/runtime — set current Flink runtime implementation ────────
app.put('/api/flink/runtime', (req, res) => {
  const requested = req.body?.runtime || req.body?.flinkRuntime || req.body?.engine;
  if (!requested || typeof requested !== 'string') {
    return res.status(400).json({ error: 'Missing runtime string in request body' });
  }
  try {
    const updated = setFlinkRuntime(requested);
    console.log(`[bff] Flink runtime option updated to '${updated}'`);
    res.json({
      runtime: updated,
      entryClass: resolveFlinkEntryClass(updated),
    });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

app.get('/health', async (req, res) => {
  const checks = { kafka: 'unknown', flink: 'unconfigured' };

  // ── Kafka liveness check ───────────────────────────────────────────────────
  // A lightweight admin ping: list topics is the cheapest admin operation and
  // does not alter broker state.  Fail fast with a 3-second timeout.
  const kafkaAdmin = kafka.admin();
  try {
    await Promise.race([
      (async () => { await kafkaAdmin.connect(); await kafkaAdmin.listTopics(); })(),
      new Promise((_, rej) => setTimeout(() => rej(new Error('timeout')), 3000)),
    ]);
    checks.kafka = 'ok';
  } catch {
    checks.kafka = 'unreachable';
  } finally {
    await kafkaAdmin.disconnect().catch(() => {});
  }

  // ── Flink liveness check (only when configured) ───────────────────────────
  if (FLINK_URL) {
    try {
      const r = await fetch(`${FLINK_URL}/overview`, { signal: AbortSignal.timeout(3000) });
      checks.flink = r.ok ? 'ok' : `http-${r.status}`;
    } catch {
      checks.flink = 'unreachable';
    }
  }

  const allOk = checks.kafka === 'ok';
  const stats = {
    status:       allOk ? 'ok' : 'degraded',
    kafka:        checks.kafka,
    flink:        checks.flink,
    activeUseCases: activeConsumers.size,
    useCases:     {},
  };

  eventStore.forEach((topicMap, useCase) => {
    stats.useCases[useCase] = {};
    topicMap.forEach((events, topicType) => {
      stats.useCases[useCase][topicType] = events.length;
    });
  });

  res.status(allOk ? 200 : 503).json(stats);
});

// ─── Kafka topic initialisation ───────────────────────────────────────────────
//
// Reads every use-case descriptor found in SAMPLES_DIR and ensures all inbound
// and outbound topics exist in Kafka before the BFF begins serving traffic.
// Uses the KafkaJS Admin client with `createTopics({ validateOnly: false })`
// so existing topics are silently skipped (allowAutoTopicCreation is unrelated
// to this call — this is an explicit admin-level create, not a consumer-side
// auto-create).
//
// The function retries the admin connection up to ADMIN_MAX_RETRIES times so
// the BFF can start in parallel with Kafka without failing immediately.

const ADMIN_MAX_RETRIES  = 10;
const ADMIN_RETRY_DELAY  = 3000; // ms between attempts

async function initTopics() {
  const admin = kafka.admin();

  // Retry loop: Kafka may not be ready when the BFF container starts
  let connected = false;
  for (let attempt = 1; attempt <= ADMIN_MAX_RETRIES; attempt++) {
    try {
      await admin.connect();
      connected = true;
      break;
    } catch (err) {
      console.warn(`[topics] Kafka admin connect attempt ${attempt}/${ADMIN_MAX_RETRIES} failed: ${err.message}`);
      if (attempt < ADMIN_MAX_RETRIES) {
        await new Promise(r => setTimeout(r, ADMIN_RETRY_DELAY));
      }
    }
  }

  if (!connected) {
    console.error('[topics] Could not connect to Kafka admin after retries — skipping topic initialisation');
    return;
  }

  try {
    // Collect all topic names from every descriptor in SAMPLES_DIR
    const topicsToCreate = new Map(); // name → { numPartitions, replicationFactor }

    let entries;
    try {
      entries = await fs.readdir(SAMPLES_DIR, { withFileTypes: true });
    } catch (err) {
      console.warn(`[topics] Cannot read SAMPLES_DIR (${SAMPLES_DIR}): ${err.message}`);
      return;
    }

    for (const entry of entries) {
      if (!entry.isDirectory()) continue;
      const descriptor = await getUseCaseDescriptor(entry.name);
      if (!descriptor) continue; // no readable agents.json — skip

      // Inbound topics
      for (const topic of (descriptor.topics || [])) {
        if (topic.name && !topicsToCreate.has(topic.name)) {
          topicsToCreate.set(topic.name, {
            topic:             topic.name,
            numPartitions:     TOPIC_PARTITIONS,
            replicationFactor: TOPIC_REPLICATION,
          });
        }
      }

      // Outbound topics (all of them)
      for (const ot of (descriptor.outboundTopics || [])) {
        if (ot.name && !topicsToCreate.has(ot.name)) {
          topicsToCreate.set(ot.name, {
            topic:             ot.name,
            numPartitions:     TOPIC_PARTITIONS,
            replicationFactor: TOPIC_REPLICATION,
          });
        }
      }
    }

    if (topicsToCreate.size === 0) {
      console.log('[topics] No topics found in any descriptor — nothing to create');
      return;
    }

    console.log(`[topics] Ensuring ${topicsToCreate.size} topic(s) exist: ${[...topicsToCreate.keys()].join(', ')}`);

    // createTopics silently skips topics that already exist
    const result = await admin.createTopics({
      waitForLeaders: true,
      topics: [...topicsToCreate.values()],
    });

    if (result) {
      console.log('[topics] Topic(s) created successfully');
    } else {
      console.log('[topics] All topics already existed — no changes made');
    }

    // Log current topic list for visibility
    const existing = await admin.listTopics();
    const relevant = existing.filter(t => topicsToCreate.has(t));
    console.log(`[topics] Verified present: ${relevant.join(', ')}`);

  } finally {
    await admin.disconnect().catch(() => {});
  }
}

// Start server — load persisted job states, initialise topics, then accept connections
// Placed at bottom of file after all route registrations.

// ─── Agent descriptor management + Flink job lifecycle ───────────────────────

// ── Multer: disk storage that places the JAR next to the agent descriptor ─────
// storage destination is resolved per-request once the agentId is known.
const multerStorage = multer.diskStorage({
  destination: async (req, file, cb) => {
    const id = req.params.id;
    if (!isValidAgentIdRaw(id)) return cb(new Error('Invalid agent id'));
    let dir;
    try {
      dir = safeJoin(SAMPLES_DIR, id);
    } catch (err) {
      return cb(err);
    }
    try {
      await fs.mkdir(dir, { recursive: true });
      cb(null, dir);
    } catch (err) {
      cb(err);
    }
  },
  filename: (req, file, cb) => {
    // Preserve the original filename; strip directory traversal characters
    const safe = path.basename(file.originalname).replace(/[^a-zA-Z0-9._-]/g, '_');
    cb(null, safe);
  },
});

const jarUpload = multer({
  storage: multerStorage,
  limits: { fileSize: 256 * 1024 * 1024 }, // 256 MB max
  fileFilter: (req, file, cb) => {
    if (!file.originalname.endsWith('.jar')) {
      return cb(new Error('Only .jar files are accepted'));
    }
    cb(null, true);
  },
});

// ── Multer: Decision Service project zip → samples/<id>/di-project/ ───────────
const PROJECT_DIR_NAME = 'di-project';
const projectStorage = multer.diskStorage({
  destination: async (req, file, cb) => {
    const id = req.params.id;
    if (!isValidAgentIdRaw(id)) return cb(new Error('Invalid agent id'));
    try {
      const dir = safeJoin(SAMPLES_DIR, id, PROJECT_DIR_NAME);
      await fs.mkdir(dir, { recursive: true });
      cb(null, dir);
    } catch (err) {
      cb(err);
    }
  },
  filename: (req, file, cb) => {
    // Spaces are kept (e.g. "Fraud Detection Service.zip"); anything else unusual is replaced.
    cb(null, path.basename(file.originalname).replace(/[^a-zA-Z0-9._ -]/g, '_'));
  },
});

const projectUpload = multer({
  storage: projectStorage,
  limits: { fileSize: 256 * 1024 * 1024 }, // 256 MB max
  fileFilter: (req, file, cb) => {
    if (!file.originalname.toLowerCase().endsWith('.zip')) {
      return cb(new Error('Only .zip files are accepted'));
    }
    cb(null, true);
  },
});

// ── Multer: enrichment reference CSV → samples/<id>/enrichment/ ───────────────
const REFERENCE_DIR_NAME = 'enrichment';
const referenceStorage = multer.diskStorage({
  destination: async (req, file, cb) => {
    const id = req.params.id;
    if (!isValidAgentIdRaw(id)) return cb(new Error('Invalid agent id'));
    try {
      const dir = safeJoin(SAMPLES_DIR, id, REFERENCE_DIR_NAME);
      await fs.mkdir(dir, { recursive: true });
      cb(null, dir);
    } catch (err) {
      cb(err);
    }
  },
  filename: (req, file, cb) => {
    cb(null, path.basename(file.originalname).replace(/[^a-zA-Z0-9._-]/g, '_'));
  },
});

const referenceUpload = multer({
  storage: referenceStorage,
  limits: { fileSize: 256 * 1024 * 1024 }, // 256 MB max
  fileFilter: (req, file, cb) => {
    if (!file.originalname.toLowerCase().endsWith('.csv')) {
      return cb(new Error('Only .csv files are accepted'));
    }
    cb(null, true);
  },
});

/**
 * Validates a use-case / agent ID: alphanumeric, hyphens, underscores only
 * (used as a filesystem directory name).  Applied to both :id and :useCase
 * route params before they are used in path.join() calls.
 */
function isValidAgentId(id) {
  return typeof id === 'string' && /^[a-zA-Z0-9_-]{1,64}$/.test(id);
}

/** Alias kept for the Multer destination callback above (same logic). */
const isValidAgentIdRaw = isValidAgentId;

// Build the use-case descriptor (name, flinkJobName, topics, outboundTopics, …) from the
// content of agents.json. There is no separate descriptor file: agents.json is the single
// source of truth.
//
// Everything is derived from the agents. Aggregates topics and outboundTopics from ALL
// agents so that multi-agent use-cases expose every subscribed/output topic in the
// dashboard tile and Kafka consumer.
//
// agents.json may also carry these optional top-level properties, which take precedence
// over the derived values:
//   name, flinkJobName, consumerGroupId, description, icon, topics[]
// (topics[] entries are { name, type, label, idleness? }).
//
// outboundTopics[] is never declared in agents.json: it is always derived from the agents'
// outputs[] and stateConfig.changeLogTopic, entries being
// { name, type, label, filterKey?, filterValue?, filterLabel? } (label is the output's
// label, else its description, else its eventType; the filter* properties are read from the
// agent's outputs[] entry).
function buildUseCaseDescriptor(useCaseId, agentsJson) {
  const allAgents = agentsJson.agents || [];
  const first = allAgents[0] || {};

  // Use a Map keyed by topic name to deduplicate topics that appear in multiple agents
  // (e.g. a shared error topic declared in every agent's outputs).
  const topicsMap = new Map();
  const outboundMap = new Map();

  for (const agent of allAgents) {
    for (const s of (agent.subscriptions || [])) {
      // Only use s.topic as the Kafka topic name — never fall back to s.eventType.
      // An eventType string is a logical label, not a topic name; using it as a
      // fallback would cause the consumer to subscribe to a non-existent topic.
      const name = s.topic;
      if (name && name.trim() && !topicsMap.has(name)) {
        topicsMap.set(name, { name, type: s.eventType, label: s.eventType });
      }
    }
    for (const o of (agent.outputs || [])) {
      if (o.topic && !outboundMap.has(o.topic)) {
        outboundMap.set(o.topic, {
          name:  o.topic,
          type:  o.eventType,
          label: o.label || o.description || o.eventType,
          ...(o.filterKey   && { filterKey:   o.filterKey   }),
          ...(o.filterValue && { filterValue: o.filterValue }),
          ...(o.filterLabel && { filterLabel: o.filterLabel }),
        });
      }
    }
    // Archive-control topic: ensure it is collected so Kafka pre-creates it
    const act = agent.ruleset?.archiveControlTopic?.trim();
    if (act && !topicsMap.has(act)) {
      topicsMap.set(act, { name: act, type: 'archive-control', label: 'Archive Control' });
    }

    // Changelog topic: expose it as an outbound topic so the consumer subscribes to it.
    // Each agent that declares a changeLogTopic gets a distinct type key so multi-agent
    // use-cases don't collide in the eventStore.  The type key is 'entity-changelog' for
    // the first/only agent, and 'entity-changelog-<agentId>' for subsequent agents.
    const clf = agent.stateConfig?.changeLogTopic;
    if (clf && clf.trim() && !outboundMap.has(clf.trim())) {
      const isFirst = !([...outboundMap.values()].some(e => e.type?.startsWith('entity-changelog')));
      const typeKey = isFirst ? 'entity-changelog' : `entity-changelog-${agent.agentId}`;
      outboundMap.set(clf.trim(), {
        name:  clf.trim(),
        type:  typeKey,
        label: `Entity Changelog (${agent.entityType || agent.agentId})`,
      });
    }
  }

  // Derive a display name: use the single agent's name for single-agent use-cases
  // (preserving the original behaviour); fall back to a title-cased use-case ID for
  // multi-agent use-cases where no single agent name is representative.
  const name = allAgents.length === 1
    ? (first.name || useCaseId.replace(/[-_]+/g, ' ').replace(/\b\w/g, c => c.toUpperCase()))
    : useCaseId.replace(/[-_]+/g, ' ').replace(/\b\w/g, c => c.toUpperCase());

  const declared = (value) => (typeof value === 'string' && value.trim() ? value : undefined);
  const declaredList = (value) => (Array.isArray(value) ? value : undefined);

  return {
    name:            declared(agentsJson.name) ?? name,
    flinkJobName:    declared(agentsJson.flinkJobName) ?? `${useCaseId}-job`,
    consumerGroupId: declared(agentsJson.consumerGroupId) ?? `event-rule-bff-${useCaseId}`,
    ...(declared(agentsJson.description) && { description: agentsJson.description }),
    ...(declared(agentsJson.icon)        && { icon:        agentsJson.icon }),
    topics:          declaredList(agentsJson.topics)         ?? [...topicsMap.values()],
    outboundTopics:  [...outboundMap.values()],
  };
}

// The declared topics[] of an agents.json describes the agents as they were when it was
// authored. Once an agent is added, replaced or removed through the API it is stale, so drop
// it and let buildUseCaseDescriptor derive it again. A legacy top-level outboundTopics[] is
// dropped as well: it is no longer read.
function dropDeclaredTopics(agentsJson) {
  const { topics, outboundTopics, ...rest } = agentsJson;
  return rest;
}

// The use-case properties editable from the wizard. A non-blank string sets the property,
// a blank string removes it (the value is then derived again by buildUseCaseDescriptor).
const EDITABLE_USE_CASE_PROPERTIES = ['name', 'flinkJobName', 'description', 'consumerGroupId'];

function applyUseCaseProperties(agentsJson, props) {
  if (!props || typeof props !== 'object') return agentsJson;
  const result = { ...agentsJson };
  for (const key of EDITABLE_USE_CASE_PROPERTIES) {
    if (typeof props[key] !== 'string') continue;
    const value = props[key].trim();
    if (value) result[key] = value;
    else delete result[key];
  }
  return result;
}

// Ensure all topics referenced by an agents.json exist in Kafka
async function ensureTopicsForDescriptor(descriptor) {
  const admin = kafka.admin();
  try {
    await admin.connect();
    const topicsToCreate = new Map();
    const addTopic = name => {
      if (name && !topicsToCreate.has(name))
        topicsToCreate.set(name, { topic: name, numPartitions: TOPIC_PARTITIONS, replicationFactor: TOPIC_REPLICATION });
    };
    for (const t of (descriptor.topics || [])) addTopic(t.name);
    for (const ot of (descriptor.outboundTopics || [])) addTopic(ot.name);
    if (topicsToCreate.size === 0) return;
    await admin.createTopics({ waitForLeaders: true, topics: [...topicsToCreate.values()] });
    console.log(`[topics] Ensured: ${[...topicsToCreate.keys()].join(', ')}`);
  } catch (err) {
    console.warn(`[topics] ensureTopicsForDescriptor failed: ${err.message}`);
  } finally {
    await admin.disconnect().catch(() => {});
  }
}

/**
 * Validates an agent descriptor (parsed agents.json object).
 * Helper to validate duration strings (e.g. '30s', '10m', '1h', '30d').
 */
function validateDuration(str) {
  if (typeof str !== 'string' || !str.trim()) return false;
  return /^\d+\s*(ms|s|m|mn|min|mins|minute|minutes|h|hr|hrs|hour|hours|d|day|days|w|week|weeks|mo|month|months|y|yr|yrs|year|years)$/i.test(str.trim());
}

/**
 * Extracts the deepest root cause message from a Flink exception string or stack trace.
 */
function extractFlinkRootCause(raw) {
  if (!raw || typeof raw !== 'string') return '';
  const text = raw.trim();
  const causedByMatches = [...text.matchAll(/(?:Caused by:\s*)([^\n]+)/g)];
  if (causedByMatches.length > 0) {
    return causedByMatches[causedByMatches.length - 1][1].trim();
  }
  const mainMatch = text.match(/(?:The main method caused an error:\s*)([^\n]+)/);
  if (mainMatch) {
    return mainMatch[1].trim();
  }
  return text.split('\n')[0].trim();
}

/**
 * Mirrors the rules in AgentDescriptorValidator.java and agentDiagramDescriptor.js.
 * @param {object} descriptor
 * @returns {{ valid: boolean, errors: string[] }}
 */
function validateAgentDescriptor(descriptor) {
  const errors = [];
  if (!descriptor || typeof descriptor !== 'object') {
    return { valid: false, errors: ['Descriptor must be a non-null object'] };
  }

  const agents = descriptor.agents;
  if (!Array.isArray(agents) || agents.length === 0) {
    return { valid: false, errors: ['The application needs at least one agent in the "agents" array.'] };
  }

  if (Array.isArray(descriptor.topics)) {
    for (const t of descriptor.topics) {
      if (t && t.idleness != null && typeof t.idleness === 'string' && t.idleness.trim()) {
        if (!validateDuration(t.idleness)) {
          errors.push(`Topic '${t.name || '?'}': Invalid idleness '${t.idleness}'. Expected duration format like '30s', '1m'.`);
        }
      }
    }
  }

  const seenIds = new Set();
  const seenUids = new Set();

  for (const agent of agents) {
    if (!agent || typeof agent !== 'object') {
      errors.push('Each agent in "agents" must be a non-null object.');
      continue;
    }

    const who = `Agent '${agent.agentId || agent.name || '?'}'`;

    if (!agent.agentId || typeof agent.agentId !== 'string' || !agent.agentId.trim()) {
      errors.push(`${who}: Agent ID (agentId) is required.`);
    } else if (!/^[A-Za-z0-9_-]+$/.test(agent.agentId.trim())) {
      errors.push(`${who}: Agent ID may only contain letters, digits, '-' and '_'.`);
    } else if (seenIds.has(agent.agentId.trim())) {
      errors.push(`${who}: Duplicate Agent ID '${agent.agentId.trim()}'.`);
    } else {
      const agentId = agent.agentId.trim();
      seenIds.add(agentId);

      // Validate unique operator UIDs (matching AgentDescriptorValidator.java)
      const procUid = `agent-processor-${agentId}`;
      if (seenUids.has(procUid)) {
        errors.push(`${who}: Duplicate Flink operator UID '${procUid}'.`);
      }
      seenUids.add(procUid);

      let agentErrorSinkDeclared = false;
      if (Array.isArray(agent.outputs)) {
        for (const o of agent.outputs) {
          if (!o || typeof o !== 'object') continue;
          if (o.topic && typeof o.topic === 'string' && o.topic.trim()) {
            const rawType = o.eventType;
            const normType = (rawType == null || typeof rawType !== 'string' || !rawType.trim()) ? '' : rawType.trim();
            const sinkUid = `agent-sink-${agentId}-${normType}`;
            if (seenUids.has(sinkUid)) {
              errors.push(`${who}: Duplicate Flink operator UID '${sinkUid}' generated by outputs.`);
            }
            seenUids.add(sinkUid);
            if (rawType === 'agent-error') agentErrorSinkDeclared = true;
          }
        }
      }

      if (!agentErrorSinkDeclared) {
        const dlqUid = `agent-error-dlq-${agentId}`;
        if (seenUids.has(dlqUid)) {
          errors.push(`${who}: Duplicate Flink operator UID '${dlqUid}'.`);
        }
        seenUids.add(dlqUid);
      }

      if (agent.stateConfig?.changeLogTopic && typeof agent.stateConfig.changeLogTopic === 'string' && agent.stateConfig.changeLogTopic.trim()) {
        const clUid = `agent-changelog-sink-${agentId}`;
        if (seenUids.has(clUid)) {
          errors.push(`${who}: Duplicate Flink operator UID '${clUid}'.`);
        }
        seenUids.add(clUid);
      }
    }

    if (!agent.entityType || typeof agent.entityType !== 'string' || !agent.entityType.trim()) {
      errors.push(`${who}: entityType is required.`);
    }

    if (!agent.ruleset || typeof agent.ruleset !== 'object') {
      errors.push(`${who}: ruleset configuration is required.`);
    } else {
      if (!agent.ruleset.path || typeof agent.ruleset.path !== 'string' || !agent.ruleset.path.trim()) {
        errors.push(`${who}: ruleset.path is required.`);
      }
      if (!agent.ruleset.archiveControlTopic || typeof agent.ruleset.archiveControlTopic !== 'string' || !agent.ruleset.archiveControlTopic.trim()) {
        errors.push(`${who}: Decision Archive Control Topic (ruleset.archiveControlTopic) is required (e.g. 'agent-${agent.agentId || 'id'}-archive-control').`);
      } else if (!/^[a-zA-Z0-9._-]+$/.test(agent.ruleset.archiveControlTopic.trim())) {
        errors.push(`${who}: ruleset.archiveControlTopic '${agent.ruleset.archiveControlTopic}' contains invalid characters.`);
      }
    }

    if (agent.stateConfig && agent.stateConfig.ttl != null && typeof agent.stateConfig.ttl === 'string' && agent.stateConfig.ttl.trim()) {
      if (!validateDuration(agent.stateConfig.ttl)) {
        errors.push(`${who}: Invalid stateConfig.ttl '${agent.stateConfig.ttl}'. Expected duration format like '30s', '10m', '1h', '30d'.`);
      }
    }

    const subs = agent.subscriptions;
    if (!Array.isArray(subs) || subs.length === 0) {
      errors.push(`${who}: At least one event subscription is required.`);
    } else {
      for (const s of subs) {
        if (!s || typeof s !== 'object') continue;
        const subWhere = `subscription '${s.eventType || '?'}'`;
        if (!s.eventType || typeof s.eventType !== 'string' || !s.eventType.trim()) {
          errors.push(`${who}: subscription eventType must not be blank.`);
        }
        if (s.eventType === 'Schedule') {
          if (s.topic && s.topic.trim()) {
            errors.push(`${who}: Schedule subscription must not declare a topic.`);
          }
        } else {
          if (!s.topic || typeof s.topic !== 'string' || !s.topic.trim()) {
            errors.push(`${who}, ${subWhere}: Topic is required.`);
          }
        }
        if (s.operation === undefined || s.operation === null) {
          errors.push(`${who}, ${subWhere}: Operation field is required (use "" for history-only).`);
        }
        const hasKeyExtractor = (typeof s.entityKeyExtractor === 'string' && s.entityKeyExtractor.trim().length > 0)
          || (typeof agent.entityKeyExtractor === 'string' && agent.entityKeyExtractor.trim().length > 0)
          || (typeof s.entityKeyExtractor === 'string' && s.entityKeyExtractor === '')
          || (typeof agent.entityKeyExtractor === 'string' && agent.entityKeyExtractor === '');
        if (s.eventType !== 'Schedule' && !hasKeyExtractor) {
          errors.push(`${who}, ${subWhere}: entityKeyExtractor is required (on subscription or on agent).`);
        }
      }
    }

    if (Array.isArray(agent.outputs)) {
      for (const o of agent.outputs) {
        if (!o || typeof o !== 'object') continue;
        if (!o.topic || typeof o.topic !== 'string' || !o.topic.trim()) {
          errors.push(`${who}: Output destination topic must not be blank.`);
        }
        if (!o.eventType || typeof o.eventType !== 'string' || !o.eventType.trim()) {
          errors.push(`${who}: Output eventType must not be blank.`);
        }
      }
    }

    const refNames = new Set();
    if (Array.isArray(agent.references)) {
      for (const r of agent.references) {
        if (!r || typeof r !== 'object') continue;
        if (!r.name || typeof r.name !== 'string' || !r.name.trim()) {
          errors.push(`${who}: Reference 'name' is required.`);
        } else if (refNames.has(r.name.trim())) {
          errors.push(`${who}: Duplicate reference name '${r.name.trim()}'.`);
        } else {
          refNames.add(r.name.trim());
        }
        if (r.type && r.type.toLowerCase() !== 'csv') {
          errors.push(`${who}: Reference '${r.name || '?'}' has unsupported type '${r.type}' (only 'csv').`);
        }
        if (!r.file || typeof r.file !== 'string' || !r.file.trim()) {
          errors.push(`${who}: Reference '${r.name || '?'}' requires 'file'.`);
        }
      }
    }
  }

  return { valid: errors.length === 0, errors };
}

// Collect every Kafka topic name referenced by an agents.json object.
// Covers: all subscription topics (all entries, not just [0]), all output
// topics, and the optional archiveControlTopic on each agent's ruleset.
// Handles both sub.topic (current single-string model) and legacy sub.topics (array).
function collectTopicsFromAgentsJson(agentsJson) {
  const topics = new Set();
  for (const agent of (agentsJson.agents || [])) {
    for (const sub of (agent.subscriptions || [])) {
      // Current model: single-string topic field
      if (sub.topic && sub.topic.trim()) topics.add(sub.topic.trim());
      // Legacy / hand-authored: array of topics
      for (const t of (sub.topics || [])) {
        if (t && t.trim()) topics.add(t.trim());
      }
    }
    for (const out of (agent.outputs || [])) {
      if (out.topic && out.topic.trim()) topics.add(out.topic.trim());
    }
    if (agent.ruleset?.archiveControlTopic?.trim())
      topics.add(agent.ruleset.archiveControlTopic.trim());
    if (agent.stateConfig?.changeLogTopic?.trim())
      topics.add(agent.stateConfig.changeLogTopic.trim());
  }
  return topics;
}

// Returns true when a KafkaJS error signals that a topic is already absent.
// A retriable UNKNOWN_TOPIC_OR_PARTITION that exhausts the client retries is re-thrown wrapped in
// KafkaJSNumberOfRetriesExceeded (no `type`; `cause` holds the original error), and the broker's own
// message is "This server does not host this topic-partition": check both, and the wrapped cause.
function isUnknownTopicError(err) {
  if (!err) return false;
  return (
    err.type === 'UNKNOWN_TOPIC_OR_PARTITION' ||
    (err.message || '').includes('UnknownTopicOrPartition') ||
    (err.message || '').includes('does not host this topic-partition') ||
    (err.cause != null && err.cause !== err && isUnknownTopicError(err.cause))
  );
}

// Purge all retained messages from every partition of `topic` by advancing
// each partition's low-water mark to its current high-water mark.
// This is a strict operation: it throws on any error other than
// "topic already gone" (which is treated as already-purged).
//
// Uses admin.fetchTopicOffsets() to discover all partition high-water marks,
// then admin.deleteTopicRecords() to truncate up to those offsets.
async function purgeTopicMessages(admin, topic) {
  let offsets;
  try {
    offsets = await admin.fetchTopicOffsets(topic);
  } catch (err) {
    if (isUnknownTopicError(err)) {
      // Topic already deleted — nothing to purge
      console.log(`[topics] Purge skipped for topic=${topic} (already absent)`);
      return;
    }
    throw err;
  }

  // Build the per-partition seek entries: move the log-start-offset to the
  // current high-water mark so all existing messages become inaccessible.
  const partitions = offsets.map(({ partition, high }) => ({
    partition,
    offset: high, // advance log-start-offset to high watermark → all messages deleted
  }));

  // A topic that exists but has never received a message has high === '0' on all
  // partitions.  deleteTopicRecords with offset '0' is a no-op (log-start is
  // already 0), so we skip the call to avoid an unnecessary admin round-trip.
  const nonEmpty = partitions.filter(p => p.offset !== '0' && p.offset !== 0);
  if (nonEmpty.length === 0) {
    console.log(`[topics] Purge skipped for topic=${topic} (no messages)`);
    return;
  }

  try {
    await admin.deleteTopicRecords({ topic, partitions: nonEmpty });
    console.log(`[topics] Purged topic=${topic} (${nonEmpty.length} partition(s))`);
  } catch (err) {
    if (isUnknownTopicError(err)) {
      // Topic was deleted between the offset fetch and the purge call — fine
      console.log(`[topics] Purge skipped for topic=${topic} (topic disappeared during purge)`);
      return;
    }
    throw err;
  }
}

// Purge messages from all topics owned by an agent, then delete the topics.
// Sequence (per topic):
//   1. fetchTopicOffsets — discover partition high-water marks
//   2. deleteTopicRecords — advance log-start-offset to high-water mark
//   3. deleteTopics       — remove the topic entirely
//
// Returns the list of topic names that were targeted.
// Throws if the purge step fails so that the caller can decide whether to
// proceed with topic deletion (the DELETE handler treats this as fatal).
async function deleteTopicsForAgent(agentId) {
  const agentsPath = safeJoin(SAMPLES_DIR, agentId, 'agents.json');
  let agentsJson;
  try {
    agentsJson = JSON.parse(await fs.readFile(agentsPath, 'utf8'));
  } catch (err) {
    if (err.code === 'ENOENT') return []; // file already gone — nothing to do
    throw err;
  }
  const topics = [...collectTopicsFromAgentsJson(agentsJson)];
  if (topics.length === 0) return [];

  const admin = kafka.admin();
  try {
    await admin.connect();

    // Only touch topics that still exist: a missing topic makes KafkaJS retry UNKNOWN_TOPIC_OR_PARTITION
    // for ~10 s per topic before giving up, which would make this call (and the DELETE request) take minutes
    // when /stop already removed the topics.
    const existing = new Set(await admin.listTopics());
    const present = topics.filter(t => existing.has(t));
    for (const t of topics) {
      if (!existing.has(t)) console.log(`[topics] Purge skipped for topic=${t} (already absent)`);
    }
    if (present.length === 0) return topics;

    // ── Step A: Purge messages from every topic ────────────────────────────
    // All purges run sequentially so a failure on one topic stops the loop
    // and prevents the subsequent deleteTopics call.
    for (const topic of present) {
      await purgeTopicMessages(admin, topic);
    }

    // ── Step B: Delete the topics ─────────────────────────────────────────
    try {
      await admin.deleteTopics({ topics: present });
      console.log(`[topics] Deleted for agentId=${agentId}: ${present.join(', ')}`);
    } catch (err) {
      if (isUnknownTopicError(err)) {
        console.log(`[topics] Some topics already absent for agentId=${agentId} (non-fatal)`);
      } else {
        throw err;
      }
    }

    return topics;
  } finally {
    await admin.disconnect().catch(() => {});
  }
}

// ── PTF job restart helper ────────────────────────────────────────────────────
//
// When the PTF (Process Table Function) runtime is active, every scenario
// execution must start from a clean Flink state.  The sequence mirrors what
// scripts/launch-demo-scenario-ptf.sh does:
//
//   1. Cancel the running job (no savepoint).
//   2. Reset each agent's Kafka consumer-group offsets to the latest position
//      so the fresh job does not replay events from the previous scenario.
//   3. Re-submit the job (same JAR / entry-class / args as the original start).
//   4. Wait until the job is RUNNING before returning.
//
// Throws on any unrecoverable error so the caller can surface a 500.

/**
 * Moves every agent's Kafka consumer-group offsets to the latest position.
 * The consumer-group id convention is "agent-<agentId>" (AgentSqlPipelineBuilder).
 * Non-fatal: a missing / empty group is skipped with a warning.
 *
 * @param {object} agentsJson  Parsed agents.json
 */
async function ptfResetConsumerOffsets(agentsJson) {
  const agents = agentsJson?.agents || [];
  if (agents.length === 0) return;

  // Collect all inbound topic names for this descriptor
  const topicNames = [...collectTopicsFromAgentsJson(agentsJson)]
    .filter(t => {
      // Only inbound (subscription) topics need a consumer-group offset reset;
      // outbound changelog topics are written by Flink, not consumed.
      // collectTopicsFromAgentsJson returns ALL topics — we keep only those that
      // appear in at least one agent's subscriptions.
      const allSubTopics = new Set(
        agents.flatMap(a => (a.subscriptions || []).map(s => s.topic).filter(Boolean))
      );
      return allSubTopics.has(t);
    });

  if (topicNames.length === 0) return;

  const admin = kafka.admin();
  try {
    await admin.connect();
    for (const agent of agents) {
      const groupId = `agent-${agent.agentId}`;
      for (const topic of topicNames) {
        try {
          await admin.resetOffsets({ groupId, topic, earliest: false });
          console.log(`[ptf] Consumer group '${groupId}' reset to latest on topic '${topic}'`);
        } catch (err) {
          // Group may not exist yet on first run — non-fatal
          console.warn(`[ptf] Could not reset offsets for group '${groupId}' topic '${topic}': ${err.message}`);
        }
      }
    }
  } finally {
    await admin.disconnect().catch(() => {});
  }
}

/**
 * Polls Flink /jobs/overview until a job with the given name is RUNNING,
 * or the timeout expires.
 *
 * @param {string} jobName
 * @param {{ timeoutMs?: number, pollIntervalMs?: number }} [opts]
 * @returns {Promise<{ running: boolean, reason?: string }>}
 */
async function waitForFlinkJobRunning(jobName, { timeoutMs = 120_000, pollIntervalMs = 2_000 } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${FLINK_URL}/jobs/overview`, { signal: AbortSignal.timeout(5000) });
      if (res.ok) {
        const { jobs } = await res.json();
        if ((jobs || []).some(j => j.name === jobName && j.state === 'RUNNING')) {
          return { running: true };
        }
      }
    } catch (err) {
      console.warn(`[ptf] Poll error waiting for job '${jobName}': ${err.message}`);
    }
    await new Promise(r => setTimeout(r, pollIntervalMs));
  }
  return { running: false, reason: `job '${jobName}' not RUNNING after ${timeoutMs}ms` };
}

/**
 * Restarts the PTF job for the given use-case from scratch:
 *   1. Cancel any active job (no savepoint).
 *   2. Reset consumer-group offsets to latest.
 *   3. Re-submit the job.
 *   4. Wait for RUNNING.
 *
 * @param {string} useCase   use-case folder name (= agentId)
 * @param {object} agentsJson  Parsed agents.json for the use-case
 */
async function ptfRestartJob(useCase, agentsJson) {
  if (!FLINK_URL) throw new Error('FLINK_URL is not configured — cannot restart PTF job');

  const descriptor  = await getUseCaseDescriptor(useCase);
  const flinkJobName = descriptor?.flinkJobName || `${useCase}-job`;

  // ── Step 1: Cancel any active job ─────────────────────────────────────────
  const stored = agentJobState.get(useCase);
  let jobId = stored?.jobId ?? null;

  // Also check Flink directly in case the job was started outside the BFF
  if (!jobId) {
    try {
      const overviewRes = await fetch(`${FLINK_URL}/jobs/overview`, { signal: AbortSignal.timeout(5000) });
      if (overviewRes.ok) {
        const { jobs } = await overviewRes.json();
        const ACTIVE = new Set(['RUNNING', 'RESTARTING', 'CREATED', 'INITIALIZING', 'RECONCILING', 'CANCELLING', 'FAILING', 'SUSPENDED']);
        const match = (jobs || []).find(j => j.name === flinkJobName && ACTIVE.has(j.state));
        if (match) jobId = match.jid;
      }
    } catch (err) {
      console.warn(`[ptf] Flink overview lookup failed for useCase=${useCase}: ${err.message}`);
    }
  }

  if (jobId) {
    console.log(`[ptf] Cancelling job ${jobId} for useCase=${useCase} (no savepoint)...`);
    const cancelRes = await fetch(`${FLINK_URL}/jobs/${jobId}?mode=cancel`, {
      method: 'PATCH',
      signal: AbortSignal.timeout(10000),
    });
    if (!cancelRes.ok && cancelRes.status !== 404) {
      const text = await cancelRes.text();
      throw new Error(`PTF job cancel failed (${cancelRes.status}): ${text}`);
    }

    const pollResult = await waitForFlinkJobTerminal(jobId, { timeoutMs: 120_000 });
    if (!pollResult.terminal) {
      throw new Error(`PTF job ${jobId} did not terminate: ${pollResult.reason} (last state: ${pollResult.state})`);
    }
    console.log(`[ptf] Job ${jobId} cancelled (state: ${pollResult.state})`);
  } else {
    console.log(`[ptf] No active job found for useCase=${useCase} — skipping cancel`);
  }

  // ── Step 2: Reset consumer-group offsets to latest ─────────────────────────
  await ptfResetConsumerOffsets(agentsJson);

  // ── Step 3: Re-submit the job ─────────────────────────────────────────────
  const jarId = await resolveFlinkJarId();
  const submitRes = await fetch(`${FLINK_URL}/jars/${jarId}/run`, {
    method:  'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      entryClass:      resolveFlinkEntryClass('ptf'),
      programArgsList: [KAFKA_BROKER, `samples/${useCase}/agents.json`, flinkJobName],
      flinkConfiguration: { 'pipeline.name': flinkJobName },
    }),
    signal: AbortSignal.timeout(30000),
  });

  if (!submitRes.ok) {
    const text = await submitRes.text();
    throw new Error(`PTF job re-submit failed (${submitRes.status}): ${text}`);
  }

  const { jobid: newJobId } = await submitRes.json();
  const newState = { jobId: newJobId, startedAt: Date.now(), runtime: 'ptf' };
  agentJobState.set(useCase, newState);
  await persistAgentJobState(useCase, newState);
  await snapshotPtfSql(useCase, newJobId);
  console.log(`[ptf] Re-submitted job for useCase=${useCase} jobId=${newJobId}`);

  // ── Step 4: Wait for the job to be RUNNING ────────────────────────────────
  const runResult = await waitForFlinkJobRunning(flinkJobName);
  if (!runResult.running) {
    throw new Error(`PTF job re-start timed out: ${runResult.reason}`);
  }
  console.log(`[ptf] Job '${flinkJobName}' is RUNNING — waiting ${PTF_STARTUP_WAIT_MS}ms for Kafka sources to initialise...`);
  // The Kafka source subtasks need additional time after RUNNING to join the
  // consumer group, complete partition rebalance, and start polling from the
  // committed offset.  Without this wait the first scenario events arrive
  // before the consumer is ready and are silently missed.
  // This matches the STARTUP_WAIT sleep in scripts/launch-demo-scenario-ptf.sh.
  await new Promise(r => setTimeout(r, PTF_STARTUP_WAIT_MS));
  console.log(`[ptf] Kafka sources ready — proceeding with scenario events`);
}

// Poll GET /jobs/:jobId until the job reaches a terminal state or the timeout
// expires.  Returns { terminal: true, state } on success, or
// { terminal: false, state, reason } when the timeout is reached.
//
// Terminal Flink states: CANCELED, FINISHED, FAILED, SUSPENDED.
// If the job no longer exists (Flink 404) it is treated as already-terminal
// (CANCELED) so that callers can proceed with cleanup.
//
// timeout defaults to 60 000 ms (1 minute); pollIntervalMs defaults to 1 000 ms.
async function waitForFlinkJobTerminal(jobId, { timeoutMs = 60_000, pollIntervalMs = 1_000 } = {}) {
  const TERMINAL = new Set(['CANCELED', 'FINISHED', 'FAILED', 'SUSPENDED']);
  const deadline = Date.now() + timeoutMs;
  let lastState  = null;

  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${FLINK_URL}/jobs/${jobId}`, {
        signal: AbortSignal.timeout(5000),
      });

      if (res.status === 404) {
        // Job no longer exists — treat as already terminated
        console.log(`[agents] Flink job ${jobId} not found (already gone) — treating as CANCELED`);
        return { terminal: true, state: 'CANCELED' };
      }

      if (res.ok) {
        const job = await res.json();
        lastState = job.state;
        if (TERMINAL.has(lastState)) {
          console.log(`[agents] Flink job ${jobId} reached terminal state ${lastState}`);
          return { terminal: true, state: lastState };
        }
        console.log(`[agents] Flink job ${jobId} state=${lastState} — waiting...`);
      }
    } catch (err) {
      // Network hiccup — keep polling
      console.warn(`[agents] Poll error for Flink job ${jobId}: ${err.message}`);
    }

    await new Promise(r => setTimeout(r, pollIntervalMs));
  }

  return { terminal: false, state: lastState, reason: `timed out after ${timeoutMs}ms` };
}

// Resolve the Flink JAR id already uploaded, or upload it now
async function resolveFlinkJarId() {
  if (!FLINK_URL) throw new Error('FLINK_URL is not configured');
  if (!JAR_PATH)  throw new Error('JAR_PATH is not configured');

  // Check for already-uploaded JAR.
  // Compare by size as a lightweight version guard: if the on-disk JAR differs
  // in size from the uploaded one, re-upload so a new build is never silently
  // ignored.  Size mismatches are cheap to detect and sufficient in practice.
  const listRes = await fetch(`${FLINK_URL}/jars`, { signal: AbortSignal.timeout(5000) });
  if (listRes.ok) {
    const { files } = await listRes.json();
    const existing = (files || []).find(f => (f.name || '').includes('event-rule-backend'));
    if (existing) {
      // Verify the on-disk JAR size matches the uploaded file size.
      let localSize = null;
      try {
        const stat = require('fs').statSync(JAR_PATH);
        localSize = stat.size;
      } catch { /* stat failed — skip size check and reuse */ }
      const uploadedSize = existing.size ?? null; // Flink /jars response includes `size` in bytes
      if (localSize === null || uploadedSize === null || localSize === uploadedSize) {
        console.log(`[flink] Reusing uploaded JAR id=${existing.id} (size match or unverifiable)`);
        return existing.id;
      }
      console.log(`[flink] Local JAR size (${localSize}) differs from uploaded (${uploadedSize}) — re-uploading`);
    }
  }

  // Upload the JAR
  console.log(`[flink] Uploading JAR from ${JAR_PATH}`);
  const jarBuffer = await fs.readFile(JAR_PATH);
  const { FormData, Blob } = await import('node:buffer').catch(() => ({}));
  // FormData / Blob available in Node 18+; fall back to raw multipart if not
  let uploadRes;
  try {
    const form = new (globalThis.FormData || FormData)();
    form.append('jarfile', new (globalThis.Blob || Blob)([jarBuffer], { type: 'application/java-archive' }), 'event-rule-backend.jar');
    uploadRes = await fetch(`${FLINK_URL}/jars/upload`, { method: 'POST', body: form, signal: AbortSignal.timeout(30000) });
  } catch {
    // Node <18 fallback: manual multipart
    const boundary = '----FlinkJarUpload';
    const header = Buffer.from(
      `--${boundary}\r\nContent-Disposition: form-data; name="jarfile"; filename="event-rule-backend.jar"\r\nContent-Type: application/java-archive\r\n\r\n`
    );
    const footer = Buffer.from(`\r\n--${boundary}--\r\n`);
    const body = Buffer.concat([header, jarBuffer, footer]);
    uploadRes = await fetch(`${FLINK_URL}/jars/upload`, {
      method: 'POST',
      headers: { 'Content-Type': `multipart/form-data; boundary=${boundary}` },
      body,
      signal: AbortSignal.timeout(30000),
    });
  }

  if (!uploadRes.ok) {
    const text = await uploadRes.text();
    throw new Error(`JAR upload failed ${uploadRes.status}: ${text}`);
  }
  const { filename } = await uploadRes.json();
  // Flink's run endpoint expects the full basename including the .jar extension,
  // e.g. "620679bf-1d7e-4ffb-ab68-447f2aa45c14_event-rule-backend.jar"
  // path.basename without a second arg preserves the extension — matches GET /jars[].id
  const jarId = path.basename(filename);
  console.log(`[flink] JAR uploaded successfully, id=${jarId}`);
  return jarId;
}

// ── POST /api/agents — save descriptor files ──────────────────────────────────
/**
 * Body: { useCaseId: string, descriptor: object, mode?: "replace"|"append" }
 *
 * mode="replace" (default): overwrites agents.json with the submitted descriptor.
 *   Behaviour is identical to the original implementation.
 *
 * mode="append": merges the submitted descriptor's agents into an existing
 *   agents.json.  If the file does not yet exist, falls back to "replace".
 *   Returns 409 when an incoming agentId already exists in the file.
 *   Does NOT block on a running job (the file write succeeds; the caller must
 *   restart the job).  Returns restartRequired:true when a job is running.
 *
 * Writes samples/<useCaseId>/agents.json, then ensures all referenced Kafka topics exist.
 */
app.post('/api/agents', async (req, res) => {
  const { useCaseId, descriptor, mode = 'replace' } = req.body || {};

  if (!isValidAgentId(useCaseId))
    return res.status(400).json({ error: 'useCaseId must be 1-64 alphanumeric/hyphen/underscore characters' });
  if (!descriptor || typeof descriptor !== 'object')
    return res.status(400).json({ error: 'descriptor must be a non-null object' });
  if (mode !== 'replace' && mode !== 'append')
    return res.status(400).json({ error: 'mode must be "replace" or "append"' });
  // Guard: 'patch' is handled by the dedicated PATCH endpoint, not here.

  // In replace mode, block while the job is running (existing behaviour).
  // In append mode, allow the file write and surface restartRequired instead.
  if (mode === 'replace' && await isAgentActivelyRunning(useCaseId)) {
    return res.status(409).json({
      error: `Agent '${useCaseId}' is currently running. Stop the Flink job before publishing a new descriptor.`,
    });
  }

  try {
    const dir = safeJoin(SAMPLES_DIR, useCaseId);
    await fs.mkdir(dir, { recursive: true });

    let finalDescriptor = descriptor;

    if (mode === 'append') {
      const agentsPath = path.join(dir, 'agents.json'); // dir already validated via safeJoin
      let existing = null;
      try {
        existing = JSON.parse(await fs.readFile(agentsPath, 'utf8'));
      } catch (err) {
        if (err.code !== 'ENOENT') {
          return res.status(400).json({ error: 'CORRUPT_AGENTS_JSON', detail: err.message });
        }
        // File does not exist — fall back to replace behaviour
        existing = null;
      }

      if (existing) {
        // Duplicate agentId guard: reject if any incoming agentId already exists
        const existingIds = new Set((existing.agents || []).map(a => a.agentId));
        for (const incoming of (descriptor.agents || [])) {
          if (existingIds.has(incoming.agentId)) {
            return res.status(409).json({
              error: 'DUPLICATE_AGENT_ID',
              agentId: incoming.agentId,
              detail: `Agent '${incoming.agentId}' already exists in use-case '${useCaseId}'. Choose a different Agent ID.`,
            });
          }
        }
        // Merge: submitted descriptor's agents appended after existing agents.
        // Submitted top-level parallelism takes precedence when provided.
        const mergedAgents = [...(existing.agents || []), ...(descriptor.agents || [])];
        finalDescriptor = { ...dropDeclaredTopics(existing), agents: mergedAgents };
        if (descriptor.parallelism != null) finalDescriptor.parallelism = descriptor.parallelism;
      }
    }

    const validation = validateAgentDescriptor(finalDescriptor);
    if (!validation.valid) {
      return res.status(400).json({
        error: 'DESCRIPTOR_VALIDATION_ERROR',
        message: validation.errors.join('; '),
        details: validation.errors,
      });
    }

    await fs.writeFile(path.join(dir, 'agents.json'), JSON.stringify(finalDescriptor, null, 2), 'utf8');

    await ensureTopicsForDescriptor(buildUseCaseDescriptor(useCaseId, finalDescriptor)).catch(err =>
      console.warn(`[agents] topic ensure failed (non-fatal): ${err.message}`)
    );

    // Inform the caller whether the Flink job needs a restart to pick up the change.
    const restartRequired = mode === 'append' && (await isAgentActivelyRunning(useCaseId));

    console.log(`[agents] Saved descriptor for useCaseId=${useCaseId} mode=${mode}`);
    res.status(201).json({
      saved: true,
      useCaseId,
      path: `samples/${useCaseId}/agents.json`,
      restartRequired,
    });
  } catch (err) {
    console.error('[agents] Save error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ── GET /api/agents — list all saved agent descriptors ───────────────────────
/**
 * Returns an array of every samples/<id>/agents.json that exists, shaped as:
 *   [{ id, name, agentId, agentCount, agents: [{agentId, name}] }]
 * where `id` is the folder name (use-case key), `name` is the human display
 * name (first agent for single-agent, use-case ID for multi-agent), `agentId`
 * is agents[0].agentId (backward compat), `agentCount` is the total number of
 * agents, and `agents` is the lightweight list of all agents.
 */
app.get('/api/agents', async (req, res) => {
  try {
    const entries = await fs.readdir(SAMPLES_DIR, { withFileTypes: true });
    const result = [];
    for (const entry of entries) {
      if (!entry.isDirectory()) continue;
      try {
        // Use safeJoin so symlinks whose resolved path escapes SAMPLES_DIR are rejected.
        const agentsFilePath = safeJoin(SAMPLES_DIR, entry.name, 'agents.json');
        const raw = await fs.readFile(agentsFilePath, 'utf8');
        const parsed = JSON.parse(raw);
        const allAgents = parsed.agents || [];
        const first = allAgents[0] || {};
        const agentCount = allAgents.length;
        // Read the agents.json mtime to expose a real last-modified timestamp.
        let lastModified = null;
        try {
          const stat = await fs.stat(agentsFilePath);
          lastModified = stat.mtime.toISOString();
        } catch { /* stat failed — leave null */ }
        // Prefer the top-level name declared in agents.json (mirrors the use-case selector
        // tile), then fall back to agents[0].name for single-agent jobs, then to the folder name.
        const name = (typeof parsed.name === 'string' && parsed.name.trim())
          || (agentCount === 1 ? (first.name || entry.name) : entry.name.replace(/[-_]+/g, ' ').replace(/\b\w/g, c => c.toUpperCase()));
        result.push({
          id:          entry.name,
          name,
          description: (typeof parsed.description === 'string' && parsed.description) || undefined,
          agentId:     first.agentId || entry.name,   // backward compat field
          agentCount,
          agents:      allAgents.map(a => ({ agentId: a.agentId || '', name: a.name || '' })),
          lastModified,
        });
      } catch { /* no agents.json — skip */ }
    }
    res.json(result);
  } catch (err) {
    console.error('[agents] List error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ── GET /api/agents/:id — read back the saved agents.json ────────────────────
app.get('/api/agents/:id', async (req, res) => {
  const { id } = req.params;
  if (!isValidAgentId(id)) return res.status(400).json({ error: 'Invalid agent id' });
  try {
    const content = await fs.readFile(safeJoin(SAMPLES_DIR, id, 'agents.json'), 'utf8');
    res.json(JSON.parse(content));
  } catch (err) {
    if (err.code === 'ENOENT') return res.status(404).json({ error: `Agent '${id}' not found` });
    res.status(500).json({ error: err.message });
  }
});

// ── PATCH /api/agents/:useCaseId/agents/:agentId — replace one agent in-place ─
/**
 * Replaces a single agent (identified by :agentId) within an existing
 * agents.json without disturbing sibling agents.  Used by wizard edit mode.
 *
 * Body: { descriptor: <single AgentDescriptor object> }
 *
 * Blocks while the use-case job is actively running (same guard as POST).
 * Returns 404 when the use-case or the agentId does not exist.
 * Returns 409 when the job is running.
 */
app.patch('/api/agents/:useCaseId/agents/:agentId', async (req, res) => {
  const { useCaseId, agentId } = req.params;
  if (!isValidAgentId(useCaseId)) return res.status(400).json({ error: 'Invalid useCaseId' });
  if (!isValidAgentId(agentId))   return res.status(400).json({ error: 'Invalid agentId' });

  const { descriptor, useCaseProperties } = req.body || {};
  if (!descriptor || typeof descriptor !== 'object')
    return res.status(400).json({ error: 'descriptor must be a non-null object' });

  if (await isAgentActivelyRunning(useCaseId)) {
    return res.status(409).json({
      error: `Use-case '${useCaseId}' is currently running. Stop the Flink job before editing an agent.`,
    });
  }

  const agentsPath = safeJoin(SAMPLES_DIR, useCaseId, 'agents.json');
  let existing;
  try {
    existing = JSON.parse(await fs.readFile(agentsPath, 'utf8'));
  } catch (err) {
    if (err.code === 'ENOENT') return res.status(404).json({ error: `Use-case '${useCaseId}' not found` });
    return res.status(500).json({ error: err.message });
  }

  const idx = (existing.agents || []).findIndex(a => a.agentId === agentId);
  if (idx === -1) return res.status(404).json({ error: 'AGENT_NOT_FOUND', agentId });

  // Replace only the matched agent; leave all others untouched.
  existing.agents[idx] = descriptor;
  existing = applyUseCaseProperties(dropDeclaredTopics(existing), useCaseProperties);

  try {
    await fs.writeFile(agentsPath, JSON.stringify(existing, null, 2), 'utf8');
    await ensureTopicsForDescriptor(buildUseCaseDescriptor(useCaseId, existing)).catch(err =>
      console.warn(`[agents] topic ensure failed (non-fatal): ${err.message}`)
    );
    console.log(`[agents] Updated agentId=${agentId} in useCaseId=${useCaseId}`);
    res.json({ updated: true, useCaseId, agentId });
  } catch (err) {
    console.error('[agents] Patch error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ── DELETE /api/agents/:useCaseId/agents/:agentId — remove one agent ──────────
/**
 * Removes a single agent (identified by :agentId) from an existing agents.json.
 *
 * Lifecycle semantics:
 *   • agents remain  → write updated agents.json; do NOT stop
 *     the job or delete topics; return restartRequired:true.
 *   • last agent removed → delegates to the full use-case delete path (stops job,
 *     purges + deletes topics, removes files and directory).
 *
 * Blocks while the use-case job is running (the user must stop first).
 */
app.delete('/api/agents/:useCaseId/agents/:agentId', async (req, res) => {
  const { useCaseId, agentId } = req.params;
  if (!isValidAgentId(useCaseId)) return res.status(400).json({ error: 'Invalid useCaseId' });
  if (!isValidAgentId(agentId))   return res.status(400).json({ error: 'Invalid agentId' });

  if (await isAgentActivelyRunning(useCaseId)) {
    return res.status(409).json({
      error: `Use-case '${useCaseId}' is currently running. Stop the Flink job before removing an agent.`,
    });
  }

  const dir        = safeJoin(SAMPLES_DIR, useCaseId);
  const agentsPath = path.join(dir, 'agents.json'); // dir already validated via safeJoin
  let existing;
  try {
    existing = JSON.parse(await fs.readFile(agentsPath, 'utf8'));
  } catch (err) {
    if (err.code === 'ENOENT') return res.status(404).json({ error: `Use-case '${useCaseId}' not found` });
    return res.status(500).json({ error: err.message });
  }

  const before = existing.agents || [];
  const after  = before.filter(a => a.agentId !== agentId);
  if (after.length === before.length)
    return res.status(404).json({ error: 'AGENT_NOT_FOUND', agentId });

  // ── Last agent: full use-case teardown ─────────────────────────────────────
  if (after.length === 0) {
    // Purge + delete Kafka topics, then remove all descriptor files.
    let topicsDeleted = [];
    try {
      topicsDeleted = await deleteTopicsForAgent(useCaseId);
    } catch (err) {
      return res.status(500).json({ error: `Kafka topic purge/delete failed: ${err.message}` });
    }
    const filesToRemove = ['agents.json', '.job-state.json', PTF_SQL_FILE];
    const removed = [];
    for (const fname of filesToRemove) {
      try { await fs.unlink(path.join(dir, fname)); removed.push(fname); }
      catch (e) { if (e.code !== 'ENOENT') console.warn(`[agents] Could not remove ${fname}: ${e.message}`); }
    }
    try { const rem = await fs.readdir(dir); if (rem.length === 0) await fs.rmdir(dir); } catch { /* ignore */ }
    console.log(`[agents] Removed last agent '${agentId}' from useCaseId=${useCaseId}; deleted use-case`);
    return res.json({ deleted: true, useCaseId, agentId, agentsRemaining: 0, topicsDeleted });
  }

  // ── Sibling agents remain: update files only ───────────────────────────────
  try {
    existing.agents = after;
    await fs.writeFile(agentsPath, JSON.stringify(dropDeclaredTopics(existing), null, 2), 'utf8');
    console.log(`[agents] Removed agentId=${agentId} from useCaseId=${useCaseId}; ${after.length} agent(s) remain`);
    res.json({ deleted: true, useCaseId, agentId, agentsRemaining: after.length, restartRequired: true });
  } catch (err) {
    console.error('[agents] Per-agent delete error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ── POST /api/agents/:id/start — submit Flink job ────────────────────────────
app.post('/api/agents/:id/start', async (req, res) => {
  const { id } = req.params;
  if (!isValidAgentId(id)) return res.status(400).json({ error: 'Invalid agent id' });
  if (!FLINK_URL) return res.status(503).json({ error: 'FLINK_URL not configured — Flink unavailable' });

  // Block deploy while the agent is already actively running
  if (await isAgentActivelyRunning(id)) {
    return res.status(409).json({
      error: `Agent '${id}' is currently running. Stop the Flink job before deploying a new version.`,
    });
  }

  try {
    await fs.access(safeJoin(SAMPLES_DIR, id, 'agents.json'));
  } catch {
    return res.status(404).json({ error: `agents.json not found for '${id}' — save first` });
  }

  try {
    // Validate the descriptor before submitting to Flink
    const agentsJson = JSON.parse(await fs.readFile(safeJoin(SAMPLES_DIR, id, 'agents.json'), 'utf8'));
    const validation = validateAgentDescriptor(agentsJson);
    if (!validation.valid) {
      return res.status(400).json({
        error: `Agent descriptor validation failed: ${validation.errors.join('; ')}`,
        details: validation.errors,
      });
    }

    // Ensure all topics referenced by this agent's descriptor exist before starting.
    // createTopics() is idempotent — it silently skips topics that already exist.
    try {
      const topicNames = [...collectTopicsFromAgentsJson(agentsJson)];
      if (topicNames.length > 0) {
        const admin = kafka.admin();
        try {
          await admin.connect();
          await admin.createTopics({
            waitForLeaders: true,
            topics: topicNames.map(t => ({ topic: t, numPartitions: TOPIC_PARTITIONS, replicationFactor: TOPIC_REPLICATION })),
          });
          console.log(`[topics] Pre-start ensure for agentId=${id}: ${topicNames.join(', ')}`);
        } finally {
          await admin.disconnect().catch(() => {});
        }
      }
    } catch (err) {
      console.warn(`[topics] Pre-start topic ensure failed (non-fatal): ${err.message}`);
    }

    const jarId = await resolveFlinkJarId();

    // Job name: the flinkJobName of agents.json (editable in the wizard), else <id>-job.
    // Status / stop lookups match running jobs by this same name.
    const flinkJobName = (await getUseCaseDescriptor(id))?.flinkJobName || `${id}-job`;

    const submitRes = await fetch(`${FLINK_URL}/jars/${jarId}/run`, {
      method:  'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        entryClass:      resolveFlinkEntryClass(req.body?.runtime || req.body?.flinkRuntime),
        // args[0] = Kafka bootstrap servers, args[1] = descriptor path
        // AgentBasedDataStreamJob / AgentBasedPTFJob read args via programArgsList fallback
        // args[0] = Kafka bootstrap servers
        // args[1] = descriptor path  (samples/<id>/agents.json)
        // args[2] = Flink job name   (agents.json flinkJobName, default <id>-job)
        programArgsList: [KAFKA_BROKER, `samples/${id}/agents.json`, flinkJobName],
        flinkConfiguration: {
          'pipeline.name': flinkJobName,
        },
      }),
      signal: AbortSignal.timeout(30000),
    });

    if (!submitRes.ok) {
      const text = await submitRes.text();
      let message = text;
      try {
        const parsed = JSON.parse(text);
        if (Array.isArray(parsed.errors) && parsed.errors.length > 0) {
          message = extractFlinkRootCause(parsed.errors[0]);
        } else if (parsed.error) {
          message = extractFlinkRootCause(parsed.error);
        } else {
          message = extractFlinkRootCause(text);
        }
      } catch { /* use raw text */ }
      return res.status(submitRes.status >= 400 && submitRes.status < 600 ? submitRes.status : 500).json({
        error: `Flink submit failed: ${message}`,
      });
    }

    const entryClass = resolveFlinkEntryClass(req.body?.runtime || req.body?.flinkRuntime);
    const activeRuntime = entryClass.includes('ptf') ? 'ptf' : 'datastream';
    const { jobid } = await submitRes.json();
    const state = { jobId: jobid, startedAt: Date.now(), runtime: activeRuntime };
    agentJobState.set(id, state);
    await persistAgentJobState(id, state);
    // PTF only: store the SQL the job runs so the dashboard can show it (SQL View).
    // A snapshot left over from an earlier PTF deployment must not outlive a DataStream one.
    if (activeRuntime === 'ptf') await snapshotPtfSql(id, jobid);
    else await removePtfSqlSnapshot(id);

    console.log(`[agents] Started Flink job (${activeRuntime}) for agentId=${id} jobId=${jobid}`);
    res.status(202).json({ started: true, jobId: jobid, agentId: id, runtime: activeRuntime });
  } catch (err) {
    console.error('[agents] Start error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ── GET /api/agents/:id/sql — SQL of the PTF job deployed for this use case ───
//
// Returns the snapshot stored when the job was deployed (see snapshotPtfSql):
//   { agentId, jobId, script, statements, dialect, generatedAt, chainingEnabled, stale }
// `statements` is null for snapshots written before it was introduced.
// `stale` is true when agents.json has changed (or is gone) since the deployment, i.e.
// the running job no longer reflects the descriptor on disk.
//   400 invalid id · 404 no snapshot · 409 the job does not run on the PTF runtime
app.get('/api/agents/:id/sql', async (req, res) => {
  const { id } = req.params;
  if (!isValidAgentId(id)) return res.status(400).json({ error: 'Invalid agent id' });

  const stored = agentJobState.get(id);
  if (stored && stored.runtime !== 'ptf') {
    return res.status(409).json({ error: `Agent '${id}' is not deployed on the PTF runtime` });
  }

  const snapshot = await readPtfSqlSnapshot(id);
  if (!snapshot || typeof snapshot.script !== 'string') {
    return res.status(404).json({ error: `No SQL available for '${id}' — deploy it on the PTF runtime first` });
  }

  let stale = true;
  try {
    const raw = await fs.readFile(safeJoin(SAMPLES_DIR, id, 'agents.json'), 'utf8');
    stale = crypto.createHash('sha256').update(raw).digest('hex') !== snapshot.descriptorHash;
  } catch { /* descriptor missing or unreadable — stale */ }

  res.json({
    agentId:         id,
    jobId:           snapshot.jobId ?? stored?.jobId ?? null,
    script:          snapshot.script,
    statements:      Array.isArray(snapshot.statements) ? snapshot.statements : null,
    dialect:         snapshot.dialect,
    generatedAt:     snapshot.generatedAt,
    chainingEnabled: snapshot.chainingEnabled,
    stale,
  });
});

/**
 * Runtime a registered job was deployed with.  Job states persisted before the runtime
 * selector existed carry no `runtime`; the BFF could then only start DataStream jobs, so
 * that is what they are — falling back to the *current* global toggle would mislabel them
 * whenever the toggle is changed after the deployment.
 */
function runtimeOfJobState(stored) {
  return stored && stored.runtime ? stored.runtime : 'datastream';
}

// ── GET /api/agents/:id/status — query Flink job state ───────────────────────
//
// `runtime` is the runtime the job was DEPLOYED with (the source of truth of the dashboard
// deployment-mode badge and of the PTF-only SQL view).  When no job is registered
// (state NOT_STARTED) there is no deployment, and `runtime` only echoes the global toggle
// that the next deployment will use — clients must not treat it as a deployment mode.
app.get('/api/agents/:id/status', async (req, res) => {
  const { id } = req.params;
  if (!isValidAgentId(id)) return res.status(400).json({ error: 'Invalid agent id' });

  const stored = agentJobState.get(id);
  if (!stored) return res.json({ agentId: id, jobId: null, state: 'NOT_STARTED', runtime: flinkRuntime });

  if (!FLINK_URL) return res.json({ agentId: id, jobId: stored.jobId, state: 'UNKNOWN', runtime: runtimeOfJobState(stored), reason: 'FLINK_URL not configured' });

  try {
    const flinkRes = await fetch(`${FLINK_URL}/jobs/${stored.jobId}`, { signal: AbortSignal.timeout(5000) });
    if (!flinkRes.ok) {
      if (flinkRes.status === 404) {
        // Job no longer exists in Flink (container restart or manual cancel).
        // Clear the stale state so the agent is treated as NOT_STARTED and the
        // tile becomes visible again on the selector screen.
        await removeAgentJobState(id);
        console.log(`[agents] Cleared stale job state for agentId=${id} (Flink 404)`);
        return res.json({ agentId: id, jobId: null, state: 'NOT_STARTED', runtime: flinkRuntime });
      }
      return res.status(flinkRes.status).json({ error: `Flink status check failed: ${flinkRes.status}` });
    }
    const job = await flinkRes.json();
    let failureReason = null;
    if (job.state === 'FAILED') {
      try {
        const excRes = await fetch(`${FLINK_URL}/jobs/${stored.jobId}/exceptions`, { signal: AbortSignal.timeout(3000) });
        if (excRes.ok) {
          const excData = await excRes.json();
          const root = excData['root-exception'];
          if (root && typeof root === 'string') {
            failureReason = extractFlinkRootCause(root);
          }
        }
      } catch { /* non-fatal */ }
    }
    res.json({
      agentId: id,
      jobId: stored.jobId,
      state: job.state,
      name: job.name,
      runtime: runtimeOfJobState(stored),
      startedAt: stored.startedAt,
      ...(failureReason && { failureReason }),
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── POST /api/agents/:id/stop — cancel the Flink job and clean up Kafka topics ─
//
// Cancellation sequence:
//   1. Resolve the Flink jobId (agentJobState → Flink overview by job name).
//   2. Cancel the Flink job via PATCH /jobs/:jobId?mode=cancel (FIRST, to prevent
//      TaskManager source errors/restarts from missing Kafka topics).
//      Flink 202 = accepted; 404 = already gone — both treated as success.
//   3. Poll GET /jobs/:jobId until the job reaches a terminal state (CANCELED,
//      FINISHED, FAILED, SUSPENDED) or a 60-second timeout is reached.
//      If the poll times out the handler returns 500 so the caller can retry.
//   4. Purge and delete all Kafka topics owned by this agent AFTER Flink execution
//      has terminated. Missing topics are silently ignored (idempotent).
//   5. Clear all agent-scoped runtime state:
//        • agentJobState (in-memory + .job-state.json on disk)
//        • activeConsumers (Kafka consumer used by the polling event feed)
//        • eventStore (in-memory event ring-buffer shown in the dashboard)
//
// Resolution order for the Flink jobId:
//   1. BFF agentJobState (set when the job was started via /api/agents/:id/start)
//   2. Flink /jobs/overview lookup by descriptor.flinkJobName (covers jobs started
//      externally — e.g. by a Docker job-submitter — that bypassed the BFF start
//      endpoint and therefore have no entry in agentJobState)
//
// Idempotency: if no running Flink job is found the handler skips steps 2/3 and
// proceeds directly to topic cleanup and step 5.
app.post('/api/agents/:id/stop', async (req, res) => {
  const { id } = req.params;
  if (!isValidAgentId(id)) return res.status(400).json({ error: 'Invalid agent id' });
  // Note: when FLINK_URL is not configured we skip Flink steps (1-3) but still
  // perform all local cleanup (steps 4-5) so the agent can be stopped correctly.
  //
  // deleteTopics (default true) — set to false to skip Kafka topic deletion.
  // Callers that want to preserve topics (e.g. hand-authored use-cases whose topics
  // are shared with the Flink cluster) can pass { deleteTopics: false } in the body.
  const deleteTopics = req.body?.deleteTopics !== false;

  // ── Step 1: Resolve Flink jobId ──────────────────────────────────────────────
  let jobId = agentJobState.get(id)?.jobId ?? null;

  if (!jobId && FLINK_URL) {
    // No BFF-managed state — look up by job name in Flink
    try {
      const descriptor = await getUseCaseDescriptor(id);
      const jobName    = descriptor?.flinkJobName;
      if (jobName) {
        const overviewRes = await fetch(`${FLINK_URL}/jobs/overview`, { signal: AbortSignal.timeout(5000) });
        if (overviewRes.ok) {
          const { jobs } = await overviewRes.json();
          const ACTIVE = new Set(['RUNNING', 'RESTARTING', 'CREATED', 'INITIALIZING', 'RECONCILING']);
          const match  = (jobs || []).find(j => j.name === jobName && ACTIVE.has(j.state));
          if (match) jobId = match.jid;
        }
      }
    } catch (err) {
      console.warn(`[agents] Flink overview lookup failed for agentId=${id}: ${err.message}`);
    }
  }

  // ── Step 2: Cancel Flink job (skip when already gone or Flink not configured) ─
  let flinkCancelled = false;
  let flinkState     = null;   // terminal state observed during the poll (null when no job)
  if (jobId && FLINK_URL) {
    try {
      const cancelRes = await fetch(`${FLINK_URL}/jobs/${jobId}?mode=cancel`, {
        method: 'PATCH',
        signal: AbortSignal.timeout(10000),
      });
      // Flink 202 = accepted cancel; 404 = already gone; 409 = already in terminal state (FAILED, FINISHED, CANCELED)
      // All are treated as success for cancel so cleanup can proceed.
      if (!cancelRes.ok && cancelRes.status !== 404 && cancelRes.status !== 409) {
        const text = await cancelRes.text();
        return res.status(cancelRes.status).json({ error: `Flink cancel failed: ${text}` });
      }
      flinkCancelled = cancelRes.ok;
      console.log(`[agents] Stop/cancel for agentId=${id} jobId=${jobId} (status=${cancelRes.status})`);
    } catch (err) {
      console.error('[agents] Stop error:', err.message);
      return res.status(500).json({ error: err.message });
    }

    // ── Step 3: Poll until Flink job reaches a terminal state ──────────────────
    // The PATCH is fire-and-forget (Flink returns 202 immediately). We wait for
    // the job to fully wind down before topic deletion so TaskManagers do not fail
    // or trigger restart cycles on missing topics.
    const pollResult = await waitForFlinkJobTerminal(jobId);
    if (!pollResult.terminal) {
      console.error(`[agents] Flink job ${jobId} did not terminate in time: ${pollResult.reason} (last state: ${pollResult.state})`);
      return res.status(500).json({
        stopped: false,
        jobId,
        agentId: id,
        flinkCancelled,
        flinkState: pollResult.state,
        topicsDeleted: [],
        error: `Flink job did not reach terminal state: ${pollResult.reason} (last state: ${pollResult.state})`,
      });
    }
    flinkState = pollResult.state;
  } else {
    // No running job found — Flink job is already gone (idempotent stop)
    console.log(`[agents] No running Flink job found for agentId=${id} — skipping Flink cancel`);
  }

  // ── Step 4: Purge and delete Kafka topics AFTER cancelling Flink ────────────
  // Skipped when the caller passes deleteTopics:false (e.g. hand-authored samples
  // whose topics are shared with the Flink cluster or contain persistent data).
  let topicsDeleted = [];
  let topicsError   = null;
  if (deleteTopics) {
    try {
      topicsDeleted = await deleteTopicsForAgent(id);
      if (topicsDeleted.length > 0) {
        console.log(`[agents] Post-cancel Kafka cleanup for agentId=${id}: removed ${topicsDeleted.length} topic(s)`);
      }
    } catch (err) {
      topicsError = err.message;
      console.error(`[topics] Kafka cleanup failed for agentId=${id}: ${err.message}`);
    }
  } else {
    console.log(`[agents] Skipping topic deletion for agentId=${id} (deleteTopics:false)`);
  }

  // ── Step 5: Clear all agent-scoped runtime state (guaranteed cleanup) ─────────
  try {
    // a) Persisted job-state file + in-memory agentJobState entry
    await removeAgentJobState(id);

    // b) Active Kafka consumer for this use-case (used by the polling event feed)
    const consumer = activeConsumers.get(id);
    if (consumer) {
      try {
        await consumer.disconnect();
        console.log(`[kafka] Disconnected consumer for agentId=${id} on stop`);
      } catch (err) {
        console.warn(`[kafka] Could not disconnect consumer for agentId=${id} (non-fatal): ${err.message}`);
      }
      activeConsumers.delete(id);
    }

    // c) In-memory event ring-buffer (events shown in the dashboard event feed)
    eventStore.delete(id);

    // d) Entity state snapshot cache for this use-case
    entityStateStore.delete(id);

    // e) In-memory running ruleset override
    adsRouter.resetRunningArchive?.(id);
  } catch (stateErr) {
    console.error(`[agents] Failed to clear runtime state for agentId=${id}:`, stateErr.message);
  }

  if (topicsError) {
    return res.status(500).json({
      stopped: false,
      jobId,
      agentId: id,
      flinkCancelled,
      flinkState,
      topicsDeleted,
      error: `Kafka topic cleanup failed: ${topicsError}`,
    });
  }

  console.log(`[agents] Stopped agentId=${id} jobId=${jobId ?? '(none)'} flinkState=${flinkState ?? '(none)'} topicsDeleted: ${topicsDeleted.join(', ') || 'none'}`);
  res.json({ stopped: true, jobId, agentId: id, flinkCancelled, flinkState, topicsDeleted });
});

// ── DELETE /api/agents/:id — stop job + delete all descriptor files ───────────
/**
 * Cancels any running Flink job for this agent, then removes:
 *   samples/<id>/agents.json
 *   samples/<id>/.job-state.json
 * The directory itself is removed only when it is empty afterwards.
 */
app.delete('/api/agents/:id', async (req, res) => {
  const { id } = req.params;
  if (!isValidAgentId(id)) return res.status(400).json({ error: 'Invalid agent id' });

  // Block delete while the agent is actively running
  if (await isAgentActivelyRunning(id)) {
    return res.status(409).json({
      error: `Agent '${id}' is currently running. Stop the Flink job before deleting the agent.`,
    });
  }

  // deleteTopics (default true) — pass ?deleteTopics=false to preserve Kafka topics.
  const deleteTopicsFlag = req.query?.deleteTopics !== 'false';

  const dir = safeJoin(SAMPLES_DIR, id);

  // 0. Clear all agent-scoped runtime state
  const existingConsumer = activeConsumers.get(id);
  if (existingConsumer) {
    try {
      await existingConsumer.disconnect();
      console.log(`[kafka] Disconnected consumer for agentId=${id}`);
    } catch (err) {
      console.warn(`[kafka] Could not disconnect consumer for agentId=${id} (non-fatal): ${err.message}`);
    }
    activeConsumers.delete(id);
  }
  eventStore.delete(id);

  // 1. Cancel job and wait for terminal state before deleting topics.
  // Flink's Kafka consumer throws UNKNOWN_TOPIC_OR_PARTITION errors if topics
  // are deleted while the job is still running, which can cause restart loops.
  const stored = agentJobState.get(id);
  if (stored && FLINK_URL) {
    try {
      const cancelRes = await fetch(`${FLINK_URL}/jobs/${stored.jobId}?mode=cancel`, {
        method: 'PATCH', signal: AbortSignal.timeout(8000),
      });
      if (cancelRes.ok || cancelRes.status === 404 || cancelRes.status === 409) {
        console.log(`[agents] Cancelled job ${stored.jobId} during delete of agentId=${id}`);
        const pollResult = await waitForFlinkJobTerminal(stored.jobId);
        if (!pollResult.terminal) {
          console.warn(`[agents] Job ${stored.jobId} did not terminate within timeout (last: ${pollResult.state}) — proceeding with delete anyway`);
        }
      }
    } catch (err) {
      console.warn(`[agents] Could not cancel job during delete (non-fatal): ${err.message}`);
    }
    await removeAgentJobState(id);
  }

  // 1.5 Purge and delete Kafka topics owned by this agent.
  //     The purge (deleteTopicRecords) runs first; only on success are the
  //     topics deleted.  A purge failure is surfaced as a 500 so the caller
  //     can retry — file deletion does not proceed in that case.
  //     Skipped when deleteTopics=false is passed as a query param.
  let topicsDeleted = [];
  if (deleteTopicsFlag) {
    try {
      topicsDeleted = await deleteTopicsForAgent(id);
    } catch (err) {
      console.error(`[topics] Purge/delete failed for agentId=${id}: ${err.message}`);
      return res.status(500).json({
        deleted: false,
        agentId: id,
        error: `Kafka topic purge/delete failed: ${err.message}`,
      });
    }
  } else {
    console.log(`[agents] Skipping topic deletion for agentId=${id} (deleteTopics:false)`);
  }

  // 2. Remove descriptor files (fixed list + any co-located .jar files)
  const filesToRemove = ['agents.json', '.job-state.json', PTF_SQL_FILE];
  try {
    const allFiles = await fs.readdir(dir);
    for (const f of allFiles) {
      if (f.endsWith('.jar')) filesToRemove.push(f);
    }
  } catch { /* directory may not exist — fine */ }
  const removed = [];
  const errors  = [];
  for (const fname of filesToRemove) {
    try {
      await fs.unlink(path.join(dir, fname));
      removed.push(fname);
    } catch (err) {
      if (err.code !== 'ENOENT') errors.push(`${fname}: ${err.message}`);
      // ENOENT = file already gone — not an error
    }
  }

  // 3. Remove the directory if now empty
  try {
    const remaining = await fs.readdir(dir);
    if (remaining.length === 0) await fs.rmdir(dir);
  } catch { /* ignore — directory may not exist or may have other files */ }

  if (errors.length > 0) {
    return res.status(500).json({ deleted: false, removed, errors });
  }
  if (removed.length === 0) {
    return res.status(404).json({ error: `Agent '${id}' not found` });
  }

  console.log(`[agents] Deleted agentId=${id}, removed: ${removed.join(', ')}, topicsDeleted: ${topicsDeleted.join(', ') || 'none'}`);
  res.json({ deleted: true, agentId: id, removed, topicsDeleted });
});

// ── POST /api/agents/:id/jar — upload Decision Intelligence ruleset JAR ──────
/**
 * Multipart upload (field name: "jar"). Saves the .jar file to
 * samples/<id>/<originalname> and returns:
 *   { saved: true, filename: string, path: string }
 * where `path` is the value to use as `ruleset.path` in agents.json.
 */
app.post('/api/agents/:id/jar', jarUpload.single('jar'), (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'No jar file received' });
  const { id } = req.params;
  const relPath = `samples/${id}/${req.file.filename}`;
  console.log(`[agents] JAR uploaded for agentId=${id}: ${relPath}`);
  res.status(201).json({ saved: true, filename: req.file.filename, path: relPath });
});


// ── POST /api/agents/:id/project — upload Decision Service project zip ───────
/**
 * Multipart upload (field name: "project"). Saves the .zip file to
 * samples/<id>/di-project/<originalname> and returns:
 *   { saved: true, filename: string, path: string }
 * where `path` is the value to use as `ruleset.project` in agents.json.
 */
app.post('/api/agents/:id/project', projectUpload.single('project'), (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'No project zip received' });
  const { id } = req.params;
  const relPath = `samples/${id}/${PROJECT_DIR_NAME}/${req.file.filename}`;
  console.log(`[agents] Decision Service project uploaded for agentId=${id}: ${relPath}`);
  res.status(201).json({ saved: true, filename: req.file.filename, path: relPath });
});


// ── POST /api/agents/:id/reference — upload an enrichment reference CSV ──────
/**
 * Multipart upload (field name: "reference"). Saves the .csv file to
 * samples/<id>/enrichment/<originalname> and returns:
 *   { saved: true, filename: string, path: string }
 * where `path` is the value to use as `references[].file` in agents.json.
 */
app.post('/api/agents/:id/reference', referenceUpload.single('reference'), (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'No CSV file received' });
  const { id } = req.params;
  const relPath = `samples/${id}/${REFERENCE_DIR_NAME}/${req.file.filename}`;
  console.log(`[agents] Reference CSV uploaded for agentId=${id}: ${relPath}`);
  res.status(201).json({ saved: true, filename: req.file.filename, path: relPath });
});


// ── GET /api/project-file?path=samples/<id>/di-project/<name>.zip ────────────
/**
 * Streams a registered Decision Service project zip (the `ruleset.project` value of
 * an agent) so that the Agent Diagram editor can explore it. The path is resolved
 * inside SAMPLES_DIR; only .zip files can be read.
 */
app.get('/api/project-file', async (req, res) => {
  const rel = String(req.query.path || '').replace(/^\/?samples\//, '');
  if (!rel.toLowerCase().endsWith('.zip')) {
    return res.status(400).json({ error: 'path must point to a .zip file' });
  }
  let file;
  try {
    file = safeJoin(SAMPLES_DIR, rel);
  } catch {
    return res.status(400).json({ error: 'Invalid path' });
  }
  try {
    await fs.access(file);
  } catch {
    return res.status(404).json({ error: 'Decision Service project not found' });
  }
  res.sendFile(file);
});




// Graceful shutdown — shared by SIGTERM (container stop) and SIGINT (Ctrl-C)
async function shutdown(signal) {
  console.log(`${signal} received, shutting down gracefully`);

  // Disconnect all active Kafka consumers
  for (const [useCase, consumer] of activeConsumers) {
    try {
      await consumer.disconnect();
      console.log(`[kafka] Disconnected consumer for useCase=${useCase}`);
    } catch (err) {
      console.warn(`[kafka] Error disconnecting consumer for useCase=${useCase}: ${err.message}`);
    }
  }

  // Disconnect shared producer
  if (sharedProducerReady) {
    try {
      await sharedProducer.disconnect();
      console.log('[kafka] Shared producer disconnected');
    } catch (err) {
      console.warn(`[kafka] Error disconnecting shared producer: ${err.message}`);
    }
  }

  server.close(() => {
    console.log('Server closed');
    process.exit(0);
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT',  () => shutdown('SIGINT'));


// ── GET /api/agents/:id/entity-state — Flink entity state snapshot ────────────
/**
 * Returns a snapshot of entity state currently visible in the BFF event store.
 *
 * Entity IDs are extracted from inbound events using each agent's configured
 * `entityKeyExtractor` JSONPath (the same path the Flink job uses), ensuring the
 * UI sees the same entity keys as Flink.
 *
 * Outbound events (serialized EventEnvelope objects) carry `entityId` at the top
 * level — populated since the toEnvelope() fix in StatefulAgentProcessor — and
 * are looked up by the use-case descriptor `outboundTopics[].type` keys that the
 * eventStore uses.
 *
 * For each entity we collect:
 *   - inbound event counts per subscription eventType
 *   - the most recent rule-output envelope (lastPayload) from any outbound topic
 *   - last-seen timestamp and total inbound event count
 *   - entityType from the specific agent that owns that entity
 *
 * Query params:
 *   ?agentId=<id>    — serve from entityStateStore (changelog-based, always current).
 *                      Returns { agentId, entityType, entities: [snapshot, ...] }
 *                      sorted newest-first.  Falls back to empty list when no changelog
 *                      data exists yet.
 *   ?entityId=<id>   — return only that entity (single object instead of array)
 *
 * Response (all entities):
 *   { entityType: string|null, entities: [ { entityId, entityType, lastSeen, eventCount,
 *       lastPayload, inboundCounts: { [topicType]: number } } ] }
 *
 * Response (single entity, ?entityId=xxx):
 *   same shape as one entity item, or 404 when not found
 */
app.get('/api/agents/:id/entity-state', async (req, res) => {
  const { id } = req.params;
  const { entityId: filterEntityId, agentId: filterAgentId, summary: summaryParam } = req.query;
  const wantsAgentSummary = summaryParam === 'true';
  if (!isValidAgentId(id)) return res.status(400).json({ error: 'Invalid agent id' });

  // ── Fast path: agentId param → serve directly from entityStateStore ──────────
  // This path is used by the diagram entity detail panel.  Keep it for entity
  // state requests, but let summary requests use the event-store path below so
  // the result can include only this agent's inbound and outbound topics.
  if (filterAgentId && !wantsAgentSummary) {
    const agentMap = entityStateStore.get(id)?.get(filterAgentId);
    const snapshots = agentMap ? [...agentMap.values()] : [];

    // Sort newest-first by timestamp
    snapshots.sort((a, b) => {
      if (!a.timestamp && !b.timestamp) return 0;
      if (!a.timestamp) return 1;
      if (!b.timestamp) return -1;
      return b.timestamp - a.timestamp;
    });

    // Derive entityType from the first snapshot (all share the same type per agent)
    const entityType = snapshots[0]?.entityType || null;

    return res.json({ agentId: filterAgentId, entityType, entities: snapshots });
  }

  // Load agents.json — source of entityKeyExtractor, entityType, subscriptions, outputs
  let agentsJson;
  try {
    const raw = await fs.readFile(safeJoin(SAMPLES_DIR, id, 'agents.json'), 'utf8');
    agentsJson = JSON.parse(raw);
  } catch (err) {
    if (err.code === 'ENOENT') return res.status(404).json({ error: `Agent '${id}' not found` });
    return res.status(500).json({ error: err.message });
  }

  // The use-case descriptor gives the eventStore topic-type keys for outbound topics
  // (topicName → topicType). It is built from agents.json, exactly as for the consumer,
  // so the keys always match the eventStore.
  const descriptor = buildUseCaseDescriptor(id, agentsJson);

  const agents = agentsJson.agents || [];
  const selectedAgent = filterAgentId
    ? agents.find(agent => agent.agentId === filterAgentId)
    : null;
  if (filterAgentId && !selectedAgent) {
    return res.status(404).json({ error: `Agent '${filterAgentId}' not found` });
  }
  const scopedAgents = selectedAgent ? [selectedAgent] : agents;

  // Build a map: outbound topicName → entityType of the owning agent.
  // Keyed by topic name (not type) so two outbound topics with the same type (e.g. two
  // "Alert" topics owned by different agents) are stored and retrieved independently.
  const outboundNameToEntityType = new Map();
  // Only scan outbound topics declared by the selected agent.
  const outboundTopicNames = new Set(
    scopedAgents.flatMap(agent => (agent.outputs || [])
      .map(out => out.topic)
      .filter(Boolean))
  );
  for (const agent of scopedAgents) {
    for (const out of agent.outputs || []) {
      // Match agent output eventType against descriptor outboundTopics by name
      const match = (descriptor.outboundTopics || []).find(
        ot => ot.name && out.topic && ot.name === out.topic
      );
      if (match) {
        outboundNameToEntityType.set(match.name, agent.entityType || null);
      }
    }
  }

  // Build per-agent inbound topicName → agent descriptor map so we know how to
  // extract entity IDs from each inbound event in the eventStore.
  const inboundNameToAgent = new Map(); // topicName → agent descriptor object
  for (const agent of scopedAgents) {
    for (const sub of agent.subscriptions || []) {
      // A subscription-level entityKeyExtractor overrides the agent-level one for its topic.
      if (sub.topic) inboundNameToAgent.set(sub.topic, sub.entityKeyExtractor != null
        ? { ...agent, entityKeyExtractor: sub.entityKeyExtractor }
        : agent);
    }
  }

  // Build changelog topic name set — one per agent that declares changeLogTopic.
  // Keyed by topic name so two agents with distinct changelog topics (both typed
  // 'entity-changelog') are never collapsed into the same eventStore bucket.
  const changelogTopicNames = new Set(); // Set of eventStore topicName keys for changelog topics
  const changelogNameToAgent = new Map(); // topicName → agent descriptor
  for (const agent of scopedAgents) {
    const clf = agent.stateConfig?.changeLogTopic;
    if (clf && clf.trim()) {
      changelogTopicNames.add(clf.trim());
      changelogNameToAgent.set(clf.trim(), agent);
    }
  }

  const useCaseStore = eventStore.get(id);

  // Entity map: entityId → { entityId, entityType, lastSeen, eventCount, lastPayload, inboundCounts, entityData }
  const entityMap = new Map();

  // Tracks the most-recent inbound event per entity for use as a fallback payload
  // when the operation has no outbounds (e.g. HandleAccountEvent — entity-creation only).
  const latestInboundByEntity = new Map(); // entityId → { ts: string|null, event: object }

  const getOrCreate = (eid, entityType) => {
    if (!entityMap.has(eid)) {
      entityMap.set(eid, {
        entityId:      eid,
        entityType:    entityType || null,
        lastSeen:      null,
        eventCount:    0,
        lastPayload:   null,
        entityData:    null,   // latest entity snapshot from changelog topic (null when not available)
        inboundCounts: {},
      });
    }
    return entityMap.get(eid);
  };

  if (useCaseStore) {
    // ── Inbound topics ────────────────────────────────────────────────────────
    // Extract entity ID from each raw domain event using the agent's entityKeyExtractor.
    // The same JSONPath that Flink uses — ensures entity IDs match Flink's keyed partitions.
    for (const [topicName, agentDesc] of inboundNameToAgent) {
      const events = useCaseStore.get(topicName) || [];
      const extractor = agentDesc.entityKeyExtractor || null;
      for (const ev of events) {
        const eid = extractEntityIdFromEvent(ev, extractor);
        if (!eid || eid === 'unknown') continue;
        const entry = getOrCreate(eid, agentDesc.entityType);
        entry.inboundCounts[topicName] = (entry.inboundCounts[topicName] || 0) + 1;
        entry.eventCount++;
        const ts = ev.timestamp
          ? (typeof ev.timestamp === 'number'
              ? new Date(ev.timestamp).toISOString()
              : String(ev.timestamp))
          : null;
        if (ts && (!entry.lastSeen || ts > entry.lastSeen)) entry.lastSeen = ts;

        // Track the most recent inbound event per entity so we can fall back to it
        // when an operation produces no outbound events (e.g. entity-creation operations
        // like HandleAccountEvent that only update Flink keyed state without emitting).
        const prev = latestInboundByEntity.get(eid);
        // Use >= so scenario replays with identical timestamps keep the last inbound
        // event as the fallback payload rather than the pre-reset one.
        if (!prev || (ts && (!prev.ts || ts >= prev.ts))) {
          latestInboundByEntity.set(eid, { ts, eventType: topicName, event: ev });
        }
      }
    }

    // ── Outbound topics ───────────────────────────────────────────────────────
    // Outbound events are serialized EventEnvelope objects written by Flink.
    // Since the toEnvelope() fix they carry entityId at the top level.
    // eventStore keys outbound events by topic name.
    for (const outboundTopicName of outboundTopicNames) {
      const events = useCaseStore.get(outboundTopicName) || [];
      const ownerEntityType = outboundNameToEntityType.get(outboundTopicName) || null;
      for (const ev of events) {
        // EventEnvelope serialization emits entityId at top level (agentEventType, entityId, ...)
        const eid = ev.entityId || null;
        if (!eid) continue;
        const entry = getOrCreate(eid, ownerEntityType);
        // Prefer the outbound event timestamp; fall back to 0 (epoch) as sentinel to detect
        // un-timestamped events from before the toEnvelope() fix.
        const tsMs = (typeof ev.timestamp === 'number' && ev.timestamp > 0) ? ev.timestamp : null;
        const ts   = tsMs ? new Date(tsMs).toISOString() : null;
        // Use >= so that same-timestamp outbound events from a scenario replay
        // overwrite the pre-reset lastPayload (last-write-wins).  Without this,
        // the ring buffer's first (old) outbound event permanently captures
        // lastPayload and the "Last Rule Engine Result" never updates after reset.
        const isNewerOrEqual = ts && (!entry.lastSeen || ts >= entry.lastSeen);
        if (isNewerOrEqual) {
          entry.lastSeen    = ts;
          entry.lastPayload = ev;
        } else if (!entry.lastPayload) {
          entry.lastPayload = ev;
        }
      }
    }

    // ── Changelog topics ──────────────────────────────────────────────────────
    // entity-changelog events are emitted by StatefulAgentProcessor's side-output
    // whenever the entity data changes after processing an event.
    // Payload shape: { entityId, entityType, timestamp, entity: { ... } }
    // We keep only the most-recent snapshot per entity (newest timestamp wins).
    for (const changelogTopicName of changelogTopicNames) {
      const agentDesc = changelogNameToAgent.get(changelogTopicName);
      const events = useCaseStore.get(changelogTopicName) || [];
      for (const ev of events) {
        // Changelog events are stored as raw Kafka values (the EventEnvelope's payload field).
        // The Flink EnvelopeSerializer wraps the payload under a 'payload' key.
        // The inner payload has: { entityId, entityType, timestamp, entity }
        const inner = ev.payload || ev;
        const eid = inner.entityId || ev.entityId || null;
        if (!eid) continue;
        const entry = getOrCreate(eid, inner.entityType || agentDesc?.entityType || null);
        const tsMs = typeof inner.timestamp === 'number' && inner.timestamp > 0
          ? inner.timestamp : null;
        const ts = tsMs ? new Date(tsMs).toISOString() : null;
        // Keep the snapshot with the newest-or-equal timestamp (last-write-wins for same-ts).
        // Using >= ensures scenario replays with identical timestamps overwrite stale entityData.
        if (inner.entity && (entry.entityData === null || (ts && ts >= (entry._changelogTs || '')))) {
          entry.entityData    = inner.entity;
          entry._changelogTs  = ts || '';
          if (ts && (!entry.lastSeen || ts > entry.lastSeen)) entry.lastSeen = ts;
        }
      }
    }

    // ── Inbound-only fallback ─────────────────────────────────────────────────
    // Operations with no outbounds (e.g. HandleAccountEvent) never emit Kafka messages,
    // so the entity's Flink state is never observable through the outbound topic stream.
    // For these entities the inbound event itself IS the observable entity payload:
    // it contains all the fields Flink stores as entity state (account attributes, etc.).
    // Synthesize a lastPayload envelope so the Entity tab can display the domain data.
    for (const [eid, latest] of latestInboundByEntity) {
      const entry = entityMap.get(eid);
      if (!entry || entry.lastPayload !== null) continue; // outbound already set it
      entry.lastPayload = {
        agentEventType: latest.eventType,
        entityId:       eid,
        sourceTopic:    latest.event.topic || null,
        timestamp:      typeof latest.event.timestamp === 'number'
                          ? latest.event.timestamp
                          : (latest.ts ? new Date(latest.ts).getTime() : null),
        payload:        latest.event,
      };
    }
  }

  // Strip internal tracking fields before returning
  for (const entry of entityMap.values()) {
    delete entry._changelogTs;
  }

  // Sort newest-first; entities with no lastSeen go to the end.
  const entities = [...entityMap.values()].sort((a, b) => {
    if (!a.lastSeen && !b.lastSeen) return 0;
    if (!a.lastSeen) return 1;
    if (!b.lastSeen) return -1;
    return b.lastSeen.localeCompare(a.lastSeen);
  });

  if (filterEntityId) {
    const found = entities.find(e => e.entityId === filterEntityId);
    if (!found) return res.status(404).json({ error: `Entity '${filterEntityId}' not found` });
    return res.json(found);
  }

  // Agent summary is assembled only from topics owned by the selected agent.
  // This prevents a multi-agent use-case from showing another agent's last output.
  if (wantsAgentSummary && selectedAgent) {
    const agentSummary = entities.reduce((summary, entry) => {
      for (const [eventType, count] of Object.entries(entry.inboundCounts || {})) {
        summary.inboundCounts[eventType] =
          (summary.inboundCounts[eventType] || 0) + count;
      }
      // Use >= so that all entities with the same lastSeen timestamp contribute:
      // in single-entity scenarios (typical demo) the entity always updates the
      // summary; in multi-entity scenarios the last-seen entity wins.
      if (entry.lastPayload && (!summary.lastPayload ||
          (entry.lastSeen && entry.lastSeen >= (summary.lastSeen || '')))) {
        summary.lastPayload = entry.lastPayload;
        summary.lastSeen = entry.lastSeen;
      }
      return summary;
    }, { inboundCounts: {}, lastPayload: null, lastSeen: null });

    return res.json({
      agentId: selectedAgent.agentId,
      entityType: selectedAgent.entityType || null,
      agentSummary,
      entities,
    });
  }

  // Top-level entityType: meaningful only for single-agent use-cases; null for multi-agent.
  const topLevelEntityType = agents.length === 1 ? (agents[0]?.entityType || null) : null;
  res.json({ entityType: topLevelEntityType, entities });
});

/**
 * Extracts an entity ID from a raw Kafka event object using a JSONPath extractor string.
 *
 * Mirrors the logic of AgentBasedDataStreamJob.EnvelopeDeserializer.extractEntityId():
 *   - bare "fieldName"  → "$.fieldName"
 *   - "$.a.b.c"         → traverse the object
 *
 * Returns null when extractor is blank, the path doesn't match, or the value is "unknown".
 * No external JSONPath library is required — simple dot-path traversal is sufficient for
 * the patterns used in practice (e.g. "$.accountNumber", "$.aircraftId", "$.airportCode").
 *
 * @param {object} event     - raw event object from eventStore
 * @param {string|null} extractor - JSONPath string from agents.json entityKeyExtractor
 * @returns {string|null}    - extracted entity ID, or null if not found
 */
function extractEntityIdFromEvent(event, extractor) {
  if (!extractor || !event || typeof event !== 'object') return null;
  // Normalise: strip leading "$." or "$" to get the dot-separated field path
  const path = extractor.replace(/^\$\.?/, '');
  if (!path) return null;
  const parts = path.split('.');
  let cursor = event;
  for (const part of parts) {
    if (cursor === null || cursor === undefined || typeof cursor !== 'object') return null;
    cursor = cursor[part];
  }
  if (cursor === null || cursor === undefined) return null;
  const str = String(cursor);
  return (str && str !== 'unknown') ? str : null;
}

// ── GET /api/agents/:id/sample-input — generate a sample event payload ────────
/**
 * Invokes SampleInputGenerator from the fat JAR as a child process.
 * SampleInputGenerator calls DecisionRunner.createInputExample() (public Decision Intelligence API),
 * which returns the archive's own built-in example values. The Decision Intelligence input JSON is
 * then unwrapped to the raw per-topic Kafka event shape — StatefulAgentProcessor rebuilds
 * the Decision Intelligence wrapper internally on each event, so users must send the raw domain event.
 *
 * JAR_PATH is resolved at startup: the explicit JAR_PATH env var wins (Docker mount);
 * otherwise the fat JAR is located automatically in event-rule-backend/target/.
 *
 * Response: { topic: string, sample: object, samplesByTopic: object, topics: [{name, type, label}] }
 */
app.get('/api/agents/:id/sample-input', async (req, res) => {
  const { id } = req.params;
  if (!isValidAgentId(id)) return res.status(400).json({ error: 'Invalid agent id' });

  let agentsJson;
  try {
    const raw = await fs.readFile(safeJoin(SAMPLES_DIR, id, 'agents.json'), 'utf8');
    agentsJson = JSON.parse(raw);
  } catch (err) {
    if (err.code === 'ENOENT') return res.status(404).json({ error: `Agent '${id}' not found` });
    return res.status(500).json({ error: err.message });
  }

  // Optional ?agentId= query param to select a specific agent in a multi-agent use-case.
  const filterAgentId = req.query.agentId || null;
  const allAgents = agentsJson.agents || [];
  // When agentId is specified, find that agent; otherwise fall back to agents[0].
  const agent = (filterAgentId ? allAgents.find(a => a.agentId === filterAgentId) : null)
    || allAgents[0];
  if (!agent) return res.status(404).json({ error: `No agents defined in agents.json for '${id}'` });
  if (filterAgentId && agent.agentId !== filterAgentId)
    return res.status(404).json({ error: `Agent '${filterAgentId}' not found in use-case '${id}'` });

  const ruleset = agent.ruleset || {};

  // Collect inbound subscription topics so the UI can let the user pick which topic to send to
  const inboundTopics = (agent.subscriptions || [])
    .filter(sub => sub.topic)
    .map(sub => ({ name: sub.topic, type: sub.eventType, label: sub.eventType, operation: sub.operation }));

  const defaultTopic = inboundTopics[0]?.name || 'events';

  if (!JAR_PATH) {
    return res.status(503).json({
      error: 'Sample generation unavailable: fat JAR not found. Run `mvn package -DskipTests` in event-rule-backend/ first.',
    });
  }

  const archivePath = ruleset.path;

  // ruleset.operations[] is the canonical list of per-operation configs (agents.json schema).
  // Each entry has an `operation` string that matches a subscription's `operation` field.
  // Fall back gracefully when the archive path or operations list is absent (e.g. wizard
  // agents that haven't had a JAR uploaded yet).
  const rulesetOperations = Array.isArray(ruleset.operations) ? ruleset.operations : [];

  if (!archivePath || rulesetOperations.length === 0) {
    // No archive configured — return empty per-topic stubs so the UI still opens
    // and the user can type a payload manually.
    const samplesByTopic = {};
    for (const t of inboundTopics) {
      samplesByTopic[t.name] = {};
    }
    return res.json({ topic: defaultTopic, sample: {}, samplesByTopic, topics: inboundTopics });
  }

  try {
    // Build a map of operationName → subscription topic so we can route each
    // generated sample to the correct inbound Kafka topic.
    const topicByOperation = {};
    for (const sub of inboundTopics) {
      if (sub.operation) topicByOperation[sub.operation] = sub.name;
    }

    // Invoke the generator once per ruleset operation, then collate by topic.
    // Multiple operations may share the same topic (e.g. two event types routed
    // to the same subscription) — last write wins, which is fine for a sample.
    const samplesByTopic = {};
    let firstSample = null;
    let firstTopic  = defaultTopic;

    for (const opConfig of rulesetOperations) {
      const opName = opConfig.operation;
      if (!opName) continue;

      let adsJson;
      try {
        adsJson = await invokeArchiveSampleGenerator(JAR_PATH, archivePath, opName);
      } catch (err) {
        console.warn(`[sample-input] Generator skipped operation '${opName}' for '${id}': ${err.message}`);
        continue;
      }

      const sample = unwrapAdsSample(adsJson);

      // Determine which topic this operation's events arrive on.
      const topic = topicByOperation[opName] || defaultTopic;
      samplesByTopic[topic] = sample;

      if (firstSample === null) {
        firstSample = sample;
        firstTopic  = topic;
      }
    }

    // If every operation call failed, return an empty stub rather than a 500.
    if (firstSample === null) {
      firstSample = {};
      for (const t of inboundTopics) {
        samplesByTopic[t.name] = samplesByTopic[t.name] || {};
      }
    }

    // Use defaultTopic as the pre-selected topic so that the returned `topic` and
    // `sample` always agree — even when the first operation call failed and
    // firstTopic drifted to a later operation's topic.
    const sample = samplesByTopic[defaultTopic] || firstSample;
    return res.json({ topic: defaultTopic, sample, samplesByTopic, topics: inboundTopics });
  } catch (err) {
    console.error(`[sample-input] Archive generator failed for '${id}': ${err.message}`);
    return res.status(500).json({ error: `Sample generation failed: ${err.message}` });
  }
});

/**
 * Invokes com.ibm.di.event.rule.SampleInputGenerator as a Java child process.
 * SampleInputGenerator.main() calls DecisionRunner.createInputExample() (public API)
 * and prints the result as pretty-printed JSON to stdout.
 *
 * Log suppression: the bundled log4j2.properties configures a ConsoleAppender targeting
 * SYSTEM_OUT (stdout) at DEBUG level for RuleEngineRunner.  Without suppression, Log4j2
 * log lines (e.g. "2026-09-28 16:12:11,526 INFO  ...") are written to stdout before the
 * JSON, causing JSON.parse(stdout) to fail with "Unexpected number in JSON at position 4".
 *
 * The correct suppression mechanism is -Dconsole.log.level=OFF, which activates the
 * ThresholdFilter already present in log4j2.properties:
 *   appender.console.filter.threshold.level = ${sys:console.log.level:-ALL}
 * Setting console.log.level=OFF causes the ConsoleAppender to discard every log event.
 *
 * Note: -Dlog4j2.configurationFile=NONE does NOT work — Log4j2 tries to load a file
 * named "NONE", fails, then falls back to classpath discovery and loads the bundled
 * log4j2.properties anyway.
 *
 * @param {string} jarPath     path to the fat JAR
 * @param {string} archivePath path to the decision archive JAR (from agents.json ruleset.path)
 * @param {string} operation   Decision Intelligence operation name (from agents.json ruleset.operations[].operation)
 * @returns {Promise<object>}  parsed Decision Intelligence input JSON
 */
function invokeArchiveSampleGenerator(jarPath, archivePath, operation, spawnFn) {
  // spawnFn is injectable for unit tests; defaults to child_process.spawn at runtime.
  // This avoids any module-level mocking of child_process in tests.
  const spawnImpl = spawnFn || require('child_process').spawn;
  return new Promise((resolve, reject) => {
    const spawn = spawnImpl;

    // -Dconsole.log.level=OFF activates the ThresholdFilter in the bundled log4j2.properties,
    // suppressing all ConsoleAppender (stdout) output so that stdout carries only the JSON.
    // Do NOT use -Dlog4j2.configurationFile=NONE: that value is treated as a filename, not
    // found, and Log4j2 falls back to classpath discovery, loading the bundled config anyway.
    const child = spawn('java', [
      '-Dconsole.log.level=OFF',
      '-cp', jarPath,
      'com.ibm.di.event.rule.SampleInputGenerator',
      archivePath,
      operation,
    ], { timeout: 30000 });

    let stdout = '';
    let stderr = '';
    child.stdout.on('data', d => { stdout += d; });
    child.stderr.on('data', d => { stderr += d; });

    child.on('close', (code, signal) => {
      // Emit a diagnostic snippet whenever the subprocess produces stderr output.
      // This captures Log4j2 status messages, JVM errors, and SampleInputGenerator
      // failure messages without exposing full potentially-sensitive stdout.
      if (stderr.trim()) {
        const stderrSnippet = stderr.length > 500 ? stderr.slice(0, 500) + '…(truncated)' : stderr.trim();
        console.debug(`[sample-input] Subprocess stderr for op='${operation}': ${stderrSnippet}`);
      }

      if (code !== 0) {
        const reason = signal ? `killed by signal ${signal}` : `exit ${code}`;
        const stderrSummary = stderr.trim().slice(0, 200) || '(no stderr)';
        console.warn(`[sample-input] Subprocess failed: op='${operation}' ${reason} — ${stderrSummary}`);
        return reject(new Error(`exit ${code}: ${stderr.trim()}`));
      }

      try {
        resolve(JSON.parse(stdout));
      } catch (e) {
        // Log a safe diagnostic snippet of stdout to aid debugging.
        // Limit to 200 chars to avoid leaking large payloads into logs.
        const stdoutSnippet = stdout.length > 200 ? stdout.slice(0, 200) + '…(truncated)' : stdout;
        console.warn(
          `[sample-input] JSON parse failed for op='${operation}' archivePath='${archivePath}': ` +
          `${e.message} — stdout starts with: ${JSON.stringify(stdoutSnippet)}`
        );
        reject(new Error(`JSON parse failed: ${e.message}`));
      }
    });

    child.on('error', err => {
      console.error(`[sample-input] Failed to spawn Java subprocess for op='${operation}': ${err.message}`);
      reject(err);
    });
  });
}

/**
 * Extracts the raw Kafka event payload from the Decision Intelligence example input object.
 *
 * SampleInputGenerator returns { "input": { "currentEvent": { … }, … } }.
 * The raw Kafka event the user sends IS the currentEvent payload, so we extract it here.
 * Falls back to the full input object, then to adsJson itself, as a last resort.
 *
 * Called once per ruleset operation so the correct per-operation sample is mapped to
 * its subscription topic by the caller.
 *
 * @param {object} adsJson  parsed output of SampleInputGenerator for one operation
 * @returns {object}        raw Kafka event sample for that operation
 */
function unwrapAdsSample(adsJson) {
  const inputInner   = adsJson.input || {};
  const currentEvent = inputInner.currentEvent || {};
  if (Object.keys(currentEvent).length > 0) return currentEvent;
  if (Object.keys(inputInner).length  > 0) return inputInner;
  return adsJson;
}


// ── Test-only exports ─────────────────────────────────────────────────────────
// Exposes pure helper functions so unit tests can import them without starting
// the server or connecting to Kafka/Express.  Only the three whitebox helpers
// that have no side-effects are exported; the server itself is not started when
// this module is require()'d in a Jest context (the listen() call is guarded by
// the require.main check below).
if (typeof module !== 'undefined') {
  module.exports = {
    isValidAgentId,
    validateAgentDescriptor,
    extractFlinkRootCause,
    validateDuration,
    buildUseCaseDescriptor,
    dropDeclaredTopics,
    applyUseCaseProperties,
    collectTopicsFromAgentsJson,
    isUnknownTopicError,
    resolveFlinkEntryClass,
    runtimeOfJobState,
    getFlinkRuntime,
    setFlinkRuntime,
    resolveDiRuntimes,
    // Exported for unit tests — these helpers are pure / have no side-effects when
    // invoked with a mocked child_process.spawn or a controlled input object.
    invokeArchiveSampleGenerator,
    generatePtfSql,
    unwrapAdsSample,
  };
}

if (require.main === module) {
  // Load persisted job states FIRST and wait for completion before accepting
  // connections.  This ensures agentJobState is fully populated when the first
  // /api/agents/:id/start guard check runs, preventing duplicate job submissions
  // immediately after a BFF restart.
  loadAgentJobStates()
    .then(() => console.log(`[agents] Loaded ${agentJobState.size} persisted job state(s)`))
    .catch(err => console.warn('[agents] Job state load failed (non-fatal):', err.message))
    .finally(() => {
      initTopics()
        .catch(err => console.error('[topics] Initialisation error (non-fatal):', err.message))
        .finally(() => {
          server.listen(PORT, () => {
            console.log(`BFF server listening on port ${PORT}`);
            console.log(`REST + polling API ready`);
            console.log(`Kafka broker: ${KAFKA_BROKER}`);
            console.log(`Samples directory: ${SAMPLES_DIR}`);
            console.log('Waiting for clients to select use cases...');
          });
        });
    });
}
