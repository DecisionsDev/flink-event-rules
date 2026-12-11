import fs from 'node:fs';
import path from 'node:path';
import { describe, test, expect } from 'vitest';
import {
  descriptorToDiagram,
  buildDiagramDescriptor,
  layoutNodes,
  HISTORY_IN_HANDLE,
  validateDescriptor,
  validateDiagram,
  isTimeLimit,
  isKafkaTopic,
} from './agentDiagramDescriptor';

const SAMPLES_DIR = path.resolve(__dirname, '../../samples');
const samples = fs.readdirSync(SAMPLES_DIR)
  .map(d => path.join(SAMPLES_DIR, d, 'agents.json'))
  .filter(f => fs.existsSync(f));

const roundTrip = (descriptor) => {
  const { meta, nodes, edges } = descriptorToDiagram(descriptor);
  return buildDiagramDescriptor(meta, nodes, edges);
};

// topics[] only lists what the author declared; the loader keeps it as is
describe('descriptor <-> diagram round trip', () => {
  test('the samples directory contains descriptors', () => {
    expect(samples.length).toBeGreaterThan(0);
  });

  test.each(samples.map(f => [path.basename(path.dirname(f)), f]))('%s is preserved', (_name, file) => {
    const descriptor = JSON.parse(fs.readFileSync(file, 'utf8'));
    expect(roundTrip(descriptor)).toEqual(descriptor);
  });

  test('unknown properties at every level are preserved', () => {
    const descriptor = {
      name: 'App', icon: 'x',
      topics: [{ name: 't', type: 'T', futureTopicProp: 1 }],
      agents: [{
        agentId: 'a', name: 'A', futureAgentProp: { k: 1 }, entityType: 'E',
        references: [{ name: 'r', type: 'csv', file: 'f.csv', types: { c: 'long' } }],
        subscriptions: [{ eventType: 'T', topic: 't', operation: 'Op', futureSub: true,
          horizon: { type: 'count', value: 5 } }],
        ruleset: { path: 'p.jar', futureRuleset: 1, operations: [{
          operation: 'Op', entityField: 'e', futureOp: 1, outbounds: [{ field: 'f', eventType: 'O', futureOb: 1 }] }] },
        outputs: [{ eventType: 'O', topic: 'out', filterKey: 'k', filterValue: 'v', futureOut: 1 }],
        stateConfig: { ttl: '1d', checkpointInterval: '5m', changeLogTopic: 'cl', futureState: 1 },
      }],
    };
    expect(roundTrip(descriptor)).toEqual(descriptor);
  });

  test('the Decision Service project (ruleset.project) is loaded, edited and saved', () => {
    const descriptor = {
      agents: [{ agentId: 'a', name: 'A', ruleset: { path: 'p.jar', project: 'samples/app/di-project/S.zip' } }],
    };
    const { meta, nodes, edges } = descriptorToDiagram(descriptor);
    const agent = nodes.find(n => n.type === 'agent');
    expect(agent.data.ruleProject).toBe('samples/app/di-project/S.zip');
    agent.data.ruleProject = 'samples/app/di-project/T.zip';
    expect(buildDiagramDescriptor(meta, nodes, edges).agents[0].ruleset.project)
      .toBe('samples/app/di-project/T.zip');
  });

  test('a history-only subscription uses the dedicated handle', () => {
    const { edges } = descriptorToDiagram({
      agents: [{ agentId: 'a', name: 'A', subscriptions: [{ eventType: 'T', topic: 't', operation: '' }] }],
    });
    expect(edges.find(e => e.source.startsWith('topic')).targetHandle).toBe(HISTORY_IN_HANDLE);
  });

  test('the agent-error output is stored on the agent data and not represented as a diagram node or edge', () => {
    const { nodes, edges } = descriptorToDiagram({
      agents: [{ agentId: 'a', name: 'A', outputs: [{ eventType: 'agent-error', topic: 'errs', label: 'Errors', description: 'Agent errors' }] }],
    });
    expect(nodes.filter(n => n.type === 'outbound')).toEqual([]);
    expect(edges).toEqual([]);
    const agent = nodes.find(n => n.type === 'agent');
    expect(agent.data.errorOutput).toEqual({
      eventType: 'agent-error',
      topic: 'errs',
      label: 'Errors',
      description: 'Agent errors',
      extra: undefined,
    });
  });

  test('an operation outbound without a matching output does not invent an output', () => {
    const descriptor = {
      agents: [{ agentId: 'a', name: 'A', ruleset: { path: 'p', operations: [
        { operation: 'Op', outbounds: [{ field: 'f', eventType: 'Ghost' }] }] } }],
    };
    expect(roundTrip(descriptor)).toEqual(descriptor);
  });

  test('an output linked twice is written once', () => {
    const { meta, nodes, edges } = descriptorToDiagram({
      agents: [{ agentId: 'a', name: 'A',
        ruleset: { path: 'p', operations: [
          { operation: 'One', outbounds: [{ field: 'f', eventType: 'O' }] },
          { operation: 'Two', outbounds: [{ field: 'g', eventType: 'O' }] }] },
        outputs: [{ eventType: 'O', topic: 'out' }] }],
    });
    expect(buildDiagramDescriptor(meta, nodes, edges).agents[0].outputs).toEqual([{ eventType: 'O', topic: 'out' }]);
  });

  test('editing an implied topic makes it explicit', () => {
    const { meta, nodes, edges } = descriptorToDiagram({
      agents: [{ agentId: 'a', name: 'A', subscriptions: [{ eventType: 'T', topic: 't', operation: 'Op' }] }],
    });
    expect(buildDiagramDescriptor(meta, nodes, edges).topics).toBeUndefined();
    const edited = nodes.map(n => (n.type === 'topic' ? { ...n, data: { ...n.data, implicit: false, idleness: '10s' } } : n));
    expect(buildDiagramDescriptor(meta, edited, edges).topics).toEqual([{ name: 't', type: 'T', label: 'T', idleness: '10s' }]);
  });

  test('layoutNodes orders topics and outbounds so that no links cross', () => {
    const sub = (topic, operation) => ({ eventType: topic, topic, operation, entityKeyExtractor: 'id' });
    const { nodes, edges } = descriptorToDiagram({
      topics: [{ name: 'tA' }, { name: 'tB' }, { name: 'tC' }, { name: 'tD' }],
      agents: [
        { agentId: 'a1', name: 'A1', subscriptions: [sub('tB', 'OpB'), sub('tD', 'OpD')],
          ruleset: { path: 'p', operations: [{ operation: 'OpB' }, { operation: 'OpD', outbounds: [{ field: 'f', eventType: 'O1' }] }] },
          outputs: [{ eventType: 'O1', topic: 'o1' }] },
        { agentId: 'a2', name: 'A2', subscriptions: [sub('tA', 'OpA'), sub('tC', 'OpC')],
          ruleset: { path: 'p', operations: [{ operation: 'OpA', outbounds: [{ field: 'f', eventType: 'O2' }] }, { operation: 'OpC' }] },
          outputs: [{ eventType: 'O2', topic: 'o2' }] },
      ],
    });
    const laid = layoutNodes(nodes, edges);
    // topics feeding the same agent are adjacent (the input order tA,tB,tC,tD would interleave them)
    const order = ['tA', 'tB', 'tC', 'tD'].map(name => laid.find(n => n.type === 'topic' && n.data.name === name))
      .sort((p, q) => p.position.y - q.position.y).map(n => n.data.name);
    expect(['tBtD', 'tDtB', 'tAtC', 'tCtA']).toContain(order[0] + order[1]);
    expect(['tBtD', 'tDtB', 'tAtC', 'tCtA']).toContain(order[2] + order[3]);
  });

  test('layoutNodes places columns without overlap and does not mutate its input', () => {
    const { nodes, edges } = descriptorToDiagram(JSON.parse(fs.readFileSync(samples[0], 'utf8')));
    const before = JSON.stringify(nodes);
    const laid = layoutNodes(nodes, edges);
    expect(JSON.stringify(nodes)).toBe(before);
    const keys = laid.map(n => `${n.position.x},${n.position.y}`);
    expect(new Set(keys).size).toBe(keys.length);
  });
});

describe('validateDescriptor', () => {
  const validSub = { eventType: 'TxEvent', topic: 'tx-topic', operation: 'ProcessTx', entityKeyExtractor: '$.id' };
  const validAgent = {
    agentId: 'a',
    name: 'A',
    entityType: 'customer',
    ruleset: {
      path: 'x.jar',
      archiveControlTopic: 'agent-a-archive-control',
      operations: [{ operation: 'ProcessTx', entityField: 'cust', currentEventField: 'tx' }],
    },
    subscriptions: [validSub],
    outputs: [{ eventType: 'Alert', topic: 'alerts' }],
  };

  test('reports when application has no agents', () => {
    expect(validateDescriptor({})).toContain('The application needs at least one agent.');
    expect(validateDescriptor({ agents: [] })).toContain('The application needs at least one agent.');
  });

  test('reports an agent that is not linked to an Entity', () => {
    const problems = validateDescriptor({ agents: [{ ...validAgent, entityType: '' }] });
    expect(problems).toContain("Agent 'a': the agent must be linked to an Entity (with an Entity Type). Drop an Entity on the canvas and link it to the Agent.");
  });

  test('accepts an agent linked to an Entity with valid configuration', () => {
    const problems = validateDescriptor({ agents: [validAgent] });
    expect(problems).toEqual([]);
  });

  test('validates agent ID constraints', () => {
    expect(validateDescriptor({ agents: [{ ...validAgent, agentId: '' }] })).toContain("Agent 'A': Agent ID is required.");
    expect(validateDescriptor({ agents: [{ ...validAgent, agentId: 'invalid id with spaces' }] }))
      .toContain("Agent 'invalid id with spaces': Agent ID may only contain letters, digits, '-' and '_'.");
    expect(validateDescriptor({ agents: [validAgent, { ...validAgent }] }))
      .toContain("Agent 'a': duplicate Agent ID.");
  });

  test('validates ruleset path and archive control topic', () => {
    expect(validateDescriptor({ agents: [{ ...validAgent, ruleset: { ...validAgent.ruleset, path: '' } }] }))
      .toContain("Agent 'a': the Rule JAR path is required.");
    expect(validateDescriptor({ agents: [{ ...validAgent, ruleset: { ...validAgent.ruleset, archiveControlTopic: '' } }] }))
      .toContain("Agent 'a': the Decision Archive Control Topic is required.");
    expect(validateDescriptor({ agents: [{ ...validAgent, ruleset: { ...validAgent.ruleset, archiveControlTopic: 'invalid/topic*name' } }] }))
      .toContain("Agent 'a': Decision Archive Control Topic 'invalid/topic*name' contains invalid characters (only letters, numbers, dots, hyphens, and underscores).");
  });

  test('validates stateConfig.ttl format', () => {
    expect(validateDescriptor({ agents: [{ ...validAgent, stateConfig: { ttl: 'invalid' } }] }))
      .toContain("Agent 'a': invalid state TTL 'invalid'. Expected a number followed by s, mn, h, d, or m, with no space (e.g. '7m', '24h', '30d').");
    expect(validateDescriptor({ agents: [{ ...validAgent, stateConfig: { ttl: '7m' } }] }))
      .toEqual([]);
    expect(validateDescriptor({ agents: [{ ...validAgent, stateConfig: { ttl: '24h' } }] }))
      .toEqual([]);
  });

  test('validates subscriptions requirements and constraints', () => {
    expect(validateDescriptor({ agents: [{ ...validAgent, subscriptions: [] }] }))
      .toContain("Agent 'a': at least one event subscription is required.");
    expect(validateDescriptor({ agents: [{ ...validAgent, subscriptions: [{ ...validSub, eventType: '' }] }] }))
      .toContain("Agent 'a': subscription eventType is required.");
    expect(validateDescriptor({ agents: [{ ...validAgent, subscriptions: [{ ...validSub, topic: '' }] }] }))
      .toContain("Agent 'a', subscription 'TxEvent': a topic is required.");
    expect(validateDescriptor({ agents: [{ ...validAgent, subscriptions: [{ eventType: 'Schedule', topic: 'some-topic', operation: 'ProcessSchedule' }] }] }))
      .toContain("Agent 'a': the Schedule subscription must not have a topic.");
    expect(validateDescriptor({ agents: [{ ...validAgent, subscriptions: [{ ...validSub, operation: 'Op1' }, { ...validSub, operation: 'Op1' }] }] }))
      .toContain("Agent 'a': operation 'Op1' is subscribed twice.");
  });

  test('validates horizon configuration', () => {
    expect(validateDescriptor({ agents: [{ ...validAgent, subscriptions: [{ ...validSub, horizon: { type: 'time', timeLimit: 'invalid' } }] }] }))
      .toContain("Agent 'a', subscription 'TxEvent': horizon type 'time' requires a valid time limit (e.g. '96h', '30d').");
    expect(validateDescriptor({ agents: [{ ...validAgent, subscriptions: [{ ...validSub, horizon: { type: 'hybrid', timeLimit: '96h' } }] }] }))
      .toContain("Agent 'a', subscription 'TxEvent': horizon type 'hybrid' requires a count limit.");
    expect(validateDescriptor({ agents: [{ ...validAgent, subscriptions: [{ ...validSub, horizon: { type: 'hybrid', countLimit: 100, timeLimit: 'invalid' } }] }] }))
      .toContain("Agent 'a', subscription 'TxEvent': horizon type 'hybrid' requires a valid time limit (e.g. '96h', '30d').");
  });

  test('validates outputs and sinks constraints', () => {
    expect(validateDescriptor({ agents: [{ ...validAgent, outputs: [{ eventType: 'Alert', topic: '' }] }] }))
      .toContain("Agent 'a', output 'Alert': destination topic is required.");
    expect(validateDescriptor({ agents: [{ ...validAgent, outputs: [{ eventType: '', topic: 'alerts' }] }] }))
      .toContain("Agent 'a', output 'alerts': eventType is required.");
    expect(validateDescriptor({ agents: [{ ...validAgent, outputs: [{ eventType: 'Alert', topic: 'alerts1' }, { eventType: 'Alert', topic: 'alerts2' }] }] }))
      .toContain("Agent 'a': two outputs share the event type 'Alert'.");
  });

  test('validates operation fields and outbound mappings', () => {
    expect(validateDescriptor({
      agents: [{
        ...validAgent,
        ruleset: {
          ...validAgent.ruleset,
          operations: [{ operation: 'ProcessTx', entityField: '', currentEventField: 'tx' }],
        },
      }],
    })).toContain("Agent 'a', operation 'ProcessTx': the Entity Field is required.");

    expect(validateDescriptor({
      agents: [{
        ...validAgent,
        ruleset: {
          ...validAgent.ruleset,
          operations: [{ operation: 'ProcessTx', entityField: 'cust', currentEventField: '' }],
        },
      }],
    })).toContain("Agent 'a', operation 'ProcessTx': the Event Field (currentEventField) is required.");

    expect(validateDescriptor({
      agents: [{
        ...validAgent,
        ruleset: {
          ...validAgent.ruleset,
          operations: [{ operation: 'ProcessTx', entityField: 'cust', currentEventField: 'tx', outbounds: [{ field: '', eventType: 'Alert' }] }],
        },
      }],
    })).toContain("Agent 'a', operation 'ProcessTx': outbound event 'Alert' is missing its rule output field.");
  });

  test('validates references and enrichment configuration', () => {
    expect(validateDescriptor({
      agents: [{
        ...validAgent,
        references: [{ name: '', type: 'csv', file: 'f.csv' }],
      }],
    })).toContain("Agent 'a': every reference needs a name.");

    expect(validateDescriptor({
      agents: [{
        ...validAgent,
        references: [{ name: 'ref1', type: 'json', file: 'f.json' }],
      }],
    })).toContain("Agent 'a': reference 'ref1' has unsupported type 'json' (only csv).");

    expect(validateDescriptor({
      agents: [{
        ...validAgent,
        references: [{ name: 'ref1', type: 'csv', file: '' }],
      }],
    })).toContain("Agent 'a': reference 'ref1' needs a file.");

    expect(validateDescriptor({
      agents: [{
        ...validAgent,
        subscriptions: [{
          ...validSub,
          enrichment: [{ reference: 'unknownRef', key: 'k', on: '$.k', into: '$.into', fields: ['f1'] }],
        }],
      }],
    })).toContain("Agent 'a', subscription 'TxEvent': unknown reference 'unknownRef'.");

    expect(validateDescriptor({
      agents: [{
        ...validAgent,
        references: [{ name: 'ref1', type: 'csv', file: 'f.csv' }],
        subscriptions: [{
          ...validSub,
          enrichment: [{ reference: 'ref1', key: 'k', on: '$.k', into: '$.into', fields: [] }],
        }],
      }],
    })).toContain("Agent 'a', subscription 'TxEvent': an enrichment lists no fields.");
  });
});

describe('time limit and Kafka topic grammar', () => {
  test('time limits follow the backend: digits glued to s, mn, h, d or m, case-insensitive', () => {
    for (const ok of ['30s', '5mn', '24h', '7d', '3m', '24H', '7D']) expect(isTimeLimit(ok)).toBe(true);
    for (const bad of ['', '7 d', 'd', '10', '1.5h', '10x', '-1h']) expect(isTimeLimit(bad)).toBe(false);
  });

  test('Kafka topic names use letters, digits, dot, underscore and hyphen', () => {
    for (const ok of ['orders', 'agent-a.archive_control', 'T1']) expect(isKafkaTopic(ok)).toBe(true);
    for (const bad of ['', 'has space', 'a/b', 'a*b', 'x'.repeat(250)]) expect(isKafkaTopic(bad)).toBe(false);
  });

  test('a subscription time horizon with an invalid limit is reported', () => {
    const agent = {
      agentId: 'a', name: 'A', entityType: 'c',
      ruleset: { path: 'x.jar', archiveControlTopic: 'ctl', operations: [{ operation: 'Op', entityField: 'e', currentEventField: 'c' }] },
      subscriptions: [{ eventType: 'T', topic: 't', operation: 'Op', entityKeyExtractor: '$.id', horizon: { type: 'time', timeLimit: '7 d' } }],
      outputs: [],
    };
    expect(validateDescriptor({ agents: [agent] }).join('\n')).toMatch(/time limit/i);
  });

  test('an output topic that Kafka would reject is reported', () => {
    const agent = {
      agentId: 'a', name: 'A', entityType: 'c',
      ruleset: { path: 'x.jar', archiveControlTopic: 'ctl', operations: [{ operation: 'Op', entityField: 'e', currentEventField: 'c' }] },
      subscriptions: [{ eventType: 'T', topic: 't', operation: 'Op', entityKeyExtractor: '$.id' }],
      outputs: [{ eventType: 'Alert', topic: 'bad topic' }],
    };
    expect(validateDescriptor({ agents: [agent] }).join('\n')).toMatch(/bad topic/);
  });
});

describe('buildDiagramDescriptor keeps what the user entered', () => {
  const agentNode = (data = {}) => ({
    id: 'agent-1', type: 'agent',
    data: { label: 'A', agentId: 'a', ruleJar: 'x.jar', archiveControlTopic: 'ctl', ruleOperations: ['Op'], operationConfigs: {}, ...data },
  });

  test('an untouched Topic keeps an empty name instead of the placeholder label', () => {
    const nodes = [
      { id: 'topic-1', type: 'topic', data: { name: '', type: 'T', label: 'New Topic' } },
      agentNode(),
    ];
    const edges = [{ id: 'e1', source: 'topic-1', target: 'agent-1', targetHandle: 'op-in:Op', data: { eventType: 'T', operation: 'Op' } }];
    const json = JSON.stringify(buildDiagramDescriptor({}, nodes, edges));
    expect(json).not.toContain('New Topic');
  });

  test('an Entity without an Entity Type does not become "New Entity"', () => {
    const nodes = [
      { id: 'entity-1', type: 'entity', data: { label: 'New Entity', entityType: '' } },
      agentNode(),
    ];
    const edges = [{ id: 'e1', source: 'entity-1', target: 'agent-1', targetHandle: 'agent-entity-in' }];
    const descriptor = buildDiagramDescriptor({}, nodes, edges);
    expect(descriptor.agents[0].entityType || '').toBe('');
  });

  test('an error output that has only a label is kept', () => {
    const nodes = [agentNode({ errorOutput: { eventType: 'agent-error', topic: '', label: 'Errors', description: '' } })];
    const output = buildDiagramDescriptor({}, nodes, []).agents[0].outputs.find(o => o.eventType === 'agent-error');
    expect(output).toBeTruthy();
    expect(output.label).toBe('Errors');
  });

  test('a count horizon with no number is not given a default of 100', () => {
    const nodes = [
      { id: 'topic-1', type: 'topic', data: { name: 't', type: 'T', label: 'T' } },
      agentNode(),
    ];
    const edges = [{
      id: 'e1', source: 'topic-1', target: 'agent-1', targetHandle: 'op-in:Op',
      data: { eventType: 'T', operation: 'Op', horizon: { type: 'count', value: '', countLimit: '' } },
    }];
    const sub = buildDiagramDescriptor({}, nodes, edges).agents[0].subscriptions[0];
    expect(sub.horizon?.value ?? sub.horizon?.countLimit).not.toBe(100);
  });
});

describe('validateDiagram', () => {
  const topic = (id, name) => ({ id, type: 'topic', data: { name, type: 'T', label: id } });
  const link = (source, target) => ({ id: `${source}-${target}`, source, target });

  test('reports nothing for a consistent diagram', () => {
    const nodes = [topic('t1', 'orders'), { id: 'a1', type: 'agent', data: { agentId: 'a' } }];
    expect(validateDiagram(nodes, [link('t1', 'a1')])).toEqual([]);
  });

  test('reports a linked Topic without a Kafka name, pointing at the node', () => {
    const nodes = [topic('t1', ''), { id: 'a1', type: 'agent', data: { agentId: 'a' } }];
    const problems = validateDiagram(nodes, [link('t1', 'a1')]);
    expect(problems).toHaveLength(1);
    expect(problems[0].nodeId).toBe('t1');
    expect(problems[0].message).toMatch(/Kafka Topic Name is required/);
  });

  test('ignores an unnamed Topic that nothing uses', () => {
    expect(validateDiagram([topic('t1', '')], [])).toEqual([]);
  });

  test('reports Topic nodes that share a Kafka name', () => {
    const problems = validateDiagram([topic('t1', 'orders'), topic('t2', 'orders')], []);
    expect(problems).toHaveLength(1);
    expect(problems[0].nodeId).toBe('t2');
    expect(problems[0].message).toMatch(/share this Kafka Topic Name/);
  });

  test('reports an Agent linked to several Entities', () => {
    const nodes = [
      { id: 'e1', type: 'entity', data: {} }, { id: 'e2', type: 'entity', data: {} },
      { id: 'a1', type: 'agent', data: { agentId: 'a' } },
    ];
    const problems = validateDiagram(nodes, [link('e1', 'a1'), link('e2', 'a1')]);
    expect(problems).toHaveLength(1);
    expect(problems[0].nodeId).toBe('a1');
    expect(problems[0].message).toMatch(/2 Entities/);
  });
});

describe('layoutNodes on a large diagram', () => {
  test('finishes within a bounded time', () => {
    const nodes = [];
    const edges = [];
    for (let a = 0; a < 6; a++) nodes.push({ id: `a${a}`, type: 'agent', position: { x: 0, y: 0 }, data: { ruleOperations: ['Op'] } });
    for (let t = 0; t < 60; t++) {
      nodes.push({ id: `t${t}`, type: 'topic', position: { x: 0, y: 0 }, data: {} });
      edges.push({ id: `te${t}`, source: `t${t}`, target: `a${t % 6}`, targetHandle: 'op-in:Op' });
    }
    for (let o = 0; o < 30; o++) {
      nodes.push({ id: `o${o}`, type: 'outbound', position: { x: 0, y: 0 }, data: {} });
      edges.push({ id: `oe${o}`, source: `a${o % 6}`, target: `o${o}`, sourceHandle: 'op-out:Op' });
    }
    const started = Date.now();
    const laid = layoutNodes(nodes, edges);
    expect(Date.now() - started).toBeLessThan(1500);
    expect(laid).toHaveLength(nodes.length);
  });
});

describe('From-scratch application creation workflows', () => {
  test('airline-agent can be constructed from scratch, validated, and reloaded identically', () => {
    const meta = {
      name: 'Transport — Airline Agent',
      flinkJobName: 'Airline Agent',
      description: 'Event Rules Application for Real-Time operation of an airline. Process airline events to notify systems and passenger about flight-related events.',
      consumerGroupId: 'event-rule-bff-airline-agent',
      folderName: 'airline-agent',
    };

    const nodes = [
      { id: 'topic-flight', type: 'topic', data: { name: 'agent-flight-events', type: 'FlightEvent', label: 'Flight Events', schema: 'samples/airline-agent/schemas/flight-event.schema.json' } },
      { id: 'topic-catering', type: 'topic', data: { name: 'agent-catering-events', type: 'CateringEvent', label: 'Catering Events' } },
      { id: 'topic-passenger', type: 'topic', data: { name: 'agent-passenger-events', type: 'PassengerEvent', label: 'Passenger Events', idleness: '30s' } },
      { id: 'entity-flight', type: 'entity', data: { label: 'Flight', entityType: 'Flight', topic: 'agent-flight-entity-changelog' } },
      {
        id: 'agent-airline',
        type: 'agent',
        data: {
          label: 'Airline Agent',
          agentId: 'airline-agent',
          entityKeyExtractor: '$.flightNumber',
          chainingEnabled: true,
          references: [
            { name: 'flights', type: 'csv', file: 'samples/airline-agent/enrichment/flights.csv' },
            { name: 'passengers', type: 'csv', file: 'samples/airline-agent/enrichment/passengers.csv' },
            { name: 'catering', type: 'csv', file: 'samples/airline-agent/enrichment/catering.csv' },
            { name: 'roster', type: 'csv', file: 'samples/airline-agent/enrichment/flight_passengers.csv' },
          ],
          ruleJar: 'samples/airline-agent/AirlineDecisionService_1.8.1.jar',
          ruleProject: 'samples/airline-agent/di-project/AirlineDecisionService.zip',
          archiveControlTopic: 'agent-airline-archive-control',
          ruleOperations: ['ProcessCateringEvent', 'ProcessFlightEvent', 'ProcessPassengerEvent', 'ProcessSchedule'],
          operationConfigs: {
            ProcessCateringEvent: { entityField: 'flight', currentEventField: 'cateringEvent', scheduleRequestsField: 'scheduleRequests', history: [{ eventType: 'CateringEvent', field: 'pastCateringEvents' }] },
            ProcessFlightEvent: { entityField: 'flight', currentEventField: 'flightEvent', scheduleRequestsField: 'scheduleRequests', history: [{ eventType: 'FlightEvent', field: 'pastFlightEvents' }] },
            ProcessPassengerEvent: { entityField: 'flight', currentEventField: 'passengerEvent', scheduleRequestsField: 'scheduleRequests', history: [{ eventType: 'PassengerEvent', field: 'pastPassengerEvents' }] },
            ProcessSchedule: { entityField: 'flight', currentEventField: 'schedule', scheduleRequestsField: 'scheduleRequests', history: [{ eventType: 'FlightEvent', field: 'pastFlightEvents' }] },
          },
          topiclessSubscriptions: [
            { eventType: 'Schedule', operation: 'ProcessSchedule' },
          ],
          errorOutput: {
            eventType: 'agent-error',
            topic: 'agent-airline-errors',
            label: 'Agent Errors',
            description: 'Processing errors and unparseable events',
          },
          stateConfig: {
            ttl: '7m',
            backend: 'rocksdb',
          },
        },
      },
      {
        id: 'out-flight',
        type: 'outbound',
        data: {
          label: 'Flight Notifications',
          topic: 'agent-flight-notifications',
          eventType: 'FlightNotification',
          description: 'Real-time flight notification',
        },
      },
      {
        id: 'out-passenger',
        type: 'outbound',
        data: {
          label: 'Passenger Notifications',
          topic: 'agent-passenger-notifications',
          eventType: 'PassengerNotification',
          description: 'Real-time passenger notification',
          schema: 'samples/airline-agent/schemas/passenger-notification.schema.json',
          enrichment: [
            { reference: 'passengers', key: 'passengerId', on: '$.passengerNumber', into: '$', fields: ['name', 'loyaltyStatus', 'email', 'phone', 'contactPreference'] },
          ],
        },
      },
    ];

    const edges = [
      { id: 'e-entity', source: 'entity-flight', target: 'agent-airline' },
      {
        id: 'e-sub-flight',
        source: 'topic-flight',
        target: 'agent-airline',
        targetHandle: 'op-in:ProcessFlightEvent',
        data: {
          eventType: 'FlightEvent',
          operation: 'ProcessFlightEvent',
          horizon: { type: 'time', timeLimit: '96h', description: 'Keep 96 hours of Flight Events per flight' },
          enrichment: [
            { reference: 'flights', key: 'flightNumber', on: '$.flightNumber', when: "$[?(@.type == 'FLIGHTOPEN')]", into: '$.flight', fields: ['flightNumber', 'aircraftId', 'aircraftType', 'date', 'origin', 'destination', 'duration', 'distance'] },
            { reference: 'catering', key: 'flightNumber', on: '$.flightNumber', when: "$[?(@.type == 'FLIGHTOPEN')]", into: '$.flight.cateringInformation', fields: ['economyTotalMealCount', 'businessTotalMealCount', 'firstTotalMealCount'] },
            { reference: 'roster', key: 'flightNumber', on: '$.flightNumber', when: "$[?(@.type == 'FLIGHTOPEN')]", into: '$.flight.passengers', fields: ['passengerId', { checkInStatus: 'check-inStatus' }, 'travelClass'], cardinality: 'many' },
            { reference: 'passengers', key: 'passengerId', on: '$.passengerId', into: '$.flight.passengers[*]', fields: ['name', 'birthdate', 'citizenship', 'residenceCountry', 'loyaltyStatus'] },
          ],
        },
      },
      {
        id: 'e-sub-catering',
        source: 'topic-catering',
        target: 'agent-airline',
        targetHandle: 'op-in:ProcessCateringEvent',
        data: {
          eventType: 'CateringEvent',
          operation: 'ProcessCateringEvent',
          horizon: { type: 'hybrid', countLimit: 100, timeLimit: '96h', description: 'Keep last 100 catering events or 96 hours of history per flight' },
        },
      },
      {
        id: 'e-sub-passenger',
        source: 'topic-passenger',
        target: 'agent-airline',
        targetHandle: 'op-in:ProcessPassengerEvent',
        data: {
          eventType: 'PassengerEvent',
          operation: 'ProcessPassengerEvent',
          horizon: { type: 'time', timeLimit: '96h', description: 'Keep last 96 hours of history per flight' },
        },
      },
      { id: 'e-out-catering-flight', source: 'agent-airline', sourceHandle: 'op-out:ProcessCateringEvent', target: 'out-flight', data: { field: 'flightNotifications' } },
      { id: 'e-out-flight-flight', source: 'agent-airline', sourceHandle: 'op-out:ProcessFlightEvent', target: 'out-flight', data: { field: 'flightNotifications' } },
      { id: 'e-out-flight-passenger', source: 'agent-airline', sourceHandle: 'op-out:ProcessFlightEvent', target: 'out-passenger', data: { field: 'passengerNotifications' } },
      { id: 'e-out-passenger-flight', source: 'agent-airline', sourceHandle: 'op-out:ProcessPassengerEvent', target: 'out-flight', data: { field: 'flightNotifications' } },
      { id: 'e-out-passenger-passenger', source: 'agent-airline', sourceHandle: 'op-out:ProcessPassengerEvent', target: 'out-passenger', data: { field: 'passengerNotifications' } },
      { id: 'e-out-schedule-flight', source: 'agent-airline', sourceHandle: 'op-out:ProcessSchedule', target: 'out-flight', data: { field: 'flightNotifications' } },
      { id: 'e-out-schedule-passenger', source: 'agent-airline', sourceHandle: 'op-out:ProcessSchedule', target: 'out-passenger', data: { field: 'passengerNotifications' } },
    ];

    const descriptor = buildDiagramDescriptor(meta, nodes, edges);
    const problems = validateDescriptor(descriptor);
    expect(problems).toEqual([]);

    // Check disk sample match
    const diskDescriptor = JSON.parse(fs.readFileSync(path.join(SAMPLES_DIR, 'airline-agent/agents.json'), 'utf8'));
    expect(descriptor).toEqual(diskDescriptor);

    // Verify round-trip persistence (saving and reloading)
    expect(roundTrip(descriptor)).toEqual(descriptor);
  });

  test('aircraft-agent and airtraffic-agent multi-agent application can be created from scratch, validated, and reloaded identically', () => {
    const meta = {
      name: 'Travel — Air Traffic Control',
      flinkJobName: 'Air Traffic Control',
      description: 'Event Rules Application for Air Traffic Control. Track aircraft and airport events to detect situations that impact flight safety.',
      consumerGroupId: 'event-rule-bff-atc-agent',
      folderName: 'airtraffic-agent',
    };

    const nodes = [
      { id: 'topic-aircraft', type: 'topic', data: { name: 'agent-aircraft-events', type: 'AircraftEvent', label: 'Aircraft Events' } },
      { id: 'topic-tracked', type: 'topic', data: { name: 'agent-tracked-aircraft-events', type: 'TrackedAircraftEvent', label: 'Tracked Aircraft Events' } },
      { id: 'topic-aircraft-init', type: 'topic', data: { name: 'agent-aircraft-init-events', type: 'AircraftInitializationEvent', label: 'Aircraft InitializationEvents' } },
      { id: 'topic-airport', type: 'topic', data: { name: 'agent-airport-events', type: 'AirportEvent', label: 'Airport Events' } },
      { id: 'topic-airport-init', type: 'topic', data: { name: 'agent-airport-init-events', type: 'AirportInitializationEvent', label: 'Airport InitializationEvents' } },
      { id: 'entity-aircraft', type: 'entity', data: { label: 'Aircraft', entityType: 'Aircraft', topic: 'agent-aircraft-entity-changelog' } },
      { id: 'entity-airport', type: 'entity', data: { label: 'Airport', entityType: 'Airport', topic: 'agent-airport-entity-changelog' } },
      {
        id: 'agent-aircraft',
        type: 'agent',
        data: {
          label: 'Aircraft Agent',
          agentId: 'aircraft-agent',
          description: 'Agent managing Aircraft events',
          entityKeyExtractor: '$.aircraftId',
          chainingEnabled: true,
          parallelism: 1,
          ruleJar: 'samples/airtraffic-agent/Air_Traffic_Control_Service_1.6.1.jar',
          ruleProject: 'samples/airtraffic-agent/di-project/Air_Traffic_Control_Service.zip',
          archiveControlTopic: 'agent-atc-archive-control',
          ruleOperations: ['ProcessAircraftEvent', 'InitializeAircraft'],
          operationConfigs: {
            ProcessAircraftEvent: { entityField: 'aircraft', currentEventField: 'aircraftEvent', history: [{ eventType: 'AircraftEvent', field: 'pastAircraftEvents' }] },
            InitializeAircraft: { entityField: 'aircraft', currentEventField: 'aircraftInitializationEvent' },
          },
          errorOutput: { eventType: 'agent-error', topic: 'agent-atc-errors', label: 'Agent Errors', description: 'Processing errors for investigation' },
          stateConfig: { ttl: '4h', backend: 'rocksdb' },
        },
      },
      {
        id: 'agent-airport',
        type: 'agent',
        data: {
          label: 'Airport Agent',
          agentId: 'airport-agent',
          description: 'Agent managing Airport events and Aircraft events for aircraft handled by the airport',
          entityKeyExtractor: '$.airport',
          chainingEnabled: true,
          parallelism: 1,
          ruleJar: 'samples/airtraffic-agent/Air_Traffic_Control_Service_1.6.1.jar',
          ruleProject: 'samples/airtraffic-agent/di-project/Air_Traffic_Control_Service.zip',
          archiveControlTopic: 'agent-atc-archive-control',
          ruleOperations: ['ProcessAirportEvent', 'InitializeAirport', 'ProcessTrackedAircraftEvent'],
          operationConfigs: {
            ProcessAirportEvent: { entityField: 'airport', currentEventField: 'airportEvent', history: [{ eventType: 'AirportEvent', field: 'pastAirportEvents' }, { eventType: 'TrackedAircraftEvent', field: 'pastTrackedAircraftEvents' }] },
            InitializeAirport: { entityField: 'airport', currentEventField: 'airportInitializationEvent' },
            ProcessTrackedAircraftEvent: { entityField: 'airport', currentEventField: 'trackedAircraftEvent', history: [{ eventType: 'AirportEvent', field: 'pastAirportEvents' }, { eventType: 'TrackedAircraftEvent', field: 'pastTrackedAircraftEvents' }] },
          },
          errorOutput: { eventType: 'agent-error', topic: 'agent-atc-errors', label: 'Agent Errors', description: 'Processing errors for investigation' },
          stateConfig: { ttl: '24h', backend: 'rocksdb' },
        },
      },
      {
        id: 'out-tracked',
        type: 'outbound',
        data: {
          label: 'Tracked Aircraft Events (aircraft-agent → airport-agent chain)',
          topic: 'agent-tracked-aircraft-events',
          eventType: 'TrackedAircraftEvent',
          description: 'Aircraft position and status updates forwarded to the relevant airport agent',
        },
      },
      {
        id: 'out-atc-alert-aircraft',
        type: 'outbound',
        data: {
          label: 'Air Traffic Control Alerts',
          topic: 'agent-atc-alerts',
          eventType: 'Alert',
          description: 'Air Traffic Control alerts detected for an aircraft',
        },
      },
      {
        id: 'out-atc-alert-airport',
        type: 'outbound',
        data: {
          label: 'Air Traffic Control Alerts',
          topic: 'agent-atc-alerts',
          eventType: 'Alert',
          description: 'Air Traffic Control alerts detected for an airport or an aircraft',
        },
      },
    ];

    const edges = [
      { id: 'e-entity-aircraft', source: 'entity-aircraft', target: 'agent-aircraft' },
      { id: 'e-entity-airport', source: 'entity-airport', target: 'agent-airport' },
      { id: 'e-sub-aircraft-init', source: 'topic-aircraft-init', target: 'agent-aircraft', targetHandle: 'op-in:InitializeAircraft', data: { eventType: 'AircraftInitializationEvent', operation: 'InitializeAircraft' } },
      { id: 'e-sub-aircraft-event', source: 'topic-aircraft', target: 'agent-aircraft', targetHandle: 'op-in:ProcessAircraftEvent', data: { eventType: 'AircraftEvent', operation: 'ProcessAircraftEvent', horizon: { type: 'time', timeLimit: '2h', description: 'Keep aircraft events for the last 2 hours' } } },
      { id: 'e-out-aircraft-tracked', source: 'agent-aircraft', sourceHandle: 'op-out:ProcessAircraftEvent', target: 'out-tracked', data: { field: 'trackedAircraftEvents' } },
      { id: 'e-out-aircraft-alert', source: 'agent-aircraft', sourceHandle: 'op-out:ProcessAircraftEvent', target: 'out-atc-alert-aircraft', data: { field: 'alerts' } },
      { id: 'e-sub-airport-init', source: 'topic-airport-init', target: 'agent-airport', targetHandle: 'op-in:InitializeAirport', data: { eventType: 'AirportInitializationEvent', operation: 'InitializeAirport' } },
      { id: 'e-sub-airport-event', source: 'topic-airport', target: 'agent-airport', targetHandle: 'op-in:ProcessAirportEvent', data: { eventType: 'AirportEvent', operation: 'ProcessAirportEvent' } },
      { id: 'e-sub-airport-tracked', source: 'topic-tracked', target: 'agent-airport', targetHandle: 'op-in:ProcessTrackedAircraftEvent', data: { eventType: 'TrackedAircraftEvent', operation: 'ProcessTrackedAircraftEvent', horizon: { type: 'time', timeLimit: '1h', description: 'Keep tracked aircraft events for the last 1 hour' } } },
      { id: 'e-out-airport-alert-1', source: 'agent-airport', sourceHandle: 'op-out:ProcessAirportEvent', target: 'out-atc-alert-airport', data: { field: 'alerts' } },
      { id: 'e-out-airport-alert-2', source: 'agent-airport', sourceHandle: 'op-out:ProcessTrackedAircraftEvent', target: 'out-atc-alert-airport', data: { field: 'alerts' } },
    ];

    const descriptor = buildDiagramDescriptor(meta, nodes, edges);
    const problems = validateDescriptor(descriptor);
    expect(problems).toEqual([]);

    // Check disk sample match
    const diskDescriptor = JSON.parse(fs.readFileSync(path.join(SAMPLES_DIR, 'airtraffic-agent/agents.json'), 'utf8'));
    expect(descriptor).toEqual(diskDescriptor);

    // Verify round-trip persistence (saving and reloading)
    expect(roundTrip(descriptor)).toEqual(descriptor);
  });
});
