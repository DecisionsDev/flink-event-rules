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
import React from 'react';
import { render, screen, within } from '@testing-library/react';
import { describe, test, expect } from 'vitest';
import ScheduleRequestChanges, { extractScheduleChanges, usesScheduling } from './ScheduleRequestChanges';

const DESCRIPTOR = {
  topics: [{ name: 'flights', type: 'Flight', label: 'Flight' }],
  outboundTopics: [
    { name: 'flight-changelog', type: 'entity-changelog',                 label: 'Entity Changelog (Flight)' },
    { name: 'pax-changelog',    type: 'entity-changelog-passenger-agent', label: 'Entity Changelog (Passenger)' },
    { name: 'alerts',           type: 'Alert',                            label: 'Alerts' },
  ],
};

const AGENTS_WITH_SCHEDULING = {
  agents: [{ ruleset: { operations: [{ operation: 'Op', scheduleRequestsField: 'scheduleRequests' }] } }],
};

const change = (entityId, ts, id, status, timepoint, seq) => ({
  agentEventType: 'entity-changelog',
  entityId,
  timestamp: ts,
  _seq: seq,
  payload: {
    entityId, entityType: 'Flight', timestamp: ts,
    scheduleRequest: { id, timepoint, status },
  },
});

const snapshot = (entityId, ts) => ({
  agentEventType: 'entity-changelog',
  entityId,
  timestamp: ts,
  payload: { entityId, entityType: 'Flight', timestamp: ts, entity: { status: 'ON_TIME' } },
});

describe('usesScheduling', () => {
  test('true for an operation with scheduleRequestsField', () => {
    expect(usesScheduling(AGENTS_WITH_SCHEDULING)).toBe(true);
  });

  test('true for a Schedule subscription', () => {
    expect(usesScheduling({ agents: [{ subscriptions: [{ eventType: 'Schedule', operation: 'X' }] }] })).toBe(true);
  });

  test('false without scheduling, or without agents.json', () => {
    expect(usesScheduling({ agents: [{ ruleset: { operations: [{ operation: 'Op' }] } }] })).toBe(false);
    expect(usesScheduling(null)).toBe(false);
  });
});

describe('extractScheduleChanges', () => {
  test('keeps only schedule request changes, newest first, across all changelog topics', () => {
    const events = {
      'flight-changelog': [
        change('F1', 1000, 'r1', 'START', '2026-01-01T10:00:00Z', 1),
        snapshot('F1', 1500),
        change('F1', 3000, 'r1', 'FIRED', '2026-01-01T10:00:00Z', 3),
      ],
      'pax-changelog': [change('P1', 2000, 'r2', 'START', '2026-01-01T11:00:00Z', 2)],
      'alerts': [change('F1', 9000, 'x', 'START', '2026-01-01T12:00:00Z', 4)],
    };
    const result = extractScheduleChanges(events, DESCRIPTOR);
    expect(result.map(c => `${c.id}:${c.status}`)).toEqual(['r1:FIRED', 'r2:START', 'r1:START']);
    expect(result[0]).toMatchObject({ entityId: 'F1', entityType: 'Flight', timestamp: 3000, topic: 'flight-changelog' });
  });

  test('tolerates missing data', () => {
    expect(extractScheduleChanges(undefined, DESCRIPTOR)).toEqual([]);
    expect(extractScheduleChanges({}, undefined)).toEqual([]);
  });
});

describe('<ScheduleRequestChanges />', () => {
  test('renders one row per change with id, status and timepoint', () => {
    const events = {
      'flight-changelog': [
        change('F1', Date.UTC(2026, 0, 1, 9, 0, 0), 'reminder-1', 'START', '2026-01-01T10:00:00Z', 1),
        snapshot('F1', Date.UTC(2026, 0, 1, 9, 0, 1)),
        change('F1', Date.UTC(2026, 0, 1, 10, 0, 0), 'reminder-1', 'FIRED', '2026-01-01T10:00:00Z', 2),
      ],
    };
    render(<ScheduleRequestChanges eventsByType={events} descriptor={DESCRIPTOR} agentsJson={AGENTS_WITH_SCHEDULING} />);

    const section = screen.getByTestId('schedule-request-changes');
    expect(within(section).getByText('Schedule Requests')).toBeTruthy();
    expect(within(section).getByText('2 received')).toBeTruthy();
    const rows = within(section).getAllByRole('row').slice(1); // drop header row
    expect(rows).toHaveLength(2);
    expect(within(rows[0]).getByText('FIRED')).toBeTruthy();
    expect(within(rows[1]).getByText('START')).toBeTruthy();
    expect(within(rows[1]).getByText('reminder-1')).toBeTruthy();
    expect(within(rows[1]).getByText('2026-01-01 10:00:00Z')).toBeTruthy();
    expect(within(rows[1]).getByText('2026-01-01 09:00:00Z')).toBeTruthy();
  });

  test('shows an empty state for a use case that schedules but has no change yet', () => {
    render(<ScheduleRequestChanges eventsByType={{}} descriptor={DESCRIPTOR} agentsJson={AGENTS_WITH_SCHEDULING} />);
    expect(screen.getByText(/No schedule request changes yet/)).toBeTruthy();
  });

  test('renders nothing for a use case that does not use scheduling', () => {
    const { container } = render(
      <ScheduleRequestChanges
        eventsByType={{ 'flight-changelog': [snapshot('F1', 1000)] }}
        descriptor={DESCRIPTOR}
        agentsJson={{ agents: [{ ruleset: { operations: [{ operation: 'Op' }] } }] }}
      />
    );
    expect(container.firstChild).toBeNull();
  });

  test('renders nothing without a changelog topic', () => {
    const { container } = render(
      <ScheduleRequestChanges
        eventsByType={{}}
        descriptor={{ topics: [], outboundTopics: [{ name: 'alerts', type: 'Alert', label: 'Alerts' }] }}
        agentsJson={AGENTS_WITH_SCHEDULING}
      />
    );
    expect(container.firstChild).toBeNull();
  });

  test('limits the rows to maxEvents', () => {
    const events = {
      'flight-changelog': [1, 2, 3].map(n => change('F1', n * 1000, `r${n}`, 'START', '2026-01-01T10:00:00Z', n)),
    };
    render(<ScheduleRequestChanges eventsByType={events} descriptor={DESCRIPTOR} agentsJson={AGENTS_WITH_SCHEDULING} maxEvents={2} />);
    expect(screen.getAllByRole('row').slice(1)).toHaveLength(2);
    expect(screen.getByText('3 received')).toBeTruthy();
  });
});
