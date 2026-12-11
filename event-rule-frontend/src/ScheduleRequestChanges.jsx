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
import { isChangelogTopicType } from './systemTopics';

/**
 * ScheduleRequestChanges — dashboard section listing the schedule request changes
 * (START, UPDATE, CANCEL, FIRED) that the agents publish on their entity changelog topic.
 *
 * A changelog envelope that reports a schedule request change carries a `scheduleRequest`
 * object in its payload instead of an `entity` snapshot:
 *
 *   { agentEventType: 'entity-changelog', entityId, timestamp,
 *     payload: { entityId, entityType, timestamp,
 *                scheduleRequest: { id, timepoint, status } } }
 *
 * Props:
 *   eventsByType {Object}  — topic name → event array (from useEventStream)
 *   descriptor   {Object}  — use-case descriptor, used to find the changelog topics
 *   agentsJson   {Object}  — the use case's agents.json, used to know whether it uses scheduling
 *   maxEvents    {number}  — max changes displayed, newest first (default 50)
 */

const STATUS_STYLE = {
  START:  { bg: 'var(--green-soft)',  color: 'var(--green)',  border: 'var(--green-border)' },
  UPDATE: { bg: 'var(--amber-soft)',  color: 'var(--amber)',  border: 'var(--amber-border)' },
  CANCEL: { bg: 'var(--red-soft)',    color: 'var(--red)',    border: 'var(--red-border)' },
  FIRED:  { bg: 'var(--accent-soft)', color: 'var(--accent)', border: 'var(--accent-border)' },
};
const NEUTRAL_STYLE = { bg: 'var(--surface-alt)', color: 'var(--text-muted)', border: 'var(--border)' };

/** True when the agents.json declares scheduling (a scheduleRequestsField or a Schedule subscription). */
export function usesScheduling(agentsJson) {
  const agents = Array.isArray(agentsJson?.agents) ? agentsJson.agents : [];
  return agents.some(agent =>
    (agent?.ruleset?.operations || []).some(op => !!op?.scheduleRequestsField)
    || (agent?.subscriptions || []).some(sub => sub?.eventType === 'Schedule'));
}

/** True when a changelog envelope reports a schedule request change (carries a `scheduleRequest`). */
export function isScheduleRequestChange(ev) {
  const inner = (ev && typeof ev.payload === 'object' && ev.payload) || ev;
  return !!inner?.scheduleRequest && typeof inner.scheduleRequest === 'object';
}

/**
 * Extracts the schedule request changes from every changelog topic of the descriptor,
 * newest first. Entity snapshots (payloads without `scheduleRequest`) are ignored.
 *
 * @returns {{ key: string, topic: string, entityId: string, entityType: string,
 *             timestamp: number|null, id: string, timepoint: string, status: string }[]}
 */
export function extractScheduleChanges(eventsByType, descriptor) {
  const changelogTopics = (descriptor?.outboundTopics || [])
    .filter(ot => isChangelogTopicType(ot.type))
    .map(ot => ot.name);

  const changes = [];
  let arrival = 0;
  for (const topic of changelogTopics) {
    for (const ev of eventsByType?.[topic] || []) {
      arrival += 1;
      const inner = (ev && typeof ev.payload === 'object' && ev.payload) || ev;
      const request = inner?.scheduleRequest;
      if (!request || typeof request !== 'object') continue;
      const timestamp = typeof inner.timestamp === 'number' ? inner.timestamp
        : typeof ev.timestamp === 'number' ? ev.timestamp : null;
      changes.push({
        key:        ev._seq != null ? `${topic}-seq-${ev._seq}` : `${topic}-${arrival}`,
        arrival,
        topic,
        entityId:   inner.entityId || ev.entityId || '',
        entityType: inner.entityType || '',
        timestamp,
        id:         String(request.id ?? ''),
        timepoint:  String(request.timepoint ?? ''),
        status:     String(request.status ?? '').toUpperCase(),
      });
    }
  }
  return changes.sort((a, b) => ((b.timestamp ?? 0) - (a.timestamp ?? 0)) || (b.arrival - a.arrival));
}

/** ISO-8601 UTC without milliseconds, e.g. 2026-10-18 23:29:16Z. */
function formatTime(ms) {
  if (ms == null) return '—';
  const d = new Date(ms);
  return Number.isNaN(d.getTime()) ? '—' : d.toISOString().replace('T', ' ').replace(/\.\d{3}Z$/, 'Z');
}

function formatTimepoint(value) {
  if (!value) return '—';
  const d = new Date(value);
  return Number.isNaN(d.getTime()) ? value : d.toISOString().replace('T', ' ').replace(/\.\d{3}Z$/, 'Z');
}

function StatusBadge({ status }) {
  const s = STATUS_STYLE[status] || NEUTRAL_STYLE;
  return (
    <span
      className="schedule-change-status"
      style={{ background: s.bg, color: s.color, borderColor: s.border }}
    >
      {status || '—'}
    </span>
  );
}

export default function ScheduleRequestChanges({ eventsByType, descriptor, agentsJson, maxEvents = 50 }) {
  const changes = extractScheduleChanges(eventsByType, descriptor);
  const hasChangelogTopic = (descriptor?.outboundTopics || []).some(ot => isChangelogTopicType(ot.type));

  // Nothing to show for a use case without a changelog topic, or one that neither uses
  // scheduling nor has received a schedule request change.
  if (!hasChangelogTopic) return null;
  if (changes.length === 0 && !usesScheduling(agentsJson)) return null;

  const shown = changes.slice(0, maxEvents);

  return (
    <section className="data-section topic-role--output" data-testid="schedule-request-changes">
      <h2>
        <span className="topic-role-badge topic-role-badge--output">Output</span>
        Schedule Requests
        <span className="schedule-change-count">{changes.length} received</span>
      </h2>
      <div className="data-list">
        {shown.length === 0 ? (
          <p>No schedule request changes yet — waiting for the changelog…</p>
        ) : (
          <table className="schedule-change-table">
            <thead>
              <tr>
                <th>Time</th>
                <th>Entity</th>
                <th>Schedule Request</th>
                <th>Status</th>
                <th>Timepoint</th>
              </tr>
            </thead>
            <tbody>
              {shown.map(c => (
                <tr key={c.key}>
                  <td>{formatTime(c.timestamp)}</td>
                  <td>
                    {c.entityId || '—'}
                    {c.entityType && <span className="schedule-change-entity-type">{c.entityType}</span>}
                  </td>
                  <td>{c.id || '—'}</td>
                  <td><StatusBadge status={c.status} /></td>
                  <td>{formatTimepoint(c.timepoint)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </section>
  );
}
