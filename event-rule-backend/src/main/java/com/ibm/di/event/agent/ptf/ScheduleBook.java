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
package com.ibm.di.event.agent.ptf;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ibm.di.event.agent.ScheduleRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * The pending {@link ScheduleRequest}s of one entity, backed by a {@link SchedulePtfState}.
 *
 * <p>Process Table Functions have no {@code MapState}, so the requests live in one
 * {@code Map<String,String>} (schedule id to request JSON). Timepoints are derived from the
 * requests, so the map is the single source of truth and cannot drift from the timers: the caller
 * registers one named Flink timer per distinct timepoint.
 *
 * <p>Semantics match {@code ScheduleRequests}: starting a schedule replaces one with the same id,
 * several requests may share a timepoint, and cancelling an unknown id is ignored.
 */
public final class ScheduleBook {

    private static final Logger LOG = LoggerFactory.getLogger(ScheduleBook.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final SchedulePtfState state;

    public ScheduleBook(SchedulePtfState state) {
        this.state = state;
    }

    public String getEntityId() {
        return state.entityId;
    }

    /** Remembers the entity id, which a timer needs to build a {@code Schedule} event. */
    public void setEntityId(String entityId) {
        if (entityId != null) state.entityId = entityId;
    }

    /** True when no schedule is pending. */
    public boolean isEmpty() {
        return state.requests.isEmpty();
    }

    /**
     * Applies the requests in order.
     *
     * @return the changes actually made, in order, for the changelog: a {@code START} or
     *         {@code UPDATE} request with its new timepoint, and one {@code CANCEL} entry (carrying
     *         the timepoint it had) per schedule removed by a {@code CANCEL} or {@code CANCELALL}.
     *         Ignored requests (UPDATE or CANCEL of an unknown id) are not reported.
     */
    public List<ScheduleRequest> apply(List<ScheduleRequest> requests) {
        List<ScheduleRequest> changes = new ArrayList<>();
        for (ScheduleRequest r : requests) {
            switch (r.getStatus()) {
                case START     -> {
                    start(r);
                    changes.add(r);
                }
                case UPDATE    -> {
                    ScheduleRequest updated = update(r);
                    if (updated != null) changes.add(updated);
                }
                case CANCEL    -> {
                    String removed = state.requests.remove(r.getId());
                    if (removed == null) {
                        LOG.debug("CANCEL ignored: no schedule with id={}", r.getId());
                    } else {
                        changes.add(asCancelled(read(r.getId(), removed)));
                    }
                }
                case CANCELALL -> changes.addAll(cancelAll());
            }
        }
        return changes;
    }

    /**
     * Cancels every schedule of the entity.
     *
     * @return one {@code CANCEL} entry per schedule removed, for the changelog
     */
    public List<ScheduleRequest> cancelAll() {
        List<ScheduleRequest> cancelled = new ArrayList<>();
        for (ScheduleRequest r : parsed()) cancelled.add(asCancelled(r));
        state.requests.clear();
        return cancelled;
    }

    private static ScheduleRequest asCancelled(ScheduleRequest existing) {
        return new ScheduleRequest(existing.getId(), existing.getDescription(),
            existing.getTimepoint(), ScheduleRequest.Status.CANCEL);
    }

    /** Distinct pending timepoints (epoch ms), ascending. */
    public List<Long> timepoints() {
        TreeSet<Long> result = new TreeSet<>();
        for (ScheduleRequest r : parsed()) result.add(r.timepointMs());
        return new ArrayList<>(result);
    }

    /** Distinct pending timepoints {@code <= timestamp}, ascending. */
    public List<Long> dueTimepoints(long timestamp) {
        List<Long> result = new ArrayList<>();
        for (Long ms : timepoints()) {
            if (ms <= timestamp) result.add(ms);
        }
        return result;
    }

    /** Removes and returns the requests registered at {@code timestamp}. */
    public List<ScheduleRequest> fire(long timestamp) {
        List<ScheduleRequest> fired = new ArrayList<>();
        for (ScheduleRequest r : parsed()) {
            if (r.timepointMs() == timestamp) {
                state.requests.remove(r.getId());
                fired.add(r);
            }
        }
        return fired;
    }

    private void start(ScheduleRequest r) {
        state.requests.put(r.getId(), write(r));
    }

    /** @return the updated request, or {@code null} when no schedule has this id */
    private ScheduleRequest update(ScheduleRequest r) {
        String existingJson = state.requests.get(r.getId());
        if (existingJson == null) {
            LOG.debug("UPDATE ignored: no schedule with id={}", r.getId());
            return null;
        }
        ScheduleRequest existing = read(r.getId(), existingJson);
        String description = (r.getDescription() != null && !r.getDescription().isEmpty())
            ? r.getDescription()
            : existing.getDescription();
        ScheduleRequest updated = new ScheduleRequest(r.getId(), description, r.getTimepoint(), r.getStatus());
        state.requests.put(updated.getId(), write(updated));
        return updated;
    }

    private static ScheduleRequest read(String id, String json) {
        try {
            return MAPPER.readValue(json, ScheduleRequest.class);
        } catch (Exception ex) {
            throw new IllegalStateException("Corrupted schedule state for id=" + id, ex);
        }
    }

    private List<ScheduleRequest> parsed() {
        if (state.requests.isEmpty()) return Collections.emptyList();
        List<ScheduleRequest> result = new ArrayList<>(state.requests.size());
        for (Map.Entry<String, String> e : state.requests.entrySet()) {
            result.add(read(e.getKey(), e.getValue()));
        }
        return result;
    }

    private static String write(ScheduleRequest r) {
        try {
            return MAPPER.writeValueAsString(r);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot serialize " + r, e);
        }
    }
}
