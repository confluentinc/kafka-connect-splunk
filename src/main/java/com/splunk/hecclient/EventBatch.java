/*
 * Copyright 2017 Splunk, Inc..
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.splunk.hecclient;

import org.apache.http.HttpEntity;
import org.apache.http.entity.AbstractHttpEntity;
import org.apache.http.entity.ContentProducer;
import org.apache.http.entity.EntityTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.*;
import java.util.function.Predicate;
import java.util.zip.GZIPOutputStream;

public abstract class EventBatch {
    private static Logger log = LoggerFactory.getLogger(EventBatch.class);

    private UUID batchUUID = UUID.randomUUID();

    private static final int INIT = 0;
    private static final int COMMITTED = 1;
    private static final int FAILED = 2;

    private volatile int status = INIT;
    private int failureCount = 0;
    private Exception failure; // why the last attempt failed
    private Event rejectedEvent; // event that Splunk reported as invalid, if any
    private long nextRetryTime = 0; // in milliseconds
    private boolean enableCompression;
    private long sendTimestamp = System.currentTimeMillis() / 1000; // in seconds
    protected int len;
    protected List<Event> events = new ArrayList<>();

    public abstract String getRestEndpoint();
    public abstract String getContentType();
    public abstract void add(Event event);
    public abstract EventBatch createFromThis();

    public final void addExtraFields(final Map<String, String> fields) {
        // recalculate the batch length since we inject more meta data to each event
        int newLength = 0;
        for (final Event event: events) {
            event.addFields(fields);
            newLength += event.length();
        }
        len = newLength;
    }

    public final boolean isTimedout(long ttl) {
        long flightTime = System.currentTimeMillis() / 1000 - sendTimestamp;
        if (flightTime < ttl) {
            return false;
        }

        log.warn("timed out event batch after {} seconds not acked", ttl);
        return true;
    }

    public final void resetSendTimestamp() {
        sendTimestamp = System.currentTimeMillis() / 1000;
    }

    public final boolean isFailed() {
        return status == FAILED;
    }

    public final boolean isCommitted() {
        return status == COMMITTED;
    }

    public final EventBatch init() {
        status = INIT;
        return this;
    }

    public final EventBatch fail() {
        status = FAILED;
        failureCount += 1;
        return this;
    }

    public final EventBatch commit() {
        status = COMMITTED;
        return this;
    }

    /** Forgets the last failure, because it was not a real attempt. */
    public final void discountFailure() {
        failureCount -= 1;
    }

    /**
     * Records why the batch failed. The invalid event is kept as an object and not as a position,
     * because events of closed partitions are removed from failed batches.
     */
    public final void setFailure(final Exception failure) {
        this.failure = failure;
        this.rejectedEvent = null;
        if (failure instanceof HecException) {
            int position = ((HecException) failure).getInvalidEventNumber();
            if (position >= 0 && position < events.size()) {
                rejectedEvent = events.get(position);
            }
        }
    }

    public final Exception getFailure() {
        return failure;
    }

    /** The event that Splunk reported as invalid, or null. */
    public final Event getRejectedEvent() {
        return rejectedEvent;
    }

    public final void setNextRetryTime(final long nextRetryTime) {
        this.nextRetryTime = nextRetryTime;
    }

    public final long getNextRetryTime() {
        return nextRetryTime;
    }

    /**
     * Splits the batch to find the event that Splunk rejects. If Splunk reported its position, the result is the
     * events before it, the event itself and the events after it. Otherwise the batch is cut in half.
     *
     * @return new batches, each smaller than this one, with all events in the same order
     */
    public final List<EventBatch> split() {
        int size = events.size();
        int from = size / 2;
        int to = from;
        for (int i = 0; i < size; i++) {
            if (events.get(i) == rejectedEvent) {
                from = i;
                to = i + 1;
                break;
            }
        }

        List<EventBatch> parts = new ArrayList<>();
        addPart(parts, 0, from);
        addPart(parts, from, to);
        addPart(parts, to, size);
        return parts;
    }

    private void addPart(List<EventBatch> parts, int from, int to) {
        if (from == to) {
            return;
        }
        EventBatch part = createFromThis();
        part.setEnableCompression(enableCompression);
        for (Event event: events.subList(from, to)) {
            part.add(event);
        }
        parts.add(part);
    }

    /** Removes events and keeps the batch length, which is sent as Content-Length, correct. */
    public final void removeEventsIf(final Predicate<Event> filter) {
        if (events.removeIf(filter)) {
            len = events.stream().mapToInt(Event::length).sum();
        }
    }

    public final int getFailureCount() {
        return failureCount;
    }

    public final List<Event> getEvents() {
        return events;
    }

    public final String getUUID() {return batchUUID.toString(); }

    // Total length of data for all events
    public final int length() {
        return len;
    }

    // Total number of events
    public final int size() {
        return events.size();
    }

    public final boolean isEmpty() {
        return events.isEmpty();
    }

    public final HttpEntity getHttpEntity() {
        AbstractHttpEntity e = new HttpEventBatchEntity();
        e.setContentType(getContentType());
        return e;
    }

    public final HttpEntity getHttpEntityTemplate() {
        AbstractHttpEntity e = new EntityTemplate(new GzipDataContentProducer());
        e.setContentEncoding("gzip");
        e.setContentType(getContentType());
        return e;
    }

    @Override
    public final String toString() {
        StringBuilder builder = new StringBuilder();
        builder.append("[");
        for (Event e: events) {
            builder.append(e.toString());
            builder.append(",");
        }
        builder.append("]");
        return builder.toString();
    }

    public boolean isEnableCompression() {
        return enableCompression;
    }

    public void setEnableCompression(boolean enableCompression) {
        this.enableCompression = enableCompression;
    }

    public final byte[] getDataOfBatch() throws IOException {
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream()) {
            for (final Event e : events) {
                e.writeTo(bos);
            }
            byte[] unCompressBytes = bos.toByteArray();
            return unCompressBytes;
        }
    }

    private class GzipDataContentProducer implements ContentProducer {

        @Override
        public void writeTo(OutputStream outputStream) throws IOException {
            OutputStream out = new GZIPOutputStream(outputStream);
            out.write(getDataOfBatch());
            out.flush();
            out.close();
        }
    }

    private class HttpEventBatchEntity extends AbstractHttpEntity {
        @Override
        public boolean isRepeatable() {
            return true;
        }

        @Override
        public long getContentLength() {
            return length();
        }

        @Override
        public boolean isStreaming() {
            return false;
        }

        @Override
        public InputStream getContent() throws IOException, UnsupportedOperationException {
            return new SequenceInputStream(new Enumeration<InputStream>() {
                int idx = -1;

                @Override
                public boolean hasMoreElements() {
                    return !events.isEmpty() && (idx + 1) < events.size();
                }

                @Override
                public InputStream nextElement() {
                    return events.get(++idx).getInputStream();
                }
            });
        }

        @Override
        public void writeTo(OutputStream outstream) throws IOException {
            for (final Event e : events) {
                e.writeTo(outstream);
            }
        }
    }
}
