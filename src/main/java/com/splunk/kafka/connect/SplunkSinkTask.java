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
package com.splunk.kafka.connect;

import com.splunk.hecclient.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.header.Headers;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.connect.header.Header;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class SplunkSinkTask extends SinkTask implements PollerCallback {
    private static final Logger log = LoggerFactory.getLogger(SplunkSinkTask.class);
    private static long flushWindow = 30 * 1000; // 30 seconds
    private static final String HEADERTOKEN = "$$$";
    private static final long RETRY_BACKOFF_INITIAL_MS = 1000;
    private static final long SPLIT_POLL_MS = 1000;
    private static final long CLOCK_START = System.nanoTime();
    // Below the default max.poll.interval.ms (5 minutes), so that a stuck DLQ write fails the task
    // instead of getting it removed from the consumer group.
    private static final long DLQ_WRITE_TIMEOUT_MS = 2 * 60 * 1000;

    private HecInf hec;
    private KafkaRecordTracker tracker;
    private SplunkSinkConnectorConfig connectorConfig;
    private List<SinkRecord> bufferedRecords;
    private long lastFlushed = System.currentTimeMillis();
    private long threadId = Thread.currentThread().getId();
    private LongSupplier clock = () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - CLOCK_START); // never goes back
    private ErrantRecordReporter errantRecordReporter; // null when no DLQ is configured
    // Parts of split batches that Splunk has not answered yet. Compared by identity.
    private final Set<EventBatch> splitsInFlight = Collections.newSetFromMap(new IdentityHashMap<>());

    private static final String HOSTNAME;
    static {
        String h = null;
        try {
            h = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
        }
        HOSTNAME = h;
    }

    @Override
    public void start(Map<String, String> taskConfig) {
        connectorConfig = new SplunkSinkConnectorConfig(taskConfig);
        if (hec == null) {
            hec = createHec();
        }
        tracker = new KafkaRecordTracker();
        errantRecordReporter = connectorConfig.dlqEnabled ? getErrantRecordReporter() : null;
        bufferedRecords = new ArrayList<>();
        if(connectorConfig.flushWindow > 0) {
            flushWindow = connectorConfig.flushWindow * 1000; // Flush window set to user configured value (Multiply by 1000 as all the calculations are done in milliseconds)
        }
    }

    private ErrantRecordReporter getErrantRecordReporter() {
        try {
            return context == null ? null : context.errantRecordReporter();
        } catch (NoSuchMethodError | NoClassDefFoundError e) {
            log.warn("This Connect version does not let connectors write to the DLQ. The task will fail on bad records.");
            return null;
        }
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        try {
            handleRecords(records);
        } finally {
            requestNextPut();
        }
    }

    private void handleRecords(Collection<SinkRecord> records) {
        long startTime = System.currentTimeMillis();
        log.debug("tid={} received {} records with total {} outstanding events tracked", threadId, records.size(), tracker.totalEvents());

        handleFailedBatches();

        preventTooManyOutstandingEvents();

        bufferedRecords.addAll(records);
        if (bufferedRecords.size() < connectorConfig.maxBatchSize) {
            if (System.currentTimeMillis() - lastFlushed < flushWindow) {
                logDuration(startTime);
                // still in flush window, buffer the records and return
                return;
            }

            if (bufferedRecords.isEmpty()) {
                lastFlushed = System.currentTimeMillis();
                logDuration(startTime);
                return;
            }
        }

        // either flush window reached or max batch size reached
        records = bufferedRecords;
        bufferedRecords = new ArrayList<>();
        lastFlushed = System.currentTimeMillis();
        if (connectorConfig.raw) {
            /* /raw endpoint */
            handleRaw(records);
        } else {
            /* /event endpoint */
            handleEvent(records);
        }
        logDuration(startTime);
    }

    private void logDuration(long startTime) {
        long endTime = System.currentTimeMillis();
        log.debug("tid={} cost={} ms", threadId, endTime - startTime);
    }

    // for testing hook
    SplunkSinkTask setHec(final HecInf hec) {
        this.hec = hec;
        return this;
    }

    KafkaRecordTracker getTracker() {
        return tracker;
    }

    // for testing hook
    void setClock(final LongSupplier clock) {
        this.clock = clock;
    }

    private void handleFailedBatches() {
        Collection<EventBatch> due = tracker.getAndRemoveFailedRecords(clock.getAsLong());
        due.forEach(splitsInFlight::remove); // not removeAll(), which may use EventBatch.equals()
        due.removeIf(EventBatch::isEmpty); // all its partitions were closed

        // Check all batches first, so that nothing more is sent when the task has to fail.
        for (final EventBatch batch: due) {
            failTaskIfUnrecoverable(batch);
        }

        Map<EventBatch, Future<Void>> dlqWrites = new IdentityHashMap<>();
        for (final EventBatch batch: due) {
            if (HecErrorType.of(batch.getFailure()) == HecErrorType.TEMPORARY) {
                log.warn("attempting to resend batch {} with {} events, this is attempt {} out of {} for this batch ",
                          batch.getUUID(), batch.size(), batch.getFailureCount(), connectorConfig.maxRetries);
                send(batch);
            } else if (batch.size() > 1) {
                splitAndSend(batch);
            } else {
                dlqWrites.put(batch, sendToDlq(batch));
            }
        }
        awaitDlqWrites(dlqWrites);

        if (!due.isEmpty()) {
            log.info("handled {} failed batches", due.size());
        }

        // Batches that failed again just now or are still waiting for their next attempt.
        long failedEvents = 0;
        for (final EventBatch batch: tracker.getFailedBatches()) {
            failedEvents += batch.size();
        }
        if (failedEvents * 10 > connectorConfig.maxOutstandingEvents) {
            String msg = String.format("failed events have reached 10 %% of max outstanding events %d, pausing the pull of events for a while", connectorConfig.maxOutstandingEvents);
            throw new RetriableException(new HecException(msg));
        }
    }

    /**
     * Fails the task when the batch can neither be retried nor sent to the DLQ. Its offsets are not
     * committed, so the records are read again after a restart.
     */
    private void failTaskIfUnrecoverable(final EventBatch batch) {
        String reason;
        switch (HecErrorType.of(batch.getFailure())) {
            case TEMPORARY:
                if (connectorConfig.maxRetries <= 0 || batch.getFailureCount() <= connectorConfig.maxRetries) {
                    return;
                }
                reason = String.format("Splunk is still not accepting data after %d retries (%s)",
                        connectorConfig.maxRetries, SplunkSinkConnectorConfig.MAX_RETRIES_CONF);
                break;
            case CONFIGURATION:
                reason = "Splunk rejected the token, index or URL. Fix the configuration and restart the task";
                break;
            case TOO_LARGE:
                if (batch.size() > 1) {
                    return; // the records may be fine in smaller requests
                }
                // fall through
            default:
                if (errantRecordReporter != null) {
                    return;
                }
                reason = String.format("Splunk rejected a bad record and no DLQ is configured (%s=all and %s)",
                        SplunkSinkConnectorConfig.ERRORS_TOLERANCE_CONF, SplunkSinkConnectorConfig.DLQ_TOPIC_CONF);
        }
        List<Event> records = batch.getRejectedEvent() == null
                ? batch.getEvents() : Collections.singletonList(batch.getRejectedEvent());
        throw new ConnectException(String.format("%s. Records: %s", reason, describeOffsets(records)), batch.getFailure());
    }

    private void splitAndSend(final EventBatch batch) {
        List<EventBatch> parts = batch.split();
        log.warn("splitting rejected batch {} with {} events into {} batches to find the bad record",
                  batch.getUUID(), batch.size(), parts.size());
        tracker.replaceEventBatch(batch, parts);
        splitsInFlight.addAll(parts);
        for (final EventBatch part: parts) {
            send(part);
        }
    }

    private Future<Void> sendToDlq(final EventBatch batch) {
        log.warn("sending record {} to the DLQ, because Splunk rejected it: {}",
                  describeOffsets(batch.getEvents()), batch.getFailure().getMessage());
        return errantRecordReporter.report((SinkRecord) batch.getEvents().get(0).getTied(), batch.getFailure());
    }

    // Offsets may only move past a bad record once it is safely in the DLQ.
    private void awaitDlqWrites(final Map<EventBatch, Future<Void>> dlqWrites) {
        if (dlqWrites.isEmpty()) {
            return;
        }

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(DLQ_WRITE_TIMEOUT_MS);
        for (final Map.Entry<EventBatch, Future<Void>> write: dlqWrites.entrySet()) {
            Exception error;
            try {
                write.getValue().get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                write.getKey().commit();
                continue;
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                error = ex;
            } catch (ExecutionException | TimeoutException ex) {
                error = ex;
            }
            throw new ConnectException("Failed to write record " + describeOffsets(write.getKey().getEvents()) + " to the DLQ", error);
        }
        tracker.removeAckedEventBatches(new ArrayList<>(dlqWrites.keySet()));
    }

    private static String describeOffsets(final List<Event> events) {
        Map<String, LongSummaryStatistics> offsets = new TreeMap<>();
        for (final Event event: events) {
            if (event.getTied() instanceof SinkRecord) {
                SinkRecord record = (SinkRecord) event.getTied();
                offsets.computeIfAbsent(record.topic() + "-" + record.kafkaPartition(), k -> new LongSummaryStatistics())
                        .accept(record.kafkaOffset());
            }
        }
        StringJoiner description = new StringJoiner(", ");
        offsets.forEach((tp, range) -> description.add(range.getMin() == range.getMax()
                ? tp + " offset " + range.getMin()
                : tp + " offsets " + range.getMin() + " to " + range.getMax()));
        return description.toString();
    }

    /** Sets when the batch is handled again. Only temporary errors have to wait. */
    private void scheduleRetry(final EventBatch batch) {
        if (HecErrorType.of(batch.getFailure()) != HecErrorType.TEMPORARY || connectorConfig.retryBackoffMaxMs == 0) {
            batch.setNextRetryTime(0);
            return;
        }

        int doublings = Math.min(Math.max(batch.getFailureCount() - 1, 0), 20);
        long backoff = Math.min(RETRY_BACKOFF_INITIAL_MS << doublings, connectorConfig.retryBackoffMaxMs);
        // Take off up to 20 % so that batches that failed together do not all come back together.
        backoff -= (long) (backoff * 0.2 * ThreadLocalRandom.current().nextDouble());
        if (batch.getFailure() instanceof HecException) {
            long retryAfter = ((HecException) batch.getFailure()).getRetryAfterMs();
            backoff = Math.max(backoff, Math.min(retryAfter, SplunkSinkConnectorConfig.RETRY_BACKOFF_MAX_MS_LIMIT));
        }
        batch.setNextRetryTime(clock.getAsLong() + backoff);
    }

    /**
     * Without new records, Connect calls put() only when offsets are due to be committed. Ask for an earlier
     * call when a batch has to be retried or split before that.
     */
    private void requestNextPut() {
        if (context == null) {
            return;
        }

        long now = clock.getAsLong();
        long wait = Long.MAX_VALUE;
        for (final EventBatch batch: tracker.getFailedBatches()) {
            if (connectorConfig.retryBackoffMaxMs > 0 || HecErrorType.of(batch.getFailure()) != HecErrorType.TEMPORARY) {
                wait = Math.min(wait, Math.max(1, batch.getNextRetryTime() - now));
            }
        }
        // With ACKs or several threads, a part can be rejected after put() has returned.
        splitsInFlight.removeIf(EventBatch::isCommitted);
        if (!splitsInFlight.isEmpty()) {
            wait = Math.min(wait, SPLIT_POLL_MS);
        }
        if (wait != Long.MAX_VALUE) {
            context.timeout(wait);
        }
    }

    private void preventTooManyOutstandingEvents() {
        if (tracker.totalEvents() >= connectorConfig.maxOutstandingEvents) {
            String msg = String.format("max outstanding events %d have reached, pause the pull for a while", connectorConfig.maxOutstandingEvents);
            throw new RetriableException(new HecException(msg));
        }
    }

    private void handleRaw(final Collection<SinkRecord> records) {
        if(connectorConfig.headerSupport) {
            if(records != null) { handleRecordsWithHeader(records); }
        } else if (connectorConfig.hasMetaDataConfigured()) {
            // when setup metadata - index, source, sourcetype, we need partition records for /raw
            Map<TopicPartition, Collection<SinkRecord>> partitionedRecords = partitionRecords(records);
            List<EventBatch> batches = new ArrayList<>();
            for (Map.Entry<TopicPartition, Collection<SinkRecord>> entry: partitionedRecords.entrySet()) {
                EventBatch batch = createRawEventBatch(entry.getKey());
                batch.setEnableCompression(connectorConfig.enableCompression);
                batches.addAll(createBatches(entry.getValue(), batch));
            }
            trackAndSend(batches);
        } else {
            EventBatch batch = createRawEventBatch(null);
            batch.setEnableCompression(connectorConfig.enableCompression);
            trackAndSend(createBatches(records, batch));
        }
    }

    private void handleRecordsWithHeader(final Collection<SinkRecord> records) {
        HashMap<String, ArrayList<SinkRecord>> recordsWithSameHeaders = new HashMap<>();

        for (SinkRecord record : records) {
            String key = headerId(record);
            if (!recordsWithSameHeaders.containsKey(key)) {
                ArrayList<SinkRecord> recordList = new ArrayList<SinkRecord>();
                recordsWithSameHeaders.put(key, recordList);
            }
            ArrayList<SinkRecord> recordList = recordsWithSameHeaders.get(key);
            recordList.add(record);
        }

        List<EventBatch> batches = new ArrayList<>();
        Iterator<Map.Entry<String, ArrayList<SinkRecord>>> itr = recordsWithSameHeaders.entrySet().iterator();
        while(itr.hasNext()) {
            Map.Entry<String, ArrayList<SinkRecord>> set = itr.next();
            String splunkSinkRecordKey = set.getKey();
            ArrayList<SinkRecord> recordArrayList = set.getValue();

            EventBatch batch = createRawHeaderEventBatch(splunkSinkRecordKey);
            batch.setEnableCompression(connectorConfig.enableCompression);
            batches.addAll(createBatches(recordArrayList, batch));
        }
        trackAndSend(batches);
        log.debug("{} records have been bucketed in to {} batches", records.size(), recordsWithSameHeaders.size());
    }

    public String headerId(SinkRecord sinkRecord) {
        Headers headers = sinkRecord.headers();

        Header indexHeader = headers.lastWithName(connectorConfig.headerIndex);
        Header hostHeader = headers.lastWithName(connectorConfig.headerHost);
        Header sourceHeader = headers.lastWithName(connectorConfig.headerSource);
        Header sourcetypeHeader = headers.lastWithName(connectorConfig.headerSourcetype);

        Map<String, String> metas = connectorConfig.topicMetas.get(sinkRecord.topic());


        StringBuilder headerString = new StringBuilder();

        if(indexHeader != null && indexHeader.value() != null) {
            headerString.append(indexHeader.value().toString());
        } else {
            if(metas != null) {
                headerString.append(metas.get("index"));
            }
        }

        headerString.append(insertHeaderToken());

        if(hostHeader != null && hostHeader.value() != null) {
            headerString.append(hostHeader.value().toString());
        } else {
            if(metas != null) {
                headerString.append("default-host");
            }
        }

        headerString.append(insertHeaderToken());

        if(sourceHeader != null && sourceHeader.value() != null) {
            headerString.append(sourceHeader.value().toString());
        } else {
            if(metas != null) {
                headerString.append(metas.get("source"));
            }
        }

        headerString.append(insertHeaderToken());

        if(sourcetypeHeader != null && sourcetypeHeader.value() != null) {
            headerString.append(sourcetypeHeader.value().toString());
        } else {
            if(metas != null) {
                headerString.append(metas.get("sourcetype"));
            }
        }

        headerString.append(insertHeaderToken());

        return headerString.toString();
    }

    public String insertHeaderToken() {
        return HEADERTOKEN;
    }

    private void handleEvent(final Collection<SinkRecord> records) {
        EventBatch batch = new JsonEventBatch();
        batch.setEnableCompression(connectorConfig.enableCompression);
        trackAndSend(createBatches(records, batch));
    }

    /**
     * Tracks every batch before sending the first one. Batches can hold interleaved offsets, for example when
     * records are grouped by header. Otherwise an offset could be committed while a lower one is not tracked yet.
     */
    private void trackAndSend(final List<EventBatch> batches) {
        for (final EventBatch batch: batches) {
            tracker.addEventBatch(batch);
        }
        for (final EventBatch batch: batches) {
            send(batch);
        }
    }

    private List<EventBatch> createBatches(final Collection<SinkRecord> records, EventBatch batch) {
        List<EventBatch> batches = new ArrayList<>();
        for (final SinkRecord record: records) {
            Event event;
            try {
                event = createHecEventFrom(record);
            } catch (HecEmptyEventException | HecNullEventException ex) {
                log.warn("Ignoring Null/Empty event for topicPartitionOffset=({}, {}, {})",
                        record.topic(), record.kafkaPartition(), record.kafkaOffset(), ex);
                continue;
            } catch (HecException ex) {
                // Log only the exception type, not the wrapped throwable: its cause is a
                // serialization exception built over the Kafka record value, which must not be
                // logged. The topic/partition/offset above already identify the record.
                log.error("ignore malformed event for topicPartitionOffset=({}, {}, {}), exception: {}",
                        record.topic(), record.kafkaPartition(), record.kafkaOffset(), ex.getClass().getName());
                event = createHecEventFromMalformed(record);
                event.setTied(record); // track the offset of the real record
            }

            batch.add(event);
            if (batch.size() >= connectorConfig.maxBatchSize) {
                batches.add(batch);
                // start a new batch
                batch = batch.createFromThis();
                batch.setEnableCompression(connectorConfig.enableCompression);
            }
        }

        // Last batch
        if (!batch.isEmpty()) {
            batches.add(batch);
        }
        return batches;
    }

    private void send(final EventBatch batch) {
        batch.resetSendTimestamp();
        tracker.addEventBatch(batch);
        try {
            hec.send(batch);
        } catch (Exception ex) {
            batch.fail();
            onEventFailure(Arrays.asList(batch), ex);
            log.error("failed to send batch {}" ,batch.getUUID(), ex);
        }
    }

    private EventBatch createRawHeaderEventBatch(String splunkSinkRecord) {
        String[] split = splunkSinkRecord.split("[$]{3}", -1);

        return RawEventBatch.factory()
                .setIndex(split[0])
                .setHost(split[1])
                .setSource(split[2])
                .setSourcetype(split[3])
                .build();
    }

    // setup metadata on RawEventBatch
    private EventBatch createRawEventBatch(final TopicPartition tp) {
        if (tp == null) {
            return RawEventBatch.factory().build();
        }

        Map<String, String> metas = connectorConfig.topicMetas.get(tp.topic());
        if (metas == null || metas.isEmpty()) {
            return RawEventBatch.factory().build();
        }

        return RawEventBatch.factory()
                .setIndex(metas.get(SplunkSinkConnectorConfig.INDEX))
                .setSourcetype(metas.get(SplunkSinkConnectorConfig.SOURCETYPE))
                .setSource(metas.get(SplunkSinkConnectorConfig.SOURCE))
                .build();
    }

    @Override
    public void open(Collection<TopicPartition> partitions) {
        tracker.open(partitions);
    }

    @Override
    public void close(Collection<TopicPartition> partitions) {
        /* Purge buffered events tied to closed partitions because this task
         * won't be able to commit their offsets. */
        bufferedRecords.removeIf(r -> partitions.contains(
            new TopicPartition(r.topic(), r.kafkaPartition())));
        /* Tell tracker about now closed partitions so to clean up. */
        tracker.close(partitions);
    }

    @Override
    public Map<TopicPartition, OffsetAndMetadata> preCommit(Map<TopicPartition, OffsetAndMetadata> meta) {
        // tell Kafka Connect framework what are offsets we can safely commit to Kafka now
        Map<TopicPartition, OffsetAndMetadata> offsets = tracker.computeOffsets();
        log.debug("commits offsets offered={}, pushed={}", offsets, meta);
        return offsets;
    }

    @Override
    public void stop() {
        if (hec != null) {
            hec.close();
        }
    }

    @Override
    public String version() {
        return VersionUtils.getVersionString();
    }

    public void onEventCommitted(final List<EventBatch> batches) {
        tracker.removeAckedEventBatches(batches);
    }

    public void onEventFailure(final List<EventBatch> batches, Exception ex) {
        log.info("add {} failed batches", batches.size());
        for (EventBatch batch: batches) {
            batch.setFailure(ex);
            if (ex instanceof HecBackPressureException) {
                batch.discountFailure(); // nothing was sent, so this does not use up a retry
            }
            scheduleRetry(batch);
            tracker.addFailedEventBatch(batch);
        }
    }

    private Event createHecEventFrom(final SinkRecord record) {
        if (connectorConfig.raw) {
            RawEvent event = new RawEvent(record.value(), record);
            event.setLineBreaker(connectorConfig.lineBreaker);
            if(connectorConfig.headerSupport) {
                event = (RawEvent)addHeaders(event, record);
            }
            return event;
        }

        JsonEvent event;
        ObjectMapper objectMapper = new ObjectMapper();

        if(connectorConfig.hecEventFormatted) {
            try {
                event = objectMapper.readValue(record.value().toString(), JsonEvent.class);
                event.setTied(record);
                event.addFields(connectorConfig.enrichments);
            } catch(Exception e) {
                log.trace("event does not follow correct HEC pre-formatted format for record having offset: {}, topic Name: {} and topic Partition: {}", record.kafkaOffset(), record.topic(), record.kafkaPartition());
                event = createHECEventNonFormatted(record);
            }
        } else {
            event = createHECEventNonFormatted(record);
        }

        if(connectorConfig.headerSupport) {
            addHeaders(event, record);
        }

        if (connectorConfig.trackData) {
            Map<String, String> trackMetas = new HashMap<>();
            trackMetas.put("kafka_offset", String.valueOf(record.kafkaOffset()));
            trackMetas.put("kafka_timestamp", String.valueOf(record.timestamp()));
            trackMetas.put("kafka_topic", record.topic());
            trackMetas.put("kafka_partition", String.valueOf(record.kafkaPartition()));
            if (HOSTNAME != null)
                trackMetas.put("kafka_connect_host", HOSTNAME);
            event.addFields(trackMetas);
        }
        event.validate();

        return event;
    }

    private Event addHeaders(Event event, SinkRecord record) {
        Headers headers = record.headers();
        if(headers.isEmpty() &&  connectorConfig.headerCustom.isEmpty()) {
            return event;
        }

        Header headerIndex = headers.lastWithName(connectorConfig.headerIndex);
        Header headerHost = headers.lastWithName(connectorConfig.headerHost);
        Header headerSource = headers.lastWithName(connectorConfig.headerSource);
        Header headerSourcetype = headers.lastWithName(connectorConfig.headerSourcetype);

        if (headerIndex != null && headerIndex.value() != null) {
            event.setIndex(headerIndex.value().toString());
        }
        if (headerHost != null && headerHost.value() != null) {
            event.setHost(headerHost.value().toString());
        }
        if (headerSource != null && headerSource.value() != null) {
            event.setSource(headerSource.value().toString());
        }
        if (headerSourcetype != null && headerSourcetype.value() != null) {
            event.setSourcetype(headerSourcetype.value().toString());
        }

        // Custom headers are configured with a comma separated list passed in configuration
        // "custom_header_1,custom_header_2,custom_header_3"
        if (!connectorConfig.headerCustom.isEmpty()) {
            String[] customHeaders = connectorConfig.headerCustom.split(",\\s?");
            Map<String, String> headerMap = new HashMap<>();
            for (String header : customHeaders) {
                    Header customHeader = headers.lastWithName(header);
                if (customHeader != null) {
                    headerMap.put(header, customHeader.value().toString());
                }
            }
            event.addFields(headerMap);
        }
        return event;
    }

    private JsonEvent createHECEventNonFormatted(final SinkRecord record) {
        JsonEvent event = new JsonEvent(record.value(), record);
        if (connectorConfig.useRecordTimestamp && record.timestamp() != null) {
            event.setTime(record.timestamp() / 1000.0); // record timestamp is in milliseconds
        }

        Map<String, String> metas = connectorConfig.topicMetas.get(record.topic());
        if (metas != null) {
            event.setIndex(metas.get(SplunkSinkConnectorConfig.INDEX));
            event.setSourcetype(metas.get(SplunkSinkConnectorConfig.SOURCETYPE));
            event.setSource(metas.get(SplunkSinkConnectorConfig.SOURCE));
            event.addFields(connectorConfig.enrichments);
        }
        return event;
    }

    private Event createHecEventFromMalformed(final SinkRecord record) {
        Object data;
        if (connectorConfig.raw) {
            data = "timestamp=" + record.timestamp() + ", topic='" + record.topic() + '\'' +
                    ", partition=" + record.kafkaPartition() +
                    ", offset=" + record.kafkaOffset() + ", type=malformed";
        } else {
            Map<String, Object> v = new HashMap<>();
            v.put("timestamp", record.timestamp());
            v.put("topic", record.topic());
            v.put("partition", record.kafkaPartition());
            v.put("offset", record.kafkaOffset());
            v.put("type", "malformed");
            data = v;
        }

        final SinkRecord r = record.newRecord("malformed", 0, null, null, null, data, record.timestamp());
        return createHecEventFrom(r);
    }

    // partition records according to topic-partition key
    private Map<TopicPartition, Collection<SinkRecord>> partitionRecords(Collection<SinkRecord> records) {
        Map<TopicPartition, Collection<SinkRecord>> partitionedRecords = new HashMap<>();

        for (SinkRecord record: records) {
            TopicPartition key = new TopicPartition(record.topic(), record.kafkaPartition());
            Collection<SinkRecord> partitioned = partitionedRecords.get(key);
            if (partitioned == null) {
                partitioned = new ArrayList<>();
                partitionedRecords.put(key, partitioned);
            }
            partitioned.add(record);
        }
        return partitionedRecords;
    }

    private HecInf createHec() {
        if (connectorConfig.numberOfThreads > 1) {
            return new ConcurrentHec(connectorConfig.numberOfThreads, connectorConfig.ack,
                    connectorConfig.getHecConfig(), this);
        } else {
            if (connectorConfig.ack) {
                return Hec.newHecWithAck(connectorConfig.getHecConfig(), this);
            } else {
                return Hec.newHecWithoutAck(connectorConfig.getHecConfig(), this);
            }
        }
    }
}
