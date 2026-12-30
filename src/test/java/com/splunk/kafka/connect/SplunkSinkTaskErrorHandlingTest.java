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

import com.splunk.hecclient.Event;
import com.splunk.hecclient.EventBatch;
import com.splunk.hecclient.HecBackPressureException;
import com.splunk.hecclient.HecException;
import com.splunk.hecclient.HecInf;
import com.splunk.hecclient.RawEventBatch;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Retry, DLQ and fail-the-task behaviour, against a fake Splunk that keeps what it has indexed. */
public class SplunkSinkTaskErrorHandlingTest {
    private static final String TOPIC = new UnitUtil(0).configProfile.getTopics();
    private static final TopicPartition TP = new TopicPartition(TOPIC, 1);
    private static final Collection<SinkRecord> NONE = Collections.emptyList();

    private final FakeSplunk splunk = new FakeSplunk();
    private final List<Long> dlq = new ArrayList<>();
    private final Map<String, String> config = new UnitUtil(0).createTaskConfig();
    private SplunkSinkTask task;
    private RuntimeException dlqError;
    private boolean dlqReporterAvailable = true;
    private long now = 1_000_000;
    private long timeout = -1;

    @Before
    public void setUp() {
        config.put(SplunkSinkConnectorConfig.RAW_CONF, "false");
        config.put(SplunkSinkConnectorConfig.ACK_CONF, "false");
        config.put(SplunkSinkConnectorConfig.MAX_BATCH_SIZE_CONF, "10");
        config.put(SplunkSinkConnectorConfig.INDEX_CONF, "");
        config.put(SplunkSinkConnectorConfig.SOURCE_CONF, "");
        config.put(SplunkSinkConnectorConfig.SOURCETYPE_CONF, "");
    }

    // ---- bad records ----

    @Test
    public void onlyTheBadRecordGoesToTheDlq() {
        for (boolean raw : new boolean[]{false, true}) {
            for (boolean position : new boolean[]{false, true}) {
                for (long bad = 0; bad < 10; bad++) {
                    reset();
                    config.put(SplunkSinkConnectorConfig.RAW_CONF, String.valueOf(raw));
                    enableDlq();
                    splunk.bad.add(bad);
                    splunk.givePosition = position;
                    start();
                    task.put(records(0, 10));
                    drain();
                    String name = "raw=" + raw + " position=" + position + " bad=" + bad;
                    Assert.assertEquals(name, Collections.singletonList(bad), dlq);
                    Assert.assertEquals(name, 9, splunk.indexed.size());
                    Assert.assertEquals(name, 10, committed());
                    Assert.assertEquals(name, 0, task.getTracker().totalEvents());
                }
            }
        }
    }

    @Test
    public void allRecordsBad() {
        enableDlq();
        for (long i = 0; i < 10; i++) {
            splunk.bad.add(i);
        }
        start();
        task.put(records(0, 10));
        drain();
        Assert.assertEquals(10, new HashSet<>(dlq).size());
        Assert.assertEquals(10, dlq.size());
        Assert.assertEquals(10, committed());
        Assert.assertTrue(splunk.indexed.isEmpty());
    }

    @Test
    public void wrongPositionNeverSendsAGoodRecordToTheDlq() {
        enableDlq();
        splunk.bad.add(7L);
        splunk.positionShift = -3;
        start();
        task.put(records(0, 10));
        drain();
        Assert.assertEquals(Collections.singletonList(7L), dlq);
        Assert.assertEquals(10, committed());
    }

    @Test
    public void offsetStopsAtTheBadRecordUntilItIsInTheDlq() {
        enableDlq();
        splunk.bad.add(4L);
        start();
        task.put(records(0, 10));          // rejected
        Assert.assertEquals(-1, committed());
        task.put(NONE);                    // split and sent
        Assert.assertEquals(4, committed());
        Assert.assertEquals(9, splunk.indexed.size());
        task.put(NONE);                    // written to the DLQ
        Assert.assertEquals(10, committed());
    }

    @Test
    public void failedDlqWriteFailsTheTask() {
        enableDlq();
        dlqError = new RuntimeException("no write");
        splunk.bad.add(4L);
        start();
        task.put(records(0, 10));
        assertTaskFails("Failed to write record " + TOPIC + "-1 offset 4 to the DLQ");
        Assert.assertEquals(4, committed());
    }

    @Test
    public void badRecordWithoutDlqFailsTheTaskOnTheFirstResponse() {
        for (String maxRetries : new String[]{"-1", "60"}) {
            for (String[] errors : new String[][]{{"all", null}, {"none", "dlq"}, {null, null}, {"all", " "}}) {
                reset();
                config.put(SplunkSinkConnectorConfig.MAX_RETRIES_CONF, maxRetries);
                config.put("errors.log.enable", "true"); // makes the framework offer a reporter that only logs
                putOrRemove(SplunkSinkConnectorConfig.ERRORS_TOLERANCE_CONF, errors[0]);
                putOrRemove(SplunkSinkConnectorConfig.DLQ_TOPIC_CONF, errors[1]);
                splunk.bad.add(4L);
                start();
                task.put(records(0, 10));
                assertTaskFails(TOPIC + "-1 offset 4");
                Assert.assertEquals(1, splunk.requests);
                Assert.assertTrue(dlq.isEmpty());
                Assert.assertEquals(-1, committed());
            }
        }
    }

    @Test
    public void oldConnectVersionWithoutReporterFailsTheTask() {
        enableDlq();
        dlqReporterAvailable = false;
        splunk.bad.add(4L);
        start();
        task.put(records(0, 10));
        assertTaskFails("no DLQ is configured");
    }

    // ---- too large ----

    @Test
    public void tooLargeBatchIsSplitEvenWithoutDlq() {
        splunk.maxEvents = 3;
        start();
        task.put(records(0, 10));
        drain();
        Assert.assertEquals(10, splunk.indexed.size());
        Assert.assertEquals(10, committed());
    }

    @Test
    public void tooLargeRecord() {
        splunk.tooLarge.add(4L);
        start();
        task.put(records(0, 10));
        assertTaskFails(TOPIC + "-1 offset 4");
        Assert.assertEquals(4, committed());

        reset();
        enableDlq();
        splunk.tooLarge.add(4L);
        start();
        task.put(records(0, 10));
        drain();
        Assert.assertEquals(Collections.singletonList(4L), dlq);
        Assert.assertEquals(10, committed());
    }

    // ---- configuration ----

    @Test
    public void wrongConfigurationFailsTheTaskAndLeavesTheDlqEmpty() {
        int[][] errors = {{403, 4}, {401, 2}, {400, 7}, {404, -1}, {403, -1}};
        for (int[] error : errors) {
            reset();
            enableDlq();
            splunk.outage = new HecException("x", error[0], error[1], 1);
            start();
            task.put(records(0, 10));
            assertTaskFails("token, index or URL");
            Assert.assertEquals(1, splunk.requests);
            Assert.assertTrue(dlq.isEmpty());
            Assert.assertEquals(-1, committed());
        }
    }

    // ---- temporary errors ----

    @Test
    public void backoffDoublesUpToTheMaximum() {
        config.put(SplunkSinkConnectorConfig.RETRY_BACKOFF_MAX_MS_CONF, "10000");
        splunk.outage = new HecException("busy", 503, 9, -1);
        start();
        task.put(records(0, 10));
        for (long expected : new long[]{1000, 2000, 4000, 8000, 10000, 10000}) {
            Assert.assertTrue(timeout + " for " + expected, timeout <= expected && timeout >= expected * 0.8);
            int before = splunk.requests;
            long wait = timeout;
            for (int i = 0; i < 100; i++) {
                task.put(NONE); // as Connect does while the connector is paused
            }
            now += wait - 1;
            task.put(NONE);
            Assert.assertEquals("no request before the wait is over", before, splunk.requests);
            now += 1;
            task.put(NONE);
            Assert.assertEquals(before + 1, splunk.requests);
        }
        splunk.outage = null;
        drain();
        Assert.assertEquals(10, committed());
        Assert.assertTrue(dlq.isEmpty());
    }

    @Test
    public void retryAfterIsHonoured() {
        splunk.outage = new HecException("slow down", 429, 26, -1).setRetryAfterMs(30_000);
        start();
        task.put(records(0, 10));
        Assert.assertEquals(30_000, timeout);
    }

    @Test
    public void noBackoffKeepsTheOldTiming() {
        config.put(SplunkSinkConnectorConfig.RETRY_BACKOFF_MAX_MS_CONF, "0");
        splunk.outage = new HecException("busy", 503, 9, -1).setRetryAfterMs(30_000);
        start();
        task.put(records(0, 10));
        for (int i = 2; i < 10; i++) {
            task.put(NONE);
            Assert.assertEquals(i, splunk.requests);
        }
        Assert.assertEquals("no extra put() calls are requested", -1, timeout);
    }

    @Test
    public void exhaustedRetriesFailTheTask() {
        enableDlq();
        config.put(SplunkSinkConnectorConfig.MAX_RETRIES_CONF, "3");
        splunk.outage = new HecException("busy", 503, 9, -1);
        start();
        task.put(records(0, 10));
        assertTaskFails("after 3 retries");
        Assert.assertEquals("first attempt and 3 retries", 4, splunk.requests);
        Assert.assertTrue(dlq.isEmpty());
        Assert.assertEquals(-1, committed());
    }

    @Test
    public void backPressureDoesNotUseUpRetries() {
        config.put(SplunkSinkConnectorConfig.MAX_RETRIES_CONF, "3");
        splunk.outage = new HecBackPressureException("All channels have back pressure");
        start();
        task.put(records(0, 10));
        for (int i = 0; i < 100; i++) {
            now += 1000;
            task.put(NONE);
        }
        splunk.outage = null;
        drain();
        Assert.assertEquals(10, committed());
    }

    @Test
    public void newRecordsAreDeliveredWhileAnotherBatchWaits() {
        splunk.outage = new HecException("busy", 503, 9, -1);
        start();
        task.put(records(0, 10));
        splunk.outage = null;
        task.put(records(10, 10));
        Assert.assertEquals(10, splunk.indexed.size());
        Assert.assertEquals("offset must not pass the waiting batch", -1, committed());
        drain();
        Assert.assertEquals(20, committed());
    }

    /** With a limit, the task used to log a drop, pin the offsets and stall at the outstanding limit (PR 86). */
    @Test
    public void taskDoesNotStallAfterExhaustedRetries() {
        config.put(SplunkSinkConnectorConfig.MAX_RETRIES_CONF, "3");
        config.put(SplunkSinkConnectorConfig.MAX_OUTSTANDING_EVENTS_CONF, "100");
        splunk.outage = new HecException("busy", 503, 9, -1);
        start();
        task.put(records(0, 5));
        flush();
        assertTaskFails("after 3 retries");

        // restart from the committed offset with Splunk back
        splunk.outage = null;
        start();
        for (int offset = 0; offset < 300; offset += 10) {
            task.put(records(offset, 10));
        }
        Assert.assertEquals(300, committed());
        Assert.assertEquals(0, task.getTracker().totalEvents());
    }

    // ---- offsets ----

    @Test
    public void offsetNeverPassesAnUndeliveredRecordOfAnotherHeaderGroup() {
        config.put(SplunkSinkConnectorConfig.RAW_CONF, "true");
        config.put(SplunkSinkConnectorConfig.HEADER_SUPPORT_CONF, "true");
        List<SinkRecord> records = records(0, 10);
        for (SinkRecord record : records) {
            record.headers().addString("splunk.header.index", "index" + record.kafkaOffset() % 2);
        }
        // whichever group is sent first is delivered, the other one is not
        splunk.outageAfterRequests = 1;
        start();
        task.put(records);
        Assert.assertEquals(5, splunk.indexed.size());
        long firstUndelivered = splunk.indexed.contains(0L) ? 1 : -1;
        Assert.assertEquals(firstUndelivered, committed());
    }

    @Test
    public void malformedRecordIsTrackedByItsRealOffset() {
        start();
        List<SinkRecord> records = records(0, 9);
        records.add(new SinkRecord(TOPIC, 1, null, null, null, new SplunkSinkTaskTest.UnserializableRecordValue(), 9));
        task.put(records);
        Assert.assertEquals(10, committed());
        Assert.assertEquals(0, task.getTracker().totalEvents());
    }

    @Test
    public void closedPartitionIsRemovedFromARejectedBatch() {
        enableDlq();
        TopicPartition other = new TopicPartition(TOPIC, 2);
        splunk.bad.add(7L);
        start();
        task.open(Collections.singletonList(other));
        List<SinkRecord> records = new ArrayList<>();
        for (long i = 0; i < 5; i++) {
            records.add(new SinkRecord(TOPIC, 2, null, null, null, "other", 100 + i));
        }
        records.addAll(records(5, 5));
        task.put(records); // rejected at position 7: events 0 to 4 are from the other partition
        task.close(Collections.singletonList(other));
        drain();
        Assert.assertEquals(Collections.singletonList(7L), dlq);
        Assert.assertEquals(10, committed());
        Assert.assertEquals(0, task.getTracker().totalEvents());
    }

    // ---- wake up ----

    @Test
    public void splitsAreHandledWithoutWaiting() {
        enableDlq();
        splunk.bad.add(4L);
        start();
        task.put(records(0, 10));
        Assert.assertEquals(1, timeout);
        drain();
        timeout = -1;
        task.put(NONE);
        Assert.assertEquals("nothing left to do", -1, timeout);
    }

    /**
     * Random errors, bad records and restarts. Whatever happens, a record below the committed offset must be in
     * Splunk or in the DLQ, and only bad records may be in the DLQ.
     */
    @Test
    public void nothingIsLost() {
        for (int seed = 0; seed < Integer.getInteger("seeds", 300); seed++) {
            reset();
            Random random = new Random(seed);
            enableDlq();
            boolean raw = random.nextBoolean();
            config.put(SplunkSinkConnectorConfig.RAW_CONF, String.valueOf(raw));
            config.put(SplunkSinkConnectorConfig.HEADER_SUPPORT_CONF, String.valueOf(random.nextBoolean()));
            config.put(SplunkSinkConnectorConfig.MAX_RETRIES_CONF, random.nextBoolean() ? "2" : "-1");
            config.put(SplunkSinkConnectorConfig.MAX_BATCH_SIZE_CONF, String.valueOf(1 + random.nextInt(12)));
            splunk.givePosition = random.nextBoolean();
            splunk.positionShift = random.nextInt(5) == 0 ? random.nextInt(5) - 2 : 0;
            splunk.random = random;
            int total = 60;
            for (long i = 0; i < total; i++) {
                if (random.nextInt(8) == 0) {
                    splunk.bad.add(i);
                }
            }

            long resumeFrom = 0;
            int restarts = 0;
            start();
            int next = 0;
            for (int step = 0; committedOr(resumeFrom) < total; step++) {
                Assert.assertTrue("seed " + seed + " makes no progress", step < 20_000);
                splunk.errorRate = step < 200 ? 0.3 : 0;
                int count = Math.min(random.nextInt(15), total - next);
                List<SinkRecord> records = records(next, count);
                records.forEach(r -> r.headers().addString("splunk.header.index", "i" + r.kafkaOffset() % 3));
                boolean failed = false;
                try {
                    task.put(records);
                    next += count;
                } catch (RetriableException ex) {
                    // Connect sends the same records again
                } catch (ConnectException ex) {
                    failed = true;
                }
                if (next == total) {
                    flush();
                }
                now += random.nextInt(5000);

                long committed = committedOr(resumeFrom);
                for (long i = 0; i < committed; i++) {
                    Assert.assertTrue("seed " + seed + " lost " + i,
                            splunk.bad.contains(i) ? dlq.contains(i) : splunk.indexed.contains(i));
                }
                if (failed || random.nextInt(60) == 0) {
                    resumeFrom = committed;
                    next = (int) committed;
                    restarts++;
                    start();
                }
            }
            Assert.assertTrue("seed " + seed, splunk.bad.containsAll(dlq));
            Assert.assertTrue(restarts >= 0);
        }
    }

    // ---- helpers ----

    private void reset() {
        config.keySet().removeIf(key -> key.startsWith("errors."));
        config.remove(SplunkSinkConnectorConfig.HEADER_SUPPORT_CONF);
        splunk.clear();
        dlq.clear();
        dlqError = null;
    }

    private void enableDlq() {
        config.put(SplunkSinkConnectorConfig.ERRORS_TOLERANCE_CONF, "all");
        config.put(SplunkSinkConnectorConfig.DLQ_TOPIC_CONF, "dlq");
    }

    private void putOrRemove(String key, String value) {
        if (value == null) {
            config.remove(key);
        } else {
            config.put(key, value);
        }
    }

    private void start() {
        ErrantRecordReporter reporter = (record, error) -> {
            CompletableFuture<Void> result = new CompletableFuture<>();
            if (dlqError == null) {
                dlq.add(record.kafkaOffset());
                result.complete(null);
            } else {
                result.completeExceptionally(dlqError);
            }
            return result;
        };
        SinkTaskContext context = mock(SinkTaskContext.class);
        if (dlqReporterAvailable) {
            when(context.errantRecordReporter()).thenReturn(reporter);
        } else {
            when(context.errantRecordReporter()).thenThrow(new NoSuchMethodError());
        }
        doAnswer(call -> timeout = call.getArgument(0)).when(context).timeout(anyLong());

        timeout = -1;
        task = new SplunkSinkTask();
        splunk.task = task;
        task.setHec(splunk);
        task.setClock(() -> now);
        task.initialize(context);
        task.start(config);
        task.open(Collections.singletonList(TP));
    }

    // Records are normally sent when the flush window is over. Send them now.
    private void flush() {
        try {
            java.lang.reflect.Field lastFlushed = SplunkSinkTask.class.getDeclaredField("lastFlushed");
            lastFlushed.setAccessible(true);
            lastFlushed.set(task, 0L);
        } catch (ReflectiveOperationException ex) {
            throw new AssertionError(ex);
        }
    }

    private void drain() {
        for (int i = 0; i < 200; i++) {
            now += 60_000;
            try {
                task.put(NONE);
            } catch (RetriableException ex) {
                // called again
            }
        }
    }

    private void assertTaskFails(String message) {
        for (int i = 0; i < 50; i++) {
            now += 60_000;
            try {
                task.put(NONE);
            } catch (RetriableException ex) {
                // called again
            } catch (ConnectException ex) {
                Assert.assertTrue(ex.getMessage(), ex.getMessage().contains(message));
                return;
            }
        }
        Assert.fail("task did not fail");
    }

    private long committed() {
        return committedOr(-1);
    }

    private long committedOr(long other) {
        return task.preCommit(new HashMap<>()).containsKey(TP) ? task.preCommit(new HashMap<>()).get(TP).offset() : other;
    }

    private static List<SinkRecord> records(long from, int count) {
        List<SinkRecord> records = new ArrayList<>();
        for (long i = from; i < from + count; i++) {
            records.add(new SinkRecord(TOPIC, 1, null, null, null, "event " + i, i));
        }
        return records;
    }

    private static final class FakeSplunk implements HecInf {
        final Set<Long> bad = new HashSet<>();
        final Set<Long> tooLarge = new HashSet<>();
        final Set<Long> indexed = new TreeSet<>();
        SplunkSinkTask task;
        Random random;
        double errorRate;
        HecException outage;
        int outageAfterRequests;
        int maxEvents;
        int positionShift;
        boolean givePosition;
        int requests;

        FakeSplunk() {
            clear();
        }

        void clear() {
            bad.clear();
            tooLarge.clear();
            indexed.clear();
            random = null;
            errorRate = 0;
            outage = null;
            outageAfterRequests = Integer.MAX_VALUE;
            maxEvents = Integer.MAX_VALUE;
            positionShift = 0;
            givePosition = true;
            requests = 0;
        }

        @Override
        public void send(EventBatch batch) {
            requests++;
            HecException error = index(batch);
            if (error == null) {
                batch.commit();
                task.onEventCommitted(Arrays.asList(batch));
            } else {
                batch.fail();
                task.onEventFailure(Arrays.asList(batch), error);
            }
        }

        // Like Splunk, events before the bad one are indexed although the request is rejected.
        private HecException index(EventBatch batch) {
            if (outage != null) {
                return outage;
            }
            if (requests > outageAfterRequests) {
                return new HecException("busy", 503, 9, -1);
            }
            if (random != null && random.nextDouble() < errorRate) {
                return random.nextBoolean() ? new HecException("busy", 503, 9, -1)
                        : new HecException("io", new java.io.IOException());
            }
            List<Event> events = batch.getEvents();
            if (events.size() > maxEvents) {
                return new HecException("too large", 413, -1, -1);
            }
            for (Event event : events) {
                if (tooLarge.contains(offset(event))) {
                    return new HecException("too large", 413, -1, -1);
                }
            }
            boolean position = givePosition && !(batch instanceof RawEventBatch);
            for (int i = 0; i < events.size(); i++) {
                if (bad.contains(offset(events.get(i)))) {
                    return new HecException("bad", 400, position ? 6 : 5, position ? i + positionShift : -1);
                }
                if (position) {
                    indexed.add(offset(events.get(i)));
                }
            }
            for (Event event : events) {
                indexed.add(offset(event));
            }
            return null;
        }

        private static long offset(Event event) {
            return ((SinkRecord) event.getTied()).kafkaOffset();
        }

        @Override
        public void close() {
        }
    }
}
