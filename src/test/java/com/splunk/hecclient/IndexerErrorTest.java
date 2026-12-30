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
import org.apache.http.HttpVersion;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.message.BasicHeader;
import org.apache.http.message.BasicStatusLine;
import org.junit.Assert;
import org.junit.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IndexerErrorTest {
    @Test
    public void hecErrorHasCodeAndPosition() throws Exception {
        HecException ex = send(400, "{\"text\":\"Invalid data format\",\"code\":6,\"invalid-event-number\":3}", null);
        Assert.assertEquals(400, ex.getHttpStatus());
        Assert.assertEquals(6, ex.getHecCode());
        Assert.assertEquals(3, ex.getInvalidEventNumber());
        Assert.assertEquals(HecErrorType.BAD_RECORD, HecErrorType.of(ex));
    }

    @Test
    public void incorrectIndexPositionStartsAtOne() throws Exception {
        HecException ex = send(400, "{\"text\":\"Incorrect index\",\"code\":7,\"invalid-event-number\":5}", null);
        Assert.assertEquals(4, ex.getInvalidEventNumber());
        Assert.assertEquals(HecErrorType.CONFIGURATION, HecErrorType.of(ex));
    }

    @Test
    public void nonHecErrorKeepsTheStatus() throws Exception {
        for (String body : new String[]{"<html>too large</html>", "", "[]", "\"x\""}) {
            HecException ex = send(413, body, null);
            Assert.assertEquals(body, 413, ex.getHttpStatus());
            Assert.assertEquals(body, HecException.UNKNOWN, ex.getHecCode());
            Assert.assertEquals(body, HecErrorType.TOO_LARGE, HecErrorType.of(ex));
        }
    }

    @Test
    public void retryAfter() throws Exception {
        Assert.assertEquals(7000, send(429, "", "7").getRetryAfterMs());
        Assert.assertEquals(HecException.UNKNOWN, send(429, "", null).getRetryAfterMs());
        Assert.assertEquals(HecException.UNKNOWN, send(429, "", "Wed, 21 Oct 2026 07:28:00 GMT").getRetryAfterMs());
    }

    @Test
    public void status200WithErrorCodeIsNotDelivered() {
        String response = "{\"text\":\"Invalid data format\",\"code\":6,\"invalid-event-number\":0}";
        for (boolean ack : new boolean[]{true, false}) {
            PollerCallbackMock callback = new PollerCallbackMock();
            Poller poller = ack ? new HecAckPoller(callback) : new ResponsePoller(callback);
            EventBatch batch = UnitUtil.createBatch();
            poller.add(null, batch, response);
            Assert.assertTrue(batch.isFailed());
            Assert.assertTrue(callback.getCommitted().isEmpty());
            Assert.assertEquals(1, callback.getFailed().size());
            Assert.assertEquals(0, poller.getTotalOutstandingEventBatches());
        }
    }

    private static HecException send(int status, String body, String retryAfter) throws Exception {
        HttpEntity entity = new StringEntity(body);
        CloseableHttpResponse response = mock(CloseableHttpResponse.class);
        when(response.getStatusLine()).thenReturn(new BasicStatusLine(HttpVersion.HTTP_1_1, status, "x"));
        when(response.getEntity()).thenReturn(entity);
        if (retryAfter != null) {
            when(response.getFirstHeader("Retry-After")).thenReturn(new BasicHeader("Retry-After", retryAfter));
        }
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        when(client.execute(any(org.apache.http.client.methods.HttpUriRequest.class),
                any(org.apache.http.protocol.HttpContext.class))).thenReturn(response);

        PollerMock poller = new PollerMock();
        Assert.assertFalse(new Indexer("http://localhost:8088", "token", client, poller).send(UnitUtil.createBatch()));
        return (HecException) poller.getException();
    }
}
