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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
final class PostResponse {
    // {"text":"Success","code":0,"ackId":7}
    private String text;
    private int code = -1;
    private long ackId = -1;
    @JsonProperty("invalid-event-number")
    private int invalidEventNumber = HecException.UNKNOWN;

    PostResponse() {
    }

    public boolean isSucceed() {
        return code == 0;
    }

    public String getText() {
        return text;
    }

    public long getAckId() {
        return ackId;
    }

    /** For a response with HTTP status 200 whose code says that the events were not accepted. */
    HecException toException() {
        return new HecException(String.format("failed to post events text=%s, code=%d", text, code),
                200, code, invalidEventNumber);
    }

    public PostResponse setCode(int c) {
        code = c;
        return this;
    }

    public PostResponse setText(String t) {
        text = t;
        return this;
    }

    public PostResponse setAckId(long id) {
        ackId = id;
        return this;
    }
}
