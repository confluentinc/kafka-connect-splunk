/*
 * Copyright 2017-2018 Splunk, Inc..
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

public class HecException extends RuntimeException {
    private static final long serialVersionUID = 35L;

    /** Value of a detail that Splunk did not return. */
    public static final int UNKNOWN = -1;

    private static final int INCORRECT_INDEX = 7;

    private int httpStatus = UNKNOWN;
    private int hecCode = UNKNOWN;
    private int invalidEventNumber = UNKNOWN;
    private long retryAfterMs = UNKNOWN;

    public HecException(String message) {
        super(message);
    }

    public HecException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * @param httpStatus         HTTP status of the response
     * @param hecCode            "code" in the HEC response body, or UNKNOWN
     * @param invalidEventNumber "invalid-event-number" in the HEC response body, or UNKNOWN
     */
    public HecException(String message, int httpStatus, int hecCode, int invalidEventNumber) {
        super(message);
        this.httpStatus = httpStatus;
        this.hecCode = hecCode;
        // Splunk counts from 0, except for "incorrect index", where it counts from 1.
        this.invalidEventNumber = hecCode == INCORRECT_INDEX && invalidEventNumber > 0
                ? invalidEventNumber - 1 : invalidEventNumber;
    }

    public int getHttpStatus() {
        return httpStatus;
    }

    public int getHecCode() {
        return hecCode;
    }

    /** Position of the first invalid event in the batch, starting at 0, or UNKNOWN. */
    public int getInvalidEventNumber() {
        return invalidEventNumber;
    }

    public long getRetryAfterMs() {
        return retryAfterMs;
    }

    public HecException setRetryAfterMs(long retryAfterMs) {
        this.retryAfterMs = retryAfterMs;
        return this;
    }
}
