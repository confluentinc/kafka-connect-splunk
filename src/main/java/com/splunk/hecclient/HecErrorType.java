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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * Decides what a failed HEC request means for its batch. The HEC code is checked first, then the HTTP status.
 * Anything that is not recognised is TEMPORARY, so that data is retried and never given up by mistake.
 */
public enum HecErrorType {
    /** Splunk is busy, restarting or unreachable. Retrying helps. */
    TEMPORARY,
    /** Token, index or URL is wrong. Every record would be rejected. */
    CONFIGURATION,
    /** At least one record in the batch can never be accepted. */
    BAD_RECORD,
    /** The request is too large. Only a problem with the record itself if it was sent alone. */
    TOO_LARGE;

    // 5 no data, 6 invalid data format, 12 event field is required, 13 event field cannot be blank,
    // 15 error in handling indexed fields
    private static final Set<Integer> BAD_RECORD_CODES = codes(5, 6, 12, 13, 15);

    // 1 token disabled, 2 token is required, 3 invalid authorization, 4 invalid token, 7 incorrect index,
    // 14 ACK is disabled, 16 query string authorization is not enabled, 21 invalid token, 22 token disabled
    private static final Set<Integer> CONFIGURATION_CODES = codes(1, 2, 3, 4, 7, 14, 16, 21, 22);

    // 8 internal server error, 9 server is busy, 10 channel is missing, 11 invalid channel, 18-20 and 23
    // server or ack is unhealthy or shutting down, 26 and 27 queue is at capacity
    private static final Set<Integer> TEMPORARY_CODES = codes(8, 9, 10, 11, 18, 19, 20, 23, 26, 27);

    public static HecErrorType of(final Throwable error) {
        if (!(error instanceof HecException)) {
            return TEMPORARY;
        }

        final int code = ((HecException) error).getHecCode();
        if (BAD_RECORD_CODES.contains(code)) {
            return BAD_RECORD;
        }
        if (CONFIGURATION_CODES.contains(code)) {
            return CONFIGURATION;
        }
        if (TEMPORARY_CODES.contains(code)) {
            return TEMPORARY;
        }

        switch (((HecException) error).getHttpStatus()) {
            case 401:
            case 403:
            case 404:
                return CONFIGURATION;
            case 413:
                return TOO_LARGE;
            default:
                return TEMPORARY;
        }
    }

    private static Set<Integer> codes(Integer... codes) {
        return Collections.unmodifiableSet(new HashSet<>(Arrays.asList(codes)));
    }
}
