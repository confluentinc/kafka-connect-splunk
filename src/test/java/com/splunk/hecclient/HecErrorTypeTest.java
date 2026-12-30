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

import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;

public class HecErrorTypeTest {
    @Test
    public void hecCodes() {
        for (int code : new int[]{5, 6, 12, 13, 15}) {
            Assert.assertEquals("code " + code, HecErrorType.BAD_RECORD, type(400, code));
        }
        for (int code : new int[]{1, 2, 3, 4, 7, 14, 16, 21, 22}) {
            Assert.assertEquals("code " + code, HecErrorType.CONFIGURATION, type(400, code));
        }
        for (int code : new int[]{8, 9, 10, 11, 18, 19, 20, 23, 26, 27}) {
            Assert.assertEquals("code " + code, HecErrorType.TEMPORARY, type(400, code));
        }
    }

    @Test
    public void httpStatusIsUsedWithoutKnownCode() {
        Assert.assertEquals(HecErrorType.CONFIGURATION, type(401, -1));
        Assert.assertEquals(HecErrorType.CONFIGURATION, type(403, 999));
        Assert.assertEquals(HecErrorType.CONFIGURATION, type(404, -1));
        Assert.assertEquals(HecErrorType.TOO_LARGE, type(413, -1));
        for (int status : new int[]{400, 408, 429, 500, 502, 503, 504}) {
            Assert.assertEquals("status " + status, HecErrorType.TEMPORARY, type(status, -1));
        }
    }

    @Test
    public void hecCodeWinsOverHttpStatus() {
        Assert.assertEquals(HecErrorType.TEMPORARY, type(403, 9));
        Assert.assertEquals(HecErrorType.BAD_RECORD, type(503, 6));
    }

    @Test
    public void unknownErrorsAreTemporary() {
        Assert.assertEquals(HecErrorType.TEMPORARY, HecErrorType.of(null));
        Assert.assertEquals(HecErrorType.TEMPORARY, HecErrorType.of(new IOException("x")));
        Assert.assertEquals(HecErrorType.TEMPORARY, HecErrorType.of(new HecException("x")));
        Assert.assertEquals(HecErrorType.TEMPORARY, HecErrorType.of(new HecBackPressureException("x")));
    }

    private static HecErrorType type(int status, int code) {
        return HecErrorType.of(new HecException("x", status, code, -1));
    }
}
