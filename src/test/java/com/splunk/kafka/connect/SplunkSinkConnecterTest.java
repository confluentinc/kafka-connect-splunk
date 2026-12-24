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

import com.splunk.hecclient.HecException;
import com.splunk.hecclient.HecConfig;
import org.apache.http.HttpStatus;
import org.apache.http.HttpVersion;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.message.BasicStatusLine;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;
import org.junit.Assert;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.Spy;


import java.io.IOException;
import java.net.UnknownHostException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.doAnswer;
import static com.splunk.kafka.connect.SplunkSinkConnectorConfig.KERBEROS_KEYTAB_PATH_CONF;
import static com.splunk.kafka.connect.SplunkSinkConnectorConfig.KERBEROS_USER_PRINCIPAL_CONF;
import static com.splunk.kafka.connect.SplunkSinkConnectorConfig.TOKEN_CONF;
import static com.splunk.kafka.connect.SplunkSinkConnectorConfig.URI_CONF;

class SplunkSinkConnecterTest {
    private static final String TEST_URI = "http://localhost:8000";
    private static final String TEST_TOKEN = "ab12351s";
    private static final String TEST_KERB_PRINCIPAL = "testuser";
    private static final String TEST_KERB_KEYTAB_PATH = "krb.keytab";

    final private String SPLUNK_URI_HOST1 = "https://www.host1.com:1111/";

    @Mock
    CloseableHttpResponse okHttpResponse;

    @Mock
    CloseableHttpResponse badRequestHttpResponse;

    @Mock
    CloseableHttpResponse forbiddenHttpResponse;

    @Mock
    CloseableHttpResponse notFoundHttpResponse;

    @Spy
    SplunkSinkConnector connector;

    @Spy
    CloseableHttpClient httpClient;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.initMocks(this);

        doReturn(httpClient)
            .when(connector)
            .createHttpClient(any());

        when(okHttpResponse.getStatusLine()).
            thenReturn(new BasicStatusLine(HttpVersion.HTTP_1_1, HttpStatus.SC_OK, "OK"));
        when(okHttpResponse.getEntity())
            .thenReturn(new StringEntity("{\"text\":\"HEC is healthy\",\"code\":17}", ContentType.APPLICATION_JSON));

        when(badRequestHttpResponse.getStatusLine()).
            thenReturn(new BasicStatusLine(HttpVersion.HTTP_1_1, HttpStatus.SC_BAD_REQUEST, "Bad Request"));
        when(badRequestHttpResponse.getEntity())
            .thenReturn(new StringEntity("{\"text\":\"No data\",\"code\":5}", ContentType.APPLICATION_JSON));

        when(forbiddenHttpResponse.getStatusLine())
            .thenReturn(new BasicStatusLine(HttpVersion.HTTP_1_1, HttpStatus.SC_FORBIDDEN, "Forbidden"));
        when(forbiddenHttpResponse.getEntity())
            .thenReturn(new StringEntity("{\"text\":\"Invalid token\",\"code\":4}", ContentType.APPLICATION_JSON));

        when(notFoundHttpResponse.getStatusLine()).
            thenReturn(new BasicStatusLine(HttpVersion.HTTP_1_1, HttpStatus.SC_NOT_FOUND, "Not Found"));
        when(notFoundHttpResponse.getEntity())
            .thenReturn(new StringEntity("<html>Not Found</html>", ContentType.APPLICATION_XHTML_XML));
    }

    @Test
    void startStop() {
        SinkConnector connector = new SplunkSinkConnector();
        Map<String, String> taskConfig = new HashMap<>();
        taskConfig.put("a", "b");

        connector.start(taskConfig);
        List<Map<String, String>> tasks = connector.taskConfigs(10);
        Assert.assertEquals(10, tasks.size());
        for (Map<String, String> task: tasks) {
            Assert.assertEquals(taskConfig, task);
        }

        connector.stop();
    }

    @Test
    public void taskClass() {
        SinkConnector connector = new SplunkSinkConnector();
        Class<? extends Task> taskClass = connector.taskClass();
        Assert.assertEquals(SplunkSinkTask.class, taskClass);
    }

    @Test
    public void config() {
        SinkConnector connector = new SplunkSinkConnector();
        ConfigDef config = connector.config();
        Assert.assertNotNull(config);
    }

    @Test
    public void testValidationEmptyConfig() {
        Config config = new SplunkSinkConnector().validate(new HashMap<>());

        Map<String, List<String>> errorMessages = config.configValues().stream()
            .collect(Collectors.toMap(ConfigValue::name, ConfigValue::errorMessages));

        assertFalse(errorMessages.get(SplunkSinkConnectorConfig.URI_CONF).isEmpty());
        assertFalse(errorMessages.get(SplunkSinkConnectorConfig.TOKEN_CONF).isEmpty());
    }

    @Test
    public void testValidationSuccess() throws IOException {
        Map<String, String> connectorConfig = getConnectorConfig();

        doReturn(okHttpResponse)
            .doReturn(badRequestHttpResponse)
            .when(httpClient)
            .execute(any());

        Config config = connector.validate(connectorConfig);
        for (ConfigValue value : config.configValues()) {
            assertTrue(value.errorMessages().isEmpty());
        }
    }

    @Test
    public void testValidationSuccessWithSuccessResponse() throws IOException {
        Map<String, String> connectorConfig = getConnectorConfig();

        doReturn(okHttpResponse)
                .doReturn(okHttpResponse)
                .when(httpClient)
                .execute(any());

        Config config = connector.validate(connectorConfig);
        for (ConfigValue value : config.configValues()) {
            assertTrue(value.errorMessages().isEmpty());
        }
    }

    @Test
    public void testConnectionFailure() throws IOException {
        Map<String, String> connectorConfig = getConnectorConfig();

        doThrow(new UnknownHostException("Host not found"))
            .when(httpClient)
            .execute(any());

        Config config = connector.validate(connectorConfig);

        Map<String, List<String>> errorMessages = config.configValues().stream()
            .collect(Collectors.toMap(ConfigValue::name, ConfigValue::errorMessages));

        assertFalse(errorMessages.get(SplunkSinkConnectorConfig.URI_CONF).isEmpty());
        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.TOKEN_CONF).isEmpty());

        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.URI_CONF).get(0).contains(SPLUNK_URI_HOST1));
    }

    @Test
    public void testAccessFailure() throws IOException {
        Map<String, String> connectorConfig = getConnectorConfig();

        doReturn(okHttpResponse)
            .doReturn(forbiddenHttpResponse)
            .when(httpClient)
            .execute(any());

        Config config = connector.validate(connectorConfig);

        Map<String, List<String>> errorMessages = config.configValues().stream()
            .collect(Collectors.toMap(ConfigValue::name, ConfigValue::errorMessages));

        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.URI_CONF).isEmpty());
        assertFalse(errorMessages.get(SplunkSinkConnectorConfig.TOKEN_CONF).isEmpty());

        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.TOKEN_CONF).get(0).contains(SPLUNK_URI_HOST1));
    }

    @Test
    public void testMultipleConnectionFailure() throws IOException {
        Map<String, String> connectorConfig = getConnectorConfig();
        String host2 = "https://www.host2.com:2222/";
        String host3 = "https://www.host3.com:3333/";
        connectorConfig.put(SplunkSinkConnectorConfig.URI_CONF,
            SPLUNK_URI_HOST1 + "," + host2 + "," + host3);

        doReturn(notFoundHttpResponse)
            .doThrow(new UnknownHostException("Host not found"))
            .doReturn(okHttpResponse)
            .when(httpClient)
            .execute(any());

        Config config = connector.validate(connectorConfig);

        Map<String, List<String>> errorMessages = config.configValues().stream()
            .collect(Collectors.toMap(ConfigValue::name, ConfigValue::errorMessages));


        assertFalse(errorMessages.get(SplunkSinkConnectorConfig.URI_CONF).isEmpty());
        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.TOKEN_CONF).isEmpty());

        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.URI_CONF).get(0).contains(SPLUNK_URI_HOST1));
        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.URI_CONF).get(0).contains(host2));
        assertFalse(errorMessages.get(SplunkSinkConnectorConfig.URI_CONF).get(0).contains(host3));
    }

    @Test
    public void testMultipleAccessFailure() throws IOException {
        Map<String, String> connectorConfig = getConnectorConfig();
        String host2 = "https://www.host2.com:2222/";
        String host3 = "https://www.host3.com:3333/";
        connectorConfig.put(SplunkSinkConnectorConfig.URI_CONF,
            SPLUNK_URI_HOST1 + "," + host2 + "," + host3);

        doReturn(okHttpResponse)
            .doReturn(okHttpResponse)
            .doReturn(okHttpResponse)
            .doReturn(badRequestHttpResponse)
            .doThrow(new UnknownHostException("Host not found"))
            .doReturn(notFoundHttpResponse)
            .when(httpClient)
            .execute(any());

        Config config = connector.validate(connectorConfig);

        Map<String, List<String>> errorMessages = config.configValues().stream()
            .collect(Collectors.toMap(ConfigValue::name, ConfigValue::errorMessages));


        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.URI_CONF).isEmpty());
        assertFalse(errorMessages.get(SplunkSinkConnectorConfig.TOKEN_CONF).isEmpty());

        assertFalse(errorMessages.get(SplunkSinkConnectorConfig.TOKEN_CONF).get(0).contains(SPLUNK_URI_HOST1));
        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.TOKEN_CONF).get(0).contains(host2));
        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.TOKEN_CONF).get(0).contains(host3));
    }


    @Test
    public void testHecException() throws IOException {
        Map<String, String> connectorConfig = getConnectorConfig();

        doThrow(new HecException("error loading trust store"))
                .when(connector)
                .createHttpClient(any());

        Config config = connector.validate(connectorConfig);

        Map<String, List<String>> errorMessages = config.configValues().stream()
                .collect(Collectors.toMap(ConfigValue::name, ConfigValue::errorMessages));

        assertFalse(errorMessages.get(SplunkSinkConnectorConfig.SSL_TRUSTSTORE_PATH_CONF).isEmpty());
        assertFalse(errorMessages.get(SplunkSinkConnectorConfig.SSL_TRUSTSTORE_PASSWORD_CONF).isEmpty());

        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.SSL_TRUSTSTORE_PATH_CONF).get(0).contains("Configuration validation error"));
        assertTrue(errorMessages.get(SplunkSinkConnectorConfig.SSL_TRUSTSTORE_PASSWORD_CONF).get(0).contains("Configuration validation error"));
    }

    @Test
    public void testValidationTimeoutConfiguration() {
        Map<String, String> connectorConfig = getConnectorConfig();

        SplunkSinkConnectorConfig config = new SplunkSinkConnectorConfig(connectorConfig);
        HecConfig hecConfigForValidate = config.getHecConfigForValidate();
        
        // Verify that validation uses hardcoded 10 second timeouts for all operations
        Assert.assertEquals("Socket timeout for validation should be 10 seconds", 10, hecConfigForValidate.getSocketTimeout());
        Assert.assertEquals("Connection timeout for validation should be 10 seconds", 10, hecConfigForValidate.getConnectionTimeout());
        Assert.assertEquals("Connection request timeout for validation should be 10 seconds", 10, hecConfigForValidate.getConnectionRequestTimeout());
        
        // Compare with regular HecConfig which should have 60 second (default) timeouts
        HecConfig regularHecConfig = config.getHecConfig();
        Assert.assertEquals("Regular socket timeout should be 60 seconds", 60, regularHecConfig.getSocketTimeout());
        Assert.assertEquals("Regular connection timeout should be 60 seconds", 60, regularHecConfig.getConnectionTimeout());
        Assert.assertEquals("Regular connection request timeout should be 60 seconds", 60, regularHecConfig.getConnectionRequestTimeout());
    }

    // ---- Ported from upstream 2.4.1, adapted to Confluent's field-error validation ----

    private static Map<String, List<String>> errors(Config config) {
        return config.configValues().stream()
            .collect(Collectors.toMap(ConfigValue::name, ConfigValue::errorMessages));
    }

    // Records each request and answers like a healthy HEC with a valid token.
    private List<HttpUriRequest> recordRequests() throws IOException {
        List<HttpUriRequest> requests = new java.util.ArrayList<>();
        doAnswer(invocation -> {
            HttpUriRequest request = invocation.getArgument(0);
            requests.add(request);
            return request instanceof HttpGet ? okHttpResponse : badRequestHttpResponse;
        }).when(httpClient).execute(any());
        return requests;
    }

    private void stubHealthyHec() throws IOException {
        doReturn(okHttpResponse)
            .doReturn(badRequestHttpResponse)
            .when(httpClient)
            .execute(any());
    }

    @Test
    public void testValidKerberosBothSet() throws IOException {
        stubHealthyHec();
        Map<String, String> configs = getConnectorConfig();
        configs.put(KERBEROS_USER_PRINCIPAL_CONF, "testuser");
        configs.put(KERBEROS_KEYTAB_PATH_CONF, "krb.keytab");
        Config result = connector.validate(configs);
        assertTrue(errors(result).get(KERBEROS_USER_PRINCIPAL_CONF).isEmpty());
        assertTrue(errors(result).get(KERBEROS_KEYTAB_PATH_CONF).isEmpty());
    }

    @Test
    public void testInvalidKerberosOnlyPrincipalSet() throws IOException {
        stubHealthyHec();
        Map<String, String> configs = getConnectorConfig();
        configs.put(KERBEROS_USER_PRINCIPAL_CONF, "testuser");
        Config result = connector.validate(configs);
        assertTrue(errors(result).get(KERBEROS_USER_PRINCIPAL_CONF).get(0).contains("must be set"));
        assertTrue(errors(result).get(KERBEROS_KEYTAB_PATH_CONF).get(0).contains("must be set"));
    }

    @Test
    public void testInvalidKerberosOnlyKeytabSet() throws IOException {
        stubHealthyHec();
        Map<String, String> configs = getConnectorConfig();
        configs.put(KERBEROS_KEYTAB_PATH_CONF, "krb.keytab");
        Config result = connector.validate(configs);
        assertTrue(errors(result).get(KERBEROS_USER_PRINCIPAL_CONF).get(0).contains("must be set"));
        assertTrue(errors(result).get(KERBEROS_KEYTAB_PATH_CONF).get(0).contains("must be set"));
    }

    @Test
    public void testAllowsHttpWhenSslEnforcementIsOmitted() throws IOException {
        // Backward compatibility: 2.0.5.x accepted http:// HEC URIs, so the Confluent default is false.
        stubHealthyHec();
        Map<String, String> configs = getConnectorConfig();
        configs.put(URI_CONF, "http://localhost:8000");
        Config result = connector.validate(configs);
        for (ConfigValue value : result.configValues()) {
            assertTrue(value.name() + " " + value.errorMessages(), value.errorMessages().isEmpty());
        }
    }

    @Test
    public void testRejectsHttpWhenSslEnforcementIsEnabled() throws IOException {
        List<HttpUriRequest> requests = recordRequests();
        Map<String, String> configs = getConnectorConfig();
        configs.put(URI_CONF, "https://hec1.example.com:8088,http://hec2.example.com:8088");
        configs.put(SplunkSinkConnectorConfig.SSL_ENFORCED_CONF, "true");
        Config result = connector.validate(configs);
        List<String> uriErrors = errors(result).get(URI_CONF);
        assertFalse(uriErrors.isEmpty());
        assertTrue(uriErrors.get(0).contains("http://hec2.example.com:8088"));
        // No network calls are made once the transport check has failed.
        Assert.assertTrue(requests.isEmpty());
    }

    @Test
    public void testAllowsHttpsWhenSslEnforcementIsEnabled() throws IOException {
        stubHealthyHec();
        Map<String, String> configs = getConnectorConfig();
        configs.put(SplunkSinkConnectorConfig.SSL_ENFORCED_CONF, "true");
        Config result = connector.validate(configs);
        assertTrue(errors(result).get(URI_CONF).isEmpty());
    }

    @Test
    public void testRejectsUnsupportedHecScheme() throws IOException {
        List<HttpUriRequest> requests = recordRequests();
        Map<String, String> configs = getConnectorConfig();
        configs.put(URI_CONF, "ftp://localhost:8000");
        Config result = connector.validate(configs);
        assertFalse(errors(result).get(URI_CONF).isEmpty());
        Assert.assertTrue(requests.isEmpty());
    }

    @Test
    public void testValidationDisabledSkipsNetworkChecks() throws IOException {
        List<HttpUriRequest> requests = recordRequests();
        Map<String, String> configs = getConnectorConfig();
        configs.put(SplunkSinkConnectorConfig.DISABLE_VALIDATION, "true");
        Config result = connector.validate(configs);
        assertTrue(errors(result).get(URI_CONF).isEmpty());
        assertTrue(errors(result).get(TOKEN_CONF).isEmpty());
        Assert.assertTrue(requests.isEmpty());
    }

    @Test
    public void testValidationDoesNotWriteEventsToSplunk() throws IOException {
        // Confluent keeps the empty-payload token check: validation must not index a test event.
        List<HttpUriRequest> requests = recordRequests();
        Map<String, String> configs = getConnectorConfig();
        configs.put(SinkConnector.TOPICS_CONFIG, "topic1,topic2");
        configs.put(SplunkSinkConnectorConfig.INDEX_CONF, "idx1,idx2");
        Config result = connector.validate(configs);
        assertTrue(errors(result).get(URI_CONF).toString(), errors(result).get(URI_CONF).isEmpty());
        assertTrue(errors(result).get(TOKEN_CONF).isEmpty());
        // One health check and one token check, no matter how many indexes are configured.
        Assert.assertEquals(2, requests.size());
        assertTrue(requests.get(0) instanceof HttpGet);
        assertTrue(requests.get(1) instanceof HttpPost);
        Assert.assertEquals(0, ((HttpPost) requests.get(1)).getEntity().getContentLength());
    }

    private Map<String, String> getConnectorConfig() {
        Map<String, String> connectorConfig = new HashMap<>();

        connectorConfig.put(SinkConnector.TOPICS_CONFIG, "topic1");
        connectorConfig.put(SplunkSinkConnectorConfig.URI_CONF, SPLUNK_URI_HOST1);
        connectorConfig.put(SplunkSinkConnectorConfig.TOKEN_CONF, "token1");
        connectorConfig.put(SplunkSinkConnectorConfig.SSL_VALIDATE_CERTIFICATES_CONF, "false");

        return connectorConfig;
    }

}
