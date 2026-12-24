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

import com.splunk.hecclient.HecConfig;
import com.splunk.hecclient.HecException;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.HttpHeaders;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.splunk.kafka.connect.SplunkSinkConnectorConfig.*;

public class SplunkSinkConnector extends SinkConnector {
    private static final Logger log = LoggerFactory.getLogger(SplunkSinkConnector.class);
    private Map<String, String> taskConfig;
    private AbstractClientWrapper abstractClientWrapper = new HecClientWrapper();
    final private String COLLECTOR_ENDPOINT = "/services/collector";
    final private String HEALTH_CHECK_ENDPOINT = COLLECTOR_ENDPOINT + "/health";

    public void setHecInstance(AbstractClientWrapper abstractClientWrapper) {
        this.abstractClientWrapper = abstractClientWrapper;
    }

    @Override
    public void start(Map<String, String> taskConfig) {
        this.taskConfig = taskConfig;
        log.info("kafka-connect-splunk starts");
    }

    @Override
    public void stop() {
        log.info("kafka-connect-splunk stops");
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<Map<String, String>> tasks = new ArrayList<>();
        for (int i = 0; i < maxTasks; i++) {
            tasks.add(taskConfig);
        }
        log.info("kafka-connect-splunk discovered {} tasks", tasks.size());
        return tasks;
    }

    @Override
    public Class<? extends Task> taskClass() {
        return SplunkSinkTask.class;
    }

    @Override
    public String version() {
        return VersionUtils.getVersion();
    }

    @Override
    public ConfigDef config() {
        return SplunkSinkConnectorConfig.conf();
    }

    /**
     * Validates the connector configuration.
     *
     * <p>Confluent: this keeps the 2.0.5.x validation flow (HEC health check, then an empty POST to
     * check the token) with short validation timeouts, and reports every problem as a field error.
     * Upstream's validateSplunkConfigurations() is not used, because it writes a real
     * "Splunk HEC Configuration Check" event into every configured index on each validate call, uses
     * the 60s runtime timeouts, and throws instead of reporting field errors.
     * Upstream's Kerberos pairing check and HTTPS-enforcement check are kept, as field errors.
     */
    @Override
    public Config validate(Map<String, String> connectorConfigs) {
        long validationStartTime = System.currentTimeMillis();
        log.info("Starting Splunk connector validation");

        Config config = super.validate(connectorConfigs);
        Map<String, ConfigValue> configValues =
            config.configValues()
                .stream()
                .collect(Collectors.toMap(
                    ConfigValue::name,
                    Function.identity()));

        validateKerberosConfigs(connectorConfigs, configValues);
        if (!validateHecUriTransport(connectorConfigs, configValues)) {
            return config;
        }

        if (Boolean.parseBoolean(connectorConfigs.getOrDefault(DISABLE_VALIDATION, "false"))) {
            log.info("Skipping Splunk HEC connectivity validation because {}=true", DISABLE_VALIDATION);
            return config;
        }

        SplunkSinkConnectorConfig connectorConfig;
        try {
            connectorConfig = new SplunkSinkConnectorConfig(connectorConfigs);
        } catch (Exception e) {
            log.warn("Validating configuration caught an exception", e);
            return config;
        }

        HecConfig hecConfig = connectorConfig.getHecConfigForValidate();
        try (CloseableHttpClient httpClient = createHttpClient(hecConfig)) {

            long collectorValidationStart = System.currentTimeMillis();
            if (!validateCollector(httpClient, hecConfig, configValues)) {
                long validationDuration = System.currentTimeMillis() - validationStartTime;
                log.info("Validation failed after {} ms", validationDuration);
                return config;
            }
            long collectorValidationDuration = System.currentTimeMillis() - collectorValidationStart;
            log.info("Collector validation completed in {} ms", collectorValidationDuration);

            long accessValidationStart = System.currentTimeMillis();
            validateAccess(httpClient, hecConfig, configValues);
            long accessValidationDuration = System.currentTimeMillis() - accessValidationStart;
            log.info("Access validation completed in {} ms", accessValidationDuration);

        } catch (HecException e) {
            log.error("Configuration validation error", e);
            recordErrors(
                    configValues,
                    "Configuration validation error: " + e.getMessage(),
                    SSL_TRUSTSTORE_PATH_CONF, SSL_TRUSTSTORE_PASSWORD_CONF
            );
        } catch (IOException e) {
            log.error("Configuration validation error", e);
            recordErrors(
                configValues,
                "Configuration validation error: " + e.getMessage(),
                TOKEN_CONF
            );
        }

        long totalValidationDuration = System.currentTimeMillis() - validationStartTime;
        log.info("Total validation completed in {} ms", totalValidationDuration);

        return config;
    }

    /**
     * Upstream (2.0.8+): Kerberos principal and keytab must be set together.
     */
    void validateKerberosConfigs(final Map<String, String> configs, Map<String, ConfigValue> configValues) {
        final String keytab = configs.getOrDefault(KERBEROS_KEYTAB_PATH_CONF, "");
        final String principal = configs.getOrDefault(KERBEROS_USER_PRINCIPAL_CONF, "");

        if (StringUtils.isNotEmpty(keytab) == StringUtils.isNotEmpty(principal)) {
            return;
        }

        String errorMessage = String.format(
                "Either both or neither '%s' and '%s' must be set for Kerberos authentication. ",
                KERBEROS_KEYTAB_PATH_CONF,
                KERBEROS_USER_PRINCIPAL_CONF
        );
        recordErrors(configValues, errorMessage, KERBEROS_KEYTAB_PATH_CONF, KERBEROS_USER_PRINCIPAL_CONF);
    }

    /**
     * Upstream (2.2.7+): when splunk.hec.ssl.enforced=true every HEC URI must use https://.
     * Upstream throws a ConfigException here; Confluent records it as a field error on splunk.hec.uri.
     * Scheme and hostname format are already checked by the splunk.hec.uri ConfigDef validator.
     *
     * @return false if a field error was recorded and the network checks should be skipped
     */
    boolean validateHecUriTransport(final Map<String, String> configs, Map<String, ConfigValue> configValues) {
        String uriConf = configs.get(URI_CONF);
        ConfigValue uriValue = configValues.get(URI_CONF);
        if (uriConf == null || (uriValue != null && !uriValue.errorMessages().isEmpty())) {
            // Missing or already invalid: the ConfigDef validator has reported it, and building
            // SplunkSinkConnectorConfig would fail anyway (same outcome as on 2.0.5.x).
            return false;
        }

        String sslEnforcedConfig = configs.get(SSL_ENFORCED_CONF);
        boolean sslEnforced = sslEnforcedConfig == null
                ? SSL_ENFORCED_DEFAULT
                : Boolean.parseBoolean(sslEnforcedConfig);

        for (String uri : uriConf.split(",")) {
            boolean usesHttp = "http".equalsIgnoreCase(getScheme(uri));
            if (sslEnforced && usesHttp) {
                recordErrors(configValues,
                        "Invalid HEC transport configuration: " + URI_CONF + " contains '" + uri.trim()
                                + "', but every HEC URI must use HTTPS when " + SSL_ENFORCED_CONF + "=true.",
                        URI_CONF);
                return false;
            }
            if (!sslEnforced && usesHttp) {
                log.warn("HEC URI '{}' uses HTTP because {}=false. "
                                + "Event data and the HEC token are not protected by TLS.",
                        uri.trim(), SSL_ENFORCED_CONF);
            }
        }
        return true;
    }

    private static String getScheme(String uri) {
        try {
            return new URI(uri.trim()).getScheme();
        } catch (URISyntaxException exception) {
            return null;
        }
    }

    /**
     * We validate the collector by querying the HEC collector health.
     *
     * For a valid collector endpoint, this returns a HTTP 200 OK with the payload:
     * {"text":"HEC is healthy","code":17}
     * For an invalid hostname and other errors, the Java UnknownHostException and other similar
     * Exceptions are thrown.
     *
     * @param httpClient HEC HTTP Client
     * @param hecConfig The HEC configuration
     * @param configValues The configuration ConfigValues
     * @return Whether the validation was successful
     */
    private boolean validateCollector(
        CloseableHttpClient httpClient,
        HecConfig hecConfig,
        Map<String, ConfigValue> configValues
    ) {
        List<String> uris = hecConfig.getUris();

        Map<String, String> connectionFailedCollectors = new LinkedHashMap<>();

        for (String uri : uris) {
            log.trace("Connecting to " + uri);
            HttpGet request = new HttpGet(uri + HEALTH_CHECK_ENDPOINT);

            int status = -1;
            try (CloseableHttpResponse response = httpClient.execute(request)) {
                status = response.getStatusLine().getStatusCode();
                if (status == 200) {
                    log.trace("Connection succeeded for collector {}", uri);
                } else {
                    log.trace("Connection failed for collector {}", uri);
                    connectionFailedCollectors.put(uri, response.getStatusLine().toString());
                }
            } catch (Exception e) {
                log.error("Caught exception while connecting", e);
                connectionFailedCollectors.put(uri, e.getMessage());
            }
        }

        if (!connectionFailedCollectors.isEmpty()) {
            log.trace("Connection failed: " + connectionFailedCollectors);
            recordErrors(
                configValues,
                "Connection Failed: " + connectionFailedCollectors,
                URI_CONF
            );
            return false;
        }

        return true;
    }

    /**
     * We validate access by posting an empty payload to the Splunk endpoint.
     *
     * For a valid endpoint and a valid token, this returns a HTTP 400 Bad Request with the
     * payload: {"text":"No data","code":5}
     * For a valid endpoint and an invalid token, this returns a HTTP 403 Forbidden with the
     * payload: {"text":"Invalid token","code":4}
     * For an invalid hostname and other errors, the Java UnknownHostException and other similar
     * Exceptions are thrown.
     *
     * @param httpClient HEC HTTP Client
     * @param hecConfig The HEC configuration
     * @param configValues The configuration ConfigValues
     */
    private void validateAccess(
        CloseableHttpClient httpClient,
        HecConfig hecConfig,
        Map<String, ConfigValue> configValues
    ) throws UnsupportedEncodingException {
        List<String> uris = hecConfig.getUris();

        Map<String, String> accessFailedCollectors = new LinkedHashMap<>();

        for (String uri : uris) {
            log.trace("Validating " + uri);
            HttpPost request = new HttpPost(uri + COLLECTOR_ENDPOINT);
            request.setEntity(new StringEntity(""));

            request.addHeader(HttpHeaders.AUTHORIZATION, String.format("Splunk %s", hecConfig.getToken()));

            int status = -1;
            try (CloseableHttpResponse response = httpClient.execute(request)) {
                status = response.getStatusLine().getStatusCode();
                if (status == 400 || status == 200) {
                    log.trace("Validation succeeded for collector {}", uri);
                } else if (status == 403) {
                    log.trace("Invalid HEC token for collector {}", uri);
                    accessFailedCollectors.put(uri, response.getStatusLine().toString());
                } else {
                    log.trace("Validation failed for {}", uri);
                    accessFailedCollectors.put(uri, response.getStatusLine().toString());
                }
            } catch (Exception e) {
                log.error("Caught exception while validating", e);
                accessFailedCollectors.put(uri, e.getMessage());
            }
        }

        if (!accessFailedCollectors.isEmpty()) {
            log.trace("Validation failed: " + accessFailedCollectors);
            recordErrors(
                configValues,
                "Validation Failed: " + accessFailedCollectors,
                TOKEN_CONF
            );
        }
    }

    // Enables mocking during testing
    CloseableHttpClient createHttpClient(final HecConfig config) {
        return abstractClientWrapper.getClient(config);
    }

    void recordErrors(Map<String, ConfigValue> configValues, String message, String...keys) {
        for (String key : keys) {
            configValues.get(key).addErrorMessage(message);
        }
    }
}
