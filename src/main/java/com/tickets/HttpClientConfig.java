package com.tickets;

import java.time.Duration;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.pool.PoolConcurrencyPolicy;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.client.RestClientCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.HttpComponentsClientHttpRequestFactory;

/**
 * Configures a bounded, keep-alive Apache HttpClient 5 pool for downstream calls.
 * Prevents unbounded socket / ephemeral port exhaustion under virtual-thread bursts while
 * using LAX pool concurrency to avoid single-lock contention across thousands of threads.
 */
@Configuration(proxyBeanMethods = false)
class HttpClientConfig {

    @Bean(destroyMethod = "close")
    CloseableHttpClient downstreamHttpClient(
            @Value("${spring.http.client.connect-timeout:500ms}") Duration connectTimeout,
            @Value("${spring.http.client.read-timeout:1s}") Duration readTimeout,
            @Value("${clients.http.connection-request-timeout:500ms}") Duration connectionRequestTimeout,
            @Value("${clients.http.max-conn-total:1000}") int maxConnTotal,
            @Value("${clients.http.max-conn-per-route:500}") int maxConnPerRoute,
            @Value("${clients.http.idle-evict:30s}") Duration idleEvict) {
        var connectionConfig = ConnectionConfig.custom()
                .setConnectTimeout(Timeout.of(connectTimeout))
                .setSocketTimeout(Timeout.of(readTimeout))
                .build();

        var connectionManager = PoolingHttpClientConnectionManagerBuilder.create()
                .setDefaultConnectionConfig(connectionConfig)
                .setPoolConcurrencyPolicy(PoolConcurrencyPolicy.LAX)
                .setMaxConnTotal(maxConnTotal)
                .setMaxConnPerRoute(maxConnPerRoute)
                .build();

        var requestConfig = RequestConfig.custom()
                .setConnectionRequestTimeout(Timeout.of(connectionRequestTimeout))
                .setResponseTimeout(Timeout.of(readTimeout))
                .build();

        return HttpClients.custom()
                .setConnectionManager(connectionManager)
                .setDefaultRequestConfig(requestConfig)
                // Resilience4j owns retries so we never double-retry non-idempotent/timed-out calls.
                .disableAutomaticRetries()
                .evictExpiredConnections()
                .evictIdleConnections(TimeValue.of(idleEvict))
                .build();
    }

    @Bean
    RestClientCustomizer pooledRestClientCustomizer(CloseableHttpClient downstreamHttpClient) {
        var factory = new HttpComponentsClientHttpRequestFactory(downstreamHttpClient);
        return builder -> builder.requestFactory(factory);
    }
}
