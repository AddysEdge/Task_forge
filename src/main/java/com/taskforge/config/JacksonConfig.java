package com.taskforge.config;

import org.springframework.boot.jackson.autoconfigure.JsonMapperBuilderCustomizer;
import tools.jackson.databind.DeserializationFeature;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class JacksonConfig {

    /**
     * Rejects unknown properties on request bodies so a typo in a field name is a 400 rather
     * than a silently ignored setting — a caller who writes {@code maxRetry} instead of
     * {@code maxRetries} should be told, not quietly given the default.
     *
     * <p>Wire formats that must tolerate version skew opt out individually; see
     * {@link com.taskforge.kafka.JobEvent}.
     */
    @Bean
    public JsonMapperBuilderCustomizer strictDeserialization() {
        return builder -> builder.enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }
}
