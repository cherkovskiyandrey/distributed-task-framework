package com.distributed_task_framework.saga.test_service.config;

import com.distributed_task_framework.saga.test_service.persistence.repository.AuditRepository;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.OpenAPIDefinition;
import io.swagger.v3.oas.annotations.info.Info;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.jdbc.repository.config.EnableJdbcRepositories;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.cfg.EnumFeature;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.module.kotlin.KotlinModule;

@Configuration
@EnableJdbcRepositories(
    basePackageClasses = AuditRepository.class
)
@OpenAPIDefinition(info = @Info(title = "Test application API", version = "v1"))
public class CommonConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public JsonMapper jsonMapper() {
        return JsonMapper.builder()
            .changeDefaultPropertyInclusion(it -> it.withContentInclusion(JsonInclude.Include.NON_NULL))
            //in order to easily add new properties to the task message and be tolerant during rolling out
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
            .configure(EnumFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL, true)
            .configure(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS, false)
            .configure(SerializationFeature.FAIL_ON_SELF_REFERENCES, false)
            .configure(SerializationFeature.WRITE_SELF_REFERENCES_AS_NULL, true)
            .configure(DateTimeFeature.WRITE_DURATIONS_AS_TIMESTAMPS, false)
            .addModule(new KotlinModule.Builder().build())
            .build();
    }
}
