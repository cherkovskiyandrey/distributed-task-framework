package com.distributed_task_framework.perf_test.autoconfigure;

import com.distributed_task_framework.autoconfigure.DistributedTaskAutoConfiguration;
import com.distributed_task_framework.perf_test.persistence.repository.StressTestSummaryRepository;
import com.distributed_task_framework.service.DistributedTaskService;
import com.fasterxml.jackson.annotation.JsonInclude;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.data.jdbc.repository.config.EnableJdbcRepositories;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.cfg.EnumFeature;
import tools.jackson.databind.json.JsonMapper;

@AutoConfiguration
@ConditionalOnClass(DistributedTaskService.class)
@ConditionalOnProperty(name = "distributed-task.enabled", havingValue = "true")
@AutoConfigureAfter({
    DistributedTaskAutoConfiguration.class,
})
@EnableJdbcRepositories(
    basePackageClasses = StressTestSummaryRepository.class
)
public class DtfPerfTestAutoconfigure {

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
            .build();
    }
}
