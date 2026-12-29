package com.distributed_task_framework.autoconfigure;

import com.distributed_task_framework.service.TaskSerializer;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.JdbcTemplateAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.util.ReflectionTestUtils;
import tools.jackson.databind.JacksonModule;
import tools.jackson.databind.json.JsonMapper;

@ActiveProfiles("test")
@SpringBootTest(
    properties = {
        "distributed-task.enabled=true",
        "distributed-task.common.app-name=test"
    })
@ContextConfiguration(classes = {
    TaskSerializerConfiguration.class,
    DataSourceAutoConfiguration.class,
    JdbcTemplateAutoConfiguration.class,
    DistributedTaskAutoConfiguration.class
})
@EnableAutoConfiguration
public class TaskSerializerTest {
    @Autowired
    TaskSerializer taskSerializer;

    @Test
    void shouldHaveKotlinModule() {
        JsonMapper jsonMapper = (JsonMapper) ReflectionTestUtils.getField(taskSerializer, "jsonMapper");
        Assertions.assertThat(jsonMapper.registeredModules()).extracting(JacksonModule::getModuleName)
            .contains("tools.jackson.module.kotlin.KotlinModule");
    }
}
