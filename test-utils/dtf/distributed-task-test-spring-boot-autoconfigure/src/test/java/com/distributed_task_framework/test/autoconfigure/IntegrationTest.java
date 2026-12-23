package com.distributed_task_framework.test.autoconfigure;

import com.distributed_task_framework.model.ExecutionContext;
import com.distributed_task_framework.persistence.repository.DltRepository;
import com.distributed_task_framework.persistence.repository.TaskRepository;
import com.distributed_task_framework.service.DistributedTaskService;
import com.distributed_task_framework.service.internal.ClusterProvider;
import com.distributed_task_framework.service.internal.WorkerManager;
import com.distributed_task_framework.test.autoconfigure.service.DistributedTaskTestUtil;
import com.distributed_task_framework.test.autoconfigure.tasks.CpuIntensiveExampleTask;
import com.distributed_task_framework.test.autoconfigure.tasks.DefaultTask;
import com.distributed_task_framework.test.autoconfigure.tasks.InfinitiveWorkflowGenerationExampleTask;
import com.distributed_task_framework.test.autoconfigure.tasks.InterruptableExampleTask;
import com.distributed_task_framework.test.autoconfigure.tasks.NotInterruptableTask;
import com.distributed_task_framework.test.autoconfigure.tasks.RetryExampleTask;
import com.distributed_task_framework.test.autoconfigure.tasks.SimpleCronCustomizedTask;
import com.distributed_task_framework.utils.Postgresql16Initializer;
import com.distributed_task_framework.utils.Signaller;
import lombok.AccessLevel;
import lombok.SneakyThrows;
import lombok.experimental.FieldDefaults;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.stream.IntStream;

import static com.distributed_task_framework.test.ClusterProviderTestImpl.TEST_NODE_ID;
import static com.distributed_task_framework.test.autoconfigure.tasks.DefaultTask.TASK_DEF;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;

@ActiveProfiles("test")
@SpringBootTest(
    properties = {
        "distributed-task.enabled=true",
        "distributed-task.common.app-name=test"
    }
)
@EnableAutoConfiguration
@ContextConfiguration(
    classes = {AdditionalTestConfiguration.class, TestDistributedTaskAutoconfiguration.class},
    initializers = Postgresql16Initializer.class
)
@ComponentScan(basePackageClasses = DefaultTask.class)
@FieldDefaults(level = AccessLevel.PRIVATE)
class IntegrationTest {
    @Autowired
    TaskRepository taskRepository;
    @Autowired
    DltRepository dltRepository;
    @Autowired
    WorkerManager workerManager;
    @Autowired
    ClusterProvider clusterProvider;
    @SpyBean
    DistributedTaskService distributedTaskService;
    @Autowired
    DistributedTaskTestUtil distributedTaskTestUtil;
    @Autowired
    PlatformTransactionManager transactionManager;
    @Autowired
    Signaller signaller;

    @Test
    void shouldLoadCustomClusterProvider() {
        assertThat(clusterProvider.nodeId()).isEqualTo(TEST_NODE_ID);
    }

    @Test
    void shouldLoadRealTaskRegistryService() {
        assertThat(distributedTaskService.isTaskRegistered(TASK_DEF)).isTrue();
    }

    @Test
    void shouldNotScheduleCronTask() {
        assertThat(distributedTaskService.getRegisteredTask(SimpleCronCustomizedTask.TASK_DEF))
            .isNotEmpty()
            .get()
            .matches(registeredTask -> !registeredTask.getTaskSettings().hasCron(), "cron");
    }

    @SneakyThrows
    @Test
    void shouldGoThrowQuickFlowWhenTasksAreEmptyWhenReinitAndWait() {
        //when
        assertThat(workerManager.getCurrentActiveTaskIds()).isEmpty();
        assertThat(taskRepository.findAll()).isEmpty();

        //do
        distributedTaskTestUtil.reinitAndWait(
            5,
            Duration.ofSeconds(10),
            List.of(NotInterruptableTask.TASK_DEF)
        );

        //verify
        Mockito.verify(distributedTaskService, Mockito.never()).cancelAllWorkflowsByTaskId(any());
        Mockito.verify(distributedTaskService, Mockito.never()).waitCompletionAllWorkflows(any(), any());
    }

    @SneakyThrows
    @Test
    void shouldCancelAllTasksCorrectly() {
        //when
        signaller.reinit(6);

        var notInterruptableTaskId = new TransactionTemplate(transactionManager).execute(ts -> {
            try {
                distributedTaskService.schedule(CpuIntensiveExampleTask.TASK_DEF, ExecutionContext.empty());
                distributedTaskService.schedule(
                    InfinitiveWorkflowGenerationExampleTask.TASK_DEF,
                    ExecutionContext.simple(1)
                );
                distributedTaskService.schedule(InterruptableExampleTask.TASK_DEF, ExecutionContext.empty());
                distributedTaskService.schedule(RetryExampleTask.TASK_DEF, ExecutionContext.empty());
                scheduleSimpleWorkflow();
                return distributedTaskService.schedule(NotInterruptableTask.TASK_DEF, ExecutionContext.empty());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        try {
            //do
            signaller.getCyclicBarrierRef().get().await();
            distributedTaskTestUtil.reinitAndWait(
                5,
                Duration.ofSeconds(10),
                List.of(NotInterruptableTask.TASK_DEF)
            );

            //verify
            assertThat(notInterruptableTaskId).isNotNull();
            assertThat(workerManager.getCurrentActiveTaskIds()).allMatch(taskId -> Objects.equals(
                    taskId.getTaskName(),
                    notInterruptableTaskId.getTaskName()
                )
            );
            assertThat(taskRepository.findAll())
                .singleElement()
                .matches(taskEntity -> Objects.equals(
                        taskEntity.getTaskName(),
                        notInterruptableTaskId.getTaskName()
                    )
                );
            assertThat(dltRepository.count()).isEqualTo(0L);
        } finally {
            distributedTaskService.cancelTaskExecution(notInterruptableTaskId);
        }
    }

    @SneakyThrows
    private void scheduleSimpleWorkflow() {
        //build workflow in advance
        var firstLevelTaskIds = IntStream.range(0, 100)
            .mapToObj(i -> {
                    try {
                        return distributedTaskService.schedule(
                            DefaultTask.TASK_DEF,
                            ExecutionContext.empty()
                        );
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            ).toList();

        var secondLevelTaskIds = IntStream.range(0, 10)
            .mapToObj(i -> {
                    try {
                        return distributedTaskService.scheduleJoin(
                            DefaultTask.TASK_DEF,
                            ExecutionContext.empty(),
                            firstLevelTaskIds
                        );
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            ).toList();

        distributedTaskService.scheduleJoin(
            DefaultTask.TASK_DEF,
            ExecutionContext.empty(),
            secondLevelTaskIds
        );
    }
}