package com.distributed_task_framework;

import com.distributed_task_framework.mapper.IdVersionMapper;
import com.distributed_task_framework.mapper.PartitionMapper;
import com.distributed_task_framework.mapper.TaskMapper;
import com.distributed_task_framework.model.NodeLoading;
import com.distributed_task_framework.model.Partition;
import com.distributed_task_framework.model.TaskDef;
import com.distributed_task_framework.model.TaskId;
import com.distributed_task_framework.persistence.entity.PartitionEntity;
import com.distributed_task_framework.persistence.entity.TaskEntity;
import com.distributed_task_framework.persistence.entity.TaskLinkEntity;
import com.distributed_task_framework.persistence.entity.TaskMessageEntity;
import com.distributed_task_framework.persistence.entity.VirtualQueue;
import com.distributed_task_framework.persistence.repository.CapabilityRepository;
import com.distributed_task_framework.persistence.repository.DlcRepository;
import com.distributed_task_framework.persistence.repository.DltRepository;
import com.distributed_task_framework.persistence.repository.NodeStateRepository;
import com.distributed_task_framework.persistence.repository.PartitionRepository;
import com.distributed_task_framework.persistence.repository.PlannerRepository;
import com.distributed_task_framework.persistence.repository.RegisteredTaskRepository;
import com.distributed_task_framework.persistence.repository.RemoteCommandRepository;
import com.distributed_task_framework.persistence.repository.RemoteTaskWorkerRepository;
import com.distributed_task_framework.persistence.repository.TaskLinkRepository;
import com.distributed_task_framework.persistence.repository.TaskMessageRepository;
import com.distributed_task_framework.persistence.repository.TaskRepository;
import com.distributed_task_framework.persistence.repository.TestBusinessObjectRepository;
import com.distributed_task_framework.service.TaskSerializer;
import com.distributed_task_framework.service.internal.ClusterProvider;
import com.distributed_task_framework.service.internal.InternalTaskCommandService;
import com.distributed_task_framework.service.internal.PartitionTracker;
import com.distributed_task_framework.service.internal.TaskRegistryService;
import com.distributed_task_framework.service.internal.WorkerContextManager;
import com.distributed_task_framework.settings.CommonSettings;
import com.distributed_task_framework.settings.TaskSettings;
import com.distributed_task_framework.task.ExtendedTaskGenerator;
import com.distributed_task_framework.task.Task;
import com.distributed_task_framework.utils.MetricTestHelper;
import com.distributed_task_framework.utils.TaskGenerator;
import com.distributed_task_framework.task.TestTaskModel;
import com.distributed_task_framework.task.TestTaskModelSpec;
import com.distributed_task_framework.utils.DistributedTaskCache;
import com.distributed_task_framework.utils.DistributedTaskCacheManager;
import com.distributed_task_framework.utils.Postgresql16Initializer;
import com.distributed_task_framework.utils.TestClock;
import com.google.common.collect.Lists;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.AccessLevel;
import lombok.SneakyThrows;
import lombok.experimental.FieldDefaults;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.util.Pair;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.ContextConfiguration;
import org.testcontainers.shaded.com.google.common.collect.ImmutableList;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Disabled
@ActiveProfiles("test")
@SpringBootTest
@ContextConfiguration(initializers = Postgresql16Initializer.class)
@Import(value = {
    BaseTestConfiguration.class,
    BaseSpringIntegrationTest.AdditionalTestConfiguration.class
})
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@FieldDefaults(level = AccessLevel.PROTECTED)
public abstract class BaseSpringIntegrationTest {

    @Autowired
    TestClock clock;
    @Autowired
    CommonSettings commonSettings;
    @Autowired
    NodeStateRepository nodeStateRepository;
    @SpyBean
    TaskRepository taskRepository;
    @Autowired
    RegisteredTaskRepository registeredTaskRepository;
    @Autowired
    PlannerRepository plannerRepository;
    @Autowired
    DltRepository dltRepository;
    @Autowired
    RemoteTaskWorkerRepository remoteTaskWorkerRepository;
    @Autowired
    RemoteCommandRepository remoteCommandRepository;
    @Autowired
    DlcRepository dlcRepository;
    @Autowired
    TaskSettings defaultTaskSettings;
    @SpyBean
    TaskRegistryService taskRegistryService;
    @SpyBean
    ClusterProvider clusterProvider;
    @Autowired
    TaskLinkRepository taskLinkRepository;
    @Autowired
    TaskMessageRepository taskMessageRepository;
    @Autowired
    PartitionRepository partitionRepository;
    @Autowired
    CapabilityRepository capabilityRepository;
    @Autowired
    TaskSerializer taskSerializer;
    @Autowired
    TaskMapper taskMapper;
    @Autowired
    IdVersionMapper idVersionMapper;
    @Autowired
    PartitionMapper partitionMapper;
    @Autowired
    PartitionTracker partitionTracker;
    @SpyBean
    WorkerContextManager workerContextManager;
    @Autowired
    DistributedTaskCacheManager distributedTaskCacheManager;
    @Autowired
    ExtendedTaskGenerator extendedTaskGenerator;
    @Autowired
    TestBusinessObjectRepository testBusinessObjectRepository;
    @SpyBean
    InternalTaskCommandService internalTaskCommandService;
    TransactionLocker transactionLocker;

    @BeforeEach
    public void init() {
        clock.setClock(Clock.systemUTC());
        nodeStateRepository.deleteAll();
        taskRepository.deleteAll();
        registeredTaskRepository.deleteAll();
        plannerRepository.deleteAll();
        dltRepository.deleteAll();
        remoteTaskWorkerRepository.deleteAll();
        remoteCommandRepository.deleteAll();
        dlcRepository.deleteAll();
        taskLinkRepository.deleteAll();
        taskMessageRepository.deleteAll();
        partitionRepository.deleteAll();
        capabilityRepository.deleteAll();
        testBusinessObjectRepository.deleteAll();
        distributedTaskCacheManager.getCacheNames().stream()
            .map(cacheName -> distributedTaskCacheManager.getCache(cacheName))
            .filter(Optional::isPresent)
            .map(Optional::get)
            .forEach(DistributedTaskCache::invalidate);
        ;
    }

    @SneakyThrows
    @AfterEach
    void destroy() {
        if (transactionLocker != null) {
            transactionLocker.unlock();
            transactionLocker = null;
        }
    }

    protected void setFixedTime() {
        clock.setClock(Clock.fixed(Instant.ofEpochSecond(0), ZoneId.of("UTC")));
    }

    protected void setFixedTime(long epochSecond) {
        clock.setClock(Clock.fixed(Instant.ofEpochSecond(epochSecond), ZoneId.of("UTC")));
    }

    protected void waitFor(Callable<Boolean> conditionEvaluator) {
        await().atMost(Duration.ofSeconds(60))
            .pollInterval(Duration.ofMillis(500))
            .until(conditionEvaluator);
    }

    protected static <T> T waitAndGet(final Callable<T> supplier, final Predicate<? super T> predicate) {
        return await().atMost(Duration.ofSeconds(60))
            .pollInterval(Duration.ofMillis(500))
            .until(
                supplier,
                predicate
            );
    }

    protected void waitForNodeIsRegistered(TaskDef<?>... taskDefs) {
        var arguments = Arrays.stream(taskDefs)
            .map(taskDef -> Pair.<TaskDef<?>, TaskSettings>of(taskDef, defaultTaskSettings))
            .collect(Collectors.toList());
        waitForNodeIsRegistered(arguments);
    }

    protected void waitForNodeIsRegistered(List<Pair<TaskDef<?>, TaskSettings>> tasksWithProperties) {
        await().atMost(Duration.ofSeconds(60))
            .pollInterval(Duration.ofMillis(500))
            .until(() -> nodeStateRepository.findById(clusterProvider.nodeId()).isPresent());
        for (Pair<TaskDef<?>, TaskSettings> taskWithProperties : tasksWithProperties) {
            Task<?> task = TaskGenerator.defineTask(taskWithProperties.getFirst(), m -> System.out.println("hello world!"));
            taskRegistryService.registerTask(task, taskWithProperties.getSecond());
            waitFor(() -> registeredTaskRepository.findByNodeStateId(clusterProvider.nodeId()).stream()
                .anyMatch(registeredTaskEntity -> registeredTaskEntity.getTaskName().equals(
                    taskWithProperties.getFirst().getTaskName())
                )
            );
        }
    }

    protected void waitForTasksUnregistered(TaskDef<?>... taskDefs) {
        for (TaskDef<?> taskDef : taskDefs) {
            taskRegistryService.unregisterLocalTask(taskDef.getTaskName());
            waitFor(() -> registeredTaskRepository.findByNodeStateId(clusterProvider.nodeId()).stream()
                .noneMatch(registeredTaskEntity -> registeredTaskEntity.getTaskName().equals(taskDef.getTaskName())));
        }
    }

    protected TaskLinkEntity toJoinTaskLink(TaskId joinTask, TaskId taskId) {
        return TaskLinkEntity.builder()
            .joinTaskName(joinTask.getTaskName())
            .joinTaskId(joinTask.getId())
            .taskToJoinId(taskId.getId())
            .build();
    }

    protected void mockNodeCpuLoading(double cpuLoading) {
        assertThat(cpuLoading).isGreaterThan(0.).isLessThan(1.);
        Mockito.doAnswer(invocation -> {
                List<NodeLoading> realResult = (List<NodeLoading>) invocation.callRealMethod();
                return realResult.stream()
                    .map(nodeLoading -> nodeLoading.toBuilder().medianCpuLoading(cpuLoading).build())
                    .toList();
            })
            .when(clusterProvider).currentNodeLoading();
    }

    protected TaskId createTaskId(String taskName) {
        return TaskId.builder()
            .appName("test-app")
            .id(UUID.randomUUID())
            .taskName(taskName)
            .build();
    }

    protected TaskId createAndRegisterJoinTask(String taskName) {
        TaskEntity taskEntity = TaskEntity.builder()
            .taskName(taskName)
            .workflowId(UUID.randomUUID())
            .virtualQueue(VirtualQueue.NEW)
            .workflowCreatedDateUtc(LocalDateTime.now(clock))
            .executionDateUtc(LocalDateTime.now(clock))
            .notToPlan(true)
            .build();
        taskEntity = taskRepository.saveOrUpdate(taskEntity);
        return taskMapper.map(taskEntity, "test-app");
    }

    protected void markAsReady(TaskId taskId) {
        taskLinkRepository.markLinksAsCompleted(taskId.getId());
    }

    @SneakyThrows
    protected TaskMessageEntity toMessage(TaskId from, TaskId to, String message) {
        return TaskMessageEntity.builder()
            .taskToJoinId(from.getId())
            .joinTaskId(to.getId())
            .message(taskSerializer.writeValue(message))
            .build();
    }

    protected TaskSettings newRecurrentTaskSettings() {
        return defaultTaskSettings.toBuilder()
            .cron("*/50 * * * * *")
            .build();
    }

    protected Collection<TaskEntity> filterAssigned(Collection<TaskEntity> shortTaskEntities) {
        return shortTaskEntities.stream()
            .filter(shortTaskEntity -> shortTaskEntity.getAssignedWorker() != null)
            .collect(Collectors.toList());
    }

    protected void verifyRegisteredPartitionFromTask(Collection<TaskEntity> taskEntities) {
        var expectedPartitions = taskEntities.stream()
            .map(taskMapper::mapToPartition)
            .toList();
        var actualPartitions = Lists.newArrayList(partitionRepository.findAll()).stream()
            .map(partitionMapper::fromEntity)
            .toList();
        assertThat(actualPartitions).containsExactlyInAnyOrderElementsOf(expectedPartitions);
    }

    protected void verifyRegisteredPartition(Collection<Partition> expectedPartitions) {
        var actualPartitions = Lists.newArrayList(partitionRepository.findAll()).stream()
            .map(partitionMapper::fromEntity)
            .collect(Collectors.toSet());
        assertThat(actualPartitions).containsExactlyInAnyOrderElementsOf(expectedPartitions);
    }

    protected PartitionEntity createPartition(String affinityGroup, String taskName, long timeBucket) {
        return PartitionEntity.builder()
            .affinityGroup(affinityGroup)
            .taskName(taskName)
            .timeBucket(timeBucket)
            .build();
    }

    protected TaskId toTaskId(TaskEntity taskEntity) {
        return taskMapper.map(taskEntity, commonSettings.getAppName());
    }

    protected Collection<UUID> toIds(Collection<TaskEntity> tasks) {
        return tasks.stream().map(TaskEntity::getId).toList();
    }

    protected List<TestTaskModel<String>> generateIndependentTasksInTheSameTaskDef(int number) {
        var firstTaskModel = extendedTaskGenerator.generateDefaultAndSave(String.class);
        if (number == 1) {
            return List.of(firstTaskModel);
        }
        var others = IntStream.range(0, number - 1)
            .mapToObj(i -> extendedTaskGenerator.generate(TestTaskModelSpec.builder(firstTaskModel.getTaskDef())
                .withSaveInstance()
                .build()
            ))
            .toList();

        return ImmutableList.<TestTaskModel<String>>builder()
            .add(firstTaskModel)
            .addAll(others)
            .build();
    }

    protected List<TestTaskModel<String>> generateIndependentTasksInTheSameWorkflow(int number) {
        var firstTaskModel = extendedTaskGenerator.generateDefaultAndSave(String.class);
        if (number == 1) {
            return List.of(firstTaskModel);
        }
        var others = IntStream.range(0, number - 1)
            .mapToObj(i -> extendedTaskGenerator.generate(TestTaskModelSpec.builder(String.class)
                .withSaveInstance()
                .withSameWorkflowAs(firstTaskModel.getTaskId())
                .build()
            ))
            .toList();

        return ImmutableList.<TestTaskModel<String>>builder()
            .add(firstTaskModel)
            .addAll(others)
            .build();
    }

    protected void verifyLocalTaskIsFinished(TaskEntity taskEntity) {
        TaskId taskId = taskMapper.map(taskEntity, commonSettings.getAppName());
        verifyTaskIsFinished(taskId);
    }

    protected void verifyTaskIsFinished(TaskId taskId) {
        Optional<TaskEntity> taskEntityOpt = taskRepository.find(taskId.getId());
        taskEntityOpt.ifPresent(entity -> assertThat(entity)
            .matches(
                taskEntity -> VirtualQueue.DELETED.equals(taskEntity.getVirtualQueue()),
                "has to be deleted"
            )
        );
    }

    protected void verifyNotExistsPartitionByTask(Collection<TaskEntity> taskEntities) {
        var partitionFromTasks = taskEntities.stream()
            .map(taskMapper::mapToPartition)
            .collect(Collectors.toSet());

        assertThat(
            partitionTracker.getAll().stream()
                .noneMatch(partitionFromTasks::contains)
        ).isTrue();
    }

    protected void verifyTasksAreHardDeleted(Collection<TaskEntity> taskEntities) {
        assertThat(
            taskEntities.stream()
                .noneMatch(taskEntity -> taskRepository.findById(taskEntity.getId()).isPresent())
        ).isTrue();
    }

    protected void verifyTaskExists(Collection<TaskEntity> taskEntities) {
        assertThat(
            taskEntities.stream()
                .allMatch(taskEntity -> taskRepository.findById(taskEntity.getId()).isPresent())
        ).isTrue();
    }

    protected void waitAndVerifyEmptyTasks(Set<UUID> excludeList) {
        waitFor(() ->
            taskRepository.findAllNotDeletedAndNotCanceled(Set.of()).stream()
                .allMatch(taskEntity -> excludeList.contains(taskEntity.getId()))
        );
    }

    @TestConfiguration
    public static class AdditionalTestConfiguration {

        @Bean
        public TaskPopulateAndVerify taskPopulate() {
            return new TaskPopulateAndVerify();
        }

        @Bean
        public ExtendedTaskGenerator extendedTaskGenerator(TaskRegistryService taskRegistryService) {
            return new ExtendedTaskGenerator(taskRegistryService);
        }

        @Bean
        public MetricTestHelper metricTestHelper(MeterRegistry meterRegistry) {
            return new MetricTestHelper(meterRegistry);
        }
    }
}
