package com.distributed_task_framework.service.impl;


import com.distributed_task_framework.BaseSpringIntegrationTest;
import com.distributed_task_framework.TaskPopulateAndVerify;
import com.distributed_task_framework.TransactionLocker;
import com.distributed_task_framework.model.Capabilities;
import com.distributed_task_framework.persistence.entity.TaskEntity;
import com.distributed_task_framework.persistence.entity.VirtualQueue;
import com.distributed_task_framework.persistence.repository.TaskExtendedRepository;
import com.distributed_task_framework.service.internal.DistributedTaskMetricHelper;
import com.distributed_task_framework.service.internal.PlannerStateRegistry;
import com.distributed_task_framework.service.internal.WorkerManager;
import com.distributed_task_framework.settings.CommonSettings;
import com.distributed_task_framework.utils.ExecutorUtils;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Range;
import lombok.AccessLevel;
import lombok.SneakyThrows;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.PlatformTransactionManager;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;

@Slf4j
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
@FieldDefaults(level = AccessLevel.PRIVATE)
class VirtualQueueManagerPlannerImplTest extends BaseSpringIntegrationTest {
    //turn off workers
    @MockBean
    WorkerManager workerManager;
    @Autowired
    @Qualifier("taskExtendedRepositoryImpl")
    TaskExtendedRepository taskExtendedRepository;
    @Autowired
    PlatformTransactionManager transactionManager;
    @MockBean
    VirtualQueueStatService virtualQueueStatService;
    @Autowired
    DistributedTaskMetricHelper distributedTaskMetricHelper;
    @Autowired
    TaskPopulateAndVerify taskPopulateAndVerify;
    @Autowired
    PlannerStateRegistry plannerStateRegistry;
    VirtualQueueManagerPlannerImpl plannerService;
    ExecutorService executorService;
    TransactionLocker transactionLocker;

    @BeforeEach
    public void init() {
        super.init();
        executorService = Executors.newSingleThreadExecutor();
        plannerService = createPlanner(commonSettings);
    }

    private VirtualQueueManagerPlannerImpl createPlanner(CommonSettings commonSettings) {
        return Mockito.spy(new VirtualQueueManagerPlannerImpl(
            commonSettings,
            plannerRepository,
            transactionManager,
            clusterProvider,
            taskRepository,
            partitionTracker,
            taskMapper,
            idVersionMapper,
            virtualQueueStatService,
            plannerStateRegistry,
            distributedTaskMetricHelper
        ));
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    @SneakyThrows
    @AfterEach
    void destroy() {
        if (transactionLocker != null) {
            transactionLocker.unlock();
            transactionLocker = null;
        }
        plannerService.stop();
        plannerService.cleanup();
        executorService.shutdownNow();
        executorService.awaitTermination(1, TimeUnit.MINUTES);
    }

    @Test
    void shouldBeInactiveWhenNotAllNodesSupport() {
        //when
        doReturn(false).when(clusterProvider).doAllNodesSupport(eq(Capabilities.VIRTUAL_QUEUE_MANAGER_PLANNER_V1));

        //do & verify
        assertThat(plannerService.hasToBeActive()).isFalse();
    }

    @Test
    void shouldBeActiveWhenAllNodesSupport() {
        //when
        doReturn(true)
            .when(clusterProvider)
            .doAllNodesSupport(eq(Capabilities.VIRTUAL_QUEUE_MANAGER_PLANNER_V1));
        doReturn(true).when(clusterProvider).isNodeRegistered();

        //do & verify
        assertThat(plannerService.hasToBeActive()).isTrue();
    }

    @Test
    void shouldMoveTasks() {
        //when
        setFixedTime();
        List<TaskPopulateAndVerify.PopulationSpec> readyPopulationSpecs = taskPopulateAndVerify.makePopulationSpec(ImmutableMap.of(
            Range.closedOpen(0, 10), TaskPopulateAndVerify.GenerationSpec.one())
        );
        var alreadyInReady = taskPopulateAndVerify.populate(0, 5, VirtualQueue.READY, readyPopulationSpecs);
        setFixedTime(1_000); //>taskPopulate.populate(5

        //100/10 = 10 tasks for each group are parked
        var parkedTaskEntities = taskPopulateAndVerify.populate(0, 100, VirtualQueue.PARKED, readyPopulationSpecs);
        setFixedTime(2_000); //>taskPopulate.populate(100

        var newTaskEntities = taskPopulateAndVerify.populate(0, 100, VirtualQueue.NEW, readyPopulationSpecs);

        setFixedTime(3_000); //>taskPopulate.populate(100
        taskPopulateAndVerify.populate(0, 100, VirtualQueue.DELETED, readyPopulationSpecs);

        setFixedTime(4_000); //>taskPopulate.populate(100 + 100 + 100 = 300

        //do
        executorService.submit(ExecutorUtils.wrapRunnable(plannerService::planningLoop));

        //verify
        waitForNewVirtualQueueIsEmpty();
        waitForDeletedQueueIsEmpty();

        var newToParkedVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 10))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 10),
                TaskPopulateAndVerify.ExpectedVirtualQueue.in(VirtualQueue.PARKED)
            ))
            .populationSpecs(readyPopulationSpecs)
            .affectedTaskEntities(newTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(newToParkedVerifyCtx);

        var parkedToParkedVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 5))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 10),
                TaskPopulateAndVerify.ExpectedVirtualQueue.in(VirtualQueue.PARKED)
            ))
            .populationSpecs(readyPopulationSpecs)
            .affectedTaskEntities(parkedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(parkedToParkedVerifyCtx);

        var parkedToReadyAndParkedVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(5, 10))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 1),
                TaskPopulateAndVerify.ExpectedVirtualQueue.in(VirtualQueue.READY),

                Range.closedOpen(1, 10),
                TaskPopulateAndVerify.ExpectedVirtualQueue.in(VirtualQueue.PARKED)
            ))
            .populationSpecs(readyPopulationSpecs)
            .affectedTaskEntities(parkedTaskEntities)
            .build();
        var groupedTasks = taskPopulateAndVerify.verifyVirtualQueue(parkedToReadyAndParkedVerifyCtx);

        var inReadyTasks = ImmutableList.<TaskEntity>builder()
            .addAll(alreadyInReady)
            .addAll(groupedTasks.get(VirtualQueue.READY))
            .build();
        this.verifyRegisteredPartitionFromTask(inReadyTasks);
    }

    @SneakyThrows
    @Test
    void shouldNotBlockAndShouldNotTouchNewTasksWhenInMoveTaskAndTheyBlockedByUserSession() {
        //when
        var populationSpecs = taskPopulateAndVerify.makePopulationSpec(ImmutableMap.of(
                Range.closedOpen(0, 10), TaskPopulateAndVerify.GenerationSpec.withFixedWorkflow(2, LocalDateTime.now(clock))
            )
        );
        taskPopulateAndVerify.populate(0, 5, VirtualQueue.READY, populationSpecs);
        var newTaskEntities = taskPopulateAndVerify.populate(0, 20, VirtualQueue.NEW, populationSpecs);

        var taskEntityToParkedToLock = newTaskEntities.stream().limit(1).findFirst().orElseThrow();

        var taskEntityToReadyToLock = newTaskEntities.stream().skip(5).limit(1).findFirst().orElseThrow();
        var taskEntityToReadyToAffected = newTaskEntities.stream().skip(10 + 5).limit(1).findFirst().orElseThrow();
        var affectedTaskEntitiesToReady = Set.of(taskEntityToReadyToLock, taskEntityToReadyToAffected);

        transactionLocker = new TransactionLocker(
            transactionManager,
            () -> {
                taskRepository.cancel(taskEntityToParkedToLock.getId());
                taskRepository.cancel(taskEntityToReadyToLock.getId());
            }
        );

        transactionLocker.runAndLock();

        //do
        plannerService.processInLoop();

        //verify
        var stillInNewVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 1))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 2),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.NEW)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(newTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInNewVerifyCtx);

        var newToParkedVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(1, 5))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 2),
                TaskPopulateAndVerify.ExpectedVirtualQueue.in(VirtualQueue.PARKED)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(newTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(newToParkedVerifyCtx);

        stillInNewVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(5, 6))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 2),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.NEW)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(newTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInNewVerifyCtx);

        var newToReadyVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(6, 10))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 2),
                TaskPopulateAndVerify.ExpectedVirtualQueue.in(VirtualQueue.READY)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(newTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(newToReadyVerifyCtx);

        verifyNotExistsPartitionByTask(affectedTaskEntitiesToReady);
    }

    @SneakyThrows
    @Test
    void shouldNotBlockAndShouldNotTouchParkedTasksWhenInMoveTaskAndTheyBlockedByUserSession() {
        //when
        var populationSpecs = taskPopulateAndVerify.makePopulationSpec(ImmutableMap.of(
                Range.closedOpen(0, 10), TaskPopulateAndVerify.GenerationSpec.withFixedWorkflow(2, LocalDateTime.now(clock))
            )
        );
        var deletedTaskEntities = taskPopulateAndVerify.populate(0, 5, VirtualQueue.DELETED, populationSpecs);
        var parkedTaskEntities = taskPopulateAndVerify.populate(0, 20, VirtualQueue.PARKED, populationSpecs);

        var taskEntityToLock = parkedTaskEntities.stream().limit(1).findFirst().orElseThrow();
        var taskEntityToAffected = parkedTaskEntities.stream().skip(10).limit(1).findFirst().orElseThrow();
        var affectedTaskEntities = Set.of(taskEntityToLock, taskEntityToAffected);

        var taskEntitiesToHardRemoved = deletedTaskEntities.stream().skip(1).toList();

        transactionLocker = new TransactionLocker(
            transactionManager,
            () -> taskRepository.cancel(taskEntityToLock.getId())
        );

        transactionLocker.runAndLock();

        //do
        plannerService.processInLoop();

        //verify
        var stillInParkedByLockVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 1))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 2),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.PARKED)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(parkedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInParkedByLockVerifyCtx);

        var parkedToReadyVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(1, 5))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 2),
                TaskPopulateAndVerify.ExpectedVirtualQueue.in(VirtualQueue.READY)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(parkedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(parkedToReadyVerifyCtx);

        var stillInParkedVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(5, 10))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 2),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.PARKED)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(parkedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInParkedVerifyCtx);

        var stillInDeletedByLockVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 1))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 1),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.DELETED)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(deletedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInDeletedByLockVerifyCtx);

        verifyNotExistsPartitionByTask(affectedTaskEntities);
        verifyTasksAreHardDeleted(taskEntitiesToHardRemoved);
    }


    @SneakyThrows
    @Test
    void shouldNotGotStackWithLockedTaskInParkedWhenProcessDeletedQueue() {
        //when
        var populationSpecs = taskPopulateAndVerify.makePopulationSpec(ImmutableMap.of(
                Range.closedOpen(0, 2), TaskPopulateAndVerify.GenerationSpec.withFixedWorkflow(2, LocalDateTime.now(clock))
            )
        );
        var parkedTaskEntities = taskPopulateAndVerify.populate(0, 2, VirtualQueue.PARKED, populationSpecs);
        var deletedTaskEntities = taskPopulateAndVerify.populate(0, 2, VirtualQueue.DELETED, populationSpecs);

        var taskEntityToLock = parkedTaskEntities.stream().limit(1).findFirst().orElseThrow();
        var taskEntitiesToHardRemoved = deletedTaskEntities.stream().skip(1).toList();

        plannerService = createPlanner(commonSettings.toBuilder()
            .plannerSettings(commonSettings.getPlannerSettings().toBuilder()
                .deletedBatchSize(1)
                .cyclesToSkipForConflictedTasks(1)
                .build()
            )
            .build()
        );

        transactionLocker = new TransactionLocker(
            transactionManager,
            () -> taskRepository.cancel(taskEntityToLock.getId())
        );

        transactionLocker.runAndLock();

        //do
        plannerService.processInLoop();

        //versify
        var stillInParkedVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 2))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 1),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.PARKED)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(parkedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInParkedVerifyCtx);

        var stillInDeletedVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 2))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 1),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.DELETED)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(deletedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInDeletedVerifyCtx);

        //do
        plannerService.processInLoop();

        //versify
        stillInParkedVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 1))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 1),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.PARKED)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(parkedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInParkedVerifyCtx);

        var parkedToReadyVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(1, 2))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 1),
                TaskPopulateAndVerify.ExpectedVirtualQueue.in(VirtualQueue.READY)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(parkedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(parkedToReadyVerifyCtx);

        var stillInDeletedByLockVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 1))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 1),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.DELETED)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(deletedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInDeletedByLockVerifyCtx);

        verifyNotExistsPartitionByTask(List.of(taskEntityToLock));
        verifyTasksAreHardDeleted(taskEntitiesToHardRemoved);
    }

    @SneakyThrows
    @Test
    void shouldNotBlockWhenDeletingTaskIsParallelDeletingInLongHangDbQuery() {
        //when
        var populationSpecs = taskPopulateAndVerify.makePopulationSpec(ImmutableMap.of(
                Range.closedOpen(0, 10), TaskPopulateAndVerify.GenerationSpec.withFixedWorkflow(2, LocalDateTime.now(clock))
            )
        );
        var deletedTaskEntities = taskPopulateAndVerify.populate(0, 5, VirtualQueue.DELETED, populationSpecs);
        var parkedTaskEntities = taskPopulateAndVerify.populate(0, 20, VirtualQueue.PARKED, populationSpecs);

        var taskEntityToParallelDeleting = deletedTaskEntities.stream().limit(1).findFirst().orElseThrow();
        var taskEntitiesToHardRemoved = deletedTaskEntities.stream().skip(1).toList();

        transactionLocker = new TransactionLocker(
            transactionManager,
            () -> taskRepository.deleteById(taskEntityToParallelDeleting.getId())
        );

        transactionLocker.runAndLock();

        //do
        plannerService.processInLoop();

        //verify
        var parkedToReadyVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 5))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 2),
                TaskPopulateAndVerify.ExpectedVirtualQueue.in(VirtualQueue.READY)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(parkedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(parkedToReadyVerifyCtx);

        var stillInParkedVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(5, 10))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 2),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.PARKED)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(parkedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInParkedVerifyCtx);

        var stillInDeletedByLockVerifyCtx = TaskPopulateAndVerify.VerifyVirtualQueueContext.builder()
            .populationSpecRange(Range.closedOpen(0, 1))
            .expectedVirtualQueueByRange(Map.of(
                Range.closedOpen(0, 1),
                TaskPopulateAndVerify.ExpectedVirtualQueue.untouched(VirtualQueue.DELETED)
            ))
            .populationSpecs(populationSpecs)
            .affectedTaskEntities(deletedTaskEntities)
            .build();
        taskPopulateAndVerify.verifyVirtualQueue(stillInDeletedByLockVerifyCtx);

        verifyTasksAreHardDeleted(taskEntitiesToHardRemoved);
        verifyTaskExists(List.of(taskEntityToParallelDeleting));
    }

    private void waitForDeletedQueueIsEmpty() {
        waitFor(() -> taskRepository.countOfTasksInVirtualQueue(VirtualQueue.DELETED) == 0);
    }

    private void waitForNewVirtualQueueIsEmpty() {
        waitFor(() -> taskRepository.countOfTasksInVirtualQueue(VirtualQueue.NEW) == 0);
    }
}