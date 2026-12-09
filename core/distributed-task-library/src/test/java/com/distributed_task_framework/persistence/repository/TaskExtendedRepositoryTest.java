package com.distributed_task_framework.persistence.repository;

import com.distributed_task_framework.comparator.TaskRecursiveComparatorFactory;
import com.distributed_task_framework.model.TaskId;
import com.distributed_task_framework.persistence.entity.TaskEntity;
import com.distributed_task_framework.task.TestTaskModel;
import com.distributed_task_framework.task.TestTaskModelCustomizerUtils;
import com.distributed_task_framework.task.TestTaskModelSpec;
import lombok.AccessLevel;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.testcontainers.shaded.com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Slf4j
@FieldDefaults(level = AccessLevel.PRIVATE)
class TaskExtendedRepositoryTest extends BaseRepositoryTest {

    @Test
    void shouldSaveOrUpdate() {
        //when
        var taskEntity = createTaskEntity();

        //do
        var returnedTaskEntity = taskExtendedRepository.saveOrUpdate(taskEntity);

        //verify
        Assertions.assertThat(returnedTaskEntity)
            .usingRecursiveComparison(TaskRecursiveComparatorFactory.ignoreIdVerAndDateToSeconds())
            .isEqualTo(taskEntity);

        var savedTaskEntity = taskExtendedRepository.find(returnedTaskEntity.getId());
        assertThat(savedTaskEntity)
            .isPresent()
            .get()
            .usingRecursiveComparison(TaskRecursiveComparatorFactory.ignoreIdVerAndDateToSeconds())
            .isEqualTo(taskEntity);
    }

    @Test
    void shouldFindAllByWorkflowIds() {
        //when
        var testTaskModelOne = generateIndependentTasksInTheSameWorkflow(10);
        var testTaskModelTwo = generateIndependentTasksInTheSameWorkflow(10);
        generateIndependentTasksInTheSameWorkflow(10);
        extendedTaskGenerator.generate(TestTaskModelSpec.builder(String.class)
            .withSaveInstance()
            .withSameWorkflowAs(testTaskModelOne.get(0).getTaskId())
            .taskEntityCustomizer(TestTaskModelCustomizerUtils.removed())
            .build()
        );

        //do
        @SuppressWarnings("DataFlowIssue")
        var taskEntities = taskExtendedRepository.findAllByWorkflowIds(List.of(
                testTaskModelOne.get(0).getTaskId().getWorkflowId(),
                testTaskModelTwo.get(0).getTaskId().getWorkflowId()
            )
        );

        //verify
        @SuppressWarnings("DataFlowIssue")
        var expectedTaskIds = ImmutableList.<UUID>builder()
            .addAll(testTaskModelOne.stream().map(TestTaskModel::getTaskId).map(TaskId::getId).toList())
            .addAll(testTaskModelTwo.stream().map(TestTaskModel::getTaskId).map(TaskId::getId).toList())
            .build();
        assertThat(taskEntities)
            .map(TaskEntity::getId)
            .containsExactlyInAnyOrderElementsOf(expectedTaskIds);
    }

    @Test
    void shouldFilterExistedWorkflowIds() {
        //when
        var testTaskModelOne = extendedTaskGenerator.generateDefaultAndSave(String.class);
        var testTaskModelTwo = extendedTaskGenerator.generateDefaultAndSave(String.class);
        extendedTaskGenerator.generateDefaultAndSave(String.class);
        var removedTaskModel = extendedTaskGenerator.generate(TestTaskModelSpec.builder(String.class)
            .withSaveInstance()
            .taskEntityCustomizer(TestTaskModelCustomizerUtils.removed())
            .build()
        );

        //do
        @SuppressWarnings("DataFlowIssue")
        var taskWorkflowIds = taskExtendedRepository.filterExistedWorkflowIds(Set.of(
                testTaskModelOne.getTaskId().getWorkflowId(),
                testTaskModelTwo.getTaskId().getWorkflowId(),
                removedTaskModel.getTaskId().getWorkflowId()
            )
        );

        //verify
        var expectedTaskIds = ImmutableList.<UUID>builder()
            .add(testTaskModelOne.getTaskId().getWorkflowId())
            .add(testTaskModelTwo.getTaskId().getWorkflowId())
            .build();
        assertThat(taskWorkflowIds).containsExactlyInAnyOrderElementsOf(expectedTaskIds);
    }

    @Test
    void shouldFilterExistedTaskIds() {
        //when
        var testTaskModelOne = extendedTaskGenerator.generateDefaultAndSave(String.class);
        var testTaskModelTwo = extendedTaskGenerator.generateDefaultAndSave(String.class);
        extendedTaskGenerator.generateDefaultAndSave(String.class);
        var removedTaskModel = extendedTaskGenerator.generate(TestTaskModelSpec.builder(String.class)
            .withSaveInstance()
            .taskEntityCustomizer(TestTaskModelCustomizerUtils.removed())
            .build()
        );

        //do
        @SuppressWarnings("DataFlowIssue")
        var taskIds = taskExtendedRepository.filterExistedTaskIds(Set.of(
                testTaskModelOne.getTaskId().getId(),
                testTaskModelTwo.getTaskId().getId(),
                removedTaskModel.getTaskId().getId()
            )
        );

        //verify
        var expectedTaskIds = ImmutableList.<UUID>builder()
            .add(testTaskModelOne.getTaskId().getId())
            .add(testTaskModelTwo.getTaskId().getId())
            .build();
        assertThat(taskIds).containsExactlyInAnyOrderElementsOf(expectedTaskIds);
    }

    @Test
    void shouldFindAllTaskId() {
        //when
        var testTaskModelOne = extendedTaskGenerator.generateDefaultAndSave(String.class);
        var testTaskModelTwo = extendedTaskGenerator.generateDefaultAndSave(String.class);
        extendedTaskGenerator.generateDefaultAndSave(String.class);
        var removedTaskModel = extendedTaskGenerator.generate(TestTaskModelSpec.builder(String.class)
            .withSaveInstance()
            .taskEntityCustomizer(TestTaskModelCustomizerUtils.removed())
            .build()
        );

        //do
        @SuppressWarnings("DataFlowIssue")
        var taskIdEntities = taskExtendedRepository.findAllTaskId(Set.of(
                testTaskModelOne.getTaskId().getId(),
                testTaskModelTwo.getTaskId().getId(),
                removedTaskModel.getTaskId().getId()
            )
        );

        //verify
        var expectedTaskIds = ImmutableList.<TaskId>builder()
            .add(testTaskModelOne.getTaskId())
            .add(testTaskModelTwo.getTaskId())
            .build();
        assertThat(taskIdEntities)
            .map(taskIdEntity -> taskMapper.map(taskIdEntity, commonSettings.getAppName()))
            .containsExactlyInAnyOrderElementsOf(expectedTaskIds);
    }

    @Test
    void shouldFindAllNotDeletedAndNotCanceled() {
        //when
        var testTaskModelToExclude = extendedTaskGenerator.generateDefaultAndSave(String.class);
        var testTaskModel = extendedTaskGenerator.generateDefaultAndSave(String.class);
        extendedTaskGenerator.generate(TestTaskModelSpec.builder(String.class)
            .withSaveInstance()
            .taskEntityCustomizer(TestTaskModelCustomizerUtils.removed())
            .build()
        );
        extendedTaskGenerator.generate(TestTaskModelSpec.builder(String.class)
            .withSaveInstance()
            .taskEntityCustomizer(TestTaskModelCustomizerUtils.canceled())
            .build()
        );

        //do
        var taskIdEntities = taskExtendedRepository.findAllNotDeletedAndNotCanceled(
            Set.of(testTaskModelToExclude.getTaskDef().getTaskName())
        );

        //verify
        @SuppressWarnings("DataFlowIssue")
        var expectedTaskIds = ImmutableList.of(testTaskModel.getTaskId());

        assertThat(taskIdEntities)
            .map(taskIdEntity -> taskMapper.map(taskIdEntity, commonSettings.getAppName()))
            .containsExactlyInAnyOrderElementsOf(expectedTaskIds);
    }
}