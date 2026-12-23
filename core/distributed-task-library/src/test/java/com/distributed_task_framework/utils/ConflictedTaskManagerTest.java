package com.distributed_task_framework.utils;

import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ConflictedTaskManagerTest {

    @Test
    void shouldCountCorrectlyWhenTakeConflictedTaskIds() {
        //when
        var uuid1 = UUID.randomUUID();
        var uuid2 = UUID.randomUUID();
        var uids = Set.of(uuid1, uuid2);
        var conflictedTaskManager = new ConflictedTaskManager(2);

        //do
        conflictedTaskManager.addAll(uids);

        //verify
        assertThat(conflictedTaskManager.takeConflictedTaskIds()).containsExactlyInAnyOrderElementsOf(uids);
        assertThat(conflictedTaskManager.takeConflictedTaskIds()).containsExactlyInAnyOrderElementsOf(uids);
        assertThat(conflictedTaskManager.takeConflictedTaskIds()).isEmpty();
    }

    @Test
    void shouldCountSeparatelyWhenTakeConflictedTaskIds() {
        //when
        var uuid1 = UUID.randomUUID();
        var uuid2 = UUID.randomUUID();
        var uids = Set.of(uuid1, uuid2);
        var conflictedTaskManager = new ConflictedTaskManager(2);

        //do
        conflictedTaskManager.addAll(Set.of(uuid1));

        //verify
        assertThat(conflictedTaskManager.takeConflictedTaskIds()).containsExactlyInAnyOrderElementsOf(Set.of(uuid1));

        //do
        conflictedTaskManager.addAll(Set.of(uuid2));

        //verify
        assertThat(conflictedTaskManager.takeConflictedTaskIds()).containsExactlyInAnyOrderElementsOf(uids);
        assertThat(conflictedTaskManager.takeConflictedTaskIds()).containsExactlyInAnyOrderElementsOf(Set.of(uuid2));
        assertThat(conflictedTaskManager.takeConflictedTaskIds()).isEmpty();
    }
}