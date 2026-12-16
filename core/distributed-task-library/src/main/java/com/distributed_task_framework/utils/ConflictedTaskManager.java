package com.distributed_task_framework.utils;

import com.google.common.collect.Maps;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;

import javax.annotation.concurrent.NotThreadSafe;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

@NotThreadSafe
@RequiredArgsConstructor
@FieldDefaults(level = AccessLevel.PRIVATE, makeFinal = true)
public class ConflictedTaskManager {
    Map<UUID, Long> idToCounter = Maps.newHashMap();
    long ticksToSkip;

    public Set<UUID> takeConflictedTaskIds() {
        return Set.copyOf(idToCounter.entrySet()).stream()
            .filter(entry -> idToCounter.compute(
                    entry.getKey(),
                    (k, v) -> v == null ? null : (v-- == 0 ? null : v)
                ) != null
            )
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());
    }

    public void reset() {
        idToCounter.clear();
    }

    public void addAll(Set<UUID> conflictedIds) {
        conflictedIds.forEach(id -> idToCounter.putIfAbsent(id, ticksToSkip));
    }
}
