package com.distributed_task_framework.comparator;

import com.distributed_task_framework.persistence.entity.TaskEntity;
import lombok.experimental.UtilityClass;
import org.assertj.core.api.recursive.comparison.RecursiveComparisonConfiguration;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Comparator;

@UtilityClass
public class TaskRecursiveComparatorFactory {

    public RecursiveComparisonConfiguration def() {
        return RecursiveComparisonConfiguration.builder()
            .withComparatorForType(new RoundingLocalDateTimeComparator(), LocalDateTime.class)
            .build();
    }

    public RecursiveComparisonConfiguration withNextVersion() {
        return RecursiveComparisonConfiguration.builder()
            .withComparatorForType(new RoundingLocalDateTimeComparator(), LocalDateTime.class)
            .withComparatorForFields(new NextVersionComparator(), TaskEntity.Fields.version)
            .build();
    }

    public RecursiveComparisonConfiguration ignoreVer() {
        return RecursiveComparisonConfiguration.builder()
            .withComparatorForType(new RoundingLocalDateTimeComparator(), LocalDateTime.class)
            .withIgnoredFields(TaskEntity.Fields.version)
            .build();
    }

    public RecursiveComparisonConfiguration ignoreIdVerAndDateToSeconds() {
        return RecursiveComparisonConfiguration.builder()
            .withIgnoredFields(
                TaskEntity.Fields.id,
                TaskEntity.Fields.version
            )
            .withComparatorForType(Comparator.comparing(a -> a.truncatedTo(ChronoUnit.SECONDS)), LocalDateTime.class)
            .withComparatorForType(Arrays::compare, byte[].class)
            .build();
    }
}
