package com.distributed_task_framework.comparator;

import java.util.Comparator;

public class NextVersionComparator implements Comparator<Long> {

    @Override
    public int compare(Long o1, Long o2) {
        if (o1 == null && o2 == null)
            return 0;

        if (o1 == null)
            return 1;

        if (o2 == null)
            return -1;

        return o1.compareTo(o2 + 1);
    }
}
