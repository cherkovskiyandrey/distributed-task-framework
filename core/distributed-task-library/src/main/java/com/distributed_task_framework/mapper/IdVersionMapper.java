package com.distributed_task_framework.mapper;

import com.distributed_task_framework.model.AffinityGroupAndAffinity;
import com.distributed_task_framework.persistence.entity.IdVersionEntity;
import com.distributed_task_framework.persistence.entity.IdVersionWithAffinityEntity;
import com.distributed_task_framework.persistence.entity.IdVersionWithVirtualQueue;
import com.distributed_task_framework.persistence.entity.ShortTaskEntity;
import com.distributed_task_framework.persistence.entity.TaskEntity;
import org.mapstruct.Mapper;
import org.mapstruct.ReportingPolicy;

import java.util.Collection;
import java.util.Set;

@Mapper(
    unmappedTargetPolicy = ReportingPolicy.IGNORE
)
public interface IdVersionMapper {

    Collection<IdVersionEntity> map(Set<IdVersionWithAffinityEntity> idVersionWithAffinityEntities);

    IdVersionEntity mapToIdVersion(TaskEntity taskEntity);

    IdVersionWithAffinityEntity map(TaskEntity taskEntity);

    IdVersionWithAffinityEntity map(ShortTaskEntity shortTaskEntity);

    Collection<AffinityGroupAndAffinity> map(Collection<ShortTaskEntity> shortTaskEntity);

    IdVersionWithVirtualQueue mapToIdVersionWithVirtualQueue(TaskEntity taskEntity);

    AffinityGroupAndAffinity map(IdVersionWithAffinityEntity idVersionWithAffinityEntity);
}
