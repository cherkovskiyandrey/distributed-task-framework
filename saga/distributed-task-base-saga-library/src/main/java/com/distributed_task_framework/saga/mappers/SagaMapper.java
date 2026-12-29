package com.distributed_task_framework.saga.mappers;

import com.distributed_task_framework.model.TaskId;
import com.distributed_task_framework.saga.models.CreateSagaRequest;
import com.distributed_task_framework.saga.models.Saga;
import com.distributed_task_framework.saga.models.SagaPipeline;
import com.distributed_task_framework.saga.persistence.entities.DlsSagaEntity;
import com.distributed_task_framework.saga.persistence.entities.SagaEntity;
import com.distributed_task_framework.saga.persistence.entities.ShortSagaEntity;
import lombok.SneakyThrows;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.ReportingPolicy;
import org.springframework.beans.factory.annotation.Autowired;
import tools.jackson.databind.json.JsonMapper;

@Mapper(
    unmappedTargetPolicy = ReportingPolicy.IGNORE
)
public abstract class SagaMapper {
    @Autowired
    protected JsonMapper jsonMapper;

    public abstract Saga toModel(SagaEntity sagaEntity);

    public abstract Saga toModel(ShortSagaEntity sagaEntity);

    @Mapping(target = "lastPipelineContext", source = "sagaPipeline")
    public abstract SagaEntity toEntity(CreateSagaRequest sagaContext);

    public abstract DlsSagaEntity mapToDls(SagaEntity sagaEntity);

    @SneakyThrows
    public TaskId byteArrayToTaskId(byte[] taskId) {
        return jsonMapper.readValue(taskId, TaskId.class);
    }

    @SneakyThrows
    public byte[] taskIdToByteArray(TaskId taskId) {
        return jsonMapper.writeValueAsBytes(taskId);
    }

    @SneakyThrows
    public SagaPipeline byteArrayToSagaEmbeddedPipelineContext(byte[] context) {
        return jsonMapper.readValue(context, SagaPipeline.class);
    }

    @SneakyThrows
    public byte[] sagaEmbeddedPipelineContextToByteArray(SagaPipeline context) {
        return jsonMapper.writeValueAsBytes(context);
    }
}
