package com.distributed_task_framework.saga.test_service.models;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotEmpty;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@Value
@Builder
@Jacksonized
public class TestDataDto {
    @NotEmpty
    Long id;
    @NotEmpty
    Long version;

    @NotEmpty
    String remoteServiceOneId;
    @NotEmpty
    String remoteOneData;

    @NotEmpty
    String remoteServiceTwoId;
    @NotEmpty
    String remoteTwoData;

    Integer throwExceptionOnLevel;

    Integer levelToDelay;
    @Schema(type = "string", format = "duration")
    Duration syntheticDelayOnEachLevel;
}
