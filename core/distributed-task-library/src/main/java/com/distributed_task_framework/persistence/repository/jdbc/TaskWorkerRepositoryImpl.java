package com.distributed_task_framework.persistence.repository.jdbc;

import com.distributed_task_framework.model.TaskId;
import com.distributed_task_framework.persistence.entity.ShortTaskEntity;
import com.distributed_task_framework.persistence.entity.TaskEntity;
import com.distributed_task_framework.persistence.repository.TaskWorkerRepository;
import com.distributed_task_framework.settings.CommonSettings;
import com.distributed_task_framework.utils.DtfJdbcInfrastructure;
import com.distributed_task_framework.utils.JdbcTools;
import com.distributed_task_framework.utils.PgComparatorUtils;
import com.distributed_task_framework.utils.SqlParameters;
import lombok.AccessLevel;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.BeanPropertyRowMapper;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcOperations;

import java.sql.Types;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Slf4j
@FieldDefaults(makeFinal = true, level = AccessLevel.PRIVATE)
public class TaskWorkerRepositoryImpl implements TaskWorkerRepository {
    NamedParameterJdbcOperations namedParameterJdbcTemplate;
    CommonSettings commonSettings;

    public TaskWorkerRepositoryImpl(DtfJdbcInfrastructure dtfJdbcInfrastructure, CommonSettings commonSettings) {
        this.namedParameterJdbcTemplate = dtfJdbcInfrastructure.getNamedParameterJdbcOperations();
        this.commonSettings = commonSettings;
    }

    //language=postgresql
    private static final String SELECT_NEXT_ASSIGNED_TASKS = """
        SELECT *
        FROM _____dtf_tasks
        WHERE
        (
            assigned_worker = :workerId::uuid
            AND NOT (id = ANY( (:skippedTasks)::uuid[] ))
            AND deleted_at ISNULL
        )
        ORDER BY execution_date_utc
        LIMIT :maxSize
        """;

    //SUPPOSED USED INDEXES: _____dtf_tasks_aw_idx
    @Override
    public Collection<TaskEntity> getNextTasks(UUID workerId, Set<TaskId> skippedTasks, int maxSize) {
        return namedParameterJdbcTemplate.query(
            SELECT_NEXT_ASSIGNED_TASKS,
            SqlParameters.of(
                "workerId", JdbcTools.asNullableString(workerId), Types.VARCHAR,
                "skippedTasks", JdbcTools.UUIDsToStringArray(taskIdsToUuds(skippedTasks)), Types.ARRAY,
                "maxSize", maxSize, Types.BIGINT
            ),
            new BeanPropertyRowMapper<>(TaskEntity.class)
        ).stream().toList();
    }


    //language=postgresql
    private static final String UPDATE_WORKER = """
        WITH to_update AS (
            SELECT id, expected_version, version, assigned_worker, last_assigned_date_utc
            FROM UNNEST(
                :id::uuid[],
                :expectedVersion::bigint[],
                :version::bigint[],
                :assignedWorker::uuid[],
                :lastAssignedDateUtc::timestamp[]
            ) AS t(id, expected_version, version, assigned_worker, last_assigned_date_utc)
        ),
        locked AS (
            SELECT dt.id, u.version, u.assigned_worker, u.last_assigned_date_utc
            FROM to_update u
            JOIN _____dtf_tasks dt ON dt.id = u.id AND dt.version = u.expected_version
            ORDER BY dt.id
            -- fix for https://github.com/cherkovskiyandrey/distributed-task-framework/issues/91
            FOR NO KEY UPDATE OF dt SKIP LOCKED
        )
        UPDATE _____dtf_tasks dt
        SET version                = l.version,
            assigned_worker        = l.assigned_worker,
            last_assigned_date_utc = l.last_assigned_date_utc
        FROM locked l
        WHERE dt.id = l.id
        RETURNING
            dt.id,
            dt.task_name,
            dt.version,
            dt.workflow_id,
            dt.affinity,
            dt.affinity_group,
            dt.created_date_utc,
            dt.assigned_worker,
            dt.last_assigned_date_utc,
            dt.execution_date_utc,
            dt.virtual_queue
        """;

    //SUPPOSED USED INDEXES: _____dtf_tasks_pkey
    @Override
    public Collection<ShortTaskEntity> updateWorker(Collection<ShortTaskEntity> plannedTasks) {
        if (plannedTasks.isEmpty()) {
            return List.of();
        }
        var sorted = PgComparatorUtils.sortShortTaskEntities(plannedTasks);
        var ids = sorted.stream().map(ShortTaskEntity::getId).toList();
        var expectedVersions = sorted.stream().map(ShortTaskEntity::getVersion).toList();
        var versions = sorted.stream().map(t -> t.getVersion() + 1).toList();
        var workers = sorted.stream().map(ShortTaskEntity::getAssignedWorker).toList();
        var assignedDates = sorted.stream().map(ShortTaskEntity::getLastAssignedDateUtc).toList();

        return namedParameterJdbcTemplate.query(
            UPDATE_WORKER,
            SqlParameters.of(
                ShortTaskEntity.Fields.id, JdbcTools.UUIDsToStringArray(ids), Types.ARRAY,
                "expectedVersion", JdbcTools.toLongArray(expectedVersions), Types.ARRAY,
                ShortTaskEntity.Fields.version, JdbcTools.toLongArray(versions), Types.ARRAY,
                ShortTaskEntity.Fields.assignedWorker, JdbcTools.UUIDsToNullableStringArray(workers), Types.ARRAY,
                ShortTaskEntity.Fields.lastAssignedDateUtc, JdbcTools.toTimestampArray(assignedDates), Types.ARRAY
            ),
            ShortTaskEntity.SHORT_TASK_ROW_MAPPER
        );
    }


    //language=postgresql
    private static final String FILTER_CANCELED = """
        SELECT id, task_name, workflow_id
        FROM _____dtf_tasks
        WHERE id = ANY( (:ids)::uuid[] )
        AND canceled = TRUE
        AND deleted_at ISNULL
        """;

    private static final Function<CommonSettings, RowMapper<TaskId>> TASK_ID_ROW_MAPPER_PROVIDER = cs ->
        (rs, rowNum) -> TaskId.builder()
            .id(rs.getObject("id", UUID.class))
            .taskName(rs.getString("task_name"))
            .workflowId(rs.getObject("workflow_id", UUID.class))
            .appName(cs.getAppName())
            .build();

    //SUPPOSED USED INDEXES: _____dtf_tasks_pkey
    @Override
    public Set<TaskId> filterCanceled(Set<TaskId> taskIds) {
        return new HashSet<>(namedParameterJdbcTemplate.query(
            FILTER_CANCELED,
            SqlParameters.of("ids", JdbcTools.UUIDsToStringArray(taskIdsToUuds(taskIds)), Types.ARRAY),
            TASK_ID_ROW_MAPPER_PROVIDER.apply(commonSettings)
        ));
    }

    private Set<UUID> taskIdsToUuds(Collection<TaskId> taskIds) {
        return taskIds.stream().map(TaskId::getId).collect(Collectors.toSet());
    }
}
