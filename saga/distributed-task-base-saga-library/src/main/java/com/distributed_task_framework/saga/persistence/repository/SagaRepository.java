package com.distributed_task_framework.saga.persistence.repository;

import com.distributed_task_framework.saga.persistence.entities.SagaEntity;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.util.Optional;
import java.util.UUID;

public interface SagaRepository extends CrudRepository<SagaEntity, UUID>, ExtendedSagaRepository {

    //language=postgresql
    @Query("""
        SELECT * FROM _____dtf_saga WHERE saga_id = :sagaId::uuid
        """)
    // TODO Check! java.lang.UnsupportedOperationException: Currently, @Lock is supported only on derived queries. In other words, for queries created with @Query, the locking condition specified with @Lock does nothing. Offending method: public abstract java.util.Optional com.distributed_task_framework.saga.persistence.repository.SagaRepository.findByIdIfExistsForUpdate(java.util.UUID)
    // @Lock(LockMode.PESSIMISTIC_WRITE)
    Optional<SagaEntity> findByIdIfExistsForUpdate(@Param("sagaId") UUID sagaId);
}
