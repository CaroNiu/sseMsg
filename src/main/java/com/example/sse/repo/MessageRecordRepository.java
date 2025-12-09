package com.example.sse.repo;

import com.example.sse.model.MessageRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import jakarta.persistence.LockModeType;
import java.util.List;

public interface MessageRecordRepository extends JpaRepository<MessageRecord, Long> {
    List<MessageRecord> findByStatusAndDeliveryAttemptsLessThanOrderByCreatedAtAsc(String status, int maxAttempts);

    List<MessageRecord> findByStatusAndTargetIdsContaining(String status, String userId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select m from MessageRecord m where m.id = :id")
    MessageRecord findByIdForUpdate(@Param("id") Long id);
}
