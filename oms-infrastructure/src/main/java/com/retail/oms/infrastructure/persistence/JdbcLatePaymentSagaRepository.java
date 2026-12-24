package com.retail.oms.infrastructure.persistence;

import com.retail.oms.application.port.out.LatePaymentSagaRepositoryPort;
import com.retail.oms.domain.model.LatePaymentSaga;
import com.retail.oms.domain.model.ReservationGroupId;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.retail.oms.infrastructure.persistence.Columns.instant;
import static com.retail.oms.infrastructure.persistence.Columns.utc;
import static com.retail.oms.infrastructure.persistence.Columns.uuid;

@Repository
class JdbcLatePaymentSagaRepository implements LatePaymentSagaRepositoryPort {
    private final JdbcClient jdbc;

    JdbcLatePaymentSagaRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void insert(LatePaymentSaga s) {
        jdbc.sql("""
                        INSERT INTO late_payment_sagas (saga_id, group_id, order_id, payment_id, state, attempts,
                            correlation_id, created_at, updated_at)
                        VALUES (:id, :groupId, :orderId, :paymentId, :state, :attempts, :correlationId, :createdAt,
                            :updatedAt)
                        """)
                .param("id", s.id()).param("groupId", s.groupId().value()).param("orderId", s.orderId())
                .param("paymentId", s.paymentId()).param("state", s.state().name()).param("attempts", s.attempts())
                .param("correlationId", s.correlationId()).param("createdAt", utc(s.createdAt()))
                .param("updatedAt", utc(s.updatedAt()))
                .update();
    }

    @Override
    public void update(LatePaymentSaga s) {
        jdbc.sql("""
                        UPDATE late_payment_sagas
                        SET state = :state, attempts = :attempts, last_error = :error, updated_at = :updatedAt
                        WHERE saga_id = :id
                        """)
                .param("state", s.state().name()).param("attempts", s.attempts()).param("error", s.lastError())
                .param("updatedAt", utc(s.updatedAt())).param("id", s.id())
                .update();
    }

    @Override
    public boolean existsForGroup(ReservationGroupId groupId) {
        return jdbc.sql("SELECT count(*) FROM late_payment_sagas WHERE group_id = :groupId")
                .param("groupId", groupId.value()).query(Long.class).single() > 0;
    }

    @Override
    public Optional<LatePaymentSaga> findLatePayment(UUID id) {
        return select(id, "");
    }

    @Override
    public Optional<LatePaymentSaga> lockLatePayment(UUID id) {
        return select(id, " FOR UPDATE");
    }

    private Optional<LatePaymentSaga> select(UUID id, String suffix) {
        return jdbc.sql("SELECT * FROM late_payment_sagas WHERE saga_id = :id" + suffix).param("id", id)
                .query((rs, n) -> new LatePaymentSaga(uuid(rs, "saga_id"), new ReservationGroupId(uuid(rs, "group_id")),
                        rs.getString("order_id"), rs.getString("payment_id"),
                        LatePaymentSaga.State.valueOf(rs.getString("state")), rs.getInt("attempts"),
                        rs.getString("last_error"), rs.getString("correlation_id"), instant(rs, "created_at"),
                        instant(rs, "updated_at")))
                .optional();
    }

    @Override
    public List<UUID> findPendingLatePayments(Duration idle, int limit) {
        return jdbc.sql("""
                        SELECT saga_id FROM late_payment_sagas
                        WHERE state = 'RESERVING' AND updated_at <= CURRENT_TIMESTAMP - make_interval(secs => :idle)
                        ORDER BY updated_at LIMIT :limit
                        """)
                .param("idle", (double) idle.toSeconds()).param("limit", limit)
                .query((rs, n) -> uuid(rs, "saga_id")).list();
    }
}
