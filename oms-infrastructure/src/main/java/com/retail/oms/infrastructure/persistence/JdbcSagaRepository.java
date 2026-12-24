package com.retail.oms.infrastructure.persistence;

import com.retail.oms.application.port.out.SagaRepositoryPort;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.FulfillmentSaga;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.ReservationId;
import com.retail.oms.domain.model.Sku;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.retail.oms.infrastructure.persistence.Columns.instant;
import static com.retail.oms.infrastructure.persistence.Columns.utc;
import static com.retail.oms.infrastructure.persistence.Columns.uuid;

@Repository
class JdbcSagaRepository implements SagaRepositoryPort {
    private final JdbcClient jdbc;

    JdbcSagaRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void insert(FulfillmentSaga s) {
        jdbc.sql("""
                        INSERT INTO fulfillment_sagas (saga_id, failed_reservation_id, order_id, sku, quantity,
                            failed_center_id, state, attempts, correlation_id, created_at, updated_at)
                        VALUES (:id, :failedId, :orderId, :sku, :quantity, :failedCenter, :state, :attempts,
                            :correlationId, :createdAt, :updatedAt)
                        """)
                .param("id", s.id()).param("failedId", s.failedReservationId().value())
                .param("orderId", s.orderId()).param("sku", s.sku().value()).param("quantity", s.quantity().value())
                .param("failedCenter", s.failedCenterId().value()).param("state", s.state().name())
                .param("attempts", s.attempts()).param("correlationId", s.correlationId())
                .param("createdAt", utc(s.createdAt())).param("updatedAt", utc(s.updatedAt()))
                .update();
    }

    @Override
    public void update(FulfillmentSaga s) {
        var replacement = s.replacementCenterId();
        jdbc.sql("""
                        UPDATE fulfillment_sagas
                        SET state = :state, attempts = :attempts, last_error = :error,
                            replacement_center_id = :replacement, updated_at = :updatedAt
                        WHERE saga_id = :id
                        """)
                .param("state", s.state().name()).param("attempts", s.attempts()).param("error", s.lastError())
                .param("replacement", replacement == null ? null : replacement.value())
                .param("updatedAt", utc(s.updatedAt())).param("id", s.id())
                .update();
    }

    @Override
    public Optional<FulfillmentSaga> find(UUID id) {
        return select(id, "");
    }

    @Override
    public Optional<FulfillmentSaga> lock(UUID id) {
        return select(id, " FOR UPDATE");
    }

    private Optional<FulfillmentSaga> select(UUID id, String suffix) {
        return jdbc.sql("SELECT * FROM fulfillment_sagas WHERE saga_id = :id" + suffix)
                .param("id", id).query(JdbcSagaRepository::map).optional();
    }

    @Override
    public List<UUID> findPending(Duration idle, int limit) {
        return jdbc.sql("""
                        SELECT saga_id FROM fulfillment_sagas
                        WHERE state = 'RESOURCING' AND updated_at <= CURRENT_TIMESTAMP - make_interval(secs => :idle)
                        ORDER BY updated_at LIMIT :limit
                        """)
                .param("idle", (double) idle.toSeconds()).param("limit", limit)
                .query((rs, n) -> uuid(rs, "saga_id")).list();
    }

    private static FulfillmentSaga map(ResultSet rs, int row) throws SQLException {
        String replacement = rs.getString("replacement_center_id");
        return new FulfillmentSaga(uuid(rs, "saga_id"), new ReservationId(uuid(rs, "failed_reservation_id")),
                rs.getString("order_id"), new Sku(rs.getString("sku")), new Quantity(rs.getLong("quantity")),
                new CenterId(rs.getString("failed_center_id")), replacement == null ? null : new CenterId(replacement),
                FulfillmentSaga.State.valueOf(rs.getString("state")), rs.getInt("attempts"),
                rs.getString("last_error"), rs.getString("correlation_id"), instant(rs, "created_at"),
                instant(rs, "updated_at"));
    }
}
