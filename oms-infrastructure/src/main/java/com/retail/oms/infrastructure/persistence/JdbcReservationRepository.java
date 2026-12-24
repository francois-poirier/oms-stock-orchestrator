package com.retail.oms.infrastructure.persistence;

import com.retail.oms.application.exception.ConcurrentUpdateException;
import com.retail.oms.application.port.out.ReservationRepositoryPort;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Destination;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Reservation;
import com.retail.oms.domain.model.ReservationGroupId;
import com.retail.oms.domain.model.ReservationId;
import com.retail.oms.domain.model.ReservationStatus;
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
import static com.retail.oms.infrastructure.persistence.Columns.nullableInstant;
import static com.retail.oms.infrastructure.persistence.Columns.utc;
import static com.retail.oms.infrastructure.persistence.Columns.uuid;

@Repository
class JdbcReservationRepository implements ReservationRepositoryPort {
    private static final String ORDERED = " ORDER BY created_at, sku, reservation_id";

    private final JdbcClient jdbc;

    JdbcReservationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void insert(Reservation r) {
        var original = r.originalReservationId();
        jdbc.sql("""
                        INSERT INTO stock_reservations (reservation_id, group_id, order_id, cart_id, sku, center_id,
                            quantity, dest_country, dest_postal_code, status, expires_at, original_reservation_id,
                            created_at, updated_at, version)
                        VALUES (:id, :groupId, :orderId, :cartId, :sku, :centerId, :quantity, :country, :postalCode,
                            :status, :expiresAt, :originalId, :createdAt, :updatedAt, :version)
                        """)
                .param("id", r.id().value())
                .param("groupId", r.groupId().value())
                .param("orderId", r.orderId())
                .param("cartId", r.cartId())
                .param("sku", r.sku().value())
                .param("centerId", r.centerId().value())
                .param("quantity", r.quantity().value())
                .param("country", r.destination().country())
                .param("postalCode", r.destination().postalCode())
                .param("status", r.status().name())
                .param("expiresAt", utc(r.expiresAt()))
                .param("originalId", original == null ? null : original.value())
                .param("createdAt", utc(r.createdAt()))
                .param("updatedAt", utc(r.updatedAt()))
                .param("version", r.version())
                .update();
    }

    @Override
    public void update(Reservation r) {
        int rows = jdbc.sql("""
                        UPDATE stock_reservations
                        SET status = :status, order_id = :orderId, expires_at = :expiresAt, updated_at = :updatedAt,
                            version = version + 1
                        WHERE reservation_id = :id AND version = :version AND status IN ('SOFT', 'HARD')
                        """)
                .param("status", r.status().name())
                .param("orderId", r.orderId())
                .param("expiresAt", utc(r.expiresAt()))
                .param("updatedAt", utc(r.updatedAt()))
                .param("id", r.id().value())
                .param("version", r.version())
                .update();
        if (rows != 1) {
            throw new ConcurrentUpdateException("reservation " + r.id() + " was changed concurrently", null);
        }
    }

    @Override
    public Optional<Reservation> findById(ReservationId id) {
        return jdbc.sql("SELECT * FROM stock_reservations WHERE reservation_id = :id")
                .param("id", id.value()).query(JdbcReservationRepository::map).optional();
    }

    @Override
    public List<Reservation> findByGroup(ReservationGroupId groupId) {
        return select("group_id = :value" + ORDERED, groupId.value());
    }

    @Override
    public List<Reservation> lockByGroup(ReservationGroupId groupId) {
        return select("group_id = :value" + ORDERED + " FOR UPDATE", groupId.value());
    }

    @Override
    public List<Reservation> lockByOrder(String orderId) {
        return select("order_id = :value" + ORDERED + " FOR UPDATE", orderId);
    }

    private List<Reservation> select(String condition, Object value) {
        return jdbc.sql("SELECT * FROM stock_reservations WHERE " + condition)
                .param("value", value).query(JdbcReservationRepository::map).list();
    }

    @Override
    public List<ExpiredReservation> findExpired(int limit) {
        return jdbc.sql("""
                        SELECT reservation_id, group_id FROM stock_reservations
                        WHERE status = 'SOFT' AND expires_at < CURRENT_TIMESTAMP
                        ORDER BY expires_at, reservation_id
                        LIMIT :limit
                        """)
                .param("limit", limit)
                .query((rs, n) -> new ExpiredReservation(new ReservationId(uuid(rs, "reservation_id")),
                        new ReservationGroupId(uuid(rs, "group_id"))))
                .list();
    }

    @Override
    public List<ExpiredReservation> findStaleHard(Duration age, int limit) {
        return jdbc.sql("""
                        SELECT reservation_id, group_id FROM stock_reservations
                        WHERE status = 'HARD' AND updated_at < CURRENT_TIMESTAMP - make_interval(secs => :age)
                        ORDER BY updated_at, reservation_id
                        LIMIT :limit
                        """)
                .param("age", (double) age.toSeconds()).param("limit", limit)
                .query((rs, n) -> new ExpiredReservation(new ReservationId(uuid(rs, "reservation_id")),
                        new ReservationGroupId(uuid(rs, "group_id"))))
                .list();
    }

    private static Reservation map(ResultSet rs, int row) throws SQLException {
        UUID original = rs.getObject("original_reservation_id", UUID.class);
        return new Reservation(
                new ReservationId(uuid(rs, "reservation_id")),
                new ReservationGroupId(uuid(rs, "group_id")),
                rs.getString("order_id"),
                rs.getString("cart_id"),
                new Sku(rs.getString("sku")),
                new CenterId(rs.getString("center_id")),
                new Quantity(rs.getLong("quantity")),
                new Destination(rs.getString("dest_country"), rs.getString("dest_postal_code")),
                ReservationStatus.valueOf(rs.getString("status")),
                nullableInstant(rs, "expires_at"),
                original == null ? null : new ReservationId(original),
                instant(rs, "created_at"),
                instant(rs, "updated_at"),
                rs.getLong("version"));
    }
}
