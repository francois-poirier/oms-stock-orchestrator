package com.retail.oms.infrastructure.persistence;

import com.retail.oms.application.port.out.InventoryPort;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;
import com.retail.oms.domain.model.StockPosition;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

import static com.retail.oms.infrastructure.persistence.Columns.instant;

/** Overselling is prevented here: the availability check and the change are one atomic statement. */
@Repository
class JdbcInventoryAdapter implements InventoryPort {
    /** Evaluated on the row before the update: the failed reservation is released and the missing units are gone. */
    private static final String SELLABLE_AFTER_SHORT_PICK =
            "(physical_qty - (reserved_qty - :reserved) - quarantined_qty - safety_stock - :missing)";

    private final JdbcClient jdbc;

    JdbcInventoryAdapter(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public boolean skuExists(Sku sku) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM inventory_stock WHERE sku = :sku)")
                .param("sku", sku.value()).query(Boolean.class).single();
    }

    @Override
    public Optional<StockPosition> tryReserve(Sku sku, CenterId centerId, Quantity quantity) {
        return at("""
                UPDATE inventory_stock
                SET reserved_qty = reserved_qty + :quantity, version = version + 1, updated_at = CURRENT_TIMESTAMP
                WHERE sku = :sku AND center_id = :centerId
                  AND quarantine = FALSE
                  AND physical_qty - reserved_qty - quarantined_qty - safety_stock >= :quantity
                RETURNING *
                """, sku, centerId)
                .param("quantity", quantity.value())
                .query(JdbcInventoryAdapter::map).optional();
    }

    @Override
    public StockPosition release(Sku sku, CenterId centerId, Quantity quantity) {
        return at("""
                UPDATE inventory_stock
                SET reserved_qty = reserved_qty - :quantity, version = version + 1, updated_at = CURRENT_TIMESTAMP
                WHERE sku = :sku AND center_id = :centerId AND reserved_qty >= :quantity
                RETURNING *
                """, sku, centerId)
                .param("quantity", quantity.value())
                .query(JdbcInventoryAdapter::map).optional()
                .orElseThrow(() -> inconsistent(sku, centerId));
    }

    @Override
    public StockPosition ship(Sku sku, CenterId centerId, Quantity quantity, long sourceVersion) {
        return at("""
                UPDATE inventory_stock
                SET reserved_qty = reserved_qty - :quantity,
                    physical_qty = physical_qty
                        - CASE WHEN source_version >= :sourceVersion THEN 0 ELSE :quantity END,
                    source_version = GREATEST(source_version, :sourceVersion),
                    version = version + 1, updated_at = CURRENT_TIMESTAMP
                WHERE sku = :sku AND center_id = :centerId AND reserved_qty >= :quantity
                RETURNING *
                """, sku, centerId)
                .param("quantity", quantity.value())
                .param("sourceVersion", sourceVersion)
                .query(JdbcInventoryAdapter::map).optional()
                .orElseThrow(() -> inconsistent(sku, centerId));
    }

    @Override
    public StockPosition releaseToQuarantine(Sku sku, CenterId centerId, Quantity reserved, Quantity missing,
                                             long blockAtOrBelow) {
        return at("""
                UPDATE inventory_stock
                SET reserved_qty = reserved_qty - :reserved,
                    quarantine = quarantine OR remaining.units <= :blockAtOrBelow,
                    quarantined_qty = quarantined_qty
                        + CASE WHEN remaining.units <= :blockAtOrBelow THEN 0 ELSE :missing END,
                    version = version + 1, updated_at = CURRENT_TIMESTAMP
                WHERE sku = :sku AND center_id = :centerId AND reserved_qty >= :reserved
                RETURNING *
                """.replace("remaining.units", SELLABLE_AFTER_SHORT_PICK), sku, centerId)
                .param("reserved", reserved.value())
                .param("missing", missing.value())
                .param("blockAtOrBelow", blockAtOrBelow)
                .query(JdbcInventoryAdapter::map).optional()
                .orElseThrow(() -> inconsistent(sku, centerId));
    }

    @Override
    public Optional<StockPosition> setPhysical(Sku sku, CenterId centerId, long physical, @Nullable Long safetyStock,
                                               long sourceVersion) {
        return at("""
                INSERT INTO inventory_stock AS s (sku, center_id, physical_qty, safety_stock, source_version)
                VALUES (:sku, :centerId, :physical, COALESCE(CAST(:safetyStock AS BIGINT), 0), :sourceVersion)
                ON CONFLICT (sku, center_id) DO UPDATE
                SET physical_qty = EXCLUDED.physical_qty,
                    safety_stock = COALESCE(CAST(:safetyStock AS BIGINT), s.safety_stock),
                    source_version = EXCLUDED.source_version,
                    version = s.version + 1, updated_at = CURRENT_TIMESTAMP
                WHERE s.source_version IS NULL OR s.source_version < EXCLUDED.source_version
                RETURNING *
                """, sku, centerId)
                .param("physical", physical)
                .param("safetyStock", safetyStock)
                .param("sourceVersion", sourceVersion)
                .query(JdbcInventoryAdapter::map).optional();
    }

    @Override
    public Optional<StockPosition> adjust(Sku sku, CenterId centerId, long delta, boolean releaseQuarantine,
                                          long sourceVersion) {
        return at("""
                INSERT INTO inventory_stock AS s (sku, center_id, physical_qty, source_version)
                VALUES (:sku, :centerId, :delta, :sourceVersion)
                ON CONFLICT (sku, center_id) DO UPDATE
                SET physical_qty = s.physical_qty + EXCLUDED.physical_qty,
                    quarantine = s.quarantine AND NOT :releaseQuarantine,
                    quarantined_qty = CASE WHEN :releaseQuarantine THEN 0 ELSE s.quarantined_qty END,
                    source_version = EXCLUDED.source_version,
                    version = s.version + 1, updated_at = CURRENT_TIMESTAMP
                WHERE s.source_version IS NULL OR s.source_version < EXCLUDED.source_version
                RETURNING *
                """, sku, centerId)
                .param("delta", delta)
                .param("releaseQuarantine", releaseQuarantine)
                .param("sourceVersion", sourceVersion)
                .query(JdbcInventoryAdapter::map).optional();
    }

    @Override
    public List<StockPosition> findPage(@Nullable StockPosition after, int limit) {
        return jdbc.sql("""
                        SELECT * FROM inventory_stock WHERE (sku, center_id) > (:sku, :centerId)
                        ORDER BY sku, center_id LIMIT :limit
                        """)
                .param("sku", after == null ? "" : after.sku().value())
                .param("centerId", after == null ? "" : after.centerId().value())
                .param("limit", limit)
                .query(JdbcInventoryAdapter::map).list();
    }

    private JdbcClient.StatementSpec at(String sql, Sku sku, CenterId centerId) {
        return jdbc.sql(sql).param("sku", sku.value()).param("centerId", centerId.value());
    }

    private static IllegalStateException inconsistent(Sku sku, CenterId centerId) {
        return new IllegalStateException("reserved stock of " + sku.value() + " at " + centerId.value()
                + " is lower than the reservation being released");
    }

    private static StockPosition map(ResultSet rs, int row) throws SQLException {
        return new StockPosition(new Sku(rs.getString("sku")), new CenterId(rs.getString("center_id")),
                rs.getLong("physical_qty"), rs.getLong("reserved_qty"), rs.getLong("quarantined_qty"),
                rs.getLong("safety_stock"), rs.getBoolean("quarantine"), rs.getLong("version"),
                instant(rs, "updated_at"));
    }
}
