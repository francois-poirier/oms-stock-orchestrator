package com.retail.oms.infrastructure.persistence;

import com.retail.oms.application.port.out.CenterDirectoryPort;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.FulfillmentCenter;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Centers change rarely, so a short-lived snapshot keeps availability reads off the database. */
@Repository
class JdbcCenterDirectory implements CenterDirectoryPort {
    private record Snapshot(Map<CenterId, FulfillmentCenter> centers, long loadedAt) {
    }

    private final JdbcClient jdbc;
    private final long ttlNanos;
    private volatile @Nullable Snapshot snapshot;

    JdbcCenterDirectory(JdbcClient jdbc, @Value("${oms.availability.center-cache-ttl}") Duration ttl) {
        this.jdbc = jdbc;
        this.ttlNanos = ttl.toNanos();
    }

    @Override
    public Map<CenterId, FulfillmentCenter> activeCenters() {
        Snapshot current = snapshot;
        if (current == null || System.nanoTime() - current.loadedAt >= ttlNanos) {
            current = new Snapshot(load(), System.nanoTime());
            snapshot = current;
        }
        return current.centers;
    }

    private Map<CenterId, FulfillmentCenter> load() {
        return jdbc.sql("SELECT * FROM fulfillment_centers WHERE active")
                .query((rs, n) -> new FulfillmentCenter(new CenterId(rs.getString("center_id")),
                        FulfillmentCenter.FulfillmentType.valueOf(rs.getString("fulfillment_type")),
                        rs.getString("country"), rs.getString("postal_code"), true))
                .stream().collect(Collectors.toUnmodifiableMap(FulfillmentCenter::id, Function.identity()));
    }
}
