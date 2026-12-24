package com.retail.oms.infrastructure.sourcing;

import com.retail.oms.application.port.out.SourcingPort;
import com.retail.oms.domain.model.CenterId;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import com.retail.oms.domain.model.FulfillmentCenter;
import com.retail.oms.domain.model.FulfillmentCenter.FulfillmentType;

/** Ranks active centers in the destination country by postal proximity, then by stock. */
@Component
@ConditionalOnProperty(name = "oms.sourcing.mode", havingValue = "local", matchIfMissing = true)
class LocalSourcingAdapter implements SourcingPort {
    private record Stock(FulfillmentCenter center, String sku, long atp) {
    }

    private final JdbcClient jdbc;

    LocalSourcingAdapter(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public List<CenterId> rankCandidates(Request request) {
        Map<String, Long> wanted = new HashMap<>();
        request.lines().forEach(l -> wanted.put(l.sku().value(), l.quantity().value()));
        List<Stock> stock = jdbc.sql("""
                        SELECT c.*, s.sku, s.physical_qty - s.reserved_qty - s.quarantined_qty - s.safety_stock AS atp
                        FROM inventory_stock s JOIN fulfillment_centers c USING (center_id)
                        WHERE s.sku IN (:skus) AND NOT s.quarantine AND c.active AND c.country = :country
                        """)
                .param("skus", wanted.keySet()).param("country", request.destination().country())
                .query((rs, n) -> new Stock(new FulfillmentCenter(new CenterId(rs.getString("center_id")),
                        FulfillmentType.valueOf(rs.getString("fulfillment_type")), rs.getString("country"),
                        rs.getString("postal_code"), true), rs.getString("sku"), rs.getLong("atp")))
                .list();
        String postalCode = request.destination().postalCode();
        return stock.stream()
                .filter(s -> !request.excludedCenters().contains(s.center().id()))
                .filter(s -> s.atp() >= wanted.getOrDefault(s.sku(), Long.MAX_VALUE))
                .collect(Collectors.groupingBy(Stock::center)).entrySet().stream()
                .filter(e -> e.getValue().size() == wanted.size())
                .sorted(Comparator
                        .comparingInt((Map.Entry<FulfillmentCenter, List<Stock>> e) -> -e.getKey().proximityTo(postalCode))
                        .thenComparingLong(e -> -e.getValue().stream().mapToLong(Stock::atp).min().orElse(0))
                        .thenComparing(e -> e.getKey().id().value()))
                .map(e -> e.getKey().id())
                .toList();
    }
}
