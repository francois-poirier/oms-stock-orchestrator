package com.retail.oms.application.service;

import com.retail.oms.application.exception.ProjectionUnavailableException;
import com.retail.oms.application.port.in.ProjectAvailabilityUseCase;
import com.retail.oms.application.port.in.QueryAvailabilityUseCase;
import com.retail.oms.application.port.out.AvailabilityProjectionPort;
import com.retail.oms.application.model.AtpEntry;
import com.retail.oms.application.port.out.CenterDirectoryPort;
import com.retail.oms.application.port.out.InventoryPort;
import com.retail.oms.domain.exception.UnknownSkuException;
import com.retail.oms.domain.model.StockPosition;
import org.jspecify.annotations.Nullable;

import java.util.Comparator;
import java.util.List;
import java.util.function.Consumer;

public final class AvailabilityService implements QueryAvailabilityUseCase, ProjectAvailabilityUseCase {
    private static final int REBUILD_PAGE = 1000;

    private final AvailabilityProjectionPort projection;
    private final CenterDirectoryPort centers;
    private final InventoryPort inventory;

    public AvailabilityService(AvailabilityProjectionPort projection, CenterDirectoryPort centers,
                               InventoryPort inventory) {
        this.projection = projection;
        this.centers = centers;
        this.inventory = inventory;
    }

    @Override
    public Availability query(Query query) {
        List<AtpEntry> entries = projection.findBySku(query.sku());
        if (entries.isEmpty()) {
            // Lost projection data must not be reported as an unknown or sold-out product.
            if (inventory.skuExists(query.sku())) {
                throw new ProjectionUnavailableException("no availability projection for " + query.sku().value(), null);
            }
            throw new UnknownSkuException("Unknown SKU " + query.sku().value());
        }
        var active = centers.activeCenters();
        String postalCode = query.postalCode();
        List<Option> options = entries.stream()
                .filter(e -> e.atp() > 0)
                .mapMulti((AtpEntry e, Consumer<Ranked> sink) -> {
                    var center = active.get(e.centerId());
                    if (center != null) {
                        sink.accept(new Ranked(new Option(e.centerId(), e.atp(), center.fulfillmentType()),
                                postalCode == null ? 0 : center.proximityTo(postalCode)));
                    }
                })
                .sorted(Comparator.comparingInt(Ranked::proximity).reversed()
                        .thenComparing(r -> r.option().atp(), Comparator.reverseOrder()))
                .map(Ranked::option)
                .toList();
        return new Availability(query.sku(), query.quantity(),
                options.stream().anyMatch(o -> o.atp() >= query.quantity().value()),
                options.stream().mapToLong(Option::atp).sum(),
                entries.stream().map(AtpEntry::updatedAt).max(Comparator.naturalOrder()).orElseThrow(),
                options);
    }

    private record Ranked(Option option, int proximity) {
    }

    @Override
    public void project(AtpEntry entry) {
        projection.putIfNewer(entry);
    }

    @Override
    public long rebuild() {
        long written = 0;
        @Nullable StockPosition last = null;
        List<StockPosition> page;
        do {
            page = inventory.findPage(last, REBUILD_PAGE);
            page.forEach(p -> projection.putIfNewer(AtpEntry.of(p)));
            written += page.size();
            last = page.isEmpty() ? null : page.getLast();
        } while (page.size() == REBUILD_PAGE);
        return written;
    }
}
