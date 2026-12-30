package com.retail.oms.application.port.out;

import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;
import com.retail.oms.domain.model.StockPosition;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Optional;

/** Authoritative stock. Every mutation is one conditional statement that returns the resulting position. */
public interface InventoryPort {

    boolean skuExists(Sku sku);

    /** Empty when the center lacks sellable stock. */
    Optional<StockPosition> tryReserve(Sku sku, CenterId centerId, Quantity quantity);

    /** Returns reserved units to the available stock. */
    StockPosition release(Sku sku, CenterId centerId, Quantity quantity);

    /**
     * Removes shipped units from the reserved and the physical stock together, so ATP does not change. Physical stock
     * is left alone when the ledger version shows that an inventory event already deducted them.
     */
    StockPosition ship(Sku sku, CenterId centerId, Quantity quantity, long sourceVersion);

    /**
     * Releases the failed reservation and quarantines the missing units, or the whole balance if at most
     * {@code blockAtOrBelow} units would remain sellable.
     */
    StockPosition releaseToQuarantine(Sku sku, CenterId centerId, Quantity reserved, Quantity missing,
                                      long blockAtOrBelow);

    /** Empty when a newer source version was already applied. */
    Optional<StockPosition> setPhysical(Sku sku, CenterId centerId, long physical, @Nullable Long safetyStock,
                                        long sourceVersion);

    /** Empty when a newer source version was already applied. */
    Optional<StockPosition> adjust(Sku sku, CenterId centerId, long delta, boolean releaseQuarantine,
                                   long sourceVersion);

    /** Positions following {@code after} in key order; null starts at the beginning. */
    List<StockPosition> findPage(@Nullable StockPosition after, int limit);
}
