package com.retail.oms.it;

import com.retail.oms.application.port.out.InventoryPort;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.QuarantinePolicy;
import com.retail.oms.domain.model.Sku;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;

import static org.assertj.core.api.Assertions.assertThat;

class QuarantineIT extends IntegrationTest {
    @Autowired
    private InventoryPort inventory;

    /** Two units are reserved for the failed line and one of them is missing. */
    @ParameterizedTest
    @CsvSource({
            "BLOCK_ALL,          100, true,  0",
            "MISSING_UNITS,        2, false, 1",
            "BY_REMAINING_STOCK,   4, false, 3",
            "BY_REMAINING_STOCK,   3, true,  0",
            "BY_REMAINING_STOCK,   1, true,  0"})
    void appliesThePolicy(QuarantinePolicy policy, long physical, boolean blocked, long atp) {
        stock("A", MADRID, Math.max(physical, 2));
        var sku = new Sku("A");
        var center = new CenterId(MADRID);
        inventory.tryReserve(sku, center, new Quantity(2)).orElseThrow();
        jdbc.sql("UPDATE inventory_stock SET physical_qty = ?").param(physical).update();

        var position = inventory.releaseToQuarantine(sku, center, new Quantity(2), new Quantity(1),
                policy.blockAtOrBelow(2));

        assertThat(position.quarantine()).isEqualTo(blocked);
        assertThat(position.availableToPromise()).isEqualTo(atp);
    }
}
