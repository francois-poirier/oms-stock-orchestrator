package com.retail.oms.application.port.in;

import com.retail.oms.application.model.EventMetadata;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;

public interface ConfirmShipmentUseCase {

    /** Ends the HARD reservation once its goods were issued or handed over. */
    void confirmShipment(ShipmentCommand command);

    /** @param sourceVersion version of the goods issue in the stock ledger, shared with inventory events */
    record ShipmentCommand(EventMetadata event, String orderId, Sku sku, CenterId centerId, Quantity quantity,
                           long sourceVersion) {
    }
}
