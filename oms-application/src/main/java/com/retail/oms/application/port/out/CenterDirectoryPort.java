package com.retail.oms.application.port.out;

import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.FulfillmentCenter;

import java.util.Map;

public interface CenterDirectoryPort {
    Map<CenterId, FulfillmentCenter> activeCenters();
}
