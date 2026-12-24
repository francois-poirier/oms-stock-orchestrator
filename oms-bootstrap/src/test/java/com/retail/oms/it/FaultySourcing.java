package com.retail.oms.it;

import com.retail.oms.application.exception.SourcingUnavailableException;
import com.retail.oms.application.port.out.SourcingPort;
import com.retail.oms.domain.model.CenterId;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

class FaultySourcing implements SourcingPort {
    final AtomicInteger failuresLeft = new AtomicInteger();
    private final SourcingPort delegate;

    FaultySourcing(SourcingPort delegate) {
        this.delegate = delegate;
    }

    @Override
    public List<CenterId> rankCandidates(Request request) {
        if (failuresLeft.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
            throw new SourcingUnavailableException("injected failure", null);
        }
        return delegate.rankCandidates(request);
    }
}
