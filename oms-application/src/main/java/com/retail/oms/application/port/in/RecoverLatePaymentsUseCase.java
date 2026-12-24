package com.retail.oms.application.port.in;

public interface RecoverLatePaymentsUseCase {

    /** Resumes late-payment recoveries left pending. Returns how many were finished. */
    int resumePending();
}
