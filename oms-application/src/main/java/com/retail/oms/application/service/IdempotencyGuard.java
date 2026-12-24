package com.retail.oms.application.service;

import com.retail.oms.application.port.out.IdempotencyPort;
import com.retail.oms.domain.exception.IdempotencyKeyReusedException;
import com.retail.oms.domain.model.ReservationGroupId;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

/** Makes a command take effect once per key. All methods must run inside a transaction. */
final class IdempotencyGuard {
    private final IdempotencyPort store;
    private final Duration retention;
    private final String operation;

    IdempotencyGuard(IdempotencyPort store, Duration retention, String operation) {
        this.store = store;
        this.retention = retention;
        this.operation = operation;
    }

    /** The reservation produced by an earlier identical request. */
    Optional<ReservationGroupId> findPrevious(String key, String requestHash) {
        return store.find(key).map(entry -> {
            if (!entry.operation().equals(operation) || !entry.requestHash().equals(requestHash)) {
                throw new IdempotencyKeyReusedException("the idempotency key was already used for a different request");
            }
            if (entry.resourceId() == null) {
                throw new IllegalStateException("committed idempotency key without a result");
            }
            return new ReservationGroupId(UUID.fromString(entry.resourceId()));
        });
    }

    /** Claims the key, or returns the result of the concurrent request that won it. */
    Optional<ReservationGroupId> claimOrFindPrevious(String key, String requestHash) {
        if (store.claim(key, operation, requestHash, retention)) {
            return Optional.empty();
        }
        return Optional.of(findPrevious(key, requestHash)
                .orElseThrow(() -> new IllegalStateException("idempotency key vanished while being claimed")));
    }

    void complete(String key, ReservationGroupId result) {
        store.complete(key, result.toString());
    }

    static String hash(Object request) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(request.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
