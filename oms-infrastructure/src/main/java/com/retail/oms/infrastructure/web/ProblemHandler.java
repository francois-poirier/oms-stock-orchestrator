package com.retail.oms.infrastructure.web;

import com.retail.oms.application.exception.TransientFailureException;
import com.retail.oms.domain.exception.DomainException;
import com.retail.oms.domain.exception.IdempotencyKeyReusedException;
import com.retail.oms.domain.exception.IllegalReservationTransitionException;
import com.retail.oms.domain.exception.InsufficientStockException;
import com.retail.oms.domain.exception.InvalidValueException;
import com.retail.oms.domain.exception.ReservationNotFoundException;
import com.retail.oms.domain.exception.UnknownSkuException;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.AuthenticationException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.ServletWebRequest;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.net.URI;
import java.util.Locale;

/** Reports every failure as an RFC 9457 problem with a stable code and the correlation id. */
@RestControllerAdvice
class ProblemHandler extends ResponseEntityExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(ProblemHandler.class);
    private static final String TYPE_BASE = "https://example.com/problems/";

    private enum Problem {
        INSUFFICIENT_STOCK(HttpStatus.CONFLICT, "OMS_STOCK_001", "Insufficient stock"),
        UNKNOWN_SKU(HttpStatus.NOT_FOUND, "OMS_STOCK_002", "Unknown SKU"),
        RESERVATION_NOT_FOUND(HttpStatus.NOT_FOUND, "OMS_RSV_001", "Reservation not found"),
        ILLEGAL_TRANSITION(HttpStatus.CONFLICT, "OMS_RSV_002", "Illegal reservation transition"),
        IDEMPOTENCY_KEY_REUSED(HttpStatus.UNPROCESSABLE_ENTITY, "OMS_REQ_002", "Idempotency key reused"),
        INVALID_REQUEST(HttpStatus.BAD_REQUEST, "OMS_REQ_001", "Invalid request"),
        UNAUTHENTICATED(HttpStatus.UNAUTHORIZED, "OMS_SEC_001", "Authentication required"),
        FORBIDDEN(HttpStatus.FORBIDDEN, "OMS_SEC_002", "Access denied"),
        UNAVAILABLE(HttpStatus.SERVICE_UNAVAILABLE, "OMS_SYS_001", "Service temporarily unavailable"),
        INTERNAL(HttpStatus.INTERNAL_SERVER_ERROR, "OMS_SYS_002", "Internal error");

        private final HttpStatus status;
        private final String code;
        private final String title;

        Problem(HttpStatus status, String code, String title) {
            this.status = status;
            this.code = code;
            this.title = title;
        }

        ProblemDetail detail(@Nullable String detail) {
            ProblemDetail body = ProblemDetail.forStatus(status);
            body.setTitle(title);
            body.setDetail(detail);
            body.setType(URI.create(TYPE_BASE + name().toLowerCase(Locale.ROOT).replace('_', '-')));
            body.setProperty("code", code);
            return body;
        }
    }

    @ExceptionHandler
    @Nullable ResponseEntity<Object> handle(DomainException e, WebRequest request) {
        Problem problem = switch (e) {
            case InsufficientStockException _ -> Problem.INSUFFICIENT_STOCK;
            case UnknownSkuException _ -> Problem.UNKNOWN_SKU;
            case ReservationNotFoundException _ -> Problem.RESERVATION_NOT_FOUND;
            case IdempotencyKeyReusedException _ -> Problem.IDEMPOTENCY_KEY_REUSED;
            case IllegalReservationTransitionException _ -> Problem.ILLEGAL_TRANSITION;
            case InvalidValueException _ -> Problem.INVALID_REQUEST;
            default -> Problem.INTERNAL;
        };
        return respond(e, problem, e.getMessage(), request);
    }

    @ExceptionHandler({TransientFailureException.class, TransientDataAccessException.class,
            DataAccessResourceFailureException.class, CannotCreateTransactionException.class,
            TransactionSystemException.class})
    @Nullable ResponseEntity<Object> handleTransient(Exception e, WebRequest request) {
        log.warn("Dependency unavailable", e);
        return respond(e, Problem.UNAVAILABLE, "A dependency did not respond. Please retry.", request);
    }

    /** Expected under overload, so not logged: a log line per rejection would add to the load. */
    @ExceptionHandler
    @Nullable ResponseEntity<Object> handle(BulkheadFullException e, WebRequest request) {
        var headers = new HttpHeaders();
        headers.set(HttpHeaders.RETRY_AFTER, "1");
        return handleExceptionInternal(e, Problem.UNAVAILABLE.detail("Too many reservations in progress. Please retry."),
                headers, Problem.UNAVAILABLE.status, request);
    }

    @ExceptionHandler
    @Nullable ResponseEntity<Object> handle(AuthenticationException e, WebRequest request) {
        return respond(e, Problem.UNAUTHENTICATED, "A valid bearer token is required.", request);
    }

    @ExceptionHandler
    @Nullable ResponseEntity<Object> handle(AccessDeniedException e, WebRequest request) {
        return respond(e, Problem.FORBIDDEN, "The token does not grant this operation.", request);
    }

    @ExceptionHandler
    @Nullable ResponseEntity<Object> handleUnexpected(Exception e, WebRequest request) {
        log.error("Unexpected failure", e);
        return respond(e, Problem.INTERNAL, "An unexpected error occurred.", request);
    }

    private @Nullable ResponseEntity<Object> respond(Exception e, Problem problem, @Nullable String detail,
                                                     WebRequest request) {
        return handleExceptionInternal(e, problem.detail(detail), new HttpHeaders(), problem.status, request);
    }

    /** Also reached by Spring MVC's own exceptions, such as validation failures. */
    @Override
    protected ResponseEntity<Object> createResponseEntity(@Nullable Object body, HttpHeaders headers,
                                                          HttpStatusCode status, WebRequest request) {
        if (body instanceof ProblemDetail problem) {
            if (request instanceof ServletWebRequest servletRequest) {
                problem.setInstance(URI.create(servletRequest.getRequest().getRequestURI()));
            }
            problem.setProperty("correlationId",
                    request.getAttribute(CorrelationIdFilter.ATTRIBUTE, RequestAttributes.SCOPE_REQUEST));
            if (problem.getProperties() == null || !problem.getProperties().containsKey("code")) {
                problem.setProperty("code", Problem.INVALID_REQUEST.code);
            }
        }
        return super.createResponseEntity(body, headers, status, request);
    }
}
