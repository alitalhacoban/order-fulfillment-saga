package io.github.alitalhacoban.orderfulfillment.gateway.exception;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.security.authentication.AuthenticationServiceException;
import org.springframework.security.core.AuthenticationException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpTimeoutException;

@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler extends ResponseEntityExceptionHandler {

    @ExceptionHandler(ResourceAccessException.class)
    public ProblemDetail handleServiceAccessFailure(ResourceAccessException ex) {
        log.warn("Downstream service call failed: {}", ex.getMessage());
        if (isResponseTimeout(ex.getCause())) {
            ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                    HttpStatus.GATEWAY_TIMEOUT, "The service did not respond in time");
            problem.setTitle("Service timeout");
            return problem;
        }
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.SERVICE_UNAVAILABLE, "The service is unavailable, please retry later");
        problem.setTitle("Service unavailable");
        return problem;
    }

    @ExceptionHandler(AuthenticationException.class)
    public ProblemDetail handleUnauthenticated(AuthenticationException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.UNAUTHORIZED, "A valid access token is required");
        problem.setTitle("Unauthorized");
        return problem;
    }

    @ExceptionHandler(AuthenticationServiceException.class)
    public ProblemDetail handleAuthenticationUnavailable(AuthenticationServiceException ex) {
        log.warn("Access token could not be verified: {}", ex.getMessage());
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.SERVICE_UNAVAILABLE, "Access tokens cannot be verified right now, please retry later");
        problem.setTitle("Authentication unavailable");
        return problem;
    }

    @ExceptionHandler(Exception.class)
    public ProblemDetail handleUnexpected(Exception ex) {
        log.error("Unexpected error while handling request", ex);
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.INTERNAL_SERVER_ERROR, "An unexpected error occurred");
        problem.setTitle("Internal server error");
        return problem;
    }

    private boolean isResponseTimeout(Throwable cause) {
        return cause instanceof HttpTimeoutException && !(cause instanceof HttpConnectTimeoutException);
    }
}
