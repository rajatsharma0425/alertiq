package io.github.rajatsharma0425.alertiq.ingestion;

import io.github.rajatsharma0425.alertiq.common.TooManyRequestsException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

@Component
class RateLimitInterceptor implements HandlerInterceptor {

    private static final String SOURCE_HEADER = "X-Source";

    private final RateLimiter rateLimiter;

    RateLimitInterceptor(RateLimiter rateLimiter) {
        this.rateLimiter = rateLimiter;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String source = request.getHeader(SOURCE_HEADER);
        if (source == null || source.isBlank()) {
            return true;   // not limited here: the controller rejects a missing header with 400
        }

        RateLimitDecision decision = rateLimiter.tryAcquire(source);
        if (!decision.allowed()) {
            throw new TooManyRequestsException(decision.retryAfter());
        }
        return true;
    }
}