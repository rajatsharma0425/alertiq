package io.github.rajatsharma0425.alertiq.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.github.rajatsharma0425.alertiq.common.AlertEvent;
import io.github.rajatsharma0425.alertiq.common.BadRequestException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import org.junit.jupiter.api.Test;

class AlertEventFactoryTest {

    private static final Instant NOW = Instant.parse("2026-12-10T16:40:12Z");

    private final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
    private final AlertEventFactory service = new AlertEventFactory(clock);

    private AlertRequest request(Instant occurredAt, Map<String, String> labels) {
        return new AlertRequest("DbConnectionTimeout", "CRITICAL", "message", labels, occurredAt);
    }
    
    @Test
    void rejectsAlertTwoMinutesInTheFuture() {
        AlertRequest request = request(NOW.plus(Duration.ofMinutes(2)), Map.of("env", "prod"));

        assertThatThrownBy(() -> service.create(request, "payments"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("future");
    }

    @Test
    void acceptsAlertTwentyThreeHoursInThePast() {
        AlertRequest request = request(NOW.minus(Duration.ofHours(23)), Map.of("env", "prod"));

        AlertEvent event = service.create(request, "payments");

        assertThat(event.occurredAt()).isEqualTo(NOW.minus(Duration.ofHours(23)));
    }

    @Test
    void rejectsAlertWithMissingEnv() {
        AlertRequest request = request(NOW, Map.of("region", "ap-south-1"));

        assertThatThrownBy(() -> service.create(request, "payments"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("env");
    }

    @Test
    void sameFingerprintForProdAndLowercaseProd() {
        AlertEvent upper = service.create(request(NOW, Map.of("env", "Prod")), "payments");
        AlertEvent lower = service.create(request(NOW, Map.of("env", "prod")), "payments");

        assertThat(upper.fingerprint()).isEqualTo(lower.fingerprint());
        assertThat(upper.labels().get("env")).isEqualTo("prod");
    }

    @Test
    void sameFingerprintWhenAlertNameHasSurroundingSpaces() {
        AlertEvent padded = service.create(
                new AlertRequest("  DbTimeout ", "CRITICAL", "m", Map.of("env", "prod"), NOW), "payments");
        AlertEvent clean = service.create(
                new AlertRequest("DbTimeout", "CRITICAL", "m", Map.of("env", "prod"), NOW), "payments");

        assertThat(padded.fingerprint()).isEqualTo(clean.fingerprint());
        assertThat(padded.alertName()).isEqualTo("DbTimeout");
    }

    @Test
    void acceptsAlertExactlyOneMinuteInTheFuture() {
        AlertRequest request = request(NOW.plus(Duration.ofMinutes(1)), Map.of("env", "prod"));

        AlertEvent event = service.create(request, "payments");

        assertThat(event.occurredAt()).isEqualTo(NOW.plus(Duration.ofMinutes(1)));
    }

    @Test
    void rejectsAlertTwentyFiveHoursInThePast() {
        AlertRequest request = request(NOW.minus(Duration.ofHours(25)), Map.of("env", "prod"));

        assertThatThrownBy(() -> service.create(request, "payments"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("past");
    }

    @Test
    void rejectsAlertOneMinuteAndOneSecondInTheFuture() {
        AlertRequest request = request(NOW.plus(Duration.ofMinutes(1)).plusSeconds(1), Map.of("env", "prod"));

        assertThatThrownBy(() -> service.create(request, "payments"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("future");
    }

    @Test
    void acceptsAlertExactlyTwentyFourHoursInThePast() {
        AlertRequest request = request(NOW.minus(Duration.ofHours(24)), Map.of("env", "prod"));

        AlertEvent event = service.create(request, "payments");

        assertThat(event.occurredAt()).isEqualTo(NOW.minus(Duration.ofHours(24)));
    }

    @Test
    void truncatesLongMessageToOneThousandCharactersWithMarker() {
        String longMessage = "a".repeat(5_000);
        AlertRequest request = new AlertRequest(
                "DbConnectionTimeout", "CRITICAL", longMessage, Map.of("env", "prod"), NOW);

        AlertEvent event = service.create(request, "payments");

        assertThat(event.message()).hasSize(1_000);
        assertThat(event.message()).endsWith("…[truncated]");
    }

    @Test
    void differentFingerprintWhenSourceAndAlertNameBoundaryShifts() {
        AlertRequest first = new AlertRequest("c", "CRITICAL", "m", Map.of("env", "prod"), NOW);
        AlertRequest second = new AlertRequest("bc", "CRITICAL", "m", Map.of("env", "prod"), NOW);

        AlertEvent a = service.create(first, "ab");
        AlertEvent b = service.create(second, "a");

        assertThat(a.fingerprint()).isNotEqualTo(b.fingerprint());
    }

    @Test
    void setsReceivedAtFromTheClock() {
        AlertRequest request = request(NOW.minus(Duration.ofHours(1)), Map.of("env", "prod"));

        AlertEvent event = service.create(request, "payments");

        assertThat(event.receivedAt()).isEqualTo(NOW);
    }

}
