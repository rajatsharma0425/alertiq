package io.github.rajatsharma0425.alertiq.ingestion;

import java.time.Instant;
import java.util.Map;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record AlertRequest(
    @NotBlank @Size(max=128) String alertName,

    @NotBlank
    @Pattern(regexp = "INFO|WARNING|CRITICAL",
                 flags = Pattern.Flag.CASE_INSENSITIVE,
                 message = "severity must be INFO, WARNING or CRITICAL")
    String severity,

    String message,

    @NotNull
    @Size(max=30)
    Map<@NotBlank @Size(max = 64) String,  @NotNull @Size(max = 256) String> labels,

    @NotNull Instant occurredAt){
}
