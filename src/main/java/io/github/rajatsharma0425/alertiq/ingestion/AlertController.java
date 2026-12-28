package io.github.rajatsharma0425.alertiq.ingestion;

import java.util.UUID;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import jakarta.validation.Valid;

@RestController
@RequestMapping("/api/v1/alerts")
class AlertController {
    private final IngestionService ingestionService;

    AlertController(IngestionService ingestionService) {
        this.ingestionService = ingestionService;
    }

    @PostMapping
    ResponseEntity<AlertAccepted> receive(
            @Valid @RequestBody AlertRequest request,
            // TODO(security, week 3): take source from the authenticated API key, not a client header
            @RequestHeader("X-Source") String source) {

        UUID alertId = ingestionService.ingest(request, source);
        return ResponseEntity.accepted().body(new AlertAccepted(alertId));
    }
}
