package io.github.rajatsharma0425.alertiq.ingestion;

import io.github.rajatsharma0425.alertiq.common.AlertEvent;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
class IngestionService {
    
    private final AlertEventFactory alertEventFactory;
    private final AlertPublisher alertPublisher;

    IngestionService(AlertEventFactory alertEventFactory, AlertPublisher alertPublisher){
        this.alertEventFactory = alertEventFactory;
        this.alertPublisher = alertPublisher;

    }

    UUID ingest(AlertRequest request, String source) {
        AlertEvent event = alertEventFactory.create(request, source);
        // I-4: dedup SET NX goes here (return the stored alertId if the key already exists)
        alertPublisher.publish(event);
        // I-4: if publish throws, delete the dedup key, then rethrow
        return event.alertId();
    }
}
