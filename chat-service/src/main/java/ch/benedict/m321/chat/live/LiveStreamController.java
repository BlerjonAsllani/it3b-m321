package ch.benedict.m321.chat.live;

import java.util.UUID;

import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Stellt den SSE-Endpunkt für Live-Nachrichten eines Raums bereit.
 */
@RestController
public class LiveStreamController {

    private final LiveMessageDispatcher dispatcher;

    /**
     * Spring reicht den lokalen Dispatcher herein.
     */
    public LiveStreamController(LiveMessageDispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    /**
     * Öffnet einen dauerhaften Ereignisstrom für den angegebenen Raum.
     */
    @GetMapping(path = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream(@RequestParam UUID roomId,
                             @RequestHeader(value = "Last-Event-ID", required = false) UUID lastEventId) {
        return dispatcher.openStream(roomId, lastEventId);
    }
}
