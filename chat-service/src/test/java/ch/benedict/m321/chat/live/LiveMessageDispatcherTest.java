package ch.benedict.m321.chat.live;

import java.time.Instant;
import java.util.UUID;

import ch.benedict.m321.chat.message.Message;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Prüft die Raumfilterung des Live-Dispatchers ohne Webserver oder Broker.
 */
class LiveMessageDispatcherTest {

    /**
     * Stellt sicher, dass ein Ereignis nur an SSE-Verbindungen desselben Raums geht.
     */
    @Test
    void deliversOnlyToEmittersForSameRoom() throws Exception {
        UUID roomA = UUID.randomUUID();
        UUID roomB = UUID.randomUUID();
        SseEmitter clientA = mock(SseEmitter.class);
        SseEmitter clientB = mock(SseEmitter.class);
        LiveMessageDispatcher dispatcher = new LiveMessageDispatcher();

        dispatcher.register(roomA, clientA);
        dispatcher.register(roomB, clientB);
        dispatcher.dispatch(new Message(UUID.randomUUID(), roomA, "alice", "Hallo",
                Instant.parse("2026-11-01T12:00:00Z")));

        verify(clientA).send(any(SseEmitter.SseEventBuilder.class));
        verify(clientB, never()).send(any(SseEmitter.SseEventBuilder.class));
    }
}
