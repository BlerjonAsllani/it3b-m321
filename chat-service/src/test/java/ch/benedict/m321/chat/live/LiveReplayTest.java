package ch.benedict.m321.chat.live;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.server.ResponseStatusException;

import ch.benedict.m321.chat.message.Message;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Prueft die Raumfilterung des Live-Dispatchers ohne Webserver oder Broker.
 */
class LiveReplayTest {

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

    /**
     * Prüft, dass die Wiederverbindung die fehlenden Nachrichten in Reihenfolge und danach live erhält.
     */
    @Test
    void replaysMessagesAfterLastEventIdThenContinuesLive() {
        LiveMessageDispatcher dispatcher = new LiveMessageDispatcher();
        Message marker = message(0);
        dispatcher.dispatch(marker);
        for (int index = 1; index <= 50; index++) {
            dispatcher.dispatch(message(index));
        }

        RecordingEmitter emitter = new RecordingEmitter();
        dispatcher.openStream(ROOM_A, marker.id(), emitter);

        assertEquals(50, emitter.messages.size());
        assertEquals(message(1).id(), emitter.messages.get(0).id());
        assertEquals(message(50).id(), emitter.messages.get(49).id());

        dispatcher.dispatch(message(51));

        assertEquals(51, emitter.messages.size());
        assertEquals(message(51).id(), emitter.messages.get(50).id());
    }

    /**
     * Verhindert, dass eine ID aus einem anderen oder bereits abgelaufenen Verlauf still übersprungen wird.
     */
    @Test
    void rejectsUnknownLastEventId() {
        LiveMessageDispatcher dispatcher = new LiveMessageDispatcher();
        ResponseStatusException failure = assertThrows(ResponseStatusException.class,
                () -> dispatcher.openStream(ROOM_A, UUID.randomUUID(), new RecordingEmitter()));

        assertEquals(HttpStatus.GONE, failure.getStatusCode());
    }

    /**
     * Baut eine Nachricht mit stabiler ID für die Reihenfolgetests.
     */
    private Message message(int index) {
        return new Message(new UUID(0L, index + 1L), ROOM_A, "alice", "Nachricht " + index,
                Instant.parse("2026-11-01T12:00:00Z").plusSeconds(index));
    }

    /**
     * Zeichnet Nachrichten auf, die der Dispatcher als SSE-Daten sendet.
     */
    private static class RecordingEmitter extends SseEmitter {

        private final List<Message> messages = new ArrayList<>();

        /**
         * Liest das Datenobjekt aus dem SSE-Ereignis, ohne einen Servlet-Container zu starten.
         */
        @Override
        public void send(SseEventBuilder event) {
            for (DataWithMediaType item : event.build()) {
                if (item.getData() instanceof Message message) {
                    messages.add(message);
                }
            }
        }
    }

    private static final UUID ROOM_A = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
}
