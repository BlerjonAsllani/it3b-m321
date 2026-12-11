package ch.benedict.m321.chat.live;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import ch.benedict.m321.chat.message.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.server.ResponseStatusException;

/**
 * Verteilt jede empfangene Nachricht nur an die lokalen SSE-Verbindungen ihres Raums.
 */
@Component
public class LiveMessageDispatcher {

    private static final Logger log = LoggerFactory.getLogger(LiveMessageDispatcher.class);

    private static final int MAX_REPLAY_MESSAGES = 5000;

    private final Map<UUID, List<SseEmitter>> emittersByRoom = new HashMap<>();
    private final Deque<Message> recentMessages = new ArrayDeque<>();
    private final Map<UUID, Message> messagesById = new HashMap<>();

    /**
     * Registriert eine SSE-Verbindung beim Raum und entfernt sie nach ihrem Ende wieder.
     */
    public synchronized void register(UUID roomId, SseEmitter emitter) {
        List<SseEmitter> roomEmitters =
                emittersByRoom.computeIfAbsent(roomId, ignored -> new ArrayList<>());
        roomEmitters.add(emitter);

        emitter.onCompletion(() -> remove(roomId, emitter));
        emitter.onTimeout(() -> remove(roomId, emitter));
        emitter.onError(failure -> remove(roomId, emitter));
    }

    /**
     * Spielt nach einer bekannten Ereignis-ID die fehlenden Nachrichten ab und schaltet lückenlos live.
     */
    public SseEmitter openStream(UUID roomId, UUID lastEventId) {
        return openStream(roomId, lastEventId, new SseEmitter(0L));
    }

    /**
     * Ermöglicht Tests, den Replay- und Live-Übergang mit einem beobachtbaren Emitter zu prüfen.
     */
    synchronized SseEmitter openStream(UUID roomId, UUID lastEventId, SseEmitter emitter) {
        if (lastEventId != null) {
            List<Message> replay = findMessagesAfter(roomId, lastEventId);
            for (Message message : replay) {
                if (!send(emitter, message)) {
                    throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                            "Wiederverbindung konnte nicht fortgesetzt werden");
                }
            }
        }
        register(roomId, emitter);
        return emitter;
    }

    /**
     * Sendet ein SSE-Ereignis an die Clients desselben Raums und entfernt kaputte Verbindungen.
     */
    public synchronized void dispatch(Message message) {
        recentMessages.addLast(message);
        messagesById.put(message.id(), message);
        while (recentMessages.size() > MAX_REPLAY_MESSAGES) {
            Message expired = recentMessages.removeFirst();
            messagesById.remove(expired.id());
        }

        List<SseEmitter> roomEmitters = emittersByRoom.get(message.roomId());
        if (roomEmitters == null) {
            return;
        }

        Iterator<SseEmitter> emitterIterator = roomEmitters.iterator();
        while (emitterIterator.hasNext()) {
            SseEmitter emitter = emitterIterator.next();
            if (!send(emitter, message)) {
                emitterIterator.remove();
            }
        }

        if (roomEmitters.isEmpty()) {
            emittersByRoom.remove(message.roomId());
        }
    }

    /**
     * Sucht die geordneten Nachrichten nach einer Marker-ID und lehnt fremde oder abgelaufene IDs ab.
     */
    private List<Message> findMessagesAfter(UUID roomId, UUID lastEventId) {
        Message marker = messagesById.get(lastEventId);
        if (marker == null || !marker.roomId().equals(roomId)) {
            throw new ResponseStatusException(HttpStatus.GONE,
                    "Last-Event-ID ist nicht mehr im Live-Puffer");
        }

        List<Message> replay = new ArrayList<>();
        boolean afterMarker = false;
        for (Message message : recentMessages) {
            if (message.id().equals(lastEventId)) {
                afterMarker = true;
            } else if (afterMarker && message.roomId().equals(roomId)) {
                replay.add(message);
            }
        }
        return replay;
    }

    /**
     * Sendet eine Nachricht als SSE und meldet, ob die Verbindung offen blieb.
     */
    private boolean send(SseEmitter emitter, Message message) {
        try {
            emitter.send(SseEmitter.event()
                    .id(message.id().toString())
                    .data(message, MediaType.APPLICATION_JSON));
            return true;
        } catch (IOException | IllegalStateException failure) {
            log.debug("SSE-Verbindung fuer Raum {} wird entfernt: {}", message.roomId(), failure.toString());
            return false;
        }
    }

    /**
     * Entfernt eine Verbindung und den leeren Raum-Eintrag aus der Registry.
     */
    private synchronized void remove(UUID roomId, SseEmitter emitter) {
        List<SseEmitter> roomEmitters = emittersByRoom.get(roomId);
        if (roomEmitters == null) {
            return;
        }
        roomEmitters.remove(emitter);
        if (roomEmitters.isEmpty()) {
            emittersByRoom.remove(roomId);
        }
    }
}
