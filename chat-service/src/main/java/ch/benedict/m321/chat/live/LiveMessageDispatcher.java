package ch.benedict.m321.chat.live;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import ch.benedict.m321.chat.message.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Verteilt jede empfangene Nachricht nur an die lokalen SSE-Verbindungen ihres Raums.
 */
@Component
public class LiveMessageDispatcher {

    private static final Logger log = LoggerFactory.getLogger(LiveMessageDispatcher.class);

    private final Map<UUID, List<SseEmitter>> emittersByRoom = new HashMap<>();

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
     * Sendet ein SSE-Ereignis an die Clients desselben Raums und entfernt kaputte Verbindungen.
     */
    public synchronized void dispatch(Message message) {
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
