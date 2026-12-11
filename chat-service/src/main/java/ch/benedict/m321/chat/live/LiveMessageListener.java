package ch.benedict.m321.chat.live;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import ch.benedict.m321.chat.message.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * Liest die eigene RabbitMQ-Queue der Instanz und übergibt Nachrichten an ihre SSE-Clients.
 */
@Component
public class LiveMessageListener {

    private static final Logger log = LoggerFactory.getLogger(LiveMessageListener.class);

    private final ObjectMapper objectMapper;
    private final LiveMessageDispatcher dispatcher;

    /**
     * Spring reicht JSON-Decoder und den lokalen SSE-Dispatcher herein.
     */
    public LiveMessageListener(ObjectMapper objectMapper, LiveMessageDispatcher dispatcher) {
        this.objectMapper = objectMapper;
        this.dispatcher = dispatcher;
    }

    /**
     * Wandelt das RabbitMQ-JSON in eine Nachricht um und verteilt sie lokal.
     */
    @RabbitListener(queues = "#{chatLiveQueue.name}")
    public void receive(String json) {
        try {
            Message message = objectMapper.readValue(json, Message.class);
            dispatcher.dispatch(message);
        } catch (JsonProcessingException failure) {
            log.error("Ungueltige Live-Nachricht wird verworfen: {}", failure.toString());
        }
    }
}
