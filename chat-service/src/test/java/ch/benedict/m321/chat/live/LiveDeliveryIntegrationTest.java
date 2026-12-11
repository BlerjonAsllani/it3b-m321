package ch.benedict.m321.chat.live;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import ch.benedict.m321.chat.message.Message;
import ch.benedict.m321.chat.rabbit.LiveQueueConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter.DataWithMediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Prüft den Fanout-Vertrag mit einem echten RabbitMQ und zwei getrennten Instanz-Queues.
 */
@Testcontainers(disabledWithoutDocker = true)
class LiveDeliveryIntegrationTest {

    private static final String EXCHANGE = "chat.delivery.test";
    private static final UUID ROOM_A = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
    private static final UUID ROOM_B = UUID.fromString("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");

    @Container
    private static final RabbitMQContainer rabbit = new RabbitMQContainer("rabbitmq:4-management-alpine");

    /**
     * Jede simulierte Service-Instanz erhält eine Kopie und filtert danach nach Raum.
     */
    @Test
    void deliversOnlyToConnectionsInSameRoom() throws Exception {
        CachingConnectionFactory connection = connectionFactory();
        try {
            RabbitAdmin admin = new RabbitAdmin(connection);
            FanoutExchange exchange = new FanoutExchange(EXCHANGE, false, false);
            Queue queueA = QueueBuilder.nonDurable("chat-live-instance-a").build();
            Queue queueB = QueueBuilder.nonDurable("chat-live-instance-b").build();
            admin.declareExchange(exchange);
            admin.declareQueue(queueA);
            admin.declareQueue(queueB);
            admin.declareBinding(BindingBuilder.bind(queueA).to(exchange));
            admin.declareBinding(BindingBuilder.bind(queueB).to(exchange));

            SseEmitter clientA = mock(SseEmitter.class);
            SseEmitter clientB = mock(SseEmitter.class);
            SseEmitter otherRoom = mock(SseEmitter.class);
            LiveMessageDispatcher dispatcherA = new LiveMessageDispatcher();
            LiveMessageDispatcher dispatcherB = new LiveMessageDispatcher();
            dispatcherA.register(ROOM_A, clientA);
            dispatcherB.register(ROOM_A, clientB);
            dispatcherA.register(ROOM_B, otherRoom);

            ObjectMapper objectMapper = Jackson2ObjectMapperBuilder.json()
                    .featuresToDisable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                    .build();
            Message message = new Message(UUID.randomUUID(), ROOM_A, "alice", "Hallo",
                    Instant.parse("2026-11-01T12:00:00Z"));
            RabbitTemplate template = new RabbitTemplate(connection);
            template.convertAndSend(EXCHANGE, "", objectMapper.writeValueAsString(message));

            String copyA = (String) template.receiveAndConvert(queueA.getName(), 5000);
            String copyB = (String) template.receiveAndConvert(queueB.getName(), 5000);
            new LiveMessageListener(objectMapper, dispatcherA).receive(copyA);
            new LiveMessageListener(objectMapper, dispatcherB).receive(copyB);

            verify(clientA, times(1)).send(any(SseEmitter.SseEventBuilder.class));
            verify(clientB, times(1)).send(any(SseEmitter.SseEventBuilder.class));
            verify(otherRoom, never()).send(any(SseEmitter.SseEventBuilder.class));
        } finally {
            connection.destroy();
        }
    }

    /**
     * Prüft, dass die Konfiguration jeder Instanz eine eigene Queue am echten Broker anlegen kann.
     */
    @Test
    void createsOneBoundQueuePerServiceInstance() {
        CachingConnectionFactory connection = connectionFactory();
        try {
            RabbitAdmin admin = new RabbitAdmin(connection);
            FanoutExchange exchange = new FanoutExchange(EXCHANGE + ".queues", false, false);
            LiveQueueConfiguration configuration = new LiveQueueConfiguration();
            Queue queueA = configuration.chatLiveQueue();
            Queue queueB = configuration.chatLiveQueue();
            admin.declareExchange(exchange);
            admin.declareQueue(queueA);
            admin.declareQueue(queueB);
            admin.declareBinding(BindingBuilder.bind(queueA).to(exchange));
            admin.declareBinding(BindingBuilder.bind(queueB).to(exchange));

            assertNotEquals(queueA.getName(), queueB.getName());
            assertNotNull(admin.getQueueProperties(queueA.getName()));
            assertNotNull(admin.getQueueProperties(queueB.getName()));
        } finally {
            connection.destroy();
        }
    }

    /**
     * Prüft die Wiederverbindung nach einer Nachricht und das Nachholen von 50 Ereignissen über RabbitMQ.
     */
    @Test
    void replaysExactlyMessagesAfterLastEventIdThenContinuesLive() throws Exception {
        CachingConnectionFactory connection = connectionFactory();
        try {
            String exchangeName = EXCHANGE + ".replay";
            String queueName = "chat-live-replay-test";
            FanoutExchange exchange = new FanoutExchange(exchangeName, false, false);
            Queue queue = QueueBuilder.nonDurable(queueName).build();
            RabbitAdmin admin = new RabbitAdmin(connection);
            admin.declareExchange(exchange);
            admin.declareQueue(queue);
            admin.declareBinding(BindingBuilder.bind(queue).to(exchange));

            ObjectMapper objectMapper = Jackson2ObjectMapperBuilder.json()
                    .featuresToDisable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                    .build();
            RabbitTemplate template = new RabbitTemplate(connection);
            LiveMessageDispatcher dispatcher = new LiveMessageDispatcher();
            LiveMessageListener listener = new LiveMessageListener(objectMapper, dispatcher);
            Message marker = message(0);
            deliver(template, exchangeName, queueName, listener, marker, objectMapper);
            for (int index = 1; index <= 50; index++) {
                deliver(template, exchangeName, queueName, listener, message(index), objectMapper);
            }

            RecordingEmitter emitter = new RecordingEmitter();
            dispatcher.openStream(ROOM_A, marker.id(), emitter);

            assertEquals(50, emitter.messages.size());
            for (int index = 0; index < 50; index++) {
                assertEquals(message(index + 1).id(), emitter.messages.get(index).id());
            }

            deliver(template, exchangeName, queueName, listener, message(51), objectMapper);
            assertEquals(51, emitter.messages.size());
            assertEquals(message(51).id(), emitter.messages.get(50).id());
        } finally {
            connection.destroy();
        }
    }

    /**
     * Publiziert eine Nachricht und leitet die Queue-Kopie durch den Listener.
     */
    private void deliver(RabbitTemplate template, String exchangeName, String queueName,
                         LiveMessageListener listener, Message message, ObjectMapper objectMapper)
            throws Exception {
        template.convertAndSend(exchangeName, "", objectMapper.writeValueAsString(message));
        String received = (String) template.receiveAndConvert(queueName, 5000);
        listener.receive(received);
    }

    /**
     * Erstellt eine Nachricht mit stabiler ID für den Replay-Test.
     */
    private Message message(int index) {
        return new Message(new UUID(0L, index + 1L), ROOM_A, "alice", "Nachricht " + index,
                Instant.parse("2026-11-01T12:00:00Z").plusSeconds(index));
    }

    /**
     * Zeichnet SSE-Datensätze auf, damit Reihenfolge und Anzahl geprüft werden können.
     */
    private static class RecordingEmitter extends SseEmitter {

        private final List<Message> messages = new ArrayList<>();

        /**
         * Liest die Nachricht aus einem SSE-Ereignis für die Testaussage.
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

    /**
     * Erstellt eine Verbindung mit den Zugangsdaten des Testcontainers.
     */
    private CachingConnectionFactory connectionFactory() {
        CachingConnectionFactory connection = new CachingConnectionFactory(
                rabbit.getHost(), rabbit.getAmqpPort());
        connection.setUsername(rabbit.getAdminUsername());
        connection.setPassword(rabbit.getAdminPassword());
        return connection;
    }
}
