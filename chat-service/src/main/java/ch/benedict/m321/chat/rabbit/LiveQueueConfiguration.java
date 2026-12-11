package ch.benedict.m321.chat.rabbit;

import java.util.UUID;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Erstellt die begrenzte Queue, die nur dieser chat-service-Instanz gehört.
 */
@Configuration
public class LiveQueueConfiguration {

    /**
     * Erzeugt eine flüchtige Queue mit höchstens 999 wartenden Nachrichten.
     */
    @Bean
    public Queue chatLiveQueue() {
        return QueueBuilder.nonDurable("chat-live-" + UUID.randomUUID())
                .exclusive()
                .autoDelete()
                .withArgument("x-max-length", 999)
                .withArgument("x-overflow", "drop-head")
                .build();
    }

    /**
     * Bindet die Instanz-Queue an den Fanout-Austausch.
     */
    @Bean
    public Binding chatLiveBinding(Queue chatLiveQueue, FanoutExchange chatDeliveryExchange) {
        return BindingBuilder.bind(chatLiveQueue).to(chatDeliveryExchange);
    }
}
