package ch.benedict.m321.chat.rabbit;

import org.springframework.amqp.core.FanoutExchange;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Legt den RabbitMQ-Austausch an, der Nachrichten als Live-Kopie an jede Instanz verteilt.
 */
@Configuration
public class RabbitConfiguration {

    /**
     * Erzeugt den dauerhaften Fanout-Austausch. Jede gebundene Instanz-Queue erhaelt eine Kopie.
     */
    @Bean
    public FanoutExchange chatDeliveryExchange(
            @Value("${chat.delivery.exchange}") String exchangeName) {
        return new FanoutExchange(exchangeName, true, false);
    }

}
