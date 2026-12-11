package ch.benedict.m321.chat.rabbit;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prüft Lebensdauer und Obergrenze der Queue, die jede Instanz erhält.
 */
class LiveQueueConfigurationTest {

    /**
     * Stellt die Queue-Eigenschaften für Scale-down und Rückstau sicher.
     */
    @Test
    void createsExclusiveAutoDeleteQueueWithBoundedReadyMessages() {
        Queue queue = new LiveQueueConfiguration().chatLiveQueue();

        assertFalse(queue.isDurable());
        assertTrue(queue.isExclusive());
        assertTrue(queue.isAutoDelete());
        assertEquals(999, queue.getArguments().get("x-max-length"));
        assertEquals("drop-head", queue.getArguments().get("x-overflow"));
    }
}
