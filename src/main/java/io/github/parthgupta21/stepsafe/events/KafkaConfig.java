package io.github.parthgupta21.stepsafe.events;

import java.util.UUID;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.transaction.TransactionException;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
class KafkaConfig {

    private static final int PARTITIONS = 6;
    private static final long RETRY_MILLIS = 1000;

    @Bean
    @Profile("publisher")
    NewTopic runEvents() {
        return TopicBuilder.name(RunEvent.TOPIC).partitions(PARTITIONS).build();
    }

    @Bean
    @Profile("publisher")
    NewTopic deadLetters() {
        return TopicBuilder.name(RunEvent.DEAD_LETTER_TOPIC).partitions(PARTITIONS).build();
    }

    // Set here and not as spring.kafka.producer.transaction-id-prefix, because that property also creates
    // a Kafka transaction manager, which would replace the database one.
    @Bean
    DefaultKafkaProducerFactoryCustomizer transactionalProducer() {
        return factory -> factory.setTransactionIdPrefix("stepsafe-" + UUID.randomUUID() + "-");
    }

    @Bean
    @Profile("dashboard")
    DefaultErrorHandler eventErrorHandler(KafkaTemplate<String, String> kafka) {
        DefaultErrorHandler handler = new DefaultErrorHandler(
                new DeadLetterPublishingRecoverer(kafka,
                        (event, e) -> new TopicPartition(RunEvent.DEAD_LETTER_TOPIC, event.partition())),
                new FixedBackOff(RETRY_MILLIS, 2));
        handler.setBackOffFunction((event, e) -> isDatabaseOutage(e)
                ? new FixedBackOff(RETRY_MILLIS, FixedBackOff.UNLIMITED_ATTEMPTS)
                : null);
        return handler;
    }

    private static boolean isDatabaseOutage(Throwable e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (cause instanceof DataIntegrityViolationException) {
                return false;
            }
            if (cause instanceof DataAccessException || cause instanceof TransactionException) {
                return true;
            }
        }
        return false;
    }
}
