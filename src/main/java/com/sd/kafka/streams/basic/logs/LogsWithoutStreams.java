package com.sd.kafka.streams.basic.logs;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * WITHOUT Kafka Streams: plain Consumer + Producer.
 * Reads "app-logs", sends lines starting with ERROR to "error-logs", the rest to "other-logs".
 */
public class LogsWithoutStreams {

    public static void main(String[] args) {
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "logs-router-plain");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
             KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {

            consumer.subscribe(List.of("app-logs"));
            System.out.println("Listening on app-logs... (Stop to quit)");

            while (true) {                                                   // 1. poll loop
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    String line = record.value();
                    System.out.println("Consumed: " + line);

                    String target = (line != null && line.startsWith("ERROR"))   // 2. routing logic
                            ? "error-logs" : "other-logs";

                    producer.send(new ProducerRecord<>(target, record.key(), line)); // 3. send by hand
                    System.out.println("  -> " + target);
                }
                // offsets are auto-committed (at-least-once, no exactly-once here)
            }
        }
    }
}