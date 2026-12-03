package com.sd.kafka.connect;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;
import java.util.Random;

/**
 * Generates random log lines into "app-logs" until you stop it.
 * Key = service name (same service -> same partition), value = "LEVEL message [time]".
 *
 * Optional args: [delayMs] [maxMessages]   e.g.  500 20   (default: 1000 ms, unlimited)
 */
public class LogProducer {

    private static final String TOPIC = "mylogs";
    private static final List<String> SERVICES = List.of("payment", "orders", "auth", "catalog");
    private static final List<String> LEVELS   = List.of("INFO", "INFO", "INFO", "WARN", "ERROR"); // ~20% errors
    private static final List<String> MESSAGES = List.of(
            "request processed", "user logged in", "database timeout", "cache miss",
            "payment refused", "order created", "disk usage 80%", "connection reset");

    public static void main(String[] args) throws InterruptedException {
        long delayMs     = args.length > 0 ? Long.parseLong(args[0]) : 2000;
        long maxMessages = args.length > 1 ? Long.parseLong(args[1]) : Long.MAX_VALUE;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        Random random = new Random();

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            System.out.println("Producing logs to " + TOPIC + " every " + delayMs + " ms (Stop to quit)");

            for (long i = 1; i <= maxMessages; i++) {
                String service = SERVICES.get(random.nextInt(SERVICES.size()));
                String level   = LEVELS.get(random.nextInt(LEVELS.size()));
                String message = MESSAGES.get(random.nextInt(MESSAGES.size()));
                String json    = "{\"@timestamp\":" + System.currentTimeMillis()
                               + ",\"level\":\"" + level + "\""
                               + ",\"service\":\"" + service + "\""
                               + ",\"message\":\"" + message + "\"}";

                producer.send(new ProducerRecord<>(TOPIC, service, json));

                Thread.sleep(delayMs);
            }
        }
    }
}