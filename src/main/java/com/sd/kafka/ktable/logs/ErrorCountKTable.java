package com.sd.kafka.ktable.logs;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * KTable demo: count ERROR logs per service.
 * Input : app-logs (key = service, value = "LEVEL service: message [time]")  -> run LogProducer
 * Output: error-count-per-service (key = service, value = count)
 */
public class ErrorCountKTable {

    public static void main(String[] args) throws InterruptedException {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "logs-error-count-ktable");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);   // demo: emit every update immediately

        StreamsBuilder builder = new StreamsBuilder();

        // KStream: every log line (all events)
        KStream<String, String> logs = builder.stream("app-logs-ktable");

        // KTable: ONE row per service = current number of errors (latest value per key)
        KTable<String, Long> errorCount = logs
                .filter((service, line) -> line != null && line.startsWith("ERROR"))
                .groupByKey()                                              // key = service
                .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as("error-count-store")
                        .withValueSerde(Serdes.Long()));                   // state store (RocksDB + changelog)

        // every update of the table becomes an event again -> print + write to a topic
        errorCount.toStream()
                .mapValues(count -> String.valueOf(count))          // Long -> "2"
                .peek((service, count) -> System.out.println("KTable update: " + service + " = " + count))
                .to("error-count-per-service", Produced.with(Serdes.String(), Serdes.String()));

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(5));
            latch.countDown();
        }));
        streams.cleanUp();
        streams.start();
        System.out.println("Counting ERROR logs per service... (Stop to quit)");
        latch.await();
    }
}