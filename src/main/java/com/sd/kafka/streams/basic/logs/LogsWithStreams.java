package com.sd.kafka.streams.basic.logs;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * WITH Kafka Streams: same logic as LogsWithoutStreams, written as a topology.
 * Reads "app-logs", sends lines starting with ERROR to "error-logs", the rest to "other-logs".
 */
public class LogsWithStreams {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "logs-router-streams");   // = consumer group id
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        // props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2); // one line for EOS
        // props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 2);                             // vertical scaling

        StreamsBuilder builder = new StreamsBuilder();
        builder.<String, String>stream("app-logs")
               .peek((key, line) -> System.out.println("Consumed: " + line))
               .split()
               .branch((key, line) -> line != null && line.startsWith("ERROR"),
                       Branched.withConsumer(s -> s.to("error-logs")))
               .defaultBranch(
                       Branched.withConsumer(s -> s.to("other-logs")));

        // Step 2 of the demo: replace the last lines with a transformation, e.g.
        //   .mapValues(line -> line.toUpperCase())   before .split()

        Topology topology = builder.build();
        System.out.println(topology.describe());          // source -> processors -> sinks

        KafkaStreams streams = new KafkaStreams(topology, props);
        streams.setStateListener((newState, oldState) ->
                System.out.println("State: " + oldState + " -> " + newState));

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Stopping streams...");
            streams.close(Duration.ofSeconds(5));
            latch.countDown();
        }));

        try {
            streams.start();
            System.out.println("Streams running... (Stop to quit)");
            latch.await();                                 // runs until you stop it
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}