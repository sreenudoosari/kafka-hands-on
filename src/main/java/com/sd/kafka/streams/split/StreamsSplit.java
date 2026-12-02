package com.sd.kafka.streams.split;

import com.sd.kafka.avro.ActingEvent;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class StreamsSplit {

    static final String INPUT_TOPIC          = "acting.input.topic";
    static final String OUTPUT_TOPIC_DRAMA   = "acting.output.drama";
    static final String OUTPUT_TOPIC_FANTASY = "acting.output.fantasy";
    static final String OUTPUT_TOPIC_OTHER   = "acting.output.other";
    static final String SCHEMA_REGISTRY_URL  = "http://localhost:8081";   // host port of the registry (8081:8085)

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "splitting-streams");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        // No ProducerConfig serializers here: Kafka Streams ignores them, it uses Serdes.

        // Avro serde for the VALUE (isKey = false), configured with the registry URL
        SpecificAvroSerde<ActingEvent> actingEventSerde = new SpecificAvroSerde<>();
        actingEventSerde.configure(
                Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SCHEMA_REGISTRY_URL), false);
        Serde<String> stringSerde = Serdes.String();
        Produced<String, ActingEvent> produced = Produced.with(stringSerde, actingEventSerde);

        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(INPUT_TOPIC, Consumed.with(stringSerde, actingEventSerde))
                .peek((actor, event) -> System.out.println("In : " + event))
                .split()
                .branch((actor, event) -> "drama".equalsIgnoreCase(event.getGenre().toString()),
                        Branched.withConsumer(ks -> ks.to(OUTPUT_TOPIC_DRAMA, produced)))
                .branch((actor, event) -> "fantasy".equalsIgnoreCase(event.getGenre().toString()),
                        Branched.withConsumer(ks -> ks.to(OUTPUT_TOPIC_FANTASY, produced)))
                .defaultBranch(
                        Branched.withConsumer(ks -> ks.to(OUTPUT_TOPIC_OTHER, produced)));

        Topology topology = builder.build();
        System.out.println(topology.describe());

        TopicLoader.createTopics();          // topics must exist before the app starts

        KafkaStreams streams = new KafkaStreams(topology, props);
        streams.setStateListener((newState, oldState) ->
                System.out.println("State: " + oldState + " -> " + newState));

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Stopping streams...");
            streams.close(Duration.ofSeconds(5));
            latch.countDown();
        }));

        streams.start();
        TopicLoader.runProducer();           // send the 3 sample events
        System.out.println("Streams running... (Stop to quit)");
        latch.await();
    }
}
