package com.sd.kafka.streams.basic;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class KafkaWithStreams {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "widget-stream-app2");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
       // props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
      //  props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, Serdes.String().getClass());
        // Custom Serdes
        var stringSerde = Serdes.String();
        var widgetSerde = new WidgetSerde();
        StreamsBuilder builder = new StreamsBuilder();

        builder.stream("widgets", Consumed.with(stringSerde, widgetSerde))
                .peek((key, widget) -> System.out.println("Consumed widget: " + widget))
                .split()
                .branch((key, widget) -> "red".equalsIgnoreCase(widget.colour()),
                        Branched.withConsumer(s -> s.to("red-widgets", Produced.with(stringSerde, widgetSerde))))
                .defaultBranch(
                        Branched.withConsumer(s -> s.to("other-widgets", Produced.with(stringSerde, widgetSerde))));

        Topology topology = builder.build();
        System.out.println(topology.describe());   // shows source → processors → sinks
        KafkaStreams streams = new KafkaStreams(topology, props);
        CountDownLatch latch = new CountDownLatch(1);
        // called on Ctrl+C / IntelliJ "Stop"
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Stopping streams...");
            streams.close(Duration.ofSeconds(5));
            latch.countDown();
        }));
        // optional: see the lifecycle (CREATED → REBALANCING → RUNNING …)
        streams.setStateListener((newState, oldState) ->
                System.out.println("State: " + oldState + " -> " + newState));
        try {
            streams.start();
            System.out.println("Streams app running... press Ctrl+C / Stop to quit");
            latch.await();                       // blocks here until shutdown
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        System.out.println("Streams app stopped.");
    }
}
