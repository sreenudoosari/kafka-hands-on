package com.sd.kafka.streams.split;

import com.sd.kafka.avro.ActingEvent;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

import static com.sd.kafka.streams.split.StreamsSplit.*;

public class TopicLoader {

    public static void main(String[] args) throws Exception {
        createTopics();
        runProducer();
    }

    /** Creates the 4 topics and WAITS for the result; ignores "already exists" on re-runs. */
    public static void createTopics() throws InterruptedException {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");

        try (Admin admin = Admin.create(props)) {
            for (String name : List.of(INPUT_TOPIC, OUTPUT_TOPIC_DRAMA, OUTPUT_TOPIC_FANTASY, OUTPUT_TOPIC_OTHER)) {
                try {
                    admin.createTopics(List.of(new NewTopic(name, 1, (short) 1))).all().get();
                    System.out.println("Created topic " + name);
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof TopicExistsException) {
                        System.out.println("Topic already exists: " + name);
                    } else {
                        throw new RuntimeException(e.getCause());
                    }
                }
            }
        }
    }

    public static void runProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SCHEMA_REGISTRY_URL);

        var events = List.of(
                event("Actor A", "drama",   "A Streetcar Named Desire"),
                event("Actor B", "fantasy", "The Lord of the Rings"),
                event("Actor C", "comedy",  "Funny Business"));

        try (Producer<String, ActingEvent> producer = new KafkaProducer<>(props)) {
            for (ActingEvent e : events) {
                producer.send(new ProducerRecord<>(INPUT_TOPIC, e.getActor().toString(), e),
                        (metadata, exception) -> {
                            if (exception != null) {
                                System.err.println("Error producing record: " + exception);
                            } else {
                                System.out.printf("Produced %s -> offset=%d%n", e.getGenre(), metadata.offset());
                            }
                        });
            }
        }   // close() flushes the 3 records
    }

    private static ActingEvent event(String actor, String genre, String title) {
        return ActingEvent.newBuilder()
                .setActor(actor)
                .setGenre(genre)
                .setTitle(title)
                .setTimestamp(Instant.now().toEpochMilli())
                .build();
    }
}
