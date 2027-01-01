import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

class Interop {
    public static void main(String[] args) throws Exception {
        var config = new Properties();
        config.put("bootstrap.servers", args[0]);
        config.put("request.timeout.ms", "5000");
        config.put("default.api.timeout.ms", "10000");
        var topic = "java-events";
        try (var admin = Admin.create(config)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            if (!admin.listTopics().names().get().contains(topic)) throw new AssertionError("Missing topic");
            System.out.println("Java Admin created " + topic);
        }
        config.put("enable.idempotence", "true");
        config.put("compression.type", "gzip");
        config.put("max.block.ms", "10000");
        config.put("delivery.timeout.ms", "15000");
        try (var producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            for (int i = 0; i < 10; i++) producer.send(new ProducerRecord<>(topic, "order", "value-" + i));
            var end = producer.send(new ProducerRecord<>(topic, "order", "value-10")).get(15, TimeUnit.SECONDS);
            if (end.offset() != 10) throw new AssertionError("Unexpected last offset");
            System.out.println("Java producer wrote through " + end.offset());
        }
        config.put("group.id", "interop");
        config.put("group.instance.id", "orders-worker");
        config.put("auto.offset.reset", "earliest");
        config.put("enable.auto.commit", "false");
        config.put("group.protocol", "classic");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
            int next = 0;
            while (next < 11 && System.nanoTime() < deadline) {
                for (var event : consumer.poll(Duration.ofMillis(500))) {
                    if (event.offset() != next || !event.value().equals("value-" + next)) throw new AssertionError(event);
                    next++;
                }
            }
            if (next != 11) throw new AssertionError("Read " + next);
            consumer.commitSync();
            var tp = new TopicPartition(topic, 0);
            if (consumer.committed(Set.of(tp)).get(tp).offset() != 11) throw new AssertionError("Unexpected commit");
            System.out.println("Java consumer committed " + next);
        }
        try (var replacement = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            replacement.subscribe(List.of(topic));
            var tp = new TopicPartition(topic, 0);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!replacement.assignment().contains(tp) && System.nanoTime() < deadline) {
                if (!replacement.poll(Duration.ofMillis(250)).isEmpty()) throw new AssertionError("Replayed committed orders");
            }
            if (!replacement.assignment().contains(tp) || replacement.position(tp) != 11)
                throw new AssertionError("Unexpected restart position");
            System.out.println("Java static consumer resumed at 11");
        }
    }
}
