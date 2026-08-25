package lab4;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

public class CentralStation {
    static ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        String kafka = env("KAFKA_BOOTSTRAP", "localhost:9092");
        String db = env("DB_URL", "jdbc:postgresql://localhost:5432/weatherdb");
        String user = env("DB_USER", "weather");
        String pass = env("DB_PASSWORD", "weatherpass");
        int batchSize = Integer.parseInt(env("BATCH_SIZE", "5"));

        ensureTopics(kafka, 10);
        startRainProcessor(kafka);

        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "central-station");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p);
        consumer.subscribe(List.of("weather-readings"));

        Connection con = DriverManager.getConnection(db, user, pass);
        con.setAutoCommit(false);

        String sql = "INSERT INTO weather_readings(station_id,sequence_number,battery_status,timestamp,humidity,temperature,wind_speed) VALUES(?,?,?,?,?,?,?)";
        PreparedStatement ps = con.prepareStatement(sql);

        Set<String> seenMessages = loadSeenMessages(con);

        int count = 0;
        System.out.println("Central Station started");
        System.out.println("Loaded " + seenMessages.size() + " existing message IDs for duplicate checking");

        while (true) {
            var records = consumer.poll(Duration.ofSeconds(1));

            for (var record : records) {
                JsonNode j = mapper.readTree(record.value());

                long stationId = j.get("station_id").asLong();
                long sequenceNumber = j.get("s_no").asLong();
                String messageId = stationId + ":" + sequenceNumber;

                if (seenMessages.contains(messageId)) {
                    System.out.println("DUPLICATE SKIPPED station=" + stationId + " seq=" + sequenceNumber);
                    continue;
                }

                seenMessages.add(messageId);

                ps.setLong(1, stationId);
                ps.setLong(2, sequenceNumber);
                ps.setString(3, j.get("battery_status").asText());
                ps.setLong(4, j.get("status_timestamp").asLong());
                ps.setInt(5, j.get("weather").get("humidity").asInt());
                ps.setInt(6, j.get("weather").get("temperature").asInt());
                ps.setInt(7, j.get("weather").get("wind_speed").asInt());
                ps.addBatch();
                count++;

                if (count == batchSize) {
                    ps.executeBatch();
                    con.commit();
                    consumer.commitSync();
                    System.out.println("Stored " + count + " records");
                    count = 0;
                }
            }
        }
    }

    static Set<String> loadSeenMessages(Connection con) throws Exception {
        Set<String> seen = new HashSet<>();
        String sql = "SELECT station_id, sequence_number FROM weather_readings";

        try (PreparedStatement ps = con.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                seen.add(rs.getLong("station_id") + ":" + rs.getLong("sequence_number"));
            }
        }

        return seen;
    }

    static void ensureTopics(String kafka, int partitions) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", kafka);

        try (AdminClient admin = AdminClient.create(p)) {
            List<String> topics = List.of("weather-readings", "raining-alerts");
            Set<String> existing = admin.listTopics().names().get();

            for (String topic : topics) {
                if (!existing.contains(topic)) {
                    try {
                        admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
                        System.out.println("Created topic " + topic + " with " + partitions + " partitions");
                    } catch (ExecutionException e) {
                        // Another service may have created the topic at the same time.
                    }
                }
            }

            Map<String, Integer> currentCounts = new HashMap<>();
            var descriptions = admin.describeTopics(topics).allTopicNames().get();

            for (String topic : topics) {
                currentCounts.put(topic, descriptions.get(topic).partitions().size());
            }

            Map<String, NewPartitions> increases = new HashMap<>();

            for (String topic : topics) {
                if (currentCounts.get(topic) < partitions) {
                    increases.put(topic, NewPartitions.increaseTo(partitions));
                }
            }

            if (!increases.isEmpty()) {
                admin.createPartitions(increases).all().get();
                System.out.println("Kafka topics increased to " + partitions + " partitions");
            }
        }
    }

    static void startRainProcessor(String kafka) {
        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, "rain-processor");
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, kafka);
        p.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        p.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder b = new StreamsBuilder();

        b.<String, String>stream("weather-readings")
                .filter((key, value) -> humidity(value) > 70)
                .peek((key, value) -> System.out.println("RAIN DETECTED " + value))
                .mapValues(value -> "RAIN ALERT: " + value)
                .to("raining-alerts");

        new KafkaStreams(b.build(), p).start();
    }

    static int humidity(String json) {
        try {
            return mapper.readTree(json).get("weather").get("humidity").asInt();
        } catch (Exception e) {
            return 0;
        }
    }

    static String env(String name, String def) {
        String value = System.getenv(name);
        return value == null ? def : value;
    }
}
