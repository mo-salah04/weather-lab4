package lab4;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.Properties;
import java.util.Random;

public class WeatherStation {
    static Random r = new Random();

    public static void main(String[] args) throws Exception {
        long stationId = stationId();
        String kafka = env("KAFKA_BOOTSTRAP", "localhost:9092");

        Properties p = new Properties();
        p.put("bootstrap.servers", kafka);
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(p);
        long sNo = 0;

        System.out.println("Station " + stationId + " started");

        while (true) {
            sNo++;

            int humidity = r.nextInt(101);
            int temperature = 40 + r.nextInt(81);
            int wind = r.nextInt(61);
            String battery = battery();
            long time = Instant.now().getEpochSecond();

            String json = String.format(
                    "{\"station_id\":%d,\"s_no\":%d,\"battery_status\":\"%s\",\"status_timestamp\":%d,\"weather\":{\"humidity\":%d,\"temperature\":%d,\"wind_speed\":%d}}",
                    stationId, sNo, battery, time, humidity, temperature, wind);

            if (r.nextInt(10) == 0) {
                System.out.println("DROPPED s_no=" + sNo);
            } else {
                producer.send(new ProducerRecord<>("weather-readings", String.valueOf(stationId), json));
                System.out.println("SENT " + json);
            }

            Thread.sleep(1000);
        }
    }

    static String battery() {
        int x = r.nextInt(100);
        if (x < 30) return "low";
        if (x < 70) return "medium";
        return "high";
    }

    static long stationId() {
        String id = System.getenv("STATION_ID");
        if (id != null) return Long.parseLong(id);

        String host = System.getenv("HOSTNAME");
        if (host != null && host.matches(".*-\\d+$")) {
            return Long.parseLong(host.substring(host.lastIndexOf('-') + 1)) + 1;
        }

        return 1;
    }

    static String env(String name, String def) {
        String value = System.getenv(name);
        return value == null ? def : value;
    }
}
