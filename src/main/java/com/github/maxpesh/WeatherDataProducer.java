package com.github.maxpesh;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static java.util.List.of;
import static java.util.Map.entry;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.kafka.clients.producer.ProducerConfig.*;

class WeatherDataProducer {
    public static void main(String[] args) {
        var configs = Map.ofEntries(
                entry(BOOTSTRAP_SERVERS_CONFIG, of("localhost:29092", "localhost:39092", "localhost:49092")),
                entry(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class),
                entry(VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class),
                entry(CLIENT_ID_CONFIG, "WeatherDataProducer"),
                entry(ACKS_CONFIG, "all"),
                entry(MAX_BLOCK_MS_CONFIG, SECONDS.toMillis(1)),
                entry(DELIVERY_TIMEOUT_MS_CONFIG, (int) SECONDS.toMillis(120)),
                entry(LINGER_MS_CONFIG, 0),
                entry(BATCH_SIZE_CONFIG, 16384),
                entry(REQUEST_TIMEOUT_MS_CONFIG, (int) SECONDS.toMillis(30)),
                entry(BUFFER_MEMORY_CONFIG, 33554432L),
                entry(COMPRESSION_TYPE_CONFIG, "none"),
                entry(ENABLE_IDEMPOTENCE_CONFIG, true), //requires max.in.flight.requests.per.connection <= 5, retries > 0, acks=all
                entry(MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5),
                entry(RETRIES_CONFIG, 10),
                entry(MAX_REQUEST_SIZE_CONFIG, 1048588), // consistent with the broker's message.max.bytes
                entry(PARTITIONER_CLASS_CONFIG, CityPartitioner.class),
                entry(INTERCEPTOR_CLASSES_CONFIG, List.of(CountingProducerInterceptor.class)),
                entry("counting.interceptor.window.size.ms", SECONDS.toMillis(1)),
                entry("separate_partition_for", "San Francisco")

        );
        try (var producer = new KafkaProducer<String, String>(configs)) {
            try (HttpClient client = HttpClient.newHttpClient()) {
                while (true) {
                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(URI.create("https://api.open-meteo.com/v1/forecast?latitude=51.5&longitude=-0.11&current=temperature_2m"))
                            .build();
                    var body = client.send(request, HttpResponse.BodyHandlers.ofString()).body();
                    var record = new ProducerRecord<String, String>("weather_data_demo", "London", body);
                    record.headers()
                            .add("latitude", "51.5".getBytes(StandardCharsets.UTF_8))
                            .add("longitude", "-0.11".getBytes(StandardCharsets.UTF_8));
                    producer.send(record, (recordMetadata, e) -> {
                        if (e != null) {
                            throw new RuntimeException(e);
                        }
                        System.out.println("recordMetadata.topic() = " + recordMetadata.topic());
                        System.out.println("recordMetadata.partition() = " + recordMetadata.partition());
                        System.out.println("recordMetadata.offset() = " + recordMetadata.offset());
                        System.out.println("recordMetadata.timestamp() = " + recordMetadata.timestamp());
                        try {
                            Thread.sleep(SECONDS.toMillis(1));
                        } catch (InterruptedException ex) {
                            throw new RuntimeException(ex);
                        }
                    });
                }
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
