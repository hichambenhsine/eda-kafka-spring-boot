package io.github.hichambenhsine.eda;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point of the event-driven page analytics application.
 *
 * <p>The application combines two independent flows on the same broker:
 * a request/response style flow (REST to {@code T2} and a logging consumer)
 * and a continuous stream processing flow ({@code T3} through Kafka Streams
 * to {@code T4}).</p>
 */
@SpringBootApplication
public class EdaKafkaSpringBootApplication {

    public static void main(String[] args) {
        SpringApplication.run(EdaKafkaSpringBootApplication.class, args);
    }
}
