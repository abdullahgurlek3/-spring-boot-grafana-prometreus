package com.example.saga.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI customOpenAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("Spring Boot Saga & 2PC Microservices API")
                        .version("1.0.0")
                        .description("Demonstrates distributed transactions with Kafka, Saga Pattern, Two-Phase Commit (TCC), " +
                                "Transactional Outbox, Consumer Idempotency, Resilience4j, Chaos Simulation, and Full Observability.")
                        .contact(new Contact().name("Architecture Engineering Team")));
    }
}
