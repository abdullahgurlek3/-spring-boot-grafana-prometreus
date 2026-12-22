package com.example.saga;

import com.example.saga.domain.CustomerBalance;
import com.example.saga.domain.InventoryItem;
import com.example.saga.repository.CustomerBalanceRepository;
import com.example.saga.repository.InventoryItemRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.math.BigDecimal;

@SpringBootApplication
@EnableScheduling
public class SagaApplication {

    private static final Logger log = LoggerFactory.getLogger(SagaApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(SagaApplication.class, args);
    }

    @Bean
    public CommandLineRunner initData(CustomerBalanceRepository balanceRepository,
                                     InventoryItemRepository inventoryRepository) {
        return args -> {
            if (balanceRepository.count() == 0) {
                balanceRepository.save(new CustomerBalance("CUST_100", BigDecimal.valueOf(500.00)));
                log.info("Initialized default customer balance: [CUST_100: $500.00]");
            }
            if (inventoryRepository.count() == 0) {
                inventoryRepository.save(new InventoryItem("PROD_100", 50));
                log.info("Initialized default product inventory: [PROD_100: 50 units]");
            }
        };
    }
}
