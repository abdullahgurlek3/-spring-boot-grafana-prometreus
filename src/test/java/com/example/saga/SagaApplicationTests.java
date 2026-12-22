package com.example.saga;

import com.example.saga.correlation.CorrelationUtils;
import com.example.saga.dto.CreateOrderRequest;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

class SagaApplicationTests {

    private final ValidatorFactory factory = Validation.buildDefaultValidatorFactory();
    private final Validator validator = factory.getValidator();

    @Test
    void testCorrelationIdGeneration() {
        String generated = CorrelationUtils.getOrGenerate(null);
        assertNotNull(generated);
        assertFalse(generated.trim().isEmpty());

        String preserved = CorrelationUtils.getOrGenerate("custom-corr-123");
        assertEquals("custom-corr-123", preserved);
    }

    @Test
    void testCreateOrderRequestValidation() {
        CreateOrderRequest validRequest = new CreateOrderRequest(
                "CUST_100",
                "PROD_100",
                2,
                BigDecimal.valueOf(49.99)
        );
        assertTrue(validator.validate(validRequest).isEmpty());

        CreateOrderRequest invalidQty = new CreateOrderRequest(
                "CUST_100",
                "PROD_100",
                0, // invalid: must be >= 1
                BigDecimal.valueOf(49.99)
        );
        assertFalse(validator.validate(invalidQty).isEmpty());

        CreateOrderRequest invalidAmount = new CreateOrderRequest(
                "CUST_100",
                "PROD_100",
                1,
                BigDecimal.valueOf(-10.00) // invalid: must be >= 0.01
        );
        assertFalse(validator.validate(invalidAmount).isEmpty());
    }
}
