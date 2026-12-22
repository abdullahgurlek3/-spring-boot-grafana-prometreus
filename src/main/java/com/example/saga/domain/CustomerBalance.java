package com.example.saga.domain;

import jakarta.persistence.*;
import java.math.BigDecimal;

@Entity
@Table(name = "customer_balances")
public class CustomerBalance {

    @Id
    @Column(nullable = false, length = 64)
    private String customerId;

    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal availableBalance;

    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal reservedBalance;

    @Version
    private Long version;

    public CustomerBalance() {}

    public CustomerBalance(String customerId, BigDecimal availableBalance) {
        this.customerId = customerId;
        this.availableBalance = availableBalance;
        this.reservedBalance = BigDecimal.ZERO;
    }

    public String getCustomerId() { return customerId; }
    public void setCustomerId(String customerId) { this.customerId = customerId; }

    public BigDecimal getAvailableBalance() { return availableBalance; }
    public void setAvailableBalance(BigDecimal availableBalance) { this.availableBalance = availableBalance; }

    public BigDecimal getReservedBalance() { return reservedBalance; }
    public void setReservedBalance(BigDecimal reservedBalance) { this.reservedBalance = reservedBalance; }

    public Long getVersion() { return version; }
    public void setVersion(Long version) { this.version = version; }
}
