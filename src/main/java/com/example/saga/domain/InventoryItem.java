package com.example.saga.domain;

import jakarta.persistence.*;

@Entity
@Table(name = "inventory_items")
public class InventoryItem {

    @Id
    @Column(nullable = false, length = 64)
    private String productId;

    @Column(nullable = false)
    private int availableStock;

    @Column(nullable = false)
    private int reservedStock;

    @Version
    private Long version;

    public InventoryItem() {}

    public InventoryItem(String productId, int availableStock) {
        this.productId = productId;
        this.availableStock = availableStock;
        this.reservedStock = 0;
    }

    public String getProductId() { return productId; }
    public void setProductId(String productId) { this.productId = productId; }

    public int getAvailableStock() { return availableStock; }
    public void setAvailableStock(int availableStock) { this.availableStock = availableStock; }

    public int getReservedStock() { return reservedStock; }
    public void setReservedStock(int reservedStock) { this.reservedStock = reservedStock; }

    public Long getVersion() { return version; }
    public void setVersion(Long version) { this.version = version; }
}
