package com.example.ordering.inventory;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "stock_item")
public class StockItem {

    @Id
    private String sku;
    @Column(nullable = false)
    private int available;

    protected StockItem() {}

    public StockItem(String sku, int available) {
        this.sku = sku;
        this.available = available;
    }

    public void remove(int qty) { this.available -= qty; }
    public void add(int qty) { this.available += qty; }
    public String getSku() { return sku; }
    public int getAvailable() { return available; }
}
