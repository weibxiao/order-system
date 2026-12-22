package com.example.ordering.inventory;

import java.util.List;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/** Demo data: SKU-1001/1002 plentiful, SKU-1003 scarce, SKU-OUT sold out. */
@Component
public class StockSeeder implements ApplicationRunner {

    private final StockItemRepository repository;

    public StockSeeder(StockItemRepository repository) {
        this.repository = repository;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (repository.count() == 0) {
            repository.saveAll(List.of(
                    new StockItem("SKU-1001", 100), new StockItem("SKU-1002", 50),
                    new StockItem("SKU-1003", 5), new StockItem("SKU-OUT", 0)));
        }
    }
}
