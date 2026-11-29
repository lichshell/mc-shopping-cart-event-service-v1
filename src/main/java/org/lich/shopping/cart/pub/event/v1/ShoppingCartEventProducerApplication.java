package org.lich.shopping.cart.pub.event.v1;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class ShoppingCartEventProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ShoppingCartEventProducerApplication.class, args);
    }
}
