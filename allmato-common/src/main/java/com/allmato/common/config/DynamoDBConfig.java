package com.allmato.common.config;

import com.allmato.common.table.Item;
import com.allmato.common.table.Order;
import com.allmato.common.table.RestaurantBusiness;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbEnhancedClient;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbIndex;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbTable;
import software.amazon.awssdk.enhanced.dynamodb.TableSchema;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;

@Configuration
public class DynamoDBConfig {

    @Value("${aws.region}")
    private String region;

    @Bean
    public DynamoDbClient getDynamoDBClient() {
        return DynamoDbClient.builder()
                .region(Region.of(region))
                .build();
    }

    @Bean
    public DynamoDbEnhancedClient getDynamoDBEnhancedClient(DynamoDbClient client) {
        return DynamoDbEnhancedClient.builder()
                .dynamoDbClient(client)
                .build();
    }

    @Bean
    public DynamoDbAsyncClient getDynamoDBAsyncClient() {
        return DynamoDbAsyncClient.builder()
                .region(Region.of(region))
                .build();
    }

    @Bean
    public DynamoDbTable<Order> getOrdersTable(DynamoDbEnhancedClient enhancedClient) {
        return enhancedClient.table("Orders", TableSchema.fromBean(Order.class));
    }

    @Bean
    public DynamoDbTable<RestaurantBusiness> getRestaurantBusinessTable(DynamoDbEnhancedClient enhancedClient) {
        return enhancedClient.table("RestaurantsBusiness", TableSchema.fromBean(RestaurantBusiness.class));
    }

    @Bean
    public DynamoDbTable<Item> getCombinedMenuTable(DynamoDbEnhancedClient enhancedClient) {
        return enhancedClient.table("CombinedMenu", TableSchema.fromBean(Item.class));
    }

    @Bean
    public DynamoDbIndex<RestaurantBusiness> getGSIIndex(DynamoDbTable<RestaurantBusiness> restaurantBusinessTable) {
        return restaurantBusinessTable.index("GSI");
    }

    @Bean
    public DynamoDbIndex<Item> getCombineMenuGSIIndex(DynamoDbTable<Item> combinedMenuTable) {
        return combinedMenuTable.index("GSI");
    }

}
