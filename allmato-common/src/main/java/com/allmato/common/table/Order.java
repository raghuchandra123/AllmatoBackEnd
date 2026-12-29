package com.allmato.common.table;

import com.allmato.common.pojo.PriceAndQuantity;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbBean;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbPartitionKey;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Getter @Setter
@NoArgsConstructor
@DynamoDbBean
public class Order {

    @Getter(onMethod_ = {@DynamoDbPartitionKey})
    private String orderId = UUID.randomUUID().toString();;
    private Map<String, PriceAndQuantity> itemQuantityMap;
    private String status = "Finding Restaurants";

    @Override
    public String toString() {
        return "Order{" +
                "orderId='" + orderId + '\'' +
                ", itemQuantityMap=" + itemQuantityMap +
                '}';
    }

    public void setItemQuantityMap(Map<String, Integer> order, Map<String, Integer> itemIdToPriceMap) {
        itemQuantityMap = new HashMap<>();

        for (Map.Entry<String, Integer> orderItem : order.entrySet()) {
            String itemId = orderItem.getKey();
            PriceAndQuantity priceAndQuantity = new PriceAndQuantity(itemIdToPriceMap.get(itemId), orderItem.getValue());
            itemQuantityMap.put(itemId, priceAndQuantity);
        }
    }
}
