package com.allmato.common.pojo;

import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbBean;

@DynamoDbBean
public class PriceAndQuantity {

    private Integer itemPrice;
    private Integer quantity;

    public PriceAndQuantity() {
    }

    public PriceAndQuantity(Integer itemPrice, Integer quantity) {
        this.itemPrice = itemPrice;
        this.quantity = quantity;
    }

    public Integer getItemPrice() {
        return itemPrice;
    }

    public void setItemPrice(Integer itemPrice) {
        this.itemPrice = itemPrice;
    }

    public Integer getQuantity() {
        return quantity;
    }

    public void setQuantity(Integer quantity) {
        this.quantity = quantity;
    }
}
