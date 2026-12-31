package com.allmato.common.table;

import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.*;

@DynamoDbBean
public class Item {
    String itemId;
    String item;
    Integer price;
    String availabilityStatus;
    Integer totalOrdersAsRank;

    public Item(String _itemId, String _item, Integer _price) {
        itemId = _itemId;
        item = _item;
        price = _price;
    }

    public Item() {
    }

    @DynamoDbSecondaryPartitionKey(indexNames = "GSI")
    @DynamoDbAttribute("availability_status")
    public String getAvailabilityStatus() {
        return availabilityStatus;
    }

    public void setAvailabilityStatus(String availabilityStatus) {
        this.availabilityStatus = availabilityStatus;
    }

    @DynamoDbSecondarySortKey(indexNames = "GSI")
    @DynamoDbAttribute("total_orders_as_rank")
    public Integer getTotalOrdersAsRank() {
        return totalOrdersAsRank;
    }

    public void setTotalOrdersAsRank(Integer totalOrdersAsRank) {
        this.totalOrdersAsRank = totalOrdersAsRank;
    }

    public String getItem() {
        return item;
    }

    public void setItem(String item) {
        this.item = item;
    }

    public Integer getPrice() {
        return price;
    }

    public void setPrice(Integer price) {
        this.price = price;
    }

    @DynamoDbAttribute("item_id")
    public String getItemId() {
        return itemId;
    }

    public void setItemId(String itemId) {
        this.itemId = itemId;
    }
}
