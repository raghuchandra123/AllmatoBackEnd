package com.allmato.common.table;

import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbAttribute;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbBean;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbSecondaryPartitionKey;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbSecondarySortKey;

import java.util.List;
import java.util.Map;

@DynamoDbBean
public class RestaurantBusiness {

    String restaurantId;
    Double rating;
    Double todaysIncome;
    Double weightedIncome;
    String operationalStatus;
    List<ItemAvailability> menu;

    public String getRestaurantId() {
        return restaurantId;
    }

    public void setRestaurantId(String restaurantId) {
        this.restaurantId = restaurantId;
    }

    public Double getRating() {
        return rating;
    }

    public void setRating(Double rating) {
        this.rating = rating;
    }

    @DynamoDbAttribute("todays_income")
    public Double getTodaysIncome() {
        return todaysIncome;
    }

    public void setTodaysIncome(Double todaysIncome) {
        this.todaysIncome = todaysIncome;
    }

    public List<ItemAvailability> getMenu() {
        return menu;
    }

    public void setMenu(List<ItemAvailability> menu) {
        this.menu = menu;
    }

    @DynamoDbSecondarySortKey(indexNames = "GSI")
    @DynamoDbAttribute("weighted_income")
    public Double getWeightedIncome() {
        return weightedIncome;
    }

    public void setWeightedIncome(Double weightedIncome) {
        this.weightedIncome = weightedIncome;
    }

    @DynamoDbSecondaryPartitionKey(indexNames = "GSI")
    @DynamoDbAttribute("operational_status")
    public String getOperationalStatus() {
        return operationalStatus;
    }

    public void setOperationalStatus(String operationalStatus) {
        this.operationalStatus = operationalStatus;
    }

}
