package www.allmato.orderconsumer.pojo;

import java.util.List;

public class RestaurantOrderEarning {

    private List<String> itemIds;
    private Double totalIncome;

    public RestaurantOrderEarning() {
    }

    public RestaurantOrderEarning(List<String> itemIds, Double totalIncome) {
        this.itemIds = itemIds;
        this.totalIncome = totalIncome;
    }

    public List<String> getItemIds() {
        return itemIds;
    }

    public void setItemIds(List<String> itemIds) {
        this.itemIds = itemIds;
    }

    public Double getTotalIncome() {
        return totalIncome;
    }

    public void setTotalIncome(Double totalIncome) {
        this.totalIncome = totalIncome;
    }
}
