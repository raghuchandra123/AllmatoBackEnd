package www.almato.com.pojo;

import lombok.Getter;
import lombok.Setter;

@Setter @Getter
public class OrderResponse {

    Boolean isSuccess;
    String orderId;
    String message;

    public OrderResponse(Boolean isSuccess, String orderId, String message) {
        this.isSuccess = isSuccess;
        this.orderId = orderId;
        this.message = message;
    }

    public OrderResponse(Boolean isSuccess, String message) {
        this.isSuccess = isSuccess;
        this.message = message;
    }

}
