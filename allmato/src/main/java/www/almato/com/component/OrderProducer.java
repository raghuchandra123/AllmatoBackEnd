package www.almato.com.component;

import com.allmato.common.table.Order;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Component
public class OrderProducer {

    @Autowired
    private KafkaTemplate<String, Order> kafkaTemplate;

    public CompletableFuture<SendResult<String, Order>> send(Order order) {
        return kafkaTemplate.send("order", order.getOrderId(), order);
    }

}
